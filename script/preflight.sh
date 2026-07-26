#!/usr/bin/env bash
# Every layer a run depends on, checked live before the run starts. Exits
# non-zero naming the first thing that is wrong.
#
#   script/preflight.sh [guards|no-guards|runbook]
set -uo pipefail
MODE=${1:-guards}
PROM=prometheus-kube-prometheus-stack-prometheus-0
fail() { echo "PREFLIGHT FAILED: $*" >&2; exit 1; }
# Queries go through the API server's service proxy: the Prometheus image has
# no shell tools to exec, and a port-forward can drop.
q() {
  kubectl get --raw "/api/v1/namespaces/monitoring/services/kube-prometheus-stack-prometheus:9090/proxy/api/v1/query?query=$(python3 -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1]))' "$1")" \
    | python3 -c "import json,sys;r=json.load(sys.stdin)['data']['result'];print(r[0]['value'][1] if r else 'none')"
}

kubectl -n monitoring wait --for=condition=Ready "pod/$PROM" --timeout=2m >/dev/null || fail "Prometheus not ready"
r1=$(kubectl -n monitoring get pod "$PROM" -o jsonpath='{.status.containerStatuses[?(@.name=="prometheus")].restartCount}')
sleep 15
r2=$(kubectl -n monitoring get pod "$PROM" -o jsonpath='{.status.containerStatuses[?(@.name=="prometheus")].restartCount}')
[ "$r1" = "$r2" ] || fail "Prometheus is restarting"

apps=$(q 'count(count by (app) (up{namespace="shop",app!="loadgen"} == 1))')
[ "$apps" = 12 ] || fail "Prometheus scrapes $apps of 12 services"
rules=$(q 'count(sg:availability:ratio_rate1m{namespace="shop"})')
[ "$rules" != none ] && [ "$rules" -ge 9 ] || fail "SLO recording rules give $rules services"
breaching=$(q 'count(ALERTS{namespace="shop",alertname=~"SG.*",alertstate="firing"})')
[ "$breaching" = none ] || fail "$breaching SLO alerts already firing"

[ "$(kubectl -n argocd get application shop -o jsonpath='{.status.sync.status}/{.status.health.status}')" = Synced/Healthy ] \
  || fail "Argo CD application not Synced/Healthy"
for d in $(kubectl -n shop get deploy -o jsonpath='{.items[*].metadata.name}'); do
  [ "$(kubectl -n shop get deploy "$d" -o jsonpath='{.status.availableReplicas}')" = \
    "$(kubectl -n shop get deploy "$d" -o jsonpath='{.spec.replicas}')" ] || fail "$d not fully available"
done
if kubectl -n argocd get application shop -o jsonpath='{.spec.source.helm.parameters[*].name}' | grep -qE 'release\.|canary\.'; then
  fail "a release or canary parameter is still set on the shop"
fi

kubectl get --raw /api/v1/namespaces/monitoring/services/tempo:3200/proxy/ready >/dev/null 2>&1 \
  || fail "Tempo not ready"

# The controller's account can evict and scale, and can delete nothing.
SA=system:serviceaccount:sentrygrid:controller
[ "$(kubectl auth can-i create pods --subresource=eviction -n shop --as=$SA)" = yes ] || fail "controller cannot evict"
for verb in "delete pods" "delete deployments" "delete statefulsets" "delete namespaces" "delete persistentvolumeclaims"; do
  [ "$(kubectl auth can-i $verb -n shop --as=$SA 2>/dev/null)" = no ] || fail "controller may $verb"
done

case "$MODE" in
  runbook)
    [ "$(kubectl -n sentrygrid get deploy controller -o jsonpath='{.spec.replicas}')" = 0 ] || fail "controller still running"
    ;;
  *)
    state=$(kubectl -n sentrygrid exec deploy/controller -- python -c \
      "import urllib.request,json;print(json.load(urllib.request.urlopen('http://localhost:8080/state'))['guards'])") \
      || fail "controller not answering"
    want=True; [ "$MODE" = no-guards ] && want=False
    [ "$state" = "$want" ] || fail "controller guards=$state, wanted $want"
    ;;
esac
echo "preflight ok ($MODE)"
