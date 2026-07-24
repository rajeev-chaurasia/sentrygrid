#!/usr/bin/env bash
# Starts one run as a Job inside the cluster and collects its JSON lines. The
# Job keeps going if this script or the laptop running it goes away; running
# it again with the same name only collects the log again.
#
#   script/run_job.sh NAME IMAGE MODULE [args...]
#
# MODULE is sentrygrid.chaos.run (writes incidents.jsonl) or
# sentrygrid.qualify (writes releases.jsonl).
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=$1 IMAGE=$2 MODULE=$3
shift 3
case "$MODULE" in
  sentrygrid.chaos.run) FILE=incidents.jsonl ;;
  sentrygrid.qualify) FILE=releases.jsonl ;;
  *) echo "unknown module $MODULE" >&2; exit 2 ;;
esac
# Smoke runs check the harness, not the system, so they never go in evidence/.
case "$NAME" in smoke*) OUT=var/runs/$NAME ;; *) OUT=evidence/$NAME ;; esac
mkdir -p "$OUT"
kubectl apply -f deploy/chaos/rbac.yaml >/dev/null
# On GKE the harness runs with monitoring, away from the shop it is judging.
SELECTOR="{}"
if [ -n "$(kubectl get nodes -l sentrygrid.dev/pool=system -o name 2>/dev/null)" ]; then
  SELECTOR="{sentrygrid.dev/pool: system}"
fi
if ! kubectl -n chaos get job "$NAME" >/dev/null 2>&1; then
  ARGS=$(python3 -c 'import json,sys;print(json.dumps(sys.argv[1:]))' "$MODULE" "$@")
  kubectl -n chaos apply -f - >/dev/null <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: $NAME}
spec:
  backoffLimit: 0
  template:
    spec:
      serviceAccountName: harness
      restartPolicy: Never
      nodeSelector: $SELECTOR
      containers:
        - name: run
          image: $IMAGE
          imagePullPolicy: IfNotPresent
          args: $ARGS
          resources: {requests: {cpu: 250m, memory: 256Mi}, limits: {memory: 512Mi}}
YAML
fi
# The arguments the Job really got, kept with the results and checked first.
kubectl -n chaos get job "$NAME" -o jsonpath='{.spec.template.spec.containers[0].args}' > "$OUT/args.json"
echo "args: $(cat "$OUT/args.json")"
kubectl -n chaos wait --for=condition=Ready pod -l job-name="$NAME" --timeout=10m >/dev/null 2>&1 || true
until kubectl -n chaos logs -f "job/$NAME" > /dev/null 2>&1; do sleep 10; done
# A dropped stream ends early; take the full log once the Job has finished.
until kubectl -n chaos get job "$NAME" -o jsonpath='{.status.conditions[*].type}' 2>/dev/null | grep -qE 'Complete|Failed'; do
  sleep 30
done
kubectl -n chaos logs "job/$NAME" | grep '^{' | grep -v '"note"' > "$OUT/$FILE" || true
wc -l < "$OUT/$FILE"
