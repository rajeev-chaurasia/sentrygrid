#!/usr/bin/env bash
# Starts one run as a Job inside the cluster and collects its rows. The Job
# keeps going if this script or the laptop running it goes away, and every row
# it decides is kept in the cluster as it is written (script/rows.sh). Running
# this again with the same name picks up where the run is: it waits for a Job
# still going, starts the run again from its kept rows if the Job failed, or
# only collects the rows if the run is finished.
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
# Each Job is retried this many times by Kubernetes, and started again this
# many times more from here, before the run is given up.
POD_RETRIES=3
JOB_ROUNDS=3
# The exit status when the run itself failed, as opposed to this script
# losing the API server; only the second is worth starting this script again.
GAVE_UP=3

# kubectl, retried for about a quarter of an hour: the API server is reached
# over the internet from here.
k() {
  local i
  for i in 1 2 3 4 5 6 7 8 9 10; do
    if kubectl "$@"; then return 0; fi
    sleep $((i * 15 < 120 ? i * 15 : 120))
  done
  return 1
}
finished() { script/rows.sh "$NAME" 2>/dev/null | grep -q '^{"done"'; }
# "missing" only when the API server says so: an unreachable API server is
# retried, never taken for a Job that is gone.
state() {
  local found
  found=$(k -n chaos get job "$NAME" --ignore-not-found -o name) || { echo unreachable; return; }
  if [ -z "$found" ]; then echo missing; return; fi
  k -n chaos get job "$NAME" -o jsonpath='{.status.conditions[*].type}' || echo unreachable
}

k apply -f deploy/chaos/rbac.yaml >/dev/null
# On GKE the harness runs with monitoring, away from the shop it is judging.
SELECTOR="{}"
if [ -n "$(k get nodes -l sentrygrid.dev/pool=system -o name 2>/dev/null)" ]; then
  SELECTOR="{sentrygrid.dev/pool: system}"
fi
ARGS=$(python3 -c 'import json,sys;print(json.dumps(sys.argv[1:]))' "$MODULE" "$@" --run "$NAME")

round=0
until finished; do
  st=$(state)
  case "$st" in
    *Failed*)
      round=$((round + 1))
      if [ "$round" -ge "$JOB_ROUNDS" ]; then
        echo "run $NAME failed $JOB_ROUNDS times; its rows so far are kept" >&2
        script/rows.sh "$NAME" | grep -v '"note"' > "$OUT/$FILE" || true
        exit "$GAVE_UP"
      fi
      echo "Job $NAME failed; starting it again from its kept rows"
      k -n chaos delete job "$NAME" --wait=true >/dev/null
      continue
      ;;
    *Complete*)
      # A finished Job always writes its done row; give the read a moment.
      sleep 10
      finished || { echo "Job $NAME completed without a done row" >&2; exit 1; }
      ;;
    missing)
      # Written to a file first: a retried apply would find stdin already read.
      JOB=$(mktemp)
      cat > "$JOB" <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: $NAME}
spec:
  backoffLimit: $POD_RETRIES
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
      k -n chaos apply -f "$JOB" >/dev/null
      rm -f "$JOB"
      # The arguments the Job really got, kept with the results and checked first.
      k -n chaos get job "$NAME" -o jsonpath='{.spec.template.spec.containers[0].args}' > "$OUT/args.json"
      echo "args: $(cat "$OUT/args.json")"
      ;;
    *)
      sleep 30
      ;;
  esac
done
script/rows.sh "$NAME" | grep -v '"note"' > "$OUT/$FILE"
wc -l < "$OUT/$FILE"
