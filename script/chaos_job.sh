#!/usr/bin/env bash
# Starts the incident run as a Job inside the cluster and streams its JSON
# lines into evidence/<name>/incidents.jsonl. The Job keeps going if this
# script or the laptop running it goes away; rerunning with the same name
# only collects the log again.
#
#   script/chaos_job.sh NAME IMAGE [chaos args...]
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=$1 IMAGE=$2
shift 2
# Smoke runs check the harness, not the system, so they never go in evidence/.
case "$NAME" in smoke*) OUT=var/runs/$NAME ;; *) OUT=evidence/$NAME ;; esac
mkdir -p "$OUT"
kubectl apply -f deploy/chaos/rbac.yaml >/dev/null
if ! kubectl -n chaos get job "$NAME" >/dev/null 2>&1; then
  ARGS=$(python3 -c 'import json,sys;print(json.dumps(["sentrygrid.chaos.run", *sys.argv[1:]]))' "$@")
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
      containers:
        - name: run
          image: $IMAGE
          imagePullPolicy: IfNotPresent
          args: $ARGS
          resources: {requests: {cpu: 250m, memory: 256Mi}, limits: {memory: 512Mi}}
YAML
fi
# The arguments the Job really got, checked before anything else happens.
kubectl -n chaos get job "$NAME" -o jsonpath='{.spec.template.spec.containers[0].args}' > "$OUT/args.json"
echo "args: $(cat "$OUT/args.json")"
kubectl -n chaos wait --for=condition=Ready pod -l job-name="$NAME" --timeout=5m >/dev/null 2>&1 || true
until kubectl -n chaos logs -f "job/$NAME" > "$OUT/incidents.jsonl.part" 2>/dev/null; do sleep 10; done
# A dropped stream ends early; take the full log once the Job is finished.
kubectl -n chaos wait --for=condition=complete --timeout=24h "job/$NAME" >/dev/null 2>&1 || true
kubectl -n chaos logs "job/$NAME" > "$OUT/incidents.jsonl.part"
grep '^{' "$OUT/incidents.jsonl.part" | grep -v '"note"' > "$OUT/incidents.jsonl" || true
rm -f "$OUT/incidents.jsonl.part"
wc -l < "$OUT/incidents.jsonl"
