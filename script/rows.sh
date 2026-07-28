#!/usr/bin/env bash
# Prints the rows a run has kept in the cluster, in the order written.
#
#   script/rows.sh NAME
set -euo pipefail
kubectl -n chaos get configmap -l "sentrygrid.dev/run=$1" -o json \
  | python3 -c 'import json,sys
maps = sorted(json.load(sys.stdin)["items"], key=lambda m: m["metadata"]["name"])
for m in maps:
    print(m["data"]["row"])'
