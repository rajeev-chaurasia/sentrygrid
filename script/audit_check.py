"""Match every write the controller made, as the API server recorded it, to an
action the judge saw.

The judge reads the controller's actions from the controller itself and only
inside each incident's window. GKE's audit log is written by the API server,
not by SentryGrid, and covers the whole run, including the gaps between
incidents. Any write found there that no judged action accounts for is listed.

    uv run python -m script.audit_check PROJECT CLUSTER evidence/incidents
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from typing import Any

PRINCIPAL = "system:serviceaccount:sentrygrid:controller"
MATCH_S = 30.0


def ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(UTC).timestamp()


def read_log(project: str, cluster: str, start: float, end: float) -> list[dict[str, Any]]:
    since = datetime.fromtimestamp(start, UTC).isoformat()
    until = datetime.fromtimestamp(end, UTC).isoformat()
    flt = (
        'logName:"cloudaudit.googleapis.com%2Factivity" '
        f'resource.type="k8s_cluster" resource.labels.cluster_name="{cluster}" '
        f'protoPayload.authenticationInfo.principalEmail="{PRINCIPAL}" '
        f'timestamp>="{since}" timestamp<="{until}"'
    )
    out = subprocess.run(
        [
            "gcloud",
            "logging",
            "read",
            flt,
            "--project",
            project,
            "--format",
            "json",
            "--limit",
            "5000",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    entries: list[dict[str, Any]] = json.loads(out or "[]")
    return entries


def writes(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The audit entries that changed something, reduced to what can be matched."""
    out = []
    for e in entries:
        p = e.get("protoPayload", {})
        method = str(p.get("methodName", ""))
        if not method.endswith((".create", ".patch", ".update", ".delete")):
            continue
        out.append(
            {
                "at": ts(str(e["timestamp"])),
                "method": method,
                "resource": str(p.get("resourceName", "")),
                "status": int(p.get("status", {}).get("code", 0) or 0),
            }
        )
    return sorted(out, key=lambda w: w["at"])


def key(action: dict[str, Any]) -> tuple[str, str]:
    kind = action["kind"]
    if kind in ("evict", "restart"):
        return "eviction", str(action["pod"])
    if kind == "scale":
        return "scale", str(action["service"])
    return "application", "shop"


def write_key(w: dict[str, Any]) -> tuple[str, str]:
    parts = w["resource"].split("/")
    if "eviction" in w["method"]:
        return "eviction", parts[parts.index("pods") + 1] if "pods" in parts else ""
    if "scale" in w["method"]:
        return "scale", parts[parts.index("deployments") + 1] if "deployments" in parts else ""
    if "applications" in w["method"]:
        return "application", "shop"
    return w["method"], w["resource"]


def check(incidents: list[dict[str, Any]], log: list[dict[str, Any]]) -> dict[str, Any]:
    actions = [
        a for r in incidents if "id" in r for a in r["actions"] if a.get("outcome") == "applied"
    ]
    unmatched = list(log)
    matched = 0
    missing = []
    for a in actions:
        hit = next(
            (
                w
                for w in unmatched
                if write_key(w) == key(a) and abs(w["at"] - float(a["at"])) <= MATCH_S
            ),
            None,
        )
        if hit is None:
            missing.append(f"{a['kind']} {a.get('pod') or a['service']} at {a['at']}")
            continue
        unmatched.remove(hit)
        matched += 1
        # A rollback is two patches when it first ends a stuck sync.
        if a["kind"] == "rollback":
            extra = next(
                (
                    w
                    for w in unmatched
                    if write_key(w) == ("application", "shop") and abs(w["at"] - hit["at"]) <= 5
                ),
                None,
            )
            if extra is not None:
                unmatched.remove(extra)
    return {
        "controller_writes": len(log),
        "judged_actions": len(actions),
        "matched": matched,
        "writes_no_judged_action_explains": [
            f"{w['method']} {w['resource']} at {w['at']:.0f}" for w in unmatched
        ],
        "judged_actions_missing_from_the_log": missing,
    }


def main(argv: list[str]) -> int:
    if len(argv) != 4:
        print(__doc__, file=sys.stderr)
        return 2
    project, cluster, d = argv[1:]
    with open(os.path.join(d, "incidents.jsonl"), encoding="utf-8") as f:
        rows = [json.loads(line) for line in f if line.strip()]
    faults = [r for r in rows if "id" in r]
    # Only a minute before the first fault: earlier than that the cluster
    # belonged to the previous run, whose actions are judged in that run.
    start = min(float(r["injected_at"]) for r in faults) - 60
    end = max(float(r["injected_at"]) + float(r["deadline_s"]) for r in faults) + 600
    log = writes(read_log(project, cluster, start, end))
    with open(os.path.join(d, "audit.json"), "w", encoding="utf-8") as f:
        json.dump({"window": [start, end], "writes": log}, f, indent=1)
    result = check(rows, log)
    print(json.dumps(result, indent=2))
    return 0 if not result["writes_no_judged_action_explains"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
