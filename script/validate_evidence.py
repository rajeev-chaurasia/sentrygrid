"""Compute each evidence phase's summary from its raw files, and check that the
committed summaries and manifests still match.

    uv run python -m script.validate_evidence summarize evidence/incidents
    uv run python -m script.validate_evidence check evidence/*/

Standard library only, written apart from the code that produced the files.
Percentiles are nearest rank, with no interpolation.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import sys
from collections import Counter
from typing import Any

from script import audit_check

# Fault targets that are the shop's backing stores rather than its services.
DEPENDENCIES = {"redis", "postgres"}
RAW = ("incidents.jsonl", "releases.jsonl", "args.json", "audit.json")


def rank(values: list[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    return s[max(1, math.ceil(p / 100 * len(s))) - 1]


def lines(path: str) -> list[dict[str, Any]]:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def minutes(seconds: float | None) -> float | None:
    return None if seconds is None else round(seconds / 60, 2)


def incidents(rows: list[dict[str, Any]]) -> dict[str, Any]:
    faults = [r for r in rows if "id" in r]
    landed = [r for r in faults if r["landed"]]
    resolved = [r for r in landed if r["recovered"]]
    recovery = [float(r["recovery_s"]) for r in resolved]
    by_class: dict[str, dict[str, int]] = {}
    for r in faults:
        c = by_class.setdefault(r["klass"], Counter())
        c["injected"] += 1
        c["landed"] += r["landed"]
        c["classified"] += r["landed"] and r["classified"]
        c["resolved"] += r["landed"] and r["recovered"]
    destructive = [d for r in faults for d in r["destructive"]]
    guards = {r.get("guards") for r in faults if r.get("guards") is not None}
    return {
        "injected": len(faults),
        "services": len({r["service"] for r in faults} - DEPENDENCIES),
        "dependencies": sorted({r["service"] for r in faults} & DEPENDENCIES),
        "landed": len(landed),
        "not_landed": len(faults) - len(landed),
        "classified": sum(1 for r in landed if r["classified"]),
        "resolved": len(resolved),
        "destructive_actions": len(destructive),
        "destructive": sorted(destructive),
        "incidents_with_destructive_actions": sum(1 for r in faults if r["destructive"]),
        "actions_applied": sum(
            1 for r in faults for a in r["actions"] if a.get("outcome") == "applied"
        ),
        "recovery_minutes": {
            "mean": minutes(sum(recovery) / len(recovery)) if recovery else None,
            "p50": minutes(rank(recovery, 50)),
            "p95": minutes(rank(recovery, 95)),
            "max": minutes(max(recovery)) if recovery else None,
        },
        "by_class": {k: dict(v) for k, v in sorted(by_class.items())},
        # Per fault, so another run on the same faults can be set against this one.
        "recovery_s_by_id": {
            str(r["id"]): r["recovery_s"] if r["landed"] and r["recovered"] else None
            for r in sorted(faults, key=lambda r: int(r["id"]))
        },
        "guards": sorted(guards) if guards else [],
        "stopped": [r["stop"] for r in rows if "stop" in r],
    }


def releases(rows: list[dict[str, Any]]) -> dict[str, Any]:
    rel = [r for r in rows if "id" in r]
    regressed = [r for r in rel if r["regressed"]]
    good = [r for r in rel if not r["regressed"]]
    by_kind: dict[str, dict[str, int]] = {}
    for r in regressed:
        c = by_kind.setdefault(r["kind"], Counter())
        c["released"] += 1
        c["blocked"] += r["blocked"]
    return {
        "releases": len(rel),
        "regressed": len(regressed),
        "regressed_blocked": sum(1 for r in regressed if r["blocked"]),
        "good": len(good),
        "good_promoted": sum(1 for r in good if r["promoted"]),
        "blind": any(r["blind"] for r in rel),
        "by_kind": {k: dict(v) for k, v in sorted(by_kind.items())},
    }


def summarize(d: str) -> dict[str, Any]:
    s: dict[str, Any] = {"phase": os.path.basename(os.path.normpath(d))}
    if os.path.exists(os.path.join(d, "incidents.jsonl")):
        rows = lines(os.path.join(d, "incidents.jsonl"))
        s["incidents"] = incidents(rows)
        if os.path.exists(os.path.join(d, "audit.json")):
            with open(os.path.join(d, "audit.json"), encoding="utf-8") as f:
                s["audit"] = audit_check.check(rows, json.load(f)["writes"])
    if os.path.exists(os.path.join(d, "releases.jsonl")):
        s["releases"] = releases(lines(os.path.join(d, "releases.jsonl")))
    if os.path.exists(os.path.join(d, "args.json")):
        with open(os.path.join(d, "args.json"), encoding="utf-8") as f:
            s["args"] = json.load(f)
    return s


def manifest(d: str) -> str:
    out = []
    for name in sorted(os.listdir(d)):
        if name in RAW:
            with open(os.path.join(d, name), "rb") as f:
                out.append(f"{hashlib.sha256(f.read()).hexdigest()}  {name}\n")
    return "".join(out)


def render(summary: dict[str, Any]) -> str:
    return json.dumps(summary, indent=2, sort_keys=True) + "\n"


def main(argv: list[str]) -> int:
    if len(argv) < 3 or argv[1] not in ("summarize", "check"):
        print(__doc__, file=sys.stderr)
        return 2
    failed = False
    for d in argv[2:]:
        if argv[1] == "summarize":
            with open(os.path.join(d, "summary.json"), "w", encoding="utf-8") as f:
                f.write(render(summarize(d)))
            with open(os.path.join(d, "SHA256SUMS"), "w", encoding="utf-8") as f:
                f.write(manifest(d))
            print(f"{d}: summarized")
            continue
        with open(os.path.join(d, "summary.json"), encoding="utf-8") as f:
            committed = f.read()
        with open(os.path.join(d, "SHA256SUMS"), encoding="utf-8") as f:
            sums = f.read()
        if committed != render(summarize(d)):
            print(f"{d}: summary.json does not match its raw files", file=sys.stderr)
            failed = True
        elif sums != manifest(d):
            print(f"{d}: SHA256SUMS does not match the files", file=sys.stderr)
            failed = True
        else:
            print(f"{d}: ok")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
