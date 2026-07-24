"""Render the README's results table from evidence/*/summary.json.

    uv run python -m script.readme_numbers          # rewrite the table
    uv run python -m script.readme_numbers --check  # fail if the README is stale

No number in the README is typed by hand: every cell comes from a summary the
validator recomputed from raw files.
"""

from __future__ import annotations

import glob
import json
import sys
from typing import Any

START = "<!-- results:start -->"
END = "<!-- results:end -->"


def incidents_row(s: dict[str, Any]) -> str:
    i = s["incidents"]
    classes = ", ".join(f"{k.replace('_', ' ')} {v['injected']}" for k, v in i["by_class"].items())
    cells = [f"{i['injected']} injected incidents across {i['services']} services ({classes})"]
    if i["guards"] == [False]:
        cells.append("**cooldowns, budgets and every other guard switched off**")
    if i["not_landed"]:
        cells.append(f"{i['not_landed']} faults showed no effect and are not counted")
    cells.append(f"**{i['classified']} of {i['landed']} classified correctly**")
    cells.append(f"**{i['resolved']} of {i['landed']} resolved without intervention**")
    cells.append(f"**{i['destructive_actions']} destructive remediations**")
    r = i["recovery_minutes"]
    if r["mean"] is not None:
        cells.append(f"recovery mean {r['mean']:.1f} min, p50 {r['p50']:.1f}, p95 {r['p95']:.1f}")
    per = "; ".join(
        f"{k.replace('_', ' ')} {v['resolved']}/{v['landed']}" for k, v in i["by_class"].items()
    )
    cells.append(f"resolved by class: {per}")
    if "audit" in s:
        a = s["audit"]
        extra = len(a["writes_no_judged_action_explains"])
        cells.append(
            f"the API server's audit log holds {a['controller_writes']} writes by the controller,"
            f" {extra} of them outside any judged action"
        )
    return "; ".join(cells)


def releases_row(s: dict[str, Any]) -> str:
    r = s["releases"]
    cells = [f"{r['releases']} canary releases ({r['regressed']} regressed, {r['good']} good)"]
    if r["blind"]:
        cells.append("**gate set to promote every canary**")
    cells.append(f"**{r['regressed_blocked']} of {r['regressed']} regressed releases blocked**")
    cells.append(f"{r['good_promoted']} of {r['good']} good releases promoted")
    per = ", ".join(
        f"{k.replace('_', ' ')} {v['blocked']}/{v['released']}" for k, v in r["by_kind"].items()
    )
    cells.append(f"blocked by kind: {per}")
    return "; ".join(cells)


def table() -> str:
    out = [START, "| Run | Result |", "|---|---|"]
    for path in sorted(glob.glob("evidence/*/summary.json")):
        with open(path, encoding="utf-8") as f:
            s = json.load(f)
        if "incidents" in s:
            out.append(f"| `{s['phase']}` | {incidents_row(s)} |")
        if "releases" in s:
            out.append(f"| `{s['phase']}` | {releases_row(s)} |")
    out.append("")
    out.append(
        "Rendered by `uv run python -m script.readme_numbers` from `evidence/*/summary.json`;"
        " CI fails if this table and the evidence disagree."
    )
    out.append(END)
    return "\n".join(out)


def main(argv: list[str]) -> int:
    with open("README.md", encoding="utf-8") as f:
        readme = f.read()
    if START not in readme or END not in readme:
        print("README.md has no results markers", file=sys.stderr)
        return 1
    head, rest = readme.split(START, 1)
    _, tail = rest.split(END, 1)
    updated = head + table() + tail
    if "--check" in argv[1:]:
        if updated != readme:
            print(
                "README.md results do not match the evidence; rerun readme_numbers", file=sys.stderr
            )
            return 1
        return 0
    with open("README.md", "w", encoding="utf-8") as f:
        f.write(updated)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
