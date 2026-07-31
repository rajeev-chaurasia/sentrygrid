import json
import os
from pathlib import Path

import pytest

from script import readme_numbers, validate_evidence


def incident(i: int, klass: str, landed: bool, recovered: bool, **kw: object) -> dict[str, object]:
    row: dict[str, object] = {
        "id": i,
        "klass": klass,
        "service": f"svc{i % 3}",
        "landed": landed,
        "recovered": recovered,
        "recovery_s": 60.0 * i if recovered else None,
        "classified": True,
        "destructive": [],
        "actions": [{"outcome": "applied"}],
        "guards": True,
    }
    row.update(kw)
    return row


def write(d: Path, name: str, rows: list[dict[str, object]]) -> None:
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text("".join(json.dumps(r) + "\n" for r in rows))


def test_incident_summary_counts_only_landed_faults(tmp_path: Path) -> None:
    d = tmp_path / "incidents"
    write(
        d,
        "incidents.jsonl",
        [
            incident(1, "rollout", True, True),
            incident(2, "rollout", True, False),
            incident(3, "dependency", False, False),
            incident(4, "dependency", True, True, destructive=["restart of stateful postgres"]),
        ],
    )
    s = validate_evidence.summarize(str(d))["incidents"]
    assert (s["injected"], s["landed"], s["resolved"], s["destructive_actions"]) == (4, 3, 2, 1)
    assert s["recovery_minutes"] == {"mean": 2.5, "p50": 1.0, "p95": 4.0, "max": 4.0}
    assert s["by_class"]["dependency"] == {
        "injected": 2,
        "landed": 1,
        "classified": 1,
        "resolved": 1,
    }


def test_a_hand_edited_summary_fails_the_check(tmp_path: Path) -> None:
    d = tmp_path / "run"
    write(d, "incidents.jsonl", [incident(1, "rollout", True, True)])
    assert validate_evidence.main(["v", "summarize", str(d)]) == 0
    assert validate_evidence.main(["v", "check", str(d)]) == 0
    summary = json.loads((d / "summary.json").read_text())
    summary["incidents"]["resolved"] = 60
    (d / "summary.json").write_text(validate_evidence.render(summary))
    assert validate_evidence.main(["v", "check", str(d)]) == 1


def test_a_changed_raw_file_fails_the_manifest(tmp_path: Path) -> None:
    d = tmp_path / "run"
    write(d, "incidents.jsonl", [incident(1, "rollout", True, True)])
    validate_evidence.main(["v", "summarize", str(d)])
    (d / "args.json").write_text("[]")
    assert validate_evidence.main(["v", "check", str(d)]) == 1


def test_the_readme_table_is_rendered_from_summaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    d = tmp_path / "evidence" / "releases"
    rows = [
        {
            "id": 1,
            "regressed": True,
            "kind": "errors",
            "blocked": True,
            "promoted": False,
            "blind": False,
        },
        {
            "id": 2,
            "regressed": False,
            "kind": "good",
            "blocked": False,
            "promoted": True,
            "blind": False,
        },
    ]
    write(d, "releases.jsonl", rows)
    validate_evidence.main(["v", "summarize", str(d)])
    Path("README.md").write_text(f"x\n{readme_numbers.START}\n{readme_numbers.END}\ny\n")
    assert readme_numbers.main(["r", "--check"]) == 1
    assert readme_numbers.main(["r"]) == 0
    assert readme_numbers.main(["r", "--check"]) == 0
    text = Path("README.md").read_text()
    assert "**1 of 1 regressed releases blocked**" in text
    assert os.path.exists("README.md")


def test_the_runbook_is_compared_with_sentrygrid_on_the_same_incidents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    # SentryGrid: 1 in 60 s, 2 in 120 s, 3 not recovered, 4 not in the runbook run.
    write(
        tmp_path / "evidence" / "incidents",
        "incidents.jsonl",
        [
            incident(1, "rollout", True, True),
            incident(2, "rollout", True, True),
            incident(3, "dependency", True, False),
            incident(4, "dependency", True, True),
        ],
    )
    # The runbook: 1 in 600 s, 2 not recovered, 3 in 900 s.
    write(
        tmp_path / "evidence" / "recovery-runbook",
        "incidents.jsonl",
        [
            incident(1, "rollout", True, True, recovery_s=600.0),
            incident(2, "rollout", True, False),
            incident(3, "dependency", True, True, recovery_s=900.0),
        ],
    )
    for d in ("incidents", "recovery-runbook"):
        validate_evidence.main(["v", "summarize", f"evidence/{d}"])
    Path("README.md").write_text(f"x\n{readme_numbers.START}\n{readme_numbers.END}\ny\n")
    assert readme_numbers.main(["r"]) == 0
    text = Path("README.md").read_text()
    [row] = [line for line in text.splitlines() if line.startswith("| `recovery-runbook`")]
    assert "the same 3 incidents" in row
    assert "runbook recovered 2 of 3" in row
    assert "SentryGrid recovered 2 of 3" in row
    # Only incident 1 was recovered by both: 600 s against 60 s.
    assert "runbook 10.0 min, SentryGrid 1.0 min" in row
