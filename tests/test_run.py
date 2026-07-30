import time
from typing import Any

import pytest

from sentrygrid.chaos import run


def test_settle_waits_for_the_last_open_incident_to_close(monkeypatch: pytest.MonkeyPatch) -> None:
    states: Any = iter(
        [
            {"incidents": [{"closed": None}, {"closed": 1.0}], "actions": []},
            {"incidents": [{"closed": None}], "actions": []},
            {"incidents": [{"closed": 2.0}], "actions": []},
        ]
    )
    calls: list[Any] = []

    def state(url: str) -> dict[str, Any]:
        calls.append(url)
        return next(states)

    monkeypatch.setattr(run, "controller_state", state)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    run.settle("http://controller", 240)
    assert len(calls) == 3


def test_settle_gives_up_at_its_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "controller_state", lambda url: {"incidents": [{"closed": None}]})
    clock = iter(range(0, 10_000, 10))
    monkeypatch.setattr(time, "time", lambda: float(next(clock)))
    monkeypatch.setattr(time, "sleep", lambda s: None)
    assert run.settle("http://controller", 60) <= 100
