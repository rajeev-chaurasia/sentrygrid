from typing import Any

from sentrygrid.runbook import STEP_WAIT_S, Runbook


class Fake(Runbook):
    def __init__(self) -> None:
        self.progress = {}
        self.log = []
        self.alerts: list[dict[str, str]] = []
        self.ran: list[tuple[str, str]] = []

    def firing(self) -> list[dict[str, str]]:
        return self.alerts

    def run(self, action: str, target: str) -> None:
        self.ran.append((action, target))


def test_steps_run_in_order_with_a_wait_between_them() -> None:
    rb = Fake()
    rb.alerts = [{"alertname": "SGAvailabilityLow", "app": "catalog"}]
    for t in [0, 60, STEP_WAIT_S, STEP_WAIT_S + 60, 2 * STEP_WAIT_S, 3 * STEP_WAIT_S]:
        rb.cycle(float(t))
    assert rb.ran == [("restart", "catalog"), ("rollback", "catalog"), ("scale", "catalog")]


def test_a_cleared_alert_starts_over() -> None:
    rb = Fake()
    alert: dict[str, Any] = {"alertname": "SGSaturated", "app": "search"}
    rb.alerts = [alert]
    rb.cycle(0.0)
    rb.alerts = []
    rb.cycle(10.0)
    rb.alerts = [alert]
    rb.cycle(20.0)
    assert rb.ran == [("scale", "search"), ("scale", "search")]
