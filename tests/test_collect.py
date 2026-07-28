from typing import Any

from sentrygrid.collect import Sources
from sentrygrid.core.model import SignalKind

NOW = 1_800_000_000.0


def iso(t: float) -> str:
    from datetime import UTC, datetime

    return datetime.fromtimestamp(t, UTC).isoformat().replace("+00:00", "Z")


class Core:
    def __init__(self, events: list[dict[str, Any]], pods: list[dict[str, Any]]) -> None:
        self.events, self.pod_list = events, pods

    def list_namespaced_event(self, ns: str) -> dict[str, Any]:
        return {"items": self.events}

    def list_namespaced_pod(self, ns: str) -> dict[str, Any]:
        return {"items": self.pod_list}


def pod(name: str, deleting: bool) -> dict[str, Any]:
    meta: dict[str, Any] = {"name": name, "labels": {"app": "notify-worker"}}
    if deleting:
        meta["deletionTimestamp"] = iso(NOW - 2)
    return {"metadata": meta, "status": {"startTime": iso(NOW - 3600)}}


def readiness_failed(name: str) -> dict[str, Any]:
    return {
        "involvedObject": {"kind": "Pod", "name": name},
        "reason": "Unhealthy",
        "message": "Readiness probe failed: connection refused",
        "lastTimestamp": iso(NOW - 1),
    }


def sources(core: Core) -> Sources:
    s = Sources("shop", "http://prometheus", "http://tempo", "shop")
    s.started = NOW - 600
    s.core = core  # type: ignore[assignment]
    return s


def test_a_pod_being_stopped_is_not_unready() -> None:
    core = Core(
        [readiness_failed("old"), readiness_failed("live")], [pod("old", True), pod("live", False)]
    )
    signals = sources(core).pod_signals(NOW, 180)
    assert [(s.kind, s.pod) for s in signals] == [(SignalKind.UNREADY, "live")]
