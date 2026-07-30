from typing import Any, cast

from sentrygrid.act import Actuator, release_params
from sentrygrid.collect import Sources, releases
from sentrygrid.controller import RESOLVE_S, Controller
from sentrygrid.core.model import Action, ActionKind, Signal, SignalKind, View, Workload

T0 = 50_000.0


class FakeSources:
    def __init__(self) -> None:
        self.signals: list[Signal] = []
        self.release = "v1"
        self.ready: tuple[str, ...] = ("users-a",)

    def collect(self, now: float, window: float, healthy: dict[str, str]) -> list[Signal]:
        return [
            Signal(now, s.service, s.kind, s.value, s.target, s.pod, s.release)
            for s in self.signals
        ]

    def view(self, now: float, healthy: dict[str, str]) -> View:
        w = Workload(
            "users",
            replicas=2,
            ready_pods=self.ready,
            min_available=1,
            pods=("users-a", "users-b"),
            release=self.release,
            last_healthy_release=healthy.get("users", ""),
        )
        return View(now, {"users": w})


class FakeActuator:
    def __init__(self) -> None:
        self.applied: list[Action] = []

    def apply(self, a: Action) -> None:
        self.applied.append(a)


def controller(guards: bool = True) -> tuple[Controller, FakeSources, FakeActuator]:
    src, act = FakeSources(), FakeActuator()
    ctl = Controller(cast(Sources, src), cast(Actuator, act), guards=guards, dry_run=False)
    ctl.seed(T0)
    return ctl, src, act


def test_a_crash_looping_pod_is_evicted_once_then_cooled_down() -> None:
    ctl, src, act = controller()
    src.signals = [Signal(0, "users", SignalKind.CRASH_LOOP, pod="users-b")]
    for t in range(0, 50, 10):
        ctl.cycle(T0 + t)
    assert [(a.kind, a.pod) for a in act.applied] == [(ActionKind.EVICT, "users-b")]
    [record] = ctl.snapshot()["incidents"]
    assert (record["klass"], record["actions"]) == ("crash_loop", 1)


def test_without_guards_the_same_incident_is_hit_every_cycle() -> None:
    ctl, src, act = controller(guards=False)
    src.signals = [Signal(0, "users", SignalKind.CRASH_LOOP, pod="users-b")]
    for t in range(0, 50, 10):
        ctl.cycle(T0 + t)
    assert len(act.applied) == 5


def test_an_incident_closes_once_its_signals_age_out_and_stay_gone() -> None:
    ctl, src, _ = controller()
    src.signals = [Signal(0, "users", SignalKind.CRASH_LOOP, pod="users-b")]
    ctl.cycle(T0)
    src.signals = []
    ctl.cycle(T0 + 60)
    assert ctl.snapshot()["incidents"][0]["closed"] is None
    ctl.cycle(T0 + 60 + RESOLVE_S + 40)
    assert ctl.snapshot()["incidents"][0]["closed"] == T0 + 60 + RESOLVE_S + 40


def test_a_new_release_is_not_healthy_just_because_the_service_was_quiet() -> None:
    ctl, src, act = controller()
    src.ready = ("users-a", "users-b")
    ctl.cycle(T0 + 400)
    src.release = "v2"
    ctl.cycle(T0 + 410)
    assert ctl.healthy["users"] == "v1"
    src.signals = [
        Signal(0, "users", SignalKind.ROLLOUT, release="v2"),
        Signal(0, "users", SignalKind.AVAILABILITY, 0.7),
    ]
    ctl.cycle(T0 + 420)
    assert [(a.kind, a.release) for a in act.applied] == [(ActionKind.ROLLBACK, "v1")]


def history(*versions: dict[str, str]) -> list[dict[str, Any]]:
    return [
        {"source": {"helm": {"parameters": [{"name": k, "value": v} for k, v in p.items()]}}}
        for p in versions
    ]


def test_rollback_restores_every_parameter_of_the_healthy_release() -> None:
    h = history(
        {
            "release.users.version": "v3",
            "release.users.latencyMs": "0",
            "release.cart.version": "v2",
        },
        {"release.users.version": "v4", "release.users.errorRate": "0.3"},
    )
    assert release_params(h, "users", "v3") == [
        {"name": "release.users.version", "value": "v3"},
        {"name": "release.users.latencyMs", "value": "0"},
    ]
    assert release_params(h, "users", "v1") == []
    assert releases(h[0]) == {"users": "v3", "cart": "v2"}


def test_a_new_incident_on_the_same_service_gets_a_fresh_budget() -> None:
    ctl, src, act = controller()
    src.signals = [Signal(0, "users", SignalKind.CRASH_LOOP, pod="users-b")]
    # Five tries, spaced past the eviction cooldown: the budget allows four.
    for t in range(0, 350, 70):
        ctl.cycle(T0 + t)
    assert len(act.applied) == 4
    src.signals = []
    ctl.cycle(T0 + 500)
    assert ctl.snapshot()["incidents"][0]["closed"] is not None
    src.signals = [Signal(0, "users", SignalKind.CRASH_LOOP, pod="users-b")]
    ctl.cycle(T0 + 600)
    assert len(act.applied) == 5
