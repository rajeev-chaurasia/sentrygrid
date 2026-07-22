from hypothesis import given
from hypothesis import strategies as st

from sentrygrid.core.guard import Guard, Limits
from sentrygrid.core.model import (
    Action,
    ActionKind,
    Incident,
    IncidentClass,
    Signal,
    SignalKind,
    View,
    Workload,
)
from sentrygrid.core.plan import plan

NOW = 10_000.0


def workload(name: str = "pricing", **kw: object) -> Workload:
    base: dict[str, object] = {
        "replicas": 2,
        "ready_pods": (f"{name}-a", f"{name}-b"),
        "min_available": 1,
        "pods": (f"{name}-a", f"{name}-b"),
        "release": "v2",
        "last_healthy_release": "v1",
    }
    base.update(kw)
    return Workload(name=name, **base)  # type: ignore[arg-type]


def incident(service: str, klass: IncidentClass, *evidence: Signal) -> Incident:
    return Incident(service=service, klass=klass, opened=NOW, evidence=evidence)


def test_a_bad_release_is_rolled_back_to_the_last_healthy_one() -> None:
    view = View(NOW, {"pricing": workload()})
    [a] = plan(incident("pricing", IncidentClass.ROLLOUT), view)
    assert (a.kind, a.release) == (ActionKind.ROLLBACK, "v1")


def test_a_cache_that_hangs_is_restarted_but_postgres_is_not() -> None:
    redis = workload(
        "redis", replicas=1, ready_pods=("redis-a",), pods=("redis-a",), min_available=0
    )
    pg = workload(
        "postgres",
        infra=True,
        replicas=1,
        ready_pods=("pg-a",),
        pods=("pg-a",),
        min_available=0,
        stateful=True,
    )
    view = View(NOW, {"redis": redis, "postgres": pg})
    guard = Guard()
    [restart_redis] = plan(incident("redis", IncidentClass.DEPENDENCY), view)
    [restart_pg] = plan(incident("postgres", IncidentClass.DEPENDENCY), view)
    assert guard.check(restart_redis, view).allowed
    verdict = guard.check(restart_pg, view)
    assert not verdict.allowed and "lose" in verdict.reason


def test_an_unmanaged_service_is_held_for_a_human() -> None:
    [a] = plan(incident("kafka", IncidentClass.DEPENDENCY), View(NOW))
    assert a.kind == ActionKind.HOLD


def test_only_one_stuck_replica_goes_at_a_time() -> None:
    view = View(NOW, {"pricing": workload()})
    stuck = [Signal(NOW, "pricing", SignalKind.STUCK, pod=p) for p in ("pricing-a", "pricing-b")]
    actions = plan(incident("pricing", IncidentClass.DEPENDENCY, *stuck), view)
    guard = Guard()
    allowed = []
    for a in actions:
        v = guard.check(a, view)
        if v.allowed:
            guard.record(v.action, NOW)
            allowed.append(a)
    assert len(allowed) == 1


def test_scaling_stops_at_the_partition_count_for_consumers() -> None:
    w = workload("orders-consumer", replicas=5, consumer=True)
    view = View(NOW, {"orders-consumer": w})
    [a] = plan(incident("orders-consumer", IncidentClass.SATURATION), view)
    assert Guard().check(a, view).action.replicas == 6


kinds = st.sampled_from([k for k in ActionKind if k != ActionKind.HOLD])
pods = st.sampled_from(["svc-a", "svc-b", "svc-c", "other-a"])


@st.composite
def worlds(draw: st.DrawFn) -> tuple[Workload, list[tuple[float, Action]]]:
    all_pods = ("svc-a", "svc-b", "svc-c")[: draw(st.integers(1, 3))]
    w = Workload(
        name="svc",
        replicas=len(all_pods),
        ready_pods=tuple(p for p in all_pods if draw(st.booleans())),
        min_available=draw(st.integers(0, 2)),
        stateful=draw(st.booleans()),
        consumer=draw(st.booleans()),
        pods=all_pods,
        release=draw(st.sampled_from(["v1", "v2"])),
        last_healthy_release=draw(st.sampled_from(["", "v1", "v2"])),
    )
    actions = []
    t = NOW
    for _ in range(draw(st.integers(1, 30))):
        t += draw(st.floats(0, 200))
        actions.append(
            (
                t,
                Action(
                    draw(kinds),
                    "svc",
                    draw(st.sampled_from(["i1", "i2"])),
                    "property test",
                    replicas=draw(st.integers(0, 12)),
                    pod=draw(pods),
                    release=draw(st.sampled_from(["v1", "v2", "v3"])),
                ),
            )
        )
    return w, actions


@given(worlds())
def test_no_allowed_action_breaks_a_bound(
    world: tuple[Workload, list[tuple[float, Action]]],
) -> None:
    w, actions = world
    limits = Limits()
    guard = Guard(limits)
    done: list[tuple[float, Action]] = []
    for t, a in actions:
        v = guard.check(a, View(t, {"svc": w}))
        if not v.allowed:
            continue
        b = v.action
        guard.record(b, t)
        if b.kind in (ActionKind.EVICT, ActionKind.RESTART):
            assert not w.stateful
            assert b.pod in w.pods
            assert w.ready - (b.pod in w.ready_pods) >= w.min_available
        if b.kind == ActionKind.SCALE:
            assert (
                w.replicas
                < b.replicas
                <= (limits.partitions if w.consumer else limits.max_replicas)
            )
        if b.kind == ActionKind.ROLLBACK:
            assert b.release == w.last_healthy_release != w.release
        if done:
            assert t - done[-1][0] >= limits.settle_s
        same = [d for d in done if d[1].kind == b.kind]
        if same:
            assert t - same[-1][0] >= limits.cooldown_s[b.kind]
        done.append((t, b))
    for inc in ("i1", "i2"):
        assert sum(a.incident == inc for _, a in done) <= limits.budget_per_incident


def test_a_blamed_service_with_no_stuck_replica_is_held_not_restarted() -> None:
    view = View(NOW, {"cart": workload("cart")})
    [a] = plan(incident("cart", IncidentClass.DEPENDENCY), view)
    assert a.kind == ActionKind.HOLD


def test_many_incidents_at_once_hold_every_action() -> None:
    view = View(NOW, {"pricing": workload()}, open_incidents=4)
    stuck = Signal(NOW, "pricing", SignalKind.STUCK, pod="pricing-a")
    [a] = plan(incident("pricing", IncidentClass.DEPENDENCY, stuck), view)
    v = Guard().check(a, view)
    assert not v.allowed and "cluster-wide" in v.reason
