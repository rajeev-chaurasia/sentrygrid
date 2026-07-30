import pytest

from sentrygrid.core.diagnose import diagnose
from sentrygrid.core.model import IncidentClass, Signal, SignalKind

K = SignalKind
NOW = 1000.0


def sig(service: str, kind: SignalKind, **kw: object) -> Signal:
    return Signal(at=kw.pop("at", NOW - 10), service=service, kind=kind, **kw)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("signals", "service", "klass", "victims"),
    [
        pytest.param(
            [
                sig("search", K.SATURATION, value=0.97),
                sig("search", K.LATENCY, value=0.9),
                sig("catalog", K.LATENCY, value=1.1),
                sig("catalog", K.DOWNSTREAM, target="search", value=40),
                sig("gateway", K.DOWNSTREAM, target="catalog", value=40),
                sig("gateway", K.LATENCY, value=1.2),
            ],
            "search",
            IncidentClass.SATURATION,
            ("catalog", "gateway"),
            id="slow upstreams are filed against the saturated service",
        ),
        pytest.param(
            [
                sig("pricing", K.DOWNSTREAM, target="redis", value=50),
                sig("inventory", K.DOWNSTREAM, target="redis", value=45),
                sig("catalog", K.DOWNSTREAM, target="pricing", value=30),
                sig("catalog", K.AVAILABILITY, value=0.4),
                sig("cart", K.AVAILABILITY, value=0.5),
                sig("cart", K.DOWNSTREAM, target="redis", value=20),
            ],
            "redis",
            IncidentClass.DEPENDENCY,
            ("cart", "catalog"),
            id="a hung cache is blamed through the services between it and the symptom",
        ),
        pytest.param(
            [
                sig("pricing", K.STUCK, pod="pricing-a"),
                sig("catalog", K.DOWNSTREAM, target="pricing", value=25),
                sig("catalog", K.AVAILABILITY, value=0.7),
            ],
            "pricing",
            IncidentClass.DEPENDENCY,
            ("catalog",),
            id="a wedged replica is a dependency incident on its service",
        ),
        pytest.param(
            [
                sig("users", K.CRASH_LOOP, pod="users-b"),
                sig("users", K.UNREADY, pod="users-b"),
            ],
            "users",
            IncidentClass.CRASH_LOOP,
            (),
            id="a crash loop with no new release",
        ),
        pytest.param(
            [
                sig("payments", K.ROLLOUT, release="v7", at=NOW - 120),
                sig("payments", K.CRASH_LOOP, pod="payments-new"),
                sig("checkout", K.DOWNSTREAM, target="payments", value=12),
                sig("checkout", K.AVAILABILITY, value=0.8),
            ],
            "payments",
            IncidentClass.ROLLOUT,
            ("checkout",),
            id="a crash loop right after a release is the release",
        ),
        pytest.param(
            [sig("orders-consumer", K.LAG, value=9000)],
            "orders-consumer",
            IncidentClass.SATURATION,
            (),
            id="consumers behind their topic",
        ),
    ],
)
def test_incidents_are_filed_against_the_cause(
    signals: list[Signal], service: str, klass: IncidentClass, victims: tuple[str, ...]
) -> None:
    [incident] = diagnose(signals, NOW)
    assert (incident.service, incident.klass, incident.victims) == (service, klass, victims)


def test_signals_older_than_the_window_are_ignored() -> None:
    assert diagnose([sig("search", K.SATURATION, at=NOW - 600)], NOW) == []


def test_a_symptom_that_has_stopped_opens_nothing_even_inside_the_window() -> None:
    # Acting on a symptom that is over is how a reset cluster gets scaled
    # back up for an incident that already ended.
    assert diagnose([sig("ledger-worker", K.LAG, at=NOW - 90)], NOW) == []


def test_a_release_with_no_symptom_opens_nothing() -> None:
    assert diagnose([sig("search", K.ROLLOUT, release="v2")], NOW) == []


def test_a_blame_cycle_stops() -> None:
    signals = [
        sig("a", K.AVAILABILITY),
        sig("a", K.DOWNSTREAM, target="b", value=5),
        sig("b", K.DOWNSTREAM, target="a", value=5),
    ]
    assert [i.service for i in diagnose(signals, NOW)] == ["b"]


def test_blame_from_an_earlier_outage_does_not_redirect_a_new_one() -> None:
    # Two minutes ago callers failed on redis; now checkout fails on payments.
    signals = [
        sig("cart", K.DOWNSTREAM, target="redis", value=80, at=NOW - 120),
        sig("checkout", K.DOWNSTREAM, target="redis", value=80, at=NOW - 120),
        sig("checkout", K.DOWNSTREAM, target="payments", value=20),
        sig("checkout", K.AVAILABILITY, value=0.6),
    ]
    [incident] = diagnose(signals, NOW)
    assert incident.service == "payments"


def test_a_saturated_service_keeps_the_blame_for_its_own_slow_calls() -> None:
    # Out of CPU, checkout's calls to payments look slow too; payments is fine.
    signals = [
        sig("checkout", K.SATURATION, value=1.0),
        sig("checkout", K.LATENCY, value=2.0),
        sig("checkout", K.DOWNSTREAM, target="payments", value=40),
        sig("gateway", K.DOWNSTREAM, target="checkout", value=30),
        sig("gateway", K.LATENCY, value=2.1),
    ]
    [incident] = diagnose(signals, NOW)
    assert (incident.service, incident.klass) == ("checkout", IncidentClass.SATURATION)
    assert incident.victims == ("gateway",)
