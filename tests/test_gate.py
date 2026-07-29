from sentrygrid.core.gate import Limits, Measured, evaluate

L = Limits()
STABLE = Measured(requests=900, availability=1.0, p99_s=0.08, cpu_per_request=0.01, saturation=0.3)
GOOD = Measured(requests=450, availability=0.999, p99_s=0.09, cpu_per_request=0.011, saturation=0.3)


def test_a_release_that_matches_stable_is_promoted() -> None:
    assert evaluate(GOOD, STABLE, worker=False, limits=L) == []


def test_each_regression_is_named() -> None:
    cases = {
        "availability": Measured(requests=450, availability=0.95, p99_s=0.09),
        "p99": Measured(requests=450, availability=1.0, p99_s=0.4),
        "CPU per request": Measured(
            requests=450, availability=1.0, p99_s=0.09, cpu_per_request=0.03
        ),
        "restarted": Measured(restarts=3, ready=False),
    }
    for word, canary in cases.items():
        assert any(word in r for r in evaluate(canary, STABLE, worker=False, limits=L)), word


def test_a_canary_with_no_traffic_is_not_promoted() -> None:
    reasons = evaluate(Measured(), STABLE, worker=False, limits=L)
    assert any("fewer than" in r for r in reasons)
    assert any("no availability" in r for r in reasons)


def test_a_slow_worker_canary_is_blocked_even_while_it_keeps_up() -> None:
    stable = Measured(lag=0, consumed=600, consume_p99_s=0.008)
    slow = Measured(lag=0, consumed=300, consume_p99_s=0.07)
    same = Measured(lag=0, consumed=300, consume_p99_s=0.01)
    assert evaluate(slow, stable, worker=True, limits=L)
    assert evaluate(same, stable, worker=True, limits=L) == []


def test_a_worker_canary_is_judged_on_lag_and_consumption() -> None:
    keeping_up = Measured(lag=20, consumed=300, consume_p99_s=0.01)
    assert evaluate(keeping_up, Measured(), worker=True, limits=L) == []
    assert evaluate(Measured(lag=5000, consumed=30), Measured(), worker=True, limits=L)
    assert evaluate(Measured(), Measured(), worker=True, limits=L)


def test_the_release_plan_is_fifteen_regressions_and_ten_good() -> None:
    from collections import Counter

    from sentrygrid.qualify import build

    plan = build(seed=11)
    assert Counter(r.regressed for r in plan) == {True: 15, False: 10}
    assert build(seed=11) == plan
    slow = [r for r in plan if r.kind == "slow_consumer"]
    assert {r.service for r in slow} <= {"orders-consumer", "ledger-worker", "notify-worker"}
