from collections import Counter

from sentrygrid.chaos.faults import build, callers


def test_sixty_faults_fifteen_per_class_across_twelve_services() -> None:
    plan = build(seed=7)
    assert len(plan) == 60
    assert Counter(f.klass for f in plan) == {
        "saturation": 15,
        "dependency": 15,
        "crash_loop": 15,
        "rollout": 15,
    }
    services = {f.service for f in plan} - {"redis", "postgres"}
    assert len(services) == 12


def test_the_same_seed_gives_the_same_run() -> None:
    assert build(seed=7) == build(seed=7)
    assert build(seed=7) != build(seed=8)


def test_callers_follow_the_graph_up_to_the_gateway() -> None:
    assert callers("redis") >= {"pricing", "inventory", "cart", "catalog", "gateway", "checkout"}
    assert callers("gateway") == set()
