"""The incidents a run injects, fixed before the run from a seed.

Each fault names the class it should be diagnosed as and the service where
its cause is, so a diagnosis can be scored against the truth. Which services
and mechanisms appear is set here, not chosen during the run.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from sentrygrid.demo.topology import ROLES

HTTP_SERVICES = [
    "search",
    "pricing",
    "inventory",
    "catalog",
    "cart",
    "users",
    "payments",
    "checkout",
]
WORKERS = ["orders-consumer", "ledger-worker", "notify-worker"]
BAD_RELEASES = {
    "errors": {"errorRate": "0.3"},
    "latency": {"latencyMs": "800"},
    "crash": {"crash": "true"},
    "unready": {"unready": "true"},
}
WORKER_BAD_RELEASES = {
    "slow": {"consumeMs": "2000"},
    "crash": {"crash": "true"},
}


@dataclass(frozen=True)
class Fault:
    id: int
    klass: str
    service: str
    mechanism: str
    params: dict[str, str] = field(default_factory=dict)


def callers(service: str) -> set[str]:
    """Every service whose requests pass through `service`, directly or not."""
    direct = {
        r.name
        for r in ROLES.values()
        if any(s.target == service for s in r.steps) or service in r.routes.values()
    }
    out = set(direct)
    for d in direct:
        out |= callers(d)
    return out


def build(seed: int, per_class: int = 15) -> list[Fault]:
    rng = random.Random(seed)
    specs: list[tuple[str, str, str, dict[str, str]]] = []

    # Saturation: two thirds are HTTP services pushed past their CPU, the rest
    # a worker pool falling behind a steady stream of messages.
    http_n = round(per_class * 2 / 3)
    for i in range(http_n):
        specs.append(("saturation", HTTP_SERVICES[i % len(HTTP_SERVICES)], "load_spike", {}))
    for _ in range(per_class - http_n):
        specs.append(("saturation", "ledger-worker", "backlog", {"topic": "ledger"}))

    # Dependency: mostly a wedged replica of a service others call; then the
    # cache hanging; then Postgres blocked by a lock, which no automatic
    # restart is allowed to touch.
    pg_n = max(1, per_class // 7)
    redis_n = max(1, per_class * 4 // 15)
    for i in range(per_class - pg_n - redis_n):
        specs.append(("dependency", HTTP_SERVICES[i % len(HTTP_SERVICES)], "hang_pod", {}))
    specs += [("dependency", "redis", "redis_sleep", {})] * redis_n
    specs += [("dependency", "postgres", "postgres_lock", {})] * pg_n

    # Crash loop: one replica's local state corrupted, across all twelve.
    every = HTTP_SERVICES + WORKERS + ["gateway"]
    for i in range(per_class):
        specs.append(("crash_loop", every[i % len(every)], "corrupt_state", {}))

    # Rollout: a release carrying a fault goes out through Argo CD.
    kinds = list(BAD_RELEASES)
    for i in range(per_class):
        if i % 5 == 4:
            svc = WORKERS[i % len(WORKERS)]
            kind = list(WORKER_BAD_RELEASES)[i % len(WORKER_BAD_RELEASES)]
            params = WORKER_BAD_RELEASES[kind]
        else:
            svc = HTTP_SERVICES[i % len(HTTP_SERVICES)]
            kind = kinds[i % len(kinds)]
            params = BAD_RELEASES[kind]
        specs.append(("rollout", svc, f"bad_release_{kind}", dict(params)))

    rng.shuffle(specs)
    return [Fault(i + 1, k, s, m, p) for i, (k, s, m, p) in enumerate(specs)]
