"""The twelve demo services and what each one calls.

Every role runs from the same image. A step is an HTTP call to another role, a
Redis or Postgres round trip, or a Kafka produce; workers also consume a topic.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class Step:
    kind: str  # "http", "redis", "postgres" or "kafka"
    target: str  # role, dependency name, or topic


@dataclass(frozen=True)
class Role:
    name: str
    steps: tuple[Step, ...] = ()
    consumes: str | None = None
    produces_on_consume: str | None = None
    routes: dict[str, str] = field(default_factory=dict)


def _http(*roles: str) -> tuple[Step, ...]:
    return tuple(Step("http", r) for r in roles)


ROLES: dict[str, Role] = {
    r.name: r
    for r in [
        # The gateway forwards by path, so each branch of the graph gets its own traffic.
        Role(
            "gateway",
            routes={
                "browse": "catalog",
                "cart": "cart",
                "checkout": "checkout",
                "account": "users",
            },
        ),
        Role("catalog", _http("search", "pricing", "inventory")),
        Role("search"),
        Role("pricing", (Step("redis", "redis"),)),
        Role("inventory", (Step("redis", "redis"),)),
        Role("cart", (*_http("pricing"), Step("redis", "redis"))),
        Role("checkout", (*_http("payments", "inventory", "users"), Step("kafka", "orders"))),
        Role("payments", (Step("postgres", "postgres"),)),
        Role("users", (Step("postgres", "postgres"),)),
        Role(
            "orders-consumer",
            (Step("postgres", "postgres"),),
            consumes="orders",
            produces_on_consume="ledger",
        ),
        Role("ledger-worker", (Step("postgres", "postgres"),), consumes="ledger"),
        Role("notify-worker", consumes="orders"),
    ]
}

TOPIC_PARTITIONS = 6
