from script.audit_check import check, writes


def entry(t: str, method: str, resource: str) -> dict[str, object]:
    return {"timestamp": t, "protoPayload": {"methodName": method, "resourceName": resource}}


LOG = writes(
    [
        entry(
            "2026-12-01T10:00:05Z",
            "io.k8s.core.v1.pods.eviction.create",
            "core/v1/namespaces/shop/pods/users-b/eviction",
        ),
        entry(
            "2026-12-01T10:05:00Z",
            "io.k8s.apps.v1.deployments.scale.patch",
            "apps/v1/namespaces/shop/deployments/search/scale",
        ),
        entry(
            "2026-12-01T10:09:00Z",
            "io.k8s.core.v1.pods.eviction.create",
            "core/v1/namespaces/shop/pods/redis-x/eviction",
        ),
        entry(
            "2026-12-01T10:00:01Z",
            "io.k8s.core.v1.pods.get",
            "core/v1/namespaces/shop/pods/users-b",
        ),
    ]
)
T = LOG[0]["at"]


def test_every_judged_action_is_found_and_the_rest_is_listed() -> None:
    rows = [
        {
            "id": 1,
            "actions": [
                {
                    "kind": "evict",
                    "pod": "users-b",
                    "service": "users",
                    "at": T - 2,
                    "outcome": "applied",
                }
            ],
        },
        {
            "id": 2,
            "actions": [
                {"kind": "scale", "service": "search", "at": T + 296, "outcome": "applied"}
            ],
        },
    ]
    result = check(rows, LOG)
    assert result["controller_writes"] == 3
    assert result["matched"] == 2
    assert result["writes_no_judged_action_explains"] == [
        "io.k8s.core.v1.pods.eviction.create core/v1/namespaces/shop/pods/redis-x/eviction"
        f" at {T + 535:.0f}"
    ]
    assert result["judged_actions_missing_from_the_log"] == []
