from typing import Any

import pytest

from sentrygrid.chaos.inject import spike_rate


def fake(cpu: float, rps: float, capacity: float) -> Any:
    def query(q: str) -> list[dict[str, Any]]:
        v = cpu if "process_cpu" in q else rps if "sg_requests_total" in q else capacity
        return [{"value": [0, str(v)]}]

    return query


def test_spike_brings_demand_to_the_asked_multiple_of_capacity() -> None:
    # 0.3 CPU for 20 requests/s is 0.015 per request, and each spike request
    # adds 0.02; 1.5 times 1.0 core needs 1.2 more cores, so 1.2 / 0.035.
    assert spike_rate(fake(0.3, 20, 1.0), "shop", "catalog", 1.5) == 34


def test_a_cheaper_service_needs_a_larger_spike() -> None:
    assert spike_rate(fake(0.1, 20, 1.0), "shop", "search", 1.5) > spike_rate(
        fake(0.3, 20, 1.0), "shop", "catalog", 1.5
    )


def test_no_traffic_is_an_error_not_a_zero_spike() -> None:
    with pytest.raises(RuntimeError):
        spike_rate(fake(0.3, 0, 1.0), "shop", "catalog", 1.5)
