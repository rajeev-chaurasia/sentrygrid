"""Whether a canary release may be promoted, from what it and stable measured.

A missing measurement is missing evidence, not a zero: a canary that served
no traffic, or whose metrics never arrived, is not promoted.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Limits:
    min_requests: float = 50.0
    min_availability: float = 0.99
    p99_ratio: float = 1.5
    p99_floor_s: float = 0.25
    max_lag: float = 500.0
    # A worker that keeps up can still be slower per message; this is the
    # least extra time per message worth blocking a release for.
    consume_p99_floor_s: float = 0.05
    cpu_per_request_ratio: float = 1.5
    max_saturation: float = 0.8


@dataclass(frozen=True)
class Measured:
    """One track's numbers over the soak; None when there is no data."""

    requests: float | None = None
    availability: float | None = None
    p99_s: float | None = None
    lag: float | None = None
    consumed: float | None = None
    consume_p99_s: float | None = None
    cpu_per_request: float | None = None
    saturation: float | None = None
    restarts: float = 0.0
    ready: bool = True


def evaluate(canary: Measured, stable: Measured, worker: bool, limits: Limits) -> list[str]:
    """Every reason to block the release; an empty list means promote."""
    why: list[str] = []
    if canary.restarts > 0:
        why.append(f"canary restarted {canary.restarts:g} times")
    if not canary.ready:
        why.append("canary never became ready")
    if worker:
        if canary.consumed is None or canary.consumed <= 0:
            why.append("canary consumed nothing")
        if canary.lag is None:
            why.append("no lag measurement for the canary")
        elif canary.lag > limits.max_lag:
            why.append(f"canary lag {canary.lag:g} above {limits.max_lag:g}")
        if canary.consume_p99_s is None:
            why.append("no time per message measured for the canary")
        else:
            limit = max(limits.consume_p99_floor_s, limits.p99_ratio * (stable.consume_p99_s or 0))
            if canary.consume_p99_s > limit:
                why.append(f"canary p99 per message {canary.consume_p99_s:.3f}s above {limit:.3f}s")
    else:
        if canary.requests is None or canary.requests < limits.min_requests:
            served = canary.requests or 0
            why.append(f"canary served {served:g} requests, fewer than {limits.min_requests:g}")
        if canary.availability is None:
            why.append("no availability measurement for the canary")
        elif canary.availability < limits.min_availability:
            why.append(
                f"canary availability {canary.availability:.3f} below {limits.min_availability}"
            )
        if canary.p99_s is None:
            why.append("no latency measurement for the canary")
        else:
            limit = max(limits.p99_floor_s, limits.p99_ratio * (stable.p99_s or 0))
            if canary.p99_s > limit:
                why.append(f"canary p99 {canary.p99_s:.3f}s above {limit:.3f}s")
    if canary.saturation is not None and canary.saturation > limits.max_saturation:
        why.append(f"canary CPU at {canary.saturation:.2f} of its limit")
    if canary.cpu_per_request is not None and stable.cpu_per_request:
        ratio = canary.cpu_per_request / stable.cpu_per_request
        if ratio > limits.cpu_per_request_ratio:
            why.append(f"canary uses {ratio:.1f}x the CPU per request of stable")
    return why
