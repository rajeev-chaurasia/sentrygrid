"""Turn recent signals into incidents: where the cause is, and what kind it is.

A symptom shows up wherever users feel it, usually upstream of the cause.
Traces say which downstream each failing service was waiting on, so the cause
is found by following that blame until it stops, and the incident is filed
against the service where it stopped. Classification then looks only at what
is true of that service.
"""

from __future__ import annotations

from collections import defaultdict

from sentrygrid.core.model import Incident, IncidentClass, Signal, SignalKind

WINDOW_S = 180.0
# A symptom has to be this recent to keep an incident open, and so does blame:
# callers still failing on a dependency from an earlier outage would otherwise
# draw the next incident to it. The longer window above is only context, such
# as which release just went out.
FRESH_S = 30.0
MAX_DEPTH = 6

SYMPTOMS = {
    SignalKind.AVAILABILITY,
    SignalKind.LATENCY,
    SignalKind.LAG,
    SignalKind.SATURATION,
    SignalKind.CRASH_LOOP,
    SignalKind.UNREADY,
    SignalKind.STUCK,
}


def blame_graph(signals: list[Signal]) -> dict[str, dict[str, float]]:
    graph: dict[str, dict[str, float]] = defaultdict(dict)
    for s in signals:
        if s.kind == SignalKind.DOWNSTREAM and s.target and s.target != s.service:
            graph[s.service][s.target] = graph[s.service].get(s.target, 0.0) + s.value
    return graph


def root_of(
    service: str, graph: dict[str, dict[str, float]], saturated: frozenset[str] = frozenset()
) -> str:
    seen = {service}
    current = service
    for _ in range(MAX_DEPTH):
        # A service out of CPU makes its own calls slow; the blame stops here.
        if current in saturated:
            break
        blamed = graph.get(current)
        if not blamed:
            break
        # Follow the downstream with the most failures; ties go to the name so
        # the same signals always give the same answer.
        nxt = max(sorted(blamed), key=lambda t: blamed[t])
        if nxt in seen:
            break
        seen.add(nxt)
        current = nxt
    return current


def classify(root: str, signals: list[Signal], blamed: bool) -> IncidentClass:
    kinds = {s.kind for s in signals if s.service == root}
    if SignalKind.ROLLOUT in kinds:
        return IncidentClass.ROLLOUT
    if SignalKind.CRASH_LOOP in kinds:
        return IncidentClass.CRASH_LOOP
    if kinds & {SignalKind.SATURATION, SignalKind.LAG}:
        return IncidentClass.SATURATION
    if blamed or SignalKind.STUCK in kinds:
        return IncidentClass.DEPENDENCY
    return IncidentClass.UNKNOWN


def diagnose(
    signals: list[Signal], now: float, window: float = WINDOW_S, fresh: float = FRESH_S
) -> list[Incident]:
    recent = [s for s in signals if now - window <= s.at <= now]
    graph = blame_graph([s for s in recent if now - s.at <= fresh])
    blamed_targets = {t for targets in graph.values() for t in targets}

    saturated = frozenset(
        s.service for s in recent if s.kind == SignalKind.SATURATION and now - s.at <= fresh
    )
    victims_by_root: dict[str, set[str]] = defaultdict(set)
    for s in recent:
        if s.kind in SYMPTOMS and now - s.at <= fresh:
            victims_by_root[root_of(s.service, graph, saturated)].add(s.service)

    incidents = []
    for root, victims in sorted(victims_by_root.items()):
        evidence = tuple(
            s for s in recent if s.service == root or s.service in victims or s.target == root
        )
        incidents.append(
            Incident(
                service=root,
                klass=classify(root, recent, root in blamed_targets),
                opened=min(s.at for s in evidence),
                evidence=evidence,
                victims=tuple(sorted(victims - {root})),
            )
        )
    return incidents
