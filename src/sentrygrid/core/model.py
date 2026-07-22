"""Plain data the decision core works on.

Collectors turn Kubernetes, Prometheus, Tempo and Argo CD into these types, and
the actuator turns Actions back into API calls. Nothing in here knows where a
value came from, which is what lets every decision be tested from a literal.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum


class SignalKind(StrEnum):
    AVAILABILITY = "availability"  # SLO: success ratio below objective
    LATENCY = "latency"  # SLO: p99 above objective
    LAG = "lag"  # consumer group behind its topic
    SATURATION = "saturation"  # CPU near its limit
    CRASH_LOOP = "crash_loop"  # a container restarting or in back-off
    UNREADY = "unready"  # pods failing readiness
    STUCK = "stuck"  # a pod holding requests open and finishing none
    DOWNSTREAM = "downstream"  # traces: calls from service to target failing
    ROLLOUT = "rollout"  # deploy metadata: a new release of the service


@dataclass(frozen=True)
class Signal:
    at: float
    service: str
    kind: SignalKind
    value: float = 0.0
    target: str = ""  # the blamed downstream, for DOWNSTREAM
    pod: str = ""  # the pod, for pod-level signals
    release: str = ""  # the new version, for ROLLOUT


class IncidentClass(StrEnum):
    SATURATION = "saturation"
    DEPENDENCY = "dependency"
    CRASH_LOOP = "crash_loop"
    ROLLOUT = "rollout"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class Incident:
    service: str  # where the cause is, not where the symptom showed
    klass: IncidentClass
    opened: float
    evidence: tuple[Signal, ...]
    victims: tuple[str, ...] = ()

    @property
    def key(self) -> str:
        return f"{self.klass}:{self.service}"

    def pods(self, kind: SignalKind) -> tuple[str, ...]:
        return tuple(sorted({s.pod for s in self.evidence if s.kind == kind and s.pod}))


@dataclass(frozen=True)
class Workload:
    name: str
    replicas: int
    ready_pods: tuple[str, ...]
    min_available: int
    stateful: bool = False  # holds data a restart would lose
    infra: bool = False  # a third-party dependency with no metrics of its own
    consumer: bool = False  # scales with a topic's partitions
    pods: tuple[str, ...] = ()
    release: str = ""
    last_healthy_release: str = ""

    @property
    def ready(self) -> int:
        return len(self.ready_pods)


@dataclass(frozen=True)
class View:
    """What the cluster looks like when a decision is made."""

    now: float
    workloads: dict[str, Workload] = field(default_factory=dict)
    # Incidents of a known class open at the same moment.
    open_incidents: int = 0


class ActionKind(StrEnum):
    SCALE = "scale"
    EVICT = "evict"
    RESTART = "restart"  # delete a dependency's pod so its controller replaces it
    ROLLBACK = "rollback"
    HOLD = "hold"  # nothing safe to do; the incident stays open for a human


@dataclass(frozen=True)
class Action:
    kind: ActionKind
    service: str
    incident: str
    reason: str
    replicas: int = 0
    pod: str = ""
    release: str = ""


@dataclass(frozen=True)
class Verdict:
    action: Action
    allowed: bool
    reason: str = ""
