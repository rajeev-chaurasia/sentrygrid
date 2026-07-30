"""The bounds every remediation has to stay inside.

Each rule names what it protects. A refused action is never dropped silently:
the verdict carries the reason, and the controller logs and counts it.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace

from sentrygrid.core.model import Action, ActionKind, Verdict, View


@dataclass(frozen=True)
class Limits:
    cooldown_s: dict[ActionKind, float] = field(
        default_factory=lambda: {
            ActionKind.SCALE: 90.0,
            ActionKind.EVICT: 60.0,
            ActionKind.RESTART: 120.0,
            ActionKind.ROLLBACK: 180.0,
        }
    )
    # Time for the last action on a service to show its effect before another
    # one is stacked on top of it.
    settle_s: float = 30.0
    budget_per_incident: int = 4
    max_replicas: int = 6
    partitions: int = 6
    # Past this many incidents at once, the trouble is wider than any one
    # service, and fixing services one by one is guessing.
    max_concurrent_incidents: int = 3


@dataclass
class Guard:
    limits: Limits = field(default_factory=Limits)
    last: dict[tuple[str, ActionKind], float] = field(default_factory=dict)
    last_any: dict[str, float] = field(default_factory=dict)
    spent: dict[str, int] = field(default_factory=dict)

    def check(self, action: Action, view: View) -> Verdict:
        def deny(reason: str) -> Verdict:
            return Verdict(action, False, reason)

        if action.kind == ActionKind.HOLD:
            return Verdict(action, True)
        if view.open_incidents > self.limits.max_concurrent_incidents:
            return deny(
                f"{view.open_incidents} incidents at once: a cluster-wide problem, held for a human"
            )
        w = view.workloads.get(action.service)
        if w is None:
            return deny("not a managed workload")
        since = view.now - self.last_any.get(action.service, float("-inf"))
        if since < self.limits.settle_s:
            return deny(f"last action on {action.service} {since:.0f}s ago is still settling")
        since = view.now - self.last.get((action.service, action.kind), float("-inf"))
        cooldown = self.limits.cooldown_s.get(action.kind, 0.0)
        if since < cooldown:
            return deny(
                f"{action.kind} on {action.service} cooling down ({since:.0f}s of {cooldown:.0f}s)"
            )
        if self.spent.get(action.incident, 0) >= self.limits.budget_per_incident:
            return deny(
                f"incident {action.incident} has used its {self.limits.budget_per_incident} actions"
            )

        match action.kind:
            case ActionKind.SCALE:
                cap = self.limits.partitions if w.consumer else self.limits.max_replicas
                if action.replicas <= w.replicas:
                    return deny("scaling down or to zero is never automatic")
                if w.replicas >= cap:
                    return deny(f"{w.name} already at its cap of {cap} replicas")
                return Verdict(replace(action, replicas=min(action.replicas, cap)), True)
            case ActionKind.EVICT | ActionKind.RESTART:
                if w.stateful:
                    return deny(f"{w.name} holds data a restart would lose")
                if action.pod not in w.pods:
                    return deny(f"{action.pod} does not belong to {w.name}")
                ready_after = w.ready - (1 if action.pod in w.ready_pods else 0)
                if ready_after < w.min_available:
                    return deny(
                        f"{w.name} would drop to {ready_after} ready,"
                        f" below its minimum of {w.min_available}"
                    )
            case ActionKind.ROLLBACK:
                if action.release != w.last_healthy_release or action.release == w.release:
                    return deny("rollback only to the last release that was healthy")
        return Verdict(action, True)

    def close(self, incident: str) -> None:
        """The incident is over; the next one with the same key gets a fresh budget.
        Cooldowns stay, since they are about the service, not the incident."""
        self.spent.pop(incident, None)

    def record(self, action: Action, now: float) -> None:
        if action.kind == ActionKind.HOLD:
            return
        self.last[(action.service, action.kind)] = now
        self.last_any[action.service] = now
        self.spent[action.incident] = self.spent.get(action.incident, 0) + 1
