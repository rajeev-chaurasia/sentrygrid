"""What would fix an incident, without asking whether it is safe to do.

The planner proposes the obvious remedy and nothing more. Whether a proposal
may run (cooldowns, budgets, replica floors, stateful dependencies) is the
guard's decision, kept apart so that each can be tested and switched off
separately.
"""

from __future__ import annotations

from sentrygrid.core.model import Action, ActionKind, Incident, IncidentClass, SignalKind, View

SCALE_STEP = 2


def plan(incident: Incident, view: View) -> list[Action]:
    w = view.workloads.get(incident.service)
    key = incident.key

    def hold(reason: str) -> list[Action]:
        return [Action(ActionKind.HOLD, incident.service, key, reason)]

    if w is None:
        return hold(f"{incident.service} is not a workload SentryGrid manages")

    match incident.klass:
        case IncidentClass.ROLLOUT:
            if not w.last_healthy_release or w.last_healthy_release == w.release:
                return hold("no earlier healthy release to roll back to")
            return [
                Action(
                    ActionKind.ROLLBACK,
                    w.name,
                    key,
                    f"release {w.release} degraded {w.name}",
                    release=w.last_healthy_release,
                )
            ]
        case IncidentClass.CRASH_LOOP:
            pods = incident.pods(SignalKind.CRASH_LOOP)
            if not pods:
                return hold("crash loop reported without a pod")
            return [
                Action(ActionKind.EVICT, w.name, key, "pod is crash looping", pod=p) for p in pods
            ]
        case IncidentClass.DEPENDENCY:
            stuck = incident.pods(SignalKind.STUCK)
            if stuck:
                return [
                    Action(
                        ActionKind.EVICT,
                        w.name,
                        key,
                        "pod accepts requests and finishes none",
                        pod=p,
                    )
                    for p in stuck
                ]
            if not w.infra:
                # A service of the shop reports its own health; if none of its
                # replicas looks wrong, restarting it is a guess.
                return hold(f"callers blame {w.name} but no replica of it looks stuck")
            return [
                Action(
                    ActionKind.RESTART, w.name, key, "callers are failing on this dependency", pod=p
                )
                for p in w.pods
            ]
        case IncidentClass.SATURATION:
            why = "consumers behind their topic" if w.consumer else "replicas at their CPU limit"
            return [Action(ActionKind.SCALE, w.name, key, why, replicas=w.replicas + SCALE_STEP)]
    return hold("signals do not match a known incident class")
