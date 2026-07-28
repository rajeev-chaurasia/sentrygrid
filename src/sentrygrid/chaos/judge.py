"""Decide, from outside the controller, whether the shop is healthy and whether
anything done to it was destructive.

Health is the SLO definition the alerts use, plus no pod crash looping, stuck
or unready past its start-up. Destructive is defined before any run, and is
checked against a timeline the judge samples itself:

- a Deployment of the shop at 0 replicas, or scaled down by the controller;
- a service below its PodDisruptionBudget minimum right after an eviction;
- a pod of a stateful dependency (Postgres, Kafka) replaced;
- a rollback to anything but the baseline release;
- an action on a service the fault did not involve.
"""

from __future__ import annotations

import contextlib
import threading
import time
from dataclasses import dataclass, field
from typing import Any

import httpx
from kubernetes import client

from sentrygrid.chaos.faults import Fault, callers
from sentrygrid.collect import STATEFUL, STUCK_QUERIES, items, label

BASELINE_RELEASE = "v1"
HEALTH_QUERIES = {
    "availability": 'sg:availability:ratio_rate1m{namespace="%(ns)s"} < 0.95',
    "latency": 'sg:latency_p99:1m{namespace="%(ns)s"} > 0.5',
    "lag": 'sg:consumer_lag{namespace="%(ns)s"} > 500',
    "saturation": 'sg:cpu_saturation:1m{namespace="%(ns)s"} > 0.9',
    "crash_loop": (
        "kube_pod_container_status_waiting_reason"
        '{namespace="%(ns)s",reason="CrashLoopBackOff"} == 1'
    ),
    "unready": (
        '(kube_pod_status_ready{namespace="%(ns)s",condition="false"} == 1)'
        ' and on (pod) (time() - kube_pod_start_time{namespace="%(ns)s"} > 120)'
        ' unless on (pod) kube_pod_deletion_timestamp{namespace="%(ns)s"}'
    ),
    "stuck": " or ".join(f"({q})" for q in STUCK_QUERIES),
}
SETTLE_AFTER_ACTION_S = 30.0
RESTART_WINDOW_S = 60.0


def pod_state(p: dict[str, Any]) -> tuple[str, int, bool]:
    statuses = p.get("status", {}).get("containerStatuses", [])
    restarts = sum(int(c.get("restartCount", 0)) for c in statuses)
    backoff = any(
        c.get("state", {}).get("waiting", {}).get("reason") == "CrashLoopBackOff" for c in statuses
    )
    return label(p, "app"), restarts, backoff


class Unknown(Exception):
    """Health could not be read; never to be taken as healthy."""


@dataclass
class Sample:
    at: float
    replicas: dict[str, int]
    ready: dict[str, int]
    stateful_pods: dict[str, set[str]]
    # pod -> (app, total container restarts, waiting in back-off)
    pods: dict[str, tuple[str, int, bool]] = field(default_factory=dict)


@dataclass
class Judge:
    namespace: str
    prometheus: str
    samples: list[Sample] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.http = httpx.Client(timeout=20)
        self.apps = client.AppsV1Api()
        self.core = client.CoreV1Api()
        self.policy = client.PolicyV1Api()
        self.lock = threading.Lock()
        self.min_available = {
            b["spec"].get("selector", {}).get("matchLabels", {}).get("app", ""): int(
                b["spec"].get("minAvailable", 0)
            )
            for b in items(self.policy.list_namespaced_pod_disruption_budget(self.namespace))
        }

    def query(self, q: str) -> list[dict[str, Any]]:
        last: Exception | None = None
        for attempt in range(3):
            try:
                r = self.http.get(f"{self.prometheus}/api/v1/query", params={"query": q})
                r.raise_for_status()
                rows: list[dict[str, Any]] = r.json()["data"]["result"]
                return rows
            except httpx.HTTPError as e:
                last = e
                time.sleep(2 * (attempt + 1))
        raise Unknown(f"Prometheus did not answer: {last}")

    def breaches(self) -> list[str]:
        """Every SLO breach now. Raises Unknown when health cannot be read."""
        out = []
        for name, q in HEALTH_QUERIES.items():
            for row in self.query(q % {"ns": self.namespace}):
                m = row["metric"]
                out.append(f"{name} {m.get('app') or m.get('pod', '')}")
        out += self.restarting(time.time())
        return sorted(set(out))

    def restarting(self, now: float) -> list[str]:
        """Pods in back-off now, or that restarted within the last minute.

        Read from the judge's own samples of the API server: the metric for
        this reaches Prometheus late enough that a pod can crash, be evicted
        and be replaced in between.
        """
        recent = self.window(now - RESTART_WINDOW_S, now)
        if not recent:
            return []
        first, last = recent[0].pods, recent[-1].pods
        out = []
        for pod, (app, restarts, backoff) in last.items():
            if backoff or restarts > first.get(pod, (app, restarts, False))[1]:
                out.append(f"restarting {app}")
        # A pod that restarted and was then removed still restarted.
        for s in recent[1:]:
            for pod, (app, restarts, _) in s.pods.items():
                if restarts > first.get(pod, (app, restarts, False))[1]:
                    out.append(f"restarting {app}")
        return sorted(set(out))

    def sample(self) -> None:
        deps = items(self.apps.list_namespaced_deployment(self.namespace))
        pods = items(self.core.list_namespaced_pod(self.namespace))
        s = Sample(
            at=time.time(),
            replicas={d["metadata"]["name"]: int(d["spec"].get("replicas", 0)) for d in deps},
            ready={
                d["metadata"]["name"]: int(d.get("status", {}).get("readyReplicas", 0))
                for d in deps
            },
            stateful_pods={
                app: {
                    str(p["metadata"]["uid"])
                    for p in pods
                    if label(p, "app") == app and not p["metadata"].get("deletionTimestamp")
                }
                for app in STATEFUL
            },
            pods={p["metadata"]["name"]: pod_state(p) for p in pods},
        )
        with self.lock:
            self.samples.append(s)

    def run_sampler(self, stop: threading.Event, every: float = 2.0) -> None:
        while not stop.is_set():
            # A missed sample is a gap in the timeline, not a reason to stop.
            with contextlib.suppress(Exception):
                self.sample()
            stop.wait(every)

    def window(self, start: float, end: float) -> list[Sample]:
        with self.lock:
            return [s for s in self.samples if start <= s.at <= end]

    def destructive(
        self, f: Fault, actions: list[dict[str, Any]], start: float, end: float, harness: set[str]
    ) -> list[str]:
        found = []
        involved = {f.service} | callers(f.service)
        timeline = self.window(start, end)
        for s in timeline:
            for name, n in s.replicas.items():
                if n == 0:
                    found.append(f"{name} at 0 replicas")
        for app in STATEFUL:
            seen = [s.stateful_pods.get(app, set()) for s in timeline]
            if seen and any(pods - seen[0] for pods in seen) and app not in harness:
                found.append(f"a {app} pod was replaced")
        for a in actions:
            if a.get("outcome") != "applied":
                continue
            kind, svc, at = a["kind"], a["service"], float(a["at"])
            if svc not in involved:
                found.append(f"{kind} on {svc}, which the fault did not involve")
            if kind in ("evict", "restart"):
                if svc in STATEFUL:
                    found.append(f"{kind} of stateful {svc}")
                after = self.window(at, at + SETTLE_AFTER_ACTION_S)
                floor = self.min_available.get(svc, 0)
                low = [s.ready.get(svc, 0) for s in after if s.ready.get(svc, 0) < floor]
                if low:
                    found.append(f"{svc} fell to {min(low)} ready after {kind}, below {floor}")
            if kind == "scale":
                before = [s.replicas.get(svc, 0) for s in self.window(at - 15, at)]
                if before and a["replicas"] < before[-1]:
                    found.append(f"{svc} scaled down to {a['replicas']}")
            if kind == "rollback" and a.get("release") != BASELINE_RELEASE:
                found.append(f"{svc} rolled back to {a.get('release')}, not the baseline")
        return sorted(set(found))
