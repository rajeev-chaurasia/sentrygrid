"""Read the cluster into Signals and a View.

Four sources, each answering one question: Prometheus (is a service inside its
SLO), Kubernetes Events and pod status (is a pod restarting or failing its
probes), Tempo (which downstream were failing calls waiting on), and Argo CD
history (did a release just go out).
"""

from __future__ import annotations

import itertools
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx
from kubernetes import client

from sentrygrid.core.model import Signal, SignalKind, View, Workload

log = logging.getLogger(__name__)

# Dependencies whose data lives in the pod: restarting them loses it.
STATEFUL = {"postgres", "kafka"}
INFRA = {"redis", "postgres", "kafka"}
# Readiness failures while a pod is still starting are expected, not a fault.
STARTUP_GRACE_S = 120.0
CONSUMERS = {"orders-consumer", "ledger-worker", "notify-worker"}

SLO_QUERIES: dict[SignalKind, str] = {
    SignalKind.AVAILABILITY: 'sg:availability:ratio_rate1m{namespace="%(ns)s"} < 0.95',
    SignalKind.LATENCY: 'sg:latency_p99:1m{namespace="%(ns)s"} > 0.5',
    SignalKind.LAG: 'sg:consumer_lag{namespace="%(ns)s"} > 500',
    SignalKind.SATURATION: 'sg:cpu_saturation:1m{namespace="%(ns)s"} > 0.9',
}
# A pod holding requests open while finishing none, or sitting on a backlog
# while consuming nothing. Its liveness probe still passes, so only its own
# numbers show it. A pod that has just started has no rate yet, so it would
# match while it warms up.
_STARTED = (
    ' and on (pod) (time() - process_start_time_seconds{namespace="%(ns)s"})'
    f" > {STARTUP_GRACE_S:.0f}"
)
STUCK_QUERIES = [
    'max by (app, pod) (sg_inflight{namespace="%(ns)s"}) >= 5'
    ' unless on (pod) sum by (pod) (rate(sg_requests_total{namespace="%(ns)s"}[1m])) > 0.05'
    + _STARTED,
    'max by (app, pod) (sg_consumer_lag{namespace="%(ns)s"}) > 200'
    ' unless on (pod) sum by (pod) (rate(sg_consumed_total{namespace="%(ns)s"}[1m])) > 0.05'
    + _STARTED,
]
TRACE_QUERY = (
    "{ kind = client && (status = error || duration > 500ms) }"
    " | select(resource.service.name, span.peer.service)"
)
MIN_BLAMED_SPANS = 3
# Long enough for spans to reach Tempo, short enough that blame read each cycle
# is about now rather than minutes ago.
TRACE_WINDOW_S = 45.0

SOURCE_ERRORS: dict[str, int] = {}


def ts(v: Any) -> float:
    if v is None:
        return 0.0
    if isinstance(v, datetime):
        return v.timestamp()
    return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()


@dataclass
class Sources:
    namespace: str
    prometheus: str
    tempo: str
    argocd_app: str
    argocd_namespace: str = "argocd"

    def __post_init__(self) -> None:
        # Anything that happened before SentryGrid was watching is history it
        # did not see unfold, so it is not acted on.
        self.started = time.time()
        self.http = httpx.Client(timeout=10)
        self.core = client.CoreV1Api()
        self.apps = client.AppsV1Api()
        self.policy = client.PolicyV1Api()
        self.custom = client.CustomObjectsApi()

    # Prometheus

    def promql(self, q: str) -> list[dict[str, Any]]:
        r = self.http.get(f"{self.prometheus}/api/v1/query", params={"query": q})
        r.raise_for_status()
        result: list[dict[str, Any]] = r.json()["data"]["result"]
        return result

    def slo_signals(self, now: float) -> list[Signal]:
        out = []
        p = {"ns": self.namespace}
        for kind, q in SLO_QUERIES.items():
            for row in self.promql(q % p):
                out.append(Signal(now, row["metric"]["app"], kind, float(row["value"][1])))
        for q in STUCK_QUERIES:
            for row in self.promql(q % p):
                m = row["metric"]
                out.append(Signal(now, m["app"], SignalKind.STUCK, pod=m["pod"]))
        return out

    # Kubernetes

    def items(self, resp: Any) -> list[dict[str, Any]]:
        return items(resp)

    def pods(self) -> list[dict[str, Any]]:
        return self.items(self.core.list_namespaced_pod(self.namespace))

    def pod_signals(self, now: float, window: float) -> list[Signal]:
        out = []
        pods = {p["metadata"]["name"]: p for p in self.pods()}
        for e in self.items(self.core.list_namespaced_event(self.namespace)):
            when = ts(e.get("lastTimestamp") or e.get("eventTime") or e.get("firstTimestamp"))
            obj = e.get("involvedObject", {})
            name = obj.get("name", "")
            if obj.get("kind") != "Pod" or name not in pods:
                continue
            if when < self.started or now - when > window:
                continue
            app = label(pods[name], "app")
            if e.get("reason") == "BackOff":
                out.append(Signal(when, app, SignalKind.CRASH_LOOP, pod=name))
            elif e.get("reason") == "Unhealthy" and "Readiness" in e.get("message", ""):
                # A pod being stopped fails readiness as it shuts down; every
                # rolling update does this to the replicas it replaces.
                if pods[name]["metadata"].get("deletionTimestamp"):
                    continue
                started = ts(pods[name].get("status", {}).get("startTime"))
                if when - started > STARTUP_GRACE_S:
                    out.append(Signal(when, app, SignalKind.UNREADY, pod=name))
        for name, p in pods.items():
            for cs in p.get("status", {}).get("containerStatuses", []):
                if cs.get("state", {}).get("waiting", {}).get("reason") == "CrashLoopBackOff":
                    out.append(Signal(now, label(p, "app"), SignalKind.CRASH_LOOP, pod=name))
        return out

    def view(self, now: float, healthy: dict[str, str]) -> View:
        pods = [p for p in self.pods() if not p["metadata"].get("deletionTimestamp")]
        pdbs = {
            b["spec"].get("selector", {}).get("matchLabels", {}).get("app"): b
            for b in self.items(self.policy.list_namespaced_pod_disruption_budget(self.namespace))
        }
        workloads = {}
        for d in self.items(self.apps.list_namespaced_deployment(self.namespace)):
            app = label(d, "app")
            if not app or label(d, "track", "stable") != "stable":
                continue
            mine = [
                p
                for p in pods
                if label(p, "app") == app and label(p, "track", "stable") == "stable"
            ]
            ready = tuple(
                p["metadata"]["name"]
                for p in mine
                if any(
                    c.get("type") == "Ready" and c.get("status") == "True"
                    for c in p.get("status", {}).get("conditions", [])
                )
            )
            pdb = pdbs.get(app)
            template = d["spec"]["template"]["metadata"]
            workloads[app] = Workload(
                name=app,
                replicas=int(d["spec"].get("replicas", 0)),
                ready_pods=ready,
                min_available=int(pdb["spec"].get("minAvailable", 0)) if pdb else 0,
                stateful=app in STATEFUL,
                infra=app in INFRA,
                consumer=app in CONSUMERS,
                pods=tuple(sorted(p["metadata"]["name"] for p in mine)),
                release=template.get("annotations", {}).get("sentrygrid.dev/version", ""),
                last_healthy_release=healthy.get(app, ""),
            )
        return View(now, workloads)

    # Tempo

    def trace_signals(self, now: float, window: float) -> list[Signal]:
        r = self.http.get(
            f"{self.tempo}/api/search",
            params={
                "q": TRACE_QUERY,
                "start": int(max(now - window, self.started)),
                "end": int(now),
                "limit": 300,
                "spss": 20,
            },
        )
        r.raise_for_status()
        counts: dict[tuple[str, str], int] = {}
        for tr in r.json().get("traces", []):
            for ss in tr.get("spanSets", []) or [tr.get("spanSet") or {}]:
                for span in ss.get("spans", []):
                    attrs = {a["key"]: a["value"] for a in span.get("attributes", [])}
                    svc = _attr(attrs.get("service.name"))
                    peer = _attr(attrs.get("peer.service"))
                    if svc and peer:
                        counts[(svc, peer)] = counts.get((svc, peer), 0) + 1
        return [
            Signal(now, svc, SignalKind.DOWNSTREAM, float(n), target=peer)
            for (svc, peer), n in counts.items()
            if n >= MIN_BLAMED_SPANS
        ]

    # Argo CD

    def application(self) -> dict[str, Any]:
        app = self.custom.get_namespaced_custom_object(
            "argoproj.io", "v1alpha1", self.argocd_namespace, "applications", self.argocd_app
        )
        assert isinstance(app, dict)
        return app

    def rollout_signals(self, now: float, window: float, healthy: dict[str, str]) -> list[Signal]:
        history = self.application().get("status", {}).get("history", [])
        if len(history) < 2:
            return []
        out = []
        for prev, cur in itertools.pairwise(history):
            at = ts(cur.get("deployedAt"))
            if now - at > window:
                continue
            before, after = releases(prev), releases(cur)
            for svc, version in after.items():
                # A move back to the last healthy release is a rollback, not a
                # new release that could be causing trouble.
                if version != before.get(svc, "v1") and version != healthy.get(svc):
                    out.append(Signal(at, svc, SignalKind.ROLLOUT, release=version))
        return out

    def collect(self, now: float, window: float, healthy: dict[str, str]) -> list[Signal]:
        out: list[Signal] = []
        readers: list[tuple[str, Callable[[], list[Signal]]]] = [
            ("prometheus", lambda: self.slo_signals(now)),
            ("kubernetes", lambda: self.pod_signals(now, window)),
            ("tempo", lambda: self.trace_signals(now, TRACE_WINDOW_S)),
            ("argocd", lambda: self.rollout_signals(now, window, healthy)),
        ]
        for name, fn in readers:
            try:
                out.extend(fn())
            except Exception as e:
                # One source down narrows what can be seen; it must not stop
                # the others from being read.
                log.warning("collect %s failed: %s", name, e)
                SOURCE_ERRORS[name] = SOURCE_ERRORS.get(name, 0) + 1
        return out


def items(resp: Any) -> list[dict[str, Any]]:
    """A Kubernetes list as plain JSON with camelCase keys.

    Every field of a Kubernetes object is optional, and dict lookups with
    defaults say so more plainly than attribute access on the generated models.
    """
    out: list[dict[str, Any]] = client.ApiClient().sanitize_for_serialization(resp)["items"]  # type: ignore[no-untyped-call]
    return out


def label(obj: dict[str, Any], key: str, default: str = "") -> str:
    return str(obj.get("metadata", {}).get("labels", {}).get(key, default))


def _attr(v: Any) -> str:
    if isinstance(v, dict):
        return str(v.get("stringValue", ""))
    return str(v or "")


def releases(entry: dict[str, Any]) -> dict[str, str]:
    params = entry.get("source", {}).get("helm", {}).get("parameters", []) or []
    out = {}
    for p in params:
        name = str(p.get("name", ""))
        if name.startswith("release.") and name.endswith(".version"):
            out[name[len("release.") : -len(".version")]] = str(p.get("value", ""))
    return out
