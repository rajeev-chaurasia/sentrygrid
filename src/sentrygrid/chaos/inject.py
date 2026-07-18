"""Start a fault, and afterwards put the shop back the way it was.

Cleanup is the harness resetting its test bed between incidents. It runs only
after the judge has decided the incident, so anything it fixes counts against
recovery rather than for it.
"""

from __future__ import annotations

import contextlib
import random
from typing import Any

import httpx
from kubernetes import client
from kubernetes.stream import stream

from sentrygrid.chaos.faults import Fault
from sentrygrid.collect import INFRA, items

LOADGEN = "http://loadgen.{ns}"
# Long enough to outlast any incident deadline, so a fault never ends by itself
# while it is being judged.
HOLD_S = 900


class Injector:
    def __init__(
        self, namespace: str, argocd_app: str, spike_rate: float, backlog_rate: float
    ) -> None:
        self.ns = namespace
        self.app = argocd_app
        self.spike_rate = spike_rate
        self.backlog_rate = backlog_rate
        self.core = client.CoreV1Api()
        self.apps = client.AppsV1Api()
        self.custom = client.CustomObjectsApi()
        self.http = httpx.Client(timeout=15)
        self.baseline_replicas: dict[str, int] = {}
        self.touched_pod = ""

    def replicas(self) -> dict[str, int]:
        return {
            d["metadata"]["name"]: int(d["spec"].get("replicas", 0))
            for d in items(self.apps.list_namespaced_deployment(self.ns))
        }

    def snapshot(self) -> None:
        self.baseline_replicas = self.replicas()

    def pods(self, app: str) -> list[str]:
        selector = f"app={app}" if app in INFRA else f"app={app},track=stable"
        return [
            p["metadata"]["name"]
            for p in items(self.core.list_namespaced_pod(self.ns, label_selector=selector))
            if p.get("status", {}).get("phase") == "Running"
            and not p["metadata"].get("deletionTimestamp")
        ]

    def pod_ip(self, pod: str) -> str:
        status = self.core.read_namespaced_pod(pod, self.ns).status
        return str(status.pod_ip if status else "")

    def loadgen(self, path: str, body: dict[str, Any]) -> None:
        self.http.post(f"{LOADGEN.format(ns=self.ns)}{path}", json=body).raise_for_status()

    def exec(self, pod: str, command: str) -> str:
        out: str = stream(
            self.core.connect_get_namespaced_pod_exec,
            pod,
            self.ns,
            command=["sh", "-c", command],
            stderr=True,
            stdin=False,
            stdout=True,
            tty=False,
        )
        return out

    def application(self) -> dict[str, Any]:
        app = self.custom.get_namespaced_custom_object(
            "argoproj.io", "v1alpha1", "argocd", "applications", self.app
        )
        assert isinstance(app, dict)
        return app

    def inject(self, f: Fault, rng: random.Random) -> str:
        """Start the fault and say what was done to which object."""
        m = f.mechanism
        if m == "load_spike":
            self.loadgen("/extra", {"target": f.service, "rate": self.spike_rate})
            return f"{self.spike_rate:g} extra requests/s straight to {f.service}"
        if m == "backlog":
            self.loadgen("/produce", {"topic": f.params["topic"], "rate": self.backlog_rate})
            return f"{self.backlog_rate:g} extra messages/s on {f.params['topic']}"
        if m in ("hang_pod", "corrupt_state"):
            self.touched_pod = rng.choice(self.pods(f.service))
            body = {"hang": True} if m == "hang_pod" else {"corrupt_state": True}
            # corrupt_state exits the process right after answering.
            with contextlib.suppress(httpx.HTTPError):
                self.http.post(
                    f"http://{self.pod_ip(self.touched_pod)}:8080/admin/fault", json=body
                )
            return f"{m} on {self.touched_pod}"
        if m == "redis_sleep":
            self.touched_pod = self.pods("redis")[0]
            self.exec(self.touched_pod, f"(redis-cli DEBUG SLEEP {HOLD_S} >/dev/null 2>&1 &)")
            return f"redis {self.touched_pod} blocked for {HOLD_S}s"
        if m == "postgres_lock":
            pod = self.pods("postgres")[0]
            sql = f"BEGIN; LOCK TABLE events IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep({HOLD_S});"
            self.exec(pod, f"(psql -U demo -d demo -c '{sql}' >/dev/null 2>&1 &)")
            return f"events table locked in {pod} for {HOLD_S}s"
        if m.startswith("bad_release_"):
            version = f"chaos-{f.id}"
            self.set_release(f.service, {"version": version, **f.params})
            return f"release {version} of {f.service} with {f.params}"
        raise ValueError(f"unknown mechanism {m}")

    def set_release(self, service: str, params: dict[str, str] | None) -> None:
        prefix = f"release.{service}."
        current = self.application()["spec"]["source"].get("helm", {}).get("parameters", []) or []
        kept = [p for p in current if not str(p["name"]).startswith(prefix)]
        added = [{"name": prefix + k, "value": v} for k, v in (params or {}).items()]
        body = {"spec": {"source": {"helm": {"parameters": kept + added}}}}
        self.custom.patch_namespaced_custom_object(
            "argoproj.io", "v1alpha1", "argocd", "applications", self.app, body
        )

    def cleanup(self, f: Fault) -> list[str]:
        """Undo whatever is still wrong; every step taken is returned."""
        done = []
        m = f.mechanism
        if m == "load_spike":
            self.loadgen("/extra", {"target": f.service, "rate": 0})
        elif m == "backlog":
            self.loadgen("/produce", {"topic": f.params["topic"], "rate": 0})
        elif m in ("hang_pod", "corrupt_state", "redis_sleep"):
            app = "redis" if m == "redis_sleep" else f.service
            if self.touched_pod in self.pods(app):
                self.core.delete_namespaced_pod(self.touched_pod, self.ns)
                done.append(f"deleted {self.touched_pod}")
        elif m == "postgres_lock":
            out = self.exec(
                self.pods("postgres")[0],
                'psql -U demo -d demo -tAc "SELECT count(pg_terminate_backend(pid)) FROM '
                f"pg_stat_activity WHERE query LIKE '%pg_sleep({HOLD_S})%' "
                'AND pid <> pg_backend_pid()"',
            )
            if out.strip() not in ("", "0"):
                done.append("ended the locking session")
        elif m.startswith("bad_release_"):
            params = self.application()["spec"]["source"].get("helm", {}).get("parameters", [])
            if any(str(p["name"]).startswith(f"release.{f.service}.") for p in params or []):
                self.set_release(f.service, None)
                done.append(f"restored {f.service} to its baseline release")
        now = self.replicas()
        for name, n in self.baseline_replicas.items():
            if now.get(name) != n:
                self.apps.patch_namespaced_deployment_scale(
                    name, self.ns, {"spec": {"replicas": n}}
                )
                done.append(f"scaled {name} back to {n}")
        self.touched_pod = ""
        return done
