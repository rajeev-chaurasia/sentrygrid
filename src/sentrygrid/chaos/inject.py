"""Start a fault, and afterwards put the shop back the way it was.

Cleanup is the harness resetting its test bed between incidents. It runs only
after the judge has decided the incident, so anything it fixes counts against
recovery rather than for it.
"""

from __future__ import annotations

import contextlib
import random
import socket
import time
from typing import Any

import httpx
import psycopg
from kubernetes import client

from sentrygrid.chaos.faults import Fault
from sentrygrid.collect import INFRA, items

LOADGEN = "http://loadgen.{ns}"
PG_DSN = "postgresql://demo:demo@postgres.{ns}:5432/demo"


class NotLanded(Exception):
    """The fault was started but the system shows no sign of it."""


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
        self.pg: psycopg.Connection[Any] | None = None

    def redis_answers(self) -> bool:
        try:
            with socket.create_connection((f"redis.{self.ns}", 6379), timeout=2) as s:
                s.sendall(b"PING\r\n")
                return s.recv(16).startswith(b"+PONG")
        except OSError:
            return False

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
            ip = self.pod_ip(self.touched_pod)
            body = {"hang": True} if m == "hang_pod" else {"corrupt_state": True}
            # corrupt_state exits the process right after answering.
            with contextlib.suppress(httpx.HTTPError):
                self.http.post(f"http://{ip}:8080/admin/fault", json=body)
            if m == "hang_pod":
                try:
                    self.http.post(f"http://{ip}:8080/work", content=b"{}", timeout=3)
                    raise NotLanded(f"{self.touched_pod} still finishes requests")
                except httpx.TimeoutException:
                    pass
            return f"{m} on {self.touched_pod}"
        if m == "redis_sleep":
            self.touched_pod = self.pods("redis")[0]
            # Sent straight to Redis: it keeps sleeping after this client goes,
            # which a command started inside an exec session does not survive.
            with socket.create_connection((f"redis.{self.ns}", 6379), timeout=5) as s:
                s.sendall(f"DEBUG SLEEP {HOLD_S}\r\n".encode())
                time.sleep(1)
            if self.redis_answers():
                raise NotLanded("redis still answers after DEBUG SLEEP")
            return f"redis {self.touched_pod} blocked for {HOLD_S}s"
        if m == "postgres_lock":
            # The lock lasts as long as this connection, which cleanup closes.
            self.pg = psycopg.connect(PG_DSN.format(ns=self.ns), connect_timeout=10)
            self.pg.execute("BEGIN")
            self.pg.execute("LOCK TABLE events IN ACCESS EXCLUSIVE MODE")
            return "events table locked by an open transaction"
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
            if self.pg is not None:
                self.pg.close()
                self.pg = None
                done.append("ended the locking transaction")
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
