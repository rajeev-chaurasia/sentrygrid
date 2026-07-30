"""The control loop: collect, diagnose, plan, guard, act, every few seconds.

Every decision is written out as one JSON line and kept in memory for the
/incidents and /actions endpoints, so the judge can compare what SentryGrid
thought with what the injector did.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import threading
import time
from dataclasses import asdict, dataclass, field, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from kubernetes import config as kubeconfig
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from sentrygrid.act import Actuator
from sentrygrid.collect import SOURCE_ERRORS, Sources
from sentrygrid.core.diagnose import WINDOW_S, diagnose
from sentrygrid.core.guard import Guard
from sentrygrid.core.model import ActionKind, Incident, IncidentClass, Signal
from sentrygrid.core.plan import plan

log = logging.getLogger("sentrygrid")

ACTIONS = Counter("sentrygrid_actions_total", "Remediation actions", ["kind", "outcome"])
OPEN = Gauge("sentrygrid_incidents_open", "Incidents currently open")
CYCLE = Histogram("sentrygrid_cycle_seconds", "Time for one control loop")
SOURCE_FAILURES = Gauge("sentrygrid_source_failures", "Failed reads per source", ["source"])

KEEP_SIGNALS_S = 600.0
# An incident closes once its signals have been gone this long.
RESOLVE_S = 90.0
# A release counts as healthy after running this long with no incident on it.
HEALTHY_AFTER_S = 300.0


@dataclass
class Record:
    key: str
    service: str
    klass: str
    opened: float
    last_seen: float
    victims: list[str]
    closed: float | None = None
    classes: list[str] = field(default_factory=list)
    actions: int = 0


class Controller:
    def __init__(self, sources: Sources, actuator: Actuator, guards: bool, dry_run: bool) -> None:
        self.sources = sources
        self.actuator = actuator
        self.guard = Guard()
        self.guards = guards
        self.dry_run = dry_run
        self.signals: list[Signal] = []
        self.incidents: dict[str, Record] = {}
        self.actions: list[dict[str, Any]] = []
        self.healthy: dict[str, str] = {}
        self.quiet_since: dict[str, float] = {}
        self.running: dict[str, str] = {}
        self.held: set[str] = set()
        self.refused: set[tuple[str, str]] = set()
        self.lock = threading.Lock()

    def seed(self, now: float) -> None:
        # Started only on a healthy cluster (preflight checks it), so what runs
        # now is the release to fall back to.
        for name, w in self.sources.view(now, {}).workloads.items():
            self.healthy[name] = w.release
            self.running[name] = w.release
            self.quiet_since[name] = now

    def cycle(self, now: float) -> None:
        fresh = self.sources.collect(now, WINDOW_S, self.healthy)
        self.signals = [s for s in self.signals if now - s.at <= KEEP_SIGNALS_S] + fresh
        current = diagnose(self.signals, now)
        known = sum(1 for i in current if i.klass != IncidentClass.UNKNOWN)
        view = replace(self.sources.view(now, self.healthy), open_incidents=known)
        with self.lock:
            self.track(current, now)
            for incident in current:
                self.remediate(incident, view)
            self.update_healthy(view, current, now)
        OPEN.set(sum(1 for r in self.incidents.values() if r.closed is None))
        for source, n in SOURCE_ERRORS.items():
            SOURCE_FAILURES.labels(source).set(n)

    def track(self, current: list[Incident], now: float) -> None:
        seen = set()
        for i in current:
            seen.add(i.key)
            r = self.incidents.get(i.key)
            if r is None or r.closed is not None:
                r = Record(i.key, i.service, str(i.klass), now, now, list(i.victims))
                self.incidents[i.key] = r
                log.info(json.dumps({"event": "open", **asdict(r)}))
            r.last_seen = now
            r.victims = sorted(set(r.victims) | set(i.victims))
            if str(i.klass) not in r.classes:
                r.classes.append(str(i.klass))
        for r in self.incidents.values():
            if r.closed is None and r.key not in seen and now - r.last_seen >= RESOLVE_S:
                r.closed = now
                self.guard.close(r.key)
                self.held.discard(r.key)
                self.refused = {k for k in self.refused if k[0] != r.key}
                log.info(json.dumps({"event": "close", **asdict(r)}))

    def remediate(self, incident: Incident, view: Any) -> None:
        for action in plan(incident, view):
            if action.kind == ActionKind.HOLD:
                if incident.key not in self.held:
                    self.held.add(incident.key)
                    self.log_action(action, view.now, "held", action.reason)
                continue
            if self.guards:
                verdict = self.guard.check(action, view)
                if not verdict.allowed:
                    ACTIONS.labels(action.kind, "refused").inc()
                    # Logged once per incident and reason: the same refusal
                    # comes back every cycle.
                    if (incident.key, verdict.reason) not in self.refused:
                        self.refused.add((incident.key, verdict.reason))
                        log.info(
                            json.dumps(
                                {
                                    "event": "refused",
                                    "at": view.now,
                                    "incident": incident.key,
                                    "kind": str(action.kind),
                                    "reason": verdict.reason,
                                }
                            )
                        )
                    continue
                action = verdict.action
            outcome, detail = "applied", ""
            if not self.dry_run:
                try:
                    self.actuator.apply(action)
                except Exception as e:
                    outcome, detail = "failed", str(e)[:300]
            self.guard.record(action, view.now)
            self.incidents[incident.key].actions += 1
            self.log_action(action, view.now, outcome, detail)

    def log_action(self, action: Any, now: float, outcome: str, detail: str) -> None:
        ACTIONS.labels(action.kind, outcome).inc()
        row = {"at": now, **asdict(action), "outcome": outcome, "detail": detail}
        self.actions.append(row)
        log.info(json.dumps({"event": "action", **row}))

    def update_healthy(self, view: Any, current: list[Incident], now: float) -> None:
        troubled = {i.service for i in current if i.klass != IncidentClass.UNKNOWN}
        for name, w in view.workloads.items():
            # The clock starts when a release starts: a service that was quiet
            # before a release says nothing about the release.
            if w.release != self.running.get(name):
                self.running[name] = w.release
                self.quiet_since[name] = now
            if name in troubled or w.ready < w.replicas:
                self.quiet_since[name] = now
            elif now - self.quiet_since.get(name, now) >= HEALTHY_AFTER_S:
                self.healthy[name] = w.release

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "incidents": [asdict(r) for r in self.incidents.values()],
                "actions": list(self.actions),
                "healthy": dict(self.healthy),
                "guards": self.guards,
            }


def serve(ctl: Controller, port: int) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/metrics":
                body, ctype = generate_latest(), CONTENT_TYPE_LATEST
            elif self.path in ("/state", "/healthz"):
                body, ctype = json.dumps(ctl.snapshot()).encode(), "application/json"
            else:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_: Any) -> None:
            pass

    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="sentrygrid")
    p.add_argument("--namespace", default="shop")
    p.add_argument(
        "--prometheus", default="http://kube-prometheus-stack-prometheus.monitoring:9090"
    )
    p.add_argument("--tempo", default="http://tempo.monitoring:3200")
    p.add_argument("--argocd-app", default="shop")
    p.add_argument("--interval", type=float, default=10.0)
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--no-guards", action="store_true", help="comparison runs only")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    logging.getLogger("httpx").setLevel(logging.WARNING)

    try:
        kubeconfig.load_incluster_config()  # type: ignore[no-untyped-call]
    except kubeconfig.ConfigException:
        kubeconfig.load_kube_config()  # type: ignore[no-untyped-call]
    sources = Sources(args.namespace, args.prometheus, args.tempo, args.argocd_app)
    ctl = Controller(
        sources, Actuator(args.namespace, args.argocd_app), not args.no_guards, args.dry_run
    )
    ctl.seed(time.time())
    threading.Thread(target=serve, args=(ctl, args.port), daemon=True).start()
    log.info(json.dumps({"event": "start", "guards": ctl.guards, "healthy": ctl.healthy}))
    while True:
        start = time.time()
        try:
            ctl.cycle(start)
        except Exception:
            log.exception("cycle failed")
        CYCLE.observe(time.time() - start)
        time.sleep(max(0.0, args.interval - (time.time() - start)))


if __name__ == "__main__":
    sys.exit(main())
