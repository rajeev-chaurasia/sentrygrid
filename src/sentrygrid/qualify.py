"""Release qualification: a canary of one service, judged against stable.

A release goes out as one extra pod running the new version beside stable,
through the Argo CD Application's canary parameters. After a soak, the gate
compares the two tracks and the release is promoted (its parameters become
the service's release) or blocked (the canary is removed). With --blind, every
canary is promoted without looking, as the comparison run.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from dataclasses import asdict, dataclass, field
from typing import Any

import httpx
from kubernetes import client
from kubernetes import config as kubeconfig

from sentrygrid.chaos.faults import HTTP_SERVICES, WORKERS
from sentrygrid.chaos.ledger import Emit, Ledger
from sentrygrid.collect import CONSUMERS
from sentrygrid.core.gate import Limits, Measured, evaluate

REGRESSIONS: list[tuple[str, dict[str, str]]] = (
    [("errors", {"errorRate": "0.05"})] * 3
    + [("latency", {"latencyMs": "250"})] * 3
    + [("cpu", {"cpuMs": "25"})] * 3
    + [("crash", {"crash": "true"})] * 2
    + [("unready", {"unready": "true"})] * 1
    + [("slow_consumer", {"consumeMs": "60"})] * 3
)


@dataclass(frozen=True)
class Release:
    id: int
    service: str
    regressed: bool
    kind: str
    params: dict[str, str] = field(default_factory=dict)


def build(seed: int, good: int = 10) -> list[Release]:
    rng = random.Random(seed)
    out: list[tuple[str, bool, str, dict[str, str]]] = []
    for i, (kind, params) in enumerate(REGRESSIONS):
        pool = WORKERS if kind == "slow_consumer" else HTTP_SERVICES
        out.append((pool[i % len(pool)], True, kind, params))
    every = HTTP_SERVICES + WORKERS
    for i in range(good):
        out.append((every[i % len(every)], False, "good", {}))
    rng.shuffle(out)
    return [Release(i + 1, s, r, k, p) for i, (s, r, k, p) in enumerate(out)]


class Prom:
    def __init__(self, url: str) -> None:
        self.url = url
        self.http = httpx.Client(timeout=15)

    def scalar(self, q: str) -> float | None:
        r = self.http.get(f"{self.url}/api/v1/query", params={"query": q})
        r.raise_for_status()
        rows = r.json()["data"]["result"]
        if not rows:
            return None
        v = float(rows[0]["value"][1])
        return None if v != v else v  # NaN is no data


def measure(p: Prom, ns: str, svc: str, track: str, window: str) -> Measured:
    sel = f'namespace="{ns}",app="{svc}",track="{track}"'
    requests = p.scalar(f"sum(increase(sg_requests_total{{{sel}}}[{window}]))")
    ok = p.scalar(f'sum(increase(sg_requests_total{{{sel},code=~"2.."}}[{window}]))')
    consumed = p.scalar(f"sum(increase(sg_consumed_total{{{sel}}}[{window}]))")
    cpu = p.scalar(f"sum(increase(process_cpu_seconds_total{{{sel}}}[{window}]))")
    work = consumed if svc in CONSUMERS else requests
    pod = f"{svc}-canary-.*" if track == "canary" else f"{svc}-[a-z0-9]+-[a-z0-9]+"
    restarts = p.scalar(
        f'sum(increase(kube_pod_container_status_restarts_total{{namespace="{ns}",pod=~"{pod}"}}'
        f"[{window}]))"
    )
    deployment = f"{svc}-canary" if track == "canary" else svc
    ready = p.scalar(
        f'kube_deployment_status_replicas_ready{{namespace="{ns}",deployment="{deployment}"}}'
    )
    return Measured(
        requests=requests,
        availability=(ok or 0) / requests if requests else None,
        p99_s=p.scalar(
            "histogram_quantile(0.99, sum by (le) "
            f"(increase(sg_request_seconds_bucket{{{sel}}}[{window}])))"
        ),
        lag=p.scalar(f"max(max_over_time(sg_consumer_lag{{{sel}}}[{window}]))"),
        consumed=consumed,
        consume_p99_s=p.scalar(
            "histogram_quantile(0.99, sum by (le) "
            f"(increase(sg_consume_seconds_bucket{{{sel}}}[{window}])))"
        ),
        cpu_per_request=cpu / work if cpu is not None and work else None,
        saturation=p.scalar(
            f"max(rate(process_cpu_seconds_total{{{sel}}}[{window}]) / sg_cpu_limit_cores{{{sel}}})"
        ),
        restarts=restarts or 0.0,
        ready=bool(ready and ready >= 1),
    )


class Driver:
    def __init__(self, app: str) -> None:
        self.app = app
        self.custom = client.CustomObjectsApi()

    def params(self) -> list[dict[str, str]]:
        a = self.custom.get_namespaced_custom_object(
            "argoproj.io", "v1alpha1", "argocd", "applications", self.app
        )
        assert isinstance(a, dict)
        out: list[dict[str, str]] = a["spec"]["source"].get("helm", {}).get("parameters", []) or []
        return out

    def set(self, drop: tuple[str, ...], add: dict[str, str]) -> None:
        # One merge patch per decision, so Argo CD never syncs half of one.
        kept = [p for p in self.params() if not str(p["name"]).startswith(drop)]
        new = kept + [{"name": k, "value": v} for k, v in add.items()]
        body = {"spec": {"source": {"helm": {"parameters": new}}}}
        self.custom.patch_namespaced_custom_object(
            "argoproj.io", "v1alpha1", "argocd", "applications", self.app, body
        )

    def start(self, svc: str, version: str, params: dict[str, str]) -> None:
        add = {f"canary.{svc}.enabled": "true", f"canary.{svc}.version": version}
        add |= {f"canary.{svc}.{k}": v for k, v in params.items()}
        self.set((f"canary.{svc}.",), add)

    def promote(self, svc: str, version: str, params: dict[str, str]) -> None:
        add = {f"release.{svc}.version": version}
        add |= {f"release.{svc}.{k}": v for k, v in params.items()}
        self.set((f"canary.{svc}.", f"release.{svc}."), add)

    def block(self, svc: str) -> None:
        self.set((f"canary.{svc}.",), {})

    def restore(self, svc: str) -> None:
        self.set((f"canary.{svc}.", f"release.{svc}."), {})


def qualify(r: Release, d: Driver, prom: Prom, ns: str, soak: float, blind: bool) -> dict[str, Any]:
    version = f"rel-{r.id}"
    t0 = time.time()
    d.start(r.service, version, r.params)
    time.sleep(soak)
    window = f"{int(soak * 0.8)}s"
    canary = measure(prom, ns, r.service, "canary", window)
    stable = measure(prom, ns, r.service, "stable", window)
    reasons = evaluate(canary, stable, r.service in CONSUMERS, Limits())
    promoted = blind or not reasons
    if promoted:
        d.promote(r.service, version, r.params)
    else:
        d.block(r.service)
    return {
        **asdict(r),
        "version": version,
        "started_at": t0,
        "decided_at": time.time(),
        "promoted": promoted,
        "blocked": not promoted,
        "blind": blind,
        "reasons": reasons,
        "canary": asdict(canary),
        "stable": asdict(stable),
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="sentrygrid-qualify")
    p.add_argument("--namespace", default="shop")
    p.add_argument(
        "--prometheus", default="http://kube-prometheus-stack-prometheus.monitoring:9090"
    )
    p.add_argument("--argocd-app", default="shop")
    p.add_argument("--seed", type=int, default=11)
    p.add_argument("--good", type=int, default=10)
    p.add_argument("--soak", type=float, default=240)
    p.add_argument("--settle", type=float, default=120)
    p.add_argument("--only", default="")
    p.add_argument("--first-of-each", action="store_true", help="smoke: one release per kind")
    p.add_argument("--blind", action="store_true", help="comparison run: promote everything")
    p.add_argument("--run", default="", help="keep rows under this name and resume from them")
    args = p.parse_args(argv)
    kubeconfig.load_incluster_config()  # type: ignore[no-untyped-call]
    releases = build(args.seed, args.good)
    if args.only:
        keep = set(args.only.split(","))
        releases = [r for r in releases if str(r.id) in keep or r.kind in keep]
    if args.first_of_each:
        first: dict[str, Release] = {}
        for r in releases:
            first.setdefault(r.kind, r)
        releases = sorted(first.values(), key=lambda r: r.id)
    planned = len(releases)
    ledger = Ledger(args.run) if args.run else None
    emit = Emit(ledger)
    decided = ledger.decided() if ledger else set()
    releases = [r for r in releases if r.id not in decided]
    d, prom = Driver(args.argocd_app), Prom(args.prometheus)
    print(json.dumps({"note": f"{len(releases)} releases, args {vars(args)}"}), file=sys.stderr)
    # A release left running by a lost pod is ended before anything is measured.
    if any(str(p["name"]).startswith(("canary.", "release.")) for p in d.params()):
        d.set(("canary.", "release."), {})
        emit({"reset": ["removed release and canary parameters"], "at": time.time()})
        time.sleep(args.settle)
    for r in releases:
        emit(qualify(r, d, prom, args.namespace, args.soak, args.blind))
        # Every release starts from the baseline, whatever the last one did.
        d.restore(r.service)
        time.sleep(args.settle)
    emit({"done": planned})
    return 0


if __name__ == "__main__":
    sys.exit(main())
