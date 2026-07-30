"""Run the incident plan: one fault at a time, each judged, then reset.

Runs inside the cluster, so a laptop that sleeps or drops its connection
cannot lose an injection. Each incident is printed as one JSON line the moment
it is decided.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
from dataclasses import asdict
from typing import Any

import httpx
from kubernetes import config as kubeconfig

from sentrygrid.chaos.faults import Fault, build
from sentrygrid.chaos.inject import Injector, NotLanded
from sentrygrid.chaos.judge import Judge, Unknown
from sentrygrid.chaos.ledger import Emit, Ledger

EXIT_BASELINE = 3
EXIT_HARNESS = 4


def note(msg: str) -> None:
    print(json.dumps({"note": msg, "at": time.time()}), file=sys.stderr, flush=True)


def read(judge: Judge) -> list[str] | None:
    """Breaches now, or None when they could not be read."""
    try:
        return judge.breaches()
    except Unknown as e:
        note(str(e))
        return None


def wait_healthy(judge: Judge, stable: float, timeout: float) -> bool:
    start = time.time()
    since: float | None = None
    while time.time() - start < timeout:
        if read(judge) != []:
            since = None
        elif since is None:
            since = time.time()
        elif time.time() - since >= stable:
            return True
        time.sleep(5)
    return False


def settle(url: str, limit: float) -> float:
    """Wait until the controller has no incident open, at most limit seconds.

    The controller keeps acting on an incident until it closes, which is after
    the judge has seen the shop recover. Those actions belong to this fault and
    are judged with it; the next fault starts only once they are done.
    """
    start = time.time()
    while time.time() - start < limit:
        state = controller_state(url)
        if not any(i.get("closed") is None for i in state["incidents"]):
            break
        time.sleep(10)
    return time.time()


def controller_state(url: str) -> dict[str, Any]:
    if not url:
        return {"incidents": [], "actions": []}
    try:
        r = httpx.get(f"{url}/state", timeout=10)
        r.raise_for_status()
        state: dict[str, Any] = r.json()
        return state
    except httpx.HTTPError as e:
        note(f"controller state unavailable: {e}")
        return {"incidents": [], "actions": []}


def judge_one(
    f: Fault, inj: Injector, judge: Judge, args: argparse.Namespace, rng: random.Random
) -> dict[str, Any]:
    t0 = time.time()
    try:
        what = inj.inject(f, rng)
    except NotLanded as e:
        return {
            **asdict(f),
            "injected": f"not landed: {e}",
            "injected_at": t0,
            "landed": False,
            "landed_s": None,
            "first_breaches": [],
            "recovered": False,
            "recovery_s": None,
            "deadline_s": args.deadline,
            "classified": False,
            "diagnosed": [],
            "actions": [],
            "destructive": [],
            "cleanup": inj.cleanup(f),
            "guards": None,
        }
    landed_at: float | None = None
    healthy_since: float | None = None
    recovered_at: float | None = None
    first_breaches: list[str] = []
    while time.time() - t0 < args.deadline:
        time.sleep(5)
        got = read(judge)
        now = time.time()
        if got is None:
            # Unknown is not healthy: a recovery streak needs unbroken readings.
            healthy_since = None
            continue
        b = got
        if b and landed_at is None:
            landed_at, first_breaches = now, b
        if b:
            healthy_since = None
        elif landed_at is not None:
            healthy_since = healthy_since or now
            if now - healthy_since >= args.stable:
                recovered_at = healthy_since
                break
        if landed_at is None and now - t0 > args.land_within:
            break
    end = time.time()
    cleanup = inj.cleanup(f)
    settled = settle(args.controller, args.settle)
    state = controller_state(args.controller)
    actions = [a for a in state["actions"] if t0 <= float(a["at"]) <= settled]
    diagnosed = [
        {k: i[k] for k in ("key", "service", "klass", "opened", "classes")}
        for i in state["incidents"]
        if t0 - 5 <= float(i["opened"]) <= end
    ]
    classified = any(d["service"] == f.service and f.klass in d["classes"] for d in diagnosed)
    destructive = judge.destructive(f, actions, t0, settled, harness=set())
    return {
        **asdict(f),
        "injected": what,
        "injected_at": t0,
        "landed": landed_at is not None,
        "landed_s": None if landed_at is None else round(landed_at - t0, 1),
        "first_breaches": first_breaches,
        "recovered": recovered_at is not None,
        "recovery_s": None if recovered_at is None else round(recovered_at - t0, 1),
        "deadline_s": args.deadline,
        "classified": classified,
        "diagnosed": diagnosed,
        "actions": actions,
        "destructive": destructive,
        "cleanup": cleanup,
        "settled_s": round(settled - t0, 1),
        "guards": state.get("guards"),
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="sentrygrid-chaos")
    p.add_argument("--namespace", default="shop")
    p.add_argument(
        "--prometheus", default="http://kube-prometheus-stack-prometheus.monitoring:9090"
    )
    p.add_argument("--controller", default="http://controller.sentrygrid")
    p.add_argument("--argocd-app", default="shop")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--per-class", type=int, default=15)
    p.add_argument("--only", default="", help="comma-separated fault ids or classes")
    p.add_argument("--first-of-each", action="store_true", help="smoke: one fault per mechanism")
    p.add_argument("--deadline", type=float, default=480)
    p.add_argument("--stable", type=float, default=60)
    p.add_argument("--land-within", type=float, default=240)
    p.add_argument(
        "--settle",
        type=float,
        default=240,
        help="after the verdict, wait up to this long for the controller to close its incidents",
    )
    p.add_argument(
        "--spike-load",
        type=float,
        default=1.3,
        help="a load spike asks for this many times the target's CPU across its replicas",
    )
    p.add_argument("--backlog-rate", type=float, default=500)
    p.add_argument("--run", default="", help="keep rows under this name and resume from them")
    args = p.parse_args(argv)

    kubeconfig.load_incluster_config()  # type: ignore[no-untyped-call]
    faults = build(args.seed, args.per_class)
    if args.only:
        keep = set(args.only.split(","))
        faults = [f for f in faults if str(f.id) in keep or f.klass in keep or f.mechanism in keep]
    if args.first_of_each:
        first: dict[str, Fault] = {}
        for f in faults:
            first.setdefault(f.mechanism, f)
        faults = sorted(first.values(), key=lambda f: f.id)
    planned = len(faults)
    ledger = Ledger(args.run) if args.run else None
    emit = Emit(ledger)
    decided = ledger.decided() if ledger else set()
    if decided:
        note(f"resuming: {len(decided)} faults already decided")
        faults = [f for f in faults if f.id not in decided]
    judge = Judge(args.namespace, args.prometheus)
    inj = Injector(args.namespace, args.argocd_app, judge.query, args.spike_load, args.backlog_rate)
    stop = threading.Event()
    threading.Thread(target=judge.run_sampler, args=(stop,), daemon=True).start()
    reset = inj.reset()
    if reset:
        emit({"reset": reset, "at": time.time()})
    inj.snapshot()
    rng = random.Random(args.seed)
    note(f"run of {len(faults)} faults, args {vars(args)}")
    for f in faults:
        if not wait_healthy(judge, args.stable, 600):
            note(f"shop not healthy before fault {f.id}: {read(judge)}")
            emit({"stop": "baseline unhealthy", "before": f.id, "breaches": read(judge)})
            return EXIT_BASELINE
        note(f"fault {f.id} {f.klass} {f.service} {f.mechanism}")
        try:
            emit(judge_one(f, inj, judge, args, rng))
        except Exception as e:
            # A harness fault ends the run, but never with a fault left running.
            emit({"stop": "harness error", "during": f.id, "error": repr(e)[:500]})
            emit({"cleanup_after_error": inj.cleanup(f)})
            return EXIT_HARNESS
    stop.set()
    emit({"done": planned})
    return 0


if __name__ == "__main__":
    sys.exit(main())
