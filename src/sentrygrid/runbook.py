"""A scripted runbook, the baseline SentryGrid is compared against.

It acts the way an on-call runbook does: on each firing alert, it runs that
alert's steps against the service that alerted, in order, waiting between
steps to see whether the last one helped. It does no correlation, so for a
fault in a dependency it works on the services that felt it.

  SGPodRestarting      delete the pod
  SGConsumerLagHigh    scale the consumers up by 2
  SGSaturated          scale up by 2
  SGAvailabilityLow /  restart the Deployment; then roll back its release;
  SGLatencyHigh        then scale up by 2
"""

from __future__ import annotations

import argparse
import datetime
import json
import sys
import time
from typing import Any

import httpx
from kubernetes import client
from kubernetes import config as kubeconfig

STEP_WAIT_S = 300.0
MAX_REPLICAS = 6
STEPS = {
    "SGPodRestarting": ["delete_pod"],
    "SGConsumerLagHigh": ["scale"],
    "SGSaturated": ["scale"],
    "SGAvailabilityLow": ["restart", "rollback", "scale"],
    "SGLatencyHigh": ["restart", "rollback", "scale"],
}


class Runbook:
    def __init__(self, ns: str, prometheus: str, app: str) -> None:
        self.ns = ns
        self.prom = prometheus
        self.argo_app = app
        self.http = httpx.Client(timeout=10)
        self.apps = client.AppsV1Api()
        self.core = client.CoreV1Api()
        self.custom = client.CustomObjectsApi()
        # (alert, target) -> (next step index, when the last step ran)
        self.progress: dict[tuple[str, str], tuple[int, float]] = {}
        self.log: list[dict[str, Any]] = []

    def firing(self) -> list[dict[str, str]]:
        q = f'ALERTS{{alertstate="firing",namespace="{self.ns}"}}'
        r = self.http.get(f"{self.prom}/api/v1/query", params={"query": q})
        r.raise_for_status()
        return [row["metric"] for row in r.json()["data"]["result"]]

    def cycle(self, now: float) -> None:
        active = set()
        for m in self.firing():
            alert = m.get("alertname", "")
            target = m.get("pod", "") if alert == "SGPodRestarting" else m.get("app", "")
            if alert not in STEPS or not target:
                continue
            active.add((alert, target))
            step, last = self.progress.get((alert, target), (0, float("-inf")))
            if step >= len(STEPS[alert]) or now - last < STEP_WAIT_S:
                continue
            action = STEPS[alert][step]
            outcome = "applied"
            try:
                self.run(action, target)
            except Exception as e:
                outcome = f"failed: {str(e)[:200]}"
            self.progress[(alert, target)] = (step + 1, now)
            row = {
                "at": now,
                "alert": alert,
                "target": target,
                "action": action,
                "outcome": outcome,
            }
            self.log.append(row)
            print(json.dumps(row), flush=True)
        # An alert that stopped firing starts its runbook from the top next time.
        for key in list(self.progress):
            if key not in active:
                del self.progress[key]

    def run(self, action: str, target: str) -> None:
        if action == "delete_pod":
            self.core.delete_namespaced_pod(target, self.ns)
        elif action == "scale":
            d = self.apps.read_namespaced_deployment(target, self.ns)
            n = min(MAX_REPLICAS, (d.spec.replicas or 0) + 2)
            self.apps.patch_namespaced_deployment_scale(target, self.ns, {"spec": {"replicas": n}})
        elif action == "restart":
            stamp = datetime.datetime.now(datetime.UTC).isoformat()
            body = {
                "spec": {
                    "template": {
                        "metadata": {"annotations": {"kubectl.kubernetes.io/restartedAt": stamp}}
                    }
                }
            }
            self.apps.patch_namespaced_deployment(target, self.ns, body)
        elif action == "rollback":
            a = self.custom.get_namespaced_custom_object(
                "argoproj.io", "v1alpha1", "argocd", "applications", self.argo_app
            )
            assert isinstance(a, dict)
            params = a["spec"]["source"].get("helm", {}).get("parameters", []) or []
            kept = [p for p in params if not str(p["name"]).startswith(f"release.{target}.")]
            patch: dict[str, Any] = {"spec": {"source": {"helm": {"parameters": kept}}}}
            self.custom.patch_namespaced_custom_object(
                "argoproj.io", "v1alpha1", "argocd", "applications", self.argo_app, patch
            )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="sentrygrid-runbook")
    p.add_argument("--namespace", default="shop")
    p.add_argument(
        "--prometheus", default="http://kube-prometheus-stack-prometheus.monitoring:9090"
    )
    p.add_argument("--argocd-app", default="shop")
    p.add_argument("--interval", type=float, default=15)
    args = p.parse_args(argv)
    kubeconfig.load_incluster_config()  # type: ignore[no-untyped-call]
    rb = Runbook(args.namespace, args.prometheus, args.argocd_app)
    while True:
        try:
            rb.cycle(time.time())
        except Exception as e:
            print(json.dumps({"error": str(e)[:300]}), flush=True)
        time.sleep(args.interval)


if __name__ == "__main__":
    sys.exit(main())
