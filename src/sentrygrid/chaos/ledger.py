"""Every row a run emits, kept in the cluster as it is written.

A run lasts hours. Its pod can be lost to a node going away, and the laptop
that started it can sleep through the end, so the log is no place to keep
results. Each row becomes its own ConfigMap, labelled with the run's name: a
retried pod reads what is already decided and goes on from there, and
script/run_job.sh collects the rows from here rather than from a log.
"""

from __future__ import annotations

import json
import time
from typing import Any

from kubernetes import client

from sentrygrid.collect import items

NAMESPACE = "chaos"
LABEL = "sentrygrid.dev/run"


class Ledger:
    def __init__(self, run: str, core: Any = None) -> None:
        self.run = run
        self.core = core if core is not None else client.CoreV1Api()

    def rows(self) -> list[dict[str, Any]]:
        maps = items(
            self.core.list_namespaced_config_map(NAMESPACE, label_selector=f"{LABEL}={self.run}")
        )
        # Names carry the time written, so sorting them restores the order.
        maps.sort(key=lambda m: str(m["metadata"]["name"]))
        return [json.loads(m["data"]["row"]) for m in maps]

    def decided(self) -> set[int]:
        return {int(r["id"]) for r in self.rows() if "id" in r}

    def append(self, row: dict[str, Any]) -> None:
        name = f"{self.run}-{time.time_ns():020d}"
        body: Any = {
            "metadata": {"name": name, "labels": {LABEL: self.run}},
            "data": {"row": json.dumps(row)},
        }
        self.core.create_namespaced_config_map(NAMESPACE, body)


class Emit:
    """Print a row for anyone following the log, and keep it in the ledger."""

    def __init__(self, ledger: Ledger | None) -> None:
        self.ledger = ledger

    def __call__(self, row: dict[str, Any]) -> None:
        print(json.dumps(row), flush=True)
        if self.ledger is not None:
            self.ledger.append(row)
