"""Carry out an allowed Action against the cluster.

Evictions go through the Eviction API rather than a pod delete, so the API
server checks the PodDisruptionBudget a second time, independently of the
guard. Rollbacks change the Argo CD Application, which stays the only thing
that deploys the shop.
"""

from __future__ import annotations

from typing import Any

from kubernetes import client

from sentrygrid.core.model import Action, ActionKind

MANAGER = "sentrygrid"


class Actuator:
    def __init__(self, namespace: str, argocd_app: str, argocd_namespace: str = "argocd") -> None:
        self.ns = namespace
        self.app = argocd_app
        self.app_ns = argocd_namespace
        self.apps = client.AppsV1Api()
        self.core = client.CoreV1Api()
        self.custom = client.CustomObjectsApi()

    def apply(self, a: Action) -> None:
        match a.kind:
            case ActionKind.SCALE:
                self.apps.patch_namespaced_deployment_scale(
                    a.service, self.ns, {"spec": {"replicas": a.replicas}}, field_manager=MANAGER
                )
            case ActionKind.EVICT | ActionKind.RESTART:
                self.core.create_namespaced_pod_eviction(
                    a.pod,
                    self.ns,
                    client.V1Eviction(metadata=client.V1ObjectMeta(name=a.pod, namespace=self.ns)),
                )
            case ActionKind.ROLLBACK:
                self.rollback(a.service, a.release)
            case ActionKind.HOLD:
                pass

    def application(self) -> dict[str, Any]:
        app = self.custom.get_namespaced_custom_object(
            "argoproj.io", "v1alpha1", self.app_ns, "applications", self.app
        )
        assert isinstance(app, dict)
        return app

    def rollback(self, service: str, release: str) -> None:
        app = self.application()
        prefix = f"release.{service}."
        params = [
            p
            for p in app["spec"]["source"].get("helm", {}).get("parameters", []) or []
            if not str(p["name"]).startswith(prefix)
        ]
        params += release_params(app.get("status", {}).get("history", []), service, release)
        # A bad release's own sync can keep retrying against pods that never
        # become healthy, and Argo CD starts no new sync while one runs.
        if app.get("status", {}).get("operationState", {}).get("phase") == "Running":
            self._patch({"status": {"operationState": {"phase": "Terminating"}}})
        self._patch(
            {
                "metadata": {
                    "annotations": {
                        "sentrygrid.dev/last-action": f"rollback {service} to {release}"
                    }
                },
                "spec": {
                    "source": {"helm": {"parameters": sorted(params, key=lambda p: p["name"])}}
                },
            }
        )

    def _patch(self, body: dict[str, Any]) -> None:
        # A dict body goes out as a JSON merge patch.
        self.custom.patch_namespaced_custom_object(
            "argoproj.io", "v1alpha1", self.app_ns, "applications", self.app, body
        )


def release_params(
    history: list[dict[str, Any]], service: str, release: str
) -> list[dict[str, str]]:
    """The release.<service>.* parameters of the newest deploy that ran `release`."""
    prefix = f"release.{service}."
    for entry in reversed(history):
        params = entry.get("source", {}).get("helm", {}).get("parameters", []) or []
        mine = [
            {"name": str(p["name"]), "value": str(p["value"])}
            for p in params
            if str(p["name"]).startswith(prefix)
        ]
        version = next((p["value"] for p in mine if p["name"] == prefix + "version"), "v1")
        if version == release:
            return mine
    # The chart's defaults are release v1, so going back to it means no
    # per-service parameters at all.
    return []
