#!/usr/bin/env bash
# Brings up the shop and its monitoring on a local kind cluster.
set -euo pipefail
cd "$(dirname "$0")/.."

if ! kind get clusters | grep -qx sentrygrid; then
  kind create cluster --config deploy/kind/cluster.yaml
fi
docker build -q -t sentrygrid:dev . >/dev/null
kind load docker-image sentrygrid:dev --name sentrygrid

helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
helm repo add grafana https://grafana.github.io/helm-charts >/dev/null 2>&1 || true
helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null 2>&1 || true
helm repo update >/dev/null

helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack -n monitoring \
  --create-namespace --version 94.2.2 -f deploy/monitoring/prometheus-values.yaml --wait --timeout 10m
helm upgrade --install tempo grafana/tempo -n monitoring --version 1.24.4 --wait
helm upgrade --install otel-collector open-telemetry/opentelemetry-collector -n monitoring --version 0.183.2 \
  -f deploy/monitoring/otel-values.yaml --wait

helm upgrade --install shop deploy/chart/shop -n shop --create-namespace --wait --timeout 10m
kubectl -n shop get pods
