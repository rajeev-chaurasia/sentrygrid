#!/usr/bin/env bash
# Creates the GKE cluster for the measured runs and installs what surrounds
# the shop: kube-prometheus-stack, Tempo, an OpenTelemetry collector and
# Argo CD. The shop is then deployed by Argo CD, and the controller by Helm.
set -euo pipefail
cd "$(dirname "$0")/.."
PROJECT=${PROJECT:?set PROJECT}
VERSION=${VERSION:-$(git rev-parse --short HEAD)}

terraform -chdir=deploy/terraform init -input=false >/dev/null
terraform -chdir=deploy/terraform plan -input=false -var "project=$PROJECT" -out=tfplan >/dev/null
# A plan that replaces anything is stopped for a person to read: a node_config
# difference once recreated a whole cluster.
if terraform -chdir=deploy/terraform show -no-color tfplan | grep -q "must be replaced"; then
  echo "the plan replaces existing resources; read it with terraform show before applying" >&2
  exit 1
fi
terraform -chdir=deploy/terraform apply -input=false tfplan
REGISTRY=$(terraform -chdir=deploy/terraform output -raw registry)
eval "$(terraform -chdir=deploy/terraform output -raw get_credentials)"

if ! gcloud artifacts docker images describe "$REGISTRY/sentrygrid:$VERSION" >/dev/null 2>&1; then
  gcloud builds submit --project "$PROJECT" --region us-central1 --config deploy/cloudbuild.yaml \
    --service-account "$(terraform -chdir=deploy/terraform output -raw build_service_account)" \
    --gcs-source-staging-dir "gs://$(terraform -chdir=deploy/terraform output -raw build_bucket)/source" \
    --substitutions "_REGISTRY=$REGISTRY,_VERSION=$VERSION" .
fi

helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
helm repo add argo https://argoproj.github.io/argo-helm >/dev/null 2>&1 || true
helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null 2>&1 || true
helm repo add grafana https://grafana.github.io/helm-charts >/dev/null 2>&1 || true
helm repo update >/dev/null

helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack -n monitoring \
  --create-namespace --version 94.2.2 -f deploy/monitoring/prometheus-values.yaml --wait --timeout 10m
helm upgrade --install tempo grafana/tempo -n monitoring --version 1.24.4 --wait
helm upgrade --install otel-collector open-telemetry/opentelemetry-collector -n monitoring --version 0.183.2 \
  -f deploy/monitoring/otel-values.yaml --wait
helm upgrade --install argocd argo/argo-cd -n argocd --create-namespace --version 10.20.0 \
  -f deploy/argocd/values.yaml --wait

awk -v tag="$VERSION" -v repo="$REGISTRY/sentrygrid" '
      /name: image.tag/ {sub(/REPLACED_BY_SCRIPT/, tag)}
      /name: image.repository/ {sub(/REPLACED_BY_SCRIPT/, repo)}
      {print}' deploy/argocd/shop-gke.yaml | kubectl apply -f -
echo "waiting for Argo CD to deploy the shop"
until [ "$(kubectl -n argocd get application shop -o jsonpath='{.status.sync.status}/{.status.health.status}')" = Synced/Healthy ]; do
  sleep 10
done
helm upgrade --install sentrygrid deploy/chart/sentrygrid -n sentrygrid --create-namespace \
  --set image.repository="$REGISTRY/sentrygrid" --set image.tag="$VERSION" \
  --set 'nodeSelector.sentrygrid\.dev/pool=system' --wait
kubectl apply -f deploy/chaos/rbac.yaml >/dev/null
kubectl -n shop get pods -o wide
