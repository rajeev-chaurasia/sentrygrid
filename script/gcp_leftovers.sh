#!/usr/bin/env bash
# Lists every billable resource the evidence runs could have left in the
# project and exits 1 if any remain. Run after terraform destroy; its output
# is the record that the project was left clean.
set -uo pipefail
PROJECT=${1:?project}
found=0

check() {
  local what=$1; shift
  local out
  out=$("$@" 2>/dev/null)
  if [ -n "$out" ]; then
    echo "LEFT: $what"
    echo "$out" | sed 's/^/  /'
    found=1
  else
    echo "none: $what"
  fi
}

check "GKE clusters"            gcloud container clusters list --project "$PROJECT" --format="value(name,location)"
check "compute instances"       gcloud compute instances list --project "$PROJECT" --format="value(name,zone)"
check "persistent disks"        gcloud compute disks list --project "$PROJECT" --format="value(name,zone)"
check "static addresses"        gcloud compute addresses list --project "$PROJECT" --format="value(name,region)"
check "forwarding rules"        gcloud compute forwarding-rules list --project "$PROJECT" --format="value(name,region)"
check "target pools"            gcloud compute target-pools list --project "$PROJECT" --format="value(name,region)"
check "backend services"        gcloud compute backend-services list --project "$PROJECT" --format="value(name)"
check "sentrygrid networks"          gcloud compute networks list --project "$PROJECT" --filter="name=sentrygrid" --format="value(name)"
check "sentrygrid firewall rules"    gcloud compute firewall-rules list --project "$PROJECT" --filter="network~sentrygrid" --format="value(name)"
check "sentrygrid snapshots"         gcloud compute snapshots list --project "$PROJECT" --filter="labels.sentrygrid=true" --format="value(name)"
check "artifact repositories"   gcloud artifacts repositories list --project "$PROJECT" --location=us-central1 --filter="name~sentrygrid" --format="value(name)"
check "sentrygrid service accounts"  gcloud iam service-accounts list --project "$PROJECT" --filter="email~^sentrygrid-" --format="value(email)"
check "sentrygrid IAM bindings"      sh -c "gcloud projects get-iam-policy '$PROJECT' --flatten=bindings[].members --filter='bindings.members~sentrygrid-(nodes|build)@' --format='value(bindings.role)'"
check "sentrygrid build buckets"     gcloud storage buckets list --project "$PROJECT" --filter="name~sentrygrid" --format="value(name)"

if [ "$found" = 1 ]; then
  echo "resources remain"
  exit 1
fi
echo "project clean"
