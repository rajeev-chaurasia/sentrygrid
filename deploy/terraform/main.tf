# One zonal GKE cluster for the measured runs. Everything carries the
# sentrygrid label, which script/gcp_leftovers.sh uses to prove nothing was
# left behind after terraform destroy.

terraform {
  required_version = ">= 1.9"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

variable "project" { type = string }

variable "region" {
  type    = string
  default = "us-central1"
}

variable "zone" {
  type    = string
  default = "us-central1-a"
}

# Room for every service at two replicas plus two services scaled out to six
# at once, so a scale-up never waits on capacity.
variable "shop_nodes" {
  type    = number
  default = 5
}

provider "google" {
  project = var.project
  region  = var.region
  default_labels = {
    sentrygrid = "true"
  }
}

locals {
  labels = { sentrygrid = "true" }
}

resource "google_compute_network" "sentrygrid" {
  name                    = "sentrygrid"
  auto_create_subnetworks = false
}

resource "google_compute_subnetwork" "sentrygrid" {
  name                     = "sentrygrid"
  network                  = google_compute_network.sentrygrid.id
  region                   = var.region
  ip_cidr_range            = "10.20.0.0/20"
  private_ip_google_access = true
  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = "10.80.0.0/14"
  }
  secondary_ip_range {
    range_name    = "services"
    ip_cidr_range = "10.84.0.0/20"
  }
}

resource "google_artifact_registry_repository" "sentrygrid" {
  repository_id = "sentrygrid"
  location      = var.region
  format        = "DOCKER"
  labels        = local.labels
}

resource "google_service_account" "nodes" {
  account_id   = "sentrygrid-nodes"
  display_name = "SentryGrid GKE nodes"
}

resource "google_project_iam_member" "nodes" {
  for_each = toset([
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
    "roles/monitoring.viewer",
    "roles/artifactregistry.reader",
  ])
  project = var.project
  role    = each.value
  member  = "serviceAccount:${google_service_account.nodes.email}"
}

resource "google_container_cluster" "sentrygrid" {
  name                     = "sentrygrid"
  location                 = var.zone
  network                  = google_compute_network.sentrygrid.id
  subnetwork               = google_compute_subnetwork.sentrygrid.id
  depends_on               = [google_project_iam_member.nodes]
  remove_default_node_pool = true
  initial_node_count       = 1
  node_config {
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    disk_type       = "pd-standard"
  }
  # GKE reports the first node pool's settings back as the cluster's
  # node_config, and any difference forces the whole cluster to be replaced.
  lifecycle {
    ignore_changes = [node_config]
  }
  deletion_protection = false
  resource_labels     = local.labels
  release_channel {
    channel = "REGULAR"
  }
  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }
  logging_config {
    enable_components = ["SYSTEM_COMPONENTS"]
  }
  monitoring_config {
    enable_components = ["SYSTEM_COMPONENTS"]
    managed_prometheus {
      enabled = false
    }
  }
}

# Monitoring, Argo CD, the controller and the harness. Spot: a preemption
# here interrupts a run, which preflight and the run's own baseline check
# catch, rather than looking like an incident in the shop.
resource "google_container_node_pool" "system" {
  name       = "system"
  cluster    = google_container_cluster.sentrygrid.id
  location   = var.zone
  node_count = 2
  node_config {
    machine_type    = "n2-standard-4"
    spot            = true
    disk_size_gb    = 50
    disk_type       = "pd-standard"
    resource_labels = local.labels
    labels          = { "sentrygrid.dev/pool" = "system" }
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
  }
}

# The twelve services. On demand: a spot preemption here would be an
# incident nobody injected.
resource "google_container_node_pool" "shop" {
  name       = "shop"
  cluster    = google_container_cluster.sentrygrid.id
  location   = var.zone
  node_count = var.shop_nodes
  # Private: the project allows few external addresses, and these nodes only
  # pull the shop's image from Artifact Registry, which private Google access
  # reaches without one.
  network_config {
    enable_private_nodes = true
  }
  node_config {
    machine_type    = "n2-standard-4"
    disk_size_gb    = 50
    disk_type       = "pd-standard"
    resource_labels = local.labels
    labels          = { "sentrygrid.dev/pool" = "shop" }
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    taint {
      key    = "sentrygrid.dev/shop"
      value  = "true"
      effect = "NO_SCHEDULE"
    }
  }
}

# Kafka, Postgres, Redis and the load generator, apart from the services so
# a saturated service cannot starve the dependencies it calls.
resource "google_container_node_pool" "deps" {
  name       = "deps"
  cluster    = google_container_cluster.sentrygrid.id
  location   = var.zone
  node_count = 1
  node_config {
    machine_type    = "n2-standard-4"
    disk_size_gb    = 50
    disk_type       = "pd-standard"
    resource_labels = local.labels
    labels          = { "sentrygrid.dev/pool" = "deps" }
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    taint {
      key    = "sentrygrid.dev/deps"
      value  = "true"
      effect = "NO_SCHEDULE"
    }
  }
}

resource "google_service_account" "build" {
  account_id   = "sentrygrid-build"
  display_name = "SentryGrid image builds"
}

resource "google_project_iam_member" "build" {
  for_each = toset([
    "roles/logging.logWriter",
    "roles/artifactregistry.writer",
  ])
  project = var.project
  role    = each.value
  member  = "serviceAccount:${google_service_account.build.email}"
}

resource "google_storage_bucket" "build" {
  name                        = "sentrygrid-build-${var.project}"
  location                    = var.region
  force_destroy               = true
  uniform_bucket_level_access = true
  labels                      = local.labels
}

resource "google_storage_bucket_iam_member" "build" {
  bucket = google_storage_bucket.build.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.build.email}"
}

output "registry" {
  value = "${var.region}-docker.pkg.dev/${var.project}/${google_artifact_registry_repository.sentrygrid.repository_id}"
}

output "get_credentials" {
  value = "gcloud container clusters get-credentials sentrygrid --zone ${var.zone} --project ${var.project}"
}

output "build_service_account" {
  value = google_service_account.build.id
}

output "build_bucket" {
  value = google_storage_bucket.build.name
}
