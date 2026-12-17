# Author: Animesh Kumar Dubey

# GKE Autopilot, regional, with private nodes.
#
# Why Autopilot rather than Standard: the fifteen services and their web UIs are small, stateless deployments whose data lives
# in managed services, so node management adds work without adding value. Autopilot bills per pod request
# (cheap at low utilisation), spreads the control plane and nodes across zones, enforces a hardened
# baseline (Workload Identity always on, Shielded nodes, no privileged pods, Container-Optimized OS) and
# upgrades nodes automatically. Standard remains the better fit for GPU pools, DaemonSets that need host
# access, or tight bin-packing of large steady workloads.

resource "google_service_account" "gke_nodes" {
  account_id   = trimsuffix(substr("${local.name}-gke-nodes", 0, 30), "-")
  display_name = "GKE Autopilot nodes for ${local.name}"
}

# Least-privilege node identity: logs, metrics and image pulls only.
resource "google_project_iam_member" "gke_nodes" {
  for_each = toset([
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
    "roles/monitoring.viewer",
    "roles/stackdriver.resourceMetadata.writer",
    "roles/autoscaling.metricsWriter",
    "roles/artifactregistry.reader",
  ])

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.gke_nodes.email}"
}

resource "google_container_cluster" "main" {
  name     = local.name
  location = var.region

  enable_autopilot    = true
  deletion_protection = var.deletion_protection

  network    = google_compute_network.main.id
  subnetwork = google_compute_subnetwork.nodes.id

  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }

  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = var.private_endpoint
  }

  dynamic "master_authorized_networks_config" {
    for_each = length(var.master_authorized_cidrs) > 0 ? [1] : []
    content {
      dynamic "cidr_blocks" {
        for_each = var.master_authorized_cidrs
        content {
          cidr_block   = cidr_blocks.value
          display_name = "authorized-${cidr_blocks.key}"
        }
      }
    }
  }

  release_channel {
    channel = var.gke_release_channel
  }

  cluster_autoscaling {
    auto_provisioning_defaults {
      service_account = google_service_account.gke_nodes.email
      oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    }
  }

  dynamic "database_encryption" {
    for_each = var.kms_key_name == null ? [] : [1]
    content {
      state    = "ENCRYPTED"
      key_name = var.kms_key_name
    }
  }

  # Six hours on Saturday and Sunday: GKE needs at least 48 hours of maintenance availability per 32 days.
  maintenance_policy {
    recurring_window {
      start_time = "2026-01-04T03:00:00Z"
      end_time   = "2026-01-04T09:00:00Z"
      recurrence = "FREQ=WEEKLY;BYDAY=SA,SU"
    }
  }

  resource_labels = local.labels

  depends_on = [
    google_project_service.enabled,
    google_project_iam_member.gke_nodes,
  ]
}
