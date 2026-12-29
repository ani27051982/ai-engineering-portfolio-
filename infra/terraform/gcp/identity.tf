# Author: Animesh Kumar Dubey

# GKE Workload Identity: one Google service account per project (plus one for the database bootstrap Job
# and, with enable_sign_in, one for Keycloak).
# The Kubernetes service account <namespace>/<sa> may impersonate it (roles/iam.workloadIdentityUser), and
# it may read only its own Secret Manager secret and connect to the Managed Kafka cluster and, through the
# Cloud SQL Auth Proxy sidecar that some gcp overlays run, to the Cloud SQL instance.

locals {
  workload_pool = "${var.project_id}.svc.id.goog"

  workloads = merge(
    { for slug, p in local.projects : slug => { namespace = p.namespace, service_account = p.service_account, gsa_id = p.gsa_id } },
    { "db-bootstrap" = { namespace = var.bootstrap_namespace, service_account = "db-bootstrap", gsa_id = "${local.env_short}-db-bootstrap" } },
    { for key in local.sign_in : key => { namespace = local.keycloak.namespace, service_account = local.keycloak.service_account, gsa_id = "${local.env_short}-keycloak" } },
  )
}

resource "google_service_account" "workload" {
  for_each = local.workloads

  account_id   = each.value.gsa_id
  display_name = "${local.name} ${each.key}"
  description  = "Workload identity for ${each.value.namespace}/${each.value.service_account}"

  depends_on = [google_project_service.enabled]
}

resource "google_service_account_iam_member" "workload_identity" {
  for_each = local.workloads

  service_account_id = google_service_account.workload[each.key].name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${local.workload_pool}[${each.value.namespace}/${each.value.service_account}]"

  # The workload identity pool exists once the first GKE cluster in the project does.
  depends_on = [google_container_cluster.main]
}

resource "google_secret_manager_secret_iam_member" "project" {
  for_each = local.projects

  secret_id = google_secret_manager_secret.runtime[each.key].id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.workload[each.key].member
}

resource "google_secret_manager_secret_iam_member" "db_bootstrap" {
  secret_id = google_secret_manager_secret.db_bootstrap.id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.workload["db-bootstrap"].member
}

# Managed Kafka has no per-cluster IAM resource in the provider; the client role is granted on the project
# and limited to this cluster with an IAM condition.
resource "google_project_iam_member" "kafka_client" {
  for_each = local.projects

  project = var.project_id
  role    = "roles/managedkafka.client"
  member  = google_service_account.workload[each.key].member

  condition {
    title       = "only-${local.kafka_cluster_id}"
    description = "Limits the grant to the ${local.kafka_cluster_id} cluster"
    expression  = "resource.name.startsWith(\"projects/${var.project_id}/locations/${var.region}/clusters/${local.kafka_cluster_id}\")"
  }
}

# The Cloud SQL Auth Proxy checks this role; logging in to PostgreSQL still takes the project's own password.
# The condition follows the "Use IAM Conditions" page of the Cloud SQL documentation.
resource "google_project_iam_member" "cloudsql_client" {
  for_each = local.projects

  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = google_service_account.workload[each.key].member

  condition {
    title       = "only-${local.name}-pg"
    description = "Limits the grant to the Cloud SQL instance of ${local.name}"
    expression  = "resource.name == \"projects/${var.project_id}/instances/${google_sql_database_instance.main.name}\" && resource.service == \"sqladmin.googleapis.com\""
  }
}
