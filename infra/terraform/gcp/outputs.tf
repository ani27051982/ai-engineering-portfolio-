# Terraform outputs for GCP: GKE cluster, Artifact Registry, Cloud SQL, Redis,
# Kafka and workload values.
#
# Author: Animesh Kumar Dubey

output "project_id" {
  description = "Google Cloud project ID."
  value       = var.project_id
}

output "region" {
  description = "Region."
  value       = var.region
}

output "cluster_name" {
  description = "GKE Autopilot cluster name."
  value       = google_container_cluster.main.name
}

output "kubeconfig_command" {
  description = "Writes a kubeconfig entry for the cluster."
  value       = "gcloud container clusters get-credentials ${google_container_cluster.main.name} --region ${var.region} --project ${var.project_id}"
}

output "artifact_registry_host" {
  description = "Artifact Registry host for gcloud auth configure-docker."
  value       = "${var.region}-docker.pkg.dev"
}

output "artifact_registry_repositories" {
  description = "Image path prefix per project, and with enable_sign_in for sign-in-gateway and sign-in-keycloak."
  value       = { for slug, r in google_artifact_registry_repository.project : slug => "${var.region}-docker.pkg.dev/${var.project_id}/${r.repository_id}/${slug}" }
}

output "postgres_private_ip" {
  description = "Cloud SQL private IP."
  value       = google_sql_database_instance.main.private_ip_address
}

output "postgres_connection_name" {
  description = "Cloud SQL connection name, the instance argument of the Cloud SQL Auth Proxy sidecar in the projects' gcp overlays."
  value       = google_sql_database_instance.main.connection_name
}

output "redis_host" {
  description = "Memorystore private IP and TLS port."
  value       = "${google_redis_instance.main.host}:${google_redis_instance.main.port}"
}

output "kafka_bootstrap_servers" {
  description = "Managed Kafka bootstrap address (Private Service Connect, TLS)."
  value       = local.kafka_bootstrap
}

output "workloads" {
  description = "Per project: namespace, service account, Google service account for the iam.gke.io/gcp-service-account annotation, Secret Manager secret ID and image path."
  value = {
    for slug, p in local.projects : slug => {
      namespace       = p.namespace
      service_account = p.service_account
      gsa_email       = google_service_account.workload[slug].email
      secret_id       = google_secret_manager_secret.runtime[slug].secret_id
      image           = "${var.region}-docker.pkg.dev/${var.project_id}/${slug}/${slug}"
      ui_image        = "${var.region}-docker.pkg.dev/${var.project_id}/${slug}/${slug}-ui"
      redis_db        = p.redis_db
    }
  }
}

output "sign_in" {
  description = "Values for shared/sign-in-gateway/k8s/keycloak/overlays/gcp and, for the gateway's image, for the overlays of the projects that use it. Null without enable_sign_in."
  value = one([for key in local.sign_in : {
    namespace       = local.keycloak.namespace
    service_account = local.keycloak.service_account
    gsa_email       = google_service_account.workload[key].email
    secret_id       = google_secret_manager_secret.keycloak[key].secret_id
    gateway_image   = "${var.region}-docker.pkg.dev/${var.project_id}/sign-in-gateway/sign-in-gateway"
    keycloak_image  = "${var.region}-docker.pkg.dev/${var.project_id}/sign-in-keycloak/sign-in-keycloak"
  }])
}

output "db_bootstrap" {
  description = "Values for infra/k8s/db-bootstrap/overlays/gcp."
  value = {
    namespace       = var.bootstrap_namespace
    service_account = "db-bootstrap"
    gsa_email       = google_service_account.workload["db-bootstrap"].email
    secret_id       = google_secret_manager_secret.db_bootstrap.secret_id
  }
}

output "llm" {
  description = "LLM endpoint settings for the projects' ConfigMaps (non-secret)."
  value = {
    provider = var.enable_vertex_ai ? "vertex-ai" : "none"
    project  = var.project_id
    location = var.vertex_ai_location
    models   = var.vertex_ai_models
    auth     = "Application Default Credentials from GKE Workload Identity"
  }
}
