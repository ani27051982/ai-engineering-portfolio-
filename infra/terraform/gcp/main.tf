# Author: Animesh Kumar Dubey

# Required APIs, shared naming and per-project settings.

locals {
  name      = "${var.name_prefix}-${var.environment}"
  env_short = substr(var.environment, 0, 4)

  labels = merge(var.labels, {
    "project"     = "ai-engineering-portfolio"
    "environment" = var.environment
    "managed-by"  = "terraform"
  })

  projects = {
    for idx, slug in var.projects : slug => {
      namespace       = lookup(var.project_namespaces, slug, slug)
      service_account = slug
      database        = replace(slug, "-", "_")
      db_user         = "${replace(slug, "-", "_")}_app"
      redis_db        = idx
      secret_id       = "${local.name}-${slug}-runtime"
      # Google service account IDs: 6-30 characters.
      gsa_id = trimsuffix(substr("${local.env_short}-${slug}", 0, 30), "-")
    }
  }

  apis = concat([
    "compute.googleapis.com",
    "container.googleapis.com",
    "servicenetworking.googleapis.com",
    "sqladmin.googleapis.com",
    "redis.googleapis.com",
    "managedkafka.googleapis.com",
    "artifactregistry.googleapis.com",
    "secretmanager.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "cloudresourcemanager.googleapis.com",
  ], var.enable_vertex_ai ? ["aiplatform.googleapis.com"] : [])
}

resource "google_project_service" "enabled" {
  for_each = toset(local.apis)

  project = var.project_id
  service = each.value

  # Leave APIs on at destroy: other workloads in the project may use them.
  disable_on_destroy = false
}
