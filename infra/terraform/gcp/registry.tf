# Author: Animesh Kumar Dubey

# One Artifact Registry Docker repository per project (and, with enable_sign_in, one each for the sign-in gateway and
# Keycloak), immutable tags, vulnerability scanning and cleanup
# policies. GKE nodes pull with roles/artifactregistry.reader (see kubernetes.tf).

resource "google_artifact_registry_repository" "project" {
  for_each = toset(concat(keys(local.projects), local.sign_in_images))

  repository_id = each.key
  location      = var.region
  format        = "DOCKER"
  description   = "Container images for ${each.key}"
  kms_key_name  = var.kms_key_name

  docker_config {
    immutable_tags = true
  }

  cleanup_policies {
    id     = "delete-untagged"
    action = "DELETE"
    condition {
      tag_state  = "UNTAGGED"
      older_than = "604800s"
    }
  }

  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 30
    }
  }

  labels = local.labels

  depends_on = [google_project_service.enabled]
}
