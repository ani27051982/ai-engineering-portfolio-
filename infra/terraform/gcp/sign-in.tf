# Author: Animesh Kumar Dubey

# What the shared sign-in (shared/sign-in-gateway) needs, with enable_sign_in: Keycloak's database login, its secret and
# the identity that reads it. The db-bootstrap Job makes the login role. The
# image repositories are in registry.tf.
# Keycloak is not in `projects`: it uses no Redis, and each project slot stands for one of the 16 Redis indexes.

locals {
  # The names that shared/sign-in-gateway/k8s/keycloak/overlays/gcp expects.
  keycloak = {
    namespace       = "identity"
    service_account = "identity-secrets"
    database        = "keycloak"
    db_user         = "keycloak_app"
  }

  # Key of Keycloak in the maps of workloads and resources; empty when the sign-in is off.
  sign_in        = var.enable_sign_in ? ["keycloak"] : []
  sign_in_images = var.enable_sign_in ? ["sign-in-gateway", "sign-in-keycloak"] : []

  bootstrap_sign_in = [
    for key in local.sign_in : "${local.keycloak.database} ${local.keycloak.db_user} ${random_password.keycloak_db[key].result}"
  ]

  keycloak_secret = {
    for key in local.sign_in : key => merge(
      {
        KC_DB_URL      = "jdbc:postgresql://${google_sql_database_instance.main.private_ip_address}:5432/${local.keycloak.database}?sslmode=require"
        KC_DB_USERNAME = local.keycloak.db_user
        KC_DB_PASSWORD = random_password.keycloak_db[key].result
      },
      # Read at the first start only.
      var.keycloak_bootstrap_admin ? {
        KC_BOOTSTRAP_ADMIN_USERNAME = "bootstrap-admin"
        KC_BOOTSTRAP_ADMIN_PASSWORD = random_password.keycloak_admin[key].result
      } : {},
    )
  }
}

resource "random_password" "keycloak_db" {
  for_each = toset(local.sign_in)

  length           = 32
  special          = true
  override_special = "-_"
}

resource "random_password" "keycloak_admin" {
  for_each = toset(local.sign_in)

  length           = 32
  special          = true
  override_special = "-_"
}

# ABANDON for the same reason as the projects' databases in postgres.tf.
resource "google_sql_database" "keycloak" {
  for_each = toset(local.sign_in)

  name            = local.keycloak.database
  instance        = google_sql_database_instance.main.name
  deletion_policy = "ABANDON"
}

resource "google_secret_manager_secret" "keycloak" {
  for_each = toset(local.sign_in)

  secret_id           = "${local.name}-${each.key}-runtime"
  deletion_protection = var.deletion_protection
  labels              = merge(local.labels, { "app" = each.key })

  replication {
    auto {
      dynamic "customer_managed_encryption" {
        for_each = local.secret_replication_kms
        content {
          kms_key_name = customer_managed_encryption.value
        }
      }
    }
  }

  depends_on = [google_project_service.enabled]
}

resource "google_secret_manager_secret_version" "keycloak" {
  for_each = toset(local.sign_in)

  secret      = google_secret_manager_secret.keycloak[each.key].id
  secret_data = jsonencode(local.keycloak_secret[each.key])
}

resource "google_secret_manager_secret_iam_member" "keycloak" {
  for_each = toset(local.sign_in)

  secret_id = google_secret_manager_secret.keycloak[each.key].id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.workload[each.key].member
}
