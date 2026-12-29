# Author: Animesh Kumar Dubey

# Secret Manager: one secret per project holding a JSON object whose keys become environment variables
# through External Secrets Operator, and one secret for the database bootstrap Job.

locals {
  redis_base = "rediss://:${google_redis_instance.main.auth_string}@${google_redis_instance.main.host}:${google_redis_instance.main.port}"

  runtime_secrets = {
    for slug, p in local.projects : slug => {
      DATABASE_URL            = "postgresql://${p.db_user}:${random_password.postgres_project[slug].result}@${google_sql_database_instance.main.private_ip_address}:5432/${p.database}?sslmode=require"
      REDIS_URL               = "${local.redis_base}/${p.redis_db}"
      REDIS_CA_CERT           = google_redis_instance.main.server_ca_certs[0].cert
      KAFKA_BOOTSTRAP_SERVERS = local.kafka_bootstrap
      KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
      KAFKA_SASL_MECHANISM    = "OAUTHBEARER"
      KAFKA_SASL_USERNAME     = google_service_account.workload[slug].email
      KAFKA_SASL_PASSWORD     = ""
    }
  }

  bootstrap_projects = join("\n", concat(
    [for slug, p in local.projects : "${p.database} ${p.db_user} ${random_password.postgres_project[slug].result}"],
    local.bootstrap_sign_in,
  ))

  secret_replication_kms = var.kms_key_name == null ? [] : [var.kms_key_name]
}

resource "google_secret_manager_secret" "runtime" {
  for_each = local.projects

  secret_id           = each.value.secret_id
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

resource "google_secret_manager_secret_version" "runtime" {
  for_each = local.projects

  secret      = google_secret_manager_secret.runtime[each.key].id
  secret_data = jsonencode(local.runtime_secrets[each.key])
}

resource "google_secret_manager_secret" "db_bootstrap" {
  secret_id           = "${local.name}-platform-db-bootstrap"
  deletion_protection = var.deletion_protection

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

resource "google_secret_manager_secret_version" "db_bootstrap" {
  secret = google_secret_manager_secret.db_bootstrap.id
  secret_data = jsonencode({
    PGHOST     = google_sql_database_instance.main.private_ip_address
    PGPORT     = "5432"
    PGDATABASE = "postgres"
    PGUSER     = google_sql_user.admin.name
    PGPASSWORD = random_password.postgres_admin.result
    PGSSLMODE  = "require"
    PROJECTS   = local.bootstrap_projects
    # Terraform already created the databases; the Job creates roles, grants and the extension.
    CREATE_DATABASES = "false"
  })
}
