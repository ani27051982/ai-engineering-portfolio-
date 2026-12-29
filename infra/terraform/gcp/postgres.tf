# Author: Animesh Kumar Dubey

# Cloud SQL for PostgreSQL 16 on a private IP only (private services access), TLS enforced, with one
# database per project. pgvector is supported on Cloud SQL; the db-bootstrap Job in infra/k8s/db-bootstrap
# creates each project's login role and runs the grants and `CREATE EXTENSION IF NOT EXISTS vector`.
#
# The project roles are not google_sql_user resources: Cloud SQL puts every built-in user made through its API
# into cloudsqlsuperuser, the role that owns the databases, so each project could read and drop the others'.

resource "random_password" "postgres_admin" {
  length           = 32
  special          = true
  override_special = "-_"
}

resource "random_password" "postgres_project" {
  for_each = local.projects

  length           = 32
  special          = true
  override_special = "-_"
}

resource "random_id" "postgres_suffix" {
  # Cloud SQL instance names cannot be reused for about a week after deletion.
  byte_length = 2
}

resource "google_sql_database_instance" "main" {
  name                = "${local.name}-pg-${random_id.postgres_suffix.hex}"
  region              = var.region
  database_version    = "POSTGRES_16"
  deletion_protection = var.deletion_protection
  encryption_key_name = var.kms_key_name

  settings {
    edition                     = var.postgres_edition
    tier                        = var.postgres_tier
    availability_type           = var.high_availability ? "REGIONAL" : "ZONAL"
    disk_type                   = "PD_SSD"
    disk_size                   = var.postgres_disk_size_gb
    disk_autoresize             = true
    deletion_protection_enabled = var.deletion_protection
    user_labels                 = local.labels

    ip_configuration {
      ipv4_enabled                                  = false
      private_network                               = google_compute_network.main.id
      allocated_ip_range                            = google_compute_global_address.private_service_access.name
      enable_private_path_for_google_cloud_services = true
      ssl_mode                                      = "ENCRYPTED_ONLY"
    }

    backup_configuration {
      enabled                        = true
      start_time                     = "03:00"
      point_in_time_recovery_enabled = var.high_availability
      transaction_log_retention_days = var.high_availability ? 7 : null

      backup_retention_settings {
        retained_backups = 7
      }
    }

    maintenance_window {
      day          = 7
      hour         = 4
      update_track = "stable"
    }

    insights_config {
      query_insights_enabled = true
    }

    database_flags {
      name  = "log_min_duration_statement"
      value = "500"
    }
  }

  depends_on = [google_service_networking_connection.private_service_access]
}

# ABANDON on the user and the databases: the API refuses to delete a PostgreSQL user that has been granted SQL
# roles and a database that other roles may connect to, which would stop `terraform destroy` half way. They go
# with the instance. A project taken out of `projects` therefore leaves its database behind: drop it by hand,
# or import it when the project comes back.
resource "google_sql_user" "admin" {
  name            = "platform_admin"
  instance        = google_sql_database_instance.main.name
  password        = random_password.postgres_admin.result
  deletion_policy = "ABANDON"
}

# Earlier versions made the project roles here. Terraform only forgets them: the API refuses to delete a used role, and
# the projects still log in with it. "Updating an environment made with an earlier version" in infra/README.md.
removed {
  from = google_sql_user.project

  lifecycle {
    destroy = false
  }
}

resource "google_sql_database" "project" {
  for_each = local.projects

  name            = each.value.database
  instance        = google_sql_database_instance.main.name
  deletion_policy = "ABANDON"
}
