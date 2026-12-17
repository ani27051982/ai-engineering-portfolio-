# Author: Animesh Kumar Dubey

# Memorystore for Redis on private services access, AUTH on and TLS (server authentication, port 6378).
# Clients verify the server against the instance CA, which is included in each runtime secret as
# REDIS_CA_CERT.

resource "google_redis_instance" "main" {
  name           = "${local.name}-redis"
  region         = var.region
  tier           = var.high_availability ? "STANDARD_HA" : "BASIC"
  memory_size_gb = var.redis_memory_gb
  redis_version  = var.redis_version
  replica_count  = var.high_availability ? 1 : null

  connect_mode       = "PRIVATE_SERVICE_ACCESS"
  authorized_network = google_compute_network.main.id
  reserved_ip_range  = google_compute_global_address.private_service_access.name

  auth_enabled            = true
  transit_encryption_mode = "SERVER_AUTHENTICATION"
  customer_managed_key    = var.kms_key_name
  deletion_protection     = var.deletion_protection

  maintenance_policy {
    weekly_maintenance_window {
      day = "SUNDAY"
      start_time {
        hours   = 5
        minutes = 0
      }
    }
  }

  labels = local.labels

  depends_on = [google_service_networking_connection.private_service_access]
}
