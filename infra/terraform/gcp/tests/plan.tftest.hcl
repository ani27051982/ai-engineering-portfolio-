# Author: Animesh Kumar Dubey

# Plan-only tests with mocked providers: no Google Cloud credentials, no API calls. They evaluate every
# expression, for_each, validation and precondition the way `terraform plan` would.
#   terraform init -backend=false && terraform test

mock_provider "google" {
  mock_resource "google_redis_instance" {
    defaults = {
      host            = "10.10.0.3"
      port            = 6378
      server_ca_certs = [{ cert = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n", serial_number = "1", sha1_fingerprint = "x", create_time = "2026-01-01T00:00:00Z", expire_time = "2036-01-01T00:00:00Z" }]
    }
  }

  mock_resource "google_service_account" {
    defaults = {
      email  = "dev-workload@example-project.iam.gserviceaccount.com"
      member = "serviceAccount:dev-workload@example-project.iam.gserviceaccount.com"
    }
  }
}

mock_provider "random" {}

variables {
  project_id = "example-project-123"
}

run "dev_defaults" {
  command = plan

  assert {
    condition     = google_container_cluster.main.enable_autopilot && google_container_cluster.main.private_cluster_config[0].enable_private_nodes
    error_message = "GKE must be Autopilot with private nodes."
  }

  assert {
    condition     = google_sql_database_instance.main.settings[0].ip_configuration[0].ipv4_enabled == false
    error_message = "Cloud SQL must not have a public IP."
  }

  assert {
    condition     = length(google_sql_database.project) == 15 && length(google_artifact_registry_repository.project) == 15
    error_message = "Expected one database and one repository per default project."
  }

  assert {
    condition     = length(google_service_account_iam_member.workload_identity) == 16
    error_message = "Expected a Workload Identity binding per project plus the bootstrap Job."
  }

  assert {
    condition     = alltrue([for w in local.workloads : length(w.gsa_id) >= 6 && length(w.gsa_id) <= 30])
    error_message = "Google service account IDs must be 6 to 30 characters."
  }

  assert {
    condition     = google_redis_instance.main.tier == "BASIC" && google_redis_instance.main.transit_encryption_mode == "SERVER_AUTHENTICATION"
    error_message = "Dev Redis is Basic tier with TLS."
  }

  assert {
    condition     = local.kafka_bootstrap == "bootstrap.aiport-dev-kafka.us-central1.managedkafka.example-project-123.cloud.goog:9092"
    error_message = "Unexpected Managed Kafka bootstrap address."
  }

  assert {
    condition     = length(google_project_iam_member.cloudsql_client) == 15
    error_message = "The Cloud SQL Auth Proxy sidecar needs roles/cloudsql.client on each project's service account."
  }

  assert {
    condition     = google_sql_user.admin.deletion_policy == "ABANDON" && alltrue([for db in google_sql_database.project : db.deletion_policy == "ABANDON"])
    error_message = "The Cloud SQL API refuses to delete used PostgreSQL users and databases, so destroy must abandon them."
  }

  assert {
    condition     = length(google_sql_database.keycloak) == 0 && length(google_secret_manager_secret.keycloak) == 0 && length(local.bootstrap_sign_in) == 0 && output.sign_in == null
    error_message = "The shared sign-in must create nothing until enable_sign_in is set."
  }
}

run "prod_with_vertex" {
  command = plan

  variables {
    environment       = "prod"
    high_availability = true
    enable_vertex_ai  = true
    vertex_ai_models  = ["gemini-2.5-flash", "text-embedding-005"]
    kafka_topics = {
      "incident-response-agents" = [{ name = "ops.alerts" }, { name = "ops.actions", partitions = 6 }]
    }
  }

  assert {
    condition     = google_sql_database_instance.main.settings[0].availability_type == "REGIONAL" && google_redis_instance.main.tier == "STANDARD_HA"
    error_message = "High availability makes Cloud SQL regional and Redis Standard HA."
  }

  assert {
    condition     = length(google_project_iam_member.vertex_ai_user) == 15 && contains(local.apis, "aiplatform.googleapis.com")
    error_message = "Vertex AI enables the API and grants each project the user role."
  }

  assert {
    condition     = length(google_managed_kafka_topic.topic) == 2
    error_message = "Expected the two configured topics."
  }
}

run "sign_in" {
  command = plan

  variables {
    enable_sign_in = true
  }

  assert {
    condition     = google_sql_database.keycloak["keycloak"].name == "keycloak" && google_sql_database.keycloak["keycloak"].deletion_policy == "ABANDON"
    error_message = "Keycloak needs a database, which destroy abandons like the others."
  }

  assert {
    condition     = google_artifact_registry_repository.project["sign-in-gateway"].repository_id == "sign-in-gateway" && google_artifact_registry_repository.project["sign-in-keycloak"].repository_id == "sign-in-keycloak"
    error_message = "The gateway and Keycloak need an image repository each."
  }

  assert {
    condition     = google_service_account_iam_member.workload_identity["keycloak"].member == "serviceAccount:example-project-123.svc.id.goog[identity/identity-secrets]"
    error_message = "The identity must trust the service account of Keycloak's overlay."
  }

  assert {
    condition     = google_secret_manager_secret.keycloak["keycloak"].secret_id == "aiport-dev-keycloak-runtime" && google_secret_manager_secret_iam_member.keycloak["keycloak"].role == "roles/secretmanager.secretAccessor"
    error_message = "Keycloak's identity must read Keycloak's secret."
  }

  assert {
    condition = jsonencode(sort(nonsensitive(keys(local.keycloak_secret["keycloak"])))) == jsonencode([
      "KC_BOOTSTRAP_ADMIN_PASSWORD", "KC_BOOTSTRAP_ADMIN_USERNAME", "KC_DB_PASSWORD", "KC_DB_URL", "KC_DB_USERNAME",
    ])
    error_message = "Keycloak's secret must hold the five keys its overlay reads."
  }

  assert {
    condition     = length(local.projects) == 15 && !contains(keys(local.projects), "keycloak") && length(local.bootstrap_sign_in) == 1
    error_message = "Keycloak must reach the bootstrap Job without taking a project slot."
  }
}

run "sign_in_after_the_first_admin" {
  command = plan

  variables {
    enable_sign_in           = true
    keycloak_bootstrap_admin = false
  }

  assert {
    condition     = jsonencode(sort(nonsensitive(keys(local.keycloak_secret["keycloak"])))) == jsonencode(["KC_DB_PASSWORD", "KC_DB_URL", "KC_DB_USERNAME"])
    error_message = "keycloak_bootstrap_admin = false must take the first admin out of the secret."
  }
}
