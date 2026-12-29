# Author: Animesh Kumar Dubey

# Secrets Manager: one runtime secret per project (a JSON object whose keys become environment variables
# through External Secrets Operator) and one secret for the database bootstrap Job.

locals {
  redis_base = "rediss://:${random_password.redis_auth.result}@${aws_elasticache_replication_group.redis.primary_endpoint_address}:6379"

  runtime_secrets = {
    for slug, p in local.projects : slug => {
      DATABASE_URL            = "postgresql://${p.db_user}:${random_password.postgres_project[slug].result}@${aws_db_instance.postgres.address}:5432/${p.database}?sslmode=require"
      REDIS_URL               = "${local.redis_base}/${p.redis_db}"
      KAFKA_BOOTSTRAP_SERVERS = local.kafka_bootstrap
      KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
      KAFKA_SASL_MECHANISM    = local.kafka_scram ? "SCRAM-SHA-512" : "OAUTHBEARER"
      KAFKA_SASL_USERNAME     = local.kafka_scram ? p.database : ""
      KAFKA_SASL_PASSWORD     = local.kafka_scram ? random_password.kafka_project[slug].result : ""
    }
  }

  # One line per project (and Keycloak): "<database> <role> <password>", read by infra/k8s/db-bootstrap.
  bootstrap_projects = join("\n", concat(
    [for slug, p in local.projects : "${p.database} ${p.db_user} ${random_password.postgres_project[slug].result}"],
    local.bootstrap_sign_in,
  ))
}

resource "aws_secretsmanager_secret" "runtime" {
  for_each = local.projects

  name                    = each.value.secret_name
  description             = "Runtime settings for ${each.key}: DATABASE_URL, REDIS_URL and Kafka client settings"
  kms_key_id              = local.kms_key_arn
  recovery_window_in_days = var.deletion_protection ? 30 : 0
}

resource "aws_secretsmanager_secret_version" "runtime" {
  for_each = local.projects

  secret_id     = aws_secretsmanager_secret.runtime[each.key].id
  secret_string = jsonencode(local.runtime_secrets[each.key])
}

resource "aws_secretsmanager_secret" "db_bootstrap" {
  name                    = "${local.name}/platform/db-bootstrap"
  description             = "Admin connection and per-project roles for the database bootstrap Job"
  kms_key_id              = local.kms_key_arn
  recovery_window_in_days = var.deletion_protection ? 30 : 0
}

resource "aws_secretsmanager_secret_version" "db_bootstrap" {
  secret_id = aws_secretsmanager_secret.db_bootstrap.id
  secret_string = jsonencode({
    PGHOST     = aws_db_instance.postgres.address
    PGPORT     = "5432"
    PGDATABASE = "platform"
    PGUSER     = aws_db_instance.postgres.username
    PGPASSWORD = random_password.postgres_admin.result
    PGSSLMODE  = "require"
    PROJECTS   = local.bootstrap_projects
    # RDS creates one database; the Job creates the rest.
    CREATE_DATABASES = "true"
  })
}
