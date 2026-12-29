# Author: Animesh Kumar Dubey

# What the shared sign-in (shared/sign-in-gateway) needs, with enable_sign_in: Keycloak's database login, its secret and
# the identity that reads it. The database itself is made by the db-bootstrap Job.
# The image repositories are in registry.tf.
# Keycloak is not in `projects`: it uses no Redis, and each project slot stands for one of the 16 Redis indexes.

locals {
  # The names that shared/sign-in-gateway/k8s/keycloak/overlays/aws expects.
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
        KC_DB_URL      = "jdbc:postgresql://${aws_db_instance.postgres.address}:5432/${local.keycloak.database}?sslmode=require"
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

resource "aws_secretsmanager_secret" "keycloak" {
  for_each = toset(local.sign_in)

  name                    = "${local.name}/${each.key}/runtime"
  description             = "Database settings and first admin of the shared Keycloak"
  kms_key_id              = local.kms_key_arn
  recovery_window_in_days = var.deletion_protection ? 30 : 0
}

resource "aws_secretsmanager_secret_version" "keycloak" {
  for_each = toset(local.sign_in)

  secret_id     = aws_secretsmanager_secret.keycloak[each.key].id
  secret_string = jsonencode(local.keycloak_secret[each.key])
}

data "aws_iam_policy_document" "keycloak" {
  for_each = toset(local.sign_in)

  statement {
    sid       = "ReadKeycloakSecret"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [aws_secretsmanager_secret.keycloak[each.key].arn]
  }

  statement {
    sid       = "DecryptViaSecretsManager"
    actions   = ["kms:Decrypt"]
    resources = [local.kms_key_arn]

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["secretsmanager.${var.region}.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "keycloak" {
  for_each = toset(local.sign_in)

  name   = "runtime"
  role   = aws_iam_role.workload[each.key].id
  policy = data.aws_iam_policy_document.keycloak[each.key].json
}
