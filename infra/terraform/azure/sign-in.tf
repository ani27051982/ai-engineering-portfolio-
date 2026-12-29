# Author: Animesh Kumar Dubey

# What the shared sign-in (shared/sign-in-gateway) needs, with enable_sign_in: Keycloak's database login, its secret and
# the identity that reads it. The db-bootstrap Job makes the login role. The
# registry needs nothing: ACR makes a repository at the first push.
# Keycloak is not in `projects`: it uses no Redis, and each project slot stands for one of the 16 Redis indexes.

locals {
  # The names that shared/sign-in-gateway/k8s/keycloak/overlays/azure expects.
  keycloak = {
    namespace       = "identity"
    service_account = "identity-secrets"
    database        = "keycloak"
    db_user         = "keycloak_app"
  }

  # Key of Keycloak in the maps of workloads and resources; empty when the sign-in is off.
  sign_in = var.enable_sign_in ? ["keycloak"] : []

  bootstrap_sign_in = [
    for key in local.sign_in : "${local.keycloak.database} ${local.keycloak.db_user} ${random_password.keycloak_db[key].result}"
  ]

  keycloak_secret = {
    for key in local.sign_in : key => merge(
      {
        KC_DB_URL      = "jdbc:postgresql://${azurerm_postgresql_flexible_server.main.fqdn}:5432/${local.keycloak.database}?sslmode=require"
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

resource "azurerm_postgresql_flexible_server_database" "keycloak" {
  for_each = toset(local.sign_in)

  name      = local.keycloak.database
  server_id = azurerm_postgresql_flexible_server.main.id
  charset   = "UTF8"
  collation = "en_US.utf8"
}

resource "azurerm_key_vault_secret" "keycloak" {
  for_each = toset(local.sign_in)

  name         = "${each.key}-runtime"
  key_vault_id = azurerm_key_vault.main.id
  value        = jsonencode(local.keycloak_secret[each.key])
  content_type = "application/json"
  tags         = merge(local.tags, { "app" = each.key })

  depends_on = [azurerm_role_assignment.deployer_secrets_officer]
}

resource "azurerm_role_assignment" "keycloak_secret_reader" {
  for_each = toset(local.sign_in)

  scope                = azurerm_key_vault_secret.keycloak[each.key].resource_versionless_id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.workload[each.key].principal_id
}
