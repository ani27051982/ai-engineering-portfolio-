# Author: Animesh Kumar Dubey

# Key Vault with Azure RBAC, purge protection (when deletion_protection is on) and a firewall that admits
# the AKS subnet (service endpoint) and management_cidrs. One secret per project holds a JSON object whose
# keys become environment variables through External Secrets Operator.

resource "azurerm_key_vault" "main" {
  name                = "kv-${var.name_prefix}-${local.env_short}-${local.suffix}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tenant_id           = local.tenant_id
  sku_name            = "standard"

  rbac_authorization_enabled    = true
  purge_protection_enabled      = var.deletion_protection
  soft_delete_retention_days    = var.deletion_protection ? 90 : 7
  public_network_access_enabled = true

  network_acls {
    # With no management CIDRs the vault stays reachable from any address (still Entra-authenticated),
    # because Terraform itself writes the secrets through the data plane.
    default_action             = length(var.management_cidrs) > 0 ? "Deny" : "Allow"
    bypass                     = "AzureServices"
    ip_rules                   = var.management_cidrs
    virtual_network_subnet_ids = [azurerm_subnet.aks.id]
  }

  tags = local.tags
}

# The identity running Terraform writes the secrets.
resource "azurerm_role_assignment" "deployer_secrets_officer" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}

locals {
  # Access keys are base64: a raw "/" ends the host part of the URL and some clients read "+" as a space.
  redis_base = "rediss://:${urlencode(azurerm_redis_cache.main.primary_access_key)}@${azurerm_redis_cache.main.hostname}:${azurerm_redis_cache.main.ssl_port}"

  runtime_secrets = {
    for slug, p in local.projects : slug => {
      DATABASE_URL            = "postgresql://${p.db_user}:${random_password.postgres_project[slug].result}@${azurerm_postgresql_flexible_server.main.fqdn}:5432/${p.database}?sslmode=require"
      REDIS_URL               = "${local.redis_base}/${p.redis_db}"
      KAFKA_BOOTSTRAP_SERVERS = "${azurerm_eventhub_namespace.project[slug].name}.servicebus.windows.net:9093"
      KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
      KAFKA_SASL_MECHANISM    = "PLAIN"
      KAFKA_SASL_USERNAME     = "$ConnectionString"
      KAFKA_SASL_PASSWORD     = azurerm_eventhub_namespace_authorization_rule.project[slug].primary_connection_string
    }
  }

  bootstrap_projects = join("\n", concat(
    [for slug, p in local.projects : "${p.database} ${p.db_user} ${random_password.postgres_project[slug].result}"],
    local.bootstrap_sign_in,
  ))
}

resource "azurerm_key_vault_secret" "runtime" {
  for_each = local.projects

  name         = each.value.secret_name
  key_vault_id = azurerm_key_vault.main.id
  value        = jsonencode(local.runtime_secrets[each.key])
  content_type = "application/json"
  tags         = merge(local.tags, { "app" = each.key })

  depends_on = [azurerm_role_assignment.deployer_secrets_officer]
}

resource "azurerm_key_vault_secret" "db_bootstrap" {
  name         = "platform-db-bootstrap"
  key_vault_id = azurerm_key_vault.main.id
  content_type = "application/json"
  value = jsonencode({
    PGHOST     = azurerm_postgresql_flexible_server.main.fqdn
    PGPORT     = "5432"
    PGDATABASE = "postgres"
    PGUSER     = azurerm_postgresql_flexible_server.main.administrator_login
    PGPASSWORD = random_password.postgres_admin.result
    PGSSLMODE  = "require"
    PROJECTS   = local.bootstrap_projects
    # Terraform already created the databases; the Job creates roles, grants and the extension.
    CREATE_DATABASES = "false"
  })
  tags = local.tags

  depends_on = [azurerm_role_assignment.deployer_secrets_officer]
}
