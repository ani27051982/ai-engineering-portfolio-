# Author: Animesh Kumar Dubey

# Microsoft Entra Workload ID: one user-assigned managed identity per project (plus one for the database
# bootstrap Job and, with enable_sign_in, one for Keycloak), federated with the Kubernetes service account system:serviceaccount:<namespace>:<sa>
# through the AKS OIDC issuer. Each identity may read only its own Key Vault secret.

locals {
  workloads = merge(
    { for slug, p in local.projects : slug => { namespace = p.namespace, service_account = p.service_account } },
    { "db-bootstrap" = { namespace = var.bootstrap_namespace, service_account = "db-bootstrap" } },
    { for key in local.sign_in : key => { namespace = local.keycloak.namespace, service_account = local.keycloak.service_account } },
  )
}

resource "azurerm_user_assigned_identity" "workload" {
  for_each = local.workloads

  name                = "id-${local.name}-${each.key}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = local.tags
}

resource "azurerm_federated_identity_credential" "workload" {
  for_each = local.workloads

  name                      = "aks-${each.value.namespace}-${each.value.service_account}"
  user_assigned_identity_id = azurerm_user_assigned_identity.workload[each.key].id
  issuer                    = azurerm_kubernetes_cluster.main.oidc_issuer_url
  subject                   = "system:serviceaccount:${each.value.namespace}:${each.value.service_account}"
  audience                  = ["api://AzureADTokenExchange"]
}

resource "azurerm_role_assignment" "project_secret_reader" {
  for_each = local.projects

  scope                = azurerm_key_vault_secret.runtime[each.key].resource_versionless_id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.workload[each.key].principal_id
}

resource "azurerm_role_assignment" "bootstrap_secret_reader" {
  scope                = azurerm_key_vault_secret.db_bootstrap.resource_versionless_id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.workload["db-bootstrap"].principal_id
}

# Entra ID data-plane roles on the project's own Event Hubs namespace (for OAUTHBEARER clients).
resource "azurerm_role_assignment" "eventhubs_sender" {
  for_each = local.projects

  scope                = azurerm_eventhub_namespace.project[each.key].id
  role_definition_name = "Azure Event Hubs Data Sender"
  principal_id         = azurerm_user_assigned_identity.workload[each.key].principal_id
}

resource "azurerm_role_assignment" "eventhubs_receiver" {
  for_each = local.projects

  scope                = azurerm_eventhub_namespace.project[each.key].id
  role_definition_name = "Azure Event Hubs Data Receiver"
  principal_id         = azurerm_user_assigned_identity.workload[each.key].principal_id
}
