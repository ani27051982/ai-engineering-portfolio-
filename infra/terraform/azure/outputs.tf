# Terraform outputs for Azure: AKS cluster, ACR, Key Vault, data endpoints and
# per-project workload values.
#
# Author: Animesh Kumar Dubey

output "resource_group_name" {
  description = "Resource group holding every resource."
  value       = azurerm_resource_group.main.name
}

output "tenant_id" {
  description = "Entra ID tenant (for the azure.workload.identity/tenant-id annotation and the ESO SecretStore)."
  value       = local.tenant_id
}

output "cluster_name" {
  description = "AKS cluster name."
  value       = azurerm_kubernetes_cluster.main.name
}

output "kubeconfig_command" {
  description = "Writes a kubeconfig entry; local accounts are disabled, so kubectl authenticates through kubelogin with Entra ID."
  value       = "az aks get-credentials --resource-group ${azurerm_resource_group.main.name} --name ${azurerm_kubernetes_cluster.main.name} && kubelogin convert-kubeconfig -l azurecli"
}

output "oidc_issuer_url" {
  description = "AKS OIDC issuer URL used by the federated credentials."
  value       = azurerm_kubernetes_cluster.main.oidc_issuer_url
}

output "acr_login_server" {
  description = "ACR login server for docker login (az acr login --name <registry>)."
  value       = azurerm_container_registry.main.login_server
}

output "acr_repositories" {
  description = "API image repository per project (created on first push); the web UI image goes to <slug>-ui, see ui_image in workloads."
  value       = { for slug, p in local.projects : slug => "${azurerm_container_registry.main.login_server}/${slug}" }
}

output "key_vault_uri" {
  description = "Key Vault URI for the External Secrets Operator SecretStore (vaultUrl)."
  value       = azurerm_key_vault.main.vault_uri
}

output "postgres_fqdn" {
  description = "PostgreSQL Flexible Server private FQDN."
  value       = azurerm_postgresql_flexible_server.main.fqdn
}

output "redis_hostname" {
  description = "Azure Cache for Redis hostname (resolves to the private endpoint inside the VNet)."
  value       = azurerm_redis_cache.main.hostname
}

output "workloads" {
  description = "Per project: namespace, service account, managed identity client ID for the azure.workload.identity/client-id annotation, Key Vault secret name, Event Hubs bootstrap server and image repository."
  value = {
    for slug, p in local.projects : slug => {
      namespace       = p.namespace
      service_account = p.service_account
      client_id       = azurerm_user_assigned_identity.workload[slug].client_id
      secret_name     = azurerm_key_vault_secret.runtime[slug].name
      kafka_bootstrap = "${azurerm_eventhub_namespace.project[slug].name}.servicebus.windows.net:9093"
      image           = "${azurerm_container_registry.main.login_server}/${slug}"
      ui_image        = "${azurerm_container_registry.main.login_server}/${slug}-ui"
      redis_db        = p.redis_db
    }
  }
}

output "sign_in" {
  description = "Values for shared/sign-in-gateway/k8s/keycloak/overlays/azure and, for the gateway's image, for the overlays of the projects that use it. Null without enable_sign_in."
  value = one([for key in local.sign_in : {
    namespace       = local.keycloak.namespace
    service_account = local.keycloak.service_account
    client_id       = azurerm_user_assigned_identity.workload[key].client_id
    secret_name     = azurerm_key_vault_secret.keycloak[key].name
    gateway_image   = "${azurerm_container_registry.main.login_server}/sign-in-gateway"
    keycloak_image  = "${azurerm_container_registry.main.login_server}/sign-in-keycloak"
  }])
}

output "db_bootstrap" {
  description = "Values for infra/k8s/db-bootstrap/overlays/azure."
  value = {
    namespace       = var.bootstrap_namespace
    service_account = "db-bootstrap"
    client_id       = azurerm_user_assigned_identity.workload["db-bootstrap"].client_id
    secret_name     = azurerm_key_vault_secret.db_bootstrap.name
  }
}

output "llm" {
  description = "LLM endpoint settings for the projects' ConfigMaps (non-secret)."
  value = {
    provider    = var.enable_azure_openai ? "azure-openai" : "none"
    endpoint    = var.enable_azure_openai ? azurerm_cognitive_account.openai[0].endpoint : null
    deployments = var.enable_azure_openai ? keys(var.azure_openai_deployments) : []
    auth        = "Entra ID token from the project's workload identity (scope https://cognitiveservices.azure.com/.default)"
  }
}
