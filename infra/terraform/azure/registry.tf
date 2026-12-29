# Author: Animesh Kumar Dubey

# One Azure Container Registry for all projects. ACR creates a repository on first push, so each project
# pushes its API image to <login_server>/<slug> and its web UI image to <login_server>/<slug>-ui (see the
# workloads and sign_in outputs). The admin user is off; the AKS kubelet identity pulls with AcrPull (granted before the
# cluster exists) and CI pushes with its own Entra identity (AcrPush).

resource "azurerm_container_registry" "main" {
  name                = "${var.name_prefix}${local.env_short}${local.suffix}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = var.acr_sku
  admin_enabled       = false

  zone_redundancy_enabled  = var.acr_sku == "Premium" && var.high_availability
  retention_policy_in_days = var.acr_sku == "Premium" ? 7 : null

  tags = local.tags
}

resource "azurerm_role_assignment" "aks_acr_pull" {
  scope                            = azurerm_container_registry.main.id
  role_definition_name             = "AcrPull"
  principal_id                     = azurerm_user_assigned_identity.aks_kubelet.principal_id
  skip_service_principal_aad_check = true
}
