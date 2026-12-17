# Author: Animesh Kumar Dubey

# Azure OpenAI as the LLM endpoint (optional). Local (key) auth is disabled: pods call it with their
# workload identity and the Cognitive Services OpenAI User role. Public access is off; traffic goes
# through a private endpoint in the VNet.

locals {
  openai_location = coalesce(var.azure_openai_location, var.location)
}

resource "azurerm_cognitive_account" "openai" {
  count = var.enable_azure_openai ? 1 : 0

  name                          = "oai-${local.name}-${local.suffix}"
  resource_group_name           = azurerm_resource_group.main.name
  location                      = local.openai_location
  kind                          = "OpenAI"
  sku_name                      = "S0"
  custom_subdomain_name         = "oai-${local.name}-${local.suffix}"
  local_auth_enabled            = false
  public_network_access_enabled = false

  network_acls {
    default_action = "Deny"
    bypass         = "AzureServices"
  }

  tags = local.tags
}

resource "azurerm_cognitive_deployment" "openai" {
  for_each = var.enable_azure_openai ? var.azure_openai_deployments : {}

  name                 = each.key
  cognitive_account_id = azurerm_cognitive_account.openai[0].id

  model {
    format  = "OpenAI"
    name    = each.value.model
    version = each.value.version
  }

  sku {
    name     = each.value.sku
    capacity = each.value.capacity
  }
}

resource "azurerm_private_endpoint" "openai" {
  count = var.enable_azure_openai ? 1 : 0

  name                = "pe-${local.name}-openai"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  subnet_id           = azurerm_subnet.private_endpoints.id
  tags                = local.tags

  private_service_connection {
    name                           = "openai"
    private_connection_resource_id = azurerm_cognitive_account.openai[0].id
    subresource_names              = ["account"]
    is_manual_connection           = false
  }

  private_dns_zone_group {
    name                 = "openai"
    private_dns_zone_ids = [azurerm_private_dns_zone.privatelink["openai"].id]
  }
}

resource "azurerm_role_assignment" "openai_user" {
  for_each = var.enable_azure_openai ? local.projects : {}

  scope                = azurerm_cognitive_account.openai[0].id
  role_definition_name = "Cognitive Services OpenAI User"
  principal_id         = azurerm_user_assigned_identity.workload[each.key].principal_id
}
