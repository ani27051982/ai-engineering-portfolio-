# Author: Animesh Kumar Dubey

# Azure Cache for Redis reachable only through a private endpoint, TLS 1.2+ on port 6380, non-TLS port
# off. Basic is a single node for dev; Standard and Premium are replicated.
#
# Note: Microsoft has announced the retirement of Azure Cache for Redis in favour of Azure Managed Redis
# (azurerm_managed_redis). Azure Managed Redis offers one database per instance, so projects would separate
# their keys by prefix instead of database index. See infra/README.md.

locals {
  redis_sku = var.high_availability && var.redis_sku_name == "Basic" ? "Standard" : var.redis_sku_name
}

resource "azurerm_redis_cache" "main" {
  name                = "redis-${local.name}-${local.suffix}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku_name            = local.redis_sku
  family              = local.redis_sku == "Premium" ? "P" : "C"
  capacity            = var.redis_capacity
  redis_version       = "6"

  non_ssl_port_enabled               = false
  minimum_tls_version                = "1.2"
  public_network_access_enabled      = false
  access_keys_authentication_enabled = true

  tags = local.tags
}

resource "azurerm_private_endpoint" "redis" {
  name                = "pe-${local.name}-redis"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  subnet_id           = azurerm_subnet.private_endpoints.id
  tags                = local.tags

  private_service_connection {
    name                           = "redis"
    private_connection_resource_id = azurerm_redis_cache.main.id
    subresource_names              = ["redisCache"]
    is_manual_connection           = false
  }

  private_dns_zone_group {
    name                 = "redis"
    private_dns_zone_ids = [azurerm_private_dns_zone.privatelink["redis"].id]
  }
}
