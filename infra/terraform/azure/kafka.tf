# Author: Animesh Kumar Dubey

# Azure Event Hubs as the Kafka endpoint: one namespace per project. A namespace per project keeps each
# project inside the Standard tier limits (10 event hubs and 12 authorization rules per namespace), gives
# it its own throughput units and makes its SAS credential useless against other projects' topics.
# Clients connect to <namespace>.servicebus.windows.net:9093 with SASL_SSL, mechanism PLAIN, username
# "$ConnectionString" and the namespace connection string as password. Each project identity also gets the
# Event Hubs data roles, so a client can switch to Entra ID (OAUTHBEARER) without changes here.

resource "azurerm_eventhub_namespace" "project" {
  for_each = local.projects

  name                          = each.value.eventhubs_namespace
  resource_group_name           = azurerm_resource_group.main.name
  location                      = azurerm_resource_group.main.location
  sku                           = lookup(var.eventhubs_sku_overrides, each.key, var.eventhubs_sku)
  capacity                      = var.eventhubs_capacity
  minimum_tls_version           = "1.2"
  public_network_access_enabled = false
  local_authentication_enabled  = true

  tags = merge(local.tags, { "app" = each.key })
}

resource "azurerm_eventhub_namespace_authorization_rule" "project" {
  for_each = local.projects

  name                = "app"
  namespace_name      = azurerm_eventhub_namespace.project[each.key].name
  resource_group_name = azurerm_resource_group.main.name
  listen              = true
  send                = true
  manage              = var.eventhubs_allow_topic_admin
}

resource "azurerm_private_endpoint" "eventhubs" {
  for_each = local.projects

  name                = "pe-${local.name}-evh-${each.key}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  subnet_id           = azurerm_subnet.private_endpoints.id
  tags                = local.tags

  private_service_connection {
    name                           = "eventhubs"
    private_connection_resource_id = azurerm_eventhub_namespace.project[each.key].id
    subresource_names              = ["namespace"]
    is_manual_connection           = false
  }

  private_dns_zone_group {
    name                 = "eventhubs"
    private_dns_zone_ids = [azurerm_private_dns_zone.privatelink["eventhubs"].id]
  }
}

locals {
  kafka_topics = merge([
    for slug, topics in var.kafka_topics : {
      for t in topics : "${slug}/${t.name}" => merge(t, { project = slug })
    } if contains(var.projects, slug)
  ]...)
}

resource "azurerm_eventhub" "topic" {
  for_each = local.kafka_topics

  name              = each.value.name
  namespace_id      = azurerm_eventhub_namespace.project[each.value.project].id
  partition_count   = each.value.partitions
  message_retention = each.value.retention_days
}
