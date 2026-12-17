# Author: Animesh Kumar Dubey

# VNet with three subnets: AKS nodes, a subnet delegated to PostgreSQL Flexible Server (VNet integration,
# no public endpoint) and a subnet for private endpoints (Redis, Event Hubs, Azure OpenAI). Private DNS
# zones resolve the private addresses from inside the VNet.

locals {
  subnet_aks               = cidrsubnet(var.vnet_cidr, 4, 0)  # /20
  subnet_postgres          = cidrsubnet(var.vnet_cidr, 8, 16) # /24
  subnet_private_endpoints = cidrsubnet(var.vnet_cidr, 8, 17) # /24

  private_dns_zones = merge(
    {
      redis     = "privatelink.redis.cache.windows.net"
      eventhubs = "privatelink.servicebus.windows.net"
    },
    var.enable_azure_openai ? { openai = "privatelink.openai.azure.com" } : {},
  )
}

resource "azurerm_virtual_network" "main" {
  name                = "vnet-${local.name}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  address_space       = [var.vnet_cidr]
  tags                = local.tags
}

resource "azurerm_subnet" "aks" {
  name                 = "snet-aks"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = [local.subnet_aks]
  # Lets the Key Vault firewall admit the cluster without opening the vault to the internet.
  service_endpoints = ["Microsoft.KeyVault"]
}

resource "azurerm_subnet" "postgres" {
  name                 = "snet-postgres"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = [local.subnet_postgres]

  delegation {
    name = "postgres-flexible-server"
    service_delegation {
      name    = "Microsoft.DBforPostgreSQL/flexibleServers"
      actions = ["Microsoft.Network/virtualNetworks/subnets/join/action"]
    }
  }
}

resource "azurerm_subnet" "private_endpoints" {
  name                              = "snet-private-endpoints"
  resource_group_name               = azurerm_resource_group.main.name
  virtual_network_name              = azurerm_virtual_network.main.name
  address_prefixes                  = [local.subnet_private_endpoints]
  private_endpoint_network_policies = "Enabled"
}

# --- Network security groups: data subnets accept traffic from the AKS subnet only ---------------------

resource "azurerm_network_security_group" "data" {
  for_each = {
    postgres          = { prefix = local.subnet_postgres, ports = ["5432"] }
    private-endpoints = { prefix = local.subnet_private_endpoints, ports = ["443", "5671", "6380", "9093"] }
  }

  name                = "nsg-${local.name}-${each.key}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = local.tags

  security_rule {
    name                       = "allow-aks"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_address_prefix      = local.subnet_aks
    source_port_range          = "*"
    destination_address_prefix = each.value.prefix
    destination_port_ranges    = each.value.ports
  }

  # PostgreSQL HA replicates inside its subnet.
  security_rule {
    name                       = "allow-same-subnet"
    priority                   = 110
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "*"
    source_address_prefix      = each.value.prefix
    source_port_range          = "*"
    destination_address_prefix = each.value.prefix
    destination_port_range     = "*"
  }

  security_rule {
    name                       = "deny-other-vnet"
    priority                   = 4000
    direction                  = "Inbound"
    access                     = "Deny"
    protocol                   = "*"
    source_address_prefix      = "VirtualNetwork"
    source_port_range          = "*"
    destination_address_prefix = "*"
    destination_port_range     = "*"
  }
}

resource "azurerm_subnet_network_security_group_association" "postgres" {
  subnet_id                 = azurerm_subnet.postgres.id
  network_security_group_id = azurerm_network_security_group.data["postgres"].id
}

resource "azurerm_subnet_network_security_group_association" "private_endpoints" {
  subnet_id                 = azurerm_subnet.private_endpoints.id
  network_security_group_id = azurerm_network_security_group.data["private-endpoints"].id
}

# --- Private DNS --------------------------------------------------------------------------------------

resource "azurerm_private_dns_zone" "postgres" {
  # VNet-integrated Flexible Server needs a zone ending in .postgres.database.azure.com.
  name                = "${local.name}.private.postgres.database.azure.com"
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_private_dns_zone_virtual_network_link" "postgres" {
  name                  = "postgres"
  resource_group_name   = azurerm_resource_group.main.name
  private_dns_zone_name = azurerm_private_dns_zone.postgres.name
  virtual_network_id    = azurerm_virtual_network.main.id
  registration_enabled  = false
  tags                  = local.tags
}

resource "azurerm_private_dns_zone" "privatelink" {
  for_each = local.private_dns_zones

  name                = each.value
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_private_dns_zone_virtual_network_link" "privatelink" {
  for_each = local.private_dns_zones

  name                  = each.key
  resource_group_name   = azurerm_resource_group.main.name
  private_dns_zone_name = azurerm_private_dns_zone.privatelink[each.key].name
  virtual_network_id    = azurerm_virtual_network.main.id
  registration_enabled  = false
  tags                  = local.tags
}
