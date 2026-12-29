# Author: Animesh Kumar Dubey

# AKS with Azure CNI Overlay and Cilium, the OIDC issuer and Microsoft Entra Workload ID, Entra ID
# authentication with Azure RBAC for Kubernetes (local accounts off), and an autoscaled node pool in the
# AKS subnet. The control plane and kubelet use user-assigned identities created first, so their role
# assignments (subnet, ACR pull) exist before the cluster needs them and survive a cluster rebuild.

locals {
  cluster_admins = distinct(concat([data.azurerm_client_config.current.object_id], var.cluster_admin_object_ids))
  node_min       = var.high_availability ? max(var.node_min_count, 3) : var.node_min_count
}

resource "azurerm_kubernetes_cluster" "main" {
  name                = "aks-${local.name}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  dns_prefix          = local.name
  kubernetes_version  = var.kubernetes_version
  sku_tier            = var.high_availability ? "Standard" : "Free"

  automatic_upgrade_channel = "patch"
  node_os_upgrade_channel   = "NodeImage"
  private_cluster_enabled   = var.private_cluster
  local_account_disabled    = true
  oidc_issuer_enabled       = true
  workload_identity_enabled = true
  image_cleaner_enabled     = true

  image_cleaner_interval_hours = 48

  default_node_pool {
    name                        = "system"
    vm_size                     = var.node_vm_size
    vnet_subnet_id              = azurerm_subnet.aks.id
    os_sku                      = "AzureLinux"
    auto_scaling_enabled        = true
    min_count                   = local.node_min
    max_count                   = var.node_max_count
    zones                       = var.high_availability ? ["1", "2", "3"] : null
    temporary_name_for_rotation = "systemtmp"

    upgrade_settings {
      max_surge = "33%"
    }
  }

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.aks_control_plane.id]
  }

  kubelet_identity {
    client_id                 = azurerm_user_assigned_identity.aks_kubelet.client_id
    object_id                 = azurerm_user_assigned_identity.aks_kubelet.principal_id
    user_assigned_identity_id = azurerm_user_assigned_identity.aks_kubelet.id
  }

  azure_active_directory_role_based_access_control {
    tenant_id          = local.tenant_id
    azure_rbac_enabled = true
  }

  dynamic "api_server_access_profile" {
    for_each = !var.private_cluster && length(var.management_cidrs) > 0 ? [1] : []
    content {
      authorized_ip_ranges = var.management_cidrs
    }
  }

  # Creates the Ingress class webapprouting.kubernetes.azure.com, see enable_app_routing.
  dynamic "web_app_routing" {
    for_each = var.enable_app_routing ? [1] : []
    content {
      dns_zone_ids = []
    }
  }

  # The Gateways of the shared sign-in read their TLS certificates from Key Vault through this add-on. The Gateway API
  # itself is switched on with one az command (infra/README.md, step 3): the provider has no setting for it.
  dynamic "key_vault_secrets_provider" {
    for_each = var.enable_sign_in ? [1] : []
    content {
      secret_rotation_enabled = true
    }
  }

  network_profile {
    network_plugin      = "azure"
    network_plugin_mode = "overlay"
    network_data_plane  = "cilium"
    network_policy      = "cilium"
    load_balancer_sku   = "standard"
    service_cidr        = var.aks_service_cidr
    dns_service_ip      = cidrhost(var.aks_service_cidr, 10)
    pod_cidr            = var.aks_pod_cidr
  }

  tags = local.tags

  lifecycle {
    # The autoscaler owns the node count.
    ignore_changes = [default_node_pool[0].node_count]
  }

  depends_on = [
    azurerm_role_assignment.aks_subnet,
    azurerm_role_assignment.aks_kubelet_operator,
  ]
}

resource "azurerm_user_assigned_identity" "aks_control_plane" {
  name                = "id-${local.name}-aks"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = local.tags
}

resource "azurerm_user_assigned_identity" "aks_kubelet" {
  name                = "id-${local.name}-aks-kubelet"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  tags                = local.tags
}

# The control plane manages load balancers and IPs in the BYO subnet...
resource "azurerm_role_assignment" "aks_subnet" {
  scope                = azurerm_subnet.aks.id
  role_definition_name = "Network Contributor"
  principal_id         = azurerm_user_assigned_identity.aks_control_plane.principal_id
}

# ...and assigns the kubelet identity to the node VMs.
resource "azurerm_role_assignment" "aks_kubelet_operator" {
  scope                = azurerm_user_assigned_identity.aks_kubelet.id
  role_definition_name = "Managed Identity Operator"
  principal_id         = azurerm_user_assigned_identity.aks_control_plane.principal_id
}

resource "azurerm_role_assignment" "aks_admin" {
  for_each = toset(local.cluster_admins)

  scope                = azurerm_kubernetes_cluster.main.id
  role_definition_name = "Azure Kubernetes Service RBAC Cluster Admin"
  principal_id         = each.value
}
