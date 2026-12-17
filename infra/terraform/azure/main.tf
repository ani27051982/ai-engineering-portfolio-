# Author: Animesh Kumar Dubey

# Resource group, shared naming and per-project settings.

data "azurerm_client_config" "current" {}

resource "random_string" "suffix" {
  # Several Azure names are global (Key Vault, ACR, PostgreSQL, Redis, Event Hubs, Azure OpenAI).
  length  = 5
  lower   = true
  upper   = false
  numeric = true
  special = false
}

locals {
  name      = "${var.name_prefix}-${var.environment}"
  env_short = substr(var.environment, 0, 4)
  suffix    = random_string.suffix.result
  tenant_id = data.azurerm_client_config.current.tenant_id

  tags = merge(var.tags, {
    "project"     = "ai-engineering-portfolio"
    "environment" = var.environment
    "managed-by"  = "terraform"
  })

  projects = {
    for idx, slug in var.projects : slug => {
      namespace       = lookup(var.project_namespaces, slug, slug)
      service_account = slug
      database        = replace(slug, "-", "_")
      db_user         = "${replace(slug, "-", "_")}_app"
      redis_db        = idx
      # Key Vault secret names allow letters, digits and hyphens only.
      secret_name = "${slug}-runtime"
      # Event Hubs namespace names are global, 6-50 characters.
      eventhubs_namespace = "${trimsuffix(substr("${local.name}-${slug}", 0, 44), "-")}-${local.suffix}"
    }
  }
}

resource "azurerm_resource_group" "main" {
  name     = "rg-${local.name}"
  location = var.location
  tags     = local.tags
}
