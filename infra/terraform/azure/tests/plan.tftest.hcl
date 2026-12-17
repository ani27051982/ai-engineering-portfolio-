# Author: Animesh Kumar Dubey

# Plan-only tests with mocked providers: no Azure credentials, no API calls. They evaluate every
# expression, for_each, validation and precondition the way `terraform plan` would.
#   terraform init -backend=false && terraform test

mock_provider "azurerm" {
  mock_data "azurerm_client_config" {
    defaults = {
      tenant_id       = "00000000-0000-0000-0000-000000000001"
      object_id       = "00000000-0000-0000-0000-000000000002"
      subscription_id = "00000000-0000-0000-0000-000000000003"
    }
  }

  mock_resource "azurerm_key_vault_secret" {
    defaults = {
      resource_versionless_id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/rg/providers/Microsoft.KeyVault/vaults/kv/secrets/s"
    }
  }

  mock_resource "azurerm_subnet" {
    defaults = {
      id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/rg/providers/Microsoft.Network/virtualNetworks/vnet/subnets/snet"
    }
  }
}

mock_provider "random" {}

override_resource {
  target = azurerm_kubernetes_cluster.main
  values = {
    oidc_issuer_url = "https://eastus2.oic.prod-aks.azure.com/00000000-0000-0000-0000-000000000001/00000000-0000-0000-0000-000000000007/"
  }
}

variables {
  subscription_id = "00000000-0000-0000-0000-000000000003"
}

run "dev_defaults" {
  command = plan

  assert {
    condition     = length(azurerm_postgresql_flexible_server_database.project) == 15
    error_message = "Expected one database per default project."
  }

  assert {
    condition     = azurerm_postgresql_flexible_server_configuration.extensions.value == "VECTOR,PG_STAT_STATEMENTS"
    error_message = "pgvector must be allow-listed through azure.extensions."
  }

  assert {
    condition     = azurerm_postgresql_flexible_server.main.public_network_access_enabled == false
    error_message = "PostgreSQL must not have a public endpoint."
  }

  assert {
    condition     = length(azurerm_federated_identity_credential.workload) == 16
    error_message = "Expected a federated credential per project plus the bootstrap Job."
  }

  assert {
    condition     = length(azurerm_eventhub_namespace.project) == 15
    error_message = "Expected one Event Hubs namespace per project."
  }

  assert {
    condition     = azurerm_redis_cache.main.sku_name == "Basic" && azurerm_redis_cache.main.public_network_access_enabled == false
    error_message = "Dev Redis is Basic and private."
  }

  assert {
    condition     = length(azurerm_cognitive_account.openai) == 0
    error_message = "Azure OpenAI is off by default."
  }
}

run "prod_with_openai" {
  command = plan

  variables {
    environment         = "prod"
    high_availability   = true
    postgres_sku_name   = "GP_Standard_D2ds_v5"
    enable_azure_openai = true
    management_cidrs    = ["203.0.113.0/24"]
    azure_openai_deployments = {
      "chat"       = { model = "gpt-4o-mini", version = "2024-07-18" }
      "embeddings" = { model = "text-embedding-3-small", version = "1", sku = "Standard" }
    }
    kafka_topics = {
      "doc-qa-citations" = [{ name = "docqa.document.ingested" }, { name = "docqa.question.asked", partitions = 6 }]
    }
  }

  assert {
    condition     = azurerm_redis_cache.main.sku_name == "Standard"
    error_message = "High availability promotes Basic Redis to Standard."
  }

  assert {
    condition     = length(azurerm_cognitive_deployment.openai) == 2 && length(azurerm_role_assignment.openai_user) == 15
    error_message = "Expected two deployments and an OpenAI User role per project."
  }

  assert {
    condition     = length(azurerm_eventhub.topic) == 2
    error_message = "Expected the two configured topics."
  }

  assert {
    condition     = azurerm_key_vault.main.network_acls[0].default_action == "Deny"
    error_message = "Key Vault must deny by default once management CIDRs are set."
  }
}

run "rejects_burstable_ha" {
  command = plan

  variables {
    high_availability = true
  }

  expect_failures = [azurerm_postgresql_flexible_server.main]
}
