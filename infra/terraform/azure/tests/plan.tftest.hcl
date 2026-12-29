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

  # The azure overlays of these eight projects switch topic creation off.
  assert {
    condition = alltrue([
      for slug in [
        "multi-tenant-llm-gateway", "realtime-fraud-decisioning", "model-serving-canary-shadow", "llm-eval-harness",
        "doc-qa-citations", "graphrag-knowledge-assistant", "incident-response-agents", "text-to-sql-analytics",
      ] : contains([for key in keys(azurerm_eventhub.topic) : split("/", key)[0]], slug)
    ])
    error_message = "Terraform must create the topics of the projects that do not create them."
  }

  assert {
    condition     = length(azurerm_eventhub.topic) == 30 && sum([for t in azurerm_eventhub.topic : t.partition_count]) == 76
    error_message = "The eight projects have 30 topics with 76 partitions between them."
  }

  assert {
    condition     = azurerm_eventhub.topic["model-serving-canary-shadow/model-serving.predictions"].partition_count == 6 && azurerm_eventhub.topic["incident-response-agents/ops.alert.fired.dlt"].partition_count == 1
    error_message = "Partition counts must follow the projects' READMEs."
  }

  assert {
    condition     = length(azurerm_postgresql_flexible_server_database.keycloak) == 0 && length(azurerm_key_vault_secret.keycloak) == 0 && length(azurerm_kubernetes_cluster.main.key_vault_secrets_provider) == 0 && length(local.bootstrap_sign_in) == 0 && output.sign_in == null
    error_message = "The shared sign-in must create nothing until enable_sign_in is set."
  }
}

run "prod_with_openai" {
  command = plan

  variables {
    environment         = "prod"
    high_availability   = true
    postgres_sku_name   = "GP_Standard_D2ds_v5"
    enable_azure_openai = true
    enable_app_routing  = true
    management_cidrs    = ["203.0.113.0/24"]
    azure_openai_deployments = {
      "chat"       = { model = "gpt-4o-mini", version = "2024-07-18" }
      "embeddings" = { model = "text-embedding-3-small", version = "1", sku = "Standard" }
    }
    eventhubs_sku_overrides = { "order-saga-ai" = "Premium" }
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
    condition     = [for slug, ns in azurerm_eventhub_namespace.project : slug if ns.sku == "Premium"] == ["order-saga-ai"]
    error_message = "A tier override must change only the project it names."
  }

  assert {
    condition     = length(azurerm_kubernetes_cluster.main.web_app_routing) == 1
    error_message = "enable_app_routing must switch on the add-on the azure overlays' Ingresses need."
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

# kv-<prefix>-<env>-<suffix> would be longer than the 24 characters Key Vault allows.
run "rejects_long_prefix" {
  command = plan

  variables {
    environment = "prod"
    name_prefix = "abcdefghijk"
  }

  expect_failures = [var.name_prefix]
}

run "dev_takes_eleven_characters" {
  command = plan

  variables {
    name_prefix = "abcdefghijk"
  }

  assert {
    condition     = startswith(azurerm_key_vault.main.name, "kv-abcdefghijk-dev-")
    error_message = "An environment made with an 11-character prefix must keep its names."
  }
}

run "sign_in" {
  command = plan

  variables {
    enable_sign_in = true
  }

  assert {
    condition     = azurerm_postgresql_flexible_server_database.keycloak["keycloak"].name == "keycloak"
    error_message = "Keycloak needs a database."
  }

  assert {
    condition     = azurerm_federated_identity_credential.workload["keycloak"].subject == "system:serviceaccount:identity:identity-secrets"
    error_message = "The identity must trust the service account of Keycloak's overlay."
  }

  assert {
    condition     = azurerm_key_vault_secret.keycloak["keycloak"].name == "keycloak-runtime" && azurerm_role_assignment.keycloak_secret_reader["keycloak"].role_definition_name == "Key Vault Secrets User"
    error_message = "Keycloak's identity must read Keycloak's secret."
  }

  assert {
    condition     = length(azurerm_kubernetes_cluster.main.key_vault_secrets_provider) == 1
    error_message = "The Gateways need the Key Vault add-on for their certificates."
  }

  assert {
    condition = jsonencode(sort(nonsensitive(keys(local.keycloak_secret["keycloak"])))) == jsonencode([
      "KC_BOOTSTRAP_ADMIN_PASSWORD", "KC_BOOTSTRAP_ADMIN_USERNAME", "KC_DB_PASSWORD", "KC_DB_URL", "KC_DB_USERNAME",
    ])
    error_message = "Keycloak's secret must hold the five keys its overlay reads."
  }

  assert {
    condition     = length(local.projects) == 15 && !contains(keys(local.projects), "keycloak") && length(local.bootstrap_sign_in) == 1
    error_message = "Keycloak must reach the bootstrap Job without taking a project slot."
  }
}

run "sign_in_after_the_first_admin" {
  command = plan

  variables {
    enable_sign_in           = true
    keycloak_bootstrap_admin = false
  }

  assert {
    condition     = jsonencode(sort(nonsensitive(keys(local.keycloak_secret["keycloak"])))) == jsonencode(["KC_DB_PASSWORD", "KC_DB_URL", "KC_DB_USERNAME"])
    error_message = "keycloak_bootstrap_admin = false must take the first admin out of the secret."
  }
}
