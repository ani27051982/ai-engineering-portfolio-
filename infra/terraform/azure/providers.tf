# Terraform AzureRM provider configuration with subscription and soft-delete and
# purge feature settings.
#
# Author: Animesh Kumar Dubey

provider "azurerm" {
  # Null falls back to ARM_SUBSCRIPTION_ID, which is how CI and most shells provide it.
  subscription_id     = var.subscription_id
  storage_use_azuread = true

  features {
    resource_group {
      prevent_deletion_if_contains_resources = var.deletion_protection
    }

    key_vault {
      purge_soft_delete_on_destroy          = !var.deletion_protection
      purge_soft_deleted_secrets_on_destroy = !var.deletion_protection
      recover_soft_deleted_key_vaults       = true
      recover_soft_deleted_secrets          = true
    }

    cognitive_account {
      purge_soft_delete_on_destroy = !var.deletion_protection
    }
  }
}
