# NOT VALIDATED: `terraform init`, `validate` and `plan` have not run against real subscriptions.
terraform {
  required_version = ">= 1.6"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.9" # storage_account_id on containers needs 4.9+
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.50"
    }
  }
}

provider "azurerm" {
  features {}
  subscription_id     = var.subscription_id
  storage_use_azuread = true # shared keys are off on the lake account
}

# Workspace-level provider. It reads the workspace URL from a resource in
# this same configuration, so the first apply may need two steps:
#   terraform apply -target=azurerm_databricks_workspace.this
#   terraform apply
provider "databricks" {
  host                        = azurerm_databricks_workspace.this.workspace_url
  azure_workspace_resource_id = azurerm_databricks_workspace.this.id
}

# Account-level provider. Used only when var.create_ncc is true.
provider "databricks" {
  alias      = "account"
  host       = "https://accounts.azuredatabricks.net"
  account_id = var.databricks_account_id
}
