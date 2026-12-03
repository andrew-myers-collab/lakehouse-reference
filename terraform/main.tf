# Azure layer: resource group, ADLS Gen2 storage, access connector, workspace.

data "azurerm_client_config" "current" {}

resource "azurerm_resource_group" "this" {
  name     = "rg-${var.prefix}"
  location = var.location
  tags     = var.tags
}

# The access connector is the managed identity that Unity Catalog uses
# to read and write the storage account.
resource "azurerm_databricks_access_connector" "this" {
  name                = "dbac-${var.prefix}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  tags                = var.tags

  identity {
    type = "SystemAssigned"
  }
}

resource "azurerm_storage_account" "lake" {
  name                            = var.storage_account_name != "" ? var.storage_account_name : "st${var.prefix}lake"
  resource_group_name             = azurerm_resource_group.this.name
  location                        = azurerm_resource_group.this.location
  account_tier                    = "Standard"
  account_replication_type        = "ZRS"
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true # ADLS Gen2
  min_tls_version                 = "TLS1_2"
  shared_access_key_enabled       = false
  allow_nested_items_to_be_public = false
  tags                            = var.tags

  network_rules {
    default_action             = var.storage_default_action
    bypass                     = ["AzureServices"]
    ip_rules                   = var.allowed_ip_ranges
    virtual_network_subnet_ids = var.allowed_subnet_ids

    # Resource instance rule: let the access connector through the firewall.
    private_link_access {
      endpoint_resource_id = azurerm_databricks_access_connector.this.id
      endpoint_tenant_id   = data.azurerm_client_config.current.tenant_id
    }
  }
}

# Created through the ARM control plane (storage_account_id), so the storage
# firewall does not block Terraform itself.
resource "azurerm_storage_container" "lake" {
  name                  = "lake"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

resource "azurerm_role_assignment" "connector_blob" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.this.identity[0].principal_id
}

resource "azurerm_databricks_workspace" "this" {
  name                        = "dbw-${var.prefix}"
  resource_group_name         = azurerm_resource_group.this.name
  location                    = azurerm_resource_group.this.location
  sku                         = "premium" # Unity Catalog needs premium
  managed_resource_group_name = "rg-${var.prefix}-dbw-managed"
  tags                        = var.tags
}
