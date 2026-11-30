# Optional: serverless compute access to the firewalled storage account.
# Needs a Databricks ACCOUNT admin. Off by default (var.create_ncc = false).
# See docs/serverless-firewalled-storage.md for the full reasoning.
#
# After apply, the private endpoint connection shows as "Pending" on the
# storage account. A storage owner must approve it (portal or CLI). This
# configuration does not approve it.

resource "databricks_mws_network_connectivity_config" "this" {
  count    = var.create_ncc ? 1 : 0
  provider = databricks.account
  name     = "ncc-${var.prefix}"
  region   = var.location
}

# One rule per storage sub-resource that the pipeline uses.
resource "databricks_mws_ncc_private_endpoint_rule" "lake" {
  for_each = var.create_ncc ? toset(["dfs", "blob"]) : toset([])
  provider = databricks.account

  network_connectivity_config_id = databricks_mws_network_connectivity_config.this[0].network_connectivity_config_id
  resource_id                    = azurerm_storage_account.lake.id
  group_id                       = each.key
}

resource "databricks_mws_ncc_binding" "this" {
  count    = var.create_ncc ? 1 : 0
  provider = databricks.account

  network_connectivity_config_id = databricks_mws_network_connectivity_config.this[0].network_connectivity_config_id
  workspace_id                   = azurerm_databricks_workspace.this.workspace_id
}
