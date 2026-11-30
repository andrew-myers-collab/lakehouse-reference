output "workspace_url" {
  value = "https://${azurerm_databricks_workspace.this.workspace_url}"
}

output "catalog" {
  value = databricks_catalog.this.name
}

output "landing_volume_path" {
  description = "Use as the bundle variable landing_path (add /orders)."
  value       = "/Volumes/${databricks_catalog.this.name}/bronze/${databricks_volume.landing.name}"
}

output "storage_account_id" {
  value = azurerm_storage_account.lake.id
}
