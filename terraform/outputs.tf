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

# One output per grant target, so a reviewer can see what each grant covers.

output "grant_target_external_location" {
  description = "Target of databricks_grants.external_location."
  value       = databricks_external_location.lake.name
}

output "grant_target_catalog" {
  description = "Target of databricks_grants.catalog."
  value       = databricks_catalog.this.name
}

output "grant_target_schemas" {
  description = "Targets of the schema grants (engineer_schemas and gold)."
  value       = [for s in databricks_schema.layer : "${databricks_catalog.this.name}.${s.name}"]
}

output "grant_target_landing_volume" {
  description = "Target of databricks_grants.landing."
  value       = "${databricks_catalog.this.name}.${databricks_schema.layer["bronze"].name}.${databricks_volume.landing.name}"
}
