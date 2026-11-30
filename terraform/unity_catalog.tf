# Unity Catalog layer: credential, external location, catalog, schemas,
# landing volume and grants.
#
# Assumption: the workspace is already assigned to a Unity Catalog metastore
# in this region. Azure assigns new workspaces automatically in most
# accounts. If yours does not, add databricks_metastore_assignment with the
# account-level provider.

locals {
  lake_root = "abfss://${azurerm_storage_container.lake.name}@${azurerm_storage_account.lake.name}.dfs.core.windows.net"
  schemas   = toset(["bronze", "silver", "gold"])
}

resource "databricks_storage_credential" "lake" {
  name    = "${var.prefix}-lake-credential"
  comment = "Managed identity of the access connector."

  azure_managed_identity {
    access_connector_id = azurerm_databricks_access_connector.this.id
  }

  depends_on = [azurerm_role_assignment.connector_blob]
}

resource "databricks_external_location" "lake" {
  name            = "${var.prefix}-lake-root"
  url             = local.lake_root
  credential_name = databricks_storage_credential.lake.name
  comment         = "Root of the lakehouse container."
}

resource "databricks_catalog" "this" {
  name         = var.catalog_name
  storage_root = "${local.lake_root}/${var.catalog_name}"
  comment      = "Reference lakehouse catalog. Synthetic data only."

  depends_on = [databricks_external_location.lake]
}

resource "databricks_schema" "layer" {
  for_each     = local.schemas
  catalog_name = databricks_catalog.this.name
  name         = each.key
  comment      = "${each.key} layer"
}

# Raw files land here before Auto Loader reads them.
resource "databricks_volume" "landing" {
  name         = "landing"
  catalog_name = databricks_catalog.this.name
  schema_name  = databricks_schema.layer["bronze"].name
  volume_type  = "MANAGED"
  comment      = "Landing zone for raw order files."
}

# Grants ---------------------------------------------------------------
# databricks_grants is authoritative: it removes grants that are not listed.

resource "databricks_grants" "external_location" {
  external_location = databricks_external_location.lake.id

  grant {
    principal  = var.engineer_group
    privileges = ["READ_FILES", "WRITE_FILES"]
  }
}

resource "databricks_grants" "catalog" {
  catalog = databricks_catalog.this.name

  grant {
    principal  = var.engineer_group
    privileges = ["USE_CATALOG", "CREATE_SCHEMA"]
  }
  grant {
    principal  = var.analyst_group
    privileges = ["USE_CATALOG"]
  }
}

resource "databricks_grants" "engineer_schemas" {
  for_each = toset(["bronze", "silver"])
  schema   = databricks_schema.layer[each.key].id

  grant {
    principal  = var.engineer_group
    privileges = ["USE_SCHEMA", "CREATE_TABLE", "CREATE_MATERIALIZED_VIEW", "SELECT", "MODIFY"]
  }
}

# Analysts see gold only.
resource "databricks_grants" "gold" {
  schema = databricks_schema.layer["gold"].id

  grant {
    principal  = var.engineer_group
    privileges = ["USE_SCHEMA", "CREATE_TABLE", "CREATE_MATERIALIZED_VIEW", "SELECT", "MODIFY"]
  }
  grant {
    principal  = var.analyst_group
    privileges = ["USE_SCHEMA", "SELECT"]
  }
}

resource "databricks_grants" "landing" {
  volume = databricks_volume.landing.id

  grant {
    principal  = var.engineer_group
    privileges = ["READ_VOLUME", "WRITE_VOLUME"]
  }
}
