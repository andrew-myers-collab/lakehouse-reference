variable "subscription_id" {
  description = "Azure subscription ID."
  type        = string
}

variable "location" {
  description = "Azure region for all resources."
  type        = string
  default     = "eastus2"
}

variable "prefix" {
  description = "Short lower-case prefix for resource names (letters and digits only)."
  type        = string
  default     = "demolake"

  validation {
    condition     = can(regex("^[a-z0-9]{3,12}$", var.prefix))
    error_message = "Use 3 to 12 lower-case letters or digits."
  }
}

variable "tags" {
  description = "Tags for every Azure resource."
  type        = map(string)
  default     = { project = "lakehouse-reference", env = "demo" }
}

# Storage firewall ---------------------------------------------------------

variable "storage_default_action" {
  description = "Storage firewall default action. Deny blocks all traffic that a rule does not allow."
  type        = string
  default     = "Deny"
}

variable "allowed_ip_ranges" {
  description = "Public IP ranges (CIDR) that may reach the storage account, for example an admin network."
  type        = list(string)
  default     = []
}

variable "allowed_subnet_ids" {
  description = "Subnet IDs allowed on the storage firewall, for example the NCC stable subnets for serverless."
  type        = list(string)
  default     = []
}

# Unity Catalog ------------------------------------------------------------

variable "catalog_name" {
  description = "Unity Catalog catalog name."
  type        = string
  default     = "demo_lakehouse"
}

variable "engineer_group" {
  description = "Account-level group that builds and runs the pipeline."
  type        = string
  default     = "demo-data-engineers"
}

variable "analyst_group" {
  description = "Account-level group that reads the gold layer."
  type        = string
  default     = "demo-data-analysts"
}

# Serverless network connectivity (optional, account admin only) ----------

variable "create_ncc" {
  description = "Create a network connectivity config (NCC) with a private endpoint rule to the storage account."
  type        = bool
  default     = false
}

variable "databricks_account_id" {
  description = "Databricks account ID. Needed only when create_ncc is true."
  type        = string
  default     = "00000000-0000-0000-0000-000000000000"
}
