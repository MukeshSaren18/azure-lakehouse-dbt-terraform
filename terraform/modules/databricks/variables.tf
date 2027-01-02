variable "resource_group_name" {
  description = "Name of the Azure Resource Group in which the Databricks workspace is created."
  type        = string

  validation {
    condition     = length(trimspace(var.resource_group_name)) > 0 && length(var.resource_group_name) <= 90 && can(regex("^[a-zA-Z0-9._()-]+$", var.resource_group_name)) && !endswith(var.resource_group_name, ".")
    error_message = "Resource group name must be 1-90 characters, contain only alphanumerics, underscores, parentheses, hyphens, or periods, and must not end with a period."
  }
}

variable "location" {
  description = "Azure region where the Databricks workspace and Unity Catalog metastore will be deployed (e.g., westeurope, eastus2)."
  type        = string

  validation {
    condition     = length(trimspace(var.location)) > 0 && can(regex("^[a-z][a-z0-9]+$", var.location))
    error_message = "Location must be a non-empty Azure region slug in lowercase alphanumeric format (e.g., westeurope, eastus2)."
  }
}

variable "name_prefix" {
  description = "Prefix applied to Databricks workspace, Unity Catalog metastore, storage credential, and job cluster names."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]+(-[a-z0-9]+)*$", var.name_prefix)) && length(var.name_prefix) <= 50
    error_message = "Name prefix must be 1-50 characters, use only lowercase letters, numbers, and single hyphens, and start and end with a letter or number."
  }
}

variable "sku" {
  description = "Azure Databricks workspace pricing tier (standard, premium, or trial). Must be 'premium' for Unity Catalog."
  type        = string
  default     = "premium"

  validation {
    condition     = contains(["standard", "premium", "trial"], var.sku)
    error_message = "Databricks workspace SKU must be one of: standard, premium, trial."
  }
}

variable "adls_account_id" {
  description = "Azure Resource ID of the ADLS Gen2 storage account used for Unity Catalog metastore storage and external locations."
  type        = string

  validation {
    condition     = can(regex("^/subscriptions/[^/]+/resource[Gg]roups/[^/]+/providers/Microsoft\\.Storage/storageAccounts/[a-z0-9]{3,24}$", var.adls_account_id))
    error_message = "ADLS account ID must be a valid Azure Storage Account resource ID (/subscriptions/<id>/resourceGroups/<rg>/providers/Microsoft.Storage/storageAccounts/<name>)."
  }
}

variable "adls_primary_access_key" {
  description = "Primary access key for the ADLS Gen2 storage account, injected into the Databricks job cluster environment."
  type        = string
  sensitive   = true

  validation {
    condition     = length(trimspace(var.adls_primary_access_key)) > 0
    error_message = "ADLS Gen2 primary access key must not be empty."
  }
}

variable "node_type" {
  description = "Azure VM SKU used for Databricks job cluster worker and driver nodes (e.g., Standard_DS3_v2, Standard_DS4_v2)."
  type        = string
  default     = "Standard_DS3_v2"

  validation {
    condition     = length(trimspace(var.node_type)) > 0 && can(regex("^Standard_[A-Za-z0-9_]+$", var.node_type))
    error_message = "Cluster node type must be a valid Azure VM SKU starting with 'Standard_' (e.g., Standard_DS3_v2)."
  }
}

variable "min_workers" {
  description = "Minimum number of worker nodes for Databricks job cluster autoscaling."
  type        = number
  default     = 1

  validation {
    condition     = var.min_workers >= 0 && floor(var.min_workers) == var.min_workers
    error_message = "Minimum workers must be a non-negative integer (0 or greater)."
  }
}

variable "max_workers" {
  description = "Maximum number of worker nodes for Databricks job cluster autoscaling (must be >= min_workers)."
  type        = number
  default     = 8

  validation {
    condition     = var.max_workers >= 1 && var.max_workers <= 100 && floor(var.max_workers) == var.max_workers
    error_message = "Maximum workers must be an integer between 1 and 100."
  }
}

variable "runtime_version" {
  description = "Databricks Runtime (DBR) version string for the job cluster (e.g., 14.3.x-scala2.12)."
  type        = string
  default     = "14.3.x-scala2.12"

  validation {
    condition     = can(regex("^[0-9]+\\.[0-9]+\\.x(-[a-z0-9-]+)?-scala[0-9]+\\.[0-9]+$", var.runtime_version))
    error_message = "Runtime version must match a valid Databricks Runtime format (e.g., 14.3.x-scala2.12)."
  }
}

variable "tags" {
  description = "Map of resource tags applied to the Databricks workspace and job cluster."
  type        = map(string)
  default     = {}

  validation {
    condition     = length(var.tags) <= 50 && alltrue([for k, v in var.tags : length(trimspace(k)) > 0 && length(k) <= 512 && length(v) <= 256])
    error_message = "Tags may contain at most 50 entries, with non-empty keys up to 512 characters and values up to 256 characters."
  }
}
