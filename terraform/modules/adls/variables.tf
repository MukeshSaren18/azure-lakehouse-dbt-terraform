variable "resource_group_name" {
  description = "Name of the Azure Resource Group in which the ADLS Gen2 storage account is created."
  type        = string

  validation {
    condition     = length(trimspace(var.resource_group_name)) > 0 && length(var.resource_group_name) <= 90 && can(regex("^[a-zA-Z0-9._()-]+$", var.resource_group_name)) && !endswith(var.resource_group_name, ".")
    error_message = "Resource group name must be 1-90 characters, contain only alphanumerics, underscores, parentheses, hyphens, or periods, and must not end with a period."
  }
}

variable "location" {
  description = "Azure region where the ADLS Gen2 storage account will be deployed (e.g., westeurope, eastus2)."
  type        = string

  validation {
    condition     = length(trimspace(var.location)) > 0 && can(regex("^[a-z][a-z0-9]+$", var.location))
    error_message = "Location must be a non-empty Azure region slug in lowercase alphanumeric format (e.g., westeurope, eastus2)."
  }
}

variable "name_prefix" {
  description = "Prefix applied to ADLS Gen2 resource names (hyphens are stripped for the storage account name)."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.name_prefix)) && length(replace(var.name_prefix, "-", "")) >= 1 && length(replace(var.name_prefix, "-", "")) <= 16
    error_message = "Name prefix must contain only lowercase letters, numbers, and hyphens, and be 1-16 characters after hyphens are removed (so 'st<prefix><6-char-suffix>' stays within Azure's 24-character limit)."
  }
}

variable "containers" {
  description = "List of private ADLS Gen2 container names to create (e.g., bronze, silver, gold)."
  type        = list(string)
  default     = ["bronze", "silver", "gold", "checkpoints", "mlflow-artifacts"]

  validation {
    condition     = length(var.containers) > 0
    error_message = "At least one ADLS Gen2 container name must be provided."
  }

  validation {
    condition     = alltrue([for c in var.containers : length(c) >= 3 && length(c) <= 63 && can(regex("^[a-z0-9]+(-[a-z0-9]+)*$", c))])
    error_message = "Each container name must be 3-63 characters, use only lowercase letters, numbers, and single hyphens, and start and end with a letter or number."
  }

  validation {
    condition     = length(distinct(var.containers)) == length(var.containers)
    error_message = "Container names must be unique."
  }
}

variable "replication_type" {
  description = "Azure Storage Account replication type (LRS, GRS, RAGRS, ZRS, GZRS, or RAGZRS)."
  type        = string
  default     = "LRS"

  validation {
    condition     = contains(["LRS", "GRS", "RAGRS", "ZRS", "GZRS", "RAGZRS"], var.replication_type)
    error_message = "Replication type must be one of: LRS, GRS, RAGRS, ZRS, GZRS, RAGZRS."
  }
}

variable "tags" {
  description = "Map of resource tags applied to the ADLS Gen2 storage account."
  type        = map(string)
  default     = {}

  validation {
    condition     = length(var.tags) <= 50 && alltrue([for k, v in var.tags : length(trimspace(k)) > 0 && length(k) <= 512 && length(v) <= 256])
    error_message = "Tags may contain at most 50 entries, with non-empty keys up to 512 characters and values up to 256 characters."
  }
}
