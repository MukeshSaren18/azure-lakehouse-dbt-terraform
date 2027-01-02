output "storage_account_id" {
  description = "Azure Resource ID of the ADLS Gen2 storage account."
  value       = azurerm_storage_account.adls.id
}

output "storage_account_name" {
  description = "Globally unique name of the ADLS Gen2 storage account."
  value       = azurerm_storage_account.adls.name
}

output "primary_access_key" {
  description = "Primary access key for the ADLS Gen2 storage account."
  value       = azurerm_storage_account.adls.primary_access_key
  sensitive   = true
}

output "dfs_endpoint" {
  description = "Primary Data Lake Storage (DFS) endpoint URL for the ADLS Gen2 storage account."
  value       = azurerm_storage_account.adls.primary_dfs_endpoint
}

output "container_ids" {
  description = "Map of container name to Azure Resource ID for all created ADLS Gen2 containers."
  value       = { for k, c in azurerm_storage_container.layers : k => c.id }
}
