output "workspace_id" {
  description = "Unique Databricks workspace ID assigned by Azure."
  value       = azurerm_databricks_workspace.main.workspace_id
}

output "workspace_url" {
  description = "URL of the provisioned Azure Databricks workspace."
  value       = azurerm_databricks_workspace.main.workspace_url
}

output "cluster_id" {
  description = "ID of the autoscaling Databricks job cluster."
  value       = databricks_cluster.job_cluster.cluster_id
}

output "metastore_id" {
  description = "ID of the Unity Catalog metastore assigned to the Databricks workspace."
  value       = databricks_metastore.main.id
}

output "catalog_name" {
  description = "Name of the primary Unity Catalog catalog provisioned in the metastore."
  value       = databricks_catalog.main.name
}

output "schema_names" {
  description = "List of Unity Catalog schema names created for the Medallion layers and snapshots."
  value = [
    databricks_schema.bronze.name,
    databricks_schema.silver.name,
    databricks_schema.gold.name,
    databricks_schema.snapshots.name,
  ]
}
