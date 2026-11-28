output "resource_group" {
  value = azurerm_resource_group.rg.name
}

output "container_group" {
  value = azurerm_container_group.pipeline.name
}

output "eventhubs_namespace" {
  value = azurerm_eventhub_namespace.ns.name
}

output "storage_account" {
  value = azurerm_storage_account.lake.name
}

output "lake_root" {
  value = local.lake_root
}

# Used only to point the local dashboard at the cloud lake (scripts/azure_dashboard_env.sh).
output "storage_key" {
  value     = azurerm_storage_account.lake.primary_access_key
  sensitive = true
}
