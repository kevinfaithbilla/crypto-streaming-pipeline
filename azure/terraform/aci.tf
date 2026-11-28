# One container group runs the producer and the Spark job (2 vCPU in total).
# No public IP: both containers only make outbound connections.
# Secrets are passed as secure environment variables: they are not shown in
# the portal or in `az container show`.

resource "azurerm_container_group" "pipeline" {
  name                = "aci-${var.prefix}-pipeline"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  os_type             = "Linux"
  ip_address_type     = "None"
  restart_policy      = "Always" # streaming jobs restart from their checkpoints
  tags                = local.tags

  container {
    name   = "producer"
    image  = var.producer_image
    cpu    = var.producer_cpu
    memory = var.producer_memory_gb

    environment_variables = {
      PRODUCTS      = var.products
      TRADES_TOPIC  = var.trades_topic
      DLQ_TOPIC     = var.dlq_topic
      CREATE_TOPICS = "false" # topics are Event Hubs created above
    }
    secure_environment_variables = {
      EVENTHUBS_CONNECTION_STRING = azurerm_eventhub_namespace_authorization_rule.producer.primary_connection_string
    }
  }

  container {
    name   = "spark"
    image  = var.spark_image
    cpu    = var.spark_cpu
    memory = var.spark_memory_gb

    environment_variables = {
      TRADES_TOPIC          = var.trades_topic
      DLQ_TOPIC             = var.dlq_topic
      LAKE_ROOT             = local.lake_root
      CHECKPOINT_ROOT       = "${local.lake_root}/_checkpoints"
      AZURE_STORAGE_ACCOUNT = azurerm_storage_account.lake.name
      SPARK_DRIVER_MEMORY   = "2g"
      TRIGGER_INTERVAL      = "15 seconds"
    }
    secure_environment_variables = {
      EVENTHUBS_CONNECTION_STRING = azurerm_eventhub_namespace_authorization_rule.spark.primary_connection_string
      AZURE_STORAGE_KEY           = azurerm_storage_account.lake.primary_access_key
    }
  }

  depends_on = [azurerm_eventhub.trades, azurerm_eventhub.dlq, azurerm_storage_container.lake]
}
