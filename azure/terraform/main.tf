# Azure resources for the crypto streaming pipeline (about 3 minutes to create).
#
#   Event Hubs namespace, Standard tier (Kafka endpoint on port 9093)
#     |- crypto-trades       (3 partitions)
#     '- crypto-trades-dlq   (1 partition)
#   ADLS Gen2 storage account, "lake" container: bronze/ silver/ gold/ _ops/ _checkpoints/
#   Container group (aci.tf): producer + Spark streaming job
#
# Remove everything with `terraform destroy`.

resource "random_string" "suffix" {
  length  = 6
  upper   = false
  special = false
}

locals {
  suffix    = random_string.suffix.result
  lake_root = "abfss://${azurerm_storage_container.lake.name}@${azurerm_storage_account.lake.name}.dfs.core.windows.net"
  tags = {
    project    = "crypto-streaming-pipeline"
    managed_by = "terraform"
  }
}

resource "azurerm_resource_group" "rg" {
  name     = "rg-${var.prefix}-streaming"
  location = var.location
  tags     = local.tags
}

# ------------------------------------------------------------------ data lake
resource "azurerm_storage_account" "lake" {
  name                            = "${var.prefix}lake${local.suffix}"
  resource_group_name             = azurerm_resource_group.rg.name
  location                        = azurerm_resource_group.rg.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  is_hns_enabled                  = true # ADLS Gen2: real directories and atomic renames (Delta + checkpoints)
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

resource "azurerm_storage_container" "lake" {
  name                  = "lake"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# ------------------------------------------------------------------ Event Hubs (Kafka)
resource "azurerm_eventhub_namespace" "ns" {
  name                          = "${var.prefix}-${local.suffix}-ns"
  location                      = azurerm_resource_group.rg.location
  resource_group_name           = azurerm_resource_group.rg.name
  sku                           = "Standard" # Basic tier has no Kafka endpoint
  capacity                      = 1          # 1 throughput unit = 1 MB/s in, 2 MB/s out
  minimum_tls_version           = "1.2"
  public_network_access_enabled = true
  tags                          = local.tags
}

resource "azurerm_eventhub" "trades" {
  name              = var.trades_topic
  namespace_id      = azurerm_eventhub_namespace.ns.id
  partition_count   = 3
  message_retention = 1
}

resource "azurerm_eventhub" "dlq" {
  name              = var.dlq_topic
  namespace_id      = azurerm_eventhub_namespace.ns.id
  partition_count   = 1
  message_retention = 1
}

# Least privilege: the producer can only send, Spark can only listen.
resource "azurerm_eventhub_namespace_authorization_rule" "producer" {
  name                = "producer-send"
  namespace_name      = azurerm_eventhub_namespace.ns.name
  resource_group_name = azurerm_resource_group.rg.name
  listen              = false
  send                = true
  manage              = false
}

resource "azurerm_eventhub_namespace_authorization_rule" "spark" {
  name                = "spark-listen"
  namespace_name      = azurerm_eventhub_namespace.ns.name
  resource_group_name = azurerm_resource_group.rg.name
  listen              = true
  send                = false
  manage              = false
}
