variable "location" {
  description = "Azure region. Azure for Students allows only a few regions per account: run ../../scripts/azure_allowed_regions.sh and pick one."
  type        = string
}

variable "prefix" {
  description = "Short lowercase name used in resource names."
  type        = string
  default     = "crypto"

  validation {
    condition     = can(regex("^[a-z0-9]{3,8}$", var.prefix))
    error_message = "prefix must be 3-8 lowercase letters or digits (storage account naming rules)."
  }
}

variable "producer_image" {
  description = "Public image for the producer, e.g. ghcr.io/<github-user>/crypto-streaming-producer:latest"
  type        = string
}

variable "spark_image" {
  description = "Public image for the Spark job, e.g. ghcr.io/<github-user>/crypto-streaming-spark:latest"
  type        = string
}

variable "products" {
  type    = string
  default = "BTC-USD,ETH-USD,SOL-USD"
}

variable "trades_topic" {
  type    = string
  default = "crypto-trades"
}

variable "dlq_topic" {
  type    = string
  default = "crypto-trades-dlq"
}

# Azure for Students has a small regional vCPU quota. ACI allows 1-4 vCPU per
# container group; this project uses 2 vCPU in total (0.5 producer + 1.5 Spark).
variable "producer_cpu" {
  type    = number
  default = 0.5
}

variable "producer_memory_gb" {
  type    = number
  default = 0.5
}

variable "spark_cpu" {
  type    = number
  default = 1.5
}

variable "spark_memory_gb" {
  type    = number
  default = 3
}
