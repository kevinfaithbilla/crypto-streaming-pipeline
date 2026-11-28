# cp example.tfvars terraform.tfvars and edit (terraform.tfvars is git-ignored)
location       = "eastus2" # must be one of YOUR allowed regions
producer_image = "ghcr.io/YOUR_GITHUB_USER/crypto-streaming-producer:latest"
spark_image    = "ghcr.io/YOUR_GITHUB_USER/crypto-streaming-spark:latest"
