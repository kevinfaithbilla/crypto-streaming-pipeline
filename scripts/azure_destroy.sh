#!/usr/bin/env bash
# Delete every Azure resource of this project (Event Hubs, storage + data, containers).
set -euo pipefail
export ARM_SUBSCRIPTION_ID="$(az account show --query id -o tsv)"
cd "$(dirname "$0")/../azure/terraform"
terraform destroy -input=false -auto-approve \
  -var "location=unused" -var "producer_image=unused" -var "spark_image=unused"
echo "All project resources deleted. Check: az group list -o table"
