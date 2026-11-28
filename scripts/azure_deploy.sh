#!/usr/bin/env bash
# Deploy the pipeline to Azure. Run in Azure Cloud Shell (Bash), from the repo root:
#   ./scripts/azure_deploy.sh <region> <github-user>
# Example: ./scripts/azure_deploy.sh eastus2 kevinbilla
set -euo pipefail
REGION="${1:?usage: $0 <region> <github-user>}"
GH_USER="$(echo "${2:?usage: $0 <region> <github-user>}" | tr '[:upper:]' '[:lower:]')"

export ARM_SUBSCRIPTION_ID="$(az account show --query id -o tsv)"
echo "Registering the Event Hubs, Storage and Container Instances providers (first time: ~2 min)..."
for ns in Microsoft.EventHub Microsoft.Storage Microsoft.ContainerInstance; do
  az provider register --namespace "$ns" --wait
done

cd "$(dirname "$0")/../azure/terraform"
terraform init -input=false
terraform apply -input=false -auto-approve \
  -var "location=${REGION}" \
  -var "producer_image=ghcr.io/${GH_USER}/crypto-streaming-producer:latest" \
  -var "spark_image=ghcr.io/${GH_USER}/crypto-streaming-spark:latest"

RG="$(terraform output -raw resource_group)"
CG="$(terraform output -raw container_group)"
echo
echo "Deployed. Follow the Spark logs with:"
echo "  az container logs -g ${RG} -n ${CG} --container-name spark --follow"
echo "Producer logs:"
echo "  az container logs -g ${RG} -n ${CG} --container-name producer"
echo "When you are done (after screenshots):  ./scripts/azure_destroy.sh"
