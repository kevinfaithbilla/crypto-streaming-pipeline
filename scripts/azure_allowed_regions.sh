#!/usr/bin/env bash
# Azure for Students only lets you deploy to a few regions (they differ per account).
# Run in Azure Cloud Shell (Bash) and pick one of the printed regions.
set -euo pipefail
echo "Subscription: $(az account show --query name -o tsv)"
az policy assignment list \
  --query "[?contains(displayName, 'region') || contains(displayName, 'ocation')].{policy:displayName, allowed:parameters}" \
  -o jsonc
