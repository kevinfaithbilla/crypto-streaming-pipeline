#!/usr/bin/env bash
# Print .env lines that point the LOCAL dashboard at the Azure data lake.
# In Cloud Shell:  ./scripts/azure_dashboard_env.sh > dashboard.env
# Download dashboard.env, then on your laptop:  cp dashboard.env .env
#   docker compose up -d --build dashboard      -> http://localhost:8501
# The file contains a storage key: never commit it, delete it after the run.
set -euo pipefail
cd "$(dirname "$0")/../azure/terraform"
echo "LAKE_ROOT=$(terraform output -raw lake_root)"
echo "AZURE_STORAGE_ACCOUNT=$(terraform output -raw storage_account)"
echo "AZURE_STORAGE_KEY=$(terraform output -raw storage_key)"
