#!/usr/bin/env bash
# One-time Azure setup for the AKS smoke test. Prints the commands; review
# and run them yourself.
#   SUBSCRIPTION_ID=... bash hack/cloud-smoke/iam/azure/setup.sh
set -euo pipefail
: "${SUBSCRIPTION_ID:?set SUBSCRIPTION_ID}"
DIR="$(cd "$(dirname "$0")" && pwd)"
cat <<CMDS
az account set --subscription $SUBSCRIPTION_ID
az provider register --namespace Microsoft.ContainerService
sed "s/SUBSCRIPTION_ID/$SUBSCRIPTION_ID/" $DIR/ci-role.json > /tmp/ci-role.json && az role definition create --role-definition /tmp/ci-role.json
APP_ID=\$(az ad app create --display-name bloodraven-cloud-smoke --query appId -o tsv)
az ad sp create --id \$APP_ID
az role assignment create --assignee \$APP_ID --role "Bloodraven cloud smoke" --scope /subscriptions/$SUBSCRIPTION_ID
az ad app federated-credential create --id \$APP_ID --parameters '{"name":"cloud-smoke","issuer":"https://token.actions.githubusercontent.com","subject":"repo:ShipStream/bloodraven:environment:cloud-smoke","audiences":["api://AzureADTokenExchange"]}'
# Then set in the cloud-smoke environment:
#   CLOUD_SMOKE_AZURE_CLIENT_ID=\$APP_ID
#   CLOUD_SMOKE_AZURE_TENANT_ID=\$(az account show --query tenantId -o tsv)
#   CLOUD_SMOKE_AZURE_SUBSCRIPTION_ID=$SUBSCRIPTION_ID
CMDS
