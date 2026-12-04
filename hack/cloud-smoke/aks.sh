#!/usr/bin/env bash
# Azure Kubernetes Service cluster for the smoke test: free-tier control
# plane, one node pool per availability zone with one node each, in a
# resource group of its own that teardown deletes whole.
#
#   hack/cloud-smoke/aks.sh up|down|backup|reap
#
# Spot is not used: AKS cannot put the system pool on spot, and spot user
# pools carry a NoSchedule taint the MySQL pods do not tolerate.
# Needs az and kubectl, and an Azure login (the CI app's federated
# credential); see hack/cloud-smoke/README.md and iam/azure/.
set -euo pipefail
# shellcheck source=hack/cloud-smoke/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

PLATFORM=aks
LOCATION="${CLOUD_SMOKE_AZURE_LOCATION:-eastus2}"
VM_SIZE="${CLOUD_SMOKE_AKS_VM_SIZE:-Standard_D2s_v5}"

# AKS cluster names allow 63 characters; the resource group has the same name.
cluster() { cluster_name "$PLATFORM" 63; }

up() {
  require_tools az kubectl
  local name tags
  name="$(cluster)"
  read -r -a tags <<<"$(tags_kv "$PLATFORM")"
  log "AKS cluster $name in $LOCATION zones 1 2 3"
  run az group create --name "$name" --location "$LOCATION" --tags "${tags[@]}" --output none
  local version=()
  [[ -n "${CLOUD_SMOKE_K8S_VERSION:-}" ]] && version=(--kubernetes-version "$CLOUD_SMOKE_K8S_VERSION")
  run az aks create --resource-group "$name" --name "$name" --location "$LOCATION" \
    --tier free \
    --nodepool-name zone1 --zones 1 --node-count 1 --node-vm-size "$VM_SIZE" --node-osdisk-size 30 \
    --network-plugin azure --network-plugin-mode overlay \
    --generate-ssh-keys \
    "${version[@]}" \
    --tags "${tags[@]}" --output none
  local z
  for z in 2 3; do
    run az aks nodepool add --resource-group "$name" --cluster-name "$name" --name "zone$z" \
      --mode User --zones "$z" --node-count 1 --node-vm-size "$VM_SIZE" --node-osdisk-size 30 \
      --tags "${tags[@]}" --output none
  done
  run az aks get-credentials --resource-group "$name" --name "$name" --file "$KUBECONFIG" --overwrite-existing
}

delete_group() {
  local name="$1" wait="${2:-}"
  if ! is_offline && [[ "$(az group exists --name "$name")" != "true" ]]; then
    log "resource group $name does not exist"
    return 0
  fi
  # The cluster's node resource group (MC_*), with its disks, goes with it.
  if [[ "$wait" == "--no-wait" ]]; then
    run az group delete --name "$name" --yes --no-wait
  else
    run az group delete --name "$name" --yes
  fi
}

down() {
  require_tools az
  delete_group "$(cluster)"
}

reap() {
  require_tools az
  local rows name owner created ttl
  rows="$(az group list --tag "owner=$CLOUD_SMOKE_OWNER" \
    --query '[].[name, tags.owner, tags."created-at", tags."ttl-hours"]' --output tsv)"
  while IFS=$'\t' read -r name owner created ttl; do
    [[ -n "$name" ]] || continue
    owned "$name" "$owner" || continue
    if expired "$created" "$ttl"; then
      log "reap: resource group $name (created-at=$created ttl-hours=$ttl)"
      delete_group "$name" --no-wait || warn "delete $name failed"
    fi
  done <<<"$rows"
}

# Azure Blob backup storage is a separate change (the GCS and Azure Blob
# backends); until a release supports it, scenario 81 is skipped with this
# reason. Once it does, write the profile here as aws_backup writes S3's.
backup() {
  rm -f "$CLOUD_SMOKE_STATE_DIR"/backup-*
  local type
  for type in Azure AzureBlob; do
    if backend_supported "$type"; then
      printf 'Bloodraven %s supports Azure Blob backup storage, but the smoke harness does not configure an Azure Blob profile yet (hack/cloud-smoke/aks.sh backup)\n' \
        "$BLOODRAVEN_VERSION" >"$CLOUD_SMOKE_STATE_DIR/backup-skip-reason"
      warn "$(cat "$CLOUD_SMOKE_STATE_DIR/backup-skip-reason")"
      return 0
    fi
  done
  printf 'Azure Blob backup storage is not yet supported by Bloodraven %s\n' "$BLOODRAVEN_VERSION" >"$CLOUD_SMOKE_STATE_DIR/backup-skip-reason"
  warn "$(cat "$CLOUD_SMOKE_STATE_DIR/backup-skip-reason")"
}

case "${1:-}" in
up | down | backup)
  init_run "$PLATFORM"
  "$1"
  ;;
reap)
  init_reaper
  reap
  ;;
*) die "usage: $0 up|down|backup|reap" ;;
esac
