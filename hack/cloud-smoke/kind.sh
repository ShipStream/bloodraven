#!/usr/bin/env bash
# A local stand-in for a managed cluster: kind with three workers that
# carry real-looking zone labels from creation, the way a cloud assigns
# them, and kind's default local-path StorageClass (WaitForFirstConsumer).
# It runs the whole install and scenario path of the cloud smoke test
# except the provisioning, with no cloud account.
#
#   hack/cloud-smoke/kind.sh up|down|backup
#
# CLOUD_SMOKE_KIND_UNSET_PROXY=1 creates the cluster without the HTTP(S)
# proxy variables, so the nodes pull images directly (a host whose proxy
# the nodes cannot reach).
set -euo pipefail
# shellcheck source=hack/cloud-smoke/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

PLATFORM=kind
NODE_IMAGE="${CLOUD_SMOKE_KIND_NODE_IMAGE:-kindest/node:v1.35.0}"

cluster() { cluster_name "$PLATFORM" 40; }

config() {
  cat <<EOF
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
    labels: {topology.kubernetes.io/zone: smoke-region-1a}
  - role: worker
    labels: {topology.kubernetes.io/zone: smoke-region-1b}
  - role: worker
    labels: {topology.kubernetes.io/zone: smoke-region-1c}
EOF
}

up() {
  require_tools kind kubectl
  local name env=()
  name="$(cluster)"
  config >"$CLOUD_SMOKE_STATE_DIR/kind.yaml"
  [[ "${CLOUD_SMOKE_KIND_UNSET_PROXY:-0}" == "1" ]] &&
    env=(env -u HTTPS_PROXY -u HTTP_PROXY -u https_proxy -u http_proxy -u NO_PROXY -u no_proxy)
  log "kind cluster $name"
  run "${env[@]}" kind create cluster --name "$name" --image "$NODE_IMAGE" \
    --config "$CLOUD_SMOKE_STATE_DIR/kind.yaml" --kubeconfig "$KUBECONFIG" --wait 3m
}

down() {
  require_tools kind
  run kind delete cluster --name "$(cluster)" --kubeconfig "$KUBECONFIG"
}

# kind has no object store; scenario 81 is skipped.
backup() {
  rm -f "$CLOUD_SMOKE_STATE_DIR"/backup-*
  printf 'kind has no object store\n' >"$CLOUD_SMOKE_STATE_DIR/backup-skip-reason"
}

init_run "$PLATFORM"
case "${1:-}" in
up | down | backup) "$1" ;;
*) die "usage: $0 up|down|backup" ;;
esac
