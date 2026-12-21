#!/usr/bin/env bash
# Install a released Bloodraven into the cluster $KUBECONFIG points at, the
# way the production install guide does it, and create the smoke group.
#
#   BLOODRAVEN_VERSION=1.8.3 hack/cloud-smoke/install.sh
#
# Follows site/content/docs/3.get-started/4.install-production.md and
# 2.getting-started.md: the DNSEndpoint CRD, the operator chart from the OCI
# registry at the release version (Helm installs the CRDs on first
# install), the operator in its own namespace, node labels from the
# placement contract on the zones the cloud assigned, the operator
# credentials Secret, and a MysqlFailoverGroup with one site per zone on
# the cluster's default StorageClass. Nothing is built or imported.
#
# Optional:
#   CLOUD_SMOKE_STORAGE_CLASS   StorageClass for the MySQL volumes (default:
#                               the cluster's default class)
#   CLOUD_SMOKE_HELM_VALUES     extra values files, colon-separated
#   CLOUD_SMOKE_ID_ASSIGNMENT   spec.idAssignment for the smoke group (e.g. Platform on OpenShift)
#   CLOUD_SMOKE_STATE_DIR       where the platform script left
#                               backup-profile.json / backup-skip-reason
#   CLOUD_SMOKE_DRY_RUN=1       print the commands instead
set -euo pipefail
# shellcheck source=hack/cloud-smoke/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# Pinned like the playground's; recompute the digest when bumping it.
DNSENDPOINT_CRD_URL="https://raw.githubusercontent.com/kubernetes-sigs/external-dns/v0.15.1/docs/contributing/crd-source/crd-manifest.yaml"
DNSENDPOINT_CRD_SHA256="f4eb1eeff9b0352e3b77017c7e99b11cb24a182a4aeed670a5b4a1fda8e13a29"

ZONE_LABEL="topology.kubernetes.io/zone"
SITES=(site-a site-b reader)
# Set from zones.env by label_sites.
ZONE_site_a="" ZONE_site_b="" ZONE_reader=""

require_env BLOODRAVEN_VERSION KUBECONFIG
BLOODRAVEN_VERSION="$(normalize_version "$BLOODRAVEN_VERSION")"
CLOUD_SMOKE_STATE_DIR="${CLOUD_SMOKE_STATE_DIR:-${TMPDIR:-/tmp}/cloud-smoke/install}"
mkdir -p "$CLOUD_SMOKE_STATE_DIR"
require_tools kubectl helm jq curl openssl sha256sum

install_dnsendpoint_crd() {
  log "DNSEndpoint CRD (external-dns v0.15.1)"
  local f="$CLOUD_SMOKE_STATE_DIR/dnsendpoint-crd.yaml"
  run curl -fsSL -o "$f" "$DNSENDPOINT_CRD_URL"
  if ! is_dry_run; then
    echo "$DNSENDPOINT_CRD_SHA256  $f" | sha256sum -c - >/dev/null || die "DNSEndpoint CRD digest mismatch"
  fi
  run kubectl apply --server-side -f "$f"
}

install_operator() {
  log "Bloodraven operator $BLOODRAVEN_VERSION from $SMOKE_HELM_OCI"
  local args=(upgrade --install "$SMOKE_HELM_RELEASE" "$SMOKE_HELM_OCI"
    --version "$BLOODRAVEN_VERSION"
    --namespace "$SMOKE_OPERATOR_NAMESPACE" --create-namespace
    --values "$CLOUD_SMOKE_DIR/values/managed.yaml")
  local extra
  IFS=: read -r -a extra <<<"${CLOUD_SMOKE_HELM_VALUES:-}"
  for f in "${extra[@]}"; do
    [[ -n "$f" ]] && args+=(--values "$f")
  done
  run helm "${args[@]}" --timeout 10m
  run kubectl -n "$SMOKE_OPERATOR_NAMESPACE" rollout status "deployment/$SMOKE_HELM_RELEASE" --timeout=5m
  # The production guide's post-install checks.
  run kubectl get crd mysqlfailovergroups.shipstream.io mysqlbackups.shipstream.io mysqlbackupverifications.shipstream.io
  run kubectl auth can-i list mysqlfailovergroups.shipstream.io \
    "--as=system:serviceaccount:$SMOKE_OPERATOR_NAMESPACE:$SMOKE_HELM_RELEASE"
}

# workload_zones prints "zone node" lines for the nodes MySQL can run on:
# every node with a zone label that is not a control-plane or infra node.
workload_zones() {
  kubectl get nodes -o json | jq -r --arg z "$ZONE_LABEL" '
    .items[]
    | select((.metadata.labels // {}) as $l
        | ($l["node-role.kubernetes.io/control-plane"] == null)
        and ($l["node-role.kubernetes.io/master"] == null)
        and ($l["node-role.kubernetes.io/infra"] == null)
        and ($l[$z] != null))
    | "\(.metadata.labels[$z]) \(.metadata.name)"' | sort
}

# label_sites gives each site one of the first three zones and labels that
# zone's nodes with the placement contract's labels. It records the
# site=zone mapping in $CLOUD_SMOKE_STATE_DIR/zones.env.
label_sites() {
  log "Site labels on the zones the cloud assigned"
  local lines zones=()
  if is_dry_run; then
    lines=$'zone-1 node-1\nzone-2 node-2\nzone-3 node-3'
  else
    lines="$(workload_zones)"
  fi
  mapfile -t zones < <(awk '{print $1}' <<<"$lines" | sort -u)
  ((${#zones[@]} >= 3)) || die "need worker nodes in 3 zones, found ${#zones[@]}: ${zones[*]:-none}"
  : >"$CLOUD_SMOKE_STATE_DIR/zones.env"
  local i site zone node
  for i in 0 1 2; do
    site="${SITES[$i]}" zone="${zones[$i]}"
    printf 'ZONE_%s=%q\n' "${site//-/_}" "$zone" >>"$CLOUD_SMOKE_STATE_DIR/zones.env"
    while read -r z node; do
      [[ "$z" == "$zone" ]] || continue
      run kubectl label node "$node" --overwrite \
        "bloodraven.shipstream.io/failover-group.$SMOKE_GROUP=true" \
        "bloodraven.shipstream.io/site.$SMOKE_GROUP=$site"
    done <<<"$lines"
  done
}

storage_class() {
  if [[ -n "${CLOUD_SMOKE_STORAGE_CLASS:-}" ]]; then
    printf '%s' "$CLOUD_SMOKE_STORAGE_CLASS"
    return
  fi
  local sc
  sc="$(CAPTURE_PLACEHOLDER=default capture kubectl get storageclass -o json | {
    if is_dry_run; then cat; else jq -r '[.items[] | select(.metadata.annotations["storageclass.kubernetes.io/is-default-class"] == "true") | .metadata.name] | first // ""'; fi
  })"
  [[ -n "$sc" ]] || die "the cluster has no default StorageClass; set CLOUD_SMOKE_STORAGE_CLASS"
  printf '%s' "$sc"
}

check_storage_class() {
  is_dry_run && return 0
  local mode
  mode="$(kubectl get storageclass "$1" -o jsonpath='{.volumeBindingMode}')"
  [[ "$mode" == "WaitForFirstConsumer" ]] ||
    die "StorageClass $1 binds volumes $mode; a zonal volume needs WaitForFirstConsumer so it is created in the zone its site's pod schedules to"
}

create_secrets() {
  log "Namespace $SMOKE_NAMESPACE and the operator credentials Secret"
  local op root
  op="$(openssl rand -hex 16)" root="$(openssl rand -hex 16)"
  # Getting Started's operator Secret: the operator account the group
  # manages MySQL with, and the root password the first boot sets.
  run_apply <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: $SMOKE_NAMESPACE
---
apiVersion: v1
kind: Secret
metadata:
  name: smoke-mysql-operator
  namespace: $SMOKE_NAMESPACE
type: Opaque
stringData:
  username: bloodraven
  password: $op
  MYSQL_ROOT_PASSWORD: $root
EOF
  if [[ -s "$CLOUD_SMOKE_STATE_DIR/backup-secret.yaml" ]]; then
    run kubectl apply -n "$SMOKE_NAMESPACE" -f "$CLOUD_SMOKE_STATE_DIR/backup-secret.yaml"
  fi
}

# run_apply applies a manifest from stdin, or prints what it would apply
# (Secrets redacted).
run_apply() {
  if is_dry_run; then
    printf '+ kubectl apply -f - <<EOF\n'
    sed -E 's/^(\s+(password|MYSQL_ROOT_PASSWORD|AWS_[A-Z_]+)): .*/\1: <redacted>/'
    printf 'EOF\n'
    return 0
  fi
  kubectl apply -f -
}

# id_assignment_block prints spec.idAssignment when set (OpenShift needs Platform).
id_assignment_block() {
  [[ -n "${CLOUD_SMOKE_ID_ASSIGNMENT:-}" ]] || return 0
  printf '  idAssignment: %s\n' "$CLOUD_SMOKE_ID_ASSIGNMENT"
}

# backup_block prints the group's spec.backup from what the platform script
# left: backup-profile.json is one BackupProfile.storage object. Without it
# the group has no profile and scenario 81 is skipped.
backup_block() {
  local f="$CLOUD_SMOKE_STATE_DIR/backup-profile.json"
  [[ -s "$f" ]] || return 0
  printf '  backup:\n    profiles:\n      - name: %s\n        storage: %s\n' \
    "$SMOKE_BACKUP_PROFILE" "$(jq -c . "$f")"
}

failovergroup_manifest() {
  local sc="$1"
  # shellcheck disable=SC1091
  source "$CLOUD_SMOKE_STATE_DIR/zones.env"
  # The timings are the playground's: short enough that the scenarios'
  # budgets hold (a 5m anti-flap cooldown would outlast scenario 01's
  # cleanup, and scenario 42 soaks for 3x maxLagSeconds). They are test
  # values, not production advice. loadBalancerIP is required on primary
  # candidates; nothing routes to it here (192.0.2.0/24 is TEST-NET-1).
  cat <<EOF
apiVersion: shipstream.io/v1beta1
kind: MysqlFailoverGroup
metadata:
  name: $SMOKE_GROUP
  namespace: $SMOKE_NAMESPACE
spec:
  credentials:
    operatorSecretName: smoke-mysql-operator
  pollInterval: 2s
  failureThreshold: 3
  recoveryThreshold: 2
  failoverCooldown: 60s
  updateStrategy:
    type: OrderedUpdate
  splitBrainPolicy:
    sitePriorities: [site-a, site-b]
  dns:
    hostname: smoke-db.example.com
    ttlSeconds: 30
  replication:
    maxLagSeconds: 30
    readOnlyMaxLagSeconds: 10
  sites:
    - name: site-a
      serverID: 101
      role: PrimaryCandidate
      zone: $ZONE_site_a
      taintNodeSelector:
        bloodraven.shipstream.io/failover-group.$SMOKE_GROUP: "true"
        bloodraven.shipstream.io/site.$SMOKE_GROUP: site-a
      loadBalancerIP: 192.0.2.10
      storage: {storageClassName: $sc, size: 10Gi}
      resources: &res
        requests: {cpu: 250m, memory: 768Mi}
        limits: {memory: 1536Mi}
    - name: site-b
      serverID: 102
      role: PrimaryCandidate
      zone: $ZONE_site_b
      taintNodeSelector:
        bloodraven.shipstream.io/failover-group.$SMOKE_GROUP: "true"
        bloodraven.shipstream.io/site.$SMOKE_GROUP: site-b
      loadBalancerIP: 192.0.2.20
      storage: {storageClassName: $sc, size: 10Gi}
      resources: *res
    - name: reader
      serverID: 103
      role: ReadOnly
      zone: $ZONE_reader
      storage: {storageClassName: $sc, size: 10Gi}
      resources: *res
EOF
  id_assignment_block
  backup_block
}

create_group() {
  local sc="$1"
  log "MysqlFailoverGroup $SMOKE_NAMESPACE/$SMOKE_GROUP on StorageClass $sc"
  failovergroup_manifest "$sc" >"$CLOUD_SMOKE_STATE_DIR/failovergroup.yaml"
  if is_dry_run; then
    printf '+ kubectl apply -f - <<EOF\n%s\nEOF\n' "$(cat "$CLOUD_SMOKE_STATE_DIR/failovergroup.yaml")"
  else
    kubectl apply -f "$CLOUD_SMOKE_STATE_DIR/failovergroup.yaml"
  fi
  # First boot pulls MySQL, provisions three cloud volumes and clones the
  # followers; on a cold cluster that takes several minutes.
  run kubectl -n "$SMOKE_NAMESPACE" wait "mysqlfailovergroup/$SMOKE_GROUP" --for=condition=Ready --timeout=20m
  wait_for 300 "an active site" active_site_set
}

active_site_set() {
  [[ -n "$(kubectl -n "$SMOKE_NAMESPACE" get mysqlfailovergroup "$SMOKE_GROUP" -o jsonpath='{.status.activeSite}')" ]]
}

main() {
  install_dnsendpoint_crd
  install_operator
  label_sites
  local sc
  sc="$(storage_class)"
  check_storage_class "$sc"
  create_secrets
  create_group "$sc"
  log "Installed Bloodraven $BLOODRAVEN_VERSION; group $SMOKE_NAMESPACE/$SMOKE_GROUP is Ready"
}

main "$@"
