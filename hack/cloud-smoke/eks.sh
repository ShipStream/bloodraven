#!/usr/bin/env bash
# Amazon EKS cluster for the smoke test: three spot nodes, one managed node
# group per availability zone, so every zone has exactly one node.
#
#   hack/cloud-smoke/eks.sh up|down|backup|reap
#
# CLOUD_SMOKE_ARCH=arm64 builds the Graviton variant (platform eks-arm64).
# Needs eksctl, aws and kubectl, and AWS credentials (the CI role); see
# hack/cloud-smoke/README.md and iam/aws/.
set -euo pipefail
# shellcheck source=hack/cloud-smoke/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# shellcheck source=hack/cloud-smoke/aws.sh
source "$CLOUD_SMOKE_DIR/aws.sh"

ARCH="${CLOUD_SMOKE_ARCH:-amd64}"
case "$ARCH" in
amd64)
  PLATFORM=eks
  INSTANCE_TYPES="${CLOUD_SMOKE_EKS_INSTANCE_TYPES:-m6i.large,m6a.large,m5.large,m7i.large}"
  ;;
arm64)
  PLATFORM=eks-arm64
  INSTANCE_TYPES="${CLOUD_SMOKE_EKS_INSTANCE_TYPES:-m7g.large,m6g.large,m8g.large}"
  ;;
*) die "CLOUD_SMOKE_ARCH must be amd64 or arm64, not $ARCH" ;;
esac
SPOT="${CLOUD_SMOKE_SPOT:-true}"

cluster() { cluster_name "$PLATFORM" 100; }

eksctl_config() {
  local name="$1" zones=("${@:2}") z i=0
  cat <<EOF
apiVersion: eksctl.io/v1alpha5
kind: ClusterConfig
metadata:
  name: $name
  region: $AWS_REGION
EOF
  [[ -n "${CLOUD_SMOKE_K8S_VERSION:-}" ]] && printf '  version: "%s"\n' "$CLOUD_SMOKE_K8S_VERSION"
  printf '  tags:\n'
  for kv in $(tags_kv "$PLATFORM"); do printf '    %s: "%s"\n' "${kv%%=*}" "${kv#*=}"; done
  cat <<EOF
availabilityZones: [$(
    IFS=,
    echo "${zones[*]}"
  )]
# Nodes get public addresses; a NAT gateway would only add cost.
vpc:
  nat:
    gateway: Disable
iam:
  withOIDC: true
addons:
  - name: vpc-cni
  - name: coredns
  - name: kube-proxy
  # EKS ships no CSI driver: the AWS EBS CSI driver is the cloud's block
  # storage, and what a production EKS install of Bloodraven runs on.
  - name: aws-ebs-csi-driver
    wellKnownPolicies:
      ebsCSIController: true
managedNodeGroups:
EOF
  for z in "${zones[@]}"; do
    cat <<EOF
  - name: ng-$i
    availabilityZones: [$z]
    instanceTypes: [$INSTANCE_TYPES]
    spot: $SPOT
    minSize: 1
    maxSize: 1
    desiredCapacity: 1
    volumeSize: 30
    privateNetworking: false
EOF
    i=$((i + 1))
  done
}

# storage_class creates gp3 on the EBS CSI driver and makes it the default:
# EKS (1.30 and later) has no default StorageClass. Its volumes carry the
# run's tags, so the reaper finds any the cluster deletion leaves behind.
storage_class() {
  local params="" n=1 kv
  for kv in $(tags_kv "$PLATFORM"); do
    params+="  tagSpecification_$n: \"$kv\""$'\n'
    n=$((n + 1))
  done
  local manifest
  manifest="$(
    cat <<EOF
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: gp3
  annotations:
    storageclass.kubernetes.io/is-default-class: "true"
provisioner: ebs.csi.aws.com
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
allowVolumeExpansion: true
parameters:
  type: gp3
$params
EOF
  )"
  if is_dry_run; then
    printf '+ kubectl apply -f - <<EOF\n%s\nEOF\n' "$manifest"
  else
    kubectl apply -f - <<<"$manifest"
    # The in-tree gp2 class, when present, must not be a second default.
    kubectl annotate storageclass gp2 storageclass.kubernetes.io/is-default-class- 2>/dev/null || true
  fi
}

up() {
  require_tools eksctl aws kubectl
  local name zones
  name="$(cluster)"
  mapfile -t zones < <(aws_zones)
  ((${#zones[@]} == 3)) || die "need 3 availability zones in $AWS_REGION, got: ${zones[*]}"
  eksctl_config "$name" "${zones[@]}" >"$CLOUD_SMOKE_STATE_DIR/eksctl.yaml"
  log "EKS cluster $name ($ARCH, spot=$SPOT) in ${zones[*]}"
  is_dry_run && cat "$CLOUD_SMOKE_STATE_DIR/eksctl.yaml"
  run eksctl create cluster -f "$CLOUD_SMOKE_STATE_DIR/eksctl.yaml" --kubeconfig "$KUBECONFIG"
  storage_class
}

exists() {
  local name="$1"
  aws eks describe-cluster --region "$AWS_REGION" --name "$name" >/dev/null 2>&1 && return 0
  # A create that failed half way leaves eksctl's CloudFormation stacks.
  [[ -n "$(aws cloudformation list-stacks --region "$AWS_REGION" \
    --stack-status-filter CREATE_COMPLETE CREATE_FAILED CREATE_IN_PROGRESS ROLLBACK_COMPLETE ROLLBACK_FAILED UPDATE_COMPLETE DELETE_FAILED \
    --query "StackSummaries[?starts_with(StackName, 'eksctl-$name-')].StackName" --output text)" ]]
}

delete_cluster() {
  local name="$1"
  if ! is_offline && ! exists "$name"; then
    log "EKS cluster $name does not exist"
    return 0
  fi
  run eksctl delete cluster --region "$AWS_REGION" --name "$name" --wait --force --disable-nodegroup-eviction
}

down() {
  require_tools eksctl aws
  delete_cluster "$(cluster)"
  aws_reap_volumes "$(run_tag_id)"
}

# reap deletes expired smoke clusters of any run, and their leftovers. A
# cluster qualifies only with the br-smoke- prefix, owner=bloodraven-ci and
# a created-at older than its ttl-hours tag. eksctl tags its CloudFormation
# stacks with the cluster's tags, so a create that died before the EKS
# cluster existed is found through its stack.
reap() {
  require_tools eksctl aws jq
  local stacks stack name owner created ttl
  declare -A seen=()
  stacks="$(aws cloudformation describe-stacks --region "$AWS_REGION" --output json | jq -r --arg p "eksctl-$CLOUD_SMOKE_PREFIX-" '
    .Stacks[] | select(.StackName | startswith($p)) | select(.StackName | endswith("-cluster"))
    | (.Tags // [] | from_entries) as $t
    | [.StackName, ($t.owner // ""), ($t["created-at"] // ""), ($t["ttl-hours"] // "")] | @tsv')"
  while IFS=$'\t' read -r stack owner created ttl; do
    [[ -n "$stack" ]] || continue
    name="${stack#eksctl-}"
    name="${name%-cluster}"
    [[ -z "${seen[$name]:-}" ]] || continue
    seen[$name]=1
    owned "$name" "$owner" || continue
    if expired "$created" "$ttl"; then
      log "reap: EKS cluster $name (stack $stack, created-at=$created ttl-hours=$ttl)"
      delete_cluster "$name" || warn "delete $name failed"
    fi
  done <<<"$stacks"
  aws_reap_volumes
}

backup() { aws_backup "$PLATFORM"; }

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
