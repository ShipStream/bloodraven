#!/usr/bin/env bash
# Google Kubernetes Engine cluster for the smoke test: a zonal cluster with
# one spot node in each of three zones of the region.
#
#   hack/cloud-smoke/gke.sh up|down|backup|reap
#
# Needs gcloud (with gke-gcloud-auth-plugin) and kubectl, credentials for
# CLOUD_SMOKE_GCP_PROJECT; see hack/cloud-smoke/README.md and iam/gcp/.
set -euo pipefail
# shellcheck source=hack/cloud-smoke/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

PLATFORM=gke
GCP_REGION="${CLOUD_SMOKE_GCP_REGION:-us-central1}"
MACHINE_TYPE="${CLOUD_SMOKE_GKE_MACHINE_TYPE:-e2-standard-2}"
SPOT="${CLOUD_SMOKE_SPOT:-true}"

# GKE cluster names are at most 40 characters.
cluster() { cluster_name "$PLATFORM" 40; }

gcp_zones() {
  if [[ -n "${CLOUD_SMOKE_GCP_ZONES:-}" ]]; then
    tr ' ' '\n' <<<"$CLOUD_SMOKE_GCP_ZONES"
    return
  fi
  if is_dry_run; then
    printf '%s\n' "$GCP_REGION-a" "$GCP_REGION-b" "$GCP_REGION-c"
    return
  fi
  gcloud compute zones list --project "$CLOUD_SMOKE_GCP_PROJECT" \
    --filter="region:$GCP_REGION AND status:UP" --format='value(name)' | sort | head -n 3
}

# storage_class is the default standard-rwo class (pd-balanced, CSI,
# WaitForFirstConsumer) plus the run's labels on every disk it creates:
# GKE leaves a PVC's disk behind when the cluster is deleted, and the
# labels are how the reaper finds such a disk without touching others.
storage_class() {
  local manifest
  manifest="$(
    cat <<EOF
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: smoke-rwo
provisioner: pd.csi.storage.gke.io
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
allowVolumeExpansion: true
parameters:
  type: pd-balanced
  labels: "$(tags_csv "$PLATFORM")"
EOF
  )"
  if is_dry_run; then
    printf '+ kubectl apply -f - <<EOF\n%s\nEOF\n' "$manifest"
  else
    kubectl apply -f - <<<"$manifest"
  fi
  printf 'smoke-rwo' >"$CLOUD_SMOKE_STATE_DIR/storage-class"
}

up() {
  require_tools gcloud kubectl
  require_env CLOUD_SMOKE_GCP_PROJECT
  local name zones spot=()
  name="$(cluster)"
  mapfile -t zones < <(gcp_zones)
  ((${#zones[@]} == 3)) || die "need 3 zones in $GCP_REGION, got: ${zones[*]}"
  [[ "$SPOT" == "true" ]] && spot=(--spot)
  log "GKE cluster $name in ${zones[*]} (spot=$SPOT)"
  local version=()
  [[ -n "${CLOUD_SMOKE_K8S_VERSION:-}" ]] && version=(--cluster-version "$CLOUD_SMOKE_K8S_VERSION")
  run gcloud container clusters create "$name" \
    --project "$CLOUD_SMOKE_GCP_PROJECT" \
    --zone "${zones[0]}" \
    --node-locations "$(
      IFS=,
      echo "${zones[*]}"
    )" \
    --num-nodes 1 \
    --machine-type "$MACHINE_TYPE" \
    --disk-size 30 \
    "${spot[@]}" \
    "${version[@]}" \
    --release-channel regular \
    --labels "$(tags_csv "$PLATFORM")" \
    --quiet
  run gcloud container clusters get-credentials "$name" --project "$CLOUD_SMOKE_GCP_PROJECT" --zone "${zones[0]}"
  printf '%s' "${zones[0]}" >"$CLOUD_SMOKE_STATE_DIR/gke-location"
  storage_class
}

# location finds the zone a cluster of this name lives in.
location() {
  gcloud container clusters list --project "$CLOUD_SMOKE_GCP_PROJECT" \
    --filter="name=$1" --format='value(location)' | head -n 1
}

delete_cluster() {
  local name="$1" loc="${2:-}"
  if is_offline; then
    run gcloud container clusters delete "$name" --project "$CLOUD_SMOKE_GCP_PROJECT" --zone "<location>" --quiet
    return 0
  fi
  [[ -n "$loc" ]] || loc="$(location "$name")"
  if [[ -z "$loc" ]]; then
    log "GKE cluster $name does not exist"
    return 0
  fi
  run gcloud container clusters delete "$name" --project "$CLOUD_SMOKE_GCP_PROJECT" --zone "$loc" --quiet
}

down() {
  require_tools gcloud
  require_env CLOUD_SMOKE_GCP_PROJECT
  delete_cluster "$(cluster)"
  reap_disks "run-id=$(label_safe "$CLOUD_SMOKE_RUN_ID-$CLOUD_SMOKE_RUN_ATTEMPT")"
}

# reap_disks [LABEL=VALUE]: delete unattached disks with the CI owner label
# (and the given label, for one run's teardown) that are past their TTL,
# or, for a run's own teardown, at once.
reap_disks() {
  local extra="${1:-}" filter disks name zone created ttl
  filter="labels.owner=$CLOUD_SMOKE_OWNER AND -users:*"
  [[ -n "$extra" ]] && filter+=" AND labels.${extra%%=*}=${extra#*=}"
  if is_offline; then
    run gcloud compute disks list --project "$CLOUD_SMOKE_GCP_PROJECT" --filter="$filter"
    return 0
  fi
  disks="$(gcloud compute disks list --project "$CLOUD_SMOKE_GCP_PROJECT" --filter="$filter" \
    --format='value(name,zone.basename(),labels.created-at,labels.ttl-hours)')"
  while read -r name zone created ttl; do
    [[ -n "$name" ]] || continue
    if [[ -n "$extra" ]] || expired "$created" "$ttl"; then
      log "delete disk $name ($zone, created-at=$created)"
      run gcloud compute disks delete "$name" --project "$CLOUD_SMOKE_GCP_PROJECT" --zone "$zone" --quiet || warn "delete disk $name failed"
    fi
  done <<<"$disks"
}

reap() {
  require_tools gcloud
  require_env CLOUD_SMOKE_GCP_PROJECT
  local rows name loc owner created ttl
  rows="$(gcloud container clusters list --project "$CLOUD_SMOKE_GCP_PROJECT" \
    --filter="resourceLabels.owner=$CLOUD_SMOKE_OWNER" \
    --format='value(name,location,resourceLabels.owner,resourceLabels.created-at,resourceLabels.ttl-hours)')"
  while read -r name loc owner created ttl; do
    [[ -n "$name" ]] || continue
    owned "$name" "$owner" || continue
    if expired "$created" "$ttl"; then
      log "reap: GKE cluster $name ($loc, created-at=$created ttl-hours=$ttl)"
      delete_cluster "$name" "$loc" || warn "delete $name failed"
    fi
  done <<<"$rows"
  reap_disks
}

# GCS backup storage is a separate change (the GCS and Azure Blob backends);
# until a release supports it, scenario 81 is skipped with this reason. Once
# it does, write the GCS profile here as aws_backup writes the S3 one.
backup() {
  rm -f "$CLOUD_SMOKE_STATE_DIR"/backup-*
  if backend_supported GCS; then
    printf 'Bloodraven %s supports GCS backup storage, but the smoke harness does not configure a GCS profile yet (hack/cloud-smoke/gke.sh backup)\n' \
      "$BLOODRAVEN_VERSION" >"$CLOUD_SMOKE_STATE_DIR/backup-skip-reason"
  else
    printf 'GCS backup storage is not yet supported by Bloodraven %s\n' "$BLOODRAVEN_VERSION" >"$CLOUD_SMOKE_STATE_DIR/backup-skip-reason"
  fi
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
