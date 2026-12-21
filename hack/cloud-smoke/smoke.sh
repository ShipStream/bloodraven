#!/usr/bin/env bash
# Managed-cloud smoke test of a published Bloodraven release.
#
#   BLOODRAVEN_VERSION=1.9.0-rc.1 hack/cloud-smoke/smoke.sh <platform> <command>
#
# Platforms: eks, eks-arm64, gke, aks, openshift (ROSA HCP), kind (local
# stand-in, no cloud). Commands:
#   up       create the cluster
#   install  install the release the production way and create the group
#   test     run the scenarios; JUnit, forensics and a summary land in
#            $CLOUD_SMOKE_STATE_DIR/results
#   collect  dump cluster diagnostics into the results
#   down     delete the group's namespace (so the cloud deletes its
#            volumes), then the cluster and everything created with it
#   all      up, install, test, collect; down always runs on exit (an EXIT
#            trap), unless CLOUD_SMOKE_KEEP=1
#
# CLOUD_SMOKE_DRY_RUN=1 prints every command instead of running it. See
# hack/cloud-smoke/README.md for credentials and variables.
set -euo pipefail
# shellcheck source=hack/cloud-smoke/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

PLATFORM="${1:-}"
COMMAND="${2:-}"
case "$PLATFORM" in
eks | gke | aks | openshift | kind) PLATFORM_SCRIPT=("$CLOUD_SMOKE_DIR/$PLATFORM.sh") ;;
eks-arm64) PLATFORM_SCRIPT=(env CLOUD_SMOKE_ARCH=arm64 "$CLOUD_SMOKE_DIR/eks.sh") ;;
*) die "usage: $0 eks|eks-arm64|gke|aks|openshift|kind up|install|test|collect|down|all" ;;
esac

init_run "$PLATFORM"
RESULTS_DIR="${CLOUD_SMOKE_RESULTS_DIR:-$CLOUD_SMOKE_STATE_DIR/results}"
mkdir -p "$RESULTS_DIR"

platform() { "${PLATFORM_SCRIPT[@]}" "$@"; }

storage_class_env() {
  local f="$CLOUD_SMOKE_STATE_DIR/storage-class"
  [[ -s "$f" ]] && CLOUD_SMOKE_STORAGE_CLASS="$(cat "$f")" && export CLOUD_SMOKE_STORAGE_CLASS
  return 0
}

cmd_up() { platform up; }

cmd_install() {
  platform backup
  storage_class_env
  if [[ "$PLATFORM" == "openshift" ]]; then
    # OpenShift's default restricted-v2 SCC rejects fixed UIDs/fsGroups; set
    # idAssignment: Platform for both the operator chart and the smoke group.
    CLOUD_SMOKE_HELM_VALUES="$CLOUD_SMOKE_DIR/values/openshift.yaml${CLOUD_SMOKE_HELM_VALUES:+:$CLOUD_SMOKE_HELM_VALUES}"
    CLOUD_SMOKE_ID_ASSIGNMENT="${CLOUD_SMOKE_ID_ASSIGNMENT:-Platform}"
    export CLOUD_SMOKE_HELM_VALUES CLOUD_SMOKE_ID_ASSIGNMENT
  fi
  "$CLOUD_SMOKE_DIR/install.sh"
}

# facts records what the run ran on, for the summary.
facts() {
  local nodes version
  if is_dry_run; then
    jq -n --arg p "$PLATFORM" --arg v "$BLOODRAVEN_VERSION" '{platform: $p, bloodravenVersion: $v}' >"$RESULTS_DIR/facts.json"
    return 0
  fi
  nodes="$(kubectl get nodes -o json)"
  version="$(kubectl version -o json | jq -r '.serverVersion.gitVersion')"
  jq -n --arg p "$PLATFORM" --arg v "$BLOODRAVEN_VERSION" --arg k "$version" --argjson n "$nodes" '{
    platform: $p,
    bloodravenVersion: $v,
    kubernetesVersion: $k,
    nodeArchitectures: ([$n.items[].status.nodeInfo.architecture] | unique),
    instanceTypes: ([$n.items[].metadata.labels["node.kubernetes.io/instance-type"] // empty] | unique),
    zones: ([$n.items[].metadata.labels["topology.kubernetes.io/zone"] // empty] | unique),
    osImages: ([$n.items[].status.nodeInfo.osImage] | unique),
    kubeletVersions: ([$n.items[].status.nodeInfo.kubeletVersion] | unique),
    containerRuntimes: ([$n.items[].status.nodeInfo.containerRuntimeVersion] | unique)
  }' >"$RESULTS_DIR/facts.json"
}

chaos_bin() {
  local bin="${CLOUD_SMOKE_CHAOS_BIN:-$REPO_ROOT/bin/playground-chaos}"
  if [[ ! -x "$bin" ]] && ! is_dry_run; then
    (cd "$REPO_ROOT" && go build -o "$bin" ./cmd/playground-chaos)
  fi
  printf '%s' "$bin"
}

cmd_test() {
  # Fresh backup credentials (a chained AWS session lasts an hour).
  platform backup
  if [[ -s "$CLOUD_SMOKE_STATE_DIR/backup-secret.yaml" ]]; then
    run kubectl apply -n "$SMOKE_NAMESPACE" -f "$CLOUD_SMOKE_STATE_DIR/backup-secret.yaml"
  fi
  facts
  local ctx bin rc=0
  ctx="$(kube_context)"
  bin="$(chaos_bin)"
  printf '%s\n' "$CLOUD_SMOKE_SCENARIOS" >"$RESULTS_DIR/planned.txt"
  # The runner refuses any context outside its playground allowlist; this
  # cluster exists for this run only.
  export BLOODRAVEN_PLAYGROUND_CONTEXTS="$ctx"
  export BLOODRAVEN_CHAOS_BACKUP_PROFILE="$SMOKE_BACKUP_PROFILE"
  BLOODRAVEN_CHAOS_BACKUP_SKIP_REASON="$(cat "$CLOUD_SMOKE_STATE_DIR/backup-skip-reason" 2>/dev/null || true)"
  export BLOODRAVEN_CHAOS_BACKUP_SKIP_REASON
  # --continue-on-failure: every scenario reports, and each one's cleanup
  # brings the group back before the next. --baseline-wait covers a group
  # that turned Ready moments ago.
  run "$bin" run-all \
    --context "$ctx" \
    --namespace "$SMOKE_NAMESPACE" --operator-namespace "$SMOKE_OPERATOR_NAMESPACE" --fg "$SMOKE_GROUP" \
    --scenarios "$CLOUD_SMOKE_SCENARIOS" \
    --continue-on-failure --baseline-wait 10m \
    --results-dir "$RESULTS_DIR/forensics" \
    --junit-out "$RESULTS_DIR/junit.xml" || rc=$?
  python3 "$REPO_ROOT/.github/scripts/cloud-smoke-report.py" platform "$RESULTS_DIR" "$RESULTS_DIR/planned.txt" >"$RESULTS_DIR/summary.md" || true
  cat "$RESULTS_DIR/summary.md"
  [[ -n "${GITHUB_STEP_SUMMARY:-}" ]] && cat "$RESULTS_DIR/summary.md" >>"$GITHUB_STEP_SUMMARY"
  return "$rc"
}

# collect is best effort: it runs after a failure, when anything may be off.
cmd_collect() {
  local d="$RESULTS_DIR/diagnostics"
  mkdir -p "$d"
  is_dry_run && {
    log "would collect diagnostics into $d"
    return 0
  }
  kubectl get nodes -o wide >"$d/nodes.txt" 2>&1 || true
  kubectl describe nodes >"$d/nodes-describe.txt" 2>&1 || true
  kubectl get pods,pvc,pv,events -A -o wide >"$d/cluster.txt" 2>&1 || true
  local ns
  for ns in "$SMOKE_NAMESPACE" "$SMOKE_OPERATOR_NAMESPACE"; do
    kubectl -n "$ns" get all,pvc,events -o yaml >"$d/$ns.yaml" 2>&1 || true
    kubectl -n "$ns" describe pods >"$d/$ns-pods-describe.txt" 2>&1 || true
    local p
    for p in $(kubectl -n "$ns" get pods -o name 2>/dev/null); do
      kubectl -n "$ns" logs "$p" --all-containers --prefix --tail=5000 >"$d/$ns-${p#pod/}.log" 2>&1 || true
      kubectl -n "$ns" logs "$p" --all-containers --prefix --previous --tail=2000 >"$d/$ns-${p#pod/}.previous.log" 2>/dev/null || true
    done
  done
  kubectl -n "$SMOKE_NAMESPACE" get mysqlfailovergroup "$SMOKE_GROUP" -o yaml >"$d/failovergroup.yaml" 2>&1 || true
}

cmd_down() {
  # Deleting the namespace first deletes the PVCs, so the CSI driver
  # deletes their disks; a cluster deletion alone leaves them on some
  # clouds. Bounded: a cluster that no longer answers must not stop the
  # teardown.
  if ! is_dry_run && [[ -s "$KUBECONFIG" ]] && timeout 30 kubectl get namespace "$SMOKE_NAMESPACE" >/dev/null 2>&1; then
    timeout 600 kubectl delete namespace "$SMOKE_NAMESPACE" --wait=true || warn "namespace $SMOKE_NAMESPACE did not go away; the platform teardown deletes what is left"
  elif is_dry_run; then
    run kubectl delete namespace "$SMOKE_NAMESPACE" --wait=true
  fi
  platform down
}

cmd_all() {
  if [[ "${CLOUD_SMOKE_KEEP:-0}" != "1" ]]; then
    trap 'rc=$?; trap - EXIT; log "teardown"; cmd_down || warn "teardown failed; the reaper deletes what is left"; exit $rc' EXIT
  fi
  cmd_up
  cmd_install || {
    cmd_collect
    return 1
  }
  local rc=0
  cmd_test || rc=$?
  ((rc == 0)) || cmd_collect
  return "$rc"
}

case "$COMMAND" in
up | install | test | collect | down | all) "cmd_$COMMAND" ;;
*) die "usage: $0 <platform> up|install|test|collect|down|all" ;;
esac
