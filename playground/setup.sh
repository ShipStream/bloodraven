#!/usr/bin/env bash
# Bloodraven Playground — deploys external-dns (dry-run), the Bloodraven
# operator, a MysqlFailoverGroup, a counter app, and a real-time dashboard
# into an existing Kubernetes cluster.
#
# Usage: ./playground/setup.sh
#
# Prerequisites:
#   - kubectl pointing at a cluster with at least 3 worker nodes
#   - helm
#   - docker or podman (docker preferred — k3d's podman support is
#     experimental, and the image-load path is faster on docker).
#     Set BLOODRAVEN_CONTAINER_RUNTIME=podman to force podman if both
#     are installed.
#     Set BLOODRAVEN_SETUP_TLS=1 to configure MySQL and the keyring
#     escrow listener with TLS before the failover group is created.
#     Set SKIP_IMAGE_BUILD=1 to use images built beforehand, and
#     SKIP_IMAGE_LOAD=1 when they are already in the cluster's nodes.
#     Images are loaded into the cluster of the current kubectl context
#     (k3d-<name> or kind-<name>), so other clusters on the host are left
#     alone.
#     Set BLOODRAVEN_SETUP_TOPOLOGY=3site to create the group from
#     manifests/failovergroup-3site.yaml (iad, pdx, fra) instead of
#     manifests/failovergroup.yaml (iad, pdx, reader). Sites cannot be
#     removed, so switching topology needs ./playground/teardown.sh first.
#     To install another operator release than the checkout (the upgrade
#     E2E, ./playground/upgrade-e2e.sh, installs the previous one):
#       BLOODRAVEN_SETUP_CHART_DIR                  chart directory (CRDs included)
#       BLOODRAVEN_SETUP_OPERATOR_IMAGE_REPOSITORY  BLOODRAVEN_SETUP_OPERATOR_IMAGE_TAG
#       BLOODRAVEN_SETUP_OPERATOR_PULL_POLICY       (default Never: the image is loaded)
#       BLOODRAVEN_SETUP_SIDECAR_IMAGE_REPOSITORY   BLOODRAVEN_SETUP_SIDECAR_IMAGE_TAG
#       BLOODRAVEN_SETUP_FAILOVERGROUP_MANIFEST     manifest of the playground
#                                                   group to apply instead of
#                                                   the topology's own
#       BLOODRAVEN_SETUP_API_VERSION                version of shipstream.io the
#                                                   group is created at (default
#                                                   v1beta1; a release before
#                                                   v1.8.0 serves v1alpha1 only)
#
# Cluster setup (do once, before running this script):
#
#   k3d:
#     k3d cluster create bloodraven --agents 3
#
#   minikube:
#     minikube start --nodes=4 --cpus=2 --memory=2048 --driver=docker
#
#   kind:
#     cat <<EOF | kind create cluster --config=-
#     kind: Cluster
#     apiVersion: kind.x-k8s.io/v1alpha4
#     nodes:
#       - role: control-plane
#       - role: worker
#       - role: worker
#       - role: worker
#     EOF
#
# Image loading (after building images, before running this script):
#   The script builds images locally. You must load them into your cluster:
#
#   k3d:   k3d image import bloodraven:playground bloodraven-sidecar:playground \
#            bloodraven-counter:playground bloodraven-dashboard:playground -c bloodraven
#   minikube: eval $(minikube docker-env) before running this script (images build directly)
#   kind:  kind load docker-image bloodraven:playground bloodraven-sidecar:playground \
#            bloodraven-counter:playground bloodraven-dashboard:playground
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
NAMESPACE="bloodraven-playground"
case "${BLOODRAVEN_SETUP_TOPOLOGY:-default}" in
  default)
    FAILOVERGROUP_MANIFEST="$SCRIPT_DIR/manifests/failovergroup.yaml"
    SITE_NAMES=(iad pdx reader)
    SITE_ZONES=(zone-iad zone-pdx zone-reader)
    ;;
  3site)
    FAILOVERGROUP_MANIFEST="$SCRIPT_DIR/manifests/failovergroup-3site.yaml"
    SITE_NAMES=(iad pdx fra)
    SITE_ZONES=(zone-iad zone-pdx zone-fra)
    ;;
  *)
    echo "BLOODRAVEN_SETUP_TOPOLOGY must be default or 3site, got '${BLOODRAVEN_SETUP_TOPOLOGY}'" >&2
    exit 1
    ;;
esac
EXPECTED_SITE_COUNT=${#SITE_NAMES[@]}
# BLOODRAVEN_SETUP_FAILOVERGROUP_MANIFEST replaces the group's manifest with
# one of the same name, namespace and sites: the v1.6.0 migration test
# creates the group with spec.initFromBackup, which is fixed at creation.
FAILOVERGROUP_MANIFEST="${BLOODRAVEN_SETUP_FAILOVERGROUP_MANIFEST:-$FAILOVERGROUP_MANIFEST}"
[[ -f "$FAILOVERGROUP_MANIFEST" ]] || { echo "group manifest $FAILOVERGROUP_MANIFEST not found" >&2; exit 1; }

info()  { echo -e "\033[1;34m==>\033[0m $*"; }
ok()    { echo -e "\033[1;32m OK\033[0m $*"; }
warn()  { echo -e "\033[1;33m!!\033[0m $*"; }
fail()  { echo -e "\033[1;31mERR\033[0m $*" >&2; exit 1; }

# ── Pre-flight checks ──────────────────────────────────────────────────────
for cmd in kubectl helm; do
  command -v "$cmd" >/dev/null || fail "$cmd is required but not found"
done

# Refuse to run outside a known-local cluster context (AUDIT M7).
# shellcheck source=playground/_guard.sh
source "$SCRIPT_DIR/_guard.sh"
require_playground_context

HELM_INSTALL_CRDS=false
case "${BLOODRAVEN_SETUP_HELM_INSTALL_CRDS:-}" in
  1|true|TRUE|yes|YES) HELM_INSTALL_CRDS=true ;;
esac

SETUP_TLS=false
case "${BLOODRAVEN_SETUP_TLS:-}" in
  1|true|TRUE|yes|YES) SETUP_TLS=true ;;
esac
SETUP_DEPLOY_API=false
case "${BLOODRAVEN_SETUP_DEPLOY_API:-1}" in
  1|true|TRUE|yes|YES) SETUP_DEPLOY_API=true ;;
esac
ESCROW_TLS_HELM_ARGS=()
if [[ "$SETUP_TLS" == "true" || "$SETUP_DEPLOY_API" == "true" ]]; then
  ESCROW_TLS_HELM_ARGS=(
    --set auxiliary.escrowTLS.enabled=true
    --set auxiliary.escrowTLS.existingSecret=bloodraven-escrow-tls
  )
fi
ESCROW_TLS_HELM_ARGS+=(--set auxiliary.deployAPI.enabled="$SETUP_DEPLOY_API")
# The deployment API serves leader-owned lease state, so the chart refuses
# deployAPI without leader election. The playground runs one replica; leader
# election is harmless there and required whenever the API is on.
LEADER_ELECTION_ENABLED=false
if [[ "$SETUP_DEPLOY_API" == "true" ]]; then
  LEADER_ELECTION_ENABLED=true
fi
if [[ "$HELM_INSTALL_CRDS" == "true" ]] && helm status bloodraven -n "$NAMESPACE" >/dev/null 2>&1; then
  fail "BLOODRAVEN_SETUP_HELM_INSTALL_CRDS=1 requires a fresh Helm release. Helm installs CRDs from charts/bloodraven/crds only on first install and will not upgrade or repair them on helm upgrade; unset BLOODRAVEN_SETUP_HELM_INSTALL_CRDS to apply CRDs explicitly before upgrading."
fi

# Prefer docker over podman. k3d's podman support is experimental and the
# tar-archive image-load path is slower than docker's native import.
# Override with BLOODRAVEN_CONTAINER_RUNTIME=podman if you actually want
# podman (e.g. on a rootless setup with no docker installed).
if [[ -n "${BLOODRAVEN_CONTAINER_RUNTIME:-}" ]]; then
  RUNTIME="$BLOODRAVEN_CONTAINER_RUNTIME"
  command -v "$RUNTIME" >/dev/null 2>&1 || fail "BLOODRAVEN_CONTAINER_RUNTIME=$RUNTIME but '$RUNTIME' is not on PATH"
elif command -v docker >/dev/null 2>&1; then
  RUNTIME=docker
elif command -v podman >/dev/null 2>&1; then
  RUNTIME=podman
else
  fail "Neither docker nor podman found"
fi
info "Using container runtime: $RUNTIME"

# Podman stores images with a localhost/ prefix that persists through k3d import.
# All image references must include this prefix when podman is the runtime.
IMG_PREFIX=""
if [[ "$RUNTIME" == "podman" ]]; then
  IMG_PREFIX="localhost/"
fi

# The operator release to install: the checkout's chart and the images built
# from it, unless overridden (see the header).
CHART_DIR="${BLOODRAVEN_SETUP_CHART_DIR:-$PROJECT_ROOT/charts/bloodraven}"
[[ -f "$CHART_DIR/Chart.yaml" ]] || fail "BLOODRAVEN_SETUP_CHART_DIR=$CHART_DIR is not a chart directory"
OPERATOR_IMAGE_REPOSITORY="${BLOODRAVEN_SETUP_OPERATOR_IMAGE_REPOSITORY:-${IMG_PREFIX}bloodraven}"
OPERATOR_IMAGE_TAG="${BLOODRAVEN_SETUP_OPERATOR_IMAGE_TAG:-playground}"
OPERATOR_PULL_POLICY="${BLOODRAVEN_SETUP_OPERATOR_PULL_POLICY:-Never}"
SIDECAR_IMAGE_REPOSITORY="${BLOODRAVEN_SETUP_SIDECAR_IMAGE_REPOSITORY:-${IMG_PREFIX}bloodraven-sidecar}"
SIDECAR_IMAGE_TAG="${BLOODRAVEN_SETUP_SIDECAR_IMAGE_TAG:-playground}"
SETUP_API_VERSION="${BLOODRAVEN_SETUP_API_VERSION:-v1beta1}"
case "$SETUP_API_VERSION" in
  v1beta1|v1alpha1) ;;
  *) fail "BLOODRAVEN_SETUP_API_VERSION must be v1beta1 or v1alpha1, got '$SETUP_API_VERSION'" ;;
esac

kubectl cluster-info >/dev/null 2>&1 || fail "No Kubernetes cluster reachable. Set up a cluster first (see script header)."

# ── 1. Verify at least 3 worker nodes ────────────────────────────────────
mapfile -t NODES < <(kubectl get nodes --no-headers -o custom-columns=NAME:.metadata.name)
WORKERS=()
for n in "${NODES[@]}"; do
  labels=$(kubectl get node "$n" --show-labels --no-headers 2>/dev/null || true)
  unschedulable=$(kubectl get node "$n" -o jsonpath='{.spec.unschedulable}' 2>/dev/null || true)
  if [[ "$unschedulable" != "true" && "$labels" != *"node-role.kubernetes.io/control-plane"* && "$labels" != *"node-role.kubernetes.io/master"* ]]; then
    WORKERS+=("$n")
  fi
done
if [[ ${#WORKERS[@]} -lt "$EXPECTED_SITE_COUNT" ]]; then
  fail "Need at least $EXPECTED_SITE_COUNT worker nodes, got ${#WORKERS[@]}. See script header for cluster setup."
fi
ok "Cluster reachable with ${#WORKERS[@]} worker nodes"

# A topology switch over an existing group is refused before anything is
# changed (node labels included): sites cannot be removed or renamed, and
# relabeling a worker first would leave the existing site's zone with no node.
EXISTING_SITES=$(kubectl -n "$NAMESPACE" get mysqlfailovergroup playground -o jsonpath='{.spec.sites[*].name}' 2>/dev/null || true)
if [[ -n "$EXISTING_SITES" ]]; then
  existing_sorted=$(tr ' ' '\n' <<<"$EXISTING_SITES" | sort | xargs)
  wanted_sorted=$(printf '%s\n' "${SITE_NAMES[@]}" | sort | xargs)
  if [[ "$existing_sorted" != "$wanted_sorted" ]]; then
    fail "MysqlFailoverGroup playground has sites '$EXISTING_SITES', not '${SITE_NAMES[*]}'. Sites cannot be removed or renamed: run ./playground/teardown.sh, then this script again (BLOODRAVEN_SETUP_TOPOLOGY selects the topology)."
  fi
fi

# ── 2. Label nodes to simulate sites ────────────────────────────────────
info "Labeling nodes as site zones..."
for i in "${!SITE_NAMES[@]}"; do
  kubectl label node "${WORKERS[$i]}" "topology.kubernetes.io/zone=${SITE_ZONES[$i]}" --overwrite
  kubectl label node "${WORKERS[$i]}" bloodraven.shipstream.io/failover-group.playground=true --overwrite
  kubectl label node "${WORKERS[$i]}" "bloodraven.shipstream.io/site.playground=${SITE_NAMES[$i]}" --overwrite
done
ok "Nodes labeled: ${WORKERS[0]}=${SITE_NAMES[0]}, ${WORKERS[1]}=${SITE_NAMES[1]}, ${WORKERS[2]}=${SITE_NAMES[2]}"

# ── 3. Build images ──────────────────────────────────────────────────────
if [[ -n "${SKIP_IMAGE_BUILD:-}" ]]; then
  info "SKIP_IMAGE_BUILD is set — skipping image builds (CI mode: images pre-built or pre-loaded)"
else
  info "Building operator and sidecar images..."
  $RUNTIME build --target bloodraven -t bloodraven:playground "$PROJECT_ROOT"
  $RUNTIME build --target sidecar -t bloodraven-sidecar:playground "$PROJECT_ROOT"

  info "Building counter-app image..."
  $RUNTIME build -t bloodraven-counter:playground "$SCRIPT_DIR/counter-app"

  info "Building dashboard image..."
  $RUNTIME build -t bloodraven-dashboard:playground "$SCRIPT_DIR/dashboard"

  info "Building dns-webhook image..."
  $RUNTIME build -t bloodraven-dns-webhook:playground "$SCRIPT_DIR/dns-webhook"
  ok "All images built"
fi

# ── 4. Auto-detect cluster tool and load images ──────────────────────────
IMAGES=(bloodraven:playground bloodraven-sidecar:playground bloodraven-counter:playground bloodraven-dashboard:playground bloodraven-dns-webhook:playground)

# A second tag of the same sidecar build. To the operator it is another
# default sidecar image, which is what a new release ships: scenario
# 73-paced-rollout-bad-build-halt switches the operator to it to roll the
# groups without a second build. Tagged here also when the build was
# skipped, from the image the caller built or loaded.
if $RUNTIME image inspect bloodraven-sidecar:playground >/dev/null 2>&1; then
  $RUNTIME tag bloodraven-sidecar:playground bloodraven-sidecar:playground-next
  IMAGES+=(bloodraven-sidecar:playground-next)
else
  warn "bloodraven-sidecar:playground is not in the local $RUNTIME image store; bloodraven-sidecar:playground-next is not tagged or loaded (scenario 73 needs it)"
fi

podman_save() {
  TARFILE=$(mktemp "${TMPDIR:-/tmp}/bloodraven-images-XXXXXX.tar")
  trap 'rm -f "$TARFILE"' EXIT
  info "Saving ${#IMAGES[@]} image(s) to tar archive..."
  podman save --multi-image-archive -o "$TARFILE" "${IMAGES[@]}"
}

load_k3d() {
  info "Loading images into k3d cluster '$1'..."
  # --mode direct forces k3d to replace images in each node's
  # containerd. The default ("auto") can no-op when an image with the
  # same tag already exists, leaving the cluster running stale code
  # with no warning.
  if [[ "$RUNTIME" == "podman" ]]; then
    podman_save
    k3d image import --mode direct "$TARFILE" -c "$1"
  else
    k3d image import --mode direct "${IMAGES[@]}" -c "$1"
  fi
  ok "Images loaded (k3d)"
}

load_kind() {
  info "Loading images into kind cluster '$1'..."
  if [[ "$RUNTIME" == "podman" ]]; then
    podman_save
    kind load image-archive "$TARFILE" --name "$1"
  else
    for img in "${IMAGES[@]}"; do
      kind load docker-image "$img" --name "$1"
    done
  fi
  ok "Images loaded (kind)"
}

# The current kubectl context decides where images go (k3d contexts are
# named "k3d-<cluster>", kind contexts "kind-<cluster>"), so a host with
# several clusters, of one tool or of both, never loads images into a
# cluster other than the one this script deploys to. Only a context that
# names neither falls back to detecting an installed tool.
CURRENT_CTX=$(kubectl config current-context 2>/dev/null || echo "")
if [[ -n "${SKIP_IMAGE_LOAD:-}" ]]; then
  info "SKIP_IMAGE_LOAD is set — skipping image loading (images already in the cluster's nodes)"
elif [[ "$CURRENT_CTX" == k3d-* ]]; then
  K3D_CLUSTER="${CURRENT_CTX#k3d-}"
  if ! k3d cluster list --no-headers 2>/dev/null | awk '{print $1}' | grep -qx "$K3D_CLUSTER"; then
    fail "kubectl context '$CURRENT_CTX' names k3d cluster '$K3D_CLUSTER', which k3d does not list"
  fi
  load_k3d "$K3D_CLUSTER"
elif [[ "$CURRENT_CTX" == kind-* ]]; then
  KIND_CLUSTER="${CURRENT_CTX#kind-}"
  if ! kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER"; then
    fail "kubectl context '$CURRENT_CTX' names kind cluster '$KIND_CLUSTER', which kind does not list"
  fi
  load_kind "$KIND_CLUSTER"
elif [[ "$CURRENT_CTX" == minikube* ]]; then
  if ! command -v minikube >/dev/null 2>&1 || ! minikube status >/dev/null 2>&1; then
    fail "kubectl context '$CURRENT_CTX' is a minikube context, but minikube is not running"
  fi
  info "Minikube detected — images should already be built in minikube's docker."
  info "If not, run: eval \$(minikube docker-env) and re-run this script."
elif command -v k3d >/dev/null 2>&1 && [[ "$(k3d cluster list --no-headers 2>/dev/null | wc -l)" -eq 1 ]]; then
  load_k3d "$(k3d cluster list --no-headers 2>/dev/null | awk 'NR==1 {print $1}')"
elif command -v kind >/dev/null 2>&1 && [[ "$(kind get clusters 2>/dev/null | wc -l)" -eq 1 ]]; then
  load_kind "$(kind get clusters 2>/dev/null)"
else
  warn "Could not tell which cluster the context '$CURRENT_CTX' belongs to. Make sure images are available in your cluster."
  warn "See script header for image loading instructions."
fi

# ── 5. Install DNSEndpoint CRD (required by external-dns and Bloodraven) ─
info "Installing DNSEndpoint CRD..."
kubectl apply -f https://raw.githubusercontent.com/kubernetes-sigs/external-dns/v0.15.1/docs/contributing/crd-source/crd-manifest.yaml 2>/dev/null || \
  kubectl apply -f - <<'EOF'
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: dnsendpoints.externaldns.k8s.io
spec:
  group: externaldns.k8s.io
  versions:
    - name: v1alpha1
      served: true
      storage: true
      schema:
        openAPIV3Schema:
          type: object
          properties:
            spec:
              type: object
              properties:
                endpoints:
                  type: array
                  items:
                    type: object
                    properties:
                      dnsName:
                        type: string
                      recordType:
                        type: string
                      targets:
                        type: array
                        items:
                          type: string
                      recordTTL:
                        type: integer
            status:
              type: object
              properties:
                observedGeneration:
                  type: integer
      subresources:
        status: {}
  scope: Namespaced
  names:
    plural: dnsendpoints
    singular: dnsendpoint
    kind: DNSEndpoint
EOF
ok "DNSEndpoint CRD installed"

# ── 6. Install Bloodraven CRDs ───────────────────────────────────────────
if [[ "$HELM_INSTALL_CRDS" == "true" ]]; then
  info "Skipping manual Bloodraven CRD install; fresh Helm install will install chart CRDs from $CHART_DIR/crds"
else
  info "Installing Bloodraven CRDs..."
  kubectl apply --server-side --force-conflicts -f "$CHART_DIR/crds/"
  ok "Bloodraven CRDs installed"
fi

# ── 7. Create namespace and deploy manifests ─────────────────────────────
info "Creating namespace and deploying manifests..."
kubectl apply -f "$SCRIPT_DIR/manifests/namespace.yaml"
kubectl apply -f "$SCRIPT_DIR/manifests/mysql-secret.yaml"
if [[ "$SETUP_TLS" == "true" || "$SETUP_DEPLOY_API" == "true" ]]; then
  info "Preparing TLS before the operator and failover group are created..."
  "$SCRIPT_DIR/enable-encryption.sh" --prepare-tls
fi

# Auto-detect the cluster's default StorageClass provisioner and patch the
# playground StorageClass to use it, so it works on k3d, kind, and minikube.
DEFAULT_PROVISIONER=$(kubectl get storageclass -o jsonpath='{.items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")].provisioner}' 2>/dev/null | awk '{print $1}')
if [[ -n "$DEFAULT_PROVISIONER" ]]; then
  info "Detected default StorageClass provisioner: $DEFAULT_PROVISIONER"
  sed "s|provisioner: .*|provisioner: $DEFAULT_PROVISIONER|" "$SCRIPT_DIR/manifests/storageclass.yaml" | kubectl apply -f -
else
  warn "No default StorageClass found — applying storageclass.yaml as-is (rancher.io/local-path)"
  kubectl apply -f "$SCRIPT_DIR/manifests/storageclass.yaml"
fi

# The local-path provisioner (k3d, kind, minikube's storage-provisioner-rancher
# addon) creates and deletes each volume's directory with a helper pod pinned
# to the volume's node. The operator taints the nodes of read-only sites
# (<namespace>.db-readonly.bloodraven.shipstream.io/<group>:NoExecute), so a
# helper pod that does not tolerate it is evicted and a claim that binds after
# the taint stays Pending (#294). The key names the group, and scenarios create
# other groups, so the helper pod tolerates every taint: it is already pinned
# to its node and lives seconds. This changes the cluster's provisioner for
# every claim, not only the playground's, and teardown.sh leaves it so.
#
# The provisioner reads helperPod.yaml when it starts. The provisioner's pod
# template carries the SHA-256 of the template it was started with
# (playground.bloodraven.shipstream.io/helper-pod-sha256); when that differs
# from the ConfigMap's, setting it rolls the provisioner. A run interrupted
# between the ConfigMap change and the roll therefore still rolls it next time.
# cmd/playground-chaos reset does the same (internal/playground/kube/localpath.go).
LOCAL_PATH_DIGEST_ANNOTATION="playground.bloodraven.shipstream.io/helper-pod-sha256"
sha256_hex() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum | cut -d' ' -f1
  else
    shasum -a 256 | cut -d' ' -f1
  fi
}
tolerate_taints_in_local_path_helper() {
  local ns="$1" deployment current normalized patched tmp digest running
  deployment=$(kubectl -n "$ns" get deployment local-path-provisioner --ignore-not-found -o name)
  if [[ -z "$deployment" ]]; then
    warn "local-path-config in $ns has no local-path-provisioner beside it; not changing it"
    return 0
  fi
  current=$(kubectl -n "$ns" get configmap local-path-config -o go-template='{{index .data "helperPod.yaml"}}')
  if [[ -z "$current" || "$current" == "<no value>" ]]; then
    warn "local-path-config in $ns has no helperPod.yaml; not changing it"
    return 0
  fi
  tmp=$(mktemp)
  printf '%s\n' "$current" >"$tmp"
  normalized=$(kubectl patch --local -f "$tmp" --type=merge -p '{}' -o yaml)
  patched=$(kubectl patch --local -f "$tmp" --type=merge \
    -p '{"spec":{"tolerations":[{"operator":"Exists"}]}}' -o yaml)
  if [[ "$patched" != "$normalized" ]]; then
    printf '%s\n' "$patched" >"$tmp"
    kubectl -n "$ns" patch configmap local-path-config --type=merge -p "{\"data\":$(
      kubectl create configmap local-path-config --from-file=helperPod.yaml="$tmp" --dry-run=client -o jsonpath='{.data}'
    )}"
  fi
  rm -f "$tmp"
  digest=$(kubectl -n "$ns" get configmap local-path-config -o go-template='{{index .data "helperPod.yaml"}}' | sha256_hex)
  running=$(kubectl -n "$ns" get deployment local-path-provisioner \
    -o jsonpath="{.spec.template.metadata.annotations.${LOCAL_PATH_DIGEST_ANNOTATION//./\\.}}")
  if [[ "$running" != "$digest" ]]; then
    info "Restarting local-path-provisioner in $ns to load its helper pod template"
    kubectl -n "$ns" patch deployment local-path-provisioner --type=strategic \
      -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"$LOCAL_PATH_DIGEST_ANNOTATION\":\"$digest\"}}}}}"
  fi
  kubectl -n "$ns" rollout status deployment/local-path-provisioner --timeout=120s
  ok "local-path helper pod in $ns tolerates every taint"
}
# Listed on its own line, so that a failed list stops setup (set -e does not
# apply to a command substitution in a for loop's word list).
LOCAL_PATH_NAMESPACES=$(kubectl get configmap -A --field-selector metadata.name=local-path-config \
  -o jsonpath='{range .items[*]}{.metadata.namespace}{"\n"}{end}')
for ns in $LOCAL_PATH_NAMESPACES; do
  tolerate_taints_in_local_path_helper "$ns"
done
sed "s|image: bloodraven-dns-webhook|image: ${IMG_PREFIX}bloodraven-dns-webhook|" \
  "$SCRIPT_DIR/manifests/external-dns.yaml" | kubectl apply -f -
kubectl apply -f "$SCRIPT_DIR/manifests/dashboard-rbac.yaml"

info "Deploying RustFS S3-compatible snapshot target for Dragonfly..."
kubectl apply -f "$SCRIPT_DIR/manifests/rustfs.yaml"
kubectl -n "$NAMESPACE" rollout status deployment/rustfs --timeout=180s
ok "RustFS ready (scenario 29 creates the dragonfly bucket on demand)"

# ── 8. Deploy the operator via Helm ──────────────────────────────────────
info "Deploying Bloodraven operator via Helm (chart $CHART_DIR, image $OPERATOR_IMAGE_REPOSITORY:$OPERATOR_IMAGE_TAG, sidecar $SIDECAR_IMAGE_REPOSITORY:$SIDECAR_IMAGE_TAG)..."
helm upgrade --install bloodraven "$CHART_DIR" \
  --namespace "$NAMESPACE" \
  --set image.repository="$OPERATOR_IMAGE_REPOSITORY" \
  --set image.tag="$OPERATOR_IMAGE_TAG" \
  --set image.pullPolicy="$OPERATOR_PULL_POLICY" \
  --set sidecar.image.repository="$SIDECAR_IMAGE_REPOSITORY" \
  --set sidecar.image.tag="$SIDECAR_IMAGE_TAG" \
  --set auxiliary.service.enabled=true \
  --set 'nodeSelector=null' \
  --set 'tolerations[0].key=node.kubernetes.io/disk-pressure' \
  --set 'tolerations[0].operator=Exists' \
  --set 'tolerations[0].effect=NoSchedule' \
  --set 'tolerations[1].key=bloodraven-playground.db-readonly.bloodraven.shipstream.io/playground' \
  --set 'tolerations[1].operator=Exists' \
  --set 'tolerations[1].effect=NoExecute' \
  --set leaderElection.enabled="$LEADER_ELECTION_ENABLED" \
  --set telemetry.enabled=false \
  "${ESCROW_TLS_HELM_ARGS[@]}" \
  --timeout=180s
# Don't use --wait; the operator may take a moment to pass readiness after
# leader election / first reconcile. We wait for it explicitly below.
info "Waiting for operator deployment to roll out..."
kubectl -n "$NAMESPACE" rollout status deployment/bloodraven --timeout=180s
ok "Operator deployed"

# MySQL TLS must be present on the first observed generation. Adding it
# later would make old pods and freshly rendered configuration disagree
# about their connection contract during an ordered rollout.
info "Creating MysqlFailoverGroup CR (shipstream.io/$SETUP_API_VERSION)..."
# The manifests are written at v1beta1. The two served versions have one
# schema, so only the apiVersion line differs for a release that serves
# v1alpha1 alone.
failovergroup_manifest() {
  sed "s|^apiVersion: shipstream.io/v1beta1\$|apiVersion: shipstream.io/$SETUP_API_VERSION|" "$FAILOVERGROUP_MANIFEST"
}
if [[ "$SETUP_TLS" == "true" ]]; then
  {
    while IFS= read -r line; do
      printf '%s\n' "$line"
      if [[ "$line" == "    operatorSecretName: mysql-credentials" ]]; then
        printf '  tls:\n    secretName: mysql-playground-tls\n'
      fi
    done < <(failovergroup_manifest)
  } | kubectl apply -f -
else
  failovergroup_manifest | kubectl apply -f -
fi

info "Seeding DNSEndpoint CR (so external-dns chain works immediately)..."
kubectl apply -f "$SCRIPT_DIR/manifests/dnsendpoint-seed.yaml"

# ── 10. Deploy counter app and dashboard ─────────────────────────────────
info "Deploying counter app and dashboard..."
sed "s|image: bloodraven-counter|image: ${IMG_PREFIX}bloodraven-counter|" \
  "$SCRIPT_DIR/manifests/counter-app.yaml" | kubectl apply -f -
sed "s|image: bloodraven-dashboard|image: ${IMG_PREFIX}bloodraven-dashboard|" \
  "$SCRIPT_DIR/manifests/dashboard.yaml" | kubectl apply -f -

# ── 11. Wait for MySQL pods and create replication user ─────────────────
info "Waiting for MySQL PVCs to bind..."
PVCS_BOUND=0
for i in $(seq 1 180); do
  # Clear taints each second. The local-path helper pod tolerates them now
  # (above); this stays for provisioners whose helper pods do not.
  for node in $(kubectl get nodes -o name 2>/dev/null); do
    kubectl taint "$node" bloodraven-playground.db-readonly.bloodraven.shipstream.io/playground- 2>/dev/null || true
  done
  PVCS_BOUND=$(kubectl -n "$NAMESPACE" get pvc -l app.kubernetes.io/name=mysql \
    -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' 2>/dev/null \
    | grep -c '^Bound$' || true)
  if [[ "$PVCS_BOUND" -ge "$EXPECTED_SITE_COUNT" ]]; then
    ok "All $EXPECTED_SITE_COUNT MySQL PVCs are bound"
    break
  fi
  sleep 1
done
if [[ "$PVCS_BOUND" -lt "$EXPECTED_SITE_COUNT" ]]; then
  warn "Timed out waiting for MySQL PVCs to bind"
  kubectl -n "$NAMESPACE" get pvc -o wide 2>/dev/null || true
  kubectl -n "$NAMESPACE" describe pvc 2>/dev/null || true
  exit 1
fi

info "Waiting for MySQL pods to become ready (this may take a few minutes)..."
READY=0
for i in $(seq 1 36); do
  # Clear taints each iteration — operator may apply them before pods are ready
  for node in $(kubectl get nodes -o name 2>/dev/null); do
    kubectl taint "$node" bloodraven-playground.db-readonly.bloodraven.shipstream.io/playground- 2>/dev/null || true
  done
  READY=$(kubectl -n "$NAMESPACE" get pods -l app.kubernetes.io/name=mysql \
    -o jsonpath='{range .items[*]}{.status.containerStatuses[*].ready}{"\n"}{end}' 2>/dev/null \
    | grep -c "true true" || true)
  if [[ "$READY" -ge "$EXPECTED_SITE_COUNT" ]]; then
    ok "All $EXPECTED_SITE_COUNT MySQL pods are ready"
    break
  fi
  sleep 5
done
if [[ "$READY" -lt "$EXPECTED_SITE_COUNT" ]]; then
  warn "Timed out waiting for MySQL pods"
  kubectl -n "$NAMESPACE" get pods,pvc -o wide 2>/dev/null || true
  kubectl -n "$NAMESPACE" describe pods -l app.kubernetes.io/name=mysql 2>/dev/null || true
  exit 1
fi

info "Creating replication user on every MySQL site..."
# Run the per-site user setup with sql_log_bin=0: binlogged, it would give
# each site a local GTID the others lack, which the operator's replica GTID
# audit reports as divergence and which blocks ordered updates.
REPL_USER=$(kubectl -n "$NAMESPACE" get secret mysql-credentials -o jsonpath='{.data.MYSQL_REPLICATION_USER}' | base64 -d)
REPL_PASS=$(kubectl -n "$NAMESPACE" get secret mysql-credentials -o jsonpath='{.data.MYSQL_REPLICATION_PASSWORD}' | base64 -d)
ROOT_PASS=$(kubectl -n "$NAMESPACE" get secret mysql-credentials -o jsonpath='{.data.MYSQL_ROOT_PASSWORD}' | base64 -d)
# replication_user_ready SITE: the replication user and the clone plugin
# both exist on the site.
replication_user_ready() {
  kubectl -n "$NAMESPACE" exec "deploy/mysql-playground-$1" -c mysql -- \
    env MYSQL_PWD="$ROOT_PASS" mysql -h127.0.0.1 -uroot -Nse "SELECT CONCAT(user_exists, ':', clone_loaded) FROM (SELECT COUNT(*) AS user_exists FROM mysql.user WHERE user='${REPL_USER}' AND host='%') u CROSS JOIN (SELECT COUNT(*) AS clone_loaded FROM INFORMATION_SCHEMA.PLUGINS WHERE PLUGIN_NAME='clone') p" 2>/dev/null | grep -q '^1:1$'
}
for site in "${SITE_NAMES[@]}"; do
  CREATED=false
  LAST_ERR=""
  for attempt in $(seq 1 12); do
    # The operator's init script creates this user and installs the clone
    # plugin at a site's first boot. Then there is nothing to do, and
    # nothing must be done: the statements below switch read_only off and
    # back to what it was a moment earlier, which re-fences a site the
    # operator promoted in between and leaves the group without a primary.
    if replication_user_ready "$site"; then
      ok "Replication user and clone plugin exist on $site"
      CREATED=true
      break
    fi
    READ_ONLY=$(kubectl -n "$NAMESPACE" exec "deploy/mysql-playground-$site" -c mysql -- \
      env MYSQL_PWD="$ROOT_PASS" mysql -h127.0.0.1 -uroot -Nse "SELECT @@global.read_only" 2>/dev/null || echo 0)
    SUPER_READ_ONLY=$(kubectl -n "$NAMESPACE" exec "deploy/mysql-playground-$site" -c mysql -- \
      env MYSQL_PWD="$ROOT_PASS" mysql -h127.0.0.1 -uroot -Nse "SELECT @@global.super_read_only" 2>/dev/null || echo 0)
    LAST_ERR=$(kubectl -n "$NAMESPACE" exec "deploy/mysql-playground-$site" -c mysql -- \
      env MYSQL_PWD="$ROOT_PASS" mysql -h127.0.0.1 -uroot -e \
      "SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF; SET SESSION sql_log_bin=0; \
       INSTALL PLUGIN clone SONAME 'mysql_clone.so'; \
       CREATE USER IF NOT EXISTS '${REPL_USER}'@'%' IDENTIFIED BY '${REPL_PASS}'; \
       GRANT REPLICATION SLAVE, REPLICATION CLIENT, BACKUP_ADMIN, CLONE_ADMIN ON *.* TO '${REPL_USER}'@'%'; \
       FLUSH PRIVILEGES;" 2>&1) && CREATED=true || CREATED=false
    if [[ "$CREATED" != "true" ]] && grep -Eq "(Function|Plugin) 'clone' already exists|already installed" <<<"$LAST_ERR"; then
      LAST_ERR=$(kubectl -n "$NAMESPACE" exec "deploy/mysql-playground-$site" -c mysql -- \
        env MYSQL_PWD="$ROOT_PASS" mysql -h127.0.0.1 -uroot -e \
        "SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF; SET SESSION sql_log_bin=0; \
         CREATE USER IF NOT EXISTS '${REPL_USER}'@'%' IDENTIFIED BY '${REPL_PASS}'; \
         GRANT REPLICATION SLAVE, REPLICATION CLIENT, BACKUP_ADMIN, CLONE_ADMIN ON *.* TO '${REPL_USER}'@'%'; \
         FLUSH PRIVILEGES;" 2>&1) && CREATED=true || CREATED=false
    fi
    if [[ "$CREATED" == "true" ]]; then
      kubectl -n "$NAMESPACE" exec "deploy/mysql-playground-$site" -c mysql -- \
        env MYSQL_PWD="$ROOT_PASS" mysql -h127.0.0.1 -uroot -e "SET GLOBAL read_only=${READ_ONLY}; SET GLOBAL super_read_only=${SUPER_READ_ONLY};" 2>/dev/null || true
      ok "Replication user created on $site"
      break
    fi

    # The init script may have finished while the statements above failed.
    if replication_user_ready "$site"; then
      ok "Replication user and clone plugin already exist on $site"
      CREATED=true
      break
    fi

    warn "Replication user setup on $site failed (attempt $attempt/12); retrying..."
    sleep 5
  done
  if [[ "$CREATED" != "true" ]]; then
    warn "Failed to create replication user on $site"
    echo "$LAST_ERR" >&2
    exit 1
  fi
done

# ── 12. Wait for remaining pods and print access info ───────────────────
info "Waiting for remaining pods..."
kubectl -n "$NAMESPACE" wait --for=condition=available deployment/external-dns --timeout=120s 2>/dev/null || true
kubectl -n "$NAMESPACE" wait --for=condition=available deployment/dashboard --timeout=120s 2>/dev/null || true

# ── 13. Wait for Dragonfly StatefulSets (when enabled) ──────────────────
DF_ENABLED=$(kubectl -n "$NAMESPACE" get mysqlfailovergroup playground \
  -o jsonpath='{.spec.dragonfly.enabled}' 2>/dev/null || echo "")
if [[ "$DF_ENABLED" == "true" ]]; then
  info "Waiting for Dragonfly StatefulSets (one per site)..."
  for site in "${SITE_NAMES[@]}"; do
    if ! kubectl -n "$NAMESPACE" rollout status statefulset/playground-dragonfly-$site --timeout=120s 2>/dev/null; then
      warn "Dragonfly StatefulSet for $site did not become ready in 120s — check 'kubectl describe statefulset playground-dragonfly-$site'"
    fi
  done

  # Surface the operator's view of which site holds the master. The
  # StatefulSets reach Ready before the operator finishes its first
  # promotion tick, so poll briefly instead of warning on the first miss.
  DF_ACTIVE=""
  for _ in $(seq 1 30); do
    DF_ACTIVE=$(kubectl -n "$NAMESPACE" get mysqlfailovergroup playground \
      -o jsonpath='{.status.dragonfly.activeSite}' 2>/dev/null || echo "")
    [[ -n "$DF_ACTIVE" ]] && break
    sleep 2
  done
  if [[ -n "$DF_ACTIVE" ]]; then
    ok "Dragonfly active site: $DF_ACTIVE (Service: playground-dragonfly:6379)"
  else
    warn "Dragonfly status.activeSite not set after 60s — check operator logs and 'kubectl describe mysqlfailovergroup playground'"
  fi
fi

echo ""
echo "=============================================="
echo "  Bloodraven Playground is ready!"
echo "=============================================="
echo ""
echo "  Access the services with kubectl port-forward:"
echo "  (--address 0.0.0.0 makes them reachable over Tailscale / remote access)"
echo ""
echo "    Dashboard:    kubectl -n $NAMESPACE port-forward --address 0.0.0.0 svc/dashboard 8091:8091"
echo "                  then open http://localhost:8091  (or http://<tailscale-ip>:8091)"
echo ""
echo "    Counter App:  kubectl -n $NAMESPACE port-forward --address 0.0.0.0 svc/counter-app 8090:8090"
echo "                  then open http://localhost:8090  (or http://<tailscale-ip>:8090)"
echo ""
echo "  Useful commands:"
echo "    kubectl -n $NAMESPACE get mysqlfailovergroups"
echo "    kubectl -n $NAMESPACE get pods"
echo "    kubectl -n $NAMESPACE get dnsendpoints"
echo "    kubectl -n $NAMESPACE logs -l app.kubernetes.io/name=bloodraven -f"
echo ""
if [[ "$DF_ENABLED" == "true" ]]; then
  echo "  Dragonfly:"
  echo "    kubectl -n $NAMESPACE port-forward --address 0.0.0.0 svc/playground-dragonfly 6379:6379"
  echo "    then: redis-cli -h localhost INFO replication"
  echo "    or per-site: kubectl -n $NAMESPACE port-forward svc/playground-dragonfly-iad 6380:6379"
  echo ""
fi
echo "  Chaos monkey:"
echo "    ./playground/chaos.sh kill-site iad"
echo "    ./playground/chaos.sh kill-site pdx"
echo "    ./playground/chaos.sh kill-site ${SITE_NAMES[2]}"
echo "    ./playground/chaos.sh cordon iad"
echo "    ./playground/chaos.sh network-partition iad"
echo "    ./playground/chaos.sh kill-dragonfly iad"
echo "    ./playground/chaos.sh dragonfly-status"
echo "    ./playground/chaos.sh recover"
echo ""
echo "  Teardown:"
echo "    ./playground/teardown.sh"
echo ""
