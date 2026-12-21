# shellcheck shell=bash
# shellcheck disable=SC2034 # constants for the scripts that source this file
# Shared helpers for the managed-cloud smoke test. Sourced, not executed.
#
# Every command that creates, changes or deletes something goes through
# `run`, so CLOUD_SMOKE_DRY_RUN=1 prints the whole plan without touching a
# cloud. Commands whose output the harness reads go through `capture`, which
# prints the command and returns a placeholder in a dry run.

set -euo pipefail

CLOUD_SMOKE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$CLOUD_SMOKE_DIR/../.." && pwd)"

# The tag every resource the harness creates carries, and the only thing the
# reaper deletes. Never reuse it for anything else.
CLOUD_SMOKE_OWNER="bloodraven-ci"
# Every cluster name starts with this, so the reaper can require it too.
CLOUD_SMOKE_PREFIX="br-smoke"
# How long a smoke cluster may live before the reaper deletes it. A run takes
# about two hours at most, ROSA included.
CLOUD_SMOKE_TTL_HOURS="${CLOUD_SMOKE_TTL_HOURS:-6}"

# Namespaces, release and group the harness installs, following the
# production install's layout: the operator in its own namespace.
SMOKE_OPERATOR_NAMESPACE="bloodraven"
SMOKE_NAMESPACE="bloodraven-smoke"
SMOKE_GROUP="smoke"
SMOKE_HELM_RELEASE="bloodraven"
SMOKE_HELM_OCI="oci://ghcr.io/shipstream/bloodraven/helm/bloodraven"
# The backup profile scenario 81 uses (BLOODRAVEN_CHAOS_BACKUP_PROFILE).
SMOKE_BACKUP_PROFILE="object-store"

# The scenarios, least to most destructive. Each one's cleanup brings the
# group back to a healthy baseline before the next starts.
CLOUD_SMOKE_SCENARIOS="${CLOUD_SMOKE_SCENARIOS:-02-operator-kill-restart,42-reader-stall-no-group-degradation,02-planned-switchover,81-backup-verification-object-store,01-clean-primary-kill,80-node-drain-primary-failover}"

DRY_RUN="${CLOUD_SMOKE_DRY_RUN:-0}"
# CLOUD_SMOKE_REAP_DRY_RUN=1 is the reaper's dry run: it reads the real
# state of the clouds (so it needs credentials) and prints the deletions it
# would make. CLOUD_SMOKE_DRY_RUN=1 alone touches no cloud at all.
REAP_DRY_RUN="${CLOUD_SMOKE_REAP_DRY_RUN:-0}"
[[ "$REAP_DRY_RUN" == "1" ]] && DRY_RUN=1

log() { printf '==> %s\n' "$*" >&2; }
warn() { printf 'WARN: %s\n' "$*" >&2; }
die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

is_dry_run() { [[ "$DRY_RUN" == "1" ]]; }
# is_offline: a dry run that must not read the cloud either.
is_offline() { is_dry_run && [[ "$REAP_DRY_RUN" != "1" ]]; }

# quote_cmd prints a command line the way a shell would read it back.
quote_cmd() {
  local out="" arg
  for arg in "$@"; do
    out+="$(printf '%q' "$arg") "
  done
  printf '%s' "${out% }"
}

# run executes a command, or prints it in a dry run.
run() {
  if is_dry_run; then
    printf '+ %s\n' "$(quote_cmd "$@")"
    return 0
  fi
  printf '+ %s\n' "$(quote_cmd "$@")" >&2
  "$@"
}

# capture runs a command and prints its stdout; in a dry run it prints the
# command to stderr and "$CAPTURE_PLACEHOLDER" (default "dry-run") instead.
capture() {
  if is_dry_run; then
    printf '+ %s\n' "$(quote_cmd "$@")" >&2
    printf '%s\n' "${CAPTURE_PLACEHOLDER:-dry-run}"
    return 0
  fi
  "$@"
}

require_tools() {
  is_offline && return 0
  local t missing=()
  for t in "$@"; do
    command -v "$t" >/dev/null 2>&1 || missing+=("$t")
  done
  ((${#missing[@]} == 0)) || die "missing tools: ${missing[*]}"
}

require_env() {
  local v missing=()
  for v in "$@"; do
    [[ -n "${!v:-}" ]] || missing+=("$v")
  done
  ((${#missing[@]} == 0)) || die "missing environment: ${missing[*]} (see hack/cloud-smoke/README.md)"
}

# normalize_version strips a leading v: "v1.9.0-rc.1" -> "1.9.0-rc.1".
normalize_version() {
  local v="${1#v}"
  [[ "$v" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] || die "not a release version: $1"
  printf '%s' "$v"
}

# label_safe lowercases and maps everything outside [a-z0-9-] to "-", which
# every cloud accepts in names, tags and GCP label values.
label_safe() {
  printf '%s' "$1" | tr '[:upper:]' '[:lower:]' | tr -c 'a-z0-9-' '-' | sed -E 's/-+/-/g; s/^-//; s/-$//'
}

# cluster_name PLATFORM MAXLEN: br-smoke-<platform>-<run id>-<attempt>-<version>,
# cut to MAXLEN (GKE allows 40 characters). The version goes last so a cut
# removes it, not the run identity; the tags carry it in full.
cluster_name() {
  local platform="$1" max="$2" name
  name="$CLOUD_SMOKE_PREFIX-$(label_safe "$platform")-$(label_safe "$CLOUD_SMOKE_RUN_ID")-$(label_safe "$CLOUD_SMOKE_RUN_ATTEMPT")-$(label_safe "$BLOODRAVEN_VERSION")"
  name="${name:0:max}"
  printf '%s' "${name%-}"
}

# init_run sets the identity of this run. In GitHub Actions it is the
# workflow run; on a workstation it is the user and a timestamp, recorded in
# the state directory so `down` finds the same cluster.
init_run() {
  local platform="$1"
  require_env BLOODRAVEN_VERSION
  BLOODRAVEN_VERSION="$(normalize_version "$BLOODRAVEN_VERSION")"
  CLOUD_SMOKE_STATE_DIR="${CLOUD_SMOKE_STATE_DIR:-${RUNNER_TEMP:-${TMPDIR:-/tmp}}/cloud-smoke/$platform}"
  mkdir -p "$CLOUD_SMOKE_STATE_DIR"
  local idfile="$CLOUD_SMOKE_STATE_DIR/run-id"
  if [[ -z "${CLOUD_SMOKE_RUN_ID:-}" ]]; then
    if [[ -n "${GITHUB_RUN_ID:-}" ]]; then
      CLOUD_SMOKE_RUN_ID="$GITHUB_RUN_ID"
      CLOUD_SMOKE_RUN_ATTEMPT="${GITHUB_RUN_ATTEMPT:-1}"
    elif [[ -s "$idfile" ]]; then
      # shellcheck disable=SC1090
      source "$idfile"
    else
      CLOUD_SMOKE_RUN_ID="$(label_safe "${USER:-local}")$(date -u +%m%d%H%M)"
      CLOUD_SMOKE_RUN_ATTEMPT=1
    fi
  fi
  CLOUD_SMOKE_RUN_ATTEMPT="${CLOUD_SMOKE_RUN_ATTEMPT:-1}"
  printf 'CLOUD_SMOKE_RUN_ID=%q\nCLOUD_SMOKE_RUN_ATTEMPT=%q\n' "$CLOUD_SMOKE_RUN_ID" "$CLOUD_SMOKE_RUN_ATTEMPT" >"$idfile"
  CLOUD_SMOKE_CREATED_AT="$(date -u +%s)"
  export BLOODRAVEN_VERSION CLOUD_SMOKE_STATE_DIR CLOUD_SMOKE_RUN_ID CLOUD_SMOKE_RUN_ATTEMPT CLOUD_SMOKE_CREATED_AT
  export KUBECONFIG="${CLOUD_SMOKE_KUBECONFIG:-$CLOUD_SMOKE_STATE_DIR/kubeconfig}"
}

# init_reaper sets what a reaper run needs: no release, no run identity.
init_reaper() {
  BLOODRAVEN_VERSION="${BLOODRAVEN_VERSION:-0.0.0}"
  CLOUD_SMOKE_STATE_DIR="${CLOUD_SMOKE_STATE_DIR:-${RUNNER_TEMP:-${TMPDIR:-/tmp}}/cloud-smoke/reaper}"
  mkdir -p "$CLOUD_SMOKE_STATE_DIR"
  export BLOODRAVEN_VERSION CLOUD_SMOKE_STATE_DIR
}

# Tag sets, as each CLI wants them. created-at is Unix seconds, so a GCP
# label value can hold it and the reaper can compare it as a number.
tags_kv() {
  printf 'owner=%s ttl-hours=%s created-at=%s run-id=%s release=%s platform=%s' \
    "$CLOUD_SMOKE_OWNER" "$CLOUD_SMOKE_TTL_HOURS" "$CLOUD_SMOKE_CREATED_AT" \
    "$(label_safe "$CLOUD_SMOKE_RUN_ID-$CLOUD_SMOKE_RUN_ATTEMPT")" "$(label_safe "$BLOODRAVEN_VERSION")" "$1"
}

tags_csv() { tags_kv "$1" | tr ' ' ','; }

# expired CREATED_AT TTL_HOURS: true when a resource is older than its TTL.
# A missing or malformed value is never expired: the reaper leaves what it
# cannot date to a human.
expired() {
  local created="$1" ttl="${2:-$CLOUD_SMOKE_TTL_HOURS}" now
  [[ "$created" =~ ^[0-9]+$ && "$ttl" =~ ^[0-9]+$ ]] || return 1
  now="$(date -u +%s)"
  ((now - created > ttl * 3600))
}

# owned NAME OWNER: true only for a name with the smoke prefix that carries
# the CI owner tag. Both are required before the reaper deletes anything.
owned() {
  [[ "$1" == "$CLOUD_SMOKE_PREFIX"-* && "$2" == "$CLOUD_SMOKE_OWNER" ]]
}

# backend_supported TYPE: true when the release's CRDs accept backup
# storage type TYPE (S3, PVC, and whatever later releases add). It reads the
# released chart, so it answers before anything is installed.
backend_supported() {
  is_dry_run && return 1
  # Read whole, not piped: grep -q exits at the first match, and under
  # pipefail helm's SIGPIPE would then turn a match into a failure.
  local crds
  crds="$(helm show crds "$SMOKE_HELM_OCI" --version "$BLOODRAVEN_VERSION" 2>/dev/null)" || return 1
  grep -qE "^[[:space:]]*- $1[[:space:]]*\$" <<<"$crds"
}

# kube_context prints the current context of $KUBECONFIG.
kube_context() {
  capture kubectl config current-context
}

# wait_for TIMEOUT_SECONDS DESCRIPTION COMMAND...: retry COMMAND every 10s.
wait_for() {
  local timeout="$1" what="$2"
  shift 2
  if is_dry_run; then
    printf '+ (wait up to %ss for %s) %s\n' "$timeout" "$what" "$(quote_cmd "$@")"
    return 0
  fi
  local deadline=$((SECONDS + timeout))
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < deadline)) || die "timed out after ${timeout}s waiting for $what"
    sleep 10
  done
}
