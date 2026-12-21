#!/usr/bin/env bash
# Red Hat OpenShift Service on AWS (ROSA) with hosted control planes for the
# smoke test: a VPC of its own (rosa-vpc.cfn.yaml), the cluster's operator
# roles, and three workers, one machine pool per availability zone.
#
#   hack/cloud-smoke/openshift.sh up|down|backup|reap
#
# Account-wide prerequisites, created once and kept (README.md): the ROSA
# HCP account roles and a managed OIDC configuration
# (CLOUD_SMOKE_ROSA_OIDC_CONFIG_ID). Needs rosa, oc, aws, jq and kubectl,
# an OCM token (CLOUD_SMOKE_ROSA_TOKEN) and AWS credentials.
set -euo pipefail
# shellcheck source=hack/cloud-smoke/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# shellcheck source=hack/cloud-smoke/aws.sh
source "$CLOUD_SMOKE_DIR/aws.sh"

PLATFORM=openshift
ACCOUNT_ROLES_PREFIX="${CLOUD_SMOKE_ROSA_ACCOUNT_ROLES_PREFIX:-ManagedOpenShift}"
# ROSA's smallest supported worker.
MACHINE_TYPE="${CLOUD_SMOKE_ROSA_MACHINE_TYPE:-m5.xlarge}"
ADMIN_USER="smoke-admin"

# ROSA cluster names allow 54 characters; operator-role prefixes 32.
cluster() { cluster_name rosa 32; }

rosa_login() {
  require_env CLOUD_SMOKE_ROSA_TOKEN
  # Not through run: run echoes the command line, and this one holds the token.
  if is_offline; then
    printf '+ rosa login --token <CLOUD_SMOKE_ROSA_TOKEN>\n'
    return 0
  fi
  rosa login --token "$CLOUD_SMOKE_ROSA_TOKEN" >/dev/null || die "rosa login failed"
}

account_role_arn() {
  local account
  account="$(CAPTURE_PLACEHOLDER=123456789012 capture aws sts get-caller-identity --query Account --output text)"
  printf 'arn:aws:iam::%s:role/%s-HCP-ROSA-%s' "$account" "$ACCOUNT_ROLES_PREFIX" "$1"
}

rosa_tags() {
  local kv out="" sep=""
  for kv in $(tags_kv "$PLATFORM"); do
    out+="$sep${kv%%=*}:${kv#*=}"
    sep=","
  done
  printf '%s' "$out"
}

up() {
  require_tools rosa oc aws jq kubectl
  require_env CLOUD_SMOKE_ROSA_OIDC_CONFIG_ID
  local name zones subnets tags
  name="$(cluster)"
  mapfile -t zones < <(aws_zones)
  ((${#zones[@]} == 3)) || die "need 3 availability zones in $AWS_REGION, got: ${zones[*]}"
  rosa_login

  log "VPC stack $name-vpc in ${zones[*]}"
  read -r -a tags <<<"$(tags_kv "$PLATFORM")"
  run aws cloudformation deploy --region "$AWS_REGION" --stack-name "$name-vpc" \
    --template-file "$CLOUD_SMOKE_DIR/rosa-vpc.cfn.yaml" \
    --parameter-overrides "ClusterName=$name" "AvailabilityZones=$(
      IFS=,
      echo "${zones[*]}"
    )" \
    --tags "${tags[@]}"
  subnets="$(CAPTURE_PLACEHOLDER=subnet-dry-run capture aws cloudformation describe-stacks --region "$AWS_REGION" \
    --stack-name "$name-vpc" --query "Stacks[0].Outputs[?OutputKey=='SubnetIds'].OutputValue" --output text)"

  local installer support worker
  installer="$(account_role_arn Installer-Role)"
  support="$(account_role_arn Support-Role)"
  worker="$(account_role_arn Worker-Role)"

  log "Operator roles $name-*"
  run rosa create operator-roles --hosted-cp --mode auto --yes \
    --prefix "$name" --oidc-config-id "$CLOUD_SMOKE_ROSA_OIDC_CONFIG_ID" --installer-role-arn "$installer"

  log "ROSA HCP cluster $name ($MACHINE_TYPE x3)"
  local version=()
  [[ -n "${CLOUD_SMOKE_OPENSHIFT_VERSION:-}" ]] && version=(--version "$CLOUD_SMOKE_OPENSHIFT_VERSION")
  run rosa create cluster --cluster-name "$name" --hosted-cp --sts --mode auto --yes \
    --region "$AWS_REGION" --subnet-ids "$subnets" \
    --oidc-config-id "$CLOUD_SMOKE_ROSA_OIDC_CONFIG_ID" --operator-roles-prefix "$name" \
    --role-arn "$installer" --support-role-arn "$support" --worker-iam-role "$worker" \
    --compute-machine-type "$MACHINE_TYPE" --replicas 3 \
    "${version[@]}" \
    --tags "$(rosa_tags)"
  wait_for 3600 "ROSA cluster $name to be ready" cluster_ready "$name"

  # A throwaway htpasswd admin: the harness needs cluster-admin and ROSA
  # hands out no kubeconfig. The password lives only in the state dir.
  local password api
  password="Smoke-$(openssl rand -hex 12)-A1"
  (
    umask 077
    printf '%s' "$password" >"$CLOUD_SMOKE_STATE_DIR/admin-password"
  )
  [[ -n "${GITHUB_ACTIONS:-}" ]] && echo "::add-mask::$password"
  # Not through run, which would echo the password.
  if is_dry_run; then
    printf '+ rosa create idp --cluster %s --type htpasswd --name smoke --username %s --password <generated> --yes\n' "$name" "$ADMIN_USER"
  else
    rosa create idp --cluster "$name" --type htpasswd --name smoke \
      --username "$ADMIN_USER" --password "$password" --yes
  fi
  run rosa grant user cluster-admin --cluster "$name" --user "$ADMIN_USER"
  api="$(CAPTURE_PLACEHOLDER=https://api.dry-run:443 capture rosa describe cluster --cluster "$name" -o json | {
    if is_dry_run; then cat; else jq -r .api.url; fi
  })"
  # The identity provider takes a few minutes to accept logins.
  wait_for 1200 "a cluster-admin login to $api" admin_login "$api"
}

# admin_login API: log in as the throwaway admin; the password stays in
# its file and out of any echoed command line.
admin_login() {
  oc login "$1" --username "$ADMIN_USER" --password "$(cat "$CLOUD_SMOKE_STATE_DIR/admin-password")" --kubeconfig "$KUBECONFIG"
}

cluster_ready() {
  [[ "$(rosa describe cluster --cluster "$1" -o json | jq -r .state)" == "ready" ]] &&
    [[ "$(rosa list machinepools --cluster "$1" -o json | jq '[.[].status.current_replicas // 0] | add')" -ge 3 ]]
}

cluster_exists() { rosa describe cluster --cluster "$1" >/dev/null 2>&1; }

stack_exists() {
  aws cloudformation describe-stacks --region "$AWS_REGION" --stack-name "$1" >/dev/null 2>&1
}

# teardown NAME: cluster, then its operator roles, then the VPC. Each step
# is skipped when its resource is already gone, so it can run again.
teardown() {
  local name="$1"
  if is_offline || cluster_exists "$name"; then
    run rosa delete cluster --cluster "$name" --yes --watch
  fi
  run rosa delete operator-roles --prefix "$name" --mode auto --yes || warn "operator roles $name-*: delete failed"
  if is_offline || stack_exists "$name-vpc"; then
    run aws cloudformation delete-stack --region "$AWS_REGION" --stack-name "$name-vpc"
    run aws cloudformation wait stack-delete-complete --region "$AWS_REGION" --stack-name "$name-vpc"
  fi
}

down() {
  require_tools rosa aws
  rosa_login
  teardown "$(cluster)"
  aws_reap_volumes "$(run_tag_id)"
}

# reap finds expired runs by their VPC stack, which carries the run's tags
# and outlives a cluster create that failed, and tears each one down.
reap() {
  require_tools rosa aws jq
  rosa_login
  local rows stack owner created ttl
  rows="$(aws cloudformation describe-stacks --region "$AWS_REGION" --output json | jq -r --arg p "$CLOUD_SMOKE_PREFIX-" '
    .Stacks[] | select(.StackName | startswith($p)) | select(.StackName | endswith("-vpc"))
    | (.Tags // [] | from_entries) as $t
    | [.StackName, ($t.owner // ""), ($t["created-at"] // ""), ($t["ttl-hours"] // "")] | @tsv')"
  while IFS=$'\t' read -r stack owner created ttl; do
    [[ -n "$stack" ]] || continue
    owned "$stack" "$owner" || continue
    if expired "$created" "$ttl"; then
      log "reap: ROSA run ${stack%-vpc} (created-at=$created ttl-hours=$ttl)"
      teardown "${stack%-vpc}" || warn "teardown ${stack%-vpc} failed"
    fi
  done <<<"$rows"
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
