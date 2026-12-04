# shellcheck shell=bash
# AWS helpers shared by eks.sh and openshift.sh (ROSA runs on AWS). Sourced.

AWS_REGION="${CLOUD_SMOKE_AWS_REGION:-${AWS_REGION:-us-east-2}}"
export AWS_REGION AWS_DEFAULT_REGION="$AWS_REGION"

# aws_zones prints the first three availability zones of the region (or
# CLOUD_SMOKE_AWS_ZONES, space-separated), one per line.
aws_zones() {
  if [[ -n "${CLOUD_SMOKE_AWS_ZONES:-}" ]]; then
    tr ' ' '\n' <<<"$CLOUD_SMOKE_AWS_ZONES"
    return
  fi
  if is_dry_run; then
    printf '%s\n' "${AWS_REGION}a" "${AWS_REGION}b" "${AWS_REGION}c"
    return
  fi
  aws ec2 describe-availability-zones --region "$AWS_REGION" \
    --filters Name=zone-type,Values=availability-zone Name=opt-in-status,Values=opt-in-not-required \
    --query 'AvailabilityZones[].ZoneName' --output text | tr '\t' '\n' | sort | head -n 3
}

# aws_tags_json prints the run's tags as [{"Key":..,"Value":..}].
aws_tags_json() {
  local kv out="[" sep=""
  for kv in $(tags_kv "$1"); do
    out+="$sep{\"Key\":\"${kv%%=*}\",\"Value\":\"${kv#*=}\"}"
    sep=","
  done
  printf '%s]' "$out"
}

# aws_backup PLATFORM: write the S3 backup profile and a credentials Secret
# for it, or the reason there is none. The Secret holds credentials of
# CLOUD_SMOKE_AWS_BACKUP_ROLE_ARN, a role that can only touch the smoke
# prefix of the bucket. They come from role chaining, which caps a session
# at one hour, so `smoke.sh test` writes them again right before the
# scenarios run.
aws_backup() {
  local platform="$1"
  rm -f "$CLOUD_SMOKE_STATE_DIR"/backup-*
  if [[ -z "${CLOUD_SMOKE_AWS_BACKUP_BUCKET:-}" || -z "${CLOUD_SMOKE_AWS_BACKUP_ROLE_ARN:-}" ]]; then
    printf 'S3 backup is not configured: set CLOUD_SMOKE_AWS_BACKUP_BUCKET and CLOUD_SMOKE_AWS_BACKUP_ROLE_ARN (hack/cloud-smoke/README.md)\n' \
      >"$CLOUD_SMOKE_STATE_DIR/backup-skip-reason"
    warn "$(cat "$CLOUD_SMOKE_STATE_DIR/backup-skip-reason")"
    return 0
  fi
  local bucket_region="${CLOUD_SMOKE_AWS_BACKUP_REGION:-$AWS_REGION}"
  local prefix
  prefix="cloud-smoke/$(label_safe "$CLOUD_SMOKE_RUN_ID-$CLOUD_SMOKE_RUN_ATTEMPT")/$platform"
  jq -n --arg b "$CLOUD_SMOKE_AWS_BACKUP_BUCKET" --arg p "$prefix" --arg r "$bucket_region" \
    '{type: "S3", s3: {bucket: $b, prefix: $p, region: $r, credentialsSecretName: "smoke-backup-s3"}}' \
    >"$CLOUD_SMOKE_STATE_DIR/backup-profile.json"
  local creds
  creds="$(CAPTURE_PLACEHOLDER='{"Credentials":{"AccessKeyId":"dry-run","SecretAccessKey":"dry-run","SessionToken":"dry-run"}}' \
    capture aws sts assume-role --role-arn "$CLOUD_SMOKE_AWS_BACKUP_ROLE_ARN" \
    --role-session-name "$(cluster_name "$platform" 64)" --duration-seconds 3600 --output json)"
  # Written with umask 077 and never printed: it holds live credentials.
  (
    umask 077
    jq -r --arg r "$bucket_region" --arg ns "$SMOKE_NAMESPACE" '
      "apiVersion: v1\nkind: Secret\nmetadata:\n  name: smoke-backup-s3\n  namespace: \($ns)\ntype: Opaque\nstringData:\n" +
      "  AWS_ACCESS_KEY_ID: \(.Credentials.AccessKeyId | @json)\n" +
      "  AWS_SECRET_ACCESS_KEY: \(.Credentials.SecretAccessKey | @json)\n" +
      "  AWS_SESSION_TOKEN: \(.Credentials.SessionToken | @json)\n" +
      "  AWS_REGION: \($r | @json)\n"' <<<"$creds" >"$CLOUD_SMOKE_STATE_DIR/backup-secret.yaml"
  )
  log "S3 backup profile: s3://$CLOUD_SMOKE_AWS_BACKUP_BUCKET/$prefix ($bucket_region)"
}

# aws_reap_volumes [RUN_ID]: delete unattached EBS volumes that carry the
# CI owner tag: past their TTL, or with RUN_ID (a run's own teardown) at
# once. These are PVC volumes a cluster deletion left behind.
aws_reap_volumes() {
  local run_id="${1:-}" filters vols v created ttl
  filters=("Name=tag:owner,Values=$CLOUD_SMOKE_OWNER" "Name=status,Values=available")
  [[ -n "$run_id" ]] && filters+=("Name=tag:run-id,Values=$run_id")
  if is_offline; then
    run aws ec2 describe-volumes --region "$AWS_REGION" --filters "${filters[@]}"
    return 0
  fi
  # shellcheck disable=SC2016 # JMESPath literals, not shell
  vols="$(aws ec2 describe-volumes --region "$AWS_REGION" --filters "${filters[@]}" \
    --query 'Volumes[].[VolumeId, Tags[?Key==`created-at`]|[0].Value, Tags[?Key==`ttl-hours`]|[0].Value]' --output text)"
  while read -r v created ttl; do
    [[ -n "$v" ]] || continue
    if [[ -n "$run_id" ]] || expired "$created" "$ttl"; then
      log "delete EBS volume $v (created-at=$created ttl-hours=$ttl)"
      run aws ec2 delete-volume --region "$AWS_REGION" --volume-id "$v" || warn "delete $v failed"
    fi
  done <<<"$vols"
}

# run_tag_id is the run-id tag value of this run.
run_tag_id() { label_safe "$CLOUD_SMOKE_RUN_ID-$CLOUD_SMOKE_RUN_ATTEMPT"; }
