#!/usr/bin/env bash
# Exercises bloodraven's backup (dump.py), verification (verify.sh + restore.py)
# and restore (restore.py into a live server) scripts in a candidate backup
# image, under the Job's security context (uid/gid 27, read-only rootfs, all
# capabilities dropped, no-new-privileges), against a local directory and an
# S3 (RustFS) target.
#
# usage: hack/backup-image-check.sh <platform> <dump-image> <load-image> [scripts-dir]
#   e.g. hack/backup-image-check.sh linux/arm64 mysql:9.7 mysql:9.7
# Needs docker; a foreign platform needs qemu binfmt on the host. The
# commands mirror the Jobs the operator renders (backup_job.go, restore.go,
# backup_verification_job.go); keep them in step. Issue #327.
set -euo pipefail
PLATFORM="$1"; DUMP_IMAGE="$2"; LOAD_IMAGE="$3"
SCRIPTS_SRC="${4:-$(cd "$(dirname "$0")/../internal/controller" && pwd)}"
SERVER_IMAGE="${SERVER_IMAGE:-mysql:9.7}"
ID="backup-image-check-$$"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/backup-image-check.XXXXXX")"
NET="$ID-net"
cleanup() {
    docker rm -f "$ID-src" "$ID-tgt" "$ID-s3" >/dev/null 2>&1 || true
    docker network rm "$NET" >/dev/null 2>&1 || true
    docker run --rm -v "$WORK:/w" busybox:1.36 sh -c "rm -rf /w/*" >/dev/null 2>&1 || true
    rm -rf "$WORK"
}
trap cleanup EXIT
log() { printf '\n### [%s] %s\n' "$PLATFORM" "$*"; }

mkdir -p "$WORK/scripts" "$WORK/out" "$WORK/creds" "$WORK/aws" "$WORK/tools"
# The backup-stamp tool is the operator binary (multi-arch, from the operator
# image); it does not depend on the backup image, so a stub stands in for it.
printf '#!/bin/sh\necho "stamp stub: $*"\n' >"$WORK/tools/bloodraven"; chmod 0755 "$WORK/tools/bloodraven"
cp "$SCRIPTS_SRC/backup_script.py" "$WORK/scripts/dump.py"
cp "$SCRIPTS_SRC/restore_script.py" "$WORK/scripts/restore.py"
cp "$SCRIPTS_SRC/verify_script.sh" "$WORK/scripts/verify.sh"
chmod 0555 "$WORK/scripts"/*
chmod 0777 "$WORK/out"
printf bk >"$WORK/creds/MYSQL_USER"; printf 'bk-pass' >"$WORK/creds/MYSQL_PASSWORD"
printf rustfsadmin >"$WORK/aws/AWS_ACCESS_KEY_ID"; printf rustfsadmin >"$WORK/aws/AWS_SECRET_ACCESS_KEY"; printf us-east-1 >"$WORK/aws/AWS_REGION"
chmod 0444 "$WORK/creds"/* "$WORK/aws"/*

docker network create "$NET" >/dev/null

# The Job's container security context, as mergeSecurityContexts renders it.
JOBSEC=(--platform "$PLATFORM" --network "$NET" --user 27:27 --group-add 27 --read-only
        --cap-drop ALL --security-opt no-new-privileges)

log "images"
for img in "$DUMP_IMAGE" "$LOAD_IMAGE"; do
    docker run --rm "${JOBSEC[@]}" --tmpfs /tmp:exec,mode=1777 --tmpfs /home/mysqlsh:mode=1777 -e HOME=/home/mysqlsh \
        --entrypoint bash "$img" -c 'echo "$(uname -m) $(mysqlsh --version 2>/dev/null) | $(mysqld --version) | $(/usr/libexec/mysqlsh/mysqlbinlog --version)"'
done

log "source server ($SERVER_IMAGE) and S3 (RustFS)"
docker run -d --name "$ID-src" --platform "$PLATFORM" --network "$NET" -e MYSQL_ROOT_PASSWORD=root \
    "$SERVER_IMAGE" --gtid-mode=ON --enforce-gtid-consistency=ON --server-id=11 --partial-revokes=ON >/dev/null
docker run -d --name "$ID-s3" --network "$NET" -e RUSTFS_ACCESS_KEY=rustfsadmin -e RUSTFS_SECRET_KEY=rustfsadmin \
    rustfs/rustfs:1.0.4 /data >/dev/null
for _ in $(seq 1 180); do
    docker exec "$ID-src" mysql -uroot -proot -h127.0.0.1 -e 'SELECT 1' >/dev/null 2>&1 && break
    sleep 2
done
docker exec -i "$ID-src" mysql -uroot -proot -h127.0.0.1 <<'SQL'
CREATE USER 'bk'@'%' IDENTIFIED BY 'bk-pass';
GRANT ALL PRIVILEGES ON *.* TO 'bk'@'%' WITH GRANT OPTION;
SET SESSION cte_max_recursion_depth = 10000;
CREATE DATABASE app;
CREATE TABLE app.t (id INT AUTO_INCREMENT PRIMARY KEY, j JSON, b BLOB, s VARCHAR(64) CHARACTER SET utf8mb4, d DATETIME(6), INDEX(s));
INSERT INTO app.t (j, b, s, d) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 5000)
  SELECT JSON_OBJECT('i', i), RANDOM_BYTES(64), CONCAT('row-', i, '-\u00e9'), NOW(6) FROM n;
CREATE VIEW app.v AS SELECT COUNT(*) c FROM app.t;
CREATE PROCEDURE app.p() SELECT 1;
SQL
docker run --rm --network "$NET" -e AWS_ACCESS_KEY_ID=rustfsadmin -e AWS_SECRET_ACCESS_KEY=rustfsadmin -e AWS_REGION=us-east-1 \
    amazon/aws-cli:2.22.35 --endpoint-url "http://$ID-s3:9000" s3 mb s3://backup-image-check >/dev/null 2>&1 \
  || { sleep 5; docker run --rm --network "$NET" -e AWS_ACCESS_KEY_ID=rustfsadmin -e AWS_SECRET_ACCESS_KEY=rustfsadmin -e AWS_REGION=us-east-1 \
    amazon/aws-cli:2.22.35 --endpoint-url "http://$ID-s3:9000" s3 mb s3://backup-image-check; }

DUMP_ENV=(-e HOME=/home/mysqlsh -e TZ=UTC -e "BLOODRAVEN_MYSQL_HOST=$ID-src:3306" -e BLOODRAVEN_MYSQL_CREDS_DIR=/creds
          -e 'BLOODRAVEN_DUMP_OPTIONS={"threads":4}')
JOBMNT=(--tmpfs /tmp:exec,mode=1777 --tmpfs /home/mysqlsh:mode=1777 -v "$WORK/scripts:/scripts:ro" -v "$WORK/creds:/creds:ro")

log "backup Job: dump.py to a directory ($DUMP_IMAGE)"
docker run --rm "${JOBSEC[@]}" "${JOBMNT[@]}" -v "$WORK/out:/backup" "${DUMP_ENV[@]}" -e BLOODRAVEN_OUTPUT_URL=/backup/bk1 \
    --entrypoint mysqlsh "$DUMP_IMAGE" --no-defaults --no-wizard --py -f /scripts/dump.py 2>&1 | grep -E "BLOODRAVEN_|rror"
docker run --rm -v "$WORK/out:/o:ro" busybox:1.36 test -f /o/bk1/@.done.json

log "backup Job: dump.py to S3 ($DUMP_IMAGE)"
docker run --rm "${JOBSEC[@]}" "${JOBMNT[@]}" -v "$WORK/aws:/aws:ro" "${DUMP_ENV[@]}" -e BLOODRAVEN_AWS_CREDS_DIR=/aws \
    -v "$WORK/tools:/tools:ro" -e BLOODRAVEN_STAMP_TOOL=/tools/bloodraven -e BLOODRAVEN_OUTPUT_URL=backups/bk2 -e BLOODRAVEN_S3_BUCKET=backup-image-check -e "BLOODRAVEN_S3_ENDPOINT_OVERRIDE=http://$ID-s3:9000" \
    --entrypoint mysqlsh "$DUMP_IMAGE" --no-defaults --no-wizard --py -f /scripts/dump.py 2>&1 | grep -E 'BLOODRAVEN_|Error|error'

verify() { # <label> <extra docker args...>
    local label="$1"; shift
    log "verification Job: verify.sh from $label ($LOAD_IMAGE)"
    docker run --rm "${JOBSEC[@]}" --tmpfs /tmp:exec,mode=1777 --tmpfs /home/mysqlsh:mode=1777 \
        --tmpfs /var/lib/mysql:exec,mode=1777,size=2g --tmpfs /run/mysqld:exec,mode=1777 \
        -v "$WORK/scripts:/scripts:ro" \
        -e BLOODRAVEN_DATA_DIR=/var/lib/mysql -e BLOODRAVEN_RUN_DIR=/run/mysqld -e BLOODRAVEN_SCRIPTS_DIR=/scripts \
        -e 'BLOODRAVEN_LOAD_OPTIONS={"loadIndexes":true,"skipBinlog":true,"threads":4,"updateGtidSet":"replace"}' \
        -e BLOODRAVEN_LOAD_PROGRESS_FILE= -e HOME=/home/mysqlsh -e BLOODRAVEN_TERMINATION_LOG=/tmp/termination-log \
        -e 'BLOODRAVEN_VERIFY_SANITY_QUERY=SELECT COUNT(*) FROM app.t' -e BLOODRAVEN_VERIFY_SANITY_MAX_SECONDS=60 \
        -e BLOODRAVEN_VERIFY_SANITY_MIN_ROWS=5000 "$@" \
        --entrypoint /bin/bash "$LOAD_IMAGE" /scripts/verify.sh 2>&1 | grep -E '^\[verify\]|BLOODRAVEN_|rror' 
    return "${PIPESTATUS[0]}"
}
verify directory -v "$WORK/out:/backup:ro" -e BLOODRAVEN_INPUT_URL=/backup/bk1
verify S3 -v "$WORK/aws:/aws:ro" -e BLOODRAVEN_AWS_CREDS_DIR=/aws -e BLOODRAVEN_INPUT_URL=backups/bk2 \
    -e BLOODRAVEN_S3_BUCKET=backup-image-check -e "BLOODRAVEN_S3_ENDPOINT_OVERRIDE=http://$ID-s3:9000"

log "restore Job: restore.py from S3 into a fresh server ($LOAD_IMAGE)"
docker run -d --name "$ID-tgt" --platform "$PLATFORM" --network "$NET" -e MYSQL_ROOT_PASSWORD=root \
    "$SERVER_IMAGE" --gtid-mode=ON --enforce-gtid-consistency=ON --server-id=12 --partial-revokes=ON --local-infile=1 >/dev/null
for _ in $(seq 1 180); do
    docker exec "$ID-tgt" mysql -uroot -proot -h127.0.0.1 -e 'SELECT 1' >/dev/null 2>&1 && break
    sleep 2
done
docker exec "$ID-tgt" mysql -uroot -proot -h127.0.0.1 -e "CREATE USER 'bk'@'%' IDENTIFIED BY 'bk-pass'; GRANT ALL PRIVILEGES ON *.* TO 'bk'@'%' WITH GRANT OPTION; RESET BINARY LOGS AND GTIDS;"
docker run --rm "${JOBSEC[@]}" "${JOBMNT[@]}" -v "$WORK/aws:/aws:ro" -e HOME=/home/mysqlsh -e BLOODRAVEN_TERMINATION_LOG=/tmp/termination-log \
    -e "BLOODRAVEN_MYSQL_HOST=$ID-tgt:3306" -e BLOODRAVEN_MYSQL_CREDS_DIR=/creds -e BLOODRAVEN_AWS_CREDS_DIR=/aws \
    -e BLOODRAVEN_INPUT_URL=backups/bk2 -e BLOODRAVEN_S3_BUCKET=backup-image-check -e "BLOODRAVEN_S3_ENDPOINT_OVERRIDE=http://$ID-s3:9000" \
    -e 'BLOODRAVEN_LOAD_OPTIONS={"threads":4,"updateGtidSet":"replace","skipBinlog":true}' \
    --entrypoint mysqlsh "$LOAD_IMAGE" --no-defaults --no-wizard --py -f /scripts/restore.py 2>&1 | grep -E 'BLOODRAVEN_|rror'
src=$(docker exec "$ID-src" mysql -uroot -proot -h127.0.0.1 -N -B -e 'CHECKSUM TABLE app.t; SELECT c FROM app.v' 2>/dev/null)
tgt=$(docker exec "$ID-tgt" mysql -uroot -proot -h127.0.0.1 -N -B -e 'CHECKSUM TABLE app.t; SELECT c FROM app.v' 2>/dev/null)
echo "source: $(echo $src)"; echo "target: $(echo $tgt)"
[[ "$src" == "$tgt" ]]
log "PASS"
