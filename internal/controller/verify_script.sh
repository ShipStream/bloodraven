#!/usr/bin/env bash
# Bloodraven verification script. Runs inside a MysqlBackupVerification
# Job. Bootstraps an ephemeral mysqld on a dedicated emptyDir, waits for
# it to accept connections, delegates the actual loadDump to the shared
# restore.py script (via BLOODRAVEN_MYSQL_HOST=127.0.0.1), optionally
# replays archived binlogs on top, optionally runs a scalar sanity
# query, then shuts mysqld down. Exits non-zero on the first failing
# phase.
#
# The emptyDir is always dedicated per verification run; the datadir is
# initialized the first time this script runs (should be every time
# since the emptyDir is fresh, but we guard for retries). We skip the
# privilege-tables recreate on subsequent runs by checking for the
# mysql directory under the datadir.
#
# Required env:
#   BLOODRAVEN_DATA_DIR     datadir path (/var/lib/mysql; an fsGroup-writable
#                           emptyDir is mounted here).
#   BLOODRAVEN_RUN_DIR      mysqld socket/pid dir (/run/mysqld; emptyDir).
#   BLOODRAVEN_SCRIPTS_DIR  mounted scripts ConfigMap (restore.py lives
#                           at $BLOODRAVEN_SCRIPTS_DIR/restore.py).
#
# Optional Phase-2 env:
#   BLOODRAVEN_VERIFY_PITR_MODE           none|latest|timestamp
#   BLOODRAVEN_PITR_LOCAL_DIR             where pitr-download init
#                                         container dropped binlogs
#   BLOODRAVEN_PITR_MODE, BLOODRAVEN_PITR_STOP_DATETIME, ...
#                                         the replay request restore.py
#                                         reads (see restore_script.py)
#   BLOODRAVEN_VERIFY_SANITY_QUERY        scalar SELECT to run post-load
#   BLOODRAVEN_VERIFY_SANITY_MAX_SECONDS  sanity client-side timeout (s)
#   BLOODRAVEN_VERIFY_SANITY_MIN_ROWS     fail if an integer scalar < this
#                                         value (spec.sanityCheck.minResult)
#
# All other env forwarded to restore.py (BLOODRAVEN_INPUT_URL,
# BLOODRAVEN_LOAD_OPTIONS, BLOODRAVEN_MYSQL_CREDS_DIR, BLOODRAVEN_S3_*,
# etc.) are inherited from the container spec.

set -euo pipefail

# MOUNT_DIR is /var/lib/mysql and RUN_DIR is /run/mysqld — not arbitrary.
# Where the stock mysqld AppArmor profile is loaded on the node it attaches
# to a containerized mysqld by binary path (/usr/sbin/mysqld), confining the
# datadir to /var/lib/mysql/** and the unix socket to /run/mysqld/. With the
# verification keyring (the normal path, see below) mysqld runs from a copy
# under RUN_DIR, which that profile does not match; the stock-binary fallback
# still runs /usr/sbin/mysqld in place, so the paths stay profile-compliant
# for both. mysqld --initialize also refuses to initialize into a
# pre-existing directory (errno 17 EEXIST), so the real datadir is a
# subdirectory mysqld creates itself under MOUNT_DIR. The errlog stays under
# MOUNT_DIR (allowed); the socket/pid go under RUN_DIR (the image's
# /run/mysqld is read-only without this emptyDir).
MOUNT_DIR="${BLOODRAVEN_DATA_DIR:-/var/lib/mysql}"
RUN_DIR="${BLOODRAVEN_RUN_DIR:-/run/mysqld}"
DATA_DIR="${MOUNT_DIR}/data"
SCRIPTS_DIR="${BLOODRAVEN_SCRIPTS_DIR:-/scripts}"
SOCKET="${RUN_DIR}/mysqld.sock"
ERRLOG="${MOUNT_DIR}/mysqld.err"

log() { printf '[verify] %s\n' "$*"; }
# The controller reads failures and the PITR verdict from the termination
# message, so explicit failures record a compact reason there.
TERMINATION_LOG="${BLOODRAVEN_TERMINATION_LOG:-/dev/termination-log}"
fail() {
    local rc=$1
    shift
    local message="$*"
    log "$message"
    printf '%s' "${message:0:3072}" >"$TERMINATION_LOG" 2>/dev/null || true
    exit "$rc"
}

# Match backupmeta.EscapeValue and Python's urllib.parse.quote safe set.
escape_sentinel_token() {
    local LC_ALL=C value="$1" out="" c hex i
    for ((i=0; i<${#value}; i++)); do
        c="${value:i:1}"
        case "$c" in
            [a-zA-Z0-9._~/:,@-]) out+="$c" ;;
            *) printf -v hex '%%%02X' "'$c"; out+="$hex" ;;
        esac
    done
    printf '%s' "$out"
}

# int_lt A B succeeds when the signed decimal integer A is less than B.
# It compares digit strings, so a BIGINT UNSIGNED result beyond the shell's
# 64-bit arithmetic is still ordered correctly.
int_lt() {
    local a="$1" b="$2" sa=1 sb=1
    [[ "$a" == -* ]] && { sa=-1; a="${a#-}"; }
    [[ "$b" == -* ]] && { sb=-1; b="${b#-}"; }
    a="${a#"${a%%[!0]*}"}"; b="${b#"${b%%[!0]*}"}"
    [[ -z "$a" ]] && sa=1
    [[ -z "$b" ]] && sb=1
    if (( sa != sb )); then
        (( sa < sb ))
        return
    fi
    local cmp=0
    if (( ${#a} != ${#b} )); then
        (( ${#a} < ${#b} )) && cmp=-1 || cmp=1
    elif [[ "$a" < "$b" ]]; then
        cmp=-1
    elif [[ "$a" > "$b" ]]; then
        cmp=1
    fi
    (( cmp * sa < 0 ))
}

cleanup_mysqld() {
    if [[ -n "${MYSQLD_PID:-}" ]] && kill -0 "$MYSQLD_PID" 2>/dev/null; then
        log "shutting down mysqld (pid=$MYSQLD_PID)"
        mysqladmin --socket="$SOCKET" --user=root shutdown >/dev/null 2>&1 || true
        wait "$MYSQLD_PID" 2>/dev/null || true
    fi
}
trap cleanup_mysqld EXIT

mkdir -p "$MOUNT_DIR"

# Logical dumps retain ENCRYPTION='Y' DDL. When the image ships
# component_keyring_file, run mysqld with a fresh verification keyring (never
# the source server's escrow keyring) so those tables can be created. The
# same MySQL/AppArmor quirks are handled by the production launcher in
# internal/controller/encryption.go (encryptionMysqlLauncher); keep the two in
# step when a MySQL or profile workaround changes.
#
# The component is not mandatory: a custom spec.backup.image without it keeps
# verifying unencrypted dumps exactly as before, with a warning here and
# MySQL's own error if the dump does contain encrypted tables.
KEYRING_REASON=""
HELP_ERR="$MOUNT_DIR/mysqld-help.err"

prepare_verification_keyring() {
    local help plugin_dir basedir original plugin
    original="$(command -v mysqld)" || { KEYRING_REASON="mysqld not found in PATH"; return 1; }
    if ! help="$("$original" --no-defaults --verbose --help 2>"$HELP_ERR")"; then
        KEYRING_REASON="mysqld --verbose --help failed: $(tail -n 5 "$HELP_ERR" 2>/dev/null)"
        return 1
    fi
    plugin_dir="$(awk '$1 == "plugin-dir" {print $2; exit}' <<<"$help")"
    basedir="$(awk '$1 == "basedir" {print $2; exit}' <<<"$help")"
    if [[ -z "$plugin_dir" || -z "$basedir" ]]; then
        KEYRING_REASON="could not parse plugin-dir/basedir from mysqld --verbose --help: $(tail -n 5 "$HELP_ERR" 2>/dev/null)"
        return 1
    fi
    if [[ ! -r "$plugin_dir/component_keyring_file.so" ]]; then
        KEYRING_REASON="component_keyring_file.so not found in $plugin_dir"
        return 1
    fi
    mkdir -p "$RUN_DIR/plugins" || { KEYRING_REASON="cannot create $RUN_DIR/plugins"; return 1; }
    for plugin in "$plugin_dir"/*; do
        ln -sf "$plugin" "$RUN_DIR/plugins/$(basename "$plugin")" \
            || { KEYRING_REASON="cannot link $plugin into $RUN_DIR/plugins"; return 1; }
    done
    cp "$original" "$RUN_DIR/mysqld-verify" \
        || { KEYRING_REASON="cannot copy $original to $RUN_DIR"; return 1; }
    printf '%s\n' '{"components":"file://component_keyring_file"}' > "$RUN_DIR/mysqld-verify.my" \
        || { KEYRING_REASON="cannot write $RUN_DIR/mysqld-verify.my"; return 1; }
    rm -f "$RUN_DIR/plugins/component_keyring_file.cnf"
    printf '{"path":"%s/verification-keyring","read_only":false}\n' "$MOUNT_DIR" \
        > "$RUN_DIR/plugins/component_keyring_file.cnf" \
        || { KEYRING_REASON="cannot write the verification keyring configuration"; return 1; }
    # A noexec $RUN_DIR (hardened nodes) would make the copy unrunnable.
    if ! "$RUN_DIR/mysqld-verify" --version >/dev/null 2>"$HELP_ERR"; then
        KEYRING_REASON="cannot execute $RUN_DIR/mysqld-verify (noexec volume?): $(tail -n 5 "$HELP_ERR" 2>/dev/null)"
        return 1
    fi
    MYSQLD=("$RUN_DIR/mysqld-verify" "--basedir=$basedir" "--plugin-dir=$RUN_DIR/plugins")
}

MYSQLD=(mysqld)
if prepare_verification_keyring; then
    log "using ephemeral verification keyring (component_keyring_file)"
else
    MYSQLD=(mysqld)
    log "WARNING: verification keyring unavailable: $KEYRING_REASON"
    log "WARNING: starting stock mysqld; dumps containing ENCRYPTION='Y' tables will fail to restore"
fi

if [[ ! -d "${DATA_DIR}/mysql" ]]; then
    # Remove any partial datadir left by a prior Job attempt so mysqld can
    # create $DATA_DIR fresh — it refuses a pre-existing directory.
    rm -rf "$DATA_DIR"
    log "initializing ephemeral datadir at $DATA_DIR"
    # Do NOT pass --user=mysql: the pod already pins a fixed non-root
    # identity (uid/gid 27) via the pod SecurityContext, and mysqld cannot
    # switch users as a non-root process anyway. Running as the container
    # identity is correct. (InnoDB also writes a temp file under /tmp during
    # --initialize, which is why /tmp is a writable emptyDir.)
    "${MYSQLD[@]}" --initialize-insecure \
        --datadir="$DATA_DIR" \
        --log-error="$ERRLOG"
fi

log "starting ephemeral mysqld"
# Socket and pid file live under RUN_DIR (/run/mysqld) — the only socket
# path the stock mysqld AppArmor profile permits, and writable here only
# because we mount a fresh emptyDir there. mysqlx is disabled outright
# since nothing in the verify path uses the X protocol.
#
# --gtid-mode=ON --enforce-gtid-consistency=ON make this ephemeral verify
# mysqld mirror the production restore target (#101). The PITR replay
# stages only the plan's segment files and applies each segment with
# `mysqlbinlog --include-gtids=<segment>`; the plan replays every GTID
# exactly once (restore.py's R1/R4 rules), so nothing relies on the server
# skipping duplicates. GTID mode is required because mysqlbinlog's output
# sets SET @@SESSION.GTID_NEXT for every transaction, which a gtid_mode=OFF
# server rejects, and because restore.py proves the loaded baseline (R2)
# and the replayed result (R6) from @@global.gtid_executed. MySQL 8.0
# starts gtid_mode=ON with binary logging disabled, so --skip-log-bin is
# retained alongside the GTID flags. partial_revokes matches the group's
# servers: the replayed binlogs carry the app role's partial revoke on the
# mysql schema, which a server with it OFF rejects.
#
# --innodb-flush-log-at-trx-commit=0: this datadir is discarded, and with
# --skip-log-bin a crash cannot leave gtid_executed ahead of the rows, so
# syncing each commit would only slow the load and the replay down.
"${MYSQLD[@]}" \
    --datadir="$DATA_DIR" \
    --bind-address=127.0.0.1 \
    --socket="$SOCKET" \
    --pid-file="$RUN_DIR/mysqld.pid" \
    --mysqlx=OFF \
    --log-error="$ERRLOG" \
    --skip-log-bin \
    --gtid-mode=ON \
    --enforce-gtid-consistency=ON \
    --partial-revokes=ON \
    --innodb-flush-log-at-trx-commit=0 \
    --skip-replica-start \
    --skip-name-resolve \
    --local-infile=1 &
MYSQLD_PID=$!

log "waiting for mysqld to accept connections"
for _ in $(seq 1 60); do
    if mysqladmin --socket="$SOCKET" --user=root ping >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
if ! mysqladmin --socket="$SOCKET" --user=root ping >/dev/null 2>&1; then
    log "mysqld did not become ready in 60s; errorlog tail:"
    tail -n 50 "$ERRLOG" || true
    exit 1
fi

# `--initialize-insecure` only creates root@localhost, which mysqlsh's
# 127.0.0.1 TCP connection doesn't match. Create root@127.0.0.1 with
# no password so restore.py can connect via BLOODRAVEN_MYSQL_HOST.
# Runs via the unix socket, which root@localhost can use.
log "granting root@127.0.0.1 for TCP loopback access"
mysql --socket="$SOCKET" --user=root <<'SQL'
CREATE USER IF NOT EXISTS 'root'@'127.0.0.1' IDENTIFIED BY '';
GRANT ALL PRIVILEGES ON *.* TO 'root'@'127.0.0.1' WITH GRANT OPTION;
FLUSH PRIVILEGES;
SQL

# Nothing here is recovered after a crash: mysqld runs once and the pod is
# discarded with its datadir. Without the redo log and the doublewrite
# buffer the load writes far less. A server that refuses still verifies,
# only slower.
if REDO_ERR="$(mysql --socket="$SOCKET" --user=root -e 'ALTER INSTANCE DISABLE INNODB REDO_LOG' 2>&1)"; then
    log "disabled the redo log of the ephemeral mysqld"
else
    log "WARNING: could not disable the redo log; the load will be slower: $REDO_ERR"
fi

# The ephemeral root account has no password after --initialize-insecure.
# Point the shared restore.py at it via BLOODRAVEN_MYSQL_HOST and override
# the creds dir with a tmpfs-backed pair of files holding MYSQL_USER=root
# and an empty password. We can't write into the mounted creds dir (it's
# read-only), so stage a fresh one under /tmp.
VERIFY_CREDS_DIR=/tmp/verify-creds
mkdir -p "$VERIFY_CREDS_DIR"
printf 'root' >"$VERIFY_CREDS_DIR/MYSQL_USER"
: >"$VERIFY_CREDS_DIR/MYSQL_PASSWORD"
chmod 0400 "$VERIFY_CREDS_DIR"/MYSQL_*

export BLOODRAVEN_MYSQL_HOST="127.0.0.1:3306"
export BLOODRAVEN_MYSQL_CREDS_DIR="$VERIFY_CREDS_DIR"
# The ephemeral mysqld this restores into is plaintext on loopback and
# has no certificate, so drop the group's TLS wiring for this run.
unset BLOODRAVEN_TLS
unset BLOODRAVEN_TLS_CA_FILE

log "running restore.py against ephemeral mysqld"
# restore.py's success verdict is published only once verification passes.
PITR_VERDICT="$(mktemp /tmp/bloodraven-pitr-verdict.XXXXXX)"
export BLOODRAVEN_PITR_VERDICT_PATH="$PITR_VERDICT"
set +e
RESTORE_LOG="$(mktemp /tmp/bloodraven-restore.XXXXXX.log)"
# --no-defaults (first argument only): the Docker Official Image's
# /etc/my.cnf has a [client] socket that mysqlsh would otherwise connect to
# at start, exiting before restore.py runs (mysqlshScriptCommand).
mysqlsh --no-defaults --no-wizard --py -f "$SCRIPTS_DIR/restore.py" 2>&1 | tee "$RESTORE_LOG"
LOAD_RC=${PIPESTATUS[0]}
set -e

if [[ $LOAD_RC -ne 0 ]]; then
    # restore.py records its PITR refusals itself; keep those.
    if [[ ! -s "$TERMINATION_LOG" ]]; then
        fail "$LOAD_RC" "restore.py exited with rc=$LOAD_RC: $(grep -v '^\s*$' "$RESTORE_LOG" | tail -n 1)"
    fi
    log "restore.py exited with rc=$LOAD_RC"
    exit "$LOAD_RC"
fi

# ---- PITR replay -----------------------------------------------------
# restore.py owns PITR replay for both restore and verification jobs, and
# writes its verdict (the only certificate the controller accepts) to
# $PITR_VERDICT once the replay is proven. A replaying run without one
# fails.
PITR_MODE="${BLOODRAVEN_VERIFY_PITR_MODE:-none}"
if [[ "$PITR_MODE" != "none" && "$PITR_MODE" != "" ]]; then
    if [[ ! -s "$PITR_VERDICT" ]]; then
        fail 1 "PITRCoverageInvalid: PITR mode=$PITR_MODE but restore.py wrote no verdict"
    fi
fi

# ---- Sanity check ----------------------------------------------------
# When spec.sanityCheck.query is set the controller passes it through as
# BLOODRAVEN_VERIFY_SANITY_QUERY. Runs against the ephemeral mysqld with
# a client-side timeout. Emits a sentinel so the reconciler can populate
# status.sanityCheck even on success. Version 2 uses escape_sentinel_token
# to percent-encode values for the reconciler's whitespace-split parser.
SANITY_Q="${BLOODRAVEN_VERIFY_SANITY_QUERY:-}"
if [[ -n "$SANITY_Q" ]]; then
    SANITY_MAX="${BLOODRAVEN_VERIFY_SANITY_MAX_SECONDS:-60}"
    # Unset when spec.sanityCheck.minResult is unset: no floor applies.
    SANITY_MIN="${BLOODRAVEN_VERIFY_SANITY_MIN_ROWS:-}"

    log "running sanity query (timeout=${SANITY_MAX}s, minResult=${SANITY_MIN:-unset})"
    # mysql -B -N renders tab-separated, no header, no pretty borders —
    # ideal for single-column scalar capture. -e escapes `"` in the query
    # via printf %q to avoid tripping on user-quoted literals. timeout
    # wraps mysql so a runaway query can't hold the Job forever. Without
    # --preserve-status, timeout exits 124 when the query ran out of time
    # and mysql's own status otherwise, which is what tells the two apart.
    # Durable evidence that the query started: if the container is killed
    # while it runs (the Job's deadline, an eviction), no completion
    # sentinel is printed, and the controller must not report the query as
    # never run. Every later exit replaces this message: fail() with its
    # reason, success with the PITR verdict or an empty message.
    printf '%s' "SanityCheckInterrupted: the verification ended while the sanity query ran" >"$TERMINATION_LOG" 2>/dev/null || true
    set +e
    START_NS=$(date +%s%N)
    SANITY_OUT=$(timeout "${SANITY_MAX}" \
        mysql --socket="$SOCKET" --user=root -B -N -e "$SANITY_Q" 2>&1)
    SANITY_RC=$?
    END_NS=$(date +%s%N)
    set -e
    DURATION_MS=$(( (END_NS - START_NS) / 1000000 ))

    if [[ $SANITY_RC -eq 124 ]]; then
        printf 'BLOODRAVEN_VERIFY_SANITY_COMPLETE v=2 ran=1 durationMs=%s error=%s\n' \
            "$DURATION_MS" "timeout"
        fail 1 "SanityCheckTimeout: sanity query timed out after ${SANITY_MAX}s"
    fi
    if [[ $SANITY_RC -ne 0 ]]; then
        # Preserve literal underscores and whitespace in diagnostic text.
        ERR_ESC=$(escape_sentinel_token "$SANITY_OUT")
        printf 'BLOODRAVEN_VERIFY_SANITY_COMPLETE v=2 ran=1 durationMs=%s error=%s\n' \
            "$DURATION_MS" "${ERR_ESC:-error}"
        fail "$SANITY_RC" "SanityCheckFailed: sanity query failed rc=$SANITY_RC: $SANITY_OUT"
    fi

    # Scalar capture: first line, first field. Empty result set → 0 rows.
    SCALAR=$(printf '%s' "$SANITY_OUT" | awk 'NR==1 {print $1}')
    if [[ -z "$SCALAR" ]]; then
        SCALAR="0"
    fi

    SCALAR_ESC=$(escape_sentinel_token "$SCALAR")

    # Apply the minResult floor whenever it is set and the scalar parses as
    # a (signed) integer. Non-integer scalars (strings, decimals) pass
    # through unconditionally. The sentinel carries the floor failure so
    # status.sanityCheck reports outcome Failed with the scalar it compared.
    if [[ -n "$SANITY_MIN" ]] && [[ "$SCALAR" =~ ^-?[0-9]+$ ]] && int_lt "$SCALAR" "$SANITY_MIN"; then
        FLOOR_ERR="sanity scalar $SCALAR < minResult $SANITY_MIN"
        printf 'BLOODRAVEN_VERIFY_SANITY_COMPLETE v=2 ran=1 durationMs=%s resultRow=%s error=%s\n' \
            "$DURATION_MS" "$SCALAR_ESC" "$(escape_sentinel_token "$FLOOR_ERR")"
        fail 1 "SanityCheckFailed: $FLOOR_ERR"
    fi
    printf 'BLOODRAVEN_VERIFY_SANITY_COMPLETE v=2 ran=1 durationMs=%s resultRow=%s\n' \
        "$DURATION_MS" "$SCALAR_ESC"
fi

# Publishing the verdict is the last action. restore.py builds it within
# this container's share of the kubelet's termination messages (the same
# BLOODRAVEN_TERMINATION_MESSAGE_LIMIT the controller renders, default
# 3072); a longer one would
# be cut, and a cut verdict must never reach the controller.
if [[ -s "$PITR_VERDICT" ]]; then
    verdict_limit="${BLOODRAVEN_TERMINATION_MESSAGE_LIMIT:-3072}"
    [[ "$verdict_limit" =~ ^[0-9]+$ && "$verdict_limit" -gt 0 ]] || verdict_limit=3072
    (( verdict_limit > 4096 )) && verdict_limit=4096
    verdict_bytes="$(wc -c <"$PITR_VERDICT")"
    if (( verdict_bytes > verdict_limit )); then
        fail 1 "PITRCoverageInvalid: restore.py's verdict is $verdict_bytes bytes, over the $verdict_limit-byte termination message"
    fi
    cat "$PITR_VERDICT" >"$TERMINATION_LOG"
else
    : >"$TERMINATION_LOG" 2>/dev/null || true
fi
log "verification succeeded"
exit 0
