#!/usr/bin/env bash
#
# bloodraven-doctor: follower-first GTID divergence audit.
#
# For every follower of a Bloodraven MySQL failover group, reports whether it
# holds transactions the confirmed primary lacks:
#
#   1. read the follower's @@server_uuid and @@GLOBAL.gtid_executed FIRST;
#   2. then, ON THE PRIMARY, SELECT GTID_SUBTRACT('<follower set>', @@GLOBAL.gtid_executed).
#
# A follower's set only grows with transactions that are on the primary
# first, so whatever the subtraction leaves is history the primary never had.
# Reading in the other order would report a transaction the follower applied
# between the reads. The result is UNKNOWN (never CLEAN) when a read fails,
# the primary is not confirmed writable, or either server's server_uuid
# changed between the reads.
#
# Healthy replication threads prove nothing here: a divergent replica can
# keep applying the primary's new transactions until a conflicting row
# stops it (issue #202).
#
# Read-only: issues SELECTs only.
#
# Results count only when status.topologyGeneration is readable and
# unchanged across the audit; otherwise every result is UNKNOWN.
#
# Uses the full resource name mysqlfailovergroups.shipstream.io, so it also
# works against a CRD from before the "mfg" short name existed.
#
# Exit status: 0 every follower CLEAN; 2 at least one DIVERGENT; 3 none
# divergent but at least one UNKNOWN; 1 usage or discovery error.
#
# With --manifest <file> (repeatable), it also prints the PITR evidence in
# plaintext archive manifests (manifest-<site>.json, fetched by you from the
# archive prefix): each site's Divergent rows and promotion records, and the
# candidate excludeGtids set for a restore or verification whose window holds
# those transactions. Encrypted archives' manifests are BRV1 ciphertext and
# are reported as unreadable. Requires jq.
#
set -uo pipefail

NAMESPACE=""
MFG_NAME=""
MANIFESTS=()

usage() {
    echo "Usage: $0 [-n <namespace>] [<mysql-failover-group>]"
    echo "Follower-first audit: does any follower hold transactions the primary lacks?"
    echo "  --manifest <file>  also print Divergent rows and promotion records from a plaintext"
    echo "                     PITR manifest-<site>.json (repeatable; needs jq)"
    echo "Exit: 0 all CLEAN, 2 a follower is DIVERGENT, 3 a follower is UNKNOWN, 1 usage/discovery error."
    exit "${1:-0}"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -n|--namespace)
            [[ $# -ge 2 ]] || usage 1
            NAMESPACE="$2"
            shift 2
            ;;
        --manifest)
            [[ $# -ge 2 ]] || usage 1
            MANIFESTS+=("$2")
            shift 2
            ;;
        -h|--help)
            usage 0
            ;;
        *)
            if [[ -z "$MFG_NAME" ]]; then
                MFG_NAME="$1"
                shift
            else
                usage 1
            fi
            ;;
    esac
done

if [[ -z "$NAMESPACE" ]]; then
    NAMESPACE=$(kubectl config view --minify --output 'jsonpath={..namespace}' 2>/dev/null || echo "default")
    [[ -z "$NAMESPACE" ]] && NAMESPACE="default"
fi

if [[ -z "$MFG_NAME" ]]; then
    MFG_NAME=$(kubectl get mysqlfailovergroups.shipstream.io -n "$NAMESPACE" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
    if [[ -z "$MFG_NAME" ]]; then
        echo "❌ No MySQLFailoverGroup found."
        exit 1
    fi
fi

echo "======================================================================="
echo "🧬 Bloodraven Doctor: follower-first GTID divergence audit"
echo "Group: $MFG_NAME | Namespace: $NAMESPACE"
GENERATION_BEFORE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.topologyGeneration}' 2>/dev/null || true)
ACTIVE_SITE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.activeSite}' 2>/dev/null || true)
echo "Topology generation before audit: ${GENERATION_BEFORE:-unavailable}"
echo "Active site (status.activeSite): ${ACTIVE_SITE:-none}"
echo "======================================================================="

SITES=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.spec.sites[*].name}' 2>/dev/null || true)
if [[ -z "$SITES" ]]; then
    echo "❌ Could not read spec.sites for $MFG_NAME."
    exit 1
fi

find_mysql_container() {
    local pod="$1"
    local all_containers
    all_containers=$(kubectl get pod "$pod" -n "$NAMESPACE" -o jsonpath='{.spec.containers[*].name}' 2>/dev/null || echo "")
    for c in $all_containers; do
        [[ "$c" == "mysql" ]] && { echo "$c"; return 0; }
    done
    for c in $all_containers; do
        [[ "$c" == *"mysql"* ]] && { echo "$c"; return 0; }
    done
    echo "$all_containers" | awk '{print $1}'
}

# site_pod prints the single Running pod of a site, or nothing when there is
# none or more than one (a rollout in progress: the answer would be ambiguous).
site_pod() {
    local site="$1" pods
    # name<TAB>deletionTimestamp; a terminating pod still reports Running.
    pods=$(kubectl get pods -n "$NAMESPACE" \
        -l "app.kubernetes.io/name=mysql,app.kubernetes.io/instance=$MFG_NAME,bloodraven.shipstream.io/site=$site" \
        --field-selector=status.phase=Running \
        -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.metadata.deletionTimestamp}{"\n"}{end}' 2>/dev/null \
        | awk -F'\t' 'NF && $2 == "" {print $1}' || true)
    if [[ $(printf '%s\n' "$pods" | grep -c .) -eq 1 ]]; then
        printf '%s' "$pods"
    fi
}

# run_sql <pod> <sql>: one batch row, tab-separated, as root through the
# pod's own MYSQL_ROOT_PASSWORD. Fails (non-zero) on any error.
run_sql() {
    local pod="$1" sql="$2" container
    container=$(find_mysql_container "$pod")
    kubectl exec -n "$NAMESPACE" "$pod" -c "$container" -- \
        sh -c 'MYSQL_PWD="${MYSQL_ROOT_PASSWORD:-}" exec mysql -uroot -N -B -e "$1"' sh "$sql" 2>/dev/null
}

# The channel through which an initFromBackup restore replays archived binary
# logs. It is not the site's replication.
REPLAY_CHANNEL="bloodraven_pitr"

# replica_status <pod>: SHOW REPLICA STATUS in the vertical format, one record
# for each replication channel.
replica_status() {
    local pod="$1" container
    container=$(find_mysql_container "$pod")
    kubectl exec -n "$NAMESPACE" "$pod" -c "$container" -- \
        sh -c 'MYSQL_PWD="${MYSQL_ROOT_PASSWORD:-}" exec mysql -uroot -E -e "SHOW REPLICA STATUS"' sh 2>/dev/null
}

# replica_status_field <pod> <field>: one field of the site's replication,
# found by name. Empty when the pod has no channel but the replay channel, or
# cannot be read.
replica_status_field() {
    local pod="$1" field="$2"
    replica_status "$pod" | awk -v k="$field:" -v replay="$REPLAY_CHANNEL" '
        function record() { if (found && channel != replay && !done) { print value; done = 1 } found = 0; channel = ""; value = "" }
        /^\*+ [0-9]+\. row \*+$/ { record() }
        $1 == k { value = $2; found = 1 }
        $1 == "Channel_Name:" { channel = tolower($2) }
        END { record() }'
}

# report_replay_channel <site> <pod>: whether the replay channel is there.
report_replay_channel() {
    local site="$1" pod="$2" phase
    replica_status "$pod" | awk -v replay="$REPLAY_CHANNEL" '$1 == "Channel_Name:" && tolower($2) == replay { found = 1 } END { exit !found }' || return 0
    phase=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.restore.phase}' 2>/dev/null || true)
    if [[ -n "$phase" && "$phase" != "Succeeded" ]]; then
        echo "   REPLAY CHANNEL: $site has the replication channel $REPLAY_CHANNEL of its initFromBackup restore (status.restore.phase=$phase)."
        echo "      The restore Job or the operator removes it. Do not touch it, and do not run a STOP, START or RESET REPLICA without a channel name here."
    else
        echo "   🟠 ORPHANED REPLAY CHANNEL: $site has the replication channel $REPLAY_CHANNEL, but no initFromBackup restore is in progress."
        echo "      The operator does not configure or start replication on this site until it is gone; a promotion removes it (Event RestoreReplayChannelOrphaned, playbook 67)."
    fi
}

# binlog_at_or_past <file> <pos> <want-file> <want-pos>: true when the
# binary log coordinates file:pos are at or beyond want-file:want-pos of
# the same log (the numeric suffix orders the files).
binlog_at_or_past() {
    local file="$1" pos="$2" want_file="$3" want_pos="$4"
    [[ -n "$file" && -n "$want_file" && "${file%.*}" == "${want_file%.*}" ]] || return 1
    [[ "${file##*.}" =~ ^[0-9]+$ && "${want_file##*.}" =~ ^[0-9]+$ && "$pos" =~ ^[0-9]+$ && "$want_pos" =~ ^[0-9]+$ ]] || return 1
    local seq=$((10#${file##*.})) want_seq=$((10#${want_file##*.}))
    (( seq > want_seq || (seq == want_seq && pos >= want_pos) ))
}

# GTID sets contain only UUIDs, tags, interval numbers and separators.
valid_gtid_set() {
    [[ "$1" =~ ^[A-Za-z0-9_:,\ -]*$ ]]
}

PRIMARY_POD=""
PRIMARY_PROBLEM=""
if [[ -z "$ACTIVE_SITE" ]]; then
    PRIMARY_PROBLEM="status.activeSite is empty: there is no confirmed primary to compare against"
else
    PRIMARY_POD=$(site_pod "$ACTIVE_SITE")
    if [[ -z "$PRIMARY_POD" ]]; then
        PRIMARY_PROBLEM="no single Running pod for active site $ACTIVE_SITE"
    else
        PRIMARY_RO=$(run_sql "$PRIMARY_POD" "SELECT @@GLOBAL.read_only" || true)
        if [[ "$PRIMARY_RO" != "0" ]]; then
            PRIMARY_PROBLEM="active site $ACTIVE_SITE ($PRIMARY_POD) is not confirmed writable (read_only=${PRIMARY_RO:-unreadable})"
        fi
    fi
fi

CLEAN=0
DIVERGENT=0
UNKNOWN=0

[[ -n "$PRIMARY_POD" ]] && report_replay_channel "$ACTIVE_SITE" "$PRIMARY_POD"

for site in $SITES; do
    [[ "$site" == "$ACTIVE_SITE" ]] && continue
    echo ""
    echo "📍 Follower: $site"
    RECORDED_STATE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath="{.status.sites[?(@.name=='$site')].recoveryState}" 2>/dev/null || true)
    RECORDED_GTID=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath="{.status.sites[?(@.name=='$site')].divergentGtid}" 2>/dev/null || true)
    RECORDED_BY=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath="{.status.sites[?(@.name=='$site')].divergenceDetectedBy}" 2>/dev/null || true)
    RECORDED_LOST=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath="{.status.sites[?(@.name=='$site')].lostGtid}" 2>/dev/null || true)
    RECORDED_LOST_TO=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath="{.status.sites[?(@.name=='$site')].lostComparedTo}" 2>/dev/null || true)
    echo "   Operator record: recoveryState=${RECORDED_STATE:-none} divergenceDetectedBy=${RECORDED_BY:-none} divergentGtid=${RECORDED_GTID:-none} lostGtid=${RECORDED_LOST:-none} lostComparedTo=${RECORDED_LOST_TO:-none}"

    if [[ -n "$PRIMARY_PROBLEM" ]]; then
        echo "   ❔ UNKNOWN: $PRIMARY_PROBLEM"
        UNKNOWN=$((UNKNOWN + 1))
        continue
    fi
    FOLLOWER_POD=$(site_pod "$site")
    if [[ -z "$FOLLOWER_POD" ]]; then
        echo "   ❔ UNKNOWN: no single Running pod for $site"
        UNKNOWN=$((UNKNOWN + 1))
        continue
    fi

    report_replay_channel "$site" "$FOLLOWER_POD"

    # Primary identity before the follower read.
    PRIMARY_UUID_BEFORE=$(run_sql "$PRIMARY_POD" "SELECT @@server_uuid" || true)
    # Follower FIRST.
    FOLLOWER_ROW=$(run_sql "$FOLLOWER_POD" "SELECT @@server_uuid, REPLACE(@@GLOBAL.gtid_executed, '\n', '')" || true)
    FOLLOWER_UUID=$(printf '%s' "$FOLLOWER_ROW" | cut -f1)
    FOLLOWER_GTID=$(printf '%s' "$FOLLOWER_ROW" | cut -f2-)
    if [[ -z "$PRIMARY_UUID_BEFORE" || -z "$FOLLOWER_UUID" ]]; then
        echo "   ❔ UNKNOWN: could not read the primary or the follower (auth, restart, or network)"
        UNKNOWN=$((UNKNOWN + 1))
        continue
    fi
    if ! valid_gtid_set "$FOLLOWER_GTID"; then
        echo "   ❔ UNKNOWN: follower gtid_executed is not a GTID set: $FOLLOWER_GTID"
        UNKNOWN=$((UNKNOWN + 1))
        continue
    fi
    # Then the subtraction ON THE PRIMARY.
    PRIMARY_ROW=$(run_sql "$PRIMARY_POD" "SELECT @@server_uuid, @@GLOBAL.read_only, REPLACE(GTID_SUBTRACT('$FOLLOWER_GTID', @@GLOBAL.gtid_executed), '\n', '')" || true)
    PRIMARY_UUID_AFTER=$(printf '%s' "$PRIMARY_ROW" | cut -f1)
    PRIMARY_RO_AFTER=$(printf '%s' "$PRIMARY_ROW" | cut -f2)
    EXTRA=$(printf '%s' "$PRIMARY_ROW" | cut -f3-)
    FOLLOWER_UUID_AFTER=$(run_sql "$FOLLOWER_POD" "SELECT @@server_uuid" || true)

    if [[ -z "$PRIMARY_ROW" ]]; then
        echo "   ❔ UNKNOWN: GTID_SUBTRACT on the primary failed"
        UNKNOWN=$((UNKNOWN + 1))
        continue
    fi
    if [[ "$PRIMARY_UUID_BEFORE" != "$PRIMARY_UUID_AFTER" || "$FOLLOWER_UUID" != "$FOLLOWER_UUID_AFTER" ]]; then
        echo "   ❔ UNKNOWN: a server was replaced during the audit (server_uuid changed); repeat it"
        UNKNOWN=$((UNKNOWN + 1))
        continue
    fi
    if [[ "$PRIMARY_RO_AFTER" != "0" ]]; then
        echo "   ❔ UNKNOWN: the primary turned read-only during the audit; repeat it once authority settles"
        UNKNOWN=$((UNKNOWN + 1))
        continue
    fi

    echo "   follower server_uuid: $FOLLOWER_UUID"
    echo "   follower gtid_executed: $FOLLOWER_GTID"
    # What the follower lacks of the transactions it issued itself.
    # Whatever the primary holds under the follower's server_uuid was
    # committed on the follower first. The follower's receiver drops
    # events with its own server_id, so transactions the primary received
    # from it by replication never come back that way. Transactions that
    # were replayed onto the primary from a decoded binary log
    # (mysqlbinlog | mysql) carry the primary's server_id and do replicate,
    # so for a follower whose channel runs a deficit may be lag: it is a
    # loss only if it is still there once the follower's applier has
    # executed the primary's binary log past the point at which the
    # primary held the transactions. Only the current server_uuid is
    # checked here, against the primary; the operator also compares under
    # the earlier ones it recorded (annotation
    # bloodraven.shipstream.io/server-uuid-history), and with every other
    # site.
    MISSING=$(run_sql "$PRIMARY_POD" "SELECT REPLACE(GTID_SUBTRACT(@@GLOBAL.gtid_executed, '$FOLLOWER_GTID'), '\n', '')" || true)
    OWN_LOST=$(printf '%s' "$MISSING" | tr ',' '\n' | grep -i "^${FOLLOWER_UUID}:" | paste -sd, - || true)
    OWN_VERDICT=""
    if [[ -n "$OWN_LOST" ]]; then
        OWN_VERDICT="lost"
        IO_RUNNING=$(replica_status_field "$FOLLOWER_POD" Replica_IO_Running || true)
        SQL_RUNNING=$(replica_status_field "$FOLLOWER_POD" Replica_SQL_Running || true)
        if [[ "$IO_RUNNING" == "Yes" && "$SQL_RUNNING" == "Yes" ]]; then
            # The primary's coordinates with its set, then the follower's
            # applier position, then what the follower still lacks of that
            # set.
            PRIMARY_LOG=$(run_sql "$PRIMARY_POD" "SHOW BINARY LOG STATUS" || true)
            PRIMARY_FILE=$(printf '%s' "$PRIMARY_LOG" | cut -f1)
            PRIMARY_POS=$(printf '%s' "$PRIMARY_LOG" | cut -f2)
            PRIMARY_SET=$(printf '%s' "$PRIMARY_LOG" | cut -f5- | sed 's/\\n//g' | tr -d '\n ')
            EXEC_FILE=$(replica_status_field "$FOLLOWER_POD" Relay_Source_Log_File || true)
            EXEC_POS=$(replica_status_field "$FOLLOWER_POD" Exec_Source_Log_Pos || true)
            if [[ -z "$PRIMARY_FILE" ]] || ! valid_gtid_set "$PRIMARY_SET"; then
                OWN_VERDICT="lost-unchecked"
            elif binlog_at_or_past "$EXEC_FILE" "$EXEC_POS" "$PRIMARY_FILE" "$PRIMARY_POS"; then
                STILL=$(run_sql "$FOLLOWER_POD" "SELECT REPLACE(GTID_SUBTRACT('$PRIMARY_SET', @@GLOBAL.gtid_executed), '\n', '')" || true)
                OWN_LOST=$(printf '%s' "$STILL" | tr ',' '\n' | grep -i "^${FOLLOWER_UUID}:" | paste -sd, - || true)
                [[ -n "$OWN_LOST" ]] || OWN_VERDICT="applied"
            else
                OWN_VERDICT="lag"
            fi
        fi
    fi
    case "$OWN_VERDICT" in
    lost|lost-unchecked)
        echo "   🟠 OWN TRANSACTIONS LOST: $site lacks transactions it issued itself that the primary ($ACTIVE_SITE) holds:"
        echo "      $OWN_LOST"
        if [[ "$IO_RUNNING" == "Yes" && "$SQL_RUNNING" == "Yes" && "$OWN_VERDICT" == "lost" ]]; then
            echo "      Its applier has executed the primary's binary log past $PRIMARY_FILE:$PRIMARY_POS, where the primary held them:"
            echo "      its receiver dropped them (they carry its own server_id), and replication cannot return them."
        elif [[ "$OWN_VERDICT" == "lost-unchecked" ]]; then
            echo "      The primary's binary log position could not be read, so this was not checked against replication lag."
        else
            echo "      Its replication from the primary is not running, so nothing is delivering them. (Had they been replayed onto"
            echo "      the primary from a decoded binary log, replication would deliver them; the GTID sets cannot tell.)"
        fi
        echo "      Promoted it would issue these GTIDs again. The operator reclones the site"
        echo "      (recoveryState=RecloneRequired); by hand: kubectl bloodraven reclone $MFG_NAME $site -n $NAMESPACE --cold"
        if [[ -z "$RECORDED_LOST" ]]; then
            echo "      The operator has not recorded this yet (an operator release without this check, or its first comparison is pending)."
        fi
        ;;
    lag)
        echo "   🟡 BEHIND, NOT LOST (so far): $site lacks transactions under its own server_uuid that the primary ($ACTIVE_SITE) holds:"
        echo "      $OWN_LOST"
        echo "      Its replication runs and its applier ($EXEC_FILE:$EXEC_POS) has not reached the primary's position ($PRIMARY_FILE:$PRIMARY_POS)."
        echo "      This is what a replay of its transactions onto the primary looks like (mysqlbinlog | mysql): it receives them"
        echo "      like any other transaction. Run the audit again once it has caught up; the operator reports nothing until then."
        ;;
    applied)
        echo "   $site was behind on transactions under its own server_uuid and has applied them since the first read: not a loss."
        ;;
    esac
    if [[ -z "$OWN_VERDICT" || "$OWN_VERDICT" == "applied" || "$OWN_VERDICT" == "lag" ]] && [[ -n "$RECORDED_LOST" ]]; then
        echo "   The operator records lostGtid for $site (lostComparedTo: ${RECORDED_LOST_TO:-not stored}), but the primary holds nothing $site issued under its current server_uuid and provably lacks."
        echo "      Either the loss is under an earlier server_uuid of the site, or another site holds them and the primary does not"
        echo "      (the OwnTransactionsLost condition names it: $site keeps replicating, is not promoted, and is not recloned automatically;"
        echo "      the report ends once every other site answers and none holds them),"
        echo "      or the site was just recloned and the record clears within ~30s."
    fi
    if [[ -z "$EXTRA" ]]; then
        echo "   ✅ CLEAN: $site holds no transactions the primary ($ACTIVE_SITE) lacks"
        CLEAN=$((CLEAN + 1))
        if [[ "$RECORDED_STATE" == "RecoveryBlocked" ]]; then
            echo "      The operator still records a block; its next audit (within ~30s) clears it."
        fi
    else
        echo "   🔴 DIVERGENT: $site holds transactions the primary ($ACTIVE_SITE) lacks:"
        echo "      $EXTRA"
        DIVERGENT=$((DIVERGENT + 1))
        if [[ "$RECORDED_STATE" != "RecoveryBlocked" ]]; then
            echo "      The operator has not recorded this yet (operator older than v1.6.0, or its first audit is pending)."
        fi
    fi
done

GENERATION_AFTER=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.topologyGeneration}' 2>/dev/null || true)
echo ""
echo "Topology generation after audit: ${GENERATION_AFTER:-unavailable}"
# Every result was read against one authority only if the topology
# generation is known and unchanged; otherwise nothing above is verified.
if [[ -z "$GENERATION_BEFORE" || -z "$GENERATION_AFTER" ]]; then
    echo "WARNING: Topology stability could not be confirmed (status.topologyGeneration unavailable). Results are UNKNOWN; repeat after stabilization; do not resume deployment DDL."
    UNKNOWN=$((UNKNOWN + CLEAN + DIVERGENT))
    CLEAN=0
    DIVERGENT=0
elif [[ "$GENERATION_BEFORE" != "$GENERATION_AFTER" ]]; then
    echo "WARNING: Topology changed during this audit. Results are UNKNOWN; repeat after stabilization; do not resume deployment DDL."
    UNKNOWN=$((UNKNOWN + CLEAN + DIVERGENT))
    CLEAN=0
    DIVERGENT=0
fi

# Operator-side failover evidence: the set the last promoted candidate had
# when it began accepting writes. Archived transactions outside it that were
# committed before that promotion were lost at it.
LAST_TARGET=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.lastFailover.target}' 2>/dev/null || true)
PROMOTION_GTID=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.lastFailover.promotionGtidExecuted}' 2>/dev/null || true)
if [[ -n "$LAST_TARGET" ]]; then
    echo ""
    echo "Last promotion: $LAST_TARGET at $(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.lastFailover.time}' 2>/dev/null || true) with gtid_executed=${PROMOTION_GTID:-unknown}"
fi

if [[ ${#MANIFESTS[@]} -gt 0 ]]; then
    echo ""
    echo "======================================================================="
    echo "PITR manifest evidence"
    echo "======================================================================="
    if ! command -v jq >/dev/null 2>&1; then
        echo "jq is required for --manifest."
    else
        CANDIDATES=()
        for m in "${MANIFESTS[@]}"; do
            echo ""
            if ! jq -e 'type == "object"' "$m" >/dev/null 2>&1; then
                echo "📄 $m: not readable JSON (an encrypted archive's manifest is BRV1 ciphertext)"
                continue
            fi
            jq -r '"📄 site=\(.site // "?") version=\(.version // "?") archiveId=\(.archiveId // "")" +
                (if .historyIntegrity then "\n   historyIntegrity: \(.historyIntegrity.violation) (\(.historyIntegrity.detail)) at \(.historyIntegrity.at); this site cannot certify history (playbook 40)" else "" end) +
                (if (.epoch.resetReason // "") != "" then "\n   epoch.resetReason: \(.epoch.resetReason); every restore refuses PITRArchiveHistoryReset" else "" end)' "$m"
            echo "   Records (kind serverUuid serverId observedAt probeInterval gtidExecuted [readOnlyGtidExecuted] [promotionGtidExecuted] [confirmedAt +confirmedGtidAdded]):"
            jq -r '(.promotions // [])[] | "     \(.kind // "Promotion") \(.serverUuid) \(.serverId) \(.observedAt) \(.probeInterval // "unknown") \(.gtidExecuted)" + (if (.readOnlyGtidExecuted // "") != "" then " [read-only before: \(.readOnlyGtidExecuted)]" else "" end) + (if (.promotionGtidExecuted // "") != "" then " [promotion set: \(.promotionGtidExecuted)]" else "" end) + (if (.confirmedAt // "") != "" then " [confirmed at \(.confirmedAt): +\(.confirmedGtidAdded // "")]" else "" end)' "$m"
            echo "   Divergent rows (name id missingGtids):"
            jq -r '(.divergent // [])[] | "     \(.name) \(.id // "legacy") \(.missingGtids)"' "$m"
            echo "   Quarantined rows (name id at reason [missingGtids]):"
            jq -r '(.quarantined // [])[] | "     \(.entry.name) \(.entry.id // "legacy") \(.at) \(.reason)" + (if .divergent then " [divergent: \(.divergent.missingGtids)]" else "" end)' "$m"
            # Candidates come from active and quarantined Divergent rows: a
            # quarantined lost tail still needs excluding. Each set is
            # checked before it reaches the printed SQL (the manifest is
            # archive content, not trusted input).
            while IFS=$'\t' read -r where set; do
                [[ -z "$where" ]] && continue
                if [[ -z "$set" ]]; then
                    continue
                elif valid_gtid_set "$set" && [[ "$set" == *:* ]]; then
                    CANDIDATES+=("$set")
                else
                    echo "   ⚠️  $where: missingGtids is not a GTID set, not used: $(printf '%q' "$set")"
                fi
            done < <(jq -r '((.divergent // [])[] | ["divergent row \(.name)", (.missingGtids | if type == "string" then . else tojson end)]),
                            ((.quarantined // [])[] | select(.divergent) | ["quarantined row \(.entry.name)", (.divergent.missingGtids | if type == "string" then . else tojson end)])
                            | @tsv' "$m")
        done
        if [[ ${#CANDIDATES[@]} -gt 0 ]]; then
            JOINED=$(IFS=,; printf '%s' "${CANDIDATES[*]}")
            echo ""
            echo "Candidate excludeGtids (union of the active and quarantined Divergent rows' missingGtids):"
            echo "   $JOINED"
            echo "   Prefer the exact set the refusal printed: PITRArchiveDivergentHistory (and a"
            echo "   latest-mode loss refusal) prints it as BLOODRAVEN_PITR_DIVERGENT_SET gtids= in"
            echo "   the restore Job's log and coverage.json. This union is wider: use only the part"
            echo "   inside the restore window. excludeGtids must not intersect the dump's own GTID"
            echo "   set B (gtidExecuted in the dump's @.json; decrypt it first for an encrypted"
            echo "   backup), which can hold more than MysqlBackup status.gtidExecuted. Drop what the"
            echo "   dump holds with, on any server:"
            echo "     SELECT GTID_SUBTRACT('$JOINED', '<gtidExecuted from the dump's @.json>');"
            echo "   A backup taken after the loss needs no exclusion. See playbook 42."
        fi
    fi
fi

echo ""
echo "Summary: clean=$CLEAN divergent=$DIVERGENT unknown=$UNKNOWN"
echo "======================================================================="
echo "💡 Interpretation Guide:"
echo " - CLEAN proves only that the follower's set (as read) is contained in the"
echo "   primary's. It says nothing about lag or row contents."
echo " - DIVERGENT: the listed transactions exist only on the follower. A divergent"
echo "   replica can keep replicating with healthy IO/SQL threads; thread health is"
echo "   not a containment proof. Ordered updates and planned failovers will not"
echo "   promote it. Preserve the events first:"
echo "     mysqlbinlog --include-gtids='<set>' <binlog files on the follower>"
echo "   then either discard them:  kubectl bloodraven reclone $MFG_NAME <site> -n $NAMESPACE"
echo "   or keep them: replay the decoded events on the primary. The primary logs them with its own"
echo "   server_id, so every replica receives them, also the site that issued them. While the replay"
echo "   runs that site reads BEHIND, NOT LOST here, and the operator reports nothing about it."
echo "   Committing empty transactions on the primary (per GTID: SET GTID_NEXT='<uuid>:<n>';"
echo "   BEGIN; COMMIT; then SET GTID_NEXT='AUTOMATIC') only ACCEPTS the divergence: the"
echo "   replica keeps rows the primary lacks and becomes promotable again, and a later"
echo "   promotion makes those rows authoritative. See playbook 33."
echo " - UNKNOWN is not CLEAN. Fix the reason shown and run the audit again."
echo "======================================================================="

if [[ $DIVERGENT -gt 0 ]]; then
    exit 2
fi
if [[ $UNKNOWN -gt 0 ]]; then
    exit 3
fi
exit 0
