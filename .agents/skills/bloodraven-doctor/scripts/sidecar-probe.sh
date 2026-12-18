#!/usr/bin/env bash
#
# bloodraven-doctor: Deep Sidecar HTTP Endpoint Prober
# Automatically discovers container names dynamically without assuming fixed names.
#
set -euo pipefail

NAMESPACE=""
MFG_NAME=""
ENDPOINT="status" # fencing is the shipped alias for /status (self_fenced)

usage() {
    echo "Usage: $0 [-n <namespace>] [<mysql-failover-group>] [status|keyring|fencing|health|livez|peer|ping|archiver]"
    echo "Probes sidecar HTTP endpoints on Bloodraven MySQL pods."
    echo "  peer    the relayed operator view (/peer/active-site): active site, active pod and any demotion"
    echo "  ping    /peer/ping: whether the sidecar reaches the operator, its relayed view and its fence state"
    echo "  health  readiness: MySQL accepts a connection within 2s (503 when not)"
    echo "  livez   liveness: process up and fencing loop making progress (never touches MySQL)"
    exit 0
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -n|--namespace)
            NAMESPACE="$2"
            shift 2
            ;;
        -h|--help)
            usage
            ;;
        status|keyring|fencing|health|livez|peer|ping|archiver)
            ENDPOINT="$1"
            shift
            ;;
        *)
            if [[ -z "$MFG_NAME" ]]; then
                MFG_NAME="$1"
                shift
            else
                usage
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

TARGET_PATH="/status"
case "$ENDPOINT" in
    keyring)
        TARGET_PATH="/keyring/status"
        ;;
    fencing)
        TARGET_PATH="/status"
        ;;
    health)
        TARGET_PATH="/health"
        ;;
    livez)
        TARGET_PATH="/livez"
        ;;
    peer)
        TARGET_PATH="/peer/active-site"
        ;;
    ping)
        TARGET_PATH="/peer/ping"
        ;;
    archiver)
        TARGET_PATH="/archiver/status"
        ;;
    status)
        TARGET_PATH="/status"
        ;;
esac

echo "======================================================================="
echo "🔍 Probing Sidecar Endpoint: $TARGET_PATH"
echo "Group: $MFG_NAME | Namespace: $NAMESPACE"
echo "======================================================================="

# Each pod as <name>@<site>, so the output names the site of every pod
# (playbook 64 reads the emergency promotion attempt's candidate from it).
PODS=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/instance=$MFG_NAME" -o jsonpath='{range .items[*]}{.metadata.name}{"@"}{.metadata.labels.bloodraven\.shipstream\.io/site}{" "}{end}' 2>/dev/null || true)

if [[ -z "$PODS" ]]; then
    echo "❌ No pods found for instance '$MFG_NAME'."
    exit 1
fi

# Helper to find the best candidate container to reach localhost sidecar port
find_candidate_containers() {
    local pod="$1"
    local ns="$2"
    local all_containers
    all_containers=$(kubectl get pod "$pod" -n "$ns" -o jsonpath='{.spec.containers[*].name}' 2>/dev/null || echo "")

    local candidates=()
    # 1. Look for exact "sidecar" or "bloodraven-sidecar"
    for c in $all_containers; do
        if [[ "$c" == "sidecar" || "$c" == "bloodraven-sidecar" ]]; then
            candidates+=("$c")
        fi
    done
    # 2. Look for any container containing "sidecar"
    for c in $all_containers; do
        if [[ "$c" == *"sidecar"* && "$c" != "sidecar" && "$c" != "bloodraven-sidecar" ]]; then
            candidates+=("$c")
        fi
    done
    # 3. Add other containers in pod as fallback (they share localhost netns)
    for c in $all_containers; do
        local already_added=0
        for existing in "${candidates[@]:-}"; do
            if [[ "$c" == "$existing" ]]; then
                already_added=1
                break
            fi
        done
        if [[ $already_added -eq 0 ]]; then
            candidates+=("$c")
        fi
    done

    echo "${candidates[@]}"
}

# The /keyring/status coverage flags systemTablespaceEncrypted,
# redoLogEncrypted, undoLogEncrypted and binlogEncrypted are omitted when
# MySQL did not report them (no row, NULL, or an unrecognized value). An
# absent flag is unknown, never false: report it as "not reported".
summarize_keyring_coverage() {
    command -v jq >/dev/null 2>&1 || return 0
    local body
    body=$(printf '%s\n' "$1" | sed '/^(HTTP [0-9]*)$/d')
    printf '%s\n' "$body" | jq -r '
        if type != "object" then empty
        elif .coverage == null then "   coverage: not reported (no coverage block)"
        else .coverage as $c |
            "   coverage: " + ([ "systemTablespaceEncrypted", "redoLogEncrypted", "undoLogEncrypted", "binlogEncrypted"]
                | map(. as $k | $k + "=" + (if ($c | has($k)) then ($c[$k] | tostring) else "not-reported" end))
                | join(" ")) + " unencryptedTablespaces=" + ($c.unencryptedTablespaces // 0 | tostring)
        end' 2>/dev/null || true
}

# The /keyring/status innodbMasterKey verdict: whether MySQL has an InnoDB
# master key it can keep using once the keyring is sealed (issue #175), and
# serverUUID, the server it was computed for. Absent with
# innodbMasterKeyReported true when the sidecar cannot tell right now
# (MySQL not answering or restarting, evidence too old, a keyring changed
# since it was sampled, an unreadable keyring file):
# "unknown". Absent without the flag when the sidecar predates the field:
# "not-reported". Neither is false.
summarize_keyring_master_key() {
    command -v jq >/dev/null 2>&1 || return 0
    local body
    body=$(printf '%s\n' "$1" | sed '/^(HTTP [0-9]*)$/d')
    printf '%s\n' "$body" | jq -r '
        if type != "object" then empty
        elif .enabled != true then empty
        else "   innodbMasterKey: "
            + (if has("innodbMasterKey") then (.innodbMasterKey | tostring)
               elif .innodbMasterKeyReported == true then "unknown"
               else "not-reported" end)
            + " serverUUID=" + (.serverUUID // "not-reported")
            + (if .innodbMasterKey == false then
                (if (.component.readOnly // false) then
                    " (sealed without a usable InnoDB master key: the first encrypted DDL fails here; see playbook 3, \"Sealed site without an InnoDB master key\")"
                 else
                    " (not sealed until it has one: the sidecar creates it on the primary, the operator on a replica)"
                 end)
               else "" end)
        end' 2>/dev/null || true
}

# The /archiver/status tail block says what the last scan decided about the
# sealed binlogs the site still has to archive: Drained, Pending or Blocked
# (with a reason). A read-only site archives only the tail of its last
# writable era. The block is absent until a scan has read the binlog index,
# and from sidecars that predate it: absent is "not reported", never Drained.
summarize_archiver_tail() {
    command -v jq >/dev/null 2>&1 || return 0
    local body
    body=$(printf '%s\n' "$1" | sed '/^(HTTP [0-9]*)$/d')
    printf '%s\n' "$body" | jq -r '
        if type != "object" then empty
        elif .enabled != true then "   tail: not reported (no archiver runs on this pod)"
        elif (.tail | type) != "object" then "   tail: not reported (no scan has read the binlog index yet, or the sidecar predates the tail block)"
        else .tail as $t |
            "   tail: state=" + ($t.state // "?") + " activeFile=" + ($t.activeFile // "none")
            + " newestSealedFile=" + ($t.newestSealedFile // "none")
            + " pendingFiles=" + ($t.pendingFiles // 0 | tostring)
            + (if ($t.reason // "") != "" then " reason=" + $t.reason else "" end)
        end' 2>/dev/null || true
}

# The /archiver/status divergence fields. divergentRows counts the rows of
# the site's manifest whose transactions its server no longer has: evidence
# for restores, not an archiver error. reissuableGtids is the part of those
# transactions (of divergent and quarantined rows) the server could issue
# again, the ones under its own current server_uuid: "" is "none", a set is
# an archiver error (playbook 41), absent is "no verdict yet", never "none".
summarize_archiver_divergence() {
    command -v jq >/dev/null 2>&1 || return 0
    local body
    body=$(printf '%s\n' "$1" | sed '/^(HTTP [0-9]*)$/d')
    printf '%s\n' "$body" | jq -r '
        if type != "object" or .enabled != true then empty
        else (.divergentRows // 0) as $d | (.quarantinedRows // 0) as $q |
            if (.reissuableGtids | type) == "string" and .reissuableGtids != "" then
                "   divergence: this server could reissue archived GTIDs " + .reissuableGtids
                + " (divergentRows=" + ($d | tostring) + " quarantinedRows=" + ($q | tostring)
                + "): reclone the site before it is promoted, playbook 41"
            elif (.reissuableGtids | type) != "string" then
                if ($d + $q) > 0 then
                    "   divergence: divergentRows=" + ($d | tostring) + " quarantinedRows=" + ($q | tostring)
                    + ", reissue risk not evaluated (no audit verdict yet, or the sidecar predates reissuableGtids): playbook 41"
                else "   divergence: none recorded, reissue risk not evaluated (no audit verdict yet, or the sidecar predates reissuableGtids)"
                end
            elif $d > 0 then
                "   divergence: divergentRows=" + ($d | tostring)
                + " recorded as evidence, nothing reissuable: no archiver action, restores across them need excludeGtids (playbooks 27 and 42)"
            else "   divergence: none"
            end
        end' 2>/dev/null || true
}

# The /status operatorReport: whether the operator accepted this sidecar's
# latest /active-site report (authenticated with its projected aux token and
# bound to its pod), the reason when not, and since when. Only accepted
# reports count as fence evidence, and a sidecar whose reports are not
# accepted does not lift its own fence on the operator's word. Absent means
# no answer yet from an operator that authenticates reports (or a sidecar
# that predates the field): "not reported", never accepted.
summarize_operator_report() {
    command -v jq >/dev/null 2>&1 || return 0
    local body
    body=$(printf '%s\n' "$1" | sed '/^(HTTP [0-9]*)$/d')
    printf '%s\n' "$body" | jq -r '
        if type != "object" then empty
        elif (.operatorReport | type) != "object" then "   operatorReport: not reported (no answer yet from an operator that authenticates reports, or the sidecar predates it)"
        elif .operatorReport.accepted == true then "   operatorReport: accepted since " + (.operatorReport.since // "?")
        else "   operatorReport: not accepted (" + (.operatorReport.rejectReason // "unknown") + ") since " + (.operatorReport.since // "?")
            + ": its fence evidence does not count and its safety net stays fenced, playbook 63"
        end' 2>/dev/null || true
}

# The operator view a sidecar holds (/peer/active-site, or the "view" of
# /peer/ping): the active site, the pod of it the operator names active
# (activePod; "" or absent is "any pod of the site", the operator did not
# name one) and the published demotion set. A pod of the active site that
# is not the active pod is fenced by its sidecar (activePodMismatch); a
# pod of a demoted site is fenced too. An answer of 204 (no view) or a
# body that is not JSON prints nothing here.
summarize_peer_view() {
    command -v jq >/dev/null 2>&1 || return 0
    local body pod="$2" mode="$3" group="$4"
    body=$(printf '%s\n' "$1" | sed '/^(HTTP [0-9]*)$/d')
    printf '%s\n' "$body" | jq -r --arg pod "$pod" --arg mode "$mode" --arg group "$group" '
        (if $mode == "ping" then (if type == "object" then .view else null end) else . end) as $v
        | if ($v | type) != "object" then
            (if $mode == "ping" and type == "object" then "   view: none (this sidecar holds no operator view)" else empty end)
          else
            ($v.activeSite // "") as $site | ($v.activePod // "") as $ap
            | [($v.demotes // [])[] | .site] as $dem
            | "   view: activeSite=" + (if $site == "" then "(none)" else $site end)
              + " activePod=" + (if $ap == "" then "(any pod of the site)" else $ap end)
              + " demotes=" + (if ($dem | length) == 0 then "(none)" else ($dem | join(",")) end)
              + (if $v.protocol then " protocol=" + ($v.protocol | tostring) else " protocol=(none: an operator before fence protocol 3)" end)
              + (if $ap != "" and $pod != "" then
                   (if $ap == $pod then "\n   this pod is the active pod"
                    elif ($pod | startswith("mysql-" + $group + "-" + $site + "-")) then "\n   this pod is on the active site but is not the active pod: its sidecar keeps it fenced (activePodMismatch)"
                    else "" end)
                 else "" end)
          end' 2>/dev/null || true
}

for entry in $PODS; do
    pod="${entry%%@*}"
    site=""
    [[ "$entry" == *@* ]] && site="${entry#*@}"
    echo ""
    if [[ -n "$site" ]]; then
        echo "📍 Pod: $pod (site $site)"
    else
        echo "📍 Pod: $pod"
    fi

    CANDIDATES=$(find_candidate_containers "$pod" "$NAMESPACE")
    RESULT=""
    SUCCESSFUL_CONTAINER=""

    for container in $CANDIDATES; do
        RESULT=$(kubectl exec -n "$NAMESPACE" "$pod" -c "$container" -- wget -T 5 -qO- "http://127.0.0.1:8080${TARGET_PATH}" 2>/dev/null || true)

        # If wget was missing or the endpoint answered non-2xx (wget
        # prints no body then), try curl. curl keeps the body and status
        # of a 503: for /health and /livez that is the answer, not a
        # failure to fetch.
        if [[ -z "$RESULT" ]]; then
            RESULT=$(kubectl exec -n "$NAMESPACE" "$pod" -c "$container" -- curl -sS --max-time 5 -w '\n(HTTP %{http_code})' "http://127.0.0.1:8080${TARGET_PATH}" 2>/dev/null || true)
        fi

        if [[ -n "$RESULT" ]]; then
            SUCCESSFUL_CONTAINER="$container"
            break
        fi
    done

    if [[ -n "$RESULT" ]]; then
        echo "   (queried via container: $SUCCESSFUL_CONTAINER)"
        echo "$RESULT"
        if [[ "$ENDPOINT" == "status" || "$ENDPOINT" == "fencing" ]]; then
            summarize_operator_report "$RESULT"
        fi
        if [[ "$ENDPOINT" == "keyring" ]]; then
            summarize_keyring_coverage "$RESULT"
            summarize_keyring_master_key "$RESULT"
        fi
        if [[ "$ENDPOINT" == "peer" || "$ENDPOINT" == "ping" ]]; then
            summarize_peer_view "$RESULT" "$pod" "$ENDPOINT" "$MFG_NAME"
        fi
        if [[ "$ENDPOINT" == "archiver" ]]; then
            summarize_archiver_tail "$RESULT"
            summarize_archiver_divergence "$RESULT"
        fi
    else
        echo "⚠️ Unable to fetch $TARGET_PATH from sidecar on pod $pod (tried containers: $CANDIDATES)."
    fi
done
echo ""
