#!/usr/bin/env bash
#
# bloodraven-doctor: Comprehensive non-destructive cluster triage script
#
set -euo pipefail

# shellcheck source=lib-sidecar-http.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib-sidecar-http.sh"

NAMESPACE=""
MFG_NAME=""

usage() {
    echo "Usage: $0 [-n <namespace>] [<mysql-failover-group>]"
    echo ""
    echo "Options:"
    echo "  -n, --namespace  Kubernetes namespace (defaults to current context namespace)"
    echo "  -h, --help       Show this help message"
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

if ! command -v kubectl &>/dev/null; then
    echo "ERROR: kubectl is required but not installed or not in PATH."
    exit 1
fi

# Detect current namespace if not provided
if [[ -z "$NAMESPACE" ]]; then
    NAMESPACE=$(kubectl config view --minify --output 'jsonpath={..namespace}' 2>/dev/null || echo "default")
    [[ -z "$NAMESPACE" ]] && NAMESPACE="default"
fi

echo "======================================================================="
echo "🩺 Bloodraven Doctor: Triage Assessment"
echo "Namespace: $NAMESPACE"
echo "======================================================================="

# List or select MFG
if [[ -z "$MFG_NAME" ]]; then
    GROUPS=$(kubectl get mysqlfailovergroups.shipstream.io -n "$NAMESPACE" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true)
    if [[ -z "$GROUPS" ]]; then
        echo "❌ No MySQLFailoverGroup found in namespace '$NAMESPACE'."
        echo "Check all namespaces:"
        kubectl get mysqlfailovergroups.shipstream.io -A 2>/dev/null || echo "No groups found in any namespace."
        exit 1
    fi
    FIRST_GROUP=$(echo "$GROUPS" | awk '{print $1}')
    MFG_NAME="$FIRST_GROUP"
    echo "Target Group: $MFG_NAME (Auto-detected)"
else
    echo "Target Group: $MFG_NAME"
fi

echo ""
echo "--- 1. MySQLFailoverGroup CR Status ---"
CR_JSON=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o json 2>/dev/null || true)
if [[ -z "$CR_JSON" ]]; then
    echo "❌ Failed to retrieve MySQLFailoverGroup '$MFG_NAME' in namespace '$NAMESPACE'."
    exit 1
fi

# kubectl -o jsonpath tolerates missing keys: an unset field yields an empty
# string with exit 0, so the || fallbacks below never fire on their own.
ACTIVE_SITE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.activeSite}' 2>/dev/null || true)
TOPOLOGY_GENERATION=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.topologyGeneration}' 2>/dev/null || true)
# Both copies of the failover record from one read: the status copy, and
# the annotation copy with its `<sequence> <last-failover> <target>` number.
# The copy with the higher number is the newer record; a copy without one
# is ordered by time. Fields are separated by `|`, which none can contain.
FAILOVER_COPIES=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.lastFailover.time}{"|"}{.status.lastFailover.target}{"|"}{.status.lastFailover.sequence}{"|"}{.metadata.annotations.bloodraven\.shipstream\.io/last-failover}{"|"}{.metadata.annotations.bloodraven\.shipstream\.io/last-failover-target}{"|"}{.metadata.annotations.bloodraven\.shipstream\.io/failover-sequence}' 2>/dev/null || true)
IFS='|' read -r LF_TIME LF_TARGET LF_SEQUENCE OOB_TIME OOB_TARGET OOB_SEQUENCE <<<"$FAILOVER_COPIES"
LAST_FAILOVER=""
if [[ -n "$LF_TIME" || -n "$LF_TARGET" ]]; then LAST_FAILOVER="$LF_TIME target=$LF_TARGET"; fi

echo "Active Primary Site: ${ACTIVE_SITE:-Unknown}"
echo "Last Failover:       ${LAST_FAILOVER:-None}"
echo "Topology generation: ${TOPOLOGY_GENERATION:-unavailable}"
if [[ -n "$LAST_FAILOVER" || -n "$OOB_TIME" || -n "$OOB_TARGET" || -n "$OOB_SEQUENCE" ]]; then
    echo "Failover record:     status: ${LF_TIME:-none} target=${LF_TARGET:-none} sequence=${LF_SEQUENCE:-none}; annotations: ${OOB_TIME:-none} target=${OOB_TARGET:-none} sequence=${OOB_SEQUENCE:-none}"
    echo "                     (the higher sequence is the newer record; the annotation's sequence counts only when its time and target match the annotation's)"
fi
# A promotion watermark above 64 KiB lives in a ConfigMap the annotations
# name: `sha256:<hex> <bytes> <last-failover> <target>`. The ConfigMap's
# name follows from the group's UID and the digest, so it is looked up by
# its labels and its `sha256` key rather than computed here. The operator
# accepts it only when it is immutable and controlled by this group (the
# controller owner reference carries the group's UID). A reference whose
# ConfigMap is gone or is not that object holds automatic promotion
# (PromotionWatermarkUnavailable). The operator never deletes these
# ConfigMaps (Kubernetes removes them with the group), so every distinct
# watermark above 64 KiB the group has recorded is still listed.
WATERMARK_REF=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.metadata.annotations.bloodraven\.shipstream\.io/promotion-gtid-executed-ref}' 2>/dev/null || true)
MFG_UID=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
WATERMARK_CMS=""
if [[ -n "$MFG_UID" ]]; then
    # One line per ConfigMap: name|sha256|immutable|controller owner UID.
    WATERMARK_CMS=$(kubectl get configmap -n "$NAMESPACE" -l "bloodraven.shipstream.io/resource=failover-watermark,bloodraven.shipstream.io/failover-group-uid=$MFG_UID" -o jsonpath='{range .items[*]}{.metadata.name}{"|"}{.data.sha256}{"|"}{.immutable}{"|"}{.metadata.ownerReferences[?(@.controller==true)].uid}{"\n"}{end}' 2>/dev/null || true)
fi
WATERMARK_CM_COUNT=0
if [[ -n "$WATERMARK_CMS" ]]; then WATERMARK_CM_COUNT=$(printf '%s\n' "$WATERMARK_CMS" | grep -c '|' || true); fi
if [[ -n "$WATERMARK_REF" ]]; then
    read -r WM_DIGEST WM_BYTES WM_EVENT <<<"$WATERMARK_REF"
    WM_HEX="${WM_DIGEST#sha256:}"
    WM_LINE=$(printf '%s\n' "$WATERMARK_CMS" | awk -F'|' -v sum="$WM_HEX" '$2 == sum { print; exit }')
    IFS='|' read -r WM_NAME _ WM_IMMUTABLE WM_OWNER <<<"$WM_LINE"
    echo "Promotion watermark: by reference, ${WM_BYTES:-?} bytes for the failover ${WM_EVENT:-?} (ConfigMap ${WM_NAME:-not found})"
    if [[ "$WM_EVENT" != "$OOB_TIME $OOB_TARGET" ]]; then
        echo "  The reference names another failover than the annotations record (an older operator advanced them); it is not in use."
    elif [[ -z "$WM_NAME" ]]; then
        echo "  🔴 No failover watermark ConfigMap of this group (uid ${MFG_UID:-unknown}) holds the set sha256:$WM_HEX: the last promotion's watermark cannot be read."
        echo "     Unless status.lastFailover carries the same failover with its promotionGtidExecuted, the operator promotes no site automatically"
        echo "     (Event PromotionWatermarkUnavailable). Restore the ConfigMap or run a planned failover. Do not delete the reference to get failover back"
        echo "     unless the primary is verified healthy: that gives the watermark up."
    elif [[ "$WM_IMMUTABLE" != "true" || "$WM_OWNER" != "$MFG_UID" ]]; then
        echo "  🔴 ConfigMap $WM_NAME is not the operator's own copy (immutable=${WM_IMMUTABLE:-unset}, controller owner uid=${WM_OWNER:-none}, group uid=$MFG_UID):"
        echo "     the operator does not read a watermark from an object that is not immutable or that this group does not control, and holds"
        echo "     automatic promotion (Event PromotionWatermarkUnavailable). Do not edit it into place: restore the original object or run a planned failover."
    fi
fi
if [[ "$WATERMARK_CM_COUNT" -gt 0 ]]; then
    echo "Watermark ConfigMaps: $WATERMARK_CM_COUNT kept for this group (one per distinct promotion watermark above 64 KiB; the operator deletes none, Kubernetes removes them with the group)"
fi
# status.observedGeneration is the metadata.generation the topology manager
# has applied; the topology conditions carry the same value. Lower than
# metadata.generation means the last spec edit is not applied yet and those
# conditions still describe the previous spec.
SPEC_GENERATION=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.metadata.generation}' 2>/dev/null || true)
OBSERVED_GENERATION=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.observedGeneration}' 2>/dev/null || true)
echo "Spec generation:     ${SPEC_GENERATION:-unavailable} (applied by the topology manager: ${OBSERVED_GENERATION:-none})"
if [[ "$SPEC_GENERATION" =~ ^[0-9]+$ && "${OBSERVED_GENERATION:-0}" =~ ^[0-9]+$ && "${OBSERVED_GENERATION:-0}" -lt "$SPEC_GENERATION" ]]; then
    echo "  The topology manager has not applied the latest spec yet; Ready, Degraded, Bootstrapping and Updating describe generation ${OBSERVED_GENERATION:-<none>}. Re-run in a few seconds; a gap that stays usually means no topology manager runs for this group (playbook 24)."
fi
# Who picks the pods' uid, gid and fsGroup. OpenShift's restricted-v2 SCC
# refuses the fixed IDs that Operator renders (playbook 57).
ID_ASSIGNMENT=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.spec.idAssignment}' 2>/dev/null || true)
echo "ID assignment:       ${ID_ASSIGNMENT:-Operator (unset)}"
SCC_REFUSALS=$(kubectl get events -n "$NAMESPACE" --field-selector reason=FailedCreate -o jsonpath='{range .items[*]}{.involvedObject.kind}{"/"}{.involvedObject.name}{": "}{.message}{"\n"}{end}' 2>/dev/null | grep 'security context constraint' | tail -n 5 || true)
if [[ -n "$SCC_REFUSALS" ]]; then
    echo "Pods refused by SecurityContextConstraints in $NAMESPACE (playbook 57; idAssignment: Platform leaves the IDs to the platform):"
    printf '%s\n' "$SCC_REFUSALS" | sed 's/^/  /'
fi
SITE_STORAGE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.storage.sites[*]}{.name}{" "}{.phase}{" desired="}{.desiredSize}{" requested="}{.requestedSize}{" capacity="}{.capacity}{" "}{.message}{"\n"}{end}' 2>/dev/null || true)
if [[ -n "$SITE_STORAGE" ]]; then
    printf 'Site storage:\n%s\n' "$SITE_STORAGE"
fi
RESTORE_STATUS=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.restore.phase}{" reason="}{.status.restore.reason}{" job="}{.status.restore.jobName}{" message="}{.status.restore.message}' 2>/dev/null || true)
if [[ -n "$RESTORE_STATUS" && "$RESTORE_STATUS" != " reason= job= message=" ]]; then
    echo "Restore status:      $RESTORE_STATUS"
    # The certified point-in-time outcome, from the replay's verdict.
    RESTORE_PIT=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.restore.provenance.pointInTime.mode}{" outcome="}{.status.restore.provenance.pointInTime.outcome}{" stop="}{.status.restore.provenance.pointInTime.stopTime}{" newest="}{.status.restore.provenance.pointInTime.newestReplayedCommitTime}{" archive="}{.status.restore.provenance.pointInTime.archive.archiveID}{" segments="}{.status.restore.provenance.pointInTime.segmentCount}{" transactions="}{.status.restore.provenance.pointInTime.replayedTransactionCount}{" divergentExcluded="}{.status.restore.provenance.pointInTime.excludedDivergentTransactionCount}{" onHistoryExcluded="}{.status.restore.provenance.pointInTime.onHistoryExclusionCount}{" gtidExecuted="}{.status.restore.provenance.pointInTime.gtidExecuted}' 2>/dev/null || true)
    if [[ -n "$RESTORE_PIT" && "$RESTORE_PIT" != " outcome="* ]]; then
        echo "  pointInTime:       $RESTORE_PIT"
        if [[ "$RESTORE_PIT" != *"onHistoryExcluded= "* && "$RESTORE_PIT" != *"onHistoryExcluded=0 "* ]]; then
            echo "  Excluded transactions on the target history precede replayed ones; the result is not certified for them (playbook 42)."
        fi
    fi
    if [[ "$RESTORE_STATUS" == *"reason=PITR"* ]]; then
        echo "  PITR refusal: see playbook 32 (divergent history, gap, order, reuse: playbook 42)."
    fi
fi
RESTORE_DAMAGE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.restoreDamage.originRunID}' 2>/dev/null || true)
if [[ -n "$RESTORE_DAMAGE" ]]; then
    echo "Damaged primary fenced (origin run $RESTORE_DAMAGE). Follow playbook 22 and keep the MySQL and peer fences in place."
fi
RESTORE_RECLONES=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.restoreReclones.phase}{" pending=["}{.status.restoreReclones.pending[*]}{"] requested="}{.status.restoreReclones.requested}{" failures="}{.status.restoreReclones.failures[*].message}' 2>/dev/null || true)
if [[ "$RESTORE_RECLONES" != " pending=[] requested= failures=" && -n "$RESTORE_RECLONES" ]]; then
    echo "Post-restore reclones: $RESTORE_RECLONES (pending sites are not promoted automatically and are out of the -replica and read-only Services; their replication receiver is stopped until their reclone; Held = nothing is cloned or replicated into them after a failed restore)"
    # Replication state of the queued sites as the operator last saw it. A
    # stopped IO thread (sourceConvergenceReason RestorePeerHold) is by design.
    for site in $(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.restoreReclones.pending[*]}' 2>/dev/null || true); do
        SITE_REPL=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath="{range .status.sites[?(@.name==\"$site\")]}replication={.replication} source={.sourceConvergenceState}/{.sourceConvergenceReason}{end}" 2>/dev/null || true)
        echo "  queued $site: ${SITE_REPL:-not observed} (do not START REPLICA on a queued site)"
    done
fi
PITR_ARCHIVE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.conditions[?(@.type=="PITRArchiveReady")]}{.status}{" "}{.reason}{": "}{.message}{end}' 2>/dev/null || true)
if [[ -n "$PITR_ARCHIVE" ]]; then
    echo "PITRArchiveReady:    $PITR_ARCHIVE (archiving state only; never affects pod readiness)"
    if [[ "$PITR_ARCHIVE" == *ArchiveUnsafeHistory* ]]; then
        echo "  A site set its permanent history-integrity marker (or spec.mysqlConf would): see playbook 40."
    elif [[ "$PITR_ARCHIVE" == *" Archive"[A-Z]* && "$PITR_ARCHIVE" != *ArchiveStoreInitFailed* ]]; then
        echo "  A site refused the archive's identity and uploads nothing: see playbook 39."
    fi
fi
PITR_SEAL=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.binlogSeal.request.id}' 2>/dev/null || true)
if [[ -n "$PITR_SEAL" ]]; then
    PITR_SEAL_DETAIL=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.binlogSeal.request.phase}{" site="}{.status.binlogSeal.request.site}{" file="}{.status.binlogSeal.request.file}{" archiveID="}{.status.binlogSeal.request.archiveID}{" message="}{.status.binlogSeal.request.message}' 2>/dev/null || true)
    echo "PITR binlog seal $PITR_SEAL: $PITR_SEAL_DETAIL"
fi
# The archive identity the sidecars observed at the active PITR destination.
# The descriptor holds no secret; destination is the normalized s3:// or pvc:// form.
PITR_ARCHIVE_ID=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.pitr.archive.state}{" "}{.status.pitr.archive.reason}{" archiveID="}{.status.pitr.archive.archiveID}{" encryption="}{.status.pitr.archive.encryptionMode}{" destination="}{.status.pitr.archive.destination}{" observed="}{.status.pitr.archive.observedTime}' 2>/dev/null || true)
if [[ -n "$PITR_ARCHIVE_ID" && "$PITR_ARCHIVE_ID" != " archiveID= encryption= destination= observed=" ]]; then
    echo "PITR archive:        $PITR_ARCHIVE_ID"
    # Per-site archive evidence from each sidecar's /archiver/status: the
    # archive block, the last promotion record, the permanent history marker,
    # the divergent/quarantined rows in the site's own manifest (evidence, not
    # an error), reissuableGtids (the archived transactions the site's server
    # could issue again: an error, playbook 41; absent is "not evaluated"),
    # and the tail block: what the last scan decided about the sealed binlogs the site
    # still has to archive (a read-only site archives the tail of its last
    # writable era). Sidecars that predate the block do not report it.
    if command -v jq >/dev/null 2>&1; then
        for pod in $(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/instance=$MFG_NAME,app.kubernetes.io/name=mysql" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true); do
            if ! sidecar_http_get "$NAMESPACE" "$pod" /archiver/status; then
                echo "  $pod: /archiver/status unavailable (tried: $SIDECAR_HTTP_TRIED; sidecar-probe.sh -n $NAMESPACE $MFG_NAME archiver)"
                continue
            fi
            ARCHIVER_JSON="$SIDECAR_HTTP_BODY"
            printf '%s' "$ARCHIVER_JSON" | jq -r --arg pod "$pod" \
                '"  \($pod) site=\(.site // "?") archive=\(.archive.state // "none")/\(.archive.reason // "") id=\(.archive.archiveID // "") promotionRecordedAt=\(.promotionRecordedAt // "none") historyIntegrity=\(if .historyIntegrity then "\(.historyIntegrity.violation) (\(.historyIntegrity.detail)) at \(.historyIntegrity.at)" else "none" end) divergentRows=\(.divergentRows // 0) quarantinedRows=\(.quarantinedRows // 0) reissuableGtids=\(if (.reissuableGtids | type) != "string" then "not-evaluated" elif .reissuableGtids == "" then "none" else "\(.reissuableGtids) (this server could reissue archived GTIDs: playbook 41)" end) tail=\(if (.tail | type) == "object" then "\(.tail.state // "?") active=\(.tail.activeFile // "none") newestSealed=\(.tail.newestSealedFile // "none") pending=\(.tail.pendingFiles // 0)\(if (.tail.reason // "") != "" then " reason=\(.tail.reason)" else "" end)\(if .tail.state == "Blocked" and .primary == false then " (read-only site not archiving its tail: playbook 46)" else "" end)" else "not-reported" end)"' \
                2>/dev/null || echo "  $pod: /archiver/status is not JSON"
        done
    else
        echo "  Per-site archive, promotionRecordedAt, historyIntegrity, divergentRows, quarantinedRows, reissuableGtids and tail: sidecar-probe.sh -n $NAMESPACE $MFG_NAME archiver"
    fi
fi
# PITR archive encryption bindings (#203): the identity (mode, key snapshot)
# accepted for each archive destination the group writes or reads. Only
# names are printed; the key snapshots' data is never read.
PITR_BINDING=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.conditions[?(@.type=="PITRArchiveBindingReady")]}{.status}{" "}{.reason}{": "}{.message}{end}' 2>/dev/null || true)
if [[ -n "$PITR_BINDING" ]]; then
    echo "PITRArchiveBindingReady: $PITR_BINDING"
    # Match on "<status> <reason>" only; the message is free text.
    case "${PITR_BINDING%%:*}" in
        *KeyChangeRefused*|*EncryptionChangeRefused*)
            echo "  A passphrase or encryption change on a profile in archive use was refused; pods still use the accepted key snapshot. See playbook 26 (rotation = new prefix)." ;;
        *KeyMaterialLost*)
            echo "  An accepted key snapshot is missing or does not hold the accepted key; mysqld keeps running, the archiver fails closed. See playbook 26 (key material lost)." ;;
        *BindingLimitReached*)
            echo "  16 bindings exist; release unused ones by id. See playbook 26 (binding limit)." ;;
        *KeyMismatch*|*Archive[A-Z]*)
            echo "  A binding was refused (wrong key, foreign, copy, legacy or missing archive); nothing new renders for it. See playbook 26." ;;
        *Authenticating*|*Establishing*)
            echo "  A binding is being proven (sidecar report or pitr-archive-check Job). A check Job pending > 60 s is retried; see playbook 26 (check Job stuck)." ;;
    esac
fi
PITR_BINDINGS=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.pitrArchiveBindings[*]}{.id}{"\t"}{.state}{"/"}{.reason}{"\t"}{.encryption.mode}{"\t"}{.encryption.keySecretName}{"\t"}{.archiveID}{"\t"}{.destination}{"\n"}{end}' 2>/dev/null || true)
if [[ -n "$PITR_BINDINGS" ]]; then
    echo "PITR archive bindings (status.pitrArchiveBindings; read encryption only when state is Bound):"
    printf '  %s\t%s\t%s\t%s\t%s\t%s\n' "ID" "STATE/REASON" "MODE" "KEY_SECRET" "ARCHIVE_ID" "DESTINATION"
    printf '%s\n' "$PITR_BINDINGS" | sed 's/^/  /'
fi
RESTORE_FENCE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.restoreOfflineFence.site}{" priorOfflineMode="}{.status.restoreOfflineFence.priorOfflineMode}{" sessionsEvicted="}{.status.restoreOfflineFence.sessionsEvicted}' 2>/dev/null || true)
if [[ -n "$RESTORE_FENCE" && "$RESTORE_FENCE" != " priorOfflineMode= sessionsEvicted=" ]]; then
    echo "Restore offline_mode fence: $RESTORE_FENCE (applications without CONNECTION_ADMIN cannot connect to that site)"
fi
UPDATING=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.conditions[?(@.type=="Updating")]}{.status}{" "}{.reason}{": "}{.message}{end}' 2>/dev/null || true)
if [[ -n "$UPDATING" ]]; then
    echo "Updating:            $UPDATING"
    if [[ "$UPDATING" == *OrderedUpdateStalled* ]]; then
        echo "  The ordered update stopped on a site whose pod is not Ready and rolls nothing else until it is: see playbook 34."
    fi
fi
# The group's place in the operator's paced rollout of a pod change that an
# operator release causes (status.rollout). Absent when the group has had
# nothing to roll, and when the installed CRD is older than the operator
# (the API server then drops the field and no group is rolled).
ROLLOUT=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.rollout.phase}{" reason="}{.status.rollout.reason}{" renderer="}{.status.rollout.renderer}{" message="}{.status.rollout.message}' 2>/dev/null || true)
if [[ -n "$ROLLOUT" && "$ROLLOUT" != " reason= renderer= message=" ]]; then
    echo "Paced rollout:       $ROLLOUT"
    case "${ROLLOUT%% *}" in
        Stalled)
            echo "  This group's roll started and has not finished. It keeps the rollout slot, so no other group is rolled: see playbook 50." ;;
        Pending)
            case "$ROLLOUT" in
                *"reason=RolloutHalted "*)
                    echo "  The rollout is halted at the group named in the message. This group keeps its old pods, and spec changes that restart pods wait: see playbook 50." ;;
                *"reason=GroupNotStable "*)
                    echo "  The group is passed over until it is stable; it keeps its old pods and is never admitted on its own while unstable: see playbook 50." ;;
                *)
                    echo "  The group waits for the rollout slot and keeps its old pods; spec changes that restart pods wait with it (playbook 50)." ;;
            esac ;;
    esac
fi
# status.plannedFailoverHold (summarised by a True AutomaticFailoverHeld
# condition) means a planned failover ended ManualRecoveryRequired: automatic
# failover is off for this group until a human resolves the split brain and
# acknowledges the hold. A planned-failover-terminal marker with outcome
# ManualRecoveryRequired holds the same way on its own: it is all there is
# when the run ended while status writes were stalled. This mirrors the
# operator's PlannedHoldFrom: the status record wins, a True condition with
# no record is a nameless hold, and otherwise the marker's run is held.
PF_MARKER=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.metadata.annotations.bloodraven\.shipstream\.io/planned-failover-terminal}' 2>/dev/null || true)
MARKER_RUN=""
MARKER_OUTCOME=""
MARKER_REASON=""
MARKER_LENIENT=""
if [[ -n "$PF_MARKER" ]]; then
    # The marker is {"schemaVersion":1,"runID":...,"outcome":...,"reason":...}.
    # Only a marker the operator reads strictly proves a terminal outcome.
    if command -v jq >/dev/null 2>&1; then
        MARKER_FIELDS=$(printf '%s' "$PF_MARKER" | jq -r 'select(type == "object" and .schemaVersion == 1 and (.runID | type) == "string" and .runID != "") | [.runID, (.outcome // ""), (.reason // "")] | join("|")' 2>/dev/null || true)
    elif [[ "$PF_MARKER" =~ \"schemaVersion\":1[,}] ]]; then
        MARKER_FIELDS="$(printf '%s' "$PF_MARKER" | sed -n 's/.*"runID":"\([^"]*\)".*/\1/p')|$(printf '%s' "$PF_MARKER" | sed -n 's/.*"outcome":"\([^"]*\)".*/\1/p')|$(printf '%s' "$PF_MARKER" | sed -n 's/.*"reason":"\([^"]*\)".*/\1/p')"
    else
        MARKER_FIELDS=""
    fi
    IFS='|' read -r MARKER_RUN MARKER_OUTCOME MARKER_REASON <<<"$MARKER_FIELDS" || true
    # A hold fails closed in the operator (parseHoldMarker): a marker the
    # strict read above rejects (a newer schemaVersion, an edited one) still
    # holds automation when it names a run with outcome
    # ManualRecoveryRequired, and bloodraven_automatic_failover_held pages on
    # it. It proves no terminal outcome, so only the hold reads it.
    if [[ -z "$MARKER_RUN" ]]; then
        if command -v jq >/dev/null 2>&1; then
            LENIENT_RUN=$(printf '%s' "$PF_MARKER" | jq -r 'select(type == "object" and (.runID | type) == "string" and (.runID | test("\\S")) and .outcome == "ManualRecoveryRequired") | .runID' 2>/dev/null || true)
        elif [[ "$PF_MARKER" =~ \"outcome\":\"ManualRecoveryRequired\" ]]; then
            LENIENT_RUN=$(printf '%s' "$PF_MARKER" | sed -n 's/.*"runID":"\([^"]*[^"[:space:]][^"]*\)".*/\1/p')
        else
            LENIENT_RUN=""
        fi
        if [[ -n "$LENIENT_RUN" ]]; then
            MARKER_RUN="$LENIENT_RUN"
            MARKER_OUTCOME="ManualRecoveryRequired"
            MARKER_REASON="<unreadable marker: not written by this operator release>"
            MARKER_LENIENT=1
        fi
    fi
fi
HOLD=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.conditions[?(@.type=="AutomaticFailoverHeld")]}{.status}{" "}{.reason}{end}' 2>/dev/null || true)
HOLD_RECORD=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.plannedFailoverHold.runID}{" reason="}{.status.plannedFailoverHold.reason}{" "}{.status.plannedFailoverHold.sourceSite}{"->"}{.status.plannedFailoverHold.targetSite}{" ambiguousSites="}{.status.plannedFailoverHold.ambiguousSites}' 2>/dev/null || true)
HOLD_RUN=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.plannedFailoverHold.runID}' 2>/dev/null || true)
HOLD_FROM_MARKER=""
if [[ -n "$MARKER_RUN" && "$MARKER_OUTCOME" == "ManualRecoveryRequired" && -z "$HOLD_RUN" && "$HOLD" != True* ]]; then
    HOLD_RUN="$MARKER_RUN"
    HOLD_RECORD="$MARKER_RUN reason=$MARKER_REASON"
    HOLD_FROM_MARKER=1
fi
if [[ "$HOLD" == True* || -n "$HOLD_RUN" ]]; then
    if [[ -n "$HOLD_FROM_MARKER" ]]; then
        echo "🔴 AutomaticFailoverHeld: held by the terminal marker only (status writes stalled, so no condition or status.plannedFailoverHold was written); run=$HOLD_RUN reason=${MARKER_REASON:-<none>}"
    else
        echo "🔴 AutomaticFailoverHeld: ${HOLD:-<no condition>}; plannedFailoverHold: run=${HOLD_RUN:-<none>}${HOLD_RUN:+ ${HOLD_RECORD#"$HOLD_RUN"}}"
    fi
    echo "  Emergency failover, split-brain resolution, the re-assert, ordered updates, rotations, recovery and DNS reconcile are held for this group."
    if [[ -n "$HOLD_RUN" ]]; then
        echo "  Resolve the split brain by hand, then (with approval) kubectl bloodraven ack-planned-failover-hold $MFG_NAME -n $NAMESPACE --run-id $HOLD_RUN, or annotate bloodraven.shipstream.io/acknowledge-planned-failover-hold=$HOLD_RUN: see playbook 38."
    else
        echo "  The condition names no run (no status.plannedFailoverHold): no acknowledgement can clear it; see playbook 38."
    fi
elif [[ -n "$HOLD" ]]; then
    echo "AutomaticFailoverHeld: $HOLD"
fi
PF_PHASE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.plannedFailover.phase}' 2>/dev/null || true)
if [[ -n "$PF_PHASE" ]]; then
    PF_SUMMARY=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='run={.status.plannedFailover.runID} {.status.plannedFailover.sourceSite}->{.status.plannedFailover.targetSite} outcome={.status.plannedFailover.result.outcome} reason={.status.plannedFailover.result.reason} warnings={.status.plannedFailover.result.warnings} waitReason={.status.plannedFailover.admission.waitReason} deferReason={.status.plannedFailover.admission.deferReason}' 2>/dev/null || true)
    PF_OUTCOME=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.plannedFailover.result.outcome}' 2>/dev/null || true)
    PF_WAIT=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.plannedFailover.admission.waitReason}' 2>/dev/null || true)
    PF_RUN=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.plannedFailover.runID}' 2>/dev/null || true)
    echo "Planned failover:    phase=$PF_PHASE $PF_SUMMARY"
    if [[ -n "$PF_MARKER" ]]; then
        echo "  Terminal marker $PF_MARKER: status writes stalled and the marker ended the run it names (runID), whatever phase says."
    fi
    # The marker's outcome is the run's outcome when it names this run and
    # the status result has not been written yet.
    if [[ -z "$PF_OUTCOME" && -z "${MARKER_LENIENT:-}" && -n "$MARKER_RUN" && "$MARKER_RUN" == "$PF_RUN" ]]; then
        PF_OUTCOME="$MARKER_OUTCOME"
    fi
    case "$PF_OUTCOME" in
        SourceLeftFenced)
            echo "  Nothing was written to the target and the run did not make the source writable again (the message says whether the run proved its fence). Check which site is writable before anything else: see playbook 37." ;;
        PromotedUnconfirmed)
            echo "  super_read_only=OFF may have reached the target. Read read_only/super_read_only/gtid_executed on the source and the target: see the PromotedUnconfirmed row of the alert matrix." ;;
        ManualRecoveryRequired)
            echo "  The run may have written to the target and could not explain the result; automation is held: see playbook 38."
            echo "  With reason=SourceUnfenced the source restarted on older data and is writable: the message names the transactions it lost. Do not reclone a site that holds them (playbook 38, \"The source lost transactions\")." ;;
    esac
    # admission.waitReason is stale once a terminal marker has ended the run.
    if [[ "$PF_PHASE" == "Admitting" && "$PF_WAIT" == "PeerUnreadable" && ! ( -n "$MARKER_RUN" && "$MARKER_RUN" == "$PF_RUN" ) ]]; then
        echo "  Waiting because a PrimaryCandidate or DisasterRecovery site does not answer. Planned failovers are strict: it ends NotStarted/AdmissionTimeout after 2 minutes unless the site answers."
    fi
fi

echo ""
echo "--- 2. Sites & Replication Summary ---"
kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.sites[*]}Site: {.name}{"\n"}  State: {.state}{"\n"}  Replication: {.replication}{"\n"}  SecondsBehindSource: {.secondsBehindSource}{"\n"}  ReplicationError: {.replicationError}{"\n"}  RecoveryState: {.recoveryState}{"\n"}  Divergence: {.divergenceDetectedBy}{" vs "}{.divergenceComparedTo}{" "}{.divergentTransactionCount}{" "}{.divergentGtid}{"\n"}  LostOwnTransactions: {.lostTransactionCount}{" "}{.lostGtid}{" heldBy "}{.lostComparedTo}{"\n\n"}{end}' 2>/dev/null || echo "Could not parse site status."
DEGRADED=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.conditions[?(@.type=="Degraded")].status}{" "}{.status.conditions[?(@.type=="Degraded")].reason}{": "}{.status.conditions[?(@.type=="Degraded")].message}' 2>/dev/null || true)
echo "Degraded: ${DEGRADED:-unavailable}"
if [[ "$DEGRADED" == *Initializing* ]]; then
    echo "  The operator just started and has not classified every PrimaryCandidate site yet; this is not an outage. Re-run in a few seconds; a site still unclassified after failureThreshold+recoveryThreshold probes is reported as NoPrimary instead."
fi
if [[ "$DEGRADED" == *PlannedWritePause* ]]; then
    echo "  The operator paused writes itself (a maintenance handoff of an ordered update, or a planned failover); this is not an outage and ends without action. If the operation ends with no writable site, the group reports NoPrimary instead."
fi
if [[ "$DEGRADED" == *BootstrapFailed* ]]; then
    echo "  The last clone (bootstrap, reclone or auto-clone) failed and its target does not replicate; deployment leases are refused until it replicates or a new clone starts. Fix the cause in the message, then reclone it: see the BootstrapFailed row of the alert matrix."
fi
if [[ "$DEGRADED" == *DivergentTransactions* ]]; then
    echo "  A site holds transactions the primary lacks (replication may still be running). Ordered updates and planned failovers will not promote it: run gtid-audit.sh and see playbook 33."
fi
# status.topologyProblems (#366): every cause behind Degraded,
# RecoveryPending and Bootstrapping, including the ones a higher-ranked
# reason hides, by site ("(group)" for a cause of the whole group).
PROBLEMS=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.topologyProblems.items[*]}{.condition}{"/"}{.reason}{"@"}{.site}{"\n"}{end}' 2>/dev/null || true)
if [[ -n "$PROBLEMS" ]]; then
    echo "Attributed causes (status.topologyProblems; the conditions show only the highest-ranked one):"
    printf '%s\n' "$PROBLEMS" | sed -e '/^$/d' -e 's/@$/@(group)/' -e 's/^/  /'
fi
BOOTSTRAP_FAILURE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.bootstrapFailure.site}{" ("}{.status.bootstrapFailure.source}{", "}{.status.bootstrapFailure.failedAt}{"): "}{.status.bootstrapFailure.message}' 2>/dev/null || true)
if [[ -n "$BOOTSTRAP_FAILURE" && "$BOOTSTRAP_FAILURE" != " (, ): " ]]; then
    echo "Standing clone failure (status.bootstrapFailure, kept across operator restarts): $BOOTSTRAP_FAILURE"
fi
DIVERGENT_PROMOTION=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.conditions[?(@.type=="DivergentPromotion")].message}' 2>/dev/null || true)
if [[ -n "$DIVERGENT_PROMOTION" ]]; then
    echo "DivergentPromotion: $DIVERGENT_PROMOTION (see playbook 33)"
fi
echo ""
# The emergency failover's fence gate (status.fenceGate, #394/#391): the
# last primary pod (kept through NoPrimary; the re-assert's last authority),
# the sidecar fence timing ceiling with legacyPossible, and the unresolved
# fence failures that block every promotion past their site. The gauges
# come from the operator's /metrics through the API server's pod proxy
# (read-only); only the leader sets them.
echo "--- 2b. Emergency Failover Fence Gate ---"
FG_LAST=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.fenceGate.lastPrimary.site}{"|"}{.status.fenceGate.lastPrimary.pod}{"|"}{.status.fenceGate.lastPrimary.observedAt}' 2>/dev/null || true)
IFS='|' read -r FG_LAST_SITE FG_LAST_POD FG_LAST_AT <<<"$FG_LAST"
if [[ -n "$FG_LAST_SITE" ]]; then
    echo "Last primary (status.fenceGate.lastPrimary): site=$FG_LAST_SITE pod=${FG_LAST_POD:-(unknown: its hostname named no single pod)} observedAt=${FG_LAST_AT:-?}"
    if [[ -z "$ACTIVE_SITE" ]]; then
        echo "  No active site: if every site is read-only, the operator re-asserts $FG_LAST_SITE by itself once every peer answers read-only and holds"
        echo "  nothing it lacks (operator log 're-asserting fenced promoted primary', or 'primary re-assert deferred: ...' with the reason)."
        echo "  Do not set it writable by hand. See playbook 62."
    fi
else
    echo "Last primary (status.fenceGate.lastPrimary): not recorded"
fi
# The pods that may hold the last primary's writes, as a restarted operator
# reads them (JSON; a pod "" is one the operator could not identify).
FG_WRITER=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.metadata.annotations.bloodraven\.shipstream\.io/last-writer}' 2>/dev/null || true)
if [[ -n "$FG_WRITER" ]]; then
    if command -v jq >/dev/null 2>&1 && jq -e '.v == 1' <<<"$FG_WRITER" >/dev/null 2>&1; then
        echo "Pods that may hold its writes (annotation last-writer; 'ended' ones no longer do): $(jq -c 'del(.grants)' <<<"$FG_WRITER")"
        if jq -e '(.grants | length) > 0' <<<"$FG_WRITER" >/dev/null 2>&1; then
            echo "Unrecorded write grants (a blank pod means its identity is unknown)"
            jq -c '.grants[]' <<<"$FG_WRITER"
        fi
    else
        echo "Last-writer annotation: $FG_WRITER"
        if [[ "$FG_WRITER" == *'"grants"'* ]]; then
            echo "Unrecorded write grants appear under grants above. Check every site before a downgrade."
        fi
    fi
    echo "  Another pod of that site gets writes only once every one of them has ended or is out of its lease. Never edit the annotation."
fi
FG_TIMING=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.fenceGate.sidecarTiming.leaseTimeout}{"|"}{.status.fenceGate.sidecarTiming.peerCheckInterval}{"|"}{.status.fenceGate.sidecarTiming.peers}{"|"}{.status.fenceGate.sidecarTiming.witnessSites[*]}{"|"}{.status.fenceGate.sidecarTiming.legacyPossible}{"|"}{.status.fenceGate.sidecarTiming.settledSpecHash}{"|"}{.status.fenceGate.sidecarTiming.updatedAt}' 2>/dev/null || true)
IFS='|' read -r FG_LEASE FG_INTERVAL FG_PEERS FG_WITNESSES FG_LEGACY FG_SETTLED FG_UPDATED <<<"$FG_TIMING"
if [[ -n "$FG_LEASE" ]]; then
    FG_SETTLED_TEXT="no (a rollout that changes the timing may run; the gate waits the recorded, longer timing)"
    [[ -n "$FG_SETTLED" ]] && FG_SETTLED_TEXT="yes"
    echo "Sidecar fence timing ceiling: leaseTimeout=$FG_LEASE peerCheckInterval=${FG_INTERVAL:-?} peers=${FG_PEERS:-?} witnessSites=${FG_WITNESSES:-(none)} legacyPossible=${FG_LEGACY:-false} settled=$FG_SETTLED_TEXT updatedAt=${FG_UPDATED:-?}"
    if [[ "$FG_LEGACY" == "true" ]]; then
        echo "  🟠 A pod may still run a sidecar without the operator lease (v1.10.0 or older): an emergency failover promotes on the labelled legacy path"
        echo "     (Warning FailoverLegacyOldPrimaryUnproven), without a lease proof. Let the ordered update replace every sidecar; avoid maintenance"
        echo "     on primary nodes until legacyPossible clears. See playbook 62."
    fi
    if [[ -z "$FG_WITNESSES" ]]; then
        echo "  🟠 No witness site: no sidecar can vouch for an old primary's lease bound, so a failover that needs it waits. A rollout that changes the peer list may run."
    fi
else
    echo "Sidecar fence timing ceiling: not recorded yet (the gate treats every pod as possibly legacy until the reconciler records it)"
fi
FG_FAILURES=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.fenceGate.unresolvedFenceFailures[*]}{.site}{" pod="}{.pod}{" reportedAt="}{.reportedAt}{"\n"}{end}' 2>/dev/null || true)
if [[ -n "${FG_FAILURES//[[:space:]]/}" ]]; then
    echo "  🔴 Unresolved fence failures (each blocks every emergency promotion past its site until the same pod proves its fence):"
    printf '%s\n' "$FG_FAILURES" | sed -e '/^$/d' -e 's/^/     /'
    echo "     Only after confirming that pod's mysqld is not running (node gone, pod deleted) may the entry be removed from status, with approval: playbook 62."
fi
FG_METRICS=""
for op in $(kubectl get pods -A -l app.kubernetes.io/name=bloodraven -o jsonpath='{range .items[*]}{.metadata.namespace}{"/"}{.metadata.name}{" "}{end}' 2>/dev/null || true); do
    FG_METRICS+=$(kubectl get --raw "/api/v1/namespaces/${op%%/*}/pods/${op#*/}:8080/proxy/metrics" 2>/dev/null \
        | grep -E "^bloodraven_fence_gate_[a-z_]+\{[^}]*fg=\"$NAMESPACE/$MFG_NAME\"|^bloodraven_promotion_session_discoverable\{group=\"$MFG_NAME\",namespace=\"$NAMESPACE\"," || true)
    FG_METRICS+=$'\n'
done
if [[ -n "${FG_METRICS//[[:space:]]/}" ]]; then
    echo "Fence gate metrics (operator /metrics; the leader's):"
    printf '%s\n' "$FG_METRICS" | sed -e '/^$/d' -e 's/^/  /'
    if grep -qE '^bloodraven_fence_gate_pod_proof_armed\{[^}]*\} 0$' <<<"$FG_METRICS" && ! grep -qE '^bloodraven_fence_gate_legacy_primary\{[^}]*\} 1$' <<<"$FG_METRICS"; then
        echo "  Pod proof not armed: the operator started or changed leader within about a minute (the gate is cold for ~60s), or no witness sidecar"
        echo "  is heard. A failover now waits for the lease bound or for a witness. Check the other sites' sidecars (sidecar-probe.sh ... ping)."
    fi
    FG_UNDISCOVERABLE=$(grep -E '^bloodraven_promotion_session_discoverable\{[^}]*\} 0$' <<<"$FG_METRICS" | sed -E 's/.*site="([^"]*)".*/\1/' | sort -u | tr '\n' ' ' || true)
    if [[ -n "${FG_UNDISCOVERABLE// /}" ]]; then
        echo "  🔴 Emergency promotion held on site(s): ${FG_UNDISCOVERABLE% }. The server keeps no connection attributes for the promotion's"
        echo "     session (performance_schema off, or performance_schema_session_connect_attrs_size too small), so no emergency failover"
        echo "     promotes there. Remove that spec.mysqlConf override (the sites restart). See playbook 66."
    fi
else
    echo "Fence gate metrics: unavailable (operator /metrics not reachable through the API server's pod proxy, or no leader has set them)"
fi
FG_EVENTS=$(kubectl get events -n "$NAMESPACE" --field-selector "involvedObject.name=$MFG_NAME" --sort-by=.lastTimestamp \
    -o 'custom-columns=LAST:.lastTimestamp,TYPE:.type,REASON:.reason,COUNT:.count,MESSAGE:.message' --no-headers 2>/dev/null \
    | grep -E 'FailoverAwaitingOldPrimaryFence|FailoverBlockedOldPrimaryFenceFailed|FailoverLegacyOldPrimaryUnproven|SidecarFenceTimingRecordFailed|PromotionSessionUndiscoverable' | tail -n 5 || true)
if [[ -n "$FG_EVENTS" ]]; then
    echo "Fence gate Events (latest 5; playbook 62):"
    printf '%s\n' "$FG_EVENTS" | awk '{ print "  " substr($0, 1, 400) }'
fi
# Residual R1: mysqld boots read_only (not super_read_only) until its
# sidecar fences it, and read_only does not stop SUPER or CONNECTION_ADMIN.
# Read-only query on the active site's pod (grants replicate): accounts that
# hold either privilege directly. Bloodraven's own accounts (the operator
# account, which has ALL PRIVILEGES) are expected; an application account
# is not. Privileges granted through a role are not listed.
FG_GRANT_SITE="${ACTIVE_SITE:-$FG_LAST_SITE}"
if [[ -n "$FG_GRANT_SITE" ]]; then
    FG_GRANT_POD=$(kubectl get pods -n "$NAMESPACE" \
        -l "app.kubernetes.io/name=mysql,app.kubernetes.io/instance=$MFG_NAME,bloodraven.shipstream.io/site=$FG_GRANT_SITE" \
        --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
    FG_GRANT_CONTAINER=""
    if [[ -n "$FG_GRANT_POD" ]]; then
        for c in $(kubectl get pod "$FG_GRANT_POD" -n "$NAMESPACE" -o jsonpath='{.spec.containers[*].name}' 2>/dev/null || true); do
            if [[ "$c" == "mysql" ]]; then FG_GRANT_CONTAINER="$c"; break; fi
            if [[ -z "$FG_GRANT_CONTAINER" && "$c" == *mysql* ]]; then FG_GRANT_CONTAINER="$c"; fi
        done
    fi
    if [[ -n "$FG_GRANT_POD" && -n "$FG_GRANT_CONTAINER" ]]; then
        FG_GRANT_SQL="SELECT CONCAT(u, '@', h, ' ', p) FROM (SELECT User AS u, Host AS h, 'SUPER' AS p FROM mysql.user WHERE Super_priv = 'Y' UNION SELECT USER, HOST, PRIV FROM mysql.global_grants WHERE PRIV = 'CONNECTION_ADMIN') g WHERE u NOT IN ('root', 'mysql.sys', 'mysql.session', 'mysql.infoschema') ORDER BY 1"
        if FG_GRANTS=$(kubectl exec -n "$NAMESPACE" "$FG_GRANT_POD" -c "$FG_GRANT_CONTAINER" -- \
            sh -c 'MYSQL_PWD="${MYSQL_ROOT_PASSWORD:-}" exec mysql -uroot -N -B -e "$1"' sh "$FG_GRANT_SQL" 2>/dev/null); then
            if [[ -n "${FG_GRANTS//[[:space:]]/}" ]]; then
                echo "Accounts holding SUPER or CONNECTION_ADMIN on $FG_GRANT_POD (read_only does not stop them):"
                printf '%s\n' "$FG_GRANTS" | sed -e '/^$/d' -e 's/^/  /'
                echo "  Expected only for Bloodraven's own accounts (the operator account). An application account here can write to a restarted"
                echo "  mysqld before its sidecar fences it: revoke the privilege (with approval). See playbook 62."
            else
                echo "Accounts holding SUPER or CONNECTION_ADMIN: none besides root and MySQL's system accounts"
            fi
        else
            echo "Accounts holding SUPER or CONNECTION_ADMIN: could not be read on $FG_GRANT_POD"
        fi
    fi
fi
# Restart cost (playbook "Measuring restart cost"): per MySQL pod, the mysql
# container's restarts and last termination, the live InnoDB flush settings
# and the dirty pages a shutdown would flush. Read-only.
RC_PODS=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=mysql,app.kubernetes.io/instance=$MFG_NAME" \
    -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.labels.bloodraven\.shipstream\.io/site}{"\n"}{end}' 2>/dev/null || true)
if [[ -n "${RC_PODS//[[:space:]]/}" ]]; then
    RC_UPDATE_PHASE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.updatePhase}' 2>/dev/null || true)
    RC_SQL="SELECT @@innodb_max_dirty_pages_pct, @@innodb_max_dirty_pages_pct_lwm, @@innodb_io_capacity, @@innodb_io_capacity_max, (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_buffer_pool_pages_dirty'), (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_buffer_pool_pages_total')"
    echo "Restart cost (mysql restarts, last exit, InnoDB flush settings; playbook \"Measuring restart cost\"):"
    while read -r RC_POD RC_SITE <&3; do
        [[ -z "$RC_POD" ]] && continue
        RC_LAST=$(kubectl get pod "$RC_POD" -n "$NAMESPACE" \
            -o jsonpath='{range .status.containerStatuses[?(@.name=="mysql")]}restarts={.restartCount} lastExit={.lastState.terminated.exitCode} reason={.lastState.terminated.reason} finishedAt={.lastState.terminated.finishedAt}{end}' 2>/dev/null || true)
        echo "  $RC_POD (site ${RC_SITE:-?}): ${RC_LAST:-mysql container status not reported}"
        if [[ "$RC_LAST" == *"lastExit=137 "* ]]; then
            echo "    🟠 mysql last exited 137 (SIGKILL): its shutdown did not finish, so it started with crash recovery and a cold buffer pool."
            echo "       OOMKilled is memory; otherwise the grace period expired, the sidecar fenced a deleted primary, or it was killed by hand."
        fi
        RC_CONTAINER=""
        for c in $(kubectl get pod "$RC_POD" -n "$NAMESPACE" -o jsonpath='{.spec.containers[*].name}' 2>/dev/null || true); do
            if [[ "$c" == "mysql" ]]; then RC_CONTAINER="$c"; break; fi
            if [[ -z "$RC_CONTAINER" && "$c" == *mysql* ]]; then RC_CONTAINER="$c"; fi
        done
        RC_VALUES=""
        if [[ -n "$RC_CONTAINER" ]]; then
            RC_VALUES=$(kubectl exec -n "$NAMESPACE" "$RC_POD" -c "$RC_CONTAINER" -- \
                sh -c 'MYSQL_PWD="${MYSQL_ROOT_PASSWORD:-}" exec mysql -uroot -N -B -e "$1"' sh "$RC_SQL" 2>/dev/null || true)
        fi
        read -r RC_PCT RC_LWM RC_IOC RC_IOCMAX RC_DIRTY RC_TOTAL <<<"$RC_VALUES" || true
        if [[ -z "${RC_PCT:-}" || -z "${RC_TOTAL:-}" ]]; then
            echo "    InnoDB flush settings: could not be read"
            continue
        fi
        echo "    innodb_max_dirty_pages_pct=$RC_PCT lwm=$RC_LWM innodb_io_capacity=$RC_IOC innodb_io_capacity_max=$RC_IOCMAX dirty pages=$RC_DIRTY of $RC_TOTAL"
        if awk -v v="$RC_PCT" 'BEGIN { exit !(v + 0 == 0) }'; then
            if [[ -z "$RC_UPDATE_PHASE" ]]; then
                echo "    🟠 innodb_max_dirty_pages_pct is 0 and no ordered update runs: left by an interrupted pre-flush or set by hand."
                echo "       Restore it through spec.mysqlConf (or SET GLOBAL to the configured value, with approval), or wait for the next restart."
            else
                echo "    innodb_max_dirty_pages_pct is 0 during an ordered update ($RC_UPDATE_PHASE): a planned pre-flush lowers it for at most 120s."
            fi
        fi
    done 3<<<"$RC_PODS"
fi
echo ""

echo "--- 3. Dragonfly Cache Subsystem ---"
DF_PHASE=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.dragonfly.phase}' 2>/dev/null || echo "N/A")
DF_TAKEOVER=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.dragonfly.replTakeoverSupported}' 2>/dev/null || echo "N/A")
echo "Dragonfly Phase:              $DF_PHASE"
echo "Replication Takeover Ready:   $DF_TAKEOVER"

echo ""
echo "--- 4. Encryption-at-Rest Keyring ---"
kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.encryptionAtRest.sites[*]}Site: {.name} -> Phase: {.phase}, Message: {.message}{"\n"}{end}' 2>/dev/null || echo "Encryption status not available."
EAR_READY=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{range .status.conditions[?(@.type=="EncryptionAtRestReady")]}{.status}{" "}{.reason}{": "}{.message}{end}' 2>/dev/null || true)
if [[ -n "$EAR_READY" ]]; then
    echo "EncryptionAtRestReady: $EAR_READY (True/AllSitesSealed = every site sealed)"
fi

echo ""
echo "--- 5. Pod Health & Restarts ---"
kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/instance=$MFG_NAME" -o wide 2>/dev/null || echo "No pods found."
# The mysql container's last exit, with its termination message: a
# CrashLoopBackOff alone does not say why. Exit code 78 with a
# sealed-keyring-* reason is the launcher refusing a sealed first boot.
MYSQL_EXITS=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/instance=$MFG_NAME" \
    -o jsonpath='{range .items[*]}{.metadata.name}{" mysql exit: "}{range .status.containerStatuses[?(@.name=="mysql")]}{.state.terminated.exitCode}{" "}{.state.terminated.message}{end}{"\n"}{.metadata.name}{" mysql last exit: "}{range .status.containerStatuses[?(@.name=="mysql")]}{.lastState.terminated.exitCode}{" "}{.lastState.terminated.message}{end}{"\n"}{end}' 2>/dev/null \
    | grep -E ' mysql (last )?exit: [0-9]' | awk '{ print substr($0, 1, 400) }' || true)
if [[ -n "$MYSQL_EXITS" ]]; then
    echo "mysql container last exits:"
    echo "$MYSQL_EXITS" | sed 's/^/  /'
    if grep -q 'exit: 78 sealed-keyring-uninitialized-datadir:' <<<"$MYSQL_EXITS"; then
        echo "  🟢 Exit 78 sealed-keyring-uninitialized-datadir: a sealed site lost its data volume and its pod refuses to initialize it on the read-only keyring. The operator normally auto-clones it within minutes; if it does not, see playbook 58."
    fi
    if grep -q 'exit: 78 sealed-keyring-unusable-datadir:' <<<"$MYSQL_EXITS"; then
        echo "  🟠 Exit 78 sealed-keyring-unusable-datadir: a sealed site's data directory holds files but no mysql directory (or cannot be listed). The operator does not recover it by itself: replace its claim, see playbook 58."
    fi
fi

echo ""
echo "--- 6. Recent Anomalous Events (Last 10) ---"
kubectl get events -n "$NAMESPACE" --sort-by=.lastTimestamp 2>/dev/null | tail -n 10 || echo "No events found."
# An aggregated, rate-limited Event can fall out of the last 10: ask for the
# topology manager start history directly. It is history, not current state.
MANAGER_EVENTS=$(kubectl get events -n "$NAMESPACE" --field-selector "involvedObject.name=$MFG_NAME" --sort-by=.lastTimestamp \
    -o 'custom-columns=LAST:.lastTimestamp,TYPE:.type,REASON:.reason,COUNT:.count,MESSAGE:.message' --no-headers 2>/dev/null \
    | grep -E 'TopologyManagerStart(ed|Failed)' || true)
PITR_EVENTS=$(kubectl get events -n "$NAMESPACE" --field-selector "involvedObject.name=$MFG_NAME" --sort-by=.lastTimestamp \
    -o 'custom-columns=LAST:.lastTimestamp,TYPE:.type,REASON:.reason,COUNT:.count,MESSAGE:.message' --no-headers 2>/dev/null \
    | grep -E 'PITRArchive(ReissueRiskDetected|UnsafeHistoryDetected|TailNotArchived)|PITR(DivergentHistoryExcluded|OnHistoryTransactionsExcluded)|PITRReplayTruncated|PITRArchive(EncryptionChangeRefused|KeyChangeRefused|BindingRefused|KeySourceRemoved|KeySnapshotRecreated|KeyMaterialLost|KeySnapshotReadFailed|BindingReleaseRefused|BindingReleaseRejected|BindingLimitReached)|BackupScheduleRefused' || true)
if [[ -n "$MANAGER_EVENTS" ]]; then
    echo "Topology manager start history for $MFG_NAME. History only, not current state, in either direction:"
    echo "  - Warnings are throttled to one per 5 minutes, so a group that recovered and then broke again can still show TopologyManagerStarted last."
    echo "  - The operator forgets a failure episode when it restarts, so a group fixed after an operator restart never gets TopologyManagerStarted and can still show TopologyManagerStartFailed last."
    echo "  Confirm the current state before declaring the manager absent: the operator logs ERROR 'failed to start topology manager' for $NAMESPACE/$MFG_NAME every 30s while it is down"
    echo "  (kubectl logs -n <operator-ns> deploy/bloodraven --since=2m | grep 'failed to start topology manager' | grep '$NAMESPACE/$MFG_NAME'), and status.sites[].lastSeenTime stops advancing. See playbook 24."
    echo "$MANAGER_EVENTS"
fi
# A verification's exclusion and partial-outcome Warnings are recorded on the
# MysqlBackupVerification, not on the group: collect those of the group's
# verifications too.
for verification in $(kubectl get mysqlbackupverifications -n "$NAMESPACE" -l "bloodraven.shipstream.io/failover-group=$MFG_NAME" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true); do
    VERIFICATION_EVENTS=$(kubectl get events -n "$NAMESPACE" --field-selector "involvedObject.kind=MysqlBackupVerification,involvedObject.name=$verification" --sort-by=.lastTimestamp \
        -o 'custom-columns=LAST:.lastTimestamp,TYPE:.type,REASON:.reason,COUNT:.count,MESSAGE:.message' --no-headers 2>/dev/null \
        | grep -E 'PITR(DivergentHistoryExcluded|OnHistoryTransactionsExcluded)|PITRReplayTruncated' | sed "s|^|[verification/$verification] |" || true)
    if [[ -n "$VERIFICATION_EVENTS" ]]; then
        PITR_EVENTS+="${PITR_EVENTS:+$'\n'}$VERIFICATION_EVENTS"
    fi
done
if [[ -n "$PITR_EVENTS" ]]; then
    echo "PITR warnings for $MFG_NAME and its verifications (PITRArchiveReissueRiskDetected: playbook 41; PITRArchiveUnsafeHistoryDetected: playbook 40; PITRArchiveTailNotArchived: playbook 46; PITRDivergentHistoryExcluded, PITROnHistoryTransactionsExcluded, PITRReplayTruncated: playbooks 32 and 42; PITRArchive*Refused/KeyMaterialLost/KeySourceRemoved/BindingLimitReached/BackupScheduleRefused: playbook 26):"
    echo "$PITR_EVENTS"
fi

echo ""
echo "--- 7. Deployment Coordination ---"
bash "$(dirname "${BASH_SOURCE[0]}")/deployment-probe.sh" "$NAMESPACE" "$MFG_NAME" || echo "Deployment evidence unavailable (check jq and read permissions for databases/leases)."

echo ""
echo "--- 8. Backup Completion Metadata ---"
kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o 'jsonpath={range .status.backupSchedules[*]}Schedule: {.name}{"\t"}RetryConflict: {.retryConflict}{"\n"}{end}' 2>/dev/null || echo "Backup schedule status unavailable."
# Project public fields only; never dump credential or passphrase env/volumes.
kubectl get mysqlbackups -n "$NAMESPACE" -l "bloodraven.shipstream.io/failover-group=$MFG_NAME" -o 'custom-columns=NAME:.metadata.name,UID:.metadata.uid,PHASE:.status.phase,ATTEMPT:.status.attempt,LAUNCH_ATTEMPT:.metadata.annotations.bloodraven\.shipstream\.io/backup-attempt,RETRY_OF:.metadata.labels.bloodraven\.shipstream\.io/backup-retry-of,ROOT:.metadata.annotations.bloodraven\.shipstream\.io/backup-retry-root,ROOT_UID:.metadata.annotations.bloodraven\.shipstream\.io/backup-retry-root-uid,JOB:.status.jobName,LOCATION:.status.artifactStorage.location,FG_UID:.status.failoverGroupUID,PITR_ARCHIVE_ID:.status.pitrArchiveID,METADATA:.status.conditions[?(@.type=="MetadataComplete")].status,REASON:.status.conditions[?(@.type=="MetadataComplete")].reason,INVENTORY:.status.dump.inventory,SCHEMAS:.status.dump.schemaCount,RETENTION:.spec.retentionPolicy,KEPT_PAST_RETENTION:.status.conditions[?(@.type=="KeptPastRetention")].status' 2>/dev/null || echo "Backup status unavailable."
kubectl get jobs -n "$NAMESPACE" -l "bloodraven.shipstream.io/failover-group=$MFG_NAME,bloodraven.shipstream.io/resource=backup" -o 'custom-columns=NAME:.metadata.name,OWNER_UID:.metadata.ownerReferences[*].uid,SUCCEEDED:.status.succeeded,CONTAINERS:.spec.template.spec.containers[*].name,STORAGE:.spec.template.spec.containers[*].env[?(@.name=="BLOODRAVEN_STORAGE_TYPE")].value,OUTPUT:.spec.template.spec.containers[*].env[?(@.name=="BLOODRAVEN_OUTPUT_URL")].value,BUCKET:.spec.template.spec.containers[*].env[?(@.name=="BLOODRAVEN_S3_BUCKET")].value' 2>/dev/null || echo "Backup Job inputs unavailable."
echo "Artifact cleanup (Terminating backups show DELETING; CLEANUP is the ArtifactCleanup reason):"
kubectl get mysqlbackups -n "$NAMESPACE" -l "bloodraven.shipstream.io/failover-group=$MFG_NAME" -o 'custom-columns=NAME:.metadata.name,DELETING:.metadata.deletionTimestamp,POLICY:.spec.deletionPolicy,CLEANUP_START:.status.cleanupStartTime,LOCATION:.status.artifactStorage.location,BUCKET:.status.artifactStorage.bucket,CLAIM:.status.artifactStorage.claimName,CLEANUP:.status.conditions[?(@.type=="ArtifactCleanup")].reason,MESSAGE:.status.conditions[?(@.type=="ArtifactCleanup")].message' 2>/dev/null || echo "Artifact cleanup status unavailable."
kubectl get pods -n "$NAMESPACE" -l "bloodraven.shipstream.io/failover-group=$MFG_NAME,bloodraven.shipstream.io/resource=backup-cleanup" -o 'custom-columns=POD:.metadata.name,BACKUP:.metadata.labels.bloodraven\.shipstream\.io/mysqlbackup,PHASE:.status.phase,EXIT:.status.containerStatuses[*].state.terminated.exitCode,VERDICT:.status.containerStatuses[*].state.terminated.message' 2>/dev/null || echo "Cleanup pods unavailable."
if command -v jq >/dev/null 2>&1; then
  echo "Verification holds (backup -> {verification-hold.bloodraven.shipstream.io/<uid>: verification}):"
  kubectl get mysqlbackups -n "$NAMESPACE" -l "bloodraven.shipstream.io/failover-group=$MFG_NAME" -o json 2>/dev/null | \
    jq -r '.items[] | select(.metadata.annotations // {} | keys | any(startswith("verification-hold.bloodraven.shipstream.io/"))) |
      "\(.metadata.name)\t\(.metadata.annotations | with_entries(select(.key | startswith("verification-hold.bloodraven.shipstream.io/"))) | tojson)"' \
    || echo "Verification holds unavailable."
fi
echo ""
echo "--- 9. Verification Execution Source ---"
kubectl get mysqlbackupverifications -n "$NAMESPACE" -l "bloodraven.shipstream.io/failover-group=$MFG_NAME" -o 'custom-columns=NAME:.metadata.name,PHASE:.status.phase,JOB:.status.jobName,BACKUP:.status.backupRef.name,BACKUP_UID:.status.backupRef.uid,LOCATION:.status.backupRef.artifactStorage.location,STORAGE:.status.backupRef.artifactStorage.type,VERIFIED:.status.conditions[?(@.type=="Verified")].status,REASON:.status.conditions[?(@.type=="Verified")].reason' 2>/dev/null || echo "Verification status unavailable."
echo "Verification point-in-time results (status.pointInTime):"
kubectl get mysqlbackupverifications -n "$NAMESPACE" -l "bloodraven.shipstream.io/failover-group=$MFG_NAME" -o 'custom-columns=NAME:.metadata.name,MODE:.status.pointInTime.mode,OUTCOME:.status.pointInTime.outcome,STOP:.status.pointInTime.stopTime,NEWEST:.status.pointInTime.newestReplayedCommitTime,ARCHIVE:.status.pointInTime.archive.archiveID,SITES:.status.pointInTime.replaySites,TXNS:.status.pointInTime.replayedTransactionCount,DIVERGENT_EXCLUDED:.status.pointInTime.excludedDivergentTransactionCount,ON_HISTORY:.status.pointInTime.onHistoryExclusionCount,GTID_EXECUTED:.status.pointInTime.gtidExecuted' 2>/dev/null || echo "Verification point-in-time results unavailable."
kubectl get jobs -n "$NAMESPACE" -l "bloodraven.shipstream.io/failover-group=$MFG_NAME,bloodraven.shipstream.io/resource=backup-verification" -o 'custom-columns=NAME:.metadata.name,OWNER_UID:.metadata.ownerReferences[*].uid,SNAPSHOT:.spec.template.metadata.annotations.bloodraven\.shipstream\.io/verification-backup,INPUT:.spec.template.spec.containers[*].env[?(@.name=="BLOODRAVEN_INPUT_URL")].value,DECRYPT_STORAGE:.spec.template.spec.initContainers[?(@.name=="decrypt-download")].env[?(@.name=="BLOODRAVEN_STORAGE_TYPE")].value,DECRYPT_PREFIX:.spec.template.spec.initContainers[?(@.name=="decrypt-download")].env[?(@.name=="BLOODRAVEN_SOURCE_PREFIX")].value,DECRYPT_BUCKET:.spec.template.spec.initContainers[?(@.name=="decrypt-download")].env[?(@.name=="BLOODRAVEN_S3_BUCKET")].value' 2>/dev/null || echo "Verification Job inputs unavailable."
echo ""
echo "--- 10. Tenant Databases ---"
# After a change of primary every Ready MysqlDatabase is verified on the new
# primary and stays Ready meanwhile; status.verifiedTime and
# status.activeSite are its receipt. A Ready tenant whose receipt lags the
# group's active site or its last failover is not verified there yet:
# normal for seconds to a few minutes after a failover, a stalled sweep past
# 5 minutes. Status fields only; tenant Secrets are never read.
TENANT_GROUP_REF=$(kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o jsonpath='{.status.activeSite}{"|"}{.status.lastFailover.time}' 2>/dev/null || true)
TENANT_ACTIVE="${TENANT_GROUP_REF%%|*}"
TENANT_FAILOVER_TIME="${TENANT_GROUP_REF#*|}"
[[ "$TENANT_GROUP_REF" == *"|"* ]] || TENANT_FAILOVER_TIME=""
TENANTS=$(kubectl get mysqldatabases.shipstream.io -n "$NAMESPACE" -o jsonpath="{range .items[?(@.spec.failoverGroupRef.name==\"$MFG_NAME\")]}{.metadata.name}{\"|\"}{.status.phase}{\"|\"}{.status.conditions[?(@.type==\"Ready\")].reason}{\"|\"}{.status.activeSite}{\"|\"}{.status.verifiedTime}{\"\n\"}{end}" 2>/dev/null || true)
TENANT_TOTAL=0
TENANT_READY=0
TENANT_STALE=()
TENANT_NOT_VERIFIED=()
while IFS='|' read -r t_name t_phase t_reason t_site t_verified; do
    [[ -n "$t_name" ]] || continue
    TENANT_TOTAL=$((TENANT_TOTAL + 1))
    if [[ "$t_reason" == "PrimaryNotVerified" ]]; then
        TENANT_NOT_VERIFIED+=("$t_name")
    fi
    [[ "$t_phase" == "Ready" ]] || continue
    TENANT_READY=$((TENANT_READY + 1))
    # RFC 3339 UTC times in whole seconds compare as strings.
    if [[ -n "$TENANT_ACTIVE" && "$t_site" != "$TENANT_ACTIVE" ]] || [[ -z "$t_verified" ]] ||
        [[ -n "$TENANT_FAILOVER_TIME" && "$t_verified" < "$TENANT_FAILOVER_TIME" ]]; then
        TENANT_STALE+=("$t_name activeSite=${t_site:-none} verifiedTime=${t_verified:-none}")
    fi
done <<<"$TENANTS"
if [[ "$TENANT_TOTAL" -eq 0 ]]; then
    echo "No MysqlDatabase on this group."
else
    echo "MysqlDatabases: $TENANT_TOTAL ($TENANT_READY Ready)"
    if [[ ${#TENANT_NOT_VERIFIED[@]} -gt 0 ]]; then
        echo "🟡 Pending/PrimaryNotVerified (not verified on the group's primary within 5 minutes, 15 at the latest; recovers once the primary answers, see playbook 59): ${#TENANT_NOT_VERIFIED[@]}"
        printf '  %s\n' "${TENANT_NOT_VERIFIED[@]:0:20}"
        [[ ${#TENANT_NOT_VERIFIED[@]} -le 20 ]] || echo "  ... and $(( ${#TENANT_NOT_VERIFIED[@]} - 20 )) more"
    fi
    if [[ ${#TENANT_STALE[@]} -gt 0 ]]; then
        echo "Ready but not yet verified on the active site ${TENANT_ACTIVE:-unknown} (last failover ${TENANT_FAILOVER_TIME:-none}): ${#TENANT_STALE[@]}"
        echo "  Normal for a few minutes after a failover or an operator upgrade. Past 5 minutes, read the operator log 'tenant verification snapshot' for this group: see playbook 59."
        printf '  %s\n' "${TENANT_STALE[@]:0:20}"
        [[ ${#TENANT_STALE[@]} -le 20 ]] || echo "  ... and $(( ${#TENANT_STALE[@]} - 20 )) more"
    fi
fi
echo ""
echo "======================================================================="
echo "✅ Triage scan completed."
echo "======================================================================="
