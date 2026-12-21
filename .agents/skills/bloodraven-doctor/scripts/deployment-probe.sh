#!/usr/bin/env bash
# Read-only deployment coordination evidence; never outputs tokens or hashes.
set -euo pipefail

if [[ $# != 2 ]]; then
    echo "Usage: bash $0 <namespace> <group>" >&2
    exit 1
fi
NAMESPACE="$1"
MFG_NAME="$2"
for tool in kubectl jq; do
    command -v "$tool" >/dev/null || { echo "Required tool missing: $tool" >&2; exit 1; }
done

echo "--- Deployment topology and planned operations ---"
kubectl get mysqlfailovergroups.shipstream.io "$MFG_NAME" -n "$NAMESPACE" -o json | jq '{
    group: .metadata.name, namespace: .metadata.namespace,
    activeSite: .status.activeSite, topologyGeneration: .status.topologyGeneration,
    # Active site identity as status last recorded it; the deployment API
    # field activeSiteObservation carries the per-poll value.
    activeSiteIdentity: (.status.activeSite as $active |
        [.status.sites[]? | select(.name == $active) | {serverUUID, gtidExecuted, lastSeenTime}] | first),
    plannedFailover: (.status.plannedFailover // null | if . == null then null else {
        runID, phase, sourceSite, targetSite,
        outcome: .result.outcome, reason: .result.reason, warnings: .result.warnings,
        waitReason: .admission.waitReason, deferReason: .admission.deferReason,
        retryTime: .admission.retryTime, deadlineTime: .admission.deadlineTime,
        fenceState: .fence.state, promotionState: .promotion.state, rollbackReason: .rollback.reason,
        message} end),
    plannedFailoverTerminalMarker: (.metadata.annotations // {})["bloodraven.shipstream.io/planned-failover-terminal"],
    plannedFailoverHold: .status.plannedFailoverHold,
    automaticFailoverHeld: ([.status.conditions[]? | select(.type == "AutomaticFailoverHeld") | {status, reason, observedGeneration}] | first),
    # The hold the operator enforces (its PlannedHoldFrom): the status record,
    # else a nameless hold from a True condition, else a terminal marker with
    # outcome ManualRecoveryRequired (a run that ended while status writes
    # were stalled). null = no hold.
    plannedHold: (
        ((.metadata.annotations // {})["bloodraven.shipstream.io/planned-failover-terminal"] // "" |
            (try fromjson catch null) |
            # A hold fails closed, as in the operator (parseHoldMarker): any
            # schemaVersion, a run, outcome ManualRecoveryRequired. A reason
            # is kept only from a marker this release reads strictly.
            if type == "object" and (.runID | type) == "string" and (.runID | test("\\S")) then
                (if .schemaVersion == 1 then . elif .outcome == "ManualRecoveryRequired" then {runID, outcome, reason: ""} else null end)
            else null end) as $marker |
        ([.status.conditions[]? | select(.type == "AutomaticFailoverHeld" and .status == "True")] | length > 0) as $condHeld |
        if .status.plannedFailoverHold != null then
            {runID: .status.plannedFailoverHold.runID, reason: .status.plannedFailoverHold.reason,
             source: (if $marker != null and $marker.outcome == "ManualRecoveryRequired" and $marker.runID == .status.plannedFailoverHold.runID then "status+marker" else "status" end)}
        elif $condHeld then {runID: "", reason: "", source: "condition"}
        elif $marker != null and $marker.outcome == "ManualRecoveryRequired" then {runID: $marker.runID, reason: ($marker.reason // ""), source: "marker"}
        else null end),
    updatePhase: .status.updatePhase,
    restoreInPlace: .status.restoreInPlace, dragonflyUpgrade: .status.dragonfly.upgrade,
    restoreDamage: .status.restoreDamage,
    awaitingPrimaryObservation: .metadata.annotations["bloodraven.shipstream.io/awaiting-primary-observation"],
    restoreReclones: (.status.restoreReclones // null | if . == null then null else {phase, pending} end),
    degraded: ([.status.conditions[]? | select(.type == "Degraded") | {status, reason}] | first),
    bootstrapping: ([.status.conditions[]? | select(.type == "Bootstrapping") | {status, reason}] | first),
    revokeRequested: ((.metadata.annotations // {}) | has("bloodraven.shipstream.io/revoke-deployment-leases")),
    # spec.deployment.admitDuringNonActiveRecovery: true lets the deployment
    # API grant leases while only non-active sites recover. nonActiveSites
    # lists candidates with the fields the waiver reads; the deployment
    # API GET (stable, unstableReason, nonActiveRecovery) is the answer.
    admitDuringNonActiveRecovery: (.spec.deployment.admitDuringNonActiveRecovery // false),
    # The waiver reads the attribution of every cause by the operator (#366).
    # It waives nothing while the block is absent, truncated, older than
    # metadata.generation or no longer matches its digest; the GET answers.
    generation: .metadata.generation,
    topologyProblems: (.status.topologyProblems // null),
    bootstrapFailure: (.status.bootstrapFailure // null),
    cloneAttemptsWithoutOutcome: ((.metadata.annotations // {})["bloodraven.shipstream.io/clone-server-uuid"] // null
        | if . == null then [] else (try (fromjson | keys) catch ["<unreadable>"]) end),
    nonActiveSites: (.status.activeSite as $active | (.status.restoreReclones.pending // []) as $reclone |
        [.status.sites[]? | select(.name != $active) | {name, state, lastProbeAnswer, replication, replicationError, recoveryState,
            divergenceDetectedBy, divergentGtid, lostComparedTo, sourceConvergenceState, sourceConvergenceReason,
            restoreReclonePending: (.name as $n | $reclone | index($n) != null)}])
}'

echo "Degraded reason RestoreReclonePending (restoreReclones.pending non-empty) keeps the deployment API unstable until the post-restore reclones finish or a Held queue is resolved (playbook 20)."
echo "A non-terminal plannedFailover phase, a planned-failover claim, or a hold (plannedHold non-null: automaticFailoverHeld status=True, status.plannedFailoverHold, or a ManualRecoveryRequired terminal marker) keeps it unstable: unstableReason PlannedFailover for a run in flight or its claim, AutomaticFailoverHeld for a hold; a hold needs a human acknowledgement (playbook 38)."
echo "AwaitingPrimaryObservation holds deployment leases until the operator observes a unique writer or an administrator acknowledges the exact marker. RestoreDamagedPrimary requires repair or explicit acceptance (playbook 22). The deployment API remains authoritative for lease admission."
echo "Degraded reason BootstrapFailed (a failed clone whose target does not replicate yet) keeps it unstable (unstableReason BootstrapFailed) until the site replicates, reports another server_uuid, or a new clone starts. bootstrapFailure records it and survives operator restarts."
echo "With admitDuringNonActiveRecovery=true, the deployment API GET (stable, unstableReason, nonActiveRecovery) is the authoritative answer; nonActiveSites lists candidates. A site is waived only when every default check it fails is waivable (unreachable, not replicating, an old primary's divergence or attributed own loss, being reattached, sourceConvergenceReason ProbeFailed, MutationFailed, GTIDDiverged or OwnTransactionsLost), its lastProbeAnswer is ReadOnly, and a divergentGtid it carries holds none of the active site's server_uuids. Every cause in topologyProblems.items must be lag, a divergence report, or a waivable reason on a waived site; a cause with no site (the whole group), on the active site or on a site that is not waived refuses. Nothing is waived while topologyProblems is absent, truncated, older than generation or stale (the GET then answers with the default reason). Still gating: a writable, Unknown or writable-answering site, restoreReclonePending, SourceMismatch, RestorePeerHold or ActiveProbeFailed, a clone (bootstrapping True), BootstrapFailed, a site listed in cloneAttemptsWithoutOutcome, and any recovery on the active site (playbook 6)."

echo "--- Declared deployment callers ---"
kubectl get mysqldatabases.shipstream.io -n "$NAMESPACE" -o json | jq --arg group "$MFG_NAME" '
    [.items[] | select(.spec.failoverGroupRef.name == $group) |
    {instance: .metadata.name, deploymentClients: (.spec.deploymentClients // [])}]'

# The deployment Lease record schemaVersion this release's operator reads
# (deploymentLeaseRecordSchemaVersion in internal/controller/deployment_leases.go).
LEASE_RECORD_SCHEMA_VERSION=1

echo "--- Durable deployment Lease records (not leader election) ---"
kubectl get leases.coordination.k8s.io -n "$NAMESPACE" -o json | jq --arg group "$MFG_NAME" --argjson supported "$LEASE_RECORD_SCHEMA_VERSION" '
    [.items[] | select(any(.metadata.ownerReferences[]?; .kind == "MysqlFailoverGroup" and .name == $group)) |
    select(.metadata.annotations["bloodraven.shipstream.io/deployment-lease"] != null) |
    {name: .metadata.name, record: (.metadata.annotations["bloodraven.shipstream.io/deployment-lease"] |
        (try fromjson catch {state: "invalid_record"}) |
        {schemaVersion, readable: (.schemaVersion == $supported), kind, operationId, instance, namespace, serviceAccount, expiresAt,
                    topologyGeneration, createdAt, state, reason})}]'

echo "Lease records are observations; expiry is enforced by the operator clock. Do not delete or edit a readable one (readable=true)."
echo "A record with readable=false has a schemaVersion this operator does not read (it reads $LEASE_RECORD_SCHEMA_VERSION): lease requests for the group are refused (Degraded=True/MetadataVersionUnsupported) until it is gone. Run the operator release that wrote it, or, once no deployment client uses it, delete that Lease (playbook 44)."
