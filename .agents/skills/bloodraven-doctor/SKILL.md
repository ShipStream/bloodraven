---
name: bloodraven-doctor
description: >-
  Expert Day-2+ diagnostic, troubleshooting, and remediation copilot for Bloodraven MySQL clusters.
  Activates when diagnosing issues with MySQLFailoverGroup resources, replication lag, split-brain,
   stuck failovers, deployment lease revocation or holds, broken keyrings, Dragonfly caching degradation,
   backup/restore failures, or platform errors.
---

# Bloodraven Doctor (`bloodraven-doctor`)

`bloodraven-doctor` provides systematic, non-destructive diagnosis and actionable remediation for Bloodraven MySQL clusters running in Kubernetes environments.

When an operator or developer encounters issues with a cluster, replication, failover, backup, encryption, or Dragonfly caching, follow this structured runbook.

---

## Safety & Non-Destructive Operation Rules

1. **Read-Only First**: Initial triage and diagnostics MUST ONLY query cluster state, metrics, logs, and sidecar endpoints. Do NOT modify CRDs, trigger promotions, restart pods, or wipe PVCs during investigation without explicit user approval.
2. **First-Party Tools**: Use `kubectl bloodraven <command>` (the official day-2 plugin) wherever applicable (`status`, `promote`, `reclone`, `backup`, `verify-backup`, and `migrate-storage` after an upgrade that changes the CRDs' storage version).
3. **Transparent Remediation**: Before executing any state-changing command:
   - State the **Root Cause**.
   - State the **Blast Radius & Downtime Impact**.
   - State the **Data Loss Risk (RPO / RTO)**.
   - Present the exact command and seek user confirmation.
4. **Dynamic Container Resolution**: Never assume fixed container names (e.g. `sidecar` vs `bloodraven-sidecar`). Always discover container names dynamically from `.spec.containers[*].name`. Helper scripts in `scripts/` handle this automatically.
5. **Resource name**: the `mfg` short name exists only once the v1.6.0 CRD is applied. If `kubectl get mfg` reports "the server doesn't have a resource type", use `mysqlfailovergroup` (or `mysqlfailovergroups.shipstream.io`); the helper scripts already do. Likewise `mbk` (MysqlBackup) and `mbv` (MysqlBackupVerification) exist only from v1.7.0 on; spell out `mysqlbackups` and `mysqlbackupverifications` against an older CRD.
6. **Script location**: commands in this skill and its references write the helper scripts as `./.agents/skills/bloodraven-doctor/scripts/<name>.sh`, which is where they are in the Bloodraven repository and in a project where the skill was added with `npx skills add shipstream/bloodraven`, run from that root. When the skill is installed anywhere else (a global install puts it under `~/.agents/skills/bloodraven-doctor/`), run the same script from the `scripts/` directory beside this file. The scripts take the same arguments either way.

---

## Systematic Diagnostic Workflow

```mermaid
graph TD
    A[Trigger / Alert / User Request] --> B[Phase 1: Discover & Scope]
    B --> C[Phase 2: 60-Second Fast Triage]
    C --> D{Anomalies Detected?}
    D -- No --> E[Report Cluster Healthy]
    D -- Yes --> F[Phase 3: Deep Component Probe]
    F --> G[Replication / GTID]
    F --> H[Keyring / Encryption]
    F --> I[Dragonfly Caching]
    F --> J[DNS / Ingress]
    F --> K[Backup / Restore / PITR]
    F --> L[Operator / K8s Platform]
    G & H & I & J & K & L --> M[Phase 4: Root Cause & Runbook Map]
    M --> N[Phase 5: Remediation Proposal & Verification]
```

### Phase 1: Discover & Scope

1. Identify the target namespace and `MySQLFailoverGroup` (MFG):
   ```bash
   kubectl get mysqlfailovergroups.shipstream.io -A
   ```
2. If multiple groups exist and the user didn't specify one, ask or list the options.

### Phase 2: The 60-Second Fast Triage

Run the bundled triage script or execute the baseline inspection:

```bash
# Option A: Run the bundled non-destructive triage script
./.agents/skills/bloodraven-doctor/scripts/triage.sh -n <namespace> <group-name>

# Option B: Run native kubectl bloodraven status
kubectl bloodraven status <group-name> -n <namespace>
```

Check the core conditions and status fields:
- `.status.activeSite`: Is there an active primary site?
- `.status.topologyGeneration`: Has authoritative topology changed since the deployment's grant or the start of this investigation? This is durable across restarts, not the CR generation.
- `.status.observedGeneration` against `.metadata.generation`: has the topology manager applied the latest spec? Equal means it has (an edit that leaves its configuration unchanged, such as a backup-schedule-only change, still advances it). Lower means the last spec edit is not applied yet, and the topology conditions (`Ready`, `Degraded`, `Bootstrapping`, `Updating`, `RecoveryPending`), which carry the same `observedGeneration`, still describe the previous spec. `DivergentPromotion` keeps the generation at which its record was written, because only an administrator removes it. A gap that does not close within a few polls usually means no topology manager runs for the group (section 7c). `AutomaticFailoverHeld`, the PITR, S3-credential and encryption conditions carry the generation their own writer evaluated, and `.status.encryptionAtRest.observedGeneration` is the encryption reconcile's own, so they can differ legitimately.
- `.status.plannedFailover`: read `phase`, `runID`, `result.outcome`, `result.reason`, `result.warnings` and `admission` (`kubectl bloodraven status` prints them, each warning and wait reason with what it means, and a `Next step:` line for a terminal outcome that follows the reason and the warnings; it shows `admission.waitReason` as the `Last recorded wait` only while the run is `Admitting` or `Deferred` and no terminal marker ended it, because a run past admission keeps a stale `admission` block. Even while the run waits it is the latest reason the operator recorded, not a live check: confirm the blocker before acting on it). The deployment API's `operations.plannedFailover` carries the same `runID` and, while the run waits for admission, `waitReason`. The acknowledgement command `status` prints carries `--run-id` and the `--kubeconfig`/`--context` given to `status`. The phases are `Admitting`, `Deferred`, `Fencing`, `Draining`, `WaitingForLag`, `WaitingForDragonflySync`, `PromotingDragonfly`, `Promoting`, `Publishing`, `RollingBack`, `Succeeded`, `Failed`.
  - `Deferred` with `admission.deferReason: DeploymentHold` normally means a live deployment hold, not a failed promotion. Inspect `admission.retryTime` and the message's operation ID and instance. If it remains deferred past expiry, check operator logs for Lease persistence errors.
  - `Admitting` owns nothing and fences nothing; `admission.waitReason` says what it waits for. `PeerUnreadable` means a `PrimaryCandidate` or `DisasterRecovery` site does not answer: a planned failover is strict and will end `NotStarted/AdmissionTimeout` after 2 minutes. That is by design, not a bug. `AuthorityUnsettled` with an empty `status.activeSite` (or a newer failover record not yet published) means an emergency failover is in flight: admission skips validation until it settles, then a run whose target was just promoted ends `NotStarted/AlreadyActive`. Investigate the emergency failover, not the planned run.
  - `Failed`: route by `result.outcome` with the [alert matrix](./references/alert_runbook_matrix.md) (`NotStarted`/`RolledBack`: nothing to recover, except a `RolledBack` carrying the warning `TargetReplicationNotRestored`: the target was left without a working replication channel and nothing re-points it automatically, so follow step 4 of [playbook 23](./references/troubleshooting_playbooks.md#23-ordered-update-stalls-on-the-active-site-maintenance-handoff-aborted) on the target, after first setting `super_read_only=ON` on it by hand when the result also carries `TargetSuperReadOnlyNotRestored`; `SourceLeftFenced`: [playbook 37](./references/troubleshooting_playbooks.md#37-planned-failover-left-the-source-fenced), plus the same channel restore when it carries `TargetReplicationNotRestored`; `PromotedUnconfirmed`: matrix row; `ManualRecoveryRequired`: [playbook 38](./references/troubleshooting_playbooks.md#38-automation-held-after-a-planned-failover-automaticfailoverheld); with `result.reason: SourceUnfenced` the hold is for a source that restarted on older data and is writable, the message names the transactions it lost, and no site that holds them may be recloned before they are saved). A `SourceLeftFenced` message that says `source "<site>" left as it is` means the run did not prove its fence: read the source's flags before assuming it is fenced.
  - A `bloodraven.shipstream.io/planned-failover-terminal` annotation naming the run ends it whatever `phase` says (status writes had stalled); `kubectl bloodraven status` prints `Ended by terminal marker: <outcome>:<reason>` and `kubectl bloodraven promote --wait` returns that outcome. A confirmed promotion is ended by the marker only once its failover record is durable; until then the operator logs `planned failover: status stalled, but the promotion's failover record is not durable yet; retrying` and keeps retrying (both the status and the annotation write paths are failing: fix RBAC/webhooks).
  - `Promoting` or `Publishing` with the claim already released (`planned failover: claim released` `why=publishing`) is normal: once the promotion is confirmed, recorded and published, only the `Publishing` status write is left and automation (split-brain resolution, Dragonfly follow-ups, rollouts and snapshot upgrades included) is no longer deferred. After a restart such a `Promoting` block is not re-claimed when its own failover record is durable (`planned failover: promotion already recorded; publishing without the claim`), and if the `Publishing` write keeps failing the terminal marker ends it after 10 seconds. The run's own evidence for this is the `bloodraven.shipstream.io/planned-failover-confirmed` annotation (`<runID>:since=<time>`), written before the claim is released and removed when the run ends; a leftover one from a finished run is removed by the next pass.
  - Operator log `reconcile failed while a planned failover is in flight; retrying on the planned-failover cadence` means an unrelated reconcile step (credentials, ConfigMaps, Deployments, Services, PDB, a restore, a Dragonfly snapshot upgrade) is failing while a run owns the sites. The run keeps going on its own cadence; diagnose that step's `error` as its own problem.
- `.status.rollout`: the group's place in the operator's paced rollout of a pod change that an operator release causes (`triage.sh` prints it as `Paced rollout:`, `kubectl bloodraven status` as `Rollout:` while it is not `Complete`). Absent means the group has had nothing to roll, or the installed CRD is older than the operator and drops the field (Event `RolloutRecordNotStored`; no group is rolled then). `Pending` means the group keeps its old pods and spec changes that restart pods wait with it: `WaitingForSlot` and `RolloutHalted` name the group that holds the slot in `message`, `GroupNotStable` gives the reason the group is passed over, `NotStarted` follows a deferred admission. `Admitted` and `Rolling` mean it holds the slot. `Stalled` means its roll started and has not finished: it keeps the slot and no other group is rolled. Pods that did not roll after an operator upgrade are usually this record working as designed, not a fault. See [playbook 50](./references/troubleshooting_playbooks.md#50-pods-did-not-roll-after-an-operator-upgrade-or-the-paced-rollout-is-halted).
- `.status.conditions`:
  - `Ready == True`? `True/Healthy` is the only good answer. `False/NoWritablePrimary` means no site is writable, `False/PlannedWritePause` that the operator paused writes itself for a maintenance handoff or a planned failover (`Degraded` is `False` with the same reason, and the message names the operation), `False/ReplicationUnhealthy` a writable site with a replica whose replication is not healthy, `False/InitFromBackupInProgress` or `False/InitFromBackupFailed` an `initFromBackup` restore that has not succeeded; `Unknown/Initializing` follows an operator start.
  - `Degraded == False` (reason `Healthy`)? When `True`, the reason is the most important problem, in this order: a cross-site alert (`SplitBrain`, `NoPrimary`, `TotalLoss`, `CrossSiteAlert`), `BootstrapFailed`, `SiteUnhealthy` (a site unreachable while the primary is up, the failover row about to promote, or a writable non-promotable site being fenced), then the per-site reasons (`ReplicationBroken`, `ReplicationError`, `ReplicationLagging`, `ReplicationSourceMismatch`, `DivergentTransactions`, `RestoreReclonePending`). `DivergentTransactions` outranks the replication reasons; `WorkloadSelectorMismatch` (a site's Deployment or Dragonfly StatefulSet has an immutable selector the operator does not render, so it is refused, not updated) and `MetadataVersionUnsupported` (the planned-failover terminal marker or a deployment lease record has an unknown `schemaVersion`) outrank the replication reasons and `RestoreReclonePending`. Both come with a Warning Event of the same reason naming the object: [playbook 44](./references/troubleshooting_playbooks.md#44-a-site-workload-is-refused-workloadselectormismatch-or-an-internal-payload-is-unreadable-metadataversionunsupported).
  - `.status.topologyProblems.items`: every cause behind `Degraded`, `RecoveryPending` and `Bootstrapping`, `{condition, reason, site}`, with no `site` for a cause of the whole group. Each condition shows only its highest-ranked cause (a replica's `ReplicationError` over a hidden `SplitBrain`, a divergence over a refusal); read this list to see all of them and which site each belongs to. It is written in the same status write as the conditions and bound to them by `digest`; `observedGeneration` other than `metadata.generation` (or than a described condition's), a change of `status.restoreReclones.pending`, or a write since that did not refresh it (an older operator after a rollback, the write that first reports a clone's outcome) makes it stale until the next full status write. Never edit it by hand: the deployment API waives nothing on an attribution whose digest does not match.
  - `Bootstrapping == False`? It is `True` only while a clone runs (reason `Cloning`, `WaitingForRestart` or `SetupReplication`). `False/NotBootstrapping` is both "no clone yet" and "the last clone succeeded" (message `<Bootstrap|Reclone|Auto-clone> completed successfully`). `False/BootstrapFailed` means the last clone failed; it also sets `Degraded=True/BootstrapFailed`, which stands, and refuses deployment leases (`unstableReason: BootstrapFailed`), until the target replicates (`replication` `Healthy` or `Lagging`) or is the writable primary, or a new clone starts; once the target has replicated, a later break of it reports its own reason, not the old clone failure. The standing failure is recorded in `.status.bootstrapFailure` (`site`, `source`, `message`, `failedAt`, `serverUUID`) and restored after an operator restart or manager replacement, so both conditions keep reporting it; the record is dropped when the target replicates, becomes the primary, reports another `server_uuid` than `.status.bootstrapFailure.serverUUID` (it was cloned or rebuilt since; an empty `serverUUID` never resolves this way), a new clone starts, or the target leaves `spec.sites`. A failed clone that a restarted operator finds in the recipient's `clone_status` is recorded there before the `bloodraven.shipstream.io/clone-server-uuid` entry is removed; while another failure holds the record, that entry stays and the site is never waived by the deployment API. The keyring hold is released either way. An operator before this field drops the failure on restart: there, check the target's `replication` too. A clone you asked for has finished when `Bootstrapping` reads `False/NotBootstrapping` with a `lastTransitionTime` after the request **and** the target site's `status.sites[].replication` is `Healthy` or `Lagging`; `NotBootstrapping` alone proves nothing.
  - `AutomaticFailoverHeld` absent or `False` (and no `.status.plannedFailoverHold`, and no `bloodraven.shipstream.io/planned-failover-terminal` marker with `"outcome":"ManualRecoveryRequired"`)? A run that ended `ManualRecoveryRequired` while status writes were stalled is recorded only by that marker: no condition, no hold record, an empty `result.outcome`, yet the group is held exactly the same (`triage.sh` reports it as `held by the terminal marker only`, `deployment-probe.sh` as `plannedHold.source: marker`, and `kubectl bloodraven ack-planned-failover-hold` reads the run from the marker). A `True` condition, which summarises `.status.plannedFailoverHold`, means a planned failover ended `ManualRecoveryRequired` and **automatic failover, split-brain resolution, the re-assert, ordered updates, rotations, recovery and DNS reconcile are held for the group** until a human resolves the split brain and acknowledges it (`kubectl bloodraven status <group>` prints an `Automation hold:` section with the run, its sites, a pending or mismatched acknowledgement, and the exact command; `kubectl bloodraven ack-planned-failover-hold <group>`, which writes `bloodraven.shipstream.io/acknowledge-planned-failover-hold=<runID>` with `.status.plannedFailoverHold.runID`). Page on it; see [playbook 38](./references/troubleshooting_playbooks.md#38-automation-held-after-a-planned-failover-automaticfailoverheld). The operator exports every form of the hold, the marker-only one included, as `bloodraven_automatic_failover_held{namespace,group} == 1` (alert `BloodravenAutomaticFailoverHeld`); the series disappears when the hold is acknowledged. Never acknowledge it before the sites are resolved. While any of these holds stands, the deployment API answers `unstableReason: AutomaticFailoverHeld` (`PlannedFailover` means only a run in flight or its claim). Argo CD shows the group `Degraded` only while the condition is `True`: its health check reads conditions, not annotations, so a marker-only hold can show `Healthy`. While a hold stands, bootstrap, reclone and keyring-rotation refusals read `automatic failover is held after planned failover <runID>; resolve the split brain, then annotate bloodraven.shipstream.io/acknowledge-planned-failover-hold=<runID>` (rotations add `; retrying after the acknowledgement`). A `True` condition with no `.status.plannedFailoverHold` (hand-edited, or left by a CRD rollback) holds automation as well (`automatic failover is held by a True AutomaticFailoverHeld condition that names no run`); it has no run to acknowledge, so remove the condition by hand once the sites are resolved and the operator releases the hold without a restart (`claim released` with `why=orphanHold`). The hold does not stop the rest of the reconcile: backups, schedules, verification, keyring work and pod labels keep running, so a stale backup status during a hold is a separate problem.
  - `RecoveryInProgress == False`? (It is expected to stay set while a planned failover holds its claim (`Fencing` through `Promoting`, or `RollingBack`), while an automation hold stands, or while an ordered update is in flight: recovery stands down until it ends. A planned failover that is only `Admitting` or `Deferred` defers nothing, and a Dragonfly snapshot upgrade does not defer recovery at all, so a site stuck through either is a real stall.)
  - `RecoveryBlocked == False`?
- Pod status: `kubectl get pods -n <namespace> -l app.kubernetes.io/instance=<group-name>`
- Recent events: `kubectl get events -n <namespace> --sort-by=.lastTimestamp`

---

## Phase 3: Deep Component Probes & Symptom Trees

Consult [references/troubleshooting_playbooks.md](./references/troubleshooting_playbooks.md) for step-by-step diagnostic trees.

Sections 4, 5 and 10 keep their symptoms, probes, hard stops and actions here. Their signal-by-signal interpretation is in [references/dragonfly_signals.md](./references/dragonfly_signals.md) and [references/backup_pitr_signals.md](./references/backup_pitr_signals.md), one bullet per signal, each naming the reason tokens, Events and log lines that identify it, what is normal, and its playbook. Read the matching bullet before you interpret a signal from those areas or propose any change to them. When you hold an exact reason token, Event name, log message or metric name, search `references/` for it: that finds the bullet, the alert-matrix row and the playbook that explain it.

### 1. Topology & Split-Brain Triage

Safety guards can take precedence in Degraded. Check per-site state, recent Events and the deployment API reason to identify concurrent incidents.

- `AwaitingPrimaryObservation`: after status loss, confirm live MySQL roles and GTID sets. Automatic promotions and deployment leases wait for a unique writable primary candidate. Keep the observation annotation while investigating.
- **Symptom**: `NoPrimary` (both sites read-only) or multiple sites accepting writes (`read_only=OFF`).
- **Not a symptom**: `Ready`/`Degraded` `False` with reason `PlannedWritePause`. A maintenance handoff or a planned failover has fenced the active site and not promoted the other one yet; `status.activeSite` is empty meanwhile. It ends without anyone acting. If the operation ends with no writable site, the group reports `NoPrimary` (see the alert matrix).
- **Not a symptom**: `Ready`/`Degraded` `Unknown` with reason `Initializing` right after an operator restart or leader change. The operator has not confirmed the primary's writable answer yet; it clears on the next poll and nothing is promoted or fenced meanwhile (see the alert matrix).
- **Probe**:
  ```bash
  # Observed state of every site: Writable, ReadOnly, Unreachable or Unknown
  kubectl get mfg <group-name> -n <namespace> -o jsonpath='{range .status.sites[*]}{.name}{": state="}{.state}{"\n"}{end}'
  ```
- **Action**: Refer to [Split-Brain Recovery Playbook](./references/troubleshooting_playbooks.md#1-split-brain--dual-writable-recovery).
- **No automatic failover: the last promotion's watermark cannot be read** (Warning `PromotionWatermarkUnavailable`, operator ERROR `promotion watermark unavailable; automatic promotion is held`, and on a primary failure `failover picker: refusing every candidate: the last promotion's watermark is unavailable`): a promotion watermark above 64 KiB is kept in a ConfigMap `<group>-failover-watermark-<24 hex digits>` (the digits derive from the group's UID and the set's SHA-256; find it by the label `bloodraven.shipstream.io/resource=failover-watermark` and its `sha256` data key), named by the `bloodraven.shipstream.io/promotion-gtid-executed-ref` annotation; that ConfigMap is missing, altered, not immutable or not controlled by this group's UID, and `status.lastFailover` does not carry the same failover. `triage.sh` prints the reference, the ConfigMap that holds it (or that none does, or that it is not the operator's own copy) and how many watermark ConfigMaps the group keeps. The hold is for one failover and is not released when the group's record changes under the manager: the manager is restarted from the group instead (WARN `the group's failover record is not the one the topology manager holds; restarting the manager from the group`) and holds again if the new record's watermark is unreadable too. The operator never deletes these ConfigMaps (Kubernetes removes them with the group): do not delete them while the operator runs, and never the one whose `sha256` the reference names. **Hard stop**: never write another failover's GTID set into the ConfigMap or the annotations, and do not remove the reference to get failover back unless the primary is verified healthy and every replica has caught up (removing it gives the watermark up). Restore the ConfigMap, or run a planned failover; see the [alert matrix](./references/alert_runbook_matrix.md) row.
- **Failover held back until the old primary is fenced** (Event `FailoverAwaitingOldPrimaryFence`, operator WARN `emergency failover waits for the old primary's fence`): the old primary did not answer the operator's fence, so the operator demoted it in every `/active-site` answer and waits until its sidecar reports it `fenced`, `killed` or `absent`, or until its operator lease must have run out (`sidecar.leaseTimeout` + about 10s after the decision; longer right after an operator restart or outage). Normal and bounded; do not make the replica writable by hand, which is what the wait exists to prevent (issues #316, #318). A Warning `FailoverBlockedOldPrimaryFenceFailed` Event, or ERROR with `blocked=true`, means the old primary's sidecar reports `failed`: it could neither set `super_read_only` nor kill `mysqld`, and the failover waits until that changes. See [playbook 54](./references/troubleshooting_playbooks.md#54-emergency-failover-held-back-until-the-old-primary-is-fenced).
- **Failover refused, old primary still serving** (Warning `PromotionRefusedCandidateBehind`, `bloodraven_failover_catchup_refusals_total` rising, operator WARN `failover refused: candidate has not caught up with the old primary, which answered the fence`): the operator declared the primary unreachable, but it answered the fence, and the replica did not catch up with it within 30s, so the replica was not promoted (issue #202). An old primary that was writable is unfenced and keeps serving; one that was already read-only stays fenced for the re-assert. Retries back off from 10s to 2 minutes; each pauses the old primary's writes for up to 30s. Find out why the replica is behind (lag, applier error, receiver error) and why the primary's polls fail (flapping, overload, network between operator and primary). Do not make the replica writable by hand: that discards what only the old primary holds. See [playbook 53](./references/troubleshooting_playbooks.md#53-emergency-failover-refused-the-candidate-has-not-caught-up-with-a-reachable-old-primary).

### 2. Replication & GTID Divergence
- **Symptom**: High replication lag, `SecondsBehindSource > 0`, replication stopped, `Degraded=True` with reason `DivergentTransactions`, Events `DataLossDetected` / `DivergentReplicaDetected`, or an ordered update / planned failover refusing a divergent target.
- **Probe**:
  ```bash
  # Follower-first audit: reads each follower, then GTID_SUBTRACT on the primary.
  # Exit 0 all CLEAN, 2 a follower DIVERGENT, 3 a follower UNKNOWN (UNKNOWN is not clean).
  ./.agents/skills/bloodraven-doctor/scripts/gtid-audit.sh -n <namespace> <group-name>
  # Plus PITR evidence from plaintext manifests you fetched from the archive prefix:
  # Divergent rows, promotion records, and the candidate excludeGtids set.
  ./.agents/skills/bloodraven-doctor/scripts/gtid-audit.sh -n <namespace> <group-name> --manifest manifest-<site>.json
  # What the operator recorded (divergenceDetectedBy is OldPrimaryRecovery or ReplicaAudit):
  kubectl get mysqlfailovergroup <group-name> -n <namespace> -o jsonpath='{range .status.sites[*]}{.name}{": "}{.recoveryState}{" by="}{.divergenceDetectedBy}{" vs="}{.divergenceComparedTo}{" "}{.divergentGtid}{" lost="}{.lostGtid}{" heldBy="}{.lostComparedTo}{"\n"}{end}'
  # Per-site replication health (Healthy, Lagging, Broken, Unknown, NotApplicable on the primary):
  kubectl get mysqlfailovergroup <group-name> -n <namespace> -o jsonpath='{range .status.sites[*]}{.name}{": replication="}{.replication}{" lag="}{.secondsBehindSource}{" lastSeenTime="}{.lastSeenTime}{"\n"}{end}'
  ```
- **`status.sites[].replication`**: `Healthy` and `Lagging` both mean the IO and SQL threads ran with a source set for consecutive polls; `Lagging` means `secondsBehindSource` exceeds `spec.replication.maxLagSeconds` (the `Degraded=True/ReplicationLagging` threshold) and the replica stays acceptable wherever a healthy one is. `Broken` means a thread is stopped or no source is set. `Unknown` means the status could not be read, the site was not probed yet, or the healthy streak is still building. `NotApplicable` is the writable primary.
- **Key fact**: a divergent replica can keep replicating with healthy IO/SQL threads. Thread health never proves the replica holds nothing the primary lacks (issue #202). Since v1.6.0 the operator audits replicas every ~30s, keeps the block until a fresh containment proof, and refuses to promote a divergent site in ordered updates and planned failovers; emergency failover only ranks it last.
- **Action**:
  - If replica simply stopped or lagged due to network, restart replication or wait for sync.
  - If GTIDs diverged on an old primary: [playbook 2](./references/troubleshooting_playbooks.md#2-divergent-transactions--errant-gtid-on-replica).
  - If a replicating replica is divergent, or an update / planned failover refuses one: [playbook 33](./references/troubleshooting_playbooks.md#33-a-healthy-replica-reports-divergent-transactions-or-an-ordered-updateplanned-failover-refuses-a-divergent-target). Preserve the errant events, then discard them (`kubectl bloodraven reclone <group-name> <site> -n <namespace>`) or keep them by making the primary contain the set. There is no ignore setting.

### 3. Keyring & Data-at-Rest Encryption
- **Symptom**: `KeyringNotSealed`, `KeyringEscrowMissing`, or `KeyringEscrowCorrupt`.
- **Probe**:
  ```bash
  # Probe sidecar keyring status
  ./.agents/skills/bloodraven-doctor/scripts/sidecar-probe.sh -n <namespace> <group-name> keyring
  ```
- **CRITICAL SAFETY RULE**: If `KeyringEscrowMissing` or `KeyringEscrowCorrupt` is detected on a sealed pod, **DO NOT delete, restart, or reschedule the pod**. Recover the escrow Secret first.
- **Group seal state**: the `EncryptionAtRestReady` condition is `True` with reason `AllSitesSealed` only when every site is sealed; `False`/`KeyringNotSealed` and `False`/`KeyringFailed` name the sites in the message. Per site, `bloodraven_keyring_phase{phase="sealed"}` is `1` when sealed. There is no group-level `sealed` status field.
- **Coverage flags**: in `/keyring/status`, `coverage.systemTablespaceEncrypted`, `redoLogEncrypted`, `undoLogEncrypted` and `binlogEncrypted` are omitted when MySQL did not report them (no row, NULL, or an unrecognized value). An absent flag means "not reported", never `false`; `sidecar-probe.sh ... keyring` prints it as `not-reported`. The same holds for `status.encryptionAtRest.sites[].coverage` (including `keyringReadOnly`), and `bloodraven_encryption_coverage{aspect}` has no series for an unreported aspect. `unencryptedTablespaces` and `component.readOnly` are always present.
- **What `component.readOnly` means**: it is MySQL's `Read_only` status of the keyring component, set by the component config. It shows that mysqld loaded the sealed config; it does not stop writes (MySQL 8.4 and 9.7 store keys in a writable keyring file with it set). A sealed site's keyring cannot change because its `keyring` volume is the escrow Secret, mounted read-only. When diagnosing a keyring that changed, check the pod's volumes (`kubectl get pod <pod> -o jsonpath='{.spec.volumes[?(@.name=="keyring")]}'`: a `secret` when sealed, an `emptyDir` when unsealed), not this flag.
- **Escrow Secret**: named by `status.encryptionAtRest.sites[].keyringSecret` (`mysql-<group>-<site>-keyring-v<N>`). `/keyring/status` returns metadata and digests only; the recoverable copy is the keyring file in the running pod. Recreate a missing Secret with `./.agents/skills/bloodraven-doctor/scripts/keyring-escrow-recover.sh -n <namespace> <group-name> <site>`; it never deletes or overwrites an existing Secret unless re-run with `--replace-corrupt <secret-name>` after a human confirms. Follow [playbook 3](./references/troubleshooting_playbooks.md#3-keyring--encryption-at-rest-troubleshooting).

### 4. Dragonfly Cache & Session Degradation
- **Symptom**: `status.dragonfly.phase=Degraded`, `DragonflyPromotionFailed`, or active cache service has no endpoints.
- **Probe**:
  ```bash
  kubectl get mfg <group-name> -n <namespace> -o jsonpath='{.status.dragonfly}{"\n"}'
  kubectl get endpoints <group-name>-dragonfly -n <namespace>
  ```
- **Signals**: [references/dragonfly_signals.md](./references/dragonfly_signals.md) interprets each of these and says which log lines are normal:
  - a Dragonfly-only failure (the master dies and MySQL does not fail over), and which replica is promoted or why none is;
  - a restarted master (new `master_replid`, its replica keeping the cache with the link down; Warning `DragonflyStaleReplicaNotPromoted`);
  - a master on another site than MySQL (`status.dragonfly.activeSite` differs from `status.activeSite`; Warning `DragonflyFollowStalled`);
  - planned failover or rollout sync (Warning `DragonflySyncUnproven`);
  - a template rollout that waits (`DragonflyRolloutStalled`, log `dragonfly rollout: waiting`);
  - client connections on an old master (`client-kill: source unreachable; skipping`);
  - emergency promotion: `(sessions lost)`, `REPLICAOF NO ONE failed`, `promotion outcome unconfirmed`, `promotion failed`, `request coalesced` and the other skip messages, `dragonfly gate busy; retrying` (Warning `DragonflyPromotionDeferred`), a planned failover's `dragonfly.takeover.state: Failed` with `unconfirmed`, and how long each may take;
  - snapshot-restore upgrades (`spec.dragonfly.upgradeStrategy: SnapshotRestore`): a run that does not start (`DragonflyUpgradeDeferred`), a `Failed` run and its reasons (`ActiveSiteChanged`, decided by failover record `sequence` against `upgrade.failoverSequence`; `SpecChanged`, `DragonflyDisabled`, `TimedOut`), and how to retry one.
- **Hard stops** (the reference bullets give the reasons and the exceptions):
  - Never run `REPLICAOF` by hand on a replica that kept the cache while its master restarted: it empties the replica.
  - Never promote by hand with `REPLICAOF NO ONE` while another site still answers as master: it keeps only what that replica holds. Fix the replica's link instead.
  - The annotation `bloodraven.shipstream.io/dragonfly-restart-in-place=<site>` loses the cache if that site is the master: propose it only when the user accepts that. Never remove `bloodraven.shipstream.io/dragonfly-rollout-in-flight` from a StatefulSet by hand.
  - Report a promotion from its outcome line (`promotion outcome unconfirmed; target observed as master` or `promotion failed; target not observed as master`), not from an earlier `REPLICAOF NO ONE failed`.
  - After a `Failed` snapshot-restore upgrade, setting `spec.dragonfly.image` back is safe only while every site still runs one image; with mixed images it downgrades the sites that already moved.
- **Action**: Refer to [Dragonfly Degraded Playbook](./references/troubleshooting_playbooks.md#4-dragonfly-cache--session-degradation).

### 5. Backups, PITR Archiver & Verification

- **Damaged primary** (`status.restoreDamage`, `RestoreInPlaceDamagedPrimaryFenced`) is indexed in [backup and restore signals](./references/backup_pitr_signals.md#5-backups-pitr-archiver--verification).

**Hard stop:** while `status.restoreDamage` exists, leave `offline_mode`, `event_scheduler`, and the peer replication holds in place. See the damaged-primary recovery instructions in [playbook 22](./references/troubleshooting_playbooks.md#22-full-instance-restore-stuck-in-fencing-or-applications-locked-out-after-a-restore-offline_mode).
- **Symptom**: `BloodravenBackupStale`, failed backup Job, or stale backup verification.
- **Signals**: [references/backup_pitr_signals.md](./references/backup_pitr_signals.md) interprets each of these (the bold text is each bullet's own title, so it can be searched for):
  - PITR archive readiness and content: **`PITRArchiveReady=False` with pods Ready** (`ArchiveStoreInitFailed`, `ArchiverError`, `ArchiverDisabled`, `SidecarUnreachable`, `SidecarOutdated`, `Unknown`/`AwaitingRollout`); **Archive identity refusals** (`ArchiveForeign`, `ArchiveCopy`, `ArchiveLegacy`, `ArchiveDescriptorMissing`, `ArchiveEncryptionMismatch`, `ArchiveKeyMismatch`, `ArchiveVersionUnsupported`, `ArchiveStoreUnsupported`); **Unsafe history marker** (`ArchiveUnsafeHistory`, `PITRMysqlConfRefused`); **Divergent rows are evidence, not a failure** (`divergentRows`, `reissuableGtids`); **Reissue risk** (`PITRArchiveReissueRiskDetected`).
  - Clones, keyrings and server identity, filed here because they surface around reclones and the archive: **A site that lacks transactions it issued itself** (`OwnTransactionsLost`, `RecloneRequired`, `lostGtid`); **Roll held for the keyring / clone recipient crash-looping on `MY-013279`**; **Reclone of an encrypted site never starts** (`bootstrap deferred: waiting for the recipient keyring to be unsealed`, `CloneRecipientRollHeld`; the bullet starts with the exit-code check); **Backup, restore or verification Job dies at start with `exec format error`**; **Encrypted site does not come back after losing its data PVC** (exit code 78, `sealed-keyring-uninitialized-datadir`); **Server identity after a clone** (`CloneServerUUIDNotRotated`).
  - **Binlog seal receipt** (`maxBinlogAge`, `status.binlogSeal.request`, `AwaitingArchive`, `seal-binlog --status`).
  - Archiver detail: **Outgoing primary's tail** (`PITRArchiveTailNotArchived`, `tail.state`); **PITR with encryption at rest** (`PITRArchiveNotEncrypted`, a decryption error in `lastError`); **Backup identity** (`backup-stamp`, `check dumped server`); **Encrypted PITR startup failure** (`failed to init archive store` with `permission denied`); **PITR archive encryption bindings** (`PITRArchiveBindingReady`, `KeyChangeRefused`, `EncryptionChangeRefused`, `KeyMaterialLost`, `BindingLimitReached`, `ArchiveListFailed`, `PITRBackupDumpKeyMissing`); **Standby archive bindings** (`MysqlStandbyCluster` `PITRArchiveBindingReady`, `Ready=False/KeyChangeRefused`, `KeySourceRemoved` or `EncryptionChangeRefused` with the archive still read, `KeySnapshotCreateFailed`, `msc-<standby>-pitr-key-<h10>`, `standby-cluster-uid`, `pitr-binding-released`); **Backup and restore reasons from bindings** (`PITRArchiveRolloutPending`, `PITRArchiveStampSkipped`, `PassphraseSecretMissing`, `DumpKeySnapshotConflict`, `ProfileReadOnly`, `PITRArchiveBindingNotReady`, `PITRTargetInvalid`); **PITR after reclone or rebuild** (`PITRArchiveObjectInvalid`, quarantine, acknowledgement); **Retention deferred** (`noRetainedBackups`, `backupInFlight`, `archiveIssuanceUnverified`); **Retention cleanup retry**; **Retired local binlogs**.
  - Restores, edits and group lifecycle: **initFromBackup not yet succeeded** (`InitFromBackupInProgress`, `InitFromBackupFailed`); **Admission refusals of edits (v1.7.0)**, which also holds "Does the group hold data?", replacing a group, deleting a group without losing backups, and `BackupStorageMismatch`; **After a full-instance in-place restore** (`status.restoreReclones.pending`, `RestoreReclonePending`, `RestorePeerHold`).
  - Backup objects: **MySQL authentication** (`Access denied` with valid credentials); **Artifact identity** (`status.artifactStorage.location`); **Deleted backup stuck Terminating** (`ArtifactCleanup`: `CleanupFailed`, `CleanupRejected`, `CleanupPending`, `CleanupJobInvalid`, `DestinationMismatch`, `ProducerStopStuck`, `BackupJobConflict`, `ArtifactCleanupSkipped`); **Retention** (`keepLast`, `keepWithinDays`, `keepFailed`); **Kept backups** (`retentionPolicy: Keep`, `KeptPastRetention`, `bloodraven_backup_kept`); **Verification holds** (`HeldByVerification`, `RetentionDeferred`); **Restore holds** (`HeldByRestore`, `RestoreBuildFailed`, `RestoreInPlaceBuildFailed`); **Backup schema coverage** (`status.dump`, `inventory: Unknown`, `inventoryMessage`, `databaseCreatedTime`); **Completion metadata** (`MetadataComplete=False`: `SentinelUnavailable`, `SentinelMissing`, `DestinationUnavailable`); **Scheduled retries** (`retryConflict`); **Verification identity** (`BackupNotAvailable`, `BackupIdentityMismatch`); **Encryption attribution** (`missing BRV1 magic`, `EncryptionAttributionCorrected`).
- **Hard stops** (the reference bullets give the reasons, the exceptions and the safe procedure):
  - While diagnosing, never read, print or collect Secret contents: no password or passphrase contents, and for key snapshots and dump-key snapshots list metadata only, never `data`.
  - Never delete a key snapshot that is present but fails the check (`KeyMaterialLost`): it may hold the only copy of the key. This includes every key snapshot of a `MysqlStandbyCluster` (find them by the binding's `keySecretName` or the `bloodraven.shipstream.io/standby-cluster-uid` label, not the name pattern; released ones too), which may be the DR cluster's only copy once the source cluster is gone: deleting one is irreversible, and only the user decides it. Never release a standby binding to clear `KeyChangeRefused`, `KeySourceRemoved` or `EncryptionChangeRefused`: put the accepted key back in the Secret.
  - Never `START REPLICA` on a site in `status.restoreReclones.pending`: after a failed restore that replicates the restore's `DROP` statements into the only intact copies.
  - Never start replication by hand on a site reported `OwnTransactionsLost` to "fix" it: it runs clean and stays wrong.
  - Read a site's `server_uuid` after a clone; never compare GTID sets by a UUID remembered from before one.
  - While `initFromBackup` has not `Succeeded`, do not relabel pods or point DNS by hand.
  - Never delete and recreate a group that holds data to get around an admission refusal. A site that cannot be inspected, or any doubt, means it holds data; any group deletion follows the "Deleting a group without losing backups" steps in that bullet, after confirming with the user. Do not strip the backup claim's ownerReference.
  - Do not quarantine a divergent row: it is evidence. A quarantined row is never data and never an acknowledgement.
  - Never repair an old artifact location by globally substituting spaces or underscores.
  - Do not enable plaintext fallback to bypass an unexplained encryption mismatch.
  - A recipient exiting with code 78 (`sealed-keyring-uninitialized-datadir`, `sealed-keyring-unusable-datadir`) is playbook 58, not playbook 55's `Recreate` procedure; a recipient whose MySQL does not answer is rolled by an administrator only after its host is verified off at the infrastructure level.
  - Never set `spec.retentionPolicy: Profile` on a finished kept backup (or run `keep-backup --release --yes`) without the user's approval, whatever `KeptPastRetention` says: the release deletes it, and its artifact, within seconds when it is outside the retention, and otherwise can push another backup out of `keepLast`. Never set a Keep and then roll the operator back to a release without the field without first protecting kept backups (`deletionPolicy: Retain`, copies of dumps on group-provisioned claims).
  - Never report a backup as covering a schema unless its `status.dump.schemas` lists it; an `Unknown`, `Truncated`-and-unlisted or missing inventory is "unknown", and the profile's current filters prove nothing about an older dump. Never write `status.dump` or `status.databaseCreatedTime` by hand.
  - `DestinationMismatch` needs a human to inspect storage and delete by hand. Force-delete a producer pod stuck in `ProducerStopStuck` only once its node is confirmed down.
- **Probe**:
  ```bash
  kubectl get mysqlbackups.shipstream.io -n <namespace> --sort-by=.metadata.creationTimestamp
  kubectl get mysqlbackupverifications.shipstream.io -n <namespace>
  kubectl get mysqlfailovergroup <group-name> -n <namespace> \
    -o jsonpath='{.status.conditions[?(@.type=="S3CredentialsReady")]}'
  ```
  `S3CredentialsReady=False` means an S3 `credentialsSecretName` lacks `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY`; Jobs fail instead of using ambient credentials. Fix the Secret before re-running anything. The `spec.initFromBackup.source.s3` Secret is checked only until `status.restore.phase` is `Succeeded`.
- **Action**: Trigger on-demand backup or verification:
  ```bash
  kubectl bloodraven backup <group-name> -n <namespace>
  kubectl bloodraven verify-backup <group-name> -n <namespace>
  ```

### 6. DNS & Application Traffic
- **Symptom**: App writes hitting wrong site, DNS records not updating after failover, or a hostname rename that never reached DNS.
- **Probe**:
  ```bash
  kubectl get mysqlfailovergroup <group> -n <namespace> -o jsonpath='{.spec.dns}{"\n"}'
  kubectl get dnsendpoint -n <namespace> -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.endpoints[0].dnsName}{" -> "}{.spec.endpoints[0].targets[0]}{" ttl="}{.spec.endpoints[0].recordTTL}{"\n"}{end}'
  kubectl logs -n external-dns deploy/external-dns --tail=100
  ```
- **Hostname mismatch**: if `DNSEndpoint.spec.endpoints[0].dnsName` != `spec.dns.hostname`, the operator is not applying the live spec (RBAC/apply failure, or an unpatched operator that cached the name at start). Check operator logs for `DNS reconcile failed` / `DNS reconciled to active site` (`hostname` field). Restarting the operator is only a workaround on versions before the live-spec fix.

---

### 7. Deployment coordination and self-fencing

Run `bash ./.agents/skills/bloodraven-doctor/scripts/deployment-probe.sh <namespace> <group>` for topology, authorized database clients, and projected public fields from durable `coordination.k8s.io/Lease` records, including each record's `schemaVersion` and whether this operator reads it (`readable`; an unreadable one is [playbook 44](./references/troubleshooting_playbooks.md#44-a-site-workload-is-refused-workloadselectormismatch-or-an-internal-payload-is-unreadable-metadataversionunsupported)). Requires `jq` and read access to MFGs, MysqlDatabases, and Leases. The helper never requests Secrets or outputs lease token hashes. `triage.sh` and `support-bundle.sh` include it. Do not collect raw Lease annotations or request headers.

The optional `/deploy/v1` API runs only on the escrow TLS listener, default `8443`; never use plaintext `8082` or disable certificate checks. It uses projected ServiceAccount TokenReview (audience `bloodraven-deploy` by default) and `MysqlDatabase.spec.deploymentClients`. A `401` is authentication failure; a non-disclosing `403 forbidden` is authorization failure. In its responses, `health.replicationRunning` is `true` when every non-active spec site has a status entry whose `replication` is `Healthy` or `Lagging` (a lagging replica still counts; lag is reported separately in `health.replicationLagSeconds`). `activeSiteObservation` carries the active site's `serverUUID`, `gtidExecuted` and `observedAt`, from the operator's latest read of it that answered (read every poll): every transaction the server at `activeSite` committed before `observedAt` is in the set, a later one may not be. The bound is about that server only; it says nothing about transactions a previous primary committed that this server never received. When the operator does not name `activeSite` writable, or has no read of it from while it was writable, the values come from `status.sites[]` and can be much older, even from before the site's promotion (check `observedAt`). `scripts/deployment-probe.sh` prints the status copy as `activeSiteIdentity`. A group with `spec.deployment.admitDuringNonActiveRecovery: true` (the probe's `admitDuringNonActiveRecovery`) can stay `stable` while only non-active sites recover (an unreachable or broken replica, an old primary awaiting its reclone); the GET lists them in `nonActiveRecovery`, which is the authoritative signal. `health.recoveryPending` keeps its narrower meaning and can be `false` for a waived unreachable or source-less broken replica, which `health.replicationRunning` and `health.degradedReason` still show. That is reduced redundancy the administrator opted into, not a stability bug: DDL runs while those sites are behind or unavailable, and emergency failover, which the policy does not change, can still promote a waived read-only site that then lacks the DDL. It never waives a clone (the reclone itself), `BootstrapFailed`, a restore or its peer reclones, a writable, `Unknown` or writable-answering (`lastProbeAnswer: Writable`) site, a divergence that holds the active site's own `server_uuid`, or recovery on the active site ([playbook 6](./references/troubleshooting_playbooks.md#6-deployment-lease-lost-or-planned-operation-deferred)). Compare caller namespace and ServiceAccount with the database assigned to the path group; `instance` is the database CR name. Do not mint a token or impersonate an identity without approval.

For timeouts, inspect `auxiliary.deployAPI.enabled`, `auxiliary.escrowTLS.enabled/existingSecret`, Service endpoints, certificate trust/SANs, and NetworkPolicy. Deployment ingress requires pod label `bloodraven.shipstream.io/deploy-client=true` AND namespace label `bloodraven.shipstream.io/mysql-client=true`. The chart intentionally preserves managed MySQL escrow ingress and metrics/probes/auxiliary ports; custom escrow peers may need `auxiliary.deployAPI.networkPolicy.additionalIngress`.

Renewal `404/409` or a changed topology generation means the deployment must stop; post-DDL uncertainty is manual recovery, never automatic migration retry. A same-operation POST is a mutating idempotent re-grant that rotates the token because storage is hash-only. Never call POST/PUT/DELETE as a diagnostic probe. Leases survive operator restart. Planned failover, ordered update, and restore-in-place defer behind a hold; emergency failover and fencing do not. The approved revoke annotation is `bloodraven.shipstream.io/revoke-deployment-leases=true`, producing `OperatorRevoked`; request explicit approval and coordinate with all deployment owners before using it. Never delete the leader-election Lease or reset topology generation.

`spec.leaseDurationSeconds: Invalid value: 0: must be greater than 0` in housekeeping or hold checks identifies the deployment Lease persistence bug, not a TLS failure or a renewed hold. See the [invalid Lease duration playbook](./references/troubleshooting_playbooks.md#invalid-lease-duration-blocks-expiry). Propose an approved rollout of the positive-duration fix, preserving records and coordinating queued maintenance; restarting the affected binary, deleting Leases, or requesting revocation does not safely remedy the bug. Fixed records use a duration of at least one second, but annotation state and exact expiry still govern authority with no added grace period. The existing deployment probe already projects these authoritative fields without hashes.

Probe self-fencing using `sidecar-probe.sh ... fencing` (`/status`, field `self_fenced`), `sidecar-probe.sh ... peer` (`/peer/active-site`: the relayed `activeSite` and `demote`) and `sidecar-probe.sh ... ping` (`/peer/ping`: `operatorReachable`, the relayed `view`, and `fence.state` of `writable`, `readOnly`, `fenced`, `killed`, `absent` or `failed`). There is no `/fencing` endpoint. `self_fenced` is scoped to the current sidecar process; an empty or false value is not proof that MySQL is writable. A writable site keeps its writes while it hears the operator name it active, directly or relayed by a peer, within `leaseTimeout`; past that only while every peer reports `operatorReachable: false` (an operator outage). A reachable peer that reaches the operator no longer keeps it writable. With a 60s DNS TTL require `max(configured leaseTimeout, 3s, 3 * effective peerCheckInterval) < 60s`; the peer interval itself is clamped to at least 1s. Defaults 20s/5s produce 20s. Once required, the sidecar's watchdog fences within about 5s, killing `mysqld` (`SELF-FENCED: killed mysqld; it restarts read-only`) when the `super_read_only` write does not land. Deployment holds never delay this self-fence. Never kill a sidecar to stop a fence: it is the agent that keeps a demoted primary from taking writes.

Sidecar probes are split. Liveness probes `/peer/ping`, which never touches MySQL, so a hung or restarting `mysqld` should leave the sidecar running and its pod **unready**, not restarting. Readiness probes `/health`, which checks MySQL within 2s against a 3s probe timeout. `sidecar-probe.sh ... livez` reads `/livez`, which reports `fencingMonitor.secondsSinceProgress` against `stallThresholdSeconds`. A 503 there means the fencing loop is wedged; collect logs before anyone restarts the container. If the sidecar restarts repeatedly while MySQL is stalled, check the rendered probe path (`kubectl get deploy <deploy> -o jsonpath='{.spec.template.spec.containers[?(@.name=="sidecar")].livenessProbe}'`). A path of `/health` means the operator predates the fix. After a stall, grep sidecar logs for `msg` starting `safety net:`. `could not set initial super_read_only; the fencing monitor will retry` and `MySQL was unreachable long enough to have restarted; re-arming` mean the monitor still has to fence the instance unless the operator confirms the site. `set super_read_only=ON after MySQL became reachable` or `super_read_only=ON confirmed; staying fenced` means that check completed. See [playbook 8](./references/troubleshooting_playbooks.md#8-sidecar-restarting-unready-or-not-fencing-during-a-mysql-stall).

Correlate `DeploymentLeaseRevoked`, `PlannedFailoverDeferred`, lease active/age/revocation/expiry metrics, and `bloodraven_planned_failovers_deferred_total`. For planned failovers themselves, `bloodraven_planned_failover_outcomes_total{outcome,reason}` gives the cause of each terminal run, `bloodraven_planned_failover_admission_wait_seconds` and `_write_pause_seconds` the admission and write-pause times, `bloodraven_planned_failover_status_settlements_total{outcome="unknown"}` failing status writes, `bloodraven_planned_failover_watermark_mismatch_total` a failover record that names a run's promotion with another watermark (unexpected; see the alert matrix), and `bloodraven_planned_failover_source_left_fenced{namespace,group} == 1` a group whose latest run left its source fenced and whose source has not taken writes since. Filter request logs on `msg="deploy api"` with `handler, group, instance, namespace, operationId, status, duration_ms`; `duration_ms` is a deliberate exception to camelCase. Keep deployment IDs out of metric labels and all tokens out of bundles.

---

### 7b. Ordered update not finishing on the active site

`maintenance handoff refused; source not fenced` (before any write pause, usually a lagging standby) or `maintenance handoff aborted; source unfenced` (after the fence) in the operator log means an `OrderedUpdate` refused to promote a standby that could not be proven to hold every transaction committed on the active site. The active site was unfenced and keeps serving, and the rollout retries later. The `error` field says why: the standby is lagging, its applier failed, or a GTID set was unreadable. An ERROR `maintenance handoff: rollback failed: source may be left read-only` needs immediate attention. See [playbook 23](./references/troubleshooting_playbooks.md#23-ordered-update-stalls-on-the-active-site-maintenance-handoff-aborted).

An ERROR `ordered update: old active has transactions the new primary lacks; not repointing it`, or `ordered update failed` with an error containing `before repointing`, comes after a handoff that succeeded. The new primary is serving. The old active is fenced (`super_read_only=ON`, unless the error says `fence old active`) and not replicating, because the rollout refused to repoint it without proof that the new primary holds its transactions. Do not repoint it by hand. Old-primary recovery takes it on a later poll and either rejoins it or reports `divergentGtid` with `divergenceDetectedBy=OldPrimaryRecovery` and blocks. Page on the ERROR. An old active that came back on an empty datadir also trips it, but is then left to auto-clone with no `divergentGtid`. See [playbook 23](./references/troubleshooting_playbooks.md#23-ordered-update-stalls-on-the-active-site-maintenance-handoff-aborted), remediation step 5.

`Updating=True` with reason `OrderedUpdateStalled` (the update is still in progress, stopped; Argo CD shows the group `Degraded`), a Warning Event `OrderedUpdateStalled`, or WARN `ordered update: stalled; site pod not Ready` means the rollout stopped on a site whose pod is not Ready, which for the ordered update means Ready continuously for 30s: a site it just rolled (often a sidecar that cannot start or crash-loops), or one that already runs the new pod template. A pod that shows `Ready` in `kubectl get pod` can still hold the update if it became Ready, or restarted a container, less than 30s ago. MySQL answering proves nothing here, because the `-internal` Service publishes not-ready addresses. Nothing else is rolled or handed off, the active site keeps serving, and the update retries every 30s. The message names the site, the pod and the cause; read the pod's events and `--previous` logs, fix the cause or the spec, and do not promote the stalled site by hand. See [playbook 34](./references/troubleshooting_playbooks.md#34-ordered-update-stalled-on-a-pod-that-is-not-ready-orderedupdatestalled).

### 7c. One group frozen while the operator is healthy

If one group's status stops changing and the operator logs `failed to start topology manager` for it, that group has no running topology manager: no polling, no status writes, no failover. The error names the Secret to fix, and the runner retries every 30s. A WARN `connection material unreadable; keeping the running topology manager` means a Secret is being replaced and the existing manager is still running. See [playbook 24](./references/troubleshooting_playbooks.md#24-one-group-stopped-updating-no-running-topology-manager).

### 7d. Pods did not roll after an operator upgrade, or the rollout is halted

An operator release that changes the MySQL pods (v1.8.0 does, for every group: the mysql launcher) is rolled one group at a time. Read `status.rollout` on every group before anything else:

```bash
kubectl get mysqlfailovergroup -A -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name}{"\t"}{.status.rollout.phase}{"\t"}{.status.rollout.reason}{"\t"}{.status.rollout.message}{"\n"}{end}'
```

- One group `Stalled`, the others `Pending` / `RolloutHalted`: the rollout is halted at the stalled group (alert `BloodravenRolloutStalled`). Diagnose that group; the waiting groups are healthy on their old pods.
- Groups `Pending` and none `Rolling` or `Stalled` (alert `BloodravenRolloutPendingTooLong`): every waiting group is unstable or was deferred. Read each `reason` and `message`.
- No group has a record and a Warning Event `RolloutRecordNotStored` exists (alert `BloodravenRolloutRecordNotStored`): the installed CRD is older than the operator.
- Dragonfly StatefulSets are workloads of the group and wait for the same admission.

The administrator's controls are the annotations `bloodraven.shipstream.io/rollout-admit` (admit this group now) and `bloodraven.shipstream.io/rollout-release-slot` (this group's unfinished roll no longer holds the slot), and the chart value `rollout.pacing=false` (every group rolls at once). All three change which pods restart: state the blast radius and ask before proposing one. See [playbook 50](./references/troubleshooting_playbooks.md#50-pods-did-not-roll-after-an-operator-upgrade-or-the-paced-rollout-is-halted).

### 7e. No leader for about 15 seconds after an operator rollout

A stopping operator pod releases its leader Lease once its leader-only work has returned, and the next pod takes over within about 2 seconds. When it logs WARN `leader lease kept: leader-only work is still running` instead, the next pod waits for the Lease to expire (up to 15 seconds). The log is in the **outgoing** pod, which the rollout deletes: read it while the rollout runs (`kubectl logs -n <operator-namespace> <old-pod> -f`) or from your retained logs; `support-bundle.sh` taken afterwards does not have it. The upgrade to the first release that releases the Lease, and a rollback to one that does not, always wait for the expiry. The [alert matrix](./references/alert_runbook_matrix.md) row for this WARN tells the two triggers apart (a stop that took longer than 10 seconds, or a failed renewal). Never delete or edit the leader election Lease `bloodraven.shipstream.io`.

### 8. Tenant database pending, adoption refused, account cleanup skipped, or not verified after a failover

- **Not a failure**: a `MysqlDatabase` `Pending` with `Ready=False/GroupNotYetCreated` waits for the `MysqlFailoverGroup` named by `spec.failoverGroupRef` to exist, and proceeds on its own once it does. Check the name and namespace if the group should already exist.
- **Symptom**: a `MysqlDatabase` is `Failed` with `reason` `DatabasePreExists`, `PreExistingOwnerUser`, `PreExistingUser`, `UserClaimedBySibling`, `OwnerUserReserved`, `UserReserved`, `DatabaseNameConflict`, `OwnerConflict`, or `GrantUserMissing`; or a delete left an account behind with `OwnerUserDropSkipped` / `UserDropSkipped` / `OwnerUserReservedSkipped` / `UserReservedSkipped` / `UserTransferred`.
- **Probe** (status only — never read the tenant Secrets):
  ```bash
  kubectl get mysqldatabases.shipstream.io -n <namespace> -o custom-columns=\
  'NAME:.metadata.name,PHASE:.status.phase,REASON:.status.conditions[?(@.type=="Ready")].reason,MESSAGE:.status.message'
  kubectl get mysqldatabase <name> -n <namespace> -o jsonpath=\
  '{.status.databaseCreated}{" createdTime="}{.status.databaseCreatedTime}{" owner="}{.status.ownerUser}{.status.ownerHosts}{" pendingOwner="}{.status.pendingOwnerUser}{.status.pendingOwnerHosts}{" ledger="}{.status.appliedUsers}{"\n"}'
  kubectl describe mysqldatabase <name> -n <namespace> | sed -n '/Events:/,$p'
  ```
- **`Pending` / `PartialRevokesOff`**: tenant changes wait until the primary confirms `partial_revokes=ON`. The Warning event and `status.message` distinguish a failed read from a refused `SET GLOBAL`. Existing grants and ownership records are preserved; deletion still works. See [playbook 9](./references/troubleshooting_playbooks.md#tenant-pending-with-partialrevokesoff-or-ready-with-escaped-grants).
- **Ready with access denied after a mode change**: inspect the tenant's literal and escaped grant rows. Upgrading to a release containing the escaped-grant reapplication fix reapplies affected tenants from intermediate builds or the former SET-refused fallback. Later out-of-band mode changes need a spec edit; a metadata-only edit does not force SQL. Never fabricate attribution in status.
- **Read the records per `user@host`, not per username.** `ownerUser`/`ownerHosts`, `pendingOwnerUser`/`pendingOwnerHosts`, and each `appliedUsers[]` entry's `username`/`hosts` and `pendingUsername`/`pendingHosts` are the operator's memory of which exact accounts it created. `pendingOwnerHosts` and `appliedUsers[].pendingHosts` are tracked separately from `ownerHosts`/`hosts` because the two names' host lists differ mid-rotation; an empty pending host list with a pending username set is the legacy shape an older operator wrote and falls back to the settled list. Owning `acme_app@10.0.0.1` says nothing about `acme_app@10.0.0.2`.
- **A `pendingOwnerUser` or `pendingUsername` is normal mid-rotation, not a fault.** It is a write-ahead record, cleared by the next successful apply. Do not hand-edit it: clearing it strands whatever account it names, and inventing one authorizes a `DROP USER`. It is also a claim: while it stands, another CR whose Secret names the same username fails with `OwnerConflict` / `UserClaimedBySibling` ("rotation in progress" in the message), whatever the two CRs' ages, and is re-checked as soon as the record is released.
- **`OwnerConflict` / `UserClaimedBySibling`: a recorded name beats an unrecorded one, regardless of age; between two recorded claims the older CR wins.** The failed CR can therefore be the older one. Fix the failed CR's Secret to a tenant-unique username; never delete the named peer to clear it (it may be a working tenant, and `deletionPolicy: Delete` drops its database).
- **Action**: these are refusals by design, and none of them is remedied by editing status. See [playbook 7](./references/troubleshooting_playbooks.md#7-tenant-database-adoption-refused-mysqldatabase).
- **After a failover (verified sweep)**: every `Ready` tenant is checked read-only on the new primary and keeps `Ready` while that runs. `status.verifiedEpoch` / `status.verifiedTime` / `status.activeSite` are its receipt for the primary it was last applied or verified on. Signals:
  - A `Ready` tenant whose `status.activeSite` differs from the group's `status.activeSite`, or whose `status.verifiedTime` is older than the group's `status.lastFailover.time` (or empty), more than 5 minutes after the failover. Normal for seconds to a few minutes after one; `triage.sh` lists such tenants under `Tenant databases`.
  - `Pending` with `Ready=False/PrimaryNotVerified`: not verified within 5 minutes (15 at the latest); the message names the cause. It recovers by itself once the primary answers, without a re-apply.
  - Events `TenantRepairedAfterFailover` (the tenant drifted and was re-applied; names checks and accounts, never values; usually a lossy failover) and `TenantPasswordUnverifiable` (backslash password under `sql_mode=NO_BACKSLASH_ESCAPES`, re-applied at every failover).
  - Operator logs `tenant verification snapshot` (one per bulk read; `outcome` `ok|readOnly|serverUUIDMismatch|tooLarge|partialRevokesOff|error`) and `tenant failover sweep complete` (`verified`, `repaired`, `inconclusive`, `notVerified`, `partial`).
  - Metrics `bloodraven_mysqldatabase_unverified{namespace,group}` (above `0` for 10 minutes: stalled sweep), `bloodraven_mysqldatabase_verifications_total{result}`, `bloodraven_mysqldatabase_snapshot_duration_seconds`, `bloodraven_mysqldatabase_snapshot_rows{kind}`, and `bloodraven_mysqldatabase_peer_wakes_deferred_total` (wakes from neighbouring tenants held until a failing tenant's own retry time; expected while tenants fail).
  - See [playbook 59](./references/troubleshooting_playbooks.md#59-tenant-databases-not-verified-stalled-or-repaired-after-a-failover); after a lossy failover (`OwnTransactionsLost`, `DivergentPromotion`, or `TenantRepairedAfterFailover`), also [playbook 60](./references/troubleshooting_playbooks.md#60-lossy-failover-check-for-resurrected-tenant-credentials-and-grants).
- **Hard stops**:
  - Never patch `status.verifiedEpoch`, `status.verifiedTime` or `status.lastAppliedHash` by hand. A forged receipt makes the operator skip verification and report `Ready` for a primary nobody checked; clearing them only forces a re-apply, which a spec edit does safely.
  - Never drop an account or revoke a grant you suspect came back after a lossy failover before running playbook 60's check that no sibling tenant (`status` records, `spec.grants[]`) and no group credential claims the name.

### 9. Shared principal denied on a tenant schema

- **Symptom**: a shared `grants[]` principal loses independently granted global access, `TenantPrivilegeRestriction` warns, or an older operator restricted its own admin account and tenant apply/deletion fails.
- **Probe**: inspect explicit `mysql.db` rows separately from `mysql.user.User_attributes` restrictions through an approved admin connection. `PartialRevokeLifted` reports repair of an impossible legacy escaped schema name, not general restoration of global access. A restricted grantor prevents repair on that spelling for every account; repair errors warn and continue normal apply/deletion.
- **Action**: upgrade to row-derived tenant revokes. Review restrictions on real schema names with the privilege owner; metadata alone cannot identify who created them. Use a separate unrestricted administrator when the operator account restricted itself. Preserve the intentional `app` restriction on `mysql.*`. See [playbook 10](./references/troubleshooting_playbooks.md#10-shared-principal-loses-global-access-to-a-tenant-schema).

### 10. PITR restore or verification refused or downgraded

- **Symptom**: `status.restore.reason` or the verification `Verified` condition reason is a `PITR*` token (the message starts with it), or a restore completed with `pointInTime.outcome: Partial` (Warning `PITRReplayTruncated`), or Warnings `PITRDivergentHistoryExcluded` / `PITROnHistoryTransactionsExcluded` were emitted.
- **Probe**: read the status message and every Job container's termination message (`dump-meta`, `pitr-download`, `decrypt-download`, main): the earliest failing container is the cause. The operator certifies a PITR Job only from the main container's `BLOODRAVEN_PITR_VERDICT v=2 …` plus `BLOODRAVEN_PITR_RESULT v=1 …`, and records `status.restore.provenance.pointInTime` / MBV `status.pointInTime` (`outcome`, `archive`, counts, `gtidExecuted`). `scripts/triage.sh` prints both.
- **Rules to apply**: read [the rules in references/backup_pitr_signals.md](./references/backup_pitr_signals.md#10-pitr-restore-or-verification-rules-to-apply) before naming the cause of a `PITR*` refusal or proposing `excludeGtids`. They cover the order of checks (which component refuses which token first), D ⊆ X (what `excludeGtids` must contain), the frontier, anchors (`PITRStopAmbiguous`), loss evidence (`PITRArchiveDivergentHistory`, `PITRArchiveSplitBrain`), the marker (`PITRArchiveUnsafeHistory`), on-history exclusions, and the fields removed in v1.7.0.
- **Action**: do not rewrite manifests or `archive.json`, rewrite archived timestamps, or point a restored group's own PITR profile at the source archive. Refusals after the dump load leave the bootstrap target loaded; empty it before retrying. See [playbook 32](./references/troubleshooting_playbooks.md#32-pitr-restore-or-verification-refused-archive-identity-dump-target-coverage) and, for divergent history, split brain, gap, order and reuse, [playbook 42](./references/troubleshooting_playbooks.md#42-pitr-refused-divergent-history-lost-at-promotion-split-brain-gap-order-conflict-or-inversion-reuse); the marker is [playbook 40](./references/troubleshooting_playbooks.md#40-pitr-unsafe-history-marker-archiveunsafehistory) and reissue risk [playbook 41](./references/troubleshooting_playbooks.md#41-reissue-risk-a-server-that-could-reissue-archived-gtids-pitrarchivereissueriskdetected).

### 11. Operator is behind the latest release, or asks about usage reporting

- **Symptom**: `bloodraven_update_available{latest_version="…"} 1`, or the operator log `newer bloodraven release available`. Neither affects failover.
- **Probe**: the operator's startup line `anonymous usage reporting enabled` / `disabled` (with `reason`) says whether the daily report is on; `usage report failed` (INFO once per process) means a report attempt did not complete (egress, proxy, NetworkPolicy, or a lost answer; the service may still have received it). The install ID is the ConfigMap `bloodraven-telemetry` in the operator's namespace.
- **Action**: read the release notes before upgrading (upgrade policy applies; never jump CRDs). To turn the report off: chart value `telemetry.enabled=false` (or `DO_NOT_TRACK=1`); deleting the ConfigMap resets the install ID. A failed report needs no fix. What is sent and kept: https://bloodraven.dev/docs/configuration/usage-reporting.

## Phase 4: Standard Diagnostic Report Format

When reporting findings to the operator, structure your analysis as follows:

```markdown
### 🩺 Bloodraven Cluster Health Report: `<group-name>` (`<namespace>`)

**Overall Status**: 🔴 CRITICAL / 🟡 DEGRADED / 🟢 HEALTHY
**Active Primary**: `<site>` (Writable, GTID: `...`)
**Replica Sites**: `<site>` (Lag: `Xs`, Replication: `Healthy/Lagging/Broken/Unknown`, ReadOnly: `true`)

#### 🔍 Findings & Root Cause Analysis
- **Primary Issue**: ...
- **Affected Subsystem**: [Topology | Replication | Keyring | Dragonfly | Backups | DNS | Platform]
- **Diagnostic Evidence**: ...

#### 🛠️ Recommended Remediation Plan
1. **Action**: `kubectl bloodraven ...`
2. **Blast Radius**: (e.g., Read-only replica resync; no primary downtime)
3. **Data Loss Risk (RPO)**: (e.g., Zero RPO / Divergent transactions discarded from replica)

*Would you like me to proceed with executing step 1?*
```

---

## Phase 5: Support & Post-Mortem Bundle

If the issue requires escalation or post-incident analysis, generate a support bundle:

```bash
./.agents/skills/bloodraven-doctor/scripts/support-bundle.sh -n <namespace> [-o <bundle.tar.gz>] <group-name>
```

`-o` is the path of the tarball to write (`.tar.gz` is appended if missing); it defaults to `./bloodraven-bundle-<timestamp>.tar.gz`. The script collects into a private `mktemp -d` staging directory, removes only that directory, and refuses to overwrite an existing output path.

This captures the MFG spec and status (with obvious `password`/`secret`/`key`/`token` fields redacted), resources, events, the deployment-probe output, and operator and MySQL pod container logs. Events and logs are collected raw, not redacted, so review the bundle before sharing it outside your team. Each MySQL pod's `/archiver/status` is saved as `<pod>-archiver-status.json`. The sidecar image is distroless (no shell, `wget` or `curl`), so `triage.sh` and the bundle fetch it through another container of the pod (the mysql image ships `curl`), then through the API server's pod proxy (`pods/proxy`); when nothing answers, the file holds `{"error": …, "tried": …}` instead of being empty.
