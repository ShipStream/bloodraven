# Troubleshooting Playbooks for Bloodraven Doctor

Step-by-step diagnostic and remediation playbooks for common Bloodraven failure modes.

Helper scripts are written as `./.agents/skills/bloodraven-doctor/scripts/<name>.sh`, relative to the root of the Bloodraven repository or of a project the skill was added to. If the skill is installed elsewhere, they are in the `scripts/` directory beside [SKILL.md](../SKILL.md).

---

## 1. Split-Brain / Dual-Writable Recovery

### Symptoms
- `BloodravenSplitBrainDetected` alert firing.
- Multiple sites report `.readOnly=false`.
- Applications write to both sites simultaneously.

### Diagnostic Steps
1. Identify all writable sites:
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{range .status.sites[*]}{.name}{": readOnly="}{.readOnly}{", reachable="}{.reachable}{"\n"}{end}'
   ```
2. Determine which site has the latest authoritative writes and highest GTID.
3. Check DNS routing and that the published name matches the spec:
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{.spec.dns.hostname}{"\n"}'
   kubectl get dnsendpoint -n <ns> -o jsonpath='{range .items[*]}{.spec.endpoints[0].dnsName}{" -> "}{.spec.endpoints[0].targets[0]}{"\n"}{end}'
   ```

### Safe Remediation Steps
1. **Immediate Fencing**: Immediately set `read_only=ON` and `super_read_only=ON` on the non-authoritative site:
   ```bash
   kubectl exec -n <ns> <loser-pod> -c mysql -- mysql -u root -e "SET GLOBAL super_read_only=ON; SET GLOBAL read_only=ON;"
   ```
2. **Confirm Single Primary**:
   Ensure only the winning site is writable.
3. **Reconcile Divergent Data**:
   - Compare GTIDs using `./.agents/skills/bloodraven-doctor/scripts/gtid-audit.sh -n <ns> <group>`.
   - If divergent transactions exist on the loser, evaluate if they need manual data extraction (via `mysqldump` or binlog inspection).
4. **Reclone Loser**:
   ```bash
   kubectl bloodraven reclone <group> <loser-site> -n <ns>
   ```

---

## 2. Divergent Transactions & Errant GTID on Replica

### Symptoms
- Old primary fails to rejoin as replica after emergency failover (`status.sites[].divergenceDetectedBy=OldPrimaryRecovery`, Event `DataLossDetected`).
- `BloodravenDivergentTransactions` alert firing.
- `SHOW REPLICA STATUS` shows replication stopped with GTID error (e.g. error 1236).
- A replica that is still replicating normally can be divergent too (`divergenceDetectedBy=ReplicaAudit`): use playbook 33.

Before treating a site stuck in `RecoveryInProgress` (or an old primary that has not rejoined) as a stall, check whether a handoff owns the sites. Old-primary recovery, its connection drain and replication-source convergence stand down while a planned failover holds its claim (`.status.plannedFailover.phase` from `Fencing` through `Promoting`, or `RollingBack`), while an automation hold stands (`AutomaticFailoverHeld=True`, [playbook 38](#38-automation-held-after-a-planned-failover-automaticfailoverheld)), or while an ordered update is in flight (`.status.updatePhase`), and resume, with a fresh drain budget, once it ends. A planned failover that is only `Admitting` or `Deferred` owns nothing, and a Dragonfly snapshot upgrade does not defer recovery at all, so neither explains a stall. A planned failover waits in `Admitting` (`admission.waitReason: RecoveryInFlight`) for a recovery or convergence step that is already running; nothing is fenced while it waits, and if the step outlasts the 2-minute admission deadline the run ends `NotStarted` with `AdmissionTimeout`. After an operator config or credential change restarts a group's topology manager mid-update, the new manager takes no failover, re-assert, recovery or update until the old manager's ordered update exits, and a new planned failover waits in `Admitting` with `PredecessorBusy`. Meanwhile `status.updatePhase` is empty. The operator log brackets this window with `topology manager deferring to its predecessor's ordered update; no failover, recovery or update until it exits` and `predecessor's ordered update exited; topology manager resuming` (`heldFor`).

### Diagnostic Steps
1. Inspect GTID executed sets:
   ```bash
   ./.agents/skills/bloodraven-doctor/scripts/gtid-audit.sh -n <ns> <group>
   ```
2. Confirm active primary is healthy and taking production traffic.

### Safe Remediation Steps
1. **Explain the trade-off to the operator**:
   - Recloning will wipe the divergent replica and rebuild it from the active primary using MySQL Clone plugin.
   - Any transactions committed *only* to the old primary will be lost.
2. **Execute Reclone**:
   ```bash
   kubectl bloodraven reclone <group> <divergent-site> -n <ns>
   ```
3. **Monitor Reclone Progress**:
   ```bash
   kubectl get mfg <group> -n <ns> -w
   ```

---

## 3. Keyring & Encryption-at-Rest Troubleshooting

### Critical Alert: `KeyringEscrowMissing` or `KeyringEscrowCorrupt`
> [!CAUTION]
> **DO NOT RESTART THE MYSQL POD!**
> If the keyring escrow Secret in Kubernetes is deleted or corrupt while the pod is running with an in-memory or unsealed keyring, restarting the pod will cause total loss of the tablespace encryption master key, rendering the database files unrecoverable.

### Diagnostic Steps
1. Check sidecar keyring status (metadata and digests only; `/keyring/status` never returns key material):
   ```bash
   ./.agents/skills/bloodraven-doctor/scripts/sidecar-probe.sh -n <ns> <group> keyring
   ```
2. Find the site's escrow Secret through the CR, not by guessing its name. Escrow Secrets are named `mysql-<group>-<site>-keyring-v<N>` (immutable, one per keyring version):
   ```bash
   SECRET=$(kubectl get mysqlfailovergroup <group> -n <ns> \
     -o jsonpath='{.status.encryptionAtRest.sites[?(@.name=="<site>")].keyringSecret}')
   VERSION=$(kubectl get mysqlfailovergroup <group> -n <ns> \
     -o jsonpath='{.status.encryptionAtRest.sites[?(@.name=="<site>")].keyringVersion}')
   DIGEST=$(kubectl get mysqlfailovergroup <group> -n <ns> \
     -o jsonpath='{.status.encryptionAtRest.sites[?(@.name=="<site>")].keyringDigest}')
   kubectl get secret -n <ns> "$SECRET"
   kubectl get secret -n <ns> -l bloodraven.shipstream.io/failover-group=<group>,app.kubernetes.io/name=mysql-keyring
   ```

### Safe Remediation Steps
The only surviving copy of a sealed site's keys is the keyring file in its running pod's `mysql` container (`$KEYRING_DIR/keyring`; `KEYRING_DIR` is `spec.encryptionAtRest.keyring.dataFileDir`, default `/run/mysql-keyring`). Do not delete, restart, evict or drain that pod, and do not force an unseal or rollout.

1. `KeyringEscrowMissing` (the Secret is gone): recreate it from the running pod with the helper. It runs only on a site that is `Sealed` or `Failed` with no `unsealReason` (a rotation, bootstrap or clone in progress owns its Secret). It reads the pod's keyring and checks it against `status…keyringDigest` before writing anything, refuses if the Secret exists, never deletes a Secret, and re-reads the group before writing, stopping if its UID or the site's phase, unseal reason, Secret, version or digest changed. It then adds the labels (including `bloodraven.shipstream.io/keyring-version`), the digest annotation, the ownerReference and `immutable: true`. It never writes the group's status: the operator returns the site to `Sealed` itself once MySQL confirms it runs that keyring (Event `KeyringRecovered`), and the script waits up to `KEYRING_RECOVER_WAIT` seconds (default 120) to report it:
   ```bash
   ./.agents/skills/bloodraven-doctor/scripts/keyring-escrow-recover.sh -n <ns> <group> <site>
   ```
   It reads from the site's one Running, Ready MySQL pod, selected as its Deployment selects it, and refuses if there is not exactly one; `--pod <name>` names it explicitly, and also accepts a terminating pod (with a warning): with Recreate, a pod in its grace period may hold the last copy, so read it before the grace period ends. It runs with GNU or macOS/BSD tools (`sha256sum` or `shasum`).
2. `KeyringEscrowCorrupt` (the Secret exists but no longer hashes to the recorded digest): the helper refuses by default and changes nothing. Replacing the Secret is a separate, explicit step: re-run it with `--replace-corrupt <secret-name>`, repeating the exact Secret name. It then confirms the existing Secret really fails the digest check and the pod's keyring passes it, writes a backup to `./keyring-escrow-backup-<secret>-<timestamp>.yaml`, and only then deletes and recreates that one Secret. Get the human operator's go-ahead before passing `--replace-corrupt`.
   The canonical procedure is "Keyring escrow lost" in `site/content/docs/6.operations/4.runbooks.md`; "Disaster recovery" in `site/content/docs/4.configuration/8.encryption-at-rest.md` points to it. Neither, nor this helper, writes the site's phase: the operator re-seals it.
3. Verify the operator returns the site to `Sealed` (Event `KeyringRecovered`) and the `KeyringEscrowMissing` / `KeyringEscrowCorrupt` events stop. Do not patch the phase by hand: a rotation started meanwhile would be overwritten.

A site that waits at `Unsealed` with `not sealing until it has an InnoDB master key`, or a `Sealed` site with `KeyringMissingInnoDBMasterKey`: see [playbook 61](#61-a-sealed-site-has-no-innodb-master-key-keyringmissinginnodbmasterkey-or-a-site-will-not-seal-without-one).

---

## 4. Dragonfly Cache & Session Degradation

### Symptoms
- `status.dragonfly.phase=Degraded` or `DragonflyPromotionFailed`.
- `<group>-dragonfly` service has 0 endpoints.

### Diagnostic Steps
1. Check Dragonfly pods and endpoints:
   ```bash
   kubectl get pods -n <ns> -l app.kubernetes.io/name=dragonfly
   kubectl get endpoints <group>-dragonfly -n <ns>
   ```
2. Check Dragonfly replication status:
   ```bash
   kubectl exec -n <ns> <dragonfly-pod> -- redis-cli -p 6379 info replication
   ```
3. After an emergency failover, find which promotion path ran: `kubectl logs -n bloodraven deploy/bloodraven | grep 'dragonfly emergency'`.
   - `REPLTAKEOVER succeeded`: sessions were preserved.
   - `old master unreachable; skipping REPLTAKEOVER`, or `REPLTAKEOVER failed; falling back`, followed by `target promoted via REPLICAOF NO ONE (sessions lost)`: the target is a writable master and keeps every key it held as a replica. What is lost is what the old master had written and the target had not yet received (nothing, when the replica was in sync when the master died). The same line follows `dragonfly: active master restarted without the cache; promoting the replica that holds it` (step 10).
   - `REPLTAKEOVER failed; not falling back to REPLICAOF NO ONE`: the takeover failed and the old master still answers as a master (or the target's sync was never proven by position: `reason` says which). The operator does not make the target a master with whatever it holds over a master that holds all of it. `promotion failed; target not observed as master` follows, with `REPLICAOF NO ONE not sent` in its `cause`; the old master keeps the role and its traffic. The cause is on the target: `ERR Full sync not done` means it is not in sync (step 11).
   - `REPLICAOF NO ONE failed` or `re-dial for REPLICAOF NO ONE failed`: an unconfirmed promotion, not the outcome. A takeover can complete on the server after its client gave up, and a timed-out fallback may still have applied. The operator waits for the commands to settle, reads the target's role and logs the result:
     - `promotion outcome unconfirmed; target observed as master`: recorded as promoted (labels, status), with `DragonflySessionsLost`.
     - `promotion failed; target not observed as master`: not promoted; the old source's traffic label was restored. The manager promotes again, 30s later at the earliest, if MySQL and Dragonfly still disagree and the target is proven in sync (step 11).
     If neither line follows within about 30s, confirm the target's role with `kubectl exec -n <ns> <target-dragonfly-pod> -- redis-cli -p 6379 info replication` and check the active Service's endpoints.
   - `dragonfly promotion: ... skipping` or `request dropped` (coalesced, manager stopping, yielding to another owner, planned failover in flight, target already promoted): the request was superseded or made unnecessary. Not a failure on its own.

   A fallback after a failed takeover can take up to about 14s, and settling an unconfirmed outcome up to about 13s more. Dragonfly holds the replica's `REPLICAOF` lock until the takeover's own wait ends, so a slow promotion is not by itself a failure.
4. A planned failover or rollout logging `dragonfly gate busy; retrying` is waiting for the group's Dragonfly gate, held by the Dragonfly manager's current poll or promotion, or by a stopping manager's last step (WARN `timed out waiting for the Dragonfly manager to stop; its last step finishes under the group's Dragonfly gate`). It requeues every second. If it repeats for minutes, capture a goroutine dump of the operator (the holder is stuck in a Dragonfly or API call) before restarting it. A planned failover waiting this way emits Warning `DragonflyPromotionDeferred` and sets `status.plannedFailover.dragonfly.message`; MySQL writes stay paused on the fenced source meanwhile (about 12-13s typically, about 40s worst case).
5. Snapshot upgrade `status.dragonfly.upgrade.phase=Failed` with `reason=ActiveSiteChanged`: MySQL failed over or a promotion moved the Dragonfly master off the site the upgrade retained, so the upgrade stopped without touching routing. With no topology manager answering (after an operator restart), "MySQL failed over" means the effective failover record (the newer of `status.lastFailover` and the `bloodraven.shipstream.io/last-failover*` annotations) names another site than `status.dragonfly.upgrade.activeSite` and carries a `sequence` above `status.dragonfly.upgrade.failoverSequence`, whatever its timestamp; only a run without `failoverSequence` (an older operator started it) or a record without a sequence compares `lastFailover.time` with `upgrade.startTime`. `triage.sh` prints both copies' sequences. A record with exactly `failoverSequence`, another `time` or `target` than `upgrade.failoverBaseline` and another site than `upgrade.activeSite` is ambiguous (two operator processes numbered different failovers alike): the run is then held, not failed, and changes nothing in Dragonfly until the topology manager names the active site or renumbers its record; see the Dragonfly signals reference. "A promotion moved the Dragonfly master" means `status.dragonfly` holds another promotion record than `status.dragonfly.upgrade.promotionBaseline` (compare `lastPromotionSequence` with `promotionBaseline.sequence`; without numbers, `lastPromotionTime` and `lastPromotionTarget`), for a successful promotion to another site; only a run without `promotionBaseline` compares `lastPromotionTime` with `upgrade.startTime`. Confirm `status.dragonfly.activeSite` and the active Service endpoints. The run is not restarted while `spec.dragonfly` still matches `status.dragonfly.upgrade.specDigest`; to retry against the new active site, change `spec.dragonfly`. Only when every site's StatefulSet runs the same image (`kubectl get sts -n <ns> -o custom-columns='NAME:.metadata.name,IMAGE:.spec.template.spec.containers[0].image' | grep -- -dragonfly-`) may you instead set `spec.dragonfly.image` back to that image (the `Failed` record is removed) and then forward again. With mixed images, setting it back starts a run toward the old image that downgrades the sites that moved: keep the target and fix `spec.dragonfly`, or switch `upgradeStrategy` to `Rolling`. The same applies to any other `Failed` reason once its cause is fixed.
6. A snapshot upgrade that never starts although `spec.dragonfly.image` differs from the sites' StatefulSet images: check `spec.dragonfly.upgradeStrategy` is `SnapshotRestore` (under `Rolling` the StatefulSets roll instead), then the `DragonflyUpgradeDeferred` Event and log `dragonfly snapshot-upgrade deferred` for the waiting cause (including a Dragonfly StatefulSet refused for `WorkloadSelectorMismatch`: playbook 44), and a `Failed` record whose `specDigest` still matches (step 5).
7. `status.dragonfly.phase=ConfiguringReplication` with `no master observed on active site <site>`: the operator could not reach the active site's Dragonfly (`dragonfly: site observation failed` carries the error). If the only site that reports master holds no keys, the recorded site keeps the role for 15s (`dragonfly: active site not observed; keeping its role`), the Dragonfly-only promotion of a replica is not made, and the empty instance is left as it is until the recorded site answers. After 15s, or at once if the other master holds keys or its key count cannot be read (`dragonfly: key count unavailable`), that master becomes `status.dragonfly.activeSite`.
   A healthy replica is not promoted on the first missed poll either: the operator logs `dragonfly: active master not observed; waiting before promoting a replica` once and promotes after `spec.failureThreshold` consecutive missed polls (default 3: about 4 to 6s when the dial is refused, 9 to 11s when it times out, 15 to 17s when the master accepts connections and does not answer). The misses must follow each other: a poll that reaches the master, or a gap of more than two poll intervals, starts the count again. A replica that reports `master_link_status:down` does not shorten the wait (a refused path between the pods gives the same answer for hours while the master is healthy). It does not wait when the active site answers as a replica. A master that comes back within the wait is step 10. A promotion that does not come after that: check that a replica is reachable, not in full sync and not loading (`info replication`, `info persistence`); with two such replicas (three sites) the one with the highest `slave_repl_offset` is promoted, and none when they report different `master_replid` values or no offset (`dragonfly: active master not observed and its replicas cannot be compared; not promoting any`); that no other site reports `role:master`, and that no planned failover, hold or snapshot upgrade owns Dragonfly.
8. A stale master that stays (`DragonflyStaleMasterDetected` without `DragonflyOldSiteReconfigured`): either a replica is attached to it, or it holds keys while the active site holds none, which the operator will not discard. (When that stale master is on the MySQL active site the operator makes it the active site instead: `dragonfly: recorded active site holds no keys; following the master on the MySQL active site`.) Compare `kubectl exec -n <ns> <dragonfly-pod> -- redis-cli -p 6379 info keyspace` on both sites before deciding. If the stale site holds the cache you want, the record is wrong: do not run `REPLICAOF` on it; the operator reattaches it by itself as soon as the active site holds a key.

9. A planned failover that ends with `dragonfly.reason: DragonflySyncTimeout` (or rolls back with it under `onSyncTimeout: Fail`), or a Dragonfly rollout that does not promote the replica: the target did not reach the source's replication position, or was not linked to it.
   - Planned failover: `status.plannedFailover.dragonfly.message` and the `DragonflySyncTimedOut` Event carry the reason (`target flow N at X behind source Y`, `target not in stable sync (...)`, `target syncs from replication id ...`, `source position unavailable`). A site that refused the position command (`NOPERM ... has no ACL permissions`, `unknown command`, `Unknown subcommand or wrong number of arguments`), or two sites that report positions in different forms, do not end in a timeout by themselves: with the target's link healthy the run went on to the takeover at once (Warning Event `DragonflySyncUnproven`, `dragonfly.message` and log `sync could not be proven by position; relying on REPLTAKEOVER`), and `onSyncTimeout` applied only if that takeover failed (`dragonfly.reason: DragonflyPromotionFailed`). A message that starts `the sync cannot be proven by position (...) and the target is not in stable sync` means the link checks did not hold either until `maxSyncWait`. Fix: let the operator's Dragonfly user run `DEBUG` and `DFLY`, or use a supported image.
   - Rollout: the operator logs the state when it changes, not on every pass: `dragonfly rollout: target not ready for promotion` with `state=NotLinked` (link down, full sync, loading) or `state=Behind`, or `dragonfly rollout: sync-readiness check failed` with `state=Unreadable` (a site did not answer). A refused or incomparable position does not hold the rollout: with the replica's link healthy it promotes with `REPLTAKEOVER` alone and says so once (`dragonfly: sync could not be proven by position; relying on REPLTAKEOVER`, Warning Event `DragonflySyncUnproven`); fix the operator's Dragonfly user all the same. `detail`/`error` carry the numbers. After two minutes without a ready target: Warning Event `DragonflyRolloutStalled` and log `dragonfly rollout: stalled waiting for the target`. `dragonfly rollout: target in sync` ends it. Under the gate, a target that fell out of sync again logs `dragonfly rollout: target no longer in sync; skipping`.
   - Rollout, other waits: the rollout is strict (one site at a time, the master's site last, and only after a successful `REPLTAKEOVER`). It never restarts the master where it is, however long it waits. `dragonfly rollout: waiting` gives the state when it changes, and `DragonflyRolloutStalled` repeats it after two minutes:
     - `MasterUnknown`: status names no Dragonfly master, the site it names cannot be read or does not answer as a master, or a second site answers as a master. No StatefulSet is changed. Compare `status.dragonfly.activeSite` with `info replication` on every site. A recreated pod that the manager has not attached yet clears by itself within seconds; a second master that stays is step 8.
     - `SiteInFlight`: a site the rollout restarted (StatefulSet annotation `bloodraven.shipstream.io/dragonfly-rollout-in-flight`) is not Ready on the new template or not back in sync. Look at that site's pod first: a new template that cannot start (image, args, resources) stops the rollout there, with the master untouched. Fix `spec.dragonfly`; the site is rolled again.
     - `TakeoverFailed`: `REPLTAKEOVER` from the active site keeps failing and is retried (1 s to 32 s backoff). The `DragonflyPromotionFailed` Events carry the server's error.
     - Do not remove the in-flight annotation by hand to get past a wait.
     - Only when the rollout can never proceed and losing the cache is acceptable: `kubectl annotate mysqlfailovergroup <name> -n <ns> bloodraven.shipstream.io/dragonfly-restart-in-place=<site>`. The operator applies that one site's template without a takeover, emits `DragonflyRestartedInPlace` and removes the annotation. If the site held the master it comes back empty and step 10 applies. Ask the user before setting it: it is destructive for the cache.
     ```bash
     kubectl logs -n bloodraven deploy/bloodraven | grep 'dragonfly rollout:'
     kubectl get events -n <ns> --field-selector reason=DragonflyRolloutStalled
     kubectl get statefulset -n <ns> -l app.kubernetes.io/name=dragonfly -o custom-columns='NAME:.metadata.name,IN_FLIGHT:.metadata.annotations.bloodraven\.shipstream\.io/dragonfly-rollout-in-flight,READY:.status.readyReplicas'
     ```

   The replica's own `info replication` can look healthy (`master_link_status:up`, `master_last_io_seconds_ago:0`) while it is behind; compare the positions the operator compares:
   ```bash
   # On the master: the journal position of each shard.
   kubectl exec -n <ns> <master-dragonfly-pod> -- redis-cli -p 6379 dfly replicaoffset
   # On the replica: the sync id, then the records each flow has executed.
   kubectl exec -n <ns> <replica-dragonfly-pod> -- redis-cli -p 6379 debug replica offset
   # The master's view of each replica: state and lag in journal records (0 to about 1000 is normal under load).
   kubectl exec -n <ns> <master-dragonfly-pod> -- redis-cli -p 6379 info replication
   ```
   Every replica flow must be at or past the master's shard, and both must print the same `master_replid`. A replica that stays behind on an idle master is stuck: `REPLICAOF <master-service> 6379` on the replica starts a new full sync (it discards what the replica holds, which the master has). `sourceOffsetState: Unavailable` means the source did not answer as a master or refused `DFLY REPLICAOFFSET`; check the Dragonfly image against the supported versions. All three commands are read-only.
10. The Dragonfly master's pod was recreated or its process restarted, and `status.dragonfly.activeSite` moved to the other site although MySQL did not fail over: expected. The restarted master is a new instance (a new `master_replid`; no keys, or a snapshot's). Its replica kept the cache, with `master_link_status:down` and the old `master_replid`, and re-attaching it would have emptied it. The operator promoted it instead:
    ```bash
    kubectl logs -n bloodraven deploy/bloodraven | grep -E 'active master restarted without the cache|promoted via REPLICAOF NO ONE|active-site drift'
    ```
    - `dragonfly: active master restarted without the cache; promoting the replica that holds it`, then `target promoted via REPLICAOF NO ONE (sessions lost)` (Event `DragonflySessionsLost`): the cache survived on the replica. Lost: what clients wrote to the restarted instance before the promotion (up to one poll interval).
    - About 30s later, once the restarted instance is a replica proven in sync: `dragonfly/mysql active-site drift: promoting Dragonfly replica to match MySQL` and `REPLTAKEOVER succeeded`. Dragonfly is back on the MySQL active site with nothing lost, and the other site's pod is recreated as a replica. Two promotions and two pod restarts in a minute are this sequence, not a flap. If the same site's master has to be replaced again, the way back waits longer each time (1, 2, 4, 8, at most 15 minutes: `dragonfly: active master was replaced repeatedly; delaying the take-back to the MySQL active site`); a master that keeps restarting is the thing to fix (`kubectl describe pod`, `kubectl logs --previous`), and the cache is safe on the other site meanwhile.
    - `dragonfly: restarted master is loading a snapshot; leaving its replica as it is`: the returned master reports `loading:1` (`info persistence`). Nothing is decided until the load ends; then one of the other outcomes follows.
    - Warning Event `DragonflyStaleReplicaNotPromoted` (log `dragonfly: replica of the restarted master holds a stale copy; not promoting it`): the operator had seen that replica with its link down while the master was still running, so its copy was as old as that state (the Event says how long) and could hold keys the application had deleted. It was re-attached and took the restarted master's content; with `0 keys` in the Event the cache started empty. Nothing to repair on the data; find why the replica could not reach the master (a NetworkPolicy between the sites, a firewall that rejects, `masterauth`) before the next restart, and alert on `status.dragonfly.sites[].linkStatus: down` beside a healthy master.
    - No promotion although the replica holds the cache and another site also reports `role:master` (`DragonflyStaleMasterDetected`): with a second master that may hold the cache the operator does not create a third. Step 8 applies; compare `info keyspace` on the sites.
    - If instead the replica was re-attached and came up empty (`dragonfly: configured replica` right after the master returned, no promotion): the operator had no evidence that the replica held more than the restarted master. That is the case when the operator itself restarted during the outage and the returned master already held keys, or when a key count or `master_replid` could not be read (`dragonfly: key count unavailable`). The cache is gone; nothing to repair.
    - Before the operator acts you can see the state yourself: `info replication` on the replica shows `master_link_status:down` and a `master_replid` that differs from the master's. Do not run `REPLICAOF <master>` on that replica: it discards the cache.
11. `status.dragonfly.activeSite` stays on another site than `status.activeSite` (after an emergency MySQL failover whose old site still runs a healthy Dragonfly, or after step 10): the manager takes the master over to the MySQL active site only with `REPLTAKEOVER`, and only to a replica proven in sync with the master (link up, same `master_replid`, the master's position reached on every flow). It never sends `REPLICAOF NO ONE` over a master that still answers as a master.
    ```bash
    kubectl logs -n bloodraven deploy/bloodraven | grep -E 'active-site drift|delaying the take-back|not falling back'
    kubectl get events -n <ns> --field-selector reason=DragonflyFollowStalled
    ```
    - `dragonfly/mysql active-site drift: target not in sync with the Dragonfly master; not taking over` with `state=NotLinked` (link down, full sync, loading, or another `master_replid`), `state=Behind` or `state=Unreadable`: logged when the state changes. Warning Event `DragonflyFollowStalled` after two minutes. The cache is complete where it is and clients reach it through the active Service; repair the replica's link (step 9 shows how to compare positions). The operator re-attaches a replica whose link is down on every poll.
    - `delaying the take-back`: step 10.
    - Do not promote the MySQL active site's Dragonfly by hand with `REPLICAOF NO ONE`: it keeps only what that replica holds, and the operator then re-attaches the old master to it.

### Safe Remediation Steps
1. Inspect if network policies are blocking port 6379 or Dragonfly admin port 9999.
2. Check if auth secret (`requirepass`) matches across sites.
3. If a stale master was isolated, allow Dragonfly to sync from the promoted site. Note: MySQL remains authoritative for all durable persistent application state.

---

## 5. Planned Failover Preflight Checklist

Before executing a planned failover with `kubectl bloodraven promote <group> <target-site> -n <ns>`:

- [ ] Target site is reachable and `status.sites[target].reachable == true`.
- [ ] Replication lag on target site is 0 seconds (`SecondsBehindSource == 0`).
- [ ] Target site has received all GTIDs from active primary.
- [ ] Target node has sufficient CPU/memory capacity and no scheduling taints.
- [ ] Every other `PrimaryCandidate` and `DisasterRecovery` site is reachable and read-only. A planned failover is strict: an unreadable one makes it wait (`admission.waitReason: PeerUnreadable`) and end `NotStarted/AdmissionTimeout` after 2 minutes. Readers do not block it.
- [ ] No `AutomaticFailoverHeld=True` condition: a standing hold refuses new requests (`ManualRecoveryPending`), and the deployment API reports it as `unstableReason: AutomaticFailoverHeld`.
- [ ] The target is not awaiting a post-restore reclone (`status.restoreReclones.pending`): it is refused with `TargetUnhealthy`, and a planned failover is not an override.
- [ ] No planned failover is in flight before an operator upgrade across the claim release: an older operator's in-flight block is refused, not resumed.
- [ ] Dragonfly replica is caught up and `status.dragonfly.replTakeoverSupported == true`.
- [ ] DNS provider / `external-dns` is healthy.
- [ ] No unexpired deployment `failover-hold` is active; otherwise expect `Deferred/DeploymentHold` and inspect the named operation, instance, and `admission.retryTime`.

A request annotated while a run is live is refused and removed. If that annotation is still on the group when the run ends (its removal failed), the run's terminal record keeps its SHA-256 in `status.plannedFailover.decidedRequestDigest` and the next pass removes it with `PlannedFailoverRejected` (`planned-failover annotation removed, not admitted`) instead of starting a run. Annotate again to request a new planned failover. The digest is normally cleared by the pass after the annotation is gone. If it stays set with no annotation, look for the engine log `planned failover: could not clear the ended run's decided request; retrying`: its `outcome` and `error` name the failing status write (RBAC, validation, API server). Without that log, a pass is not reaching it: check for a pending `acknowledge-planned-failover-hold` annotation or a `planned-failover-terminal` marker the operator cannot delete. A request present when a hold is acknowledged is refused with the hold's reason (`NotStarted{ManualRecoveryPending}`): annotate it again after the acknowledgement completes.

## 6. Deployment lease lost or planned operation deferred

### Diagnostic steps

1. Run `bash ./.agents/skills/bloodraven-doctor/scripts/deployment-probe.sh <namespace> <group>`. An `unstableReason` of `RestoreReclonePending` means a full-instance in-place restore still has peers to reclone (or holds them after a failure); follow [playbook 20](#20-peers-not-yet-recloned-after-a-full-instance-in-place-restore). `AutomaticFailoverHeld` means a planned-failover automation hold stands (follow [playbook 38](#38-automation-held-after-a-planned-failover-automaticfailoverheld)); `PlannedFailover` means a run is in flight or holds its claim. `BootstrapFailed` means a failed clone's target does not replicate yet (`Degraded=True/BootstrapFailed`). When the probe shows `admitDuringNonActiveRecovery: true` (`spec.deployment.admitDuringNonActiveRecovery`), the deployment API's GET is the authoritative answer: `stable: true` with a non-empty `nonActiveRecovery` means leases are granted while those sites recover, a configured trade-off and not a fault. The probe's `nonActiveSites` only lists candidates; a site is waived only when every default check it fails is waivable, its `lastProbeAnswer` is `ReadOnly`, a `divergentGtid` it carries holds none of the active site's `server_uuid`s, and a `lostGtid` it carries was found against the active site. Recover a waived site according to its state, not by recloning by reflex: an unreachable site (`SiteNotReady`) or a `ProbeFailed` source needs its reachability or replica status restored first; a `RecoveryBlocked` or `GTIDDiverged` site holds transactions the primary lacks, so follow [playbook 2](#2-divergent-transactions--errant-gtid-on-replica) and [playbook 33](#33-a-healthy-replica-reports-divergent-transactions-or-an-ordered-updateplanned-failover-refuses-a-divergent-target) and decide keep or discard (preserving its binary logs: DDL the policy admits meanwhile can break a later replay) before any reclone; a `RecloneRequired` site follows [playbook 48](#48-a-site-lacks-transactions-it-issued-itself-owntransactionslost-recoverystate-reclonerequired); a broken channel (`ReplicationNotRunning`, `MutationFailed`) needs its replication error fixed. The group still refuses with the policy for anything else, and `unstableReason` names it: a planned failover, ordered update, restore or post-restore reclone (`restoreReclonePending: true`), a Dragonfly upgrade or phase, a clone (`bootstrapping` `True`, the reclone itself), a failed one (`BootstrapFailed`, recorded in `bootstrapFailure`) or one with no recorded outcome (`cloneAttemptsWithoutOutcome`), a writable, `Unknown` or writable-answering (`lastProbeAnswer: Writable`) non-active site, `sourceConvergenceReason` `SourceMismatch`, `RestorePeerHold` or `ActiveProbeFailed` on any site, a group refusal, any recovery on the active site, and any cause in `topologyProblems.items` that is not lag, a divergence report, or a waivable reason on a waived site (a cause with no `site` is the whole group's, such as a `SplitBrain` that a replica's reason hides in `Degraded`). The waiver reads that attribution, never the order of the conditions, and waives nothing while it is absent (an operator before it), truncated, older than `generation`, or stale (a status write since that did not refresh it); the GET then reports the default reason, which is expected for one status write after an upgrade, a rollback or a spec change, and not a fault. Emergency failover is not changed by the policy and can promote a waived read-only site, which then lacks the deployment's changes. Collect the deployment operation ID, grant generation, current `status.topologyGeneration`, lease expiry/state/reason, and planned-operation status. The helper projects public fields; never collect raw ownership hashes.
2. Inspect Events for `DeploymentLeaseRevoked` and `PlannedFailoverDeferred`, metrics `bloodraven_deploy_leases_active`, `bloodraven_deploy_lease_age_seconds`, `bloodraven_deploy_lease_revocations_total`, `bloodraven_deploy_lease_expirations_total`, and `bloodraven_planned_failovers_deferred_total`. A restart does not clear durable Leases.
3. Correlate `msg="deploy api"` logs by `group`, `instance`, `namespace`, and `operationId`. HTTP `status` and `duration_ms` identify authorization failures and slow requests without credential dumps. `401` means authentication failure; `403 forbidden` means the caller is not declared for the requested group; `403 token_mismatch` can indicate a stale token after same-operation POST rotation.
4. For network failures, verify the shared TLS listener and Secret, projected token audience, and client CA/SAN validation. Check both deployment pod and namespace selectors. Preserve sidecar `/active-site` and `/pitr-cutoff` access on 8082 and escrow on 8443 when changing policies.
5. Compare the deployment's DDL boundary and heartbeat with topology changes. Use `gtid-audit.sh`; it reports generation before and after its non-atomic site observations. A changed generation requires another observation pass, not permission to resume DDL.

### Invalid Lease duration blocks expiry

**Symptom:** `Deferred/DeploymentHold` persists beyond expiry, with `deployment lease housekeeping failed` or reconciler errors containing `spec.leaseDurationSeconds: Invalid value: 0: must be greater than 0`.

**Cause:** The affected operator writes zero after rounding the remaining lifetime down. Kubernetes rejects the Lease write when `spec.leaseDurationSeconds` becomes `0`; this affects expiry writes, release/revocation in the final fractional second, and revocation tombstone creation after expiry. Stored state remains unchanged, so retries fail again. Correct TLS trust does not fix this API-server validation error.

1. Collect sanitized state/expiry/reason with `deployment-probe.sh` and correlate operator errors. Do not dump raw Lease annotations or ownership hashes. Stop deployments whose confirmed lease expired; post-DDL uncertainty requires manual schema verification.
2. Propose an approved operator upgrade or rebuild containing the positive-duration persistence fix. Coordinate deployment owners and review queued maintenance before rollout, since it can resume when expiry processing succeeds. No MySQL data reset or Lease edit is required. Restarting the same affected binary and requesting revocation do not bypass the invalid write.
3. Verify errors stop, expired holds disappear from active observations, and the planned operation re-enters normal preflight once all holds end. Inspect any remaining blocker rather than forcing promotion. Revoked operation IDs must remain fenced after replacement and restart.

The fixed Kubernetes spec has a minimum one-second duration even for terminal records. Authority still uses the annotation's state, exact `expiresAt` (`now > expiresAt`), and topology generation; the floor adds no grace period. Do not treat the spec duration or holder identity alone as evidence of an active deployment.

### Remediation boundaries

A renewal `404`, `409`, or changed generation means stop the deployment. Post-DDL uncertainty requires manual schema/ledger verification; do not reconnect to the new primary and continue. Same-operation POST rotates the ownership token and must never be used to evade revocation. Release a hold through the owning deployment client's cleanup, not by editing API-server records.

For approved administrative interruption, first coordinate with all deployment owners, stop/fence their clients, and preserve failure evidence. Then annotate the group:

```bash
kubectl annotate mysqlfailovergroup <group> -n <namespace> \
  bloodraven.shipstream.io/revoke-deployment-leases=true --overwrite
```

Verify `DeploymentLeaseRevoked` and renewals reporting `OperatorRevoked`. Revocation does not roll back DDL, kill the client, or itself change topology generation. Planned failover, ordered update, and restore-in-place can proceed after holds end and normal preflight passes. Emergency failover, returning-primary fencing, and primary reassertion never wait on a hold. Never delete the leader-election Lease.

For an isolated writable site, probe `/status` (`self_fenced`), `/peer/active-site` and `/peer/ping` (`sidecar-probe.sh ... ping`), not `/fencing`. Keep the effective timeout `max(configured leaseTimeout, 3s, 3 * max(peerCheckInterval, 1s)) < 60s` for a 60s DNS TTL; the watchdog fences within about 5s of expiry. A reachable peer keeps a primary writable past its lease only while every peer reports the operator unreachable too (`operatorReachable: false`). A fresh conflicting authoritative topology, or a demotion of the site, triggers immediate fencing without waiting for expiry.

---

## 7. Tenant database adoption refused (`MysqlDatabase`)

### Symptoms
- `status.phase=Failed` with `reason` `DatabasePreExists`, `PreExistingOwnerUser`, `PreExistingUser`, `UserClaimedBySibling`, or `OwnerConflict`.
- A `deletionPolicy: Delete` teardown left an account behind, with `OwnerUserDropSkipped`, `UserDropSkipped`, `OwnerUserReservedSkipped`, `UserReservedSkipped`, or `UserTransferred` in Events.
- `status.pendingOwnerUser` or an `appliedUsers[].pendingUsername` has been set for longer than one reconcile interval.

### Diagnostic steps
1. Read the phase, the `Ready` condition's reason, and the message — the message names the first refused `user@host`, which is the whole diagnosis:
   ```bash
   kubectl get mysqldatabase <name> -n <ns> -o jsonpath='{.status.phase}{" "}{.status.message}{"\n"}'
   ```
2. Dump the write-ahead records and compare them **per `user@host`** with what exists in MySQL:
   ```bash
   kubectl get mysqldatabase <name> -n <ns> -o jsonpath='{.status.databaseCreated}{" owner="}{.status.ownerUser}{.status.ownerHosts}{" pendingOwner="}{.status.pendingOwnerUser}{.status.pendingOwnerHosts}{"\n"}{range .status.appliedUsers[*]}{"  entry "}{.secretName}{" user="}{.username}{.hosts}{" pending="}{.pendingUsername}{.pendingHosts}{"\n"}{end}'
   ```
   `pendingOwnerHosts` / `appliedUsers[].pendingHosts` belong to the rotation *target*; `ownerHosts` / `hosts` belong to the settled name. An empty pending host list with a pending username set is an older operator's shape and falls back to the settled list. A record naming `user@H1` is not a claim on `user@H2`.
3. Identify the other claimant. `UserClaimedBySibling`, `DatabaseNameConflict` and `OwnerConflict` name the peer CR in the message; `PreExisting*` means the account exists in MySQL and **no** record of this CR names it on that host — usually a schema or account created out of band, or a `databaseName` / Secret username collision. For `UserClaimedBySibling` and `OwnerConflict`, run step 2's dump on the peer too: a username the peer has recorded (`ownerUser`, `pendingOwnerUser`, `appliedUsers[]`) wins over one this CR has not recorded, whatever the ages, so the CR that failed can be the older one. When both have recorded it, the older wins. A message ending in "rotation in progress" means the peer holds the name only as a rotation target, which it releases once it finishes or abandons that rotation (this CR is then re-checked at once).
4. For a skipped drop, read the event text: it says which claim vetoed it (a sibling's owner, `grants[]` or ledger; a group-level principal; or this CR's own `grants[]`).

### Safe remediation
1. **Never hand-edit `status`.** These fields are the operator's record of which accounts it created. Clearing `ownerUser`, `pendingOwnerUser`, `ownerHosts`, `appliedUsers[]` or their `pending*` counterparts strands a live privileged account that no later reconcile or delete can find; inventing an entry authorizes a `DROP USER` on an account Bloodraven did not create. There is no supported `kubectl patch` remedy here.
2. Resolve the collision in the *spec* instead: pick an unused `databaseName`, or point the owner or `users[]` Secret at a tenant-unique username. Remove a CR only when it truly duplicates another, and never to clear an `OwnerConflict` or `UserClaimedBySibling` naming a peer: that peer may be a working tenant, and with `deletionPolicy: Delete` (check it first) deleting it drops its database. One refused `user@host` parks the whole CR, so the fix is one edit, not a per-entry cleanup.
3. To adopt an existing schema or account deliberately, drop and recreate it under a name this CR creates — adoption is refused by design and cannot be granted after the fact.
4. A skipped drop is correct behaviour, not a leak: the account is still claimed by something. It has already lost its rights on the deleted database. If it genuinely should not outlive the CR, remove the remaining claim (the sibling's `grants[]`/`users[]` entry, or this CR's own `grants[]`) and drop the account by hand with the group's operator credential.
5. A stuck `pending*` record almost always means the apply keeps failing earlier. Look at the `Ready` condition reason first (`PrimaryUnavailable` is transient and self-heals; `MySQLError`, `GrantUserMissing` and `InvalidSpec` are verdicts about the CR).

---

## 8. Sidecar restarting, unready, or not fencing during a MySQL stall

### Symptoms
- The `sidecar` container restarts or sits in `CrashLoopBackOff` while `mysqld` is hung, in crash recovery, or restarting after CLONE.
- Pods go unready during a MySQL stall.
- After a stall or a sidecar restart, a site that is not the active one is still `super_read_only=OFF`.

### Diagnostic steps
1. Check which paths the probes hit. Liveness must be `/peer/ping` and readiness `/health`:
   ```bash
   kubectl get deploy -n <ns> -l app.kubernetes.io/instance=<group> \
     -o jsonpath='{range .items[*]}{.metadata.name}{" live="}{.spec.template.spec.containers[?(@.name=="sidecar")].livenessProbe.httpGet.path}{" ready="}{.spec.template.spec.containers[?(@.name=="sidecar")].readinessProbe.httpGet.path}{"\n"}{end}'
   ```
   A liveness path of `/health` means the operator predates the fix, so any MySQL stall longer than about 30s restarts the fencing agent. Upgrading the operator rolls the new probe out through the ordered update. That fixes liveness even for a pinned older `spec.sidecar.image`, since every sidecar serves `/peer/ping`.
2. Unready with liveness passing is the intended state while MySQL is down. Confirm the process is alive and the fencing loop is making progress:
   ```bash
   ./.agents/skills/bloodraven-doctor/scripts/sidecar-probe.sh -n <ns> <group> livez
   ```
   `secondsSinceProgress` should stay well under `stallThresholdSeconds`. A 503 here means the loop is wedged on a call that ignored its timeout. Capture `support-bundle.sh` output before anyone restarts the container. A sidecar older than this endpoint returns 404 for it.
3. Read the sidecar's `safety net:` log lines (see `site/content/docs/8.observability/7.log-schema.md`):
   - `could not set initial super_read_only; the fencing monitor will retry` and `MySQL was unreachable long enough to have restarted; re-arming` mean a fence is still owed. On the first tick where MySQL answers, the monitor fences it unless the operator confirms this site on that tick.
   - `set super_read_only=ON after MySQL became reachable`, `super_read_only=ON confirmed; staying fenced`, and `operator confirms this is the active site; ...` mean the check completed.
   - `could not set super_read_only; will retry` repeating means MySQL answers reads but rejects the fence write. Check the operator user's grants and MySQL's error log.
4. Compare `@@super_read_only` with the operator's `activeSite` (`/peer/active-site`, or `status.activeSite` on the CR). The topology-mismatch rule fences a writable non-active site within one `peerCheckInterval` whenever an authoritative view exists.

### Safe remediation
1. If MySQL just recovered after at least 30s down, allow one more monitor tick. When the recovery probe armed the safety net after the request went out, the monitor waits for a reply to a request carrying `safetyNet=1` before clearing. It can still fence immediately. Do not restart the sidecar to "re-run the safety net". The monitor applies the same rule on its own once MySQL answers, and a restart only adds a window with no fencing agent.
2. If a non-active site is writable and the sidecar logs show no pending `safety net:` work and no topology view, fence it by hand (playbook 1, step 1) and investigate why neither the operator nor a peer reported an active site.
3. A short stall (under 30s) does not re-arm the safety net, by design: a slow query on the active primary must not fence it. A `mysqld` that restarts that quickly comes back `read_only=ON` (every `mysqld` is started with `--read-only=ON`), so application users cannot write; it is super-fenced by the topology-mismatch rule only if someone makes it writable, and the operator re-asserts it if it was the primary. A pod still on a pre-`--read-only` spec (mid-upgrade) comes back writable and is fenced only by the topology-mismatch rule or the operator.

## 9. `app` user's mysql schema restriction pending, or a replica stopped on a partial revoke

The operator partially revokes the `app` user's write and DDL privileges on the `mysql` system schema. That needs `partial_revokes=ON`, and the revoke replicates, so the operator first turns it ON on every site and applies the revoke only once all of them confirm.

### Symptoms
- `CredentialReconcileFailed` events containing `partial_revokes not confirmed on every site`, naming a site.
- Or, on a replica: `Replica_SQL_Running: No` with the failed transaction being `REVOKE ... ON mysql.* FROM 'app'@'%'`. This happens only when a site was switched back to `partial_revokes=OFF` by hand, or a site outside the group's spec replicates from it.

### Diagnostic steps
1. Check each site:
   ```bash
   kubectl exec -n <ns> <pod> -c mysql -- mysql -N -e "SELECT @@GLOBAL.partial_revokes"
   ```
2. Check whether the restriction landed on the primary:
   ```bash
   kubectl exec -n <ns> <primary-pod> -c mysql -- mysql -N -e \
     "SELECT User_attributes FROM mysql.user WHERE User='<app-user>'"
   ```
   It should list a `Restrictions` entry for `"Database": "mysql"`. The group's `bloodraven.shipstream.io/system-schema-restriction` annotation equals `bloodraven.shipstream.io/credential-hash` once it has.

### Safe remediation
1. Pending restriction: bring the named site back. The operator retries every minute and turns `partial_revokes` ON itself. Nothing to run by hand.
2. Stopped replica: `SET GLOBAL partial_revokes = ON; START REPLICA;` on that replica. Do not skip the transaction; skipping it leaves the replica without the restriction, so after a failover the `app` user could write the grant tables there.

### Tenant Pending with `PartialRevokesOff`, or Ready with escaped grants

**Symptom:** a `MysqlDatabase` is `Pending` with Ready reason `PartialRevokesOff` and a Warning event. Its message identifies a failed setting read or a refused `SET GLOBAL partial_revokes = ON` on the primary. Transient connection errors instead use `PrimaryUnavailable` and retry. Tenant SQL and the write-ahead stamp have not run; existing grants and accounts remain intact. Cleanup and Delete-policy deletion do not wait on this setting.

1. Read the tenant status and events without reading its credential Secrets:
   ```bash
   kubectl describe mysqldatabase <name> -n <namespace>
   ```
2. Discover the primary's MySQL container and query `SELECT @@GLOBAL.partial_revokes` through the approved admin connection. Check the operator account's ability to read that variable and its `SYSTEM_VARIABLES_ADMIN` privilege. Use the event's error to distinguish missing privileges from connectivity problems.
3. With approval, restore the operator's setting access. The controller retries automatically, enables the setting and applies literal schema grants. Do not work around this by disabling partial revokes; the group's `app` restriction on `mysql.*` depends on it.

**Older false-Ready state:** intermediate development builds and the former SET-refused escaped fallback could leave an escaped row such as `acme\_wms` after the mode became ON. That spelling then matches no schema. Through an approved admin connection, inspect `SELECT Host, Db, User FROM mysql.db WHERE User = '<tenant-user>'` and compare the exact stored spellings. Upgrading to a release containing the escaped-grant reapplication fix reapplies affected Ready tenants once and restores the literal row before removing the escaped row. Ordinary v1.4.0 → v1.5.0 release upgrades already invalidated tenant hashes and are not this unchanged-hash case. If the setting was changed manually after migration, make an approved spec edit to reapply; restarting the operator or editing metadata alone does not invalidate an unchanged Ready hash. Never patch status to manufacture ownership or clear the applied hash.


## 10. Shared principal loses global access to a tenant schema

**Symptom:** a principal listed in `grants[]` loses global DDL, INSERT, SHOW VIEW or backup access on one tenant schema. Older tenant surplus/removal/deletion revokes could create partial restrictions instead of only removing explicit grant rows. If the principal is the operator account, subsequent tenant apply or deletion can fail too. Restrictions can persist after the CR is deleted or return through restore/PITR.

1. Through an approved admin connection, inspect restrictions without collecting passwords or password hashes:
   ```sql
   SELECT User, Host, JSON_EXTRACT(User_attributes, '$.Restrictions') AS Restrictions
   FROM mysql.user
   WHERE JSON_LENGTH(JSON_EXTRACT(User_attributes, '$.Restrictions')) > 0;
   ```
   Compare them with the affected account's explicit schema grants in `information_schema.SCHEMA_PRIVILEGES`. Independent global privileges and role grants are a separate source of access. The `app` account's restriction on `mysql` is intentional; other entries require investigation, not automatic removal.
2. Upgrade to the row-derived tenant revoke fix. Narrowing, removal, retirement and Delete-policy cleanup then revoke only privileges present in each schema grant row, including on retry. Ready objects reapply once. `PartialRevokeLifted` records repair of restrictions on impossible escaped schema names for accounts already recorded by the CR. `TenantPrivilegeRestriction` reports real-schema restrictions, a restricted connecting grantor, or a repair error. Escaped-name repair is best-effort and does not gate normal apply/deletion. If the connecting grantor is restricted on an escaped spelling, repair for every principal on that spelling is skipped; the warning names the grantor and this playbook. These escaped restrictions are inert and can remain until an unrestricted administrator lifts them. Grant-only schema rows (`USAGE` with `IS_GRANTABLE=YES`) retain independently managed GRANT OPTION and do not block cleanup retries.
3. Ask the privilege owner to confirm which real-schema restrictions were accidental. Their JSON contains no provenance. Desired tenant GRANTs can lift restrictions on their own requested privileges, but the operator does not grant surplus privileges on a real schema merely to clear a restriction.
4. After approval, use an unrestricted administrator to lift only the confirmed accidental privileges. For example, to restore an independently granted global INSERT on `acme_wms` for `cdc`:
   ```sql
   GRANT INSERT ON `acme_wms`.* TO 'cdc'@'%';
   ```
   If the operator account restricted itself, use a separate administrator such as root; do not retry the repair through the restricted operator account. Group credential reapplication can restore an authoritative group role's global set, but it must also retain/reapply the intended `app` restriction on `mysql.*`. Avoid broad global re-grants for external/shared principals whose intended policy is unknown.
5. Check the remaining restriction JSON and explicit schema rows, then verify the intended operation through a fresh connection as the affected principal. Retry the tenant reconcile/delete after admin recovery. Do not patch status, skip replicated transactions, disable partial revokes, or remove finalizers to hide a remaining access failure.

---

## 11. Restore or verification reports missing BRV1 magic

### Symptoms

- Restore or verification fails with `ciphertext tamper/downgrade detected` and `missing BRV1 magic` after profile encryption changed.
- A completed backup has `EncryptionAttributionCorrected` in Events.

### Diagnostic steps

1. Read the backup's recorded encryption choice and producing Job name:
   ```bash
   kubectl get mysqlbackup <backup> -n <ns> -o jsonpath='{.status.jobName}{" mode="}{.status.encryption.mode}{" algorithm="}{.status.encryption.algorithm}{"\n"}'
   ```
2. Inspect that Job's owner reference, `bloodraven.shipstream.io/backup-encrypted` label, container names, and the uploader's `BLOODRAVEN_ENCRYPTION_ALGORITHM`. The `backup-encrypt-upload` main container identifies an encrypted launch. A `mysqlsh` main container without the encryption label identifies a plaintext launch. Use the original Job configuration rather than today's profile. Do not collect Secret contents or passphrases.
3. If the owned Job is gone, preserve the audit record and verify the artifact's format through an approved storage inspection. Missing BRV1 magic on an encrypted launch can indicate tampering or a wrong source location.

### Safe remediation

1. Run an operator containing the attribution fix. On reconciliation it repairs completed backups from their owned Jobs and emits `EncryptionAttributionCorrected` once per correction. Profile edits affect newly created Jobs.
2. Confirm the corrected status, then retry restore or verification. Keep the original passphrase Secret for backups whose Jobs actually encrypted them.
3. If status and Job already agree, investigate storage identity and artifact integrity. Do not enable plaintext fallback to hide an unexplained mismatch.

---

## 12. Backup or restore reports Access denied with valid credentials

### Symptoms

- A backup or restore Job reports MySQL `Access denied` while the operator connects successfully.
- The password includes surrounding spaces, tabs, or line endings, often from a Secret created with `--from-file`.

### Diagnostic steps

1. Confirm the Job mounts the intended derived MySQL credential Secret and uses the expected backup scripts ConfigMap. Check the group's credential references without decoding or collecting password contents.
2. Inspect the `dump.py` or `restore.py` code in that ConfigMap. Fixed scripts use `_read_mysql_cred_file` to read bytes and decode UTF-8 without stripping or newline translation. Older scripts call the whitespace-normalizing `_read_cred_file` for MySQL credentials. The Go credential producer already preserves those contents.
3. Check file presence and readability without printing values. A readable empty password file intentionally overrides the legacy environment password. A readable empty username fails validation. Missing or unreadable files can use the legacy environment fallback.

### Safe remediation

1. Upgrade to an operator containing the reader fix and confirm it has refreshed the shared scripts ConfigMap before retrying the Job. Do not trim or rotate valid credentials to compensate for the old reader.
2. Retry a failed backup with `kubectl bloodraven backup <group> -n <ns>`. For a failed restore, follow the relevant restore runbook and its data handling precautions before retrying.
3. If authentication still fails with the corrected scripts, investigate the selected MySQL user, host grants, and Secret references. Preserve intended whitespace; AWS configuration normalization is separate from MySQL credentials.

---

## 13. Succeeded backup cannot be found at its recorded location

### Symptoms

- Restore or verification cannot load a dump from a Succeeded MysqlBackup.
- An older backup's `status.artifactStorage.location` contains spaces where the storage prefix used underscores, or recorded binlog names and GTID tags lost underscores.
- Cleanup reports an artifact absent while the original objects remain in storage.

### Diagnostic steps

1. Compare the backup's recorded location with the producing Job's main-container `BLOODRAVEN_OUTPUT_URL` and `BLOODRAVEN_STORAGE_TYPE`. Use `mysqlsh` for plaintext Jobs and `backup-encrypt-upload` for encrypted Jobs; the encrypted dump init container points at temporary staging, not the stored artifact. Do not consult today's mutable profile to reconstruct an older destination.
2. Account for the S3 display convention: plaintext Jobs record a bucket-relative key; encrypted Jobs record `s3://<BLOODRAVEN_S3_BUCKET>/<output-prefix>/`. PVC Jobs record the original absolute output path. Current Jobs write to `<prefix>/ns_<namespace>/<name>`; a backup launched by an operator from before the namespace directory recorded `<prefix>/<name>` and stays there. Both are valid: read the recorded one, never move a backup between the two or rebuild its path from its name.
3. Inspect the completion log format. `v=2` percent-encodes token values and preserves underscores, percent signs, and whitespace. Unversioned logs used the same underscore for both original spaces and literal underscores, so the original value cannot be recovered from that log alone. Legacy tagged GTID and binlog metadata may also be damaged in already-stored status.

### Safe remediation

1. Upgrade to an operator and dump scripts containing the versioned codec for future completions. Older encrypted operator images can still finish with legacy lines; the fixed parser preserves their literal identity fields but cannot infer originally encoded spaces.
2. Establish the actual artifact using the original Job inputs and storage inspection. If those are unavailable, take a replacement backup. Keep old artifacts until their identity is verified; do not release cleanup finalizers based on a guessed path.
3. Do not globally substitute spaces and underscores in persisted status or infer original GTID tags. Future correct parsing does not reconstruct metadata already corrupted by an older controller.

---

## 14. Backup completed with incomplete metadata

### Symptoms

- `BackupMetadataIncomplete` Event or `MetadataComplete=False` on a MysqlBackup.
- A Succeeded backup has a location but missing size, GTID, or binlog observations.
- An older Succeeded record has an empty or underscore-damaged location.

### Diagnostic steps

1. Run `triage.sh` or collect `support-bundle.sh`. Their backup projections include phase, producing Job, location and metadata condition; Job projections include the owner UID and main-container storage/output fields. They do not collect credential or passphrase contents.
2. Inspect `MetadataComplete`: `SentinelUnavailable` means a pod-list, missing completed Pod, log-stream, scanner, or bounded-read failure; `SentinelMissing` means readable logs lacked a usable completion sentinel. Check access to the completed Pod's main-container logs and API/kubelet availability. `LocationMismatch` means the Job destination was used instead of a different sentinel value.
3. Compare `status.artifactStorage.location` with the owned Job's effective main-container output using playbook 13's S3/PVC conventions. Kubernetes expands `$(NAME)` from earlier known environment values and reduces `$$` once; a raw env template may differ from the producer's path. Runtime Secret/ConfigMap, downward-API and service values unavailable from the Job cannot be inferred; a valid producer-reported location is retained instead. A legacy record without `MetadataComplete` keeps its producer-reported path, even if it contains literal `$(NAME)`. Only a recorded Job fallback permits raw-template repair. Consumer Jobs double literal dollars in their env values, so apply one kubelet expansion before comparing their paths with status. Do not collect those Secrets or use encrypted staging paths or a changed profile to guess a destination.
4. `DestinationUnavailable` leaves `Ready=False`. On first completion it returns a reconcile error; on an already-Succeeded record it records a terminal repair outcome without error so retention can continue. Successful metadata repair preserves a True Ready condition; cleanup-only location recovery does not make a Running or Failed backup ready. Deletion of an unrecoverable record emits `ArtifactCleanupSkipped` naming the Job and releases the finalizer; inspect storage separately for any unlocated artifact.
5. `status.dump.inventory: Unknown` follows the same log outage and is upgraded by the same retry; its `inventoryMessage` names the cause. A message saying the Job could not establish the dump's schema list (a store read problem, a read that had not finished when the stamp was finished, or metadata the Job could not tie to its own attempt) or that the log holds no inventory line leaves the backup usable; the backup's coverage of a schema is then unknown, so take a new backup if coverage must be proven.
6. Deferred positive size observations can refresh the last-size gauge when the repaired backup is not older than the latest observed success. They do not repeat terminal counters, completion timestamps or Events, and older repairs do not replace newer sizes.

### Safe remediation

1. Restore pod-log reachability while the operator retries every 15 seconds for up to ten minutes from completion. The recovery state is persisted, so restarting the operator does not lose the retry. An empty GTID or zero size in a collected sentinel is valid and does not trigger repeated collection.
2. If logs are gone permanently, use the recorded Job-derived location for restore or verification. Optional observations can remain absent; the backup's successful phase still reflects its completed Job and known artifact destination. Repeated repairs do not repeat terminal counters or completion Events.
3. For historical missing or underscore-damaged locations, reconcile with the fixed operator while the original owned Job is retained. The operator verifies the original destination and repairs the record, including before deletion. If that Job is gone, establish the artifact through approved storage inspection or take a replacement backup. Never invent location substitutions or remove a cleanup finalizer based on a guessed path.

---

## 15. Scheduled backup fails without the expected retry

### Symptoms

- A scheduled MysqlBackup failed with configured retry attempts remaining, but no successor appears.
- A retry's `status.attempt` is temporarily zero or lower than its launch attempt after a failed status patch.
- `BackupRetryConflict` warns that an existing retry backup has different lineage.

### Diagnostic steps

1. Check `spec.backup.retry.maxAttempts`, the failed run's completion time, and `status.backupSchedules[].nextRetryTime`. Backoff doubles per attempt up to the configured cap; ad-hoc backups do not participate.
2. Use the backup projections in `triage.sh` or `support-bundle.sh`. Match the failed run's UID to a successor's `bloodraven.shipstream.io/backup-retry-of` label. The root name/UID annotations identify the original scheduled run, and `bloodraven.shipstream.io/backup-attempt` is durable launch metadata. A retained higher attempt from another run does not prove that this run has a successor.
3. Compare status and launch attempts. Retry limits use the greater value; a lost status patch does not reset a chain to attempt 1. The backup reconciler restores status from the annotation before launch or terminal observation.
4. New names use `backup-retry-<predecessor UID hash>-r<N>`. Repeated reconciles and stale lists reuse that name and verify predecessor, root, attempt, schedule, group and profile. `BackupRetryConflict` means a name collision or altered metadata; inspect those public fields without changing credential Secrets. `status.backupSchedules[].retryConflict` names the blocking object. The operator emits the warning and log when that persisted marker changes, clears it when the conflict is no longer observed, and warns again if a resolved conflict recurs. Reconciles and operator restarts do not repeat an unchanged conflict warning. Only that retry is skipped; other schedules and group status rollups continue. An AlreadyExists/cache-NotFound race requests a five-second wake-up instead of group-wide error backoff; genuine API read failures still propagate.

### Safe remediation

1. If running an affected older operator, upgrade to the per-run lineage fix. Do not delete successful or failed history to make retries work; each new run receives its own chain.
2. If backoff is pending, allow the scheduled wake-up. If a legitimate successor exists, investigate that backup's own phase and Job instead of forcing another retry of its predecessor.
3. For a conflicting identity, establish the source of the conflicting object or metadata edit before acting. Do not rewrite lineage annotations or attempt counters to bypass `maxAttempts`. If an immediate backup is needed, use `kubectl bloodraven backup <group> -n <ns>` for an explicit new run.

---

## 16. Verification source does not match the expected backup

### Symptoms

- A newer successful backup appears while a verification is still running.
- `BackupNotAvailable` after a selected source was deleted or recreated before Job launch.
- `BackupIdentityMismatch` on a running legacy verification, or disagreement between status and the Job's source.

### Diagnostic steps

1. Collect the verification name, phase, Job name and `status.backupRef` name/UID/location/storage type. The triage and support-bundle projections include these public fields. Compare the selected UID rather than relying on a reused backup name or today's latest successful backup.
2. Inspect the producing Job's pod-template `bloodraven.shipstream.io/verification-backup` JSON annotation. New Jobs pin the same tuple in immutable Job spec; the operator checks it against the source env and restores missing or drifted status from it. Existing Jobs are observed without re-fetching the source CR or current profile/derived credentials.
3. For plaintext, compare the main container's `BLOODRAVEN_INPUT_URL` with the pinned location using the normal S3/PVC trailing-slash convention. For encrypted sources, inspect `decrypt-download` storage, bucket and `BLOODRAVEN_SOURCE_PREFIX`; its target and the main input are temporary decrypted paths. Do not collect passphrases, Secrets or arbitrary env.
4. A legacy Job without the snapshot can continue only with a complete status reference matching its source inputs. If the status claims a different location, or its identity is incomplete, the fixed operator fails it with `BackupIdentityMismatch` instead of certifying another backup. Historical terminal records produced by an older operator still require comparison with retained Job evidence.

### Safe remediation

1. For a running Job whose original source is still recorded, allow it to finish. Newer backups or edits to `spec.backupRef` do not change its execution identity. Create another verification to test the newer backup.
2. If the pinned source disappeared or its UID changed before launch, create a new verification for the intended source. The operator does not silently re-pin the old run, even when its spec requested latest selection.
3. For identity mismatch, preserve the recorded reference and Job inputs for investigation, then start a new verification with an explicit intended source. Do not patch the audit record to make a different backup appear verified. Pinning identifies the source but does not hold stored artifacts against retention or external deletion.

## 17. Restore Job failed on `Read-only file system` / `load-progress`

Restore Jobs mount the dump read-only: source PVCs at `/restore` or `/backups`, and decrypted encrypted backups at `/restore-decrypted`. Operators built before load-progress tracking was disabled for restores let mysqlsh try to write `load-progress.<uuid>.json` next to the dump. Every PVC-sourced or encrypted restore then failed.

### Symptoms
- Restore Job logs show `BLOODRAVEN_LOAD_FAILED` mentioning `load-progress` and `Read-only file system` (EROFS).
- For an in-place restore, the Job logs `BLOODRAVEN_DROP_SCHEMA` / `BLOODRAVEN_DROP_ALL_USER_SCHEMAS_DONE` before the load failure, so the target schemas are already gone. `status.restoreInPlace.phase` is `Failed`.

### Diagnostic steps
1. Confirm the Job's main container disables progress tracking. On a fixed operator the variable is present with an empty value:
   ```bash
   kubectl get job -n <ns> <restore-job> -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="BLOODRAVEN_LOAD_PROGRESS_FILE")]}'
   ```
   No output means the Job was built by an older operator.
2. For in-place, list what survived on the primary: `SHOW DATABASES`.

### Safe remediation
1. Upgrade the operator. Load-progress tracking is not a `loadOptions` setting, so no spec change helps.
2. Bootstrap: delete the failed restore Job; the reconciler rebuilds it. Restore Jobs no longer resume a partial load. If the failed Job's log shows `BLOODRAVEN_LOAD_START`, empty the target first (delete the new group's MySQL pods and PVCs together, `kubectl delete pvc,pod -l app.kubernetes.io/instance=<group>,app.kubernetes.io/name=mysql -n <ns>`, and wait until the re-created claims are `Bound` and the pods `Running`; or `./playground/reset-mysql.sh`), or the reload stops on objects the first attempt created. With encryption at rest, delete and recreate the group instead of emptying it (site docs: Backup and restore, "A failed bootstrap restore with encryption at rest").
3. In-place: bump `spec.restoreInPlace.confirm` to a newer RFC 3339 timestamp to re-run the restore. It drops and reloads the same scope, which is what is needed when the earlier attempt dropped the schemas and never loaded them.

## 18. Bootstrap PITR restore fails with duplicate-key or missing-row errors

A PITR replay pipes archived binlogs, with their original GTIDs, into the new primary. The archive includes transactions the dump already contains. MySQL skips them only when the dump's GTID set is in the target's `gtid_purged`. The operator loads bootstrap PITR restores with `updateGtidSet: "replace"` and `skipBinlog: true` to install that set. Operators built before that change did not, so replay re-executed pre-dump transactions.

### Symptoms
- Restore Job logs `BLOODRAVEN_LOAD_COMPLETE`, then `BLOODRAVEN_PITR_FAILED` with MySQL error 1062 (duplicate entry), 1032 (row not found), 1050 (table exists) or 1396 (user exists).
- `status.restore.phase` is `Failed` with reason `PITRReplayFailed`.

### Diagnostic steps
1. Check the Job's load options:
   ```bash
   kubectl get job -n <ns> <restore-job> -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="BLOODRAVEN_LOAD_OPTIONS")].value}'
   ```
   A fixed operator shows `"updateGtidSet":"replace"` and `"skipBinlog":true` when `initFromBackup.pointInTime` is set.
2. On the target, compare `SELECT @@GLOBAL.gtid_purged` with the dump's `gtidExecuted` (`@.json` in the backup, or `status.gtidExecuted` on the MysqlBackup). After a fixed load they match.

### Safe remediation
1. Upgrade the operator.
2. The target was fresh, so nothing outside it was changed. Reset it and run the restore again:
   - Playground: `./playground/reset-mysql.sh`.
   - Production: scale the new group's MySQL Deployments to 0 (or delete their pods), then delete their PVCs, or recreate the group. With encryption at rest, only recreate the group (site docs: Backup and restore, "A failed bootstrap restore with encryption at rest").
   - Delete the failed restore Job (`kubectl delete job -n <ns> <restore-job>`). While it exists the reconciler keeps reporting `Failed` instead of rebuilding it.
3. Error 1146 or 1049 during replay rather than 1062/1032 means the replay touched a schema the dump or load left out (`dumpSchemas`, `loadOptions.includeSchemas`/`excludeSchemas`). Restore from an instance dump, without load-time schema filters.
4. Do not work around it with `pointInTime.excludeGtids` set to the dump's GTID set. That skips the in-dump transactions but leaves `gtid_purged` without the dump's history.

## 19. In-place point-in-time recovery, or an earlier one stopped at the backup

In-place PITR cannot work against a live primary. The replay keeps the archived transactions' original GTIDs, and the primary has already executed every one of them, so MySQL skips them all. `spec.restoreInPlace` has no `pointInTime` field (removed in v1.7.0; the API server prunes it from a manifest). Operators before v1.7.0 accepted it: the earliest ran the replay anyway, logged `BLOODRAVEN_PITR_COMPLETE` and reported `Succeeded` with the data left at the backup, and later ones rejected it in Preflight (`RestoreInPlaceRejected`).

### Symptoms
- A manifest with `restoreInPlace.pointInTime` restores to the backup: the field was pruned, so the restore is a plain in-place restore.
- Or, after an older operator ran in-place PITR: rows written between the backup and `stopTime` are missing, although the restore reported success.

### Diagnostic steps
1. For a past run, compare the expected post-backup rows with what the primary holds. An older operator's `status.restoreInPlace.pitrReplayedBinlogCount > 0` does not mean anything was applied (the field is gone in v1.7.0).

### Safe remediation
1. Remove `pointInTime` from the `restoreInPlace` manifest so it says what runs.
2. To reach a point in time, restore into a new failover group with `spec.initFromBackup.pointInTime` (fresh target, so the dump's GTID set is installed and the replay applies). Then move the data or traffic across. For a single tenant schema, dump it from the recovered group with `mysqlsh util.dumpSchemas` and run a per-schema in-place restore from that dump.
3. Do not try to force replay on the live primary with `RESET BINARY LOGS AND GTIDS` or `mysqlbinlog --skip-gtids`. The first destroys unarchived binlogs and archive continuity. The second re-applies in-dump and cross-site duplicate transactions.

## 20. Peers not yet recloned after a full-instance in-place restore

A full-instance in-place restore replaces the primary's data. The other sites still have the old data until each is recloned from the restored primary. The operator tracks them in `status.restoreReclones`. The queue is `Armed` while the restore runs and `Draining` after it succeeds. It is `Held` when a later restore that replaced it ran on the primary and failed: nothing is cloned from that primary. The operator reclones the sites one at a time through the `reclone-site` annotation and removes each one only after its clone succeeds. `status.restoreInPlace.phase: Succeeded` does not mean the peers are done.

### Symptoms
- `status.restoreReclones.pending` is non-empty long after the restore succeeded.
- `RestoreRecloneFailed` events, or `status.restoreReclones.failures` lists a site.
- `status.restoreReclones.phase: Held` and a `RestoreReclonesHeld` event: a full-instance restore ran its Job on the primary, failed, and changed the primary. Every pending site keeps its replication receiver stopped and the data it had before the restore; nothing is cloned or replicated into it. A reclone annotation for a held (or `Armed`) site is refused with `RecloneRejected` and removed.
- Every queued site shows `Replica_IO_Running: No` (or `performance_schema.replication_connection_status.SERVICE_STATE = OFF`), `sourceConvergenceReason: RestorePeerHold`, `Degraded=RestoreReclonePending`, and `bloodraven_replication_running{thread="io"}=0`. This is by design: the restore stopped the receivers before its Job dropped anything, and only each site's reclone restarts replication.
- A full-instance restore waits in Preflight with `waiting for the running clone of <site> to finish before restoring`: a clone was running when the restore was accepted. It proceeds once the clone ends.
- `PromotionRefusedReclonePending` events, or `Degraded=NoPrimary` with a `pending post-restore reclone` message after the primary failed.
- Readers return old data from a site that is still queued. A queued site is labelled `bloodraven.shipstream.io/healthy=false`, which takes it out of the `-replica` Service and a `ReadOnly` site's Service; the per-site Service of a `PrimaryCandidate` or `DisasterRecovery` site does not select on it, so check for clients that connect there directly.

### Diagnostic steps
1. Queue state:
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{.status.restoreReclones}' | jq .
   kubectl get mfg <group> -n <ns> -o jsonpath='{.metadata.annotations.bloodraven\.shipstream\.io/reclone-site}'
   ```
   `requested` is the site whose clone is running, and the annotation should name it. If the annotation names a different site, someone else's reclone request is pending. The queue waits for it and never overwrites it.
2. Clone progress and failures: the `Bootstrapping` condition (`True` while a clone runs; `False/NotBootstrapping` after a success, `False/BootstrapFailed` after a failure, which also sets `Degraded=True/BootstrapFailed`), and operator logs `msg="starting bootstrap" source="reclone"`, `bootstrap failed`, `bootstrap completed successfully`. A clone is done only when `Bootstrapping` is `False/NotBootstrapping` with a `lastTransitionTime` after it started and the site's `replication` is `Healthy` or `Lagging`.
3. Events: `kubectl get events -n <ns> --field-selector involvedObject.name=<group> | grep -E 'RestoreReclone|PromotionRefusedReclonePending|RecloneRequested'`.

### Safe remediation
1. A failing clone: fix the cause (donor reachability, the clone plugin, recipient disk space, a sealed keyring) and let the queue retry. Do not set your own reclone annotation for a queued site. The queue would wait for it, and a clone it did not request does not remove the site.
2. The primary failed while only queued sites remain: prefer bringing the primary back; the queue then resumes. Promoting a queued site means serving its pre-restore data:
   - With the primary up there is no in-place promotion: a queued site's receiver is stopped, so it cannot catch up and a planned failover to it is refused (`TargetUnhealthy`).
   - **Break-glass, unsupported** (requires status RBAC; releases every queued site without validation and restarts their replication from the current primary): with the primary permanently down and no damage record or durable restore marker present, clear the queue:
     <!-- bloodraven:break-glass-status-write:start -->
     ```bash
     kubectl patch mfg <group> -n <ns> --subresource=status --type=json \
       -p '[{"op":"remove","path":"/status/restoreReclones"}]'
     ```
     <!-- bloodraven:break-glass-status-write:end -->
     Automatic failover then proceeds. Then reclone the remaining sites by hand from whichever primary you keep.
3. `RestoreReclonesDiscarded` after a failed restore means the restore left the primary unchanged: it never created its Job, or the primary's `gtid_executed` still equals `status.restoreReclones.fencedGtidExecuted` (for example the Job failed before its `DROP`). The peers resume replicating and are eligible for promotion again. If the failed restore had replaced an earlier restore's queue, a `RestoreReclonesRestored` event means that queue is draining again. If the event says the primary is unchanged but the Job ran, check the primary: a load without binlogging into a primary that had no user schemas changes data without GTIDs.
4. A `Held` queue protects the pre-restore copies. While `status.restoreDamage`
   exists, keep their receivers stopped and keep the primary fenced. Use a
   new full-instance repair, or explicitly accept the inspected primary
   dataset through playbook 22 before draining the queue. If the primary is
   permanently lost, take a backup from an eligible held peer with
   `MysqlBackup.spec.sourceSite` and restore it into a new group using
   `initFromBackup`. Keep the original group fenced.

## 21. In-place restore stays fenced after `spec.restoreInPlace` was removed, or ends "cancelled"

Once a restore is accepted, `status.restoreInPlace` drives it, not the spec. Removing the field never interrupts a running restore Job. The `-primary` Service fence, the topology freeze (no failover or reclone), and the planned-failover, deployment and `MysqlDatabase` guards stay up until that Job finishes. A run removed before its Job existed is cancelled.

### Symptoms
- `spec.restoreInPlace` is gone, but `status.restoreInPlace.phase` is still `Restoring` and the message reads `spec.restoreInPlace was removed; holding the fence until restore Job ... finishes`. There is a `RestoreInPlaceSpecRemoved` event.
- Or `phase: Failed` with `cancelled: spec.restoreInPlace was removed ...` (`RestoreInPlaceCanceled`): nothing was restored, and the confirm is not used, so applying the request again runs it. `cancelled: spec.restoreInPlace.confirm changed from <a> to <b>, which does not advance past it` is a cancel by moving `confirm` back: the run's confirm is used (`confirmTokenUsed`), so neither value starts anything until a newer `confirm` is set.
- Or `phase: Failed` with `RestoreInPlaceJobLost`: the run's Job vanished before its outcome was seen. `confirmTokenUsed` is that run's confirm, because its Job may have run. This also applies when `jobName` is empty but `jobCreating: true`: the operator had started creating the Job when its status write or the process was lost.

### Diagnostic steps
1. `kubectl get mfg <group> -n <ns> -o jsonpath='{.status.restoreInPlace}' | jq .` for the phase, `jobName`, `scope`, `confirmTokenUsed` and, while a run is in flight, `runConfirm` (that run's confirm).
2. `kubectl get job -n <ns> <jobName>` and its pod logs (`BLOODRAVEN_DROP_*`, `BLOODRAVEN_LOAD_*` sentinels) show how far the restore got.

### Safe remediation
1. A held fence clears by itself when the Job finishes; the run then completes as `Succeeded` or `Failed`. Do not delete the Job to "unstick" it: that kills the loader mid-DROP or mid-load and leaves a partially restored primary.
2. After `RestoreInPlaceJobLost`, verify the primary's data (the restore may have partly run) before relying on it. Then re-run the restore with a newer `confirm`, or restore from backup.
3. Do not edit `status.restoreInPlace` to clear it. `confirmTokenUsed` is what stops an old manifest from re-running a restore that already ran.

## 22. Full-instance restore stuck in Fencing, or applications locked out after a restore (`offline_mode`)

A full-instance in-place restore fences the primary with `SET GLOBAL offline_mode = ON`. MySQL then disconnects and refuses every session without `CONNECTION_ADMIN`/`SUPER`, with error 3032 `ER_SERVER_OFFLINE_MODE`. The fence is recorded in `status.restoreOfflineFence` (`site`, `confirmToken`, `runID`, `priorOfflineMode`, `sessionsEvicted`). The restore Job starts only after no client session from before the fence remains. The operator also disables the event scheduler and drains active event workers. It restores the prior values when the run ends and no damage record holds the fence.

If `status.restoreDamage` exists, keep the primary offline and the peer receivers stopped. A full-instance repair with a newer `confirm` can use a backup explicitly taken from a held peer. To accept the existing dataset, verify it, confirm the loader has stopped, and annotate the group with `bloodraven.shipstream.io/restore-accept-damaged=<originRunID>` after the run is terminal. Confirm shutdown or external fencing before removing a loader pod from a lost node. Wait for the operator to verify peer stops and release the fence.

### Symptoms
- `Failed` with `restoreInPlace rejected: the operator MySQL account lacks <privileges>` (any of `CONNECTION_ADMIN`, `SYSTEM_VARIABLES_ADMIN`, `PROCESS`, `REPLICATION_SLAVE_ADMIN`): preflight refused the restore (nothing fenced, confirm not consumed).
- Stuck in `Fencing` with a message such as `waiting to read offline_mode`, `waiting to apply the offline_mode fence`, or `offline_mode is ON on <site>; waiting for N application session(s) to disconnect`.
- After the restore, applications get `ERROR 3032 ... offline mode`, with `RestoreOfflineFenceReleaseFailed` events and `status.restoreOfflineFence` still set.
- During the restore every peer's replication receiver is stopped (`RestorePeerReplicationStopped`), whatever the replication account, and non-admin monitoring of the primary has gaps. Both are expected.
- Stuck in `Fencing` with `waiting to stop replication on peer <site>: ...` (unreachable peer, refused `STOP REPLICA IO_THREAD`), `receiving the primary's last transactions` (a running receiver catching up, at most 30 s), or `waiting for the running ordered update / planned failover / clone`. After two minutes the run ends `Failed` with `RestoreInPlacePeerStopFailed`: nothing was restored, the confirm is consumed, and `offline_mode` is released.
- Stuck in `Preflight` with `waiting for peer <site> to be reachable: ...`: a peer is unreachable. Nothing is fenced yet. `Failed` with `... lacks REPLICATION_SLAVE_ADMIN on <peer>` rejects the restore without consuming the confirm.
- A new `confirm` does not start a new run while `status.restoreReclones` is still `Armed` from the previous restore: the previous queue is settled first (up to ten minutes while that restore's Job pods are still running), with a `RestoreInPlaceDeferredPreviousQueue` event. `status.restoreInPlace` keeps showing the previous run meanwhile, and `offline_mode` stays enforced on the primary (re-asserted after a `mysqld` restart) until the settlement finishes.
- `waiting for the planned failover to finish` in Preflight: a planned failover already in flight (one that owns the sites, is `Publishing`, or holds a provisional claim) is still driven to completion; the restore starts afterwards. A `Deferred` planned failover, or an `Admitting` one without a claim, does not block it and stays waiting while the restore runs.
- `waiting for a concurrent operation to finish (<reason>)` or `waiting for the automation hold of planned failover <runID> to be acknowledged (bloodraven.shipstream.io/acknowledge-planned-failover-hold=<runID>)` in Preflight: the deployment admission reservation is refused (a planned-failover claim or hold, an ordered update, a topology change not yet persisted). The restore waits instead of failing; a hold needs the acknowledgement ([playbook 38](#38-automation-held-after-a-planned-failover-automaticfailoverheld)).
- Stuck in `Preflight` or `Fencing` with `waiting for the clone admission of <site> to finish` or `waiting for the running clone of <site> to finish`: a clone was starting or running when the restore began. It finishes (or is refused with `BootstrapRefusedRestoreHold`) first.
- `status.restoreInPlace` is `Failed` but `offline_mode` stays ON and `status.restoreReclones` stays `Armed`: a pod of the failed restore's Job has not terminated (check `kubectl get pods -l batch.kubernetes.io/job-name=<job>`), or the primary is briefly unreadable. The operator waits up to ten minutes (two for an unreadable primary) before holding the peers, because the pod could still drop schemas. Do not lift `offline_mode` by hand meanwhile; delete a stuck pod only once you know it is not mid-restore.
- A `RestoreOfflineFenceSessionsKept` Warning: the operator account lacks `SYSTEM_USER` and left the named accounts' sessions connected.
- A `RestoreSettingsNotRestored` Warning when the fence is released: `local_infile` may still differ from `mysqlConf` and the redo log still have the restore's larger size. Neither risks data and applications are let in. Run the statements in the message on the primary; the operator log has the error.

### Diagnostic steps
1. `kubectl get mfg <group> -n <ns> -o jsonpath='{.status.restoreOfflineFence}{"\n"}{.status.restoreInPlace.phase} {.status.restoreInPlace.message}'`
2. On the primary: `SELECT @@GLOBAL.offline_mode;` and `SELECT ID, USER, HOST, COMMAND, TIME FROM information_schema.PROCESSLIST;`. Sessions that keep coming back belong to accounts with `CONNECTION_ADMIN`/`SUPER`; they are not fenced and do not block the wait. A session that will not die (still `Query` after KILL) does block it.
3. Operator account privileges: `SHOW GRANTS FOR '<operator-user>'@'%';` must include `ALL PRIVILEGES ON *.*`, or `CONNECTION_ADMIN`, `SYSTEM_VARIABLES_ADMIN`, `PROCESS` and `REPLICATION_SLAVE_ADMIN` (`SUPER` stands in for all but `PROCESS`).

### Safe remediation
1. Missing privilege: grant the ones the message names, e.g. `GRANT CONNECTION_ADMIN, SYSTEM_VARIABLES_ADMIN, PROCESS, REPLICATION_SLAVE_ADMIN ON *.* TO '<operator-user>'@'%';` (the restore also needs DDL and DML). The operator re-checks about once a minute with the same `confirm`; nothing else is needed.
2. Fencing waits on a stuck session: find it in the processlist and `KILL <id>`. Do not lift `offline_mode` while the restore is in `Fencing`, `Restoring` or `Resuming`; the operator re-asserts it every poll anyway.
3. Locked out after a terminal restore with no `status.restoreDamage` because the release keeps failing: fix operator reachability to the primary. If applications must come back now, run `SET GLOBAL offline_mode = OFF;` on the primary. If `priorOfflineMode` was `true`, the primary was already in offline mode before the restore; leave it ON. The operator clears the record once its release succeeds.
4. Applications running as accounts with `CONNECTION_ADMIN`/`SUPER` are not fenced at all. Remove those privileges from application accounts.
5. Before downgrading, resolve the damage with a repair or explicit acceptance and verify that the operator released the database fence. If the primary is permanently lost, keep the old group fenced and restore a backup from an eligible held peer into a new group with `initFromBackup`.
6. Fencing waits on a peer, or the run ended `RestoreInPlacePeerStopFailed`: restore the operator's connectivity to the peer (or its `REPLICATION_SLAVE_ADMIN` grant), then bump `spec.restoreInPlace.confirm`. A site cannot be removed from `spec.sites`: admission refuses the edit, and dropping a site means replacing the group (site docs "Replacing a site"). Do not stop the peer's replication by hand to get past the check and then start it again: while a full-instance restore runs or its queue is `Armed`/`Held`, a running receiver pulls the restore's `DROP` statements. Do not downgrade the operator while `status.restoreReclones` is `Armed` or `Held`: an older operator restarts the held receivers.

## 23. Ordered update stalls on the active site (`maintenance handoff aborted`)

With `updateStrategy.type: OrderedUpdate`, the operator rolls drifted followers first. It then hands the primary role to a healthy standby, and only after that rolls the old active site. The handoff promotes the standby only once its `GTID_EXECUTED` contains everything the fenced active site committed. If that cannot be proven, the handoff aborts. Nothing is lost when it aborts, but the active site keeps its old spec until a later attempt succeeds.

### Symptoms
- Operator log: WARN `maintenance handoff refused; source not fenced` (refused before any write pause, usually a lagging standby) or `maintenance handoff aborted; source unfenced` (aborted after the fence), followed by `ordered update failed`, repeating on later reconciles. The active site's Deployment hash stays stale.
- Or ERROR `maintenance handoff: rollback failed: source may be left read-only`: the abort could not give the active site its writes back.
- Or, after a successful handoff, ERROR `ordered update: old active has transactions the new primary lacks; not repointing it`, or an `ordered update failed` error containing `before repointing`. The new primary is serving; the old active is fenced (`super_read_only=ON`, unless the error is `fence old active ... before repointing`) and is not replicating.

### Diagnostic steps
1. Read the reason from the `error` field:
   - `did not reach the source GTID set before fencing` (on the `refused` line): the standby is lagging; no write pause happened.
   - `did not reach the fenced source GTID set ... N transactions missing`: the standby is still behind after the 30s fenced budget.
   - `active primary became unreachable during ordered update`: the active site stopped answering. Emergency failover takes over; see the failover runbooks.
   - `no longer contains the fenced source set` (after `STOP REPLICA` or `RESET REPLICA ALL`): the standby's server lost history after the catch-up proof, for example a replaced pod. Treat it as a suspect replica and compare its data before anything else.
   - `transactions the source lacks` (on WARN `maintenance handoff refused; candidate has transactions the source lacks`, or in an `aborted` error after `STOP REPLICA` / `RESET REPLICA ALL`): the standby is divergent. Never promote it to get the update through: use playbook 33.
   - `is divergent (N transactions the primary lacks); reclone or reconcile before the active site can be updated` (on `ordered update failed`, or WARN `ordered update: active-site update stalled; standby is divergent`): the operator has recorded the divergence and does not pick the standby. Playbook 33.
   - `is not Ready` or `did not become Ready` (on `ordered update failed`, or WARN `ordered update: stalled; site pod not Ready`): a pod, not MySQL, holds the update. Playbook 34.
   - `candidate SQL thread error`: the applier stopped.
   - `unparseable GTID set`, or a read error.
2. Compare the sets. The standby's set should contain the active site's:
   ```bash
   kubectl exec -n <ns> <active-pod> -c mysql -- mysql -N -e "SELECT @@GLOBAL.gtid_executed"
   kubectl exec -n <ns> <standby-pod> -c mysql -- mysql -N -e "SHOW REPLICA STATUS\G" | grep -E 'Running|Seconds_Behind|Last_.*Error|Gtid_Set'
   ```
   `scripts/gtid-audit.sh -n <ns> <group>` prints every site's set in one pass.
3. After a rollback failure, check the active site: `SELECT @@GLOBAL.super_read_only, @@GLOBAL.read_only`.

### Safe remediation
1. Lagging standby: let it catch up. Reduce the write load or fix the receiver's network path. The handoff retries on its own, and nothing needs to be run.
2. Applier error: treat it as a broken replica (playbook 2). Do not skip transactions to make the handoff pass.
3. Rollback failed and the active site is read-only, and no other site is writable: clear the fence on the active site only (`SET GLOBAL read_only = OFF;`, which also clears `super_read_only`). Before you do, confirm that the standby is still read-only and still replicating from the active site.
4. Standby left without replication after the abort (WARN `failed to restore candidate replication channel after abort` or `failed to restart replication on candidate after abort`; `SHOW REPLICA STATUS` empty or threads stopped). Nothing re-points it automatically.
   - Confirm the standby is read-only.
   - Confirm its `@@GLOBAL.gtid_executed` is a subset of the active site's: `SELECT GTID_SUBSET('<standby set>', '<active set>')` on the active site returns 1.
   - If it is, run on the standby: `CHANGE REPLICATION SOURCE TO SOURCE_HOST='<active internal host>', SOURCE_USER='<repl user>', SOURCE_PASSWORD='<repl password>', SOURCE_AUTO_POSITION=1; START REPLICA;`. Add `SOURCE_SSL=1, SOURCE_SSL_CA='/etc/mysql/tls/ca.crt'` when `spec.tls` is set, otherwise `GET_SOURCE_PUBLIC_KEY=1`.
   - If it is not a subset, the standby has errant transactions: reclone it (`kubectl bloodraven reclone <group> <site> -n <ns>`) instead, or see playbook 33.
5. Old active not repointed after the handoff (`not repointing it` or `before repointing`). Leave it fenced and do not run `CHANGE REPLICATION SOURCE` on it by hand. Old-primary recovery picks it up on a later poll:
   - If the fence failed or a set was only unreadable, recovery fences the site itself, compares the sets, and rejoins it as a replica when nothing is missing from the new primary. Until then a site whose fence failed has `read_only=ON` but may lack `super_read_only`: check `SELECT @@GLOBAL.super_read_only, @@GLOBAL.read_only` on it.
   - If it really holds transactions the new primary lacks, recovery reports them in `status.sites[].divergentGtid` (`divergenceDetectedBy=OldPrimaryRecovery`) and blocks: follow playbook 2 to extract or replay them before recloning the site.
   - If the old active came back on an empty datadir (a replaced or wiped PVC), its set holds only server-init transactions under a new `server_uuid`. The rollout still refuses and pages, but recovery treats the site as empty and leaves it to auto-clone: no `divergentGtid` appears. Confirm with `SELECT @@server_uuid, @@GLOBAL.gtid_executed` on it (no server UUID shared with the new primary; GTID tags are ignored, so `uuid:tag` and `uuid` count as shared. A site that shares a server UUID but holds transactions the primary lacks is blocked as divergent, not cloned) and let the clone run.

## 24. One group stopped updating (no running topology manager)

A healthy operator pod does not guarantee that every group has a live topology manager. The runner restarts a group's manager when its spec or connection material changes. If the restart fails, the group has no manager, and so no polling, no status writes and no failover, until the runner's 30s retry succeeds.

### Symptoms
- One group's `status.sites[]` and conditions stop changing while other groups keep updating.
- Losing the primary does not trigger failover.
- Operator log: ERROR `failed to start topology manager` for that `fg`, repeating every 30s.
- Warning Event `TopologyManagerStartFailed` on the group, carrying the same error. It is rate-limited (at once when a running manager was torn down, otherwise after one 30s retry, then at most every 5 minutes), so read the log for the latest attempt. A Normal `TopologyManagerStarted` Event marks a recovery the same operator process saw.
- These Events are history, not current state, in either direction. A group that recovered and broke again within 5 minutes can still show `TopologyManagerStarted` last. The operator forgets a failure episode when it restarts, so a group fixed after an operator restart never gets `TopologyManagerStarted` and can still show `TopologyManagerStartFailed` last. Before declaring the manager absent, confirm it from current evidence: the ERROR repeating every 30s in the last couple of minutes of operator log, and `status.sites[].lastSeenTime` no longer advancing.

### Diagnostic steps
1. Read the error:
   ```bash
   kubectl get events -n <ns> --field-selector involvedObject.name=<group>,reason=TopologyManagerStartFailed
   kubectl logs -n bloodraven deploy/bloodraven | grep -E 'failed to start topology manager|topology manager exited|connection material unreadable' | grep '<ns>/<group>'
   # Current state: a line every 30s here means no manager right now.
   kubectl logs -n bloodraven deploy/bloodraven --since=2m | grep 'failed to start topology manager' | grep '<ns>/<group>'
   kubectl get mysqlfailovergroup <group> -n <ns> -o jsonpath='{range .status.sites[*]}{.name}{" lastSeenTime="}{.lastSeenTime}{"\n"}{end}'
   ```
2. Typical causes:
   - The operator Secret is missing (`get operator secret ... not found`).
   - It has no `username` or `password` key, or the key is empty (`operator secret <ns>/<name> missing required key "username"`, `... has an empty value for key "password"`).
   - The `spec.tls.secretName` Secret is missing or its material does not load.
3. A WARN `connection material unreadable; keeping the running topology manager` is not this failure. The manager is still running on its existing connections while the Secret is being replaced.

### Safe remediation
1. Restore or fix the Secret named in the error. The next sync starts a fresh manager. You do not need to restart the operator.
2. Do not promote by hand while the group has no manager unless the primary is actually down. Once the manager is back, it re-evaluates topology on its first poll.

## 25. Encrypted PITR sidecar fails to init archive store

### Symptoms
- Sidecar logs repeat `failed to init archive store` with `permission denied` for the passphrase file.
- Current sidecar images keep running: the pod stays Ready and in its Services, HTTP and self-fencing work, and `/archiver/status` reports `enabled:true`, `storeReady:false`, `lastError: archive store init: ... permission denied`. The group shows `PITRArchiveReady=False` with reason `ArchiveStoreInitFailed` and one Warning `PITRArchiveNotReady` Event. Archival is stopped on that site.
- Sidecar images that predate that behaviour exit instead: the container crash-loops, HTTP probes fail, the pod is unready, and archival and sidecar fencing are unavailable. The operator then reports `SidecarUnreachable`.

### Cause
Older operators project `pitr-passphrase` as root-owned mode `0400`, but PITR sidecars default to UID 999 and MySQL pods have no fsGroup by default. Archive-store initialization cannot read the file. A current sidecar retries it with backoff (5 s doubling to 5 min) and keeps every other service running; an older sidecar exits before starting its HTTP server or fencing monitor.

### Diagnostic steps
1. Read the sidecar log (add `--previous` for an older, crash-looping image):
   ```bash
   kubectl logs -n <ns> <pod> -c sidecar --tail=100 | grep 'archive store'
   ```
2. Inspect the pod's Secret mode and security contexts without reading Secret contents:
   ```bash
   kubectl get pod -n <ns> <pod> -o jsonpath='{.spec.volumes[?(@.name=="pitr-passphrase")].secret.defaultMode}{"\n"}{.spec.securityContext}{"\n"}{.spec.containers[?(@.name=="sidecar")].securityContext}{"\n"}'
   ```
   JSON reports decimal modes: `256` is `0400`; `292` is `0444`. Without fsGroup, a non-root UID cannot read the root-owned `0400` projection. On a current sidecar `/archiver/status` names the cause in `lastError`; on an older one it is unavailable while the container crash-loops, so use logs.

### Safe remediation
Upgrade to the operator that projects the live sidecar passphrase as `0444`, matching PITR S3 credentials. Current operators mount the binding's key snapshot (`status.pitrArchiveBindings[].encryption.keySecretName`), not the profile's Secret, with `optional: true`: a missing snapshot leaves the pod running and the archiver failing closed, reported as `PITRArchiveBindingReady=False/KeyMaterialLost` (playbook 26). Its PITR render-version change triggers ordered updates for existing deployments. Verify the new pod's projection mode, readiness, and `/archiver/status` (`storeReady:true`) after the rollout, and that `PITRArchiveReady` returns to `True`. Backup and restore Job projections keep their separate fsGroup-based permissions. Preserve the existing passphrase; adding fsGroup to an existing MySQL PVC can trigger a recursive ownership change and is unnecessary for this fix.

## 26. PITR archive encryption binding refused or key material lost

Covers: encryption or key change refused, key mismatch, key material lost, deferred render, check Job stuck, binding limit, release.

### Background
`status.pitrArchiveBindings[]` holds, per archive destination the group writes (the active PITR profile) or reads (`initFromBackup.pointInTime`, PITR verifications, `archiveProfileName`), the accepted encryption identity: `id` (`pab-` + 16 hex), `destination`, `archiveID`, `source`, `encryption{mode, algorithm, keySecretName}`, `state`/`reason`, `check{jobName, jobUID}`. Read `encryption` only when `state` is `Bound`; otherwise it is the candidate under test. For `Passphrase`, `keySecretName` is an immutable operator-made **key snapshot** `mysql-<group>-pitr-key-<h10>` holding the trimmed passphrase. Sidecars (mounted `optional: true`), restore, verification and check Jobs mount the snapshot, never the user's Secret. Snapshots have no owner reference and are never pruned. Condition `PITRArchiveBindingReady` summarises the bindings; `PITRArchiveReady` still reports what the sidecars observe.

A binding becomes `Bound` only by proof: a sidecar reports `Verified` for the destination with the binding's mode and exact `keyRevision` (the snapshot name, or `plaintext`), or a one-shot `pitr-archive-check` Job verifies the descriptor. Once `Bound`, pods render the binding whatever the profile now says, so an edit never changes what a pod loads.

### Symptoms and meaning
| Condition reason / Event | Meaning |
|---|---|
| `False/KeyChangeRefused`, Warning `PITRArchiveKeyChangeRefused` | The live passphrase of a profile in archive use (in-place rotation, alias profile with other bytes, Secret renamed while PITR was off) differs from the accepted snapshot. Pods are unchanged; archiving continues under the accepted key. |
| `False/EncryptionChangeRefused`, Warning `PITRArchiveEncryptionChangeRefused` | Encryption added, removed or changed on a profile in archive use. The admission rule refuses only a direct edit of the active PITR profile's encryption with its storage fields unchanged as written, so this reaches reconcile through any path it cannot see: an edit made while PITR was disabled, then re-enabled; a switch of `pitr.profileName` to an alias profile (same destination, other encryption); an encryption change bundled with a spelling-only storage edit (`prefix: pitr` to `pitr/`, endpoint case or default port); or an edit of a read profile (`archiveProfileName`, a verification's profile) whose binding is `Bound`. The message names the profile. The render keeps the accepted identity. Remedy: revert that edit (for an alias, switch `pitr.profileName` back), or rotate with a new prefix. |
| `True` + Warning `PITRArchiveKeySourceRemoved` | The user's Secret or key is gone. Nothing changes: pods use the snapshot. Restore it before the next rotation procedure. |
| `False/KeyMismatch` (entry `Refused`) | Not yet Bound and the candidate key does not open the archive. For a first upgrade the message reads "recover the archive's original passphrase into Secret `<name>` key `<key>`". |
| `False/ArchiveForeign`, `ArchiveCopy`, `ArchiveLegacy`, `ArchiveDescriptorMissing`, `ArchiveNotFound`, `ArchiveEncryptionMismatch`, `ArchiveVersionUnsupported` | The check Job or a sidecar refused the destination (playbook 39 explains each). `ArchiveForeign`/`ArchiveCopy` also come from writer eligibility: a Bound read binding of another group's archive, or of a copy, was made the write target. The previous writer render is held. |
| `False/KeyMaterialLost`, Warning `PITRArchiveKeyMaterialLost` | A Bound entry's snapshot is missing and the live bytes do not reproduce its name ("...; Secret <s> held the accepted key of archive <id>: restore it from a backup of it, or set a profile resolving to <dest> to the original passphrase so the operator re-creates it (...)"), or the snapshot is present but no longer holds the accepted key (wrong `pitr-accepted` `keyCheck`, labels or destination: "...; Secret <s> no longer passes the check of the accepted key of archive <id>: do not delete it, it may hold the only copy of that key; restore its labels and annotations, or its bytes, from a backup of it; delete it (the operator then re-creates it from a profile's passphrase) only once the original passphrase is safely kept elsewhere and a profile resolving to <dest> holds it (...)"). mysqld keeps running (optional mount); the archiver fails closed (`PITRArchiveReady` not True). |
| Warning `PITRArchiveKeySnapshotRecreated` | A deleted snapshot was re-created under the same name from live bytes that reproduce it; no roll. Neither reported nor clearing `KeyMaterialLost` when the create hit `AlreadyExists` (another object of that name appeared); the next pass checks that object. |
| Warning `PITRArchiveKeySnapshotReadFailed` | A snapshot's `pitr-accepted` annotation is malformed. It is never used for recovery and never deleted. |
| `Unknown/Authenticating` or `Unknown/Establishing` | A proof is pending. `Establishing` follows a check Job that found an empty prefix: the sidecar creates the descriptor and proves it. A check that could not list the prefix is no refusal: the entry stays `Pending/Authenticating` with the message "ArchiveListFailed: the check of `<candidate>` could not list the prefix at `<dest>`; grant list permission on the prefix (s3:ListBucket) or make the volume readable; retrying in 1m0s", retried every minute (restores and MBVs wait). A stored `Refused/ArchiveListFailed` from an older operator is retried too. |
| `False/BindingLimitReached`, Warning `PITRArchiveBindingLimitReached` | 16 entries that stay (`Bound`, or used by a target) exist; a new destination gets none and is never rendered (the group keeps its held render, or renders PITR disabled). A reader (MBV/restore) gets this only when all 16 are `Bound`; with a list full of non-`Bound` entries it waits: "the binding list is full of entries that are not Bound; waiting for the group's binding pass to make room for <dest>". |
| Warning `PITRArchiveBindingRefused` naming Deployments, log `pitr render deferred` | Site Deployments without a decodable `bloodraven.shipstream.io/pitr-render` annotation (from before bindings existed) are not updated, nor are their ConfigMaps (`my.cnf` keeps its pre-upgrade PITR settings), until a check Job authenticates the live key. The deferral holds while ANY site Deployment lacks a decodable annotation (the write binding not `Bound`/`Establishing`), so deleting or re-creating one site Deployment does not lift it; a site created meanwhile renders the held render (or the candidate). The note names only the unannotated ones: "Deployments <names> are not updated until the archive accepts a key: fix the passphrase Secret, switch to a new prefix, or disable PITR for this profile". A pre-v1.7.0 writer next to an annotated site counts as a running writer, so the write target gets a writer check. Backups of the active profile do not wait (`PITRArchiveRolloutPending`) while deferred; they run unstamped (`PITRArchiveStampSkipped`). |
| Warning `PITRArchiveBindingReleaseRefused` / `PITRArchiveBindingReleaseRejected` | A release annotation names a binding still in use / is malformed or has a wrong `confirm`. |

### Diagnostic steps
1. Bindings and condition (`scripts/triage.sh` prints both):
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{range .status.pitrArchiveBindings[*]}{.id}{"\t"}{.state}{"/"}{.reason}{"\t"}{.encryption.keySecretName}{"\t"}{.destination}{"\n"}{end}'
   kubectl get mfg <group> -n <ns> -o jsonpath='{.status.conditions[?(@.type=="PITRArchiveBindingReady")]}{"\n"}'
   ```
2. Key snapshots, metadata only (never `-o yaml`; `data` is the passphrase and `pitr-accepted` is a verifier):
   ```bash
   kubectl get secrets -n <ns> -l app.kubernetes.io/name=mysql-pitr-key,bloodraven.shipstream.io/failover-group-uid=$(kubectl get mfg <group> -n <ns> -o jsonpath='{.metadata.uid}') \
     -o 'custom-columns=NAME:.metadata.name,BINDING:.metadata.labels.bloodraven\.shipstream\.io/pitr-binding-id,DEST:.metadata.annotations.bloodraven\.shipstream\.io/pitr-destination,IMMUTABLE:.immutable'
   ```
3. What the pods load: the Deployment's `pitr-passphrase` volume `secretName` must equal the Bound entry's `keySecretName`, and the sidecar env `BLOODRAVEN_PITR_KEY_REVISION` must equal it (or `plaintext`). `status.pitr.archive.keyRevision` is what the sidecars reported.
4. Check Jobs (`kubectl get jobs,pods -n <ns> -l bloodraven.shipstream.io/failover-group=<group>,bloodraven.shipstream.io/resource=pitr-archive-check`): the result line is the pod's termination message `BLOODRAVEN_PITR_ARCHIVE_CHECK v=2 state=<Absent|Verified|Refused> reason=... archiveID=... sourceUID=... sourceNamespace=... sourceName=... destinationDigest=<64 hex>` (the digest is of the normalized destination; the operator compares it with the Job's own `BLOODRAVEN_PITR_DESTINATION`, which must equal the binding's). Only the Job whose UID equals `check.jobUID` counts. The Job carries annotation `bloodraven.shipstream.io/pitr-key-secret-uid` (the candidate snapshot's UID at creation): a `Verified` verdict for a snapshot replaced under the same name is dropped and the entry re-checked ("the key snapshot the check verified was replaced: ...; checking it again"). A check Job for the other role (Writer vs Reader) is dropped and re-checked ("check Job <j> ran as <role>, but the destination is now checked as <role>; checking again"); an `Establishing` entry whose destination is no longer written becomes `Pending/Authenticating` ("the destination is no longer written; authenticating it for its readers") with a Reader check. Refusal messages read "<token> reported by the writer check of ..." / "... reported by the reader check of ...". A pod Pending more than 60 s, or a failure without a result line, is deleted and retried after 1 min; the entry stays `Pending/Authenticating` with the cause (image pull, quota, admission, storage egress). Also retried: an exit 0 with an unparsable line ("check Job <j> reported a verdict line that does not parse: <parser error>"), and exit 4 (`bloodraven pitr-archive-check` could not write the verdict to the termination log; ERROR "write the verdict to the termination log; the check fails"; reported as "check Job <j> failed: ..."). Finished check Jobs no entry records are deleted after each successful status write, never before it.
5. Operator log lines: `pitr archive binding changed` (`cause` = `proof`, `check`, `recovery`, `integrity`, `c3` or `input`; `input` is a spec, Secret or snapshot change, such as a new target's first entry, a missing key Secret, a retried `Refused` entry or a superseded candidate), `pitr archive binding released`, `pitr render annotation ignored` and `pitr render deferred` (both with `fg` and `namespace`).

### Safe remediation
- **Key or encryption change refused (rotation).** There is no in-place rotation. Revert the profile or Secret to the accepted bytes and settings (whitespace-only edits are accepted), or follow the procedure: create a profile with a **new storage prefix** and a new passphrase Secret, switch `spec.backup.pitr.profileName`, wait for the new binding to be `Bound` (a check Job reports `Absent`, then the sidecar proves the new archive), take a full backup, and keep the old binding (and the old prefix) for as long as you need its history. A shared dump + PITR profile whose rotation was refused leaves new dumps under the new key and the archive under the old one.
- **KeyMismatch on a not-yet-Bound entry.** Put the archive's original passphrase back into the Secret the message names; the binding is retried when the candidate changes (no timer). If the original key is lost, the archive is unreadable: switch to a new prefix.
- **Key material lost.** Read the message first. *Snapshot missing* ("held the accepted key"): restore the snapshot Secret from a backup of it (same name, same bytes), or set a profile resolving to the destination to the original passphrase so the operator re-creates it under the same name. *Snapshot present but failing the check* ("no longer passes the check"): do NOT delete it first, it may hold the only copy of the key; restore its labels and annotations, or its bytes, from a backup of it. Delete it (so the operator re-creates it from a profile's passphrase) only once the original passphrase is safely kept elsewhere and a profile resolving to the destination holds it. If the digest key was re-created, the old name cannot be reproduced; only a restored copy of the Secret helps. MySQL keeps serving meanwhile; only archiving is stopped.
- **Deferred render (pre-binding Deployments).** Fix the user's Secret so it opens the archive (the check then reports `Verified` and the Deployments roll once), switch to a new prefix, or disable PITR for the profile. Deleting or re-creating one site Deployment does not lift the deferral (any unannotated site Deployment holds it).
- **Check Job stuck.** Fix what the pod event names (image pull, quota, NetworkPolicy egress to the store). For `Pending/Authenticating` with `ArchiveListFailed: ... retrying in 1m0s`, grant `s3:ListBucket` (and `GetObject`) on the prefix or make the volume readable; it is retried every minute and clears on its own.
- **Binding limit.** Release unused bindings (below).
- **Release** removes an unused binding and deletes its key snapshots. One id per annotation:
  ```bash
  kubectl annotate mfg <group> -n <ns> bloodraven.shipstream.io/release-pitr-archive-binding="<id>:confirm=<group>:uid=$(kubectl get mfg <group> -n <ns> -o jsonpath='{.metadata.uid}')"
  ```
  It is refused (`PITRArchiveBindingReleaseRefused`, annotation kept, retried every minute) while the destination is a current target, or a snapshot is named by a site Deployment's render annotation, a site Deployment's decoded render targets the released destination ("Deployment <d> renders <destination>"), a site Deployment's pod template references a snapshot (even scaled to zero), a site Deployment carries a `pitr-render` annotation that does not decode ("... so what it renders cannot be told; repair or remove it"), a non-terminal pod references a snapshot (mounted, projected volume, env `secretKeyRef` or `envFrom`: an old ReplicaSet mid-roll, restore, verification, check, staging or a `pitr-quarantine` maintenance pod, which you must delete when done), a running Job is labelled `bloodraven.shipstream.io/pitr-key-secret`, or a live verification holds one (`verification-hold.bloodraven.shipstream.io/<uid>`). A malformed value, a wrong `confirm` or a `uid` that is not this group's (a request left over for an earlier group of the same name) is rejected and the annotation removed. Never commit this annotation in GitOps. Releasing a binding makes its archive unreadable unless you kept the passphrase elsewhere.
- **Group deleted.** Snapshots survive. When no archive needs them: `kubectl delete secret -n <ns> -l app.kubernetes.io/name=mysql-pitr-key,bloodraven.shipstream.io/failover-group-uid=<uid>`.

Never delete a key snapshot to "unstick" a binding, never edit its data (it is immutable; replacing it by hand trips `KeyMaterialLost`), never delete `archive.json` or rewrite manifests, and never enable plaintext fallback as a repair.

## 27. PITR history after a site reclone or data rebuild

### Symptoms
- A former primary is rebuilt, becomes primary again, and reuses `mysql-bin.000001` or other retained binlog names.
- Older archivers may report `backlogFiles=0` while missing the new files, because they recognized only the basename.
- After a lossy failover, an old primary that came back archived its writable-era tail (a read-only site uploads it), including the transactions the new primary never received. Once that site is recloned its server no longer holds them, and its audit records its own tail row as divergent: `divergentRows` above 0 in `/archiver/status`, INFO `archive divergence evidence recorded` once, and the site named in the message of `PITRArchiveReady`, which stays `True`. This is expected and needs no action on the archive: no quarantine, no acknowledgement. Restores across those transactions refuse `PITRArchiveDivergentHistory` until `excludeGtids` lists them (playbook 42).
- The same site reports `lastError` "site `<s>`: server_uuid `<uuid>` no longer has archived transactions `<set>` that it issued … and reuses their GTIDs when it writes …", a non-empty `reissuableGtids` and `PITRArchiveReady=False/ArchiverError`: its server kept the `server_uuid` it issued the lost transactions under. Follow playbook 41 before that site is promoted.

### Diagnostic steps
1. Record sidecar, operator, and backup/restore image versions. Confirm all archive readers and writers understand the additive manifest `id` field before using new archives with older images.
2. Inspect `/archiver/status`, upload logs, and the relevant site manifest through the configured archive reader. New rows use `(name, id)` where `id` is a SHA-256 of sealed plaintext bytes for plaintext stores, or a passphrase-keyed HMAC-SHA256 digest for encrypted stores, and new keys end in `<name>.<id>`. Two rows may share a name. Every row has an `id`: a manifest that holds a row, a quarantined row or a retirement record without one (written before archive identity, stripped by an older writer, or edited by hand) is refused by the sidecar, the restore and `pitr-quarantine` (`PITRArchiveObjectInvalid` "… has no id …"; with no `archive.json`, `PITRArchiveLegacy`). Nothing repairs such a row; the remedy is a new prefix plus a full backup.
3. Check that sealed files created after rebuild have corresponding objects and rows. New/changed rotations preempt historical work, including known names. A newest-first cursor re-identifies the archived local files after a sidecar restart and yields after 8 files, 64 MiB or two seconds, including mid-file; local fingerprints do not persist. Inspection/encryption/upload need no full-file scratch space. Inspect `archive binlog` errors, backlog and actual storage throughput if it cannot catch up.
4. Take a full backup after the rebuild becomes primary and verify an isolated restore with application markers: a `mode: Timestamp` verification of that backup to a marker written after it proves forward recovery from that backup, which is the usual recovery path. It does not cross the rebuild: replay starts after the backup. To prove the archive replays across the rebuild, verify a backup taken before the rebuild to a marker written after it; until such a verification succeeds, treat continuity across the rebuild as unverified. If the rebuilt site was recloned after a lossy failover and then promoted, follow playbook 41 first. A successful upload count or zero backlog cannot prove history that an older writer already omitted.

### Safe remediation
Preserve old manifests, objects, and encryption material. Do not delete a site manifest, purge local binlogs, or overwrite retained objects to make names appear new. Use compatible ID-aware readers and writers. If an older archiver already missed files, preserve any surviving local binlogs and investigate the recovery gap before declaring PITR coverage restored. Older writers discard IDs, coverage, purged bases, quarantine/reset guards and pending deletes on rewrite; their pruning can drop every same-name row. Re-upgrade recovers nothing an older writer dropped: a manifest it rewrote is refused (`PITRArchiveLegacy`, or `PITRArchiveObjectInvalid` for a row without an `id`). Stop the older writer and restore preserved manifests with compatible recovery images, then verify coverage. All rows use GTID predecessor order, including unique-name numbering resets. Empty frontiers/rotations are valid; XA, LOAD DATA and checksum-off logs use observed ordering GTIDs independently of strict retention coverage. Clone `baseGtids` bridges donor GTIDs missing from the first log header. Divergent boundaries fail before SQL. For missing or unreadable objects, follow [Repair PITR history safely](../../../../site/content/docs/7.backup-and-restore/7.pitr-history-repair.md): pause writers, preserve objects/manifests, verify a canonical full backup, quarantine the exact row with a reason/resume bound, then verify replay. Quarantine never deletes data and can be undone. Divergence is evaluated only with established server history: empty execution, running clone and read-only/no-channel bootstrap cannot flag the archive. Every eligible audit recomputes the missing sets, so a record ends when the server holds the transactions again. A divergent row is evidence, not an archiver error, and needs no quarantine; only a server that could reissue the missing GTIDs (they are under its own current `server_uuid`) is an error (playbook 41), and for that source the record is kept when the numbers return, because the replacement may still be in the active binlog. Recorded transactions block restores across them until excluded. Overlap verification of rows whose coverage is not bound to their `id` runs even without retention; unresolved issuance blocks unsafe compatibility and retirement. A true reuse guard compares conflicting issuance of the same GTIDs; names, retries and publication order are not evidence. Verified reuse still requires a new generation even after quarantine. For an obsolete upload-order guard, `pitr-quarantine --acknowledge-history` verifies every active stream is covered by a canonical full-backup bound, compares overlapping issuance and records prior evidence; it removes no rows and adds no global backup cutoff. Quarantine bounds restrict only windows needing excluded rows; earlier windows with a proven stop before them remain available. Prefer a new unused selected profile `storage.s3.prefix`/`storage.pvc.subPath` and full backup after RESET. Follow the repair guide for the exact procedure.

### Known limitations

- PITR can refuse ambiguous forks/empty stop frontiers, missing or corrupt
  objects, and unknown issuance provenance. Preserve evidence; recover exact
  bytes or use the canonical acknowledgement/quarantine procedure. Verified
  reuse requires a new prefix/full backup. Same-UUID numeric return cannot
  clear known loss before replacement bytes are sealed and verified.
- Original commit stamps or usable statement Query events are needed for
  issuance proof; missing observations and unrecorded historical reuse cannot
  always be reconstructed. Statement rewrites can trigger a conservative
  guard. Per-site planning does not prove cross-site completeness; verify all
  required sites rather than dropping a failing site without evidence.
- Older writers may already have lost rows, clone bases or recovery provenance.
  Preserve manifests, objects, original passphrases, compatible images and
  generation/backup pairing. Downgrades can discard those fields again; use
  the documented compatible recovery images or a new prefix/full backup.
- Inspecting rows whose coverage is not bound to their `id` costs storage
  reads/S3 egress. Restarts rebuild in-memory
  comparisons and cooldowns, repeating I/O and deferring pruning. Scheduling
  budgets do not bound network latency; reverse-ordered GTID histories still
  incur quadratic interval-index insertion. Watch archive capacity while any
  unresolved issuance blocks site-wide retirement.

## 28. PITR retention deferred because GTID coverage is unknown

### Symptoms
- `retention deferred` warnings with `backupMetadataUnknown`, `backupGTIDCoverageUnknown` or `binlogGTIDCoverageUnknown`, or `retention: coverage unavailable` with a read/identity error.
- Archive storage grows while uploads and restores can remain healthy. Unresolved issuance can pause all new retirements for the site; `archiveIssuanceUnverified` at WARN names the failed row and remedy, and `lastError` retains the failure during cooldown.

### Diagnostic steps
1. Inspect every successful, non-deleting backup matching the group's spec, across all profiles, including CRs without labels. Read `status.startTime` and `status.gtidExecuted`; the latter must be a trustworthy pre-dump lower bound. Completion time alone is not a replay boundary. A newer replica backup may cover fewer GTIDs than the oldest backup. Pending, Running, or unknown-phase group backups pause new retirements, including overlapping dumps with older snapshots.
2. From the protected pod network, inspect `/pitr-cutoff?namespace=<ns>&group=<group>&archive=<archiveID>&coverage=gtid-v1`. A proof includes the matching `coverage` marker, `retainedGTIDs` for all backups, and `cutoffTime` from the minimum known start. Missing metadata yields no cutoff and `retentionDeferredReason`. `noRetainedBackups` and `backupInFlight` are normal Info waits. The informer-backed handler checks only that the group exists and that `archive` is an ID this group creates (derived from the group's UID) at the destination of **any** entry in `status.pitrArchiveBindings`, whatever its state; it does not look at the active profile, PITR being enabled, or the rendered or observed archive. It returns 404 for an unknown group, and 404 `PITR archive is not one of this group's archives` when no binding entry's destination yields that ID, for example right after a status loss, before a plaintext binding is proven again, even though the sidecar's rendered ID is right; that wait is safe (no cutoff, nothing deleted) and ends when the binding is re-established. So for a 404, compare the sidecar's archive ID with `status.pitrArchiveBindings[].destination` (playbook 26), not with the profile. It coalesces lookups and permits one uncached lookup per transport source IP per 30 seconds. Junk query keys allocate no admission state. HTTP 429 carries no cutoff, logs `fetch retention cutoff` at Warn and retries after 30 seconds. Use direct Service access preserving pod source IPs; proxy/NAT callers share a limit and forwarding headers are ignored. Safe deferrals alone are cached; positive proofs and failed lookups are not. Older requests deliberately receive no cutoff; a new sidecar also rejects time-only responses from older operators.
3. Inspect affected manifest rows' `gtidCoverage.complete` and `gtidCoverage.gtids`. Every file transaction must be contained in every backup bound. Previous GTIDs and same-name successor files do not establish coverage. Anonymous transactions, truncation, disabled checksums, and unknown events remain retained. Complete empty files and valid ZSTD payloads immediately after GTIDs are supported.
4. The proof's `gtidCoverage.contentId` must match the row's `id`. Unbound proofs are re-inspected from streamed archived plaintext, and the bytes must match the row's `id`. Each batch reads at most eight objects, with soft 64 MiB/two-second limits, persists IDs/proofs together, and retries eligible remaining work after 30 seconds with Info progress logs. Failed identities retry only after the normal interval (one hour by default); their process-local cooldown cannot delay unrelated backfill and clears on identity change/removal or sidecar restart. Actual failed attempts and incomplete unsupported coverage remain Warn. Check archive read access and the original passphrase; no full-file inspection scratch is used. Unknown/unreadable objects remain retained. Capture `support-bundle.sh`; `backups.json` contains projected backup names, profiles, phases, times, and GTID bounds without reading Secrets.

5. Distinguish coverage backfill from issuance verification. A healthy pending issuance batch logs `archiveIssuanceUnverified` at Info. A failed row logs that reason at Warn with `error`, site/name/ID and the repair/quarantine remedy; `lastError` stays set throughout cooldown. One unresolved legacy identity can defer all new retirements for that site even while unrelated coverage backfill progresses. Repair its archive access/original bytes and allow verification to succeed, or preserve it and explicitly quarantine the exact identity behind a verified canonical backup. Do not leave a growing PVC unattended; observe free space. An unreadable manifest must retry on normal scan triggers, without a completed job causing an immediate scan loop.

### Safe remediation
Preserve files until coverage is proved. Repair missing backup metadata only from the original dump's trustworthy metadata; never invent GTIDs or replace the lower bound with an after-dump sample. Upgrade the operator before sidecars to suppress old time-only retention during rollout. Resolve archive-read failures, then allow the next sweep to retry. Unsupported or incomplete files remain retained; do not delete backups, manifests, or local binlogs to force cleanup.

## 29. Retention object deletion or acknowledgement keeps failing

### Symptoms
- Repeated `retention: delete object` warnings, or `retention: save delete acknowledgements` after a successful object delete.
- An object's live `files` row is absent while a `pruned` retirement record has `deleted: false`. The object may still exist, or may already be absent after an acknowledgement failure.

### Diagnostic steps
1. Read sidecar logs and inspect the site manifest through the configured archive reader. Active `files` rows are used for restore; `pruned` rows are retired and excluded. Pending records retain their name, original archive ID/key, and header metadata.
2. Check delete permissions/backend errors for `retention: delete object`, and manifest write access for `retention: save delete acknowledgements`. The support bundle already captures sidecar logs. The existing `sidecar-probe.sh ... archiver` reports active archival status, not a pending-delete count.
3. A pending record retries at the next retention sweep, including after process restart and before querying the operator. A successful retry writes `deleted: true`; deleting a missing object is idempotent. If a live `files` row still references the same key, the sweeper refuses physical deletion until a new proof retires that live reference.
4. Inspect compatible sidecar versions before a downgrade. Older writers drop retirement records on manifest rewrite. A missing pending record from an older release cannot be recovered by this retry mechanism; preserve evidence before considering any separate orphan audit.

### Safe remediation
Restore archive delete/write access and let the sweeper retry. Do not clear retirement records, toggle `deleted`, purge local binlogs, or remove live manifest rows to force cleanup. Stored `key` and `RemotePath` fields are not deletion authority: the sidecar derives the target from validated identity fields under its configured prefix/site. An already retired object can be deleted without a fresh backup proof; that does not authorize new retirements while coverage is unknown.

## 30. Retired local binlogs or growing retirement metadata

### Symptoms
- Older sidecars upload the same local bytes after a sweep retires them, wasting bandwidth and storage. Retirement-aware sidecars leave those bytes retired across restart and operator outages.
- Acknowledged retirement records remain while local files are still indexed/present, or `retention: compact retirement records` reports a manifest save failure.

### Diagnostic steps
1. Compare the local file's content identity (SHA-256 for plaintext storage; passphrase-keyed HMAC-SHA256 for encrypted storage) with the site's retirement record's `id`. Both pending and acknowledged records suppress matching bytes. A different content ID under the same name is new data and must remain eligible for archival; header timestamps or previous GTIDs alone are insufficient.
2. Inspect `/archiver/status` and the live `files` list. Retired records do not count toward backlog, active file count, bytes, or coverage timestamps. Zero backlog is expected for retired local bytes and still does not prove all historical coverage (playbook 27).
3. Verify the site's sidecar is running and can access its archive. Retention is independent of primary/replica status, role-query success, or sealed-file availability. A removed site without a sidecar has no remaining owner to maintain its archive.
4. Before expecting compaction, check `deleted: true`, a readable local binlog index without the name, and physical absence of the file. An unindexed file still on disk protects the record. Missing/unreadable indexes or filesystem errors defer compaction; pending deletes remain durable regardless of local-file state.
5. For a compaction save warning, check manifest write access and sidecar logs. The old durable records remain and a later scan retries the update. Existing support-bundle logs and archiver probes capture the relevant status; they do not expose a retirement-record count.

### Safe remediation
Upgrade older sidecars that ignore retirement records, restore archive access or local-index readability, and let maintenance retry. Do not clear records or issue `PURGE BINARY LOGS` to make bookkeeping disappear: local files support replication catch-up. The operator defaults local expiry to 14 days; remote retention can be shorter. Preserve a separate archive-lifecycle plan before removing the last sidecar for a site.

## 31. PITR enabled, pods Ready, `PITRArchiveReady=False`

### Symptoms
- `kubectl describe mfg <group>` shows `PITRArchiveReady=False` and a Warning `PITRArchiveNotReady` Event, while `Ready=True`, every MySQL pod is Ready, and applications are unaffected.
- `status.pitr.message` lists one or more `site: error` entries; `lastArchivedTime` / `newestArchivedTime` stop advancing for that site.

### Cause
Binlog archiving has stopped on at least one site. Archiving state is deliberately not coupled to pod readiness or liveness: an archive problem never removes a pod from Services or stops self-fencing. The condition reason names the class:
- `ArchiveStoreInitFailed`: the sidecar cannot build its archive store (unreadable passphrase or S3 credentials file, invalid S3 endpoint URL, empty PVC mount path, PVC mount path that is not a mount point or not writable), or it built the store but cannot open the archive through it (object storage unreachable, or a listing the bucket policy denies). Immediate; the sidecar retries building with backoff from 5 s up to 5 min, and opening on every archiver scan.
- `ArchiverError`: the store is up but uploads or manifest reads fail on 2 consecutive archiver scans (`consecutiveFailedScans` ≥ 2 in `/archiver/status`), or the same error stays for 10 minutes without a scan completing. A single failed scan never sets it. The site's history audit reports through the same reason: a recorded GTID reuse (`verified GTID namespace reuse …`, playbook 41), an issuance it cannot verify (`verify archived GTID issuance …`, playbook 28) and a server that could reissue archived GTIDs (`… no longer has archived transactions … that it issued …`, playbook 41). Divergent rows alone are not an error: the condition stays `True` and its message lists them (`...; <site>: N divergent rows (...)`), see playbook 27.
- `ArchiverDisabled`: the sidecar reports PITR disabled on 2 consecutive polls while the spec enables it and the site is not awaiting its rollout, or the site has still not rolled 30 minutes after its rollout was first seen pending (`the pod still does not run the PITR configuration 30m after its rollout was first seen pending`). The site's detail names only a cause the operator saw: the profile `profileName` names cannot be archived to, with why (empty, no such entry in `spec.backup.profiles`, not S3 or PVC storage, or no valid archive destination from its storage settings); `the group renders no archiver yet; see the PITRArchiveBindingReady condition` (the render is held back by the archive binding, for example an encrypted profile whose key snapshot does not exist yet); or what the site's Deployment shows: its selector is refused (`WorkloadSelectorMismatch`), renders are deferred while a named Deployment carries no readable `pitr-render` annotation (`pitr render deferred` log), it does not carry the PITR configuration yet, its pod is still being replaced, or it carries the PITR configuration and has finished rolling. A site awaits its rollout, and the condition is `Unknown`/`AwaitingRollout` with no Event for up to 30 minutes, while the render the operator writes enables an archiver and the site's ordered update is pending, its Deployment does not carry that render yet and the operator will write it (not while renders are deferred or its selector is refused), or its Deployment carries the render and still runs a pod of an older template (also under `Recreate`); the old primary, rolled last after the handoff, is one of them. The same applies for the first sync after a topology manager starts, before its drift set is computed. When every site that is not archiving turns out to await its rollout, an `ArchiverDisabled` condition stays `False` until recovery but its message switches to the rollout detail.
- `SidecarOutdated`: an enabled archiver reports no archive-identity block, so the pod runs a sidecar older than v1.7.0. Either `spec.sidecar.image` pins one (while that site's ordered update is pending, at most 30 minutes, the condition is `Unknown`/`AwaitingRollout`; after that, `False` on the second poll; upgrade or clear `spec.sidecar.image`), or, right after the upgrade to v1.7.0, the site Deployments' update is deferred (no `pitr-render` annotation, log `pitr render deferred`; playbook 26) and the old pods keep their old sidecars with no pin set. Then `spec.sidecar.image` is not the remedy: point `spec.backup.pitr` at a new prefix and the Deployments roll.
- `SidecarUnreachable`: the operator's poll of `/archiver/status` failed 3 times over at least 60 s, or over at least 5 minutes for a sidecar that has not answered since the operator process started. With a sidecar image older than this behaviour, this is how an archive init crash loop shows up.
- Archive identity refusals (`ArchiveForeign`, `ArchiveCopy`, `ArchiveLegacy`, `ArchiveDescriptorMissing`, `ArchiveEncryptionMismatch`, `ArchiveKeyMismatch`, `ArchiveVersionUnsupported`, `ArchiveStoreUnsupported`): the sidecar refused the archive's `archive.json` descriptor or the store's atomic create. Immediate, and they do not clear by retrying. See playbook 39.
- `ArchiveUnsafeHistory`: a site persisted its permanent history-integrity marker (Warning `PITRArchiveUnsafeHistoryDetected`). The condition does not preview `spec.mysqlConf`: unsafe keys there are refused by `PITRMysqlConfAccepted` instead, so a marker comes from an out-of-band change. See playbook 40.

When sites disagree, the reason is the first that applies in the order `ArchiveStoreInitFailed`, the archive refusals in the order above, `ArchiverError`, `SidecarOutdated`, `ArchiverDisabled`, `SidecarUnreachable`; the message lists every affected site, including sites awaiting their rollout. `status.pitr.archive` summarizes the identity: `state` is `AwaitingDescriptor`, `Verified` or `Refused` with `reason`.

Expected, self-clearing Warning `PITRArchiveNotReady` → Normal `PITRArchiveRecovered` pairs (no action unless the Normal never follows):
- a pod taking more than 60 s to come back in a rollout or node move (`SidecarUnreachable`);
- a new group or bootstrapped site taking more than 5 minutes to answer (`SidecarUnreachable`);
- two failed scans in a row followed by a good one (`ArchiverError`);
- MySQL taking more than about a minute to accept connections after a pod start, for example a long InnoDB crash recovery (`ArchiverError` with `role check: ...`);
- a valid ordered update that is still progressing 30 minutes after a site first reported archiving disabled, for example a slow multi-site rollout after enabling PITR (`ArchiverDisabled` with `the pod still does not run the PITR configuration 30m after its rollout was first seen pending`, then a Normal once the site rolls).

The PVC store checks its volume when it is built: the mount path must be a mount point in the sidecar's `/proc/self/mountinfo`, and the sidecar must be able to create a file under the archive prefix. A PVC volume left out of the pod spec therefore fails as `ArchiveStoreInitFailed` with `pvc archive store: <path> is not a mount point (it does not exist)` (the image has no such directory) or `... is not a mount point (it is inside <mount>, fstype <type>)`; an unwritable volume fails with `... is not writable`. A declared volume whose claim cannot be bound or mounted leaves the pod Pending, which shows as `SidecarUnreachable`. `PITRArchiveReady=True` still does not prove the archive is on a PVC: any volume mounted at the path passes (an `emptyDir` too), and the check runs only when the store is built, so check the pod's volume source and claim.

### Diagnostic steps
1. Read the condition and the per-site message:
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{range .status.conditions[?(@.type=="PITRArchiveReady")]}{.status} {.reason}: {.message}{"\n"}{end}{.status.pitr.message}{"\n"}'
   ```
2. Probe the sidecars: `scripts/sidecar-probe.sh -n <ns> <group> archiver`. `storeReady:false` with `lastError: archive store init: ...` confirms `ArchiveStoreInitFailed`; `uploadFailures` rises once per failed attempt. For `ArchiverError`, `consecutiveFailedScans` and `lastScanAt` show whether scans keep failing or have stopped completing.
3. Read the sidecar log for `failed to init archive store` or `archive binlog` errors. `stage=build` is a store the sidecar cannot construct (ERROR when the cause changes, WARN while it repeats, with `attempt` and `retryIn`). `stage=open` is a built store through which the archive cannot be opened, most often storage that is unreachable (`dial tcp`, `connection refused`, `i/o timeout`, `no such host`) or refuses the listing or the credentials (WARN, at most once a minute per sidecar, the first failure of an episode at once). A `stage=open` `error` that starts with `archive identity:` is a sidecar configuration problem (`POD_NAMESPACE`, `FAILOVER_GROUP` or the rendered archive identity), not storage. Sidecars from before `stage` existed log construction failures without it and do not log `open` failures; for them rely on step 2 and `PITRArchiveReady`.
4. If `PITRArchiveReady` does not change while `status.pitr.message` does, look for the operator log `PITR archive condition read failed; leaving the condition as persisted`: the operator cannot read the group uncached and keeps the persisted condition until it can.
5. For `SidecarUnreachable`, check `kubectl get pod <pod> -n <ns>` restart counts and `kubectl logs <pod> -c sidecar --previous`, and the sidecar image tag.
6. For an `Archive*` reason, read `status.pitr.archive` and each site's `/archiver/status` `archive` block (`scripts/triage.sh` prints both), then go to playbook 39 or 40.

### Safe remediation
- `ArchiveStoreInitFailed`: fix what the error names (Secret projection mode or content, endpoint URL, PVC mount path, or the reachability of the object storage: its service, DNS, NetworkPolicy, egress). The next retry picks it up (for `stage=open`, the next archiver scan); look for `archive store initialized after retries` with the same `stage`, then confirm `PITRArchiveReady` (the `open` recovery line only says the store answers; a refused archive still shows an `Archive*` reason). At `stage=build`, no pod restart is needed for Secret or endpoint fixes. At `stage=open`, fixes on the storage side (reachability, a bucket policy or grant) need no restart either, but the store was built with the credentials read at that time: replaced credential contents (a corrected or rotated key, an expired session token) are only read when the sidecar restarts, so restart the pod after fixing the Secret, after a planned failover away from the site if it is the primary (`kubectl bloodraven promote <group> <other-site>`); see playbook 26 for authentication errors. An `archive identity:` error needs the sidecar's configuration fixed, which rolls the pod. For `is not a mount point`, compare the pod's `volumes`/`volumeMounts` with the Deployment's pod template: the operator always renders the `pitr-archive` volume, so a missing one was removed by a mutating webhook, policy engine or manual edit. Fix that; restoring the volume changes the pod spec and restarts the pod, which also restarts MySQL, so on the primary site run a planned failover away from it first (`kubectl bloodraven promote <group> <other-site>`). For `is not writable`, the error ends with the cause: `permission denied` means ownership or fsGroup (compare the volume's owner with the sidecar UID, 999 unless overridden); `read-only file system` means the claim's access mode or a filesystem the kernel remounted read-only after an I/O error (check the node's `dmesg`); `no space left on device` means the volume has no free inodes (expand or prune it). The probe creates an empty file, so a volume that is only out of data blocks does not fail init; it shows as `ArchiverError` while retention keeps freeing space. For passphrase `permission denied`, see playbook 25. Do not change an existing archive's passphrase to make the error go away; see playbook 26.
- `ArchiverError`: follow the error text (storage reachability, credentials, playbook 26 for authentication or BRV1 errors).
- `AwaitingRollout`: let the ordered update finish; check `status.updatePhase`. If it stays, the update is blocked (operator log `ordered update: deferring active-site update`, for example no healthy promotable standby, or `ordered update: deferring follower update; no drifted follower is a healthy direct replica` when only followers are drifted and none replicates directly from the active site yet, such as an old primary recovery has not rejoined). Under `Recreate`, or when the Deployment already carries the configuration, check the site Deployment's rollout status (`kubectl rollout status deployment/<group>-<site> -n <ns>`) and its new ReplicaSet's pod events instead. After 30 minutes the condition turns `False`/`ArchiverDisabled` with `the pod still does not run the PITR configuration 30m after its rollout was first seen pending`; unblock the update (restore the standby) or the Deployment rollout rather than restarting pods by hand.
- `ArchiverDisabled`: act on the detail. `the group renders no archiver yet`: read `PITRArchiveBindingReady` (playbook 26). `its selector differs`: playbook 44. `renders are deferred`: repair or remove the named Deployment's `bloodraven.shipstream.io/pitr-render` annotation (playbook 26). `does not carry the PITR configuration yet`: the operator has not written the Deployment; check the operator log for its update. `its pod is still being replaced`: check `kubectl rollout status` for the Deployment and its new ReplicaSet's pod events. `carries the PITR configuration and has finished rolling`: the annotation is on the Deployment only, never on the pod, so compare the sidecar container's image and `PITR_*` environment in the running pod with the Deployment's pod template, then read the sidecar log. A `profileName` or profile cause: an invalid destination names the error from the profile's storage settings (fix them, for example the `endpointURL` port); admission refuses `pitr.enabled: true` without a `profileName` naming an existing profile, so an empty or unknown profile appears only on an object stored before v1.7.0 tightened the CRD (look for a `BackupPITRInvalid` Event); with one the operator renders no PITR configuration into the sidecar, so it reports archiving disabled indefinitely. Fix the reference with the next edit, which admission now checks.
- `SidecarOutdated`: if `spec.sidecar.image` pins a pre-v1.7.0 sidecar, upgrade or clear it before pointing `spec.backup.pitr` at a new prefix; the ordered update rolls it. Without a pin it is the deferred v1.7.0 render: the new prefix itself is the remedy.
- `ArchiveStoreInitFailed` with `archive store init: … s3:ListBucket`: grant `s3:ListBucket` on the bucket (and `s3:GetObject`/`s3:PutObject`/`s3:DeleteObject` on the prefix); the sidecar lists the prefix before creating the descriptor. An inconclusive conditional-write probe (persistent `409 ConditionalRequestConflict`) also shows here and is retried on the next cycle.
- Archive identity reasons and `ArchiveUnsafeHistory`: playbooks 39 and 40.
- `SidecarUnreachable` on an older sidecar image: upgrade the sidecar image; the operator rolls it through the ordered update. The ordered update stops on a rolled pod that is not Ready (playbook 34), but a current sidecar stays Ready through archive failures, so watch `PITRArchiveReady` site by site instead of assuming a finished rollout means archiving works.
- Recovery to `True` needs 2 consecutive clean poll rounds (about a minute) and emits a Normal `PITRArchiveRecovered` Event ("PITRArchiveReady is True again: every site reports …"); the Warning reads "PITRArchiveReady is False (<reason>): <message>". Binlogs sealed during the outage are uploaded once the archiver runs, as long as MySQL still has them; check `backlogFiles` and the coverage fields afterwards.

---

## 32. PITR restore or verification refused (archive identity, dump, target, coverage)

### Symptoms
<!-- bloodraven:allow-legacy-tokens:start -->

- `status.restore.reason`, or the verification's `Verified` condition reason, is a `PITR*` token, and the message starts with it. The failing step may be the `dump-meta` or `pitr-download` init container (before MySQL Shell starts) or `restore.py` in the main container.
- A restore with `allowPartial: true` completes with `status.restore.provenance.pointInTime.outcome: Partial` and a Warning Event `PITRReplayTruncated`: the archive held nothing at or after the target, so it replayed to the archive head.
- `PITRArchiveSiteOmitted`, `PITRCrossSiteOrder`, `PITRBackupBoundUnknown`, `PointInTimeCrossSiteUnverified` and `PITRSharedArchivePrefix` no longer occur. `PITRReplayUnsupported` now means only XA in the replay, an event the planner cannot certify `mysqlbinlog` replays (`LOAD DATA`, an incident, an unknown event type) inside a replayed transaction, an anonymous GTID, a transaction without an original commit time, or no `mysqlbinlog`.

<!-- bloodraven:allow-legacy-tokens:end -->

### Diagnostic steps
1. Read `kubectl get mfg <group> -n <namespace> -o jsonpath='{.status.restore}'` or `kubectl get mysqlbackupverification <verification> -n <namespace> -o yaml`, the Events, and every container's termination message:
   ```bash
   kubectl get pod <job-pod> -n <namespace> -o jsonpath='{range .status.initContainerStatuses[*]}{.name}: {.state.terminated.message}{"\n"}{end}{range .status.containerStatuses[*]}{.name}: {.state.terminated.message}{"\n"}{end}'
   ```
   The earliest failing container's message is the cause. A successful main container records `BLOODRAVEN_PITR_VERDICT v=2 …` and `BLOODRAVEN_PITR_RESULT v=1 …`. `kubectl logs <job-pod> -c dump-meta` (`dump metadata`, or `read dump metadata` with the token) and `-c pitr-download` (`pitr plan`, or `download site binlogs` with the token, plus `BLOODRAVEN_PITR_DIVERGENT_SET gtids=` with the full set to exclude) add detail. `scripts/triage.sh` prints `status.restore.provenance.pointInTime` and each verification's `status.pointInTime`.
2. **Reconcile-time refusals** (`RestoreBuildFailed`, no Job; a verification records the token as its `Verified` reason): `PITRTargetInvalid` (unparsable target, a fractional second, a missing or unknown `archiveProfileName`, an `excludeGtids` entry that does not start with a server UUID or a canonical set over 64 KiB, or a verification with `pointInTime` and no `archiveProfileName` against a group with `spec.backup.pitr` disabled: "... so group <g> has no active PITR archive to replay; set pointInTime.archiveProfileName to the profile of the archive to replay (a retained archive needs no writer), enable spec.backup.pitr, or verify without pointInTime"), `PITRBackupIdentityUnknown` (no recorded source group UID, or a direct S3/PVC source at the root of its store), `PITRBackupFiltered` (`loadOptions.includeSchemas`/`excludeSchemas` with `pointInTime`), `PITRArchiveDestinationShared` (`archiveProfileName` resolves to the group's own active PITR destination, compared normalized).
   - `PITRArchiveBindingNotReady`: the archive's **read binding** is not `Bound`, so no Job is created; the message carries the binding's reason. Read the entry for the archive profile's destination in `status.pitrArchiveBindings` and follow playbook 26. It **waits** (restore `status.restore.phase: Pending`; verification requeued every 15 s) while the binding is being proven (`Authenticating`) or is refused for a fixable reason: `KeyMismatch` or `ArchiveEncryptionMismatch` (put the archive's original passphrase, or its encryption settings, into the archive profile; the check reruns when the candidate changes), `Pending/Authenticating` with an `ArchiveListFailed: ...` message (grant list access; retried every minute), a `Bound/KeyMaterialLost` snapshot (restore the snapshot Secret from a backup, or put the original bytes back into the profile's Secret so it is re-created), and for a restore `BindingLimitReached` (release an unused binding). It **fails** when the archive can never verify (`ArchiveNotFound`, `ArchiveDescriptorMissing`, `ArchiveLegacy`, `ArchiveVersionUnsupported`: playbook 39), and a verification also fails on `BindingLimitReached`. A restore into a new group cannot use the source group's key snapshots: if the source's original Secret is gone, the archive profile must name the source's retained snapshot (`key: passphrase`).
   - `PITRBackupDumpKeyMissing`: the dump is encrypted and its key is not available: the Secret the backup recorded in `status.artifactStorage.passphraseSecretKeyRef` (its dump-key snapshot) is gone, or the backup recorded none (taken before v1.7.0). A restore takes `initFromBackup.decryption.passphraseSecretKeyRef` (or `restoreInPlace.decryption`) holding the original dump passphrase, or the restored snapshot Secret; a verification has no override, so restore the snapshot Secret, or verify a newer backup. A verification fails with it at launch, before any Job: "backup <b> is encrypted and the Secret <s> it recorded as its dump key is gone; restore that Secret". The profile's live Secret is never a fallback.
3. **Archive identity** (`pitr-download`, checked before any planning, so they name the real problem; `dump-meta` refusals in step 4 come earlier still, because that container runs first):
   - `PITRArchiveNotFound`: no descriptor and no manifests. Wrong `archiveProfileName`, or the archive is empty.
   - `PITRArchiveLegacy`: the prefix predates v1.7.0. This build cannot read it; restore with a pre-v1.7.0 image if the target needs it.
   - `PITRArchiveDescriptorMissing`: version 2 manifests but no `archive.json`. For a replicated copy, wait for replication or copy `archive.json` from the source. Never write one by hand.
   - `PITRArchiveIdentityMismatch`: a manifest names another archive, or the dump's stamp names another archive or source group than the archive read. Point at the archive the backup was taken against (`MysqlBackup.status.pitrArchiveID`).
   - `PITRArchiveEncryptionMismatch` / `PITRArchiveKeyMismatch` (from `pitr-download`, after the read binding was `Bound`): the Job reads with the read binding's mode and key snapshot (`status.pitrArchiveBindings[].encryption.keySecretName` for the destination, the Secret the Job's `bloodraven.shipstream.io/pitr-key-secret` label names), not the profile's Secret, so editing the profile changes nothing here. The descriptor no longer matches what was accepted: it was replaced after the binding became `Bound`, or the snapshot's bytes changed (then the binding turns `KeyMaterialLost`). Compare the snapshot's acceptance (`pitr-accepted` annotation, metadata only) with the descriptor, restore the original `archive.json` if it was replaced, and see playbook 26.
   - `PITRArchiveVersionUnsupported`: written by a newer release (or an unknown encryption mode): upgrade. If the message says `archive.json is damaged …` (undecodable, trailing data, wrong kind, a malformed field, source names outside Kubernetes bounds, over 64 KiB), restore the original object (bucket versioning, a copy) or point the profile at a new prefix; upgrading does not help.
   - `PITRArchiveHistoryReset`: a reset epoch (including verified GTID reuse) refuses the whole archive. New prefix plus full backup; older targets need the pre-reset generation. See playbook 41 for the reclone cause.
   - `PITRArchiveListFailed`: only a listing refused for permission; the message names the cause: S3 403 (`AccessDenied`), grant `s3:ListBucket`; a PVC permission error (`EACCES`), make the archive volume readable by the Job's user. Other listing and manifest read failures (S3 5xx, I/O errors) are retried in the container and, when they persist, end the container without a token; they are never `PITRArchiveLegacy`. A row "retired" while the Job planned (`the archive changed during planning (row retired); retry`) is transient too: retention pruned it after the Job read the manifests.
4. **The dump** (`dump-meta`): `PITRBackupIdentityUnknown` (no backup stamp: the dump predates v1.7.0 or was not taken by a Bloodraven backup Job; take a new backup), `PITRBackupIdentityMismatch` (the stamp's backup or source UID differs from the `backupRef`, or `status.gtidExecuted` is not in the dump's `@.json`), `PITRBackupInconsistent` (`@.json` has no `gtidExecuted`, or is marked `gtidExecutedInconsistent`), `PITRBackupFiltered` (schema-filtered dump), `PITRBackupIncomplete` (no `@.json` or `@.done.json`, or the stamp has no `serverClock.end`: the dump did not finish). An encrypted dump read without a passphrase (`… is encrypted …, but the restore has no decryption passphrase …`), a plaintext dump read with one (`… is not encrypted, but the restore decrypts this dump …`) and a wrong passphrase (`… does not decrypt with the configured passphrase …`) refuse `PITRBackupIdentityUnknown`: fix the restore source's encryption setting, not the backup. `larger than its bound` (a stamp over 1 MiB: `PITRBackupIdentityUnknown`; `@.json`/`@.done.json` over 16 MiB: `PITRBackupIncomplete`) means the object was replaced. A `dump-meta` failure without a token is a store error that persisted through its retries (about 31 s): check the store and retry. The dump's end counts as its whole second plus 0.999999 s (mysqlsh truncates it), so a target inside the dump's last second refuses `PITRBackupAfterTarget`.
5. **The target** (`pitr-download`):
   - `PITRExcludeIntersectsBackup`: `excludeGtids` overlaps the backup. Use a backup taken before the excluded transaction, or on a site that never executed it.
   - `PITRBackupAfterTarget`: the dump finished after T, the backup holds a commit at or after T, or T is earlier than the dumped server's `serverClock.end + 1 s` while the backup's newest commit time is not proven from the bytes (some backup transactions are no longer archived, or "proven only up to …": rows holding them were not read and their manifest hints are unverified). The message names the bound. Use an earlier backup, or a later target.
   - `PITRTargetNotCovered`: nothing outside the backup and `excludeGtids` is archived at or after T. The active binlog is archived only after rotation: run `FLUSH BINARY LOGS` on the source, wait for the upload, and retry; or set `allowPartial` on a restore.
   - `PITRStopAmbiguous`: two candidates at the same microsecond on different histories ("choose a target ≠ …"), clock skew around T, or a witness archived only as a replica copy whose predecessors are not proven on its origin (the message names the GTID to exclude, or the promotion-record window and the safe targets). An anchor is also set aside when a later record of its site (promotion or incarnation `Reset`) may predate the witness, or when another server's promotion record between the anchor and the witness does not hold it; the message says which record (`gtid-audit.sh --manifest` prints each record's kind, `observedAt`, `probeInterval`, promotion set and confirmation). A witness in a new primary's first seconds (committed before its promotion record was observed, or within 5 s after it) has no anchor and refuses with the window and the safe targets, whatever the record carries: the record's promotion set and confirmation are recorded, and the planner does not anchor with them in this release, so nothing about the record (a missing promotion set, a missing confirmation, a failed promotion-time rotation) is the cause, and nothing can be repaired. Pick a target the message offers (at or before the promotion, or after the record plus 5 s), or exclude the named GTID only when it is errant. `The confirmation of the promotion record …, observed at …, holds <w>, yet the archived <w> was committed at …, after it` means a record of the witness's own server saw that GTID before the archived transaction was committed: the GTID was issued twice (a server that lost its binlog tail), or the node's clock was set back. No exclusion lifts it; pick a target before `<w>`, and after a reissue replace the archive. A replica copy that an anchor accepts is also held to that anchor, and refuses when the copy's server and the origin did not have the same history, which is what a lost binlog tail leaves behind (an old primary that crashed with an unsynced tail, rejoined by replication and never got its own transactions back; promoted again it issues their GTIDs to other transactions): `Its copy in <row> does not follow <gtids>, which <w>'s origin had executed before it` (the copy is on the server that lost them), and `Its copy in <row> follows <gtid>, which is outside the promotion set … Yet the copy of <gtid> in <row> was committed at …, before that episode can have begun …: the GTID was issued twice` (the copy is on a replica that kept the lost transactions and skipped the ones issued again; this check needs the promotion record of the episode that issued them again to carry a promotion set, and without one such a restore is not refused). Each ends with `Exclude <gtids> (the restore then holds none of them)`: that is the remedy when the named transactions are the lost ones (compare with `gtid-audit.sh` on both sites: the server that lost them lacks them or holds them with a later commit time); otherwise choose a target before the loss. After a reissue the archive should be replaced: start a new archive prefix and take a full backup (playbook 41 is the same hazard for a site that had archived the lost transactions itself).
   - `PITRBackupNotOnLineage`: the backup holds transactions that are not on the target history, or an injected empty transaction's GTID that the backup server executed with effects (take the backup on the site that injected it).
   - `PITRArchiveDivergentHistory`, `PITRArchiveSplitBrain`, `PITRArchiveGap`, `PITRArchiveOrderConflict`, `PITRArchiveOrderInversion`, `PITRArchiveNamespaceReuse`: playbook 42.
   - `PITRArchiveUnsafeHistory`: the plan needs a site with a history-integrity marker. Playbook 40.
   - `PITRPlanTooLarge`: the message names the limit. Since issue #266 the planner spills its per-transaction data (index, copy comparison, plan search, order check) to unlinked files under `.pitr-spill` on the staging volume once they pass about half of its memory budget, so a large window refuses on memory only for what cannot spill.
     - `… of memory for data it cannot spill to the staging volume (<what>; …)`: GTID sets, manifest rows or source identifiers exceed the budget (60% of the container's memory limit, 512 MiB without one). Raise `spec.backup.resources.limits.memory`.
     - `planning must spill … more to the staging volume … sizeLimit of …`: raise `spec.backup.stagingVolumeSizeLimit` (about 150 bytes per downloaded transaction, counted per site copy; the spill is gone before staging, so size for the larger of the spill and the staged files), or raise the memory limit so that less is spilled.
     - `planning must spill … the node filesystem's floor …` or `the staging volume ran out of space while planning spilled to it`: the node lacks ephemeral storage; run the Job on a node with more.
     - `… which fit neither limit: the memory budget of … has … left, and planning must spill …`: both are exhausted; the second half is the staging refusal above, and either remedy works.
     - The event-size bound: raise the memory limit while the message says so; at the fixed 64 MiB cap more memory does not help: choose a target whose plan does not read that file.
     - The staged files: the staging volume's `sizeLimit` (raise `spec.backup.stagingVolumeSizeLimit`), or the node's free ephemeral storage, which staging keeps above max(10 %, 256 MiB) (`… would leave less than its floor …`: run the Job on a node with more).
     - `the plan search covers … positions`: more than 2³¹ − 1 transactions in the files the search considers; only a backup closer to the target helps.
     - A backup closer to the target helps in every case. A restore that planned logs `memoryPeakBytes`, `spilledPeakBytes` and `spillDiskPeakBytes` on its `pitr plan` line (init container `pitr-download`), which is what to size from. A `pitr-download` that ends with `pitr plan: … spillfile: … I/O error` or `write-back failed` (no token) means the node's disk failed under the spill: retry on another node.
   - `PITRArchiveObjectInvalid`: an archived object is missing or does not match its digest, framing, CRC, hints or parse; also a manifest row whose `size` disagrees with its authenticated bytes, a manifest key naming a site outside `^[a-z0-9-]+$`, and a file that ends inside a transaction or has a transaction without its terminator (an event after a terminator, an `INCIDENT` say, is `PITRReplayUnsupported`). Preserve it and inspect. Restore the object (in an archive copy, copy it again from the source archive); if it is lost at the source, quarantine the row there with `bloodraven pitr-quarantine`, and let a copy take the source's updated manifest. On a replicated copy, first check the object has arrived.
6. **The replay** (`restore.py`): `PITRCoverageInvalid` (`coverage.json`, the staged files or a plan check do not match the request; also "pod is gone" when the Job's pod was deleted before the operator read its verdict, which is final), `PITRNoArchivedReplay` (latest or partial mode with nothing beyond the backup: rotate on the source and retry), `PITRReplayMismatch` (the server's `gtid_executed` after replay is not the planned target history: preserve the Job and its `coverage.json` and report it), `PITRReplayFailed` with the message `BLOODRAVEN_PITR_FAILED: mysqlbinlog|mysql exit=<rc> segment=<k>` (read the main container log around `BLOODRAVEN_PITR_SEGMENT k=<k>`; for `mysql`, `<k>` is where the failure was detected and the failing statement may be in an earlier segment), `PITRReplayFailed` with `BLOODRAVEN_PITR_FAILED: cannot open a session …` / `cannot read the replayed gtid_executed …` (the target became unreachable for a proof: operational; recover as after any failed bootstrap restore whose load had started), `PITRCoverageInvalid` saying the target `already holds transactions of other servers` or that its `server_uuid … is a server of the restored history` (`the restore target is not fresh`: empty it by deleting its pod and PVC together, or with encryption at rest delete and recreate the group; its own first-boot transactions are fine and are logged as `BLOODRAVEN_PITR_TARGET_LOCAL`), `PITRCoverageInvalid: R2 …` / `PITRReplayMismatch: R6 … extra <target uuid>:…` (something wrote to the target during the load or the replay; the operator defers its credential writes and `MysqlDatabase` DDL until `initFromBackup` succeeds, so look for a manual or external writer), `PITRReplayUnsupported` (XA in the replay or no `mysqlbinlog`; choose a target before the XA transaction), `PITRArchiveIdentityMismatch` (the staged plan's archive does not belong to the dump's source group or stamp; a Job rendered by another operator version, or a tampered staging directory), `PITRExcludeIntersectsBackup` (the server's own GTID functions found `excludeGtids` inside the baseline).
7. For `PITRReplayTruncated`, compare `status.restore.provenance.pointInTime.stopTime` with `newestReplayedCommitTime`, and confirm the earlier point meets the recovery objective before routing traffic.

### Safe remediation
Correct the cause and retry through the normal restore/verification workflow. A failed bootstrap restore has no automatic retry. A cause in the request itself (the target, `excludeGtids`, `allowPartial`, `archiveProfileName`, the load filters) cannot be fixed by editing it: create a new `MysqlBackupVerification` (its spec is immutable), or, for `spec.initFromBackup` (fixed at creation), delete the never-bootstrapped group and create it again with the corrected block, after checking that `status.restore.phase` never reached `Succeeded`; delete it as in site docs Operations, "Deleting a group without losing backups" (foreground, after its own backups are gone) and re-apply only once its PVCs and backups are gone (site docs: Backup and restore, "A failed bootstrap restore"). `restore.py` refusals after the load (`PITRCoverageInvalid` from R2, `PITRReplayMismatch`, `PITRReplayFailed`) leave the target loaded: empty it (delete the group's MySQL pods and PVCs together and wait until the re-created claims are `Bound` and the pods `Running`) before deleting the failed restore Job to retry. With encryption at rest, delete and recreate the group instead of emptying it (site docs: Backup and restore, "A failed bootstrap restore with encryption at rest"). Refusals in `dump-meta` and `pitr-download` leave the target untouched. `allowPartial` relaxes only the missing-witness case. Do not delete manifest rows, rewrite `archive.json`, rewrite archived timestamps, or point a restored group's own PITR profile at the source archive.

**Upgrading:** a Job rendered by an older operator writes no version 2 verdict and fails `PITRCoverageInvalid`; retry it as below. So can a Job that was running when the operator was upgraded: its `pitr-download` keeps the old image while `restore.py` comes from the scripts ConfigMap the new operator rewrites (for example `segments[0].startPosition is missing or not an integer (was coverage.json written by an older pitr-download?)`). That check runs before the load, so the target is untouched: delete a bootstrap restore Job so the operator rebuilds it. A failed verification is final (deleting its Job does not rerun it): create a new one with `spec.backupRef.name` set to the failed one's `status.backupRef.name`, so it checks the same backup. Backups taken before v1.7.0 refuse `PITRBackupIdentityUnknown`.

---

## 33. A healthy replica reports divergent transactions, or an ordered update/planned failover refuses a divergent target

A replica can apply every new transaction from the primary while holding transactions the primary never had: an earlier lossy promotion (issue #202, v1.5.0 ordered updates), a write made on the replica without `sql_log_bin=0`, a split-brain loser repointed by hand, or a restore of stale history. Its IO and SQL threads stay healthy until a conflicting row stops it. Since v1.6.0 the operator audits every read-only follower with a replication channel against the confirmed primary (follower read first, then the primary; about every 30s and on the first poll after start or a primary change), records the extra set, and will not promote that site in an ordered update or a planned failover. Emergency failover is never refused: it ranks divergent sites last and promotes one only when no other candidate remains.

### Symptoms
- `Degraded=True`, reason `DivergentTransactions`, message naming the site, count and set; `Ready` stays `True` and the deployment API keeps granting leases (an old primary's divergence, `divergenceDetectedBy=OldPrimaryRecovery`, still makes it answer `423 unstable`).
- `status.sites[<site>]`: `recoveryState=RecoveryBlocked`, `divergenceDetectedBy=ReplicaAudit`, `divergentGtid`, `divergentTransactionCount`, `divergenceComparedTo=<primary>`; `replication` often `Healthy` or `Lagging`.
- Warning Event `DivergentReplicaDetected`; WARN `divergence detected` with `detectedBy=ReplicaAudit`; `bloodraven_divergent_transactions{site} > 0`.
- Ordered update: `ordered update failed` with `<site> is divergent (N transactions the primary lacks); reclone or reconcile before the active site can be updated`, WARN `ordered update: active-site update stalled; standby is divergent`, or WARN `maintenance handoff refused; candidate has transactions the source lacks`. The active site keeps serving, unfenced, with its old spec. During the v1.6.0 upgrade itself this stall is expected on installs damaged by #202.
- Planned failover: `status.plannedFailover.result.reason=DivergentTarget` (refused before fencing, or rolled back from the lag wait with `rollback.reason=DivergentTarget`).
- After an emergency: `DivergentPromotion=True` condition and Warning Event `DivergentSitePromoted` (a divergent site is now primary).

### Diagnostic steps
1. Confirm the set independently, follower first:
   ```bash
   ./.agents/skills/bloodraven-doctor/scripts/gtid-audit.sh -n <ns> <group>   # exit 2 = DIVERGENT, 3 = UNKNOWN
   ```
   It reads the follower's `@@GLOBAL.gtid_executed`, then runs `SELECT GTID_SUBTRACT('<follower set>', @@GLOBAL.gtid_executed)` on the confirmed primary, and reports UNKNOWN (not clean) on any failed read, a non-writable primary, or a `server_uuid` change between the reads.
2. Decode what the transactions are, on the divergent replica, before anything destroys them:
   ```bash
   kubectl exec -n <ns> <replica-pod> -c mysql -- sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -N -e "SHOW BINARY LOGS"'
   kubectl exec -n <ns> <replica-pod> -c mysql -- sh -c 'mysqlbinlog --include-gtids="<divergentGtid>" --base64-output=DECODE-ROWS -vv /var/lib/mysql/<binlog files>' > errant-<site>.sql
   ```
   Keep `errant-<site>.sql` with the incident. A GTID UUID equal to the replica's own `@@server_uuid` means a local write on the replica; the old primary's UUID means writes the primary lost in a promotion (#202).
3. Ask the data owner which outcome is right. Treat the transactions as real data until proven otherwise: a GTID set cannot tell a stray `CREATE USER` from an order.

### Safe remediation
Pick one. Both end with the audit clearing the block on its own (INFO `divergence cleared: replica holds no transactions the primary lacks`, Event `DivergenceResolved`, `Degraded` back to `Healthy`) within about 30s, and a stalled ordered update then resumes without further action. Re-annotate a refused planned failover.

1. **Discard** (the transactions are not needed, or have been re-applied by hand): reclone the replica from the primary. The plugin builds the value, with the group's name and uid and the required `divergentGtid` prefix:
   ```bash
   kubectl bloodraven reclone <group> <site> -n <ns>
   # equivalent annotation: bloodraven.shipstream.io/reclone-site=<site>:confirm=<group>:uid=<group uid>:gtidPrefix=<first 8+ characters of the divergentGtid's source UUID>
   ```
   (`reclone-site=<site>:confirm=<group>:uid=<group uid>` is the cold form for a site with no recorded `divergentGtid`.) The replica is unavailable for the clone and the group has one copy less until it finishes.
2. **Keep** (the transactions belong in the primary's history): make the primary contain the set. Either replay the decoded events on the primary (review for conflicts first), or, when the transactions must not change the primary's data, commit one empty transaction per GTID on the primary:
   ```sql
   SET GTID_NEXT='<uuid>:<n>'; BEGIN; COMMIT;
   -- repeat for every GTID in divergentGtid, then:
   SET GTID_NEXT='AUTOMATIC';
   ```
   Empty transactions make the sets agree without moving the rows: the replica keeps rows the primary lacks. Use them only for transactions whose effects are absent from both, harmless, or already reconciled.

If an emergency failover promoted a clean site over a divergent one and the new primary was then fenced back by its own sidecar, the operator re-asserts it without holding the divergent peer's recorded `divergentGtid` against it (those transactions stay on the peer, which keeps its report). Anything the peer holds beyond its recorded set still blocks the re-assert: compare with `gtid-audit.sh` and resolve as above.

Do not:
- Force the update or the planned failover through (for example by editing status or repointing replication by hand): promoting the replica would make its extra history authoritative and the primary's newer writes collide with it.
- Expect replication restarts to fix it: thread health does not clear the block, and there is no setting to ignore divergence.
- Run maintenance on a replica with binlogging on. Use `SET SESSION sql_log_bin=0` for replica-local work.

### After an emergency promotion of a divergent site (`DivergentPromotion=True`)
The site was the only candidate left, and its extras are now the primary's history. A later divergent promotion is appended to the same condition (one record per line, newest last, the five newest kept); each also has its own `DivergentSitePromoted` Event. Review every set named in the condition with the data owner (step 2 above, on the new primary), then remove the condition (**break-glass, unsupported** — requires status RBAC):
<!-- bloodraven:break-glass-status-write:start -->
```bash
kubectl get mysqlfailovergroup <group> -n <ns> -o json | jq '.status.conditions | map(.type) | index("DivergentPromotion")'
kubectl patch mysqlfailovergroup <group> -n <ns> --subresource=status --type=json -p '[{"op":"remove","path":"/status/conditions/<index>"}]'
```
<!-- bloodraven:break-glass-status-write:end -->
The operator does not set it again for the same promotion.

---

## 34. Ordered update stalled on a pod that is not Ready (`OrderedUpdateStalled`)

The ordered update reaches MySQL through each site's `-internal` Service, which publishes not-ready addresses, so MySQL can answer and replicate while the pod is out of every application Service. A rolled site therefore counts as updated only when its new pod is also `Ready` (every container) and has been continuously for 30s, counted from the later of the pod's last transition to `Ready` and its newest container start (native sidecar init containers included). A crash-looping container passes its readiness probe between crashes, so a pod that is `Ready` at one moment is not enough. Before it rolls another site or hands off the active site, the operator checks again, by the same rule, that every site already running the new pod template is `Ready`, including the site it just rolled and one an earlier attempt rolled. A template that breaks pods stops at the first site it broke.

### Symptoms
- `Updating=True` with reason `OrderedUpdateStalled` (still updating, stopped); the message names the site, the pod and why it is not Ready, for example `site iad was updated but its pod mysql-<group>-iad-<hash> did not become Ready within 5m0s (sidecar not ready: crash looping, last exit code 1 (Error))` or `site iad already runs the new pod template but its pod ... is not Ready (...); not handing off the active site pdx`. A restarting container reads `crash looping, last exit code …` in every phase of its loop (back-off, running, `Ready` again for a few seconds, terminated), so the message stays the same across retries while the cause does.
- A Warning Event `OrderedUpdateStalled` with the same text, once per stall; operator log WARN `ordered update: stalled; site pod not Ready` (fields `site`, `pod`, `reason`, `error`) on every retry, about every 30s, sometimes after an `ordered update failed` carrying the same text.
- Argo CD shows the group **Degraded**. `Ready` may still be `True`: the active site keeps serving.
- The stalled site's pod is `NotReady` or crash-looping and, while not Ready, out of its Services. With a broken sidecar it also has no self-fencing. A crash-looping pod can show `Ready` for a few seconds at a time; that does not satisfy the update.

### Diagnostic steps
1. Read the cause from the condition message (`scripts/triage.sh` prints it), then look at the pod it names:
   ```bash
   kubectl get mysqlfailovergroup <group> -n <ns> -o jsonpath='{.status.conditions[?(@.type=="Updating")].message}{"\n"}'
   kubectl describe pod -n <ns> <pod>
   kubectl logs -n <ns> <pod> -c sidecar --previous   # or -c mysql, or the init container the reason names
   ```
2. `pod readiness unknown: ...` means the operator could not read the Deployment or its pods; check the API server and the operator's RBAC for pods and deployments. It does not roll on an unknown.
3. `pod not scheduled: ...` is a scheduling problem (zone selector, capacity, taints), not the template's containers.
4. `<container> not ready: ErrImagePull` or `ImagePullBackOff` means the node cannot pull that container's image (`spec.image` for `mysql`, `init` and `keyring-init`; the sidecar image; an extra container's). Read the registry's answer in the pod's events first (`kubectl describe pod`): an unknown tag or repository is not a credential problem. For a private registry, every Secret in `spec.imagePullSecrets` must exist in the group's namespace with type `kubernetes.io/dockerconfigjson` or `kubernetes.io/dockercfg` (a missing or mistyped one gets an `ImagePullSecretInvalid` Warning on the group), and together they must cover every registry the pod pulls from: a non-empty list replaces the default ServiceAccount's pull Secrets. The chart's `imagePullSecrets` cover only the operator, and `spec.backup.imagePullSecrets` only the group's Jobs and schedule CronJobs. Recovery differs from other stalls; see remediation step 2.
5. `pod Ready for less than 30s` means the pod is `Ready` but has not stayed so for 30s and no container restarted recently: it just started, or its readiness probe flaps. A stall with this reason clears on the next retry once the pod holds `Ready` for 30s. If it persists, watch the pod's `Ready` condition (`kubectl get pod <pod> -n <ns> -w`) for a flapping readiness probe. If the pod has been `Ready` for minutes, compare the node's clock with the operator's: the 30s are measured from times the node records, so a node clock ahead of the operator's delays the verdict by the difference.
6. Compare the rendered template with the previous one (`kubectl rollout history deploy/mysql-<group>-<site> -n <ns> --revision=<n>`) to find what the spec change altered: image, Secret references, probe paths, resources.

### Safe remediation
1. Fix the cause the pod reports: a missing or unreadable Secret, a wrong image tag, an invalid setting in the spec. A crash-looping container picks a fixed Secret up on its next restart; deleting the pod skips the back-off. The operator retries every 30s and resumes on its own once the pod has been Ready for 30s; the condition then returns to `NotUpdating` (INFO `ordered update: stalled site pod is Ready` when nothing was left to roll). A crash-looping pod that is briefly Ready between crashes does not clear it.
2. A site whose pod cannot pull its image is **not** re-rolled by a spec edit. mysqld never started there, so the site is no healthy replica, and the ordered update only rolls a follower that is one; correcting or reverting `spec.image` or `spec.imagePullSecrets` is recorded as drift and waits. The group keeps serving from the primary but has no failover target. Recover in place: make the image the failed pod already references pullable under the Secret names it already lists (create the missing Secret under that name, or put working credentials into it; `kubectl get pod <pod> -n <ns> -o jsonpath='{.spec.imagePullSecrets}'`). The kubelet retries the pull on its own (delete the pod to skip the back-off). Once the site is a healthy replica, the corrected spec rolls it like any other drift.
3. If the template itself is wrong in any other way, fix or revert the spec. The broken site then drifts again and the update rolls it like any other site.
4. Leave the active site alone: it was not rolled or fenced, and it keeps serving.

Do not:
- Restart the operator to push the update through: the new process repeats the same check on its first attempt.
- Change the update strategy to `Recreate` to get past it: that rolls every site at once onto the template that broke one.
- Promote the stalled site by hand: its pod is out of the application Services and, with a broken sidecar, cannot self-fence.

## 35. Deleted `MysqlBackup` stuck Terminating (artifact cleanup)

### Symptoms
- A `MysqlBackup` deleted by hand or by retention stays Terminating with the `bloodraven.shipstream.io/mysqlbackup` finalizer.
- `ArtifactCleanupFailed` or `ArtifactCleanupBlocked` Warning Events; `bloodraven_backup_artifact_cleanup_failures_total` rising.
- After an upgrade from an operator whose cleanup ran `cleanup.py`: old Terminating S3 backups with Failed `mysqlbackup-<name>-cleanup` Jobs (new cleanup Jobs are named `mysqlcleanup-<name>`; an old-named Job counts only if the backup owns it). That script needed `util.rmdump`, which MySQL Shell does not have, so S3 cleanup never worked. The new operator replaces those Jobs on its own; let it.

### Diagnostic steps
1. Read the cause and the recorded destination (`scripts/triage.sh` section 8 prints both):
   ```bash
   kubectl get mysqlbackup <name> -n <ns> -o jsonpath='{.status.conditions[?(@.type=="ArtifactCleanup")]}{"\n"}{.status.artifactStorage}{"\n"}'
   kubectl get pods -n <ns> -l bloodraven.shipstream.io/resource=backup-cleanup,bloodraven.shipstream.io/mysqlbackup=<name> \
     -o jsonpath='{range .items[*]}{.metadata.name}{" exit="}{.status.containerStatuses[0].state.terminated.exitCode}{" "}{.status.containerStatuses[0].state.terminated.message}{"\n"}{end}'
   ```
2. Reasons:
   - `CleanupFailed`: exit 75 (storage error), a crash, deadline, eviction or no recorded exit. A new Job runs 5 minutes after the failure.
   - `CleanupRejected`: exit 64. The message says why: missing credential keys, a refused path, a cross-bucket location, an invalid endpoint. A new Job runs 30 minutes after the failure.
   - `CleanupPending`: the pod cannot start; the message carries the waiting reason (`ImagePullBackOff`: the operator image must be pullable in the backup namespace with `spec.backup.imagePullSecrets`), or since when it has been unscheduled or `ContainerCreating` (check `kubectl describe pod` for `FailedMount`/`FailedAttachVolume`, typically a ReadWriteOnce claim attached on another node).
   - `ForegroundDeletion` / `OrphanDeletion`: deleted with `--cascade=foreground` (Argo CD's default prune) or `--cascade=orphan`; cleanup starts once the garbage collector has processed the backup's dependents.
   - `CleanupJobInvalid`: the recorded destination cannot be turned into a Job (unknown storage type, no bucket or claim recorded). No Job ran; find and delete the artifact by hand as for `DestinationMismatch`.
   - `CredentialsUnavailable`: the profile no longer has an S3 `credentialsSecretName`.
   - `OperatorImageUnset`: the operator cannot name its own image; check its Deployment.
   - `DestinationMismatch`: the recorded `status.artifactStorage.location` does not end in the backup name, is outside the recorded bucket or `/backups`, or differs from the producing Job's destination: storage type, location, bucket, endpoint, region, claim or passphrase key (checked while that Job exists). The same comparison fails a backup whose Job succeeded elsewhere (`Ready=False/DestinationMismatch`, phase `Failed`) and refuses a replacement Job built from a profile whose destination changed since launch (`Ready=False/BuildJobFailed`, "create a new backup").
   - Warning `ArtifactCleanupSkipped` "no recorded artifact destination" (not a blocked reason): a successful backup with no `status.artifactStorage` (every successful backup records one, so this is an edited status or a backup from an older operator). The finalizer is released and nothing is deleted; find the artifact from the producing Job's inputs and storage inspection, then delete it by hand.
   - `CleanupJobConflict`: a Job named `mysqlcleanup-<name>` exists but is not owned by this backup.
   - A new backup stuck `Pending` with `Ready=False/BackupJobConflict` (not a cleanup problem): a `mysqlbackup-<name>` Job it does not own exists, usually orphaned by an earlier same-name backup deleted with `--cascade=orphan`. Delete that Job if nothing owns it; the backup fails after 30 minutes otherwise.
   - `ProducerStopStuck` (Warning `ArtifactCleanupStalledProducerStop`): before releasing an abandoned backup (never succeeded, or its group or profile is gone) the operator stops the producing backup Job and waits for its pods; a pod has not stopped after 10 minutes, usually because its node is unreachable. The deletion stays held. A lost status update after the Job was created is recovered from the Job itself, running or failed. A never-succeeded encrypted backup's leftovers are read with `status.artifactStorage.passphraseSecretKeyRef` (the Secret the producing Job mounted), then the profile's. The cleanup Job has a third verdict for such a backup: exit 0 with `BLOODRAVEN_CLEANUP_SKIPPED: no backup stamp at <stamp key> names this backup, but <n> objects remain under <prefix>; nothing was deleted` (PVC: `... but <path> still exists; nothing was deleted`), WARN log `artifact cleanup skipped`. The finalizer is then released WITHOUT deleting the dump-key snapshot and a Warning `ArtifactCleanupSkipped` names the location, the stamp key and the kept snapshot Secret: the objects may be that backup's encrypted artifacts, so inspect and delete them by hand, and delete the snapshot only once none remain. A foreign stamp, or no stamp over an empty location, is still `BLOODRAVEN_CLEANUP_COMPLETE objects=0` (the snapshot is deleted).
   - `HeldByVerification`: a verification is still reading the artifact; see [playbook 36](#36-backup-kept-past-retention-or-deletion-waiting-on-a-verification).
   - `HeldByRestore`: a restore (`initFromBackup` or `restoreInPlace` with `backupRef`) of the group named in the message is still reading the artifact; see [playbook 36](#36-backup-kept-past-retention-or-deletion-waiting-on-a-verification).
3. Cleanup deletes from `status.artifactStorage` (captured when the backup ran), never from the live profile. A changed profile bucket, endpoint or claim does not move the delete; only credentials come from the current profile.

### Safe remediation
1. For `CleanupFailed`, `CleanupRejected` and `CredentialsUnavailable`, fix the cause (Secret keys, IAM `s3:ListBucket`/`s3:DeleteObject` on the prefix, endpoint reachability, the operator image pull) and wait. Retries never stop, and a credential rotated inside the same Secret is picked up by the next Job. A replacement starts only after the failed Job's pods are gone.
2. For `DestinationMismatch` and `CleanupJobInvalid`, find the artifact using the original Job inputs and storage inspection (see [playbook 13](#13-succeeded-backup-cannot-be-found-at-its-recorded-location)). Delete it by hand, then remove the finalizer:
   ```bash
   kubectl patch mysqlbackup <name> -n <ns> --type=json -p '[{"op":"remove","path":"/metadata/finalizers"}]'
   ```
3. For `ProducerStopStuck`, confirm the producer pod's node is down (`kubectl get node <node>`, the cloud console), then `kubectl delete pod <pod> -n <ns> --force --grace-period=0`. Never force-delete a pod on a live node: it may still be writing the location.
4. `ArtifactCleanupNothingFound` releases the finalizer without deleting anything. If the artifact should have existed, inspect the bucket or claim the backup actually used. A Warning `ArtifactCleanupSkipped` for an abandoned backup (`BLOODRAVEN_CLEANUP_SKIPPED`) keeps its dump-key snapshot: delete the leftover objects it names, then the snapshot.

Do not:
- Remove the finalizer while the artifact is still in storage: nothing will clean it up later.
- Edit `status.artifactStorage` to point cleanup somewhere else: the recursive delete would follow it.
- Delete a running cleanup Job to hurry it: the operator replaces only failed Jobs, after their pods are gone.

## 36. Backup kept past retention, or deletion waiting on a verification

### Symptoms
- A successful `MysqlBackup` outside its profile's `retention.keepLast`/`keepWithinDays` windows is not pruned, with `RetentionDeferred` Events. Without `RetentionDeferred`, it is not a hold: see [playbook 43](#43-backups-or-verifications-kept-or-deleted-against-expectation-retention).
- A deleted `MysqlBackup` stays Terminating with `ArtifactCleanup=False/HeldByVerification` or `HeldByRestore` and `ArtifactCleanupDeferred` Events.
- A deleted `MysqlBackupVerification` stays Terminating.
- The `RetentionDeferred` or condition message names "the restore of group <name>": a restore of that group reads the backup (steps 4 and 5).

### Diagnostic steps
1. List the holds on the backup and the verifications that reference it:
   ```bash
   kubectl get mysqlbackup <backup> -n <ns> -o json | jq '.metadata.annotations // {} | with_entries(select(.key | startswith("verification-hold.bloodraven.shipstream.io/")))'
   kubectl get mysqlbackupverifications -n <ns> -o 'custom-columns=NAME:.metadata.name,UID:.metadata.uid,PHASE:.status.phase,BACKUP_UID:.status.backupRef.uid,JOB:.status.jobName'
   ```
2. For each holding verification, check whether anything still runs:
   ```bash
   kubectl get job mysqlverify-<verification> -n <ns> -o jsonpath='{.status.conditions[*].type}{"\n"}'
   kubectl get pods -n <ns> -l bloodraven.shipstream.io/mysqlbackup-verification=<verification> -o 'custom-columns=POD:.metadata.name,PHASE:.status.phase,DELETING:.metadata.deletionTimestamp'
   ```
3. A hold is live while the verification is not finished, or while its Job is unfinished, or while any labelled pod is `Pending` or `Running`. A hold whose verification is gone counts only while that verification's pods still run. An unfinished verification that is not yet pinned holds every successful backup of its group and profile.
4. For a restore, list the restore holds on the backup and the restores in the namespace that name it (any group of the namespace can restore from it):
   ```bash
   kubectl get mysqlbackup <backup> -n <ns> -o json | jq '{uid: .metadata.uid, holds: (.metadata.annotations // {} | with_entries(select(.key | startswith("restore-hold.bloodraven.shipstream.io/"))))}'
   kubectl get mysqlfailovergroups -n <ns> -o json | jq -r '.items[] | [.metadata.name, (.status.restore.phase // "-"), (.status.restore.backupRef.name // .spec.initFromBackup.source.backupRef.name // "-"), (.status.restore.backupRef.uid // "-"), (.status.restoreInPlace.phase // "-"), (.status.restoreInPlace.backupRef.name // .spec.restoreInPlace.source.backupRef.name // "-"), (.status.restoreInPlace.backupRef.uid // "-")] | @tsv'
   kubectl get jobs,pods -n <ns> -l app.kubernetes.io/name=mysql-restore,bloodraven.shipstream.io/failover-group=<group> -o wide
   ```
5. A restore hold (value: the restoring group; key suffix: that group's `backupRef.holdID`) is live while the group's `status.restore` or `status.restoreInPlace` carries that `holdID` and is neither `Succeeded` nor `Failed`. Afterwards, or when the group is gone, it counts only while a restore Job of that group is unfinished or one of its restore pods is `Pending` or `Running`. A restore pinned to another `uid` than the backup's does not hold it (a same-name backup created later is not protected). A restore that has not pinned yet counts for the live `Succeeded` backup its `backupRef` names.

### Safe remediation
1. During a run this is expected; retention and cleanup resume on their own after the run stops (the hold release triggers a backup reconcile).
2. If a finished run still holds, it is usually a failed run kept by `keepOnFailure: true` whose pod is still running, or a pod stuck terminating on an unreachable node. Delete the verification (its finalizer waits for its pods) or resolve the stuck pod.
3. A verification that stays Terminating is waiting for its pods to be gone; it releases its hold and finalizer once they are.
4. A restore releases its hold on the group's first reconcile after it is `Succeeded` or `Failed` and its restore pods have stopped. A restore that never gets there keeps holding: a bootstrap restore waiting in `Pending` (seed not writable, archive binding not ready, or its Job's creation refused: `status.restore.message` starts "creating the restore Job failed: …"), or an in-place run waiting in `Preflight`. A backup deleted meanwhile stays Terminating, and the restore reads it once it can run: the hold was taken before the delete. The group's `status.restore.message` then ends with "MysqlBackup `<b>`, which this restore has pinned, is being deleted, and the deletion waits until this restore has ended". Fix what it waits for, delete the abandoned group (`spec.initFromBackup` cannot be removed), or remove `spec.restoreInPlace` (a run without a Job is cancelled). A hold left by a deleted group needs nothing: it stops counting once that group's restore pods are gone and the backup's reconciler removes the annotation within a minute.

Do not:
- Remove a `verification-hold.bloodraven.shipstream.io/*` annotation by hand while a pod of that verification runs, or a `restore-hold.bloodraven.shipstream.io/*` annotation while a restore pod of that group runs: retention or cleanup could then delete the artifact under it.
- Remove the verification finalizer to hurry deletion. The hold then stays on the backup; it stops counting once the pods are gone, but retention only notices on its next pass.

## 37. Planned failover left the source fenced

A planned failover ended `Failed` with `result.outcome: SourceLeftFenced`. Nothing was written to the target, and the run did not make the source writable again. Usually the source is read-only behind the run's fence. When the run did not prove its fence (the source stopped answering first, or the operator restarted before it recorded the fence), `message` says `source "<site>" left as it is` and what the run knows: the fence was sent but never read back, this run sent none, or an earlier operator process may or may not have sent it. Read the source's flags before assuming it is fenced.

### Symptoms
- `status.plannedFailover.result.outcome: SourceLeftFenced`; Warning Event `PlannedFailoverFailed`.
- `NoPrimary` when no other site is writable.

### Diagnostic steps
1. Read the run:
   ```bash
   kubectl get mfg <group> -n <ns> -o json | jq '{run: .status.plannedFailover | {runID, phase, sourceSite, targetSite, result, message, fence: (.fence // {} | {state, sourceServerUUID})}, lastFailover: .status.lastFailover, activeSite: .status.activeSite, marker: .metadata.annotations["bloodraven.shipstream.io/planned-failover-terminal"]}'
   ```
2. On every site: `SELECT @@GLOBAL.read_only, @@GLOBAL.super_read_only, @@GLOBAL.server_uuid, @@GLOBAL.gtid_executed;`.
3. Operator log for the run: `planned failover: named fenced source for re-assert` (the source was handed to the re-assert), and later WARN `re-asserting fenced promoted primary`.

### Safe remediation
Decide by `result.reason` and `result.warnings`:
1. **Another site is writable** (`ForeignWritable`, or a rollback that found a writable peer): that site is the primary. Never unfence the source; old-primary recovery repoints it as a replica. If you are not sure which site holds the newest data, escalate.
2. **`SourceLost`**: the source was unreachable; emergency failover takes over once the run releases its claim. Restore connectivity. If nothing failed over and the source comes back read-only, step 3 applies: the run named it.
3. **An attributable fence** (no `FenceNotAttributable` warning; for example `StatusStalled`, `ManagerUnavailable`, `SourceLost`, or a rollback that could not confirm the unfence within 30s), every site reachable, and `status.lastFailover.target` empty or the source: the topology manager re-asserts the source on its own, rate-limited by `failoverCooldown`. Wait for the re-assert. With a peer unreachable, the normal unreachable-plus-read-only promotion path decides. The fence is the run's on the server `fence.sourceServerUUID` names, whether `fence.state` reads `Applied` or only `Intended`. Two findings keep the re-assert from lifting it, and both are manual:
   - the source answers under another `server_uuid` (a replaced pod): operator log `planned failover: the fenced source is not the server the run's fence names; its fence is not lifted`. That server's fence is not the run's. Decide as in step 4;
   - the source lacks transactions a peer holds (`primary re-assert refused: peer has transactions the target lacks`, `recoveryState: RecloneRequired`): follow playbook 48, do not unfence it.
4. **Manual cases** (the run's message ends `check which site is writable; if none is, unfence the site with the most complete GTID set by hand (confirm no other site is writable first); re-annotate only once a site is writable`): `FenceNotAttributable`, `LegacyRunRefused`, `UnknownSite` (the source or target was removed from `spec.sites` mid-run; nothing was named), `AuthorityChanged` before `fence.state` was `Applied`, or `status.lastFailover.target` naming a site other than the source. The fence is not the run's to clear, and nothing in the operator will lift it. With explicit approval, after confirming no site is writable, unfence the site with the most complete GTID set (`SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF;`). Do not re-annotate a planned failover instead: with no writable site, admission waits with `waitReason: AuthorityUnsettled` and ends `NotStarted/AdmissionTimeout` after 2 minutes while writes stay refused. A planned failover can follow once one site is writable.
5. Verify `status.activeSite`, DNS and an application write.

Do not:
- Unfence the source while any other site answers `read_only=0`.
- Clear only `super_read_only`: the site stays `read_only=ON`.

## 38. Automation held after a planned failover (`AutomaticFailoverHeld`)

A planned failover may have written to its target and could not explain what it found (a foreign writable site, also one that answered writable and then stopped answering before the run confirmed; transactions outside the fenced set; a replication channel on a target the same operator process had made writable; a replaced server after a possible write or after the run's failover record was durable). Two findings that look alike do not hold. A target found replaced (read-only, nothing outside the fenced set, and either another `server_uuid` or part of the fenced set missing because its volume came back older) before the run's record was durable, by the operator process that sent the clear or by a restarted one (in its promotion attempt or its re-proof), with the source still holding the fenced set under the run's fence and every other promotable site answering read-only, rolls back (`TargetChanged`); without that evidence it holds with `ExecuteFailed`. A run also holds, whatever it sent, when its rollback finds the source writable without transactions it held (`SourceUnfenced`; see "The source lost transactions" below). A target found writable with its replication channel still configured, by a process that sent no clear or by a restarted one, was made writable by someone else: the run ends `SourceLeftFenced{ForeignWritable}` (playbook 37) and the topology manager adopts the writable target. It ended `ManualRecoveryRequired` and holds automation for the group instead of letting split-brain resolution pick a winner, which could fence the only holder of acknowledged writes.

### Symptoms
- `status.plannedFailoverHold` is set and the condition `AutomaticFailoverHeld=True`, reason `PlannedFailoverManualRecoveryRequired`, summarises it; `kubectl bloodraven status` summary ends `+held`. Argo CD shows the group `Degraded` (its health check reads `AutomaticFailoverHeld=True`). The deployment API answers `unstableReason: AutomaticFailoverHeld` (leases refused) for every form of the hold below.
- Or, when status writes had stalled, neither is set and only the `bloodraven.shipstream.io/planned-failover-terminal` annotation carries `"outcome":"ManualRecoveryRequired"`; it holds exactly the same (`triage.sh`: `held by the terminal marker only`). In this marker-only form Argo CD can still show the group `Healthy`, because its health check does not read annotations: check the annotation (or run `triage.sh`) rather than trusting Argo CD health.
- Dragonfly is held too: a failed Dragonfly master is not replaced, replicas are not re-attached, Dragonfly rollouts do not promote, and a snapshot-restore upgrade waits (Normal `DragonflyUpgradeDeferred`, `a planned failover run or automation hold owns the sites`) until the hold is acknowledged. A Dragonfly failure during the hold is a cache outage until the hold is acknowledged.
- Warning Events `PlannedFailoverManualRecoveryRequired`, then `PlannedFailoverHoldPersisted` every 10 minutes.
- Operator log `planned failover: automation held pending acknowledgement` (once per hold, not per pass) and, every poll, `cross-site action deferred: planned failover in progress`. Backups, schedules, verification, keyring work and pod labels keep reconciling during the hold.
- New planned-failover requests are refused with a `PlannedFailoverRejected` Warning (`ManualRecoveryPending`) and the annotation is removed. While `status.plannedFailover` shows the held run it stays there (the refusal is Event-only); otherwise the refusal is recorded as a `NotStarted/ManualRecoveryPending` block. A request refused during the hold never runs after the acknowledgement: re-annotate once the hold is cleared.

### Diagnostic steps
1. Read the hold:
   ```bash
   kubectl get mfg <group> -n <ns> -o json | jq '{hold: .status.plannedFailoverHold, condition: [.status.conditions[]? | select(.type == "AutomaticFailoverHeld")], run: .status.plannedFailover | {runID, sourceSite, targetSite, result, message}, marker: .metadata.annotations["bloodraven.shipstream.io/planned-failover-terminal"], ack: .metadata.annotations["bloodraven.shipstream.io/acknowledge-planned-failover-hold"]}'
   ```
   `hold` names the run (`runID`), its `reason`, `sourceSite`, `targetSite` and the `ambiguousSites` that were writable or unreadable. Read the run from there, not from the condition message. When status writes had stalled, a marker `{"schemaVersion":1,"runID":"<runID>","outcome":"ManualRecoveryRequired","reason":"<reason>"}` carries the same hold instead. `kubectl bloodraven status <group> -n <ns>` prints the same hold, read in all three forms, as an `Automation hold:` section: the run, its reason, sites and age, `Recorded by: the planned-failover-terminal marker only` for a marker-only hold, an acknowledgement already written (one for the held run, which the operator is processing: do not write it again; or one that `does not name the held run`), the acknowledgement command to run after the steps below (bound to the run with `--run-id`), and a marker of another run that holds once this hold is cleared.
2. On every site: `read_only`, `super_read_only`, `server_uuid`, `gtid_executed`, `SHOW REPLICA STATUS`. Run `gtid-audit.sh`.
3. Compare the source and the target both ways: `SELECT GTID_SUBTRACT('<target set>', '<source set>'), GTID_SUBTRACT('<source set>', '<target set>');`.

### The source lost transactions (`reason: SourceUnfenced`)
The hold's reason is `SourceUnfenced` and the run's `message` starts `the rollback found source "<site>" writable without transactions it held before (<gtid set>)`. The run did not cause this and wrote nothing that matters to it: its source restarted on older data under the same `server_uuid` (the volume came back older) and was then made writable (a pod that boots writable, or an external `read_only=0`). It is serving writes, and it issues the lost GTIDs again for other transactions. The originals were acknowledged before the fence; the target, or another site, holds the only copies.

- Operator log, ERROR `planned failover: rollback found the source writable without transactions it held`: `lostGtid` is the set; `fenceGtid`, `sourceGtid` and `targetGtid` are three of the sets that were compared. The rollback also reads every other site that answers (a disaster-recovery site, a reader), so `lostGtid` can name transactions that neither the fenced set nor the target shows: step 2's `gtid_executed` of every site tells which site holds them.
- GTID sets stop showing the loss once the source has issued as many transactions as it lost: step 3's `GTID_SUBTRACT` may then return nothing although the two sites hold different transactions under the same GTIDs. Trust the message and the log line, not a later comparison.
- The run sent nothing to the source and did not create or start the target's channel. If the target's channel was running all along (the run was still in its lag wait), stop it now, with approval: `STOP REPLICA;` on the target. It would skip what the source writes under the lost GTIDs.

Remediation, with approval for every step:
1. Do not reclone the target, or any site that holds the lost set, until the lost transactions are saved: `mysqlbinlog --include-gtids='<lostGtid>'` against that site's binary logs (a replica logs what it applies: every site runs with `log_replica_updates=ON`).
2. Decide which history stays. Keeping the source (it has served writes since): review the saved transactions and re-apply what still matters by hand, as new transactions; then reclone every site that holds the old ones from the source. Keeping the target's history instead: fence the source, make the target the primary by hand, and reclone the source.
3. Continue with steps 3 to 5 below (one writable primary, DNS, acknowledge).

### Safe remediation
Get explicit approval for every step; this is a data decision.
1. Choose the primary from the data: the site holding the transactions that must be kept. Preserve the other site's extra transactions (`mysqlbinlog --include-gtids=<extra set>`) before anything reclones it.
2. Fence every other site: `SET GLOBAL super_read_only=ON;`.
3. Make sure exactly one `PrimaryCandidate` site is writable and DNS points at it; the operator does not move DNS while the hold stands.
4. Acknowledge with the held run's id:
   ```bash
   kubectl bloodraven ack-planned-failover-hold <group> -n <ns>
   # or: kubectl annotate mfg <group> -n <ns> bloodraven.shipstream.io/acknowledge-planned-failover-hold=<runID>
   ```
5. Verify: `status.plannedFailoverHold` is removed and the condition turns `False` with reason `PlannedFailoverHoldAcknowledged`, the operator deletes the annotation, Event `PlannedFailoverHoldAcknowledged`, log `planned failover: hold acknowledged` then `planned failover: claim released` with `why=ack`. Old-primary recovery then repoints the fenced site, or reports divergence ([playbook 33](#33-a-healthy-replica-reports-divergent-transactions-or-an-ordered-updateplanned-failover-refuses-a-divergent-target)).

Do not:
- Acknowledge before the sites are resolved: the next poll acts on whatever state they are in.
- Delete the `planned-failover-terminal` annotation, `status.plannedFailoverHold` or the condition by hand to clear a hold that names a run; the acknowledgement clears them in a restart-safe order. The exception is a `True` condition without `status.plannedFailoverHold`: it names no run, no acknowledgement can match it, so remove it by hand after resolving the sites. The operator then releases the hold without a restart (log `planned failover: released an automation hold no durable record backs`, then `planned failover: claim released` with `why=orphanHold`).
- Expect `PlannedFailoverHoldAcknowledgmentIgnored` to clear anything: it means the value names the wrong run, no hold stands for the run it names, or the planned-failover claim is held for another run.

---

## 39. PITR archive identity refused (`ArchiveLegacy`, `ArchiveForeign`, `ArchiveCopy`, `ArchiveDescriptorMissing`, encryption, store)

### Symptoms
- `PITRArchiveReady=False` with an `Archive*` reason and a Warning `PITRArchiveNotReady`; `status.pitr.archive.state: Refused` with the same `reason`.
- `/archiver/status` on the refusing site: `archive.state: Refused`, `lastError` starting with the token (`PITRArchiveLegacy: archive … at s3://…: …; <procedure>`). The site uploads nothing; other sites may still be `Verified` or `AwaitingDescriptor`.
- Sidecar WARN `archive descriptor changed` when a descriptor that verified earlier no longer does.

### Cause
Every archive has a write-once plaintext descriptor `<prefix>/binlogs/archive.json` naming the source group (`namespace`, `name`, `uid`), an archive ID derived from that UID and the normalized destination, and the encryption mode with a passphrase `keyCheck`. A writer accepts it only when it names its own group's UID, an ID derived for its own destination, and its profile's encryption and key:

| Reason | Meaning |
|---|---|
| `ArchiveLegacy` | The prefix predates v1.7.0: version 1 manifests or other objects, no descriptor. Seen when a v1.7.0 group's PITR profile reuses a prefix an older group wrote. |
| `ArchiveForeign` | The descriptor names another group's UID: another group archives here, or this group was deleted and re-created under the same name (new UID). |
| `ArchiveCopy` | This group's UID but an archive ID for another destination: the profile points at a copy (a replicated bucket, a moved prefix, a changed endpoint spelling). Copies are read-only. |
| `ArchiveDescriptorMissing` | Version 2 manifests but no descriptor: it was deleted, or a replicated copy has not received it yet. |
| `ArchiveEncryptionMismatch` | The profile's encryption mode or algorithm differs from the descriptor's (encryption was enabled or disabled on an existing archive). |
| `ArchiveKeyMismatch` | The mounted passphrase does not verify the `keyCheck` (the passphrase or Secret key changed). |
| `ArchiveVersionUnsupported` | Descriptor or manifest from a newer release (a downgrade), or an unknown encryption mode. Also a damaged `archive.json`: undecodable, trailing data, wrong kind, a malformed field, source names outside Kubernetes bounds, or larger than 64 KiB; the message then reads `archive.json is damaged …` with the repair instead of "upgrade bloodraven". |
| `ArchiveStoreUnsupported` | The store does not enforce atomic create: the probe's second `If-None-Match: *` create succeeded or the header was rejected, or a PVC filesystem lacks `link(2)`. |

### Diagnostic steps
1. Read the observation and the per-site reports:
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{.status.pitr.archive}{"\n"}'
   scripts/sidecar-probe.sh -n <ns> <group> archiver
   ```
2. Read the descriptor (plaintext on every archive; it holds no secret):
   ```bash
   aws s3 cp s3://<bucket>/<prefix>/binlogs/archive.json - | jq .
   kubectl get mfg <group> -n <ns> -o jsonpath='{.metadata.uid}{"\n"}'
   ```
   Compare `source.uid` with the group's UID and `archiveID` with `status.pitr.archive.archiveID` and the sidecar's `BLOODRAVEN_PITR_ARCHIVE_ID`.
3. For `ArchiveStoreUnsupported`, check the store's conditional-write support (AWS S3, MinIO and RustFS 1.0+ support it; active-active multi-zone buckets do not certify it).
4. For `ArchiveKeyMismatch` / `ArchiveEncryptionMismatch`, compare the Bound binding (`status.pitrArchiveBindings[]`, `PITRArchiveBindingReady`) and the snapshot the pods mount with what the archive was written with (playbook 26). A Bound binding is never demoted by a sidecar report: a `KeyMismatch` against it means the descriptor was replaced. Do not print the passphrase.

### Safe remediation
- Most reasons need **a new prefix and a full backup**: change the active profile's `storage.s3.prefix` (or `pvc.subPath`), or select another profile in `spec.backup.pitr.profileName`, wait for the rollout, then take and verify a full backup. The first upload creates a new descriptor.
- `ArchiveLegacy`: the profile reuses a pre-v1.7.0 prefix. There is no in-place upgrade from v1.6.0; a v1.7.0 group archives to a prefix no older group used, so point the PITR profile at a new prefix. Keep the old prefix, backups, passphrase and the old cluster for older targets.
- `ArchiveDescriptorMissing`: restore `archive.json` from a bucket backup or, for a copy, from the source; never write a descriptor by hand (the ID and `keyCheck` are derived and a wrong one makes the archive foreign).
- `ArchiveKeyMismatch` / `ArchiveEncryptionMismatch`: with a Bound binding the pods already load the accepted key, so a profile edit cannot cause this (it shows as `PITRArchiveBindingReady=False/KeyChangeRefused` instead); the archive's descriptor was replaced. Before the binding is Bound, put the archive's original key and settings back, or start a new prefix. There is no in-place re-encryption. See playbook 26.
- `ArchiveStoreUnsupported`: move the archive to a store that enforces conditional writes.
- `ArchiveVersionUnsupported`: run the release that wrote the archive. For a damaged `archive.json`, restore the original object (bucket versioning, a copy of the archive) or point the profile at a new prefix; never write a descriptor by hand.

Do not delete `archive.json`, rewrite manifests, or point two groups at one prefix. A restored group must archive into its own prefix (`PITRArchiveDestinationShared` refuses the restore otherwise). The sidecar needs `s3:ListBucket`, `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject`.

### DR standby (`MysqlStandbyCluster`, Warning `PITRArchiveRefused`)

A standby only reads the source archive; there is no `MysqlFailoverGroup`, sidecar or `/archiver/status` on that side, and no target group may exist yet. The refusal shows on the standby:

1. Read the condition and the configured source:
   ```bash
   kubectl get mysqlstandbycluster <name> -n <ns> -o jsonpath='{range .status.conditions[?(@.type=="SourceConfigKnown")]}{.status} {.reason}: {.message}{"\n"}{end}'
   kubectl get mysqlstandbycluster <name> -n <ns> -o jsonpath='{.spec.source}{"\n"}{.status.discovered}{"\n"}'
   ```
   While the archive is refused, `status.discovered.latestDump` still names the dump but there is no `status.discovered.binlogArchive` (identity and window are published together or not at all): recovery is limited to the dump.
2. Check first whether the current destination is bound (`status.pitrArchiveBindings[]`, the entry whose `destination` matches `spec.source.s3`). Then read the descriptor at the source prefix (`aws s3 cp s3://<bucket>/<prefix>/binlogs/archive.json - | jq .`, with `spec.source.s3.bucket` and `prefix`) with the standby's credentials. Unbound: compare its encryption mode with `spec.source.decryption` (set: `Passphrase`/`AES-256-GCM` expected; unset: `None`). Bound: compare its `archiveID`, `source` and `encryption.mode` with the binding's; the scan reads with the binding's identity and key snapshot, not with `spec.source.decryption`.
3. By reason (the `SourceConfigKnown` reason is the token without `PITR`):
   - `ArchiveDescriptorMissing` on a replicated bucket: usually replication lag; wait, or copy `archive.json` from the source.
   - `ArchiveEncryptionMismatch` / `ArchiveKeyMismatch` with no binding for the destination: fix `spec.source.decryption` (Secret name and key) to match what the source archive was written with.
   - `ArchiveIdentityMismatch`, `ArchiveKeyMismatch` or `ArchiveEncryptionMismatch` whose message names a binding ("binding `<id>` accepted archive `<A>` … release the binding"): the standby reads with its bound key and expects the bound archive, and `archive.json` at the destination is now another one (another `archiveID`, or the same one re-created with a new key and `createdAt`). Confirm at the source that the archive was really re-created before you release; then release on the standby (the release keeps the old key snapshot, labelled released) and the same reconcile binds the new archive with `source.decryption`. An `ArchiveIdentityMismatch` without the hint is a manifest naming another archive next to the bound `archive.json`: the prefix mixes two archives; a release cannot help.
   - `ArchiveListFailed`: on an S3 403 grant `s3:ListBucket` to the standby's credentials; otherwise it is retried.
   - `ArchiveVersionUnsupported`: a newer source release (upgrade the standby's operator), or a damaged `archive.json` (restore it at the source or in the copy).
   - `ArchiveIdentityMismatch`, `ArchiveObjectInvalid`, `ArchiveLegacy`, `ArchiveHistoryReset`, `ArchiveUnsafeHistory`, `ArchiveUnreadable`: the source archive itself is the problem; work it from the source group with the sections above and playbooks 40 to 42. On a replicated copy, check the copy is complete before applying a permanent remedy (new prefix, quarantine): a manifest can arrive before the objects it lists.
4. `ScanIncomplete` ("manifest … was listed but is gone; rescanning") is transient.
5. A `Ready` standby can still name a stale dump. Source backups now write to `<prefix>/ns_<namespace>/<backup>/`; a standby operator from before that layout sees only dumps directly under the prefix, so after the source's operator is upgraded first it keeps publishing the last pre-upgrade dump as `latestDump`. Compare `status.discovered.latestDump.location` with the newest Succeeded source `MysqlBackup`'s `status.artifactStorage.location` (on the source cluster) before relying on the standby; if the standby is behind, upgrade its operator. A `latestDump` from an `ns_*` directory of another namespace means the prefix is shared by several groups: each group needs its own prefix.

**Standby archive binding** (`PITRArchiveBindingReady` on the standby, also the `Ready` reason when the first two conditions are `True`):

```bash
kubectl get mysqlstandbycluster <name> -n <ns> -o jsonpath='{range .status.conditions[?(@.type=="PITRArchiveBindingReady")]}{.status} {.reason}: {.message}{"\n"}{end}'
kubectl get mysqlstandbycluster <name> -n <ns> -o jsonpath='{range .status.pitrArchiveBindings[*]}{.id}{"\t"}{.reason}{"\t"}{.archiveID}{"\t"}{.encryption.keySecretName}{"\t"}{.destination}{"\n"}{end}'
kubectl get secrets -n <ns> -l app.kubernetes.io/name=mysql-pitr-key,bloodraven.shipstream.io/standby-cluster-uid=$(kubectl get mysqlstandbycluster <name> -n <ns> -o jsonpath='{.metadata.uid}') \
  -o 'custom-columns=NAME:.metadata.name,BINDING:.metadata.labels.bloodraven\.shipstream\.io/pitr-binding-id,RELEASED:.metadata.labels.bloodraven\.shipstream\.io/pitr-binding-released,DESTINATION:.metadata.annotations.bloodraven\.shipstream\.io/pitr-destination'
```

- `KeyChangeRefused` / `EncryptionChangeRefused` / `KeySourceRemoved`: the standby still reads the archive with its snapshot (`binlogArchive` is published); the DR Secret or `spec.source.decryption` changed or is gone. Put it back to the accepted key (copy it from the snapshot into the Secret if there is no other copy). A DR group restored from this prefix reads its own profile's Secret, so a wrong or missing DR Secret is a real DR risk even though the standby keeps working. Do not release: an archive has one key, so a release only leaves the destination unbound.
- `KeyMaterialLost`: the snapshot is missing or fails its check. The standby never re-creates it. Restore it from a backup of it; or, when `source.decryption` holds the original key (the message then says it opens the archive), release the binding: the next scan snapshots that key. Never delete a snapshot that fails its check.
- `KeySnapshotCreateFailed`: the API refused the new snapshot; the message carries the error (Secret quota, admission policy, RBAC). Fix that; the next scan retries.
- `Unknown/Authenticating`: no scan has verified the current destination's archive yet (work `SourceConfigKnown` above), or the binding was just released.
- Source rotated (new prefix at the source): change `spec.source.s3.prefix` (and `source.decryption`); the new destination binds on its first verified scan, and the old binding stays for restores into the pre-rotation history.
- Release: `kubectl annotate mysqlstandbycluster <name> -n <ns> bloodraven.shipstream.io/release-pitr-archive-binding=<id>:confirm=<name>:uid=<uid>`. Never refused, deletes nothing: the snapshots stay, labelled `pitr-binding-released=true`. Get the user's approval anyway: it lets the standby accept whatever key `source.decryption` holds now.
- Deleting a standby key snapshot (released or not) is the user's decision alone: once the source cluster is gone it may be the only copy of the archive key, and the deletion is irreversible. Never do it as part of a diagnosis.

See [Multi-cluster DR](../../../../site/content/docs/5.architecture/3.multi-cluster-dr.md) (Archive binding).

---

## 40. PITR unsafe history marker (`ArchiveUnsafeHistory`)

### Symptoms
- `PITRArchiveReady=False` / `ArchiveUnsafeHistory` and a Warning `PITRArchiveUnsafeHistoryDetected` (edge-triggered, besides `PITRArchiveNotReady`).
- A site's `/archiver/status` has a non-null `historyIntegrity{violation, detail, at}` and `lastError: PITRArchiveUnsafeHistory: <site> <violation> <detail>; this site's binlogs cannot certify history; start a new archive prefix and take a full backup`. Sidecar WARN `archive history unsafe`.
- Not to be confused with `PITRMysqlConfAccepted=False`/`PITRUnsafeSettingRefused` (Warning `PITRMysqlConfRefused`): the operator refused such a key in `spec.mysqlConf` and left it out of my.cnf, so no marker is set. Remove the key.

### Cause
PITR certifies history from binlog order and row images. At store init and every audit cycle each site checks: no replication filters (`performance_schema.replication_applier_filters` / `_global_filters`), no binlog filters (`Binlog_Do_DB`, `Binlog_Ignore_DB`), `binlog_format=ROW`, `binlog_row_image=FULL`, `replica_preserve_commit_order=ON`. On the first violation (`ReplicationFilter`, `BinlogFilter`, `BinlogFormat`, `BinlogRowImage`, `CommitOrder`) it persists the marker in its own manifest and stops uploading. The marker is permanent for that prefix; removing the setting never clears it. It removes every restore target that needs that site's bytes, including targets before the violation, since nothing proves which archived files the setting affected; a new prefix restores only targets after it. The operator refuses these options in `spec.mysqlConf` while PITR is enabled (`PITRMysqlConfAccepted`), so a marker means an out-of-band change: `SET GLOBAL`, a hand-edited my.cnf, a session in the pod. `replica-preserve-commit-order` is operator-owned (`ON`), so `CommitOrder` means something changed it at runtime (`SET GLOBAL`). When the check itself fails, `lastError` reads `history integrity: …` and no marker is set; fix the probe (privileges, connectivity).

### Diagnostic steps
1. Find the marked sites and the offending key:
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{range .status.conditions[?(@.type=="PITRArchiveReady")]}{.reason}: {.message}{"\n"}{end}'
   kubectl get mfg <group> -n <ns> -o json | jq '{group: .spec.mysqlConf, sites: [.spec.sites[] | {name, mysqlConf}]}'
   scripts/sidecar-probe.sh -n <ns> <group> archiver
   ```
2. On the site, confirm the live values:
   ```sql
   SELECT @@global.binlog_format, @@global.binlog_row_image, @@global.replica_preserve_commit_order;
   SELECT * FROM performance_schema.replication_applier_filters;
   SELECT * FROM performance_schema.replication_applier_global_filters;
   SHOW BINARY LOG STATUS;
   ```

### Safe remediation
1. Undo the out-of-band change (and remove any refused key from `spec.mysqlConf`); the persisted marker stays.
2. Point `spec.backup.pitr` at a new prefix and wait for the rollout.
3. Take and verify a full backup in the new archive.
4. Keep the marked prefix and its manifest as evidence. Do not edit the manifest to remove `historyIntegrity`.

---

## 41. Reissue risk: a server that could reissue archived GTIDs (`PITRArchiveReissueRiskDetected`)

### Symptoms
- A site's `/archiver/status` reports a non-empty `reissuableGtids`, with `lastError` "site `<s>`: server_uuid `<uuid>` no longer has archived transactions `<set>` that it issued (row `<name>` id `<id>`) and reuses their GTIDs when it writes; once the reused GTIDs are archived, every restore from this archive refuses PITRArchiveHistoryReset. Reclone this site before it is promoted (a clone starts with a new server_uuid); if it is already the primary, start a new archive prefix and take a full backup", and `PITRArchiveReady=False/ArchiverError` names the site.
- Warning `PITRArchiveReissueRiskDetected` on the group after a promotion: "site `<s>` was promoted while its archive holds transactions its server no longer has and issued under the server_uuid it still has: `<set>`. Its new writes reuse those GTIDs, and once they are archived every restore from this archive refuses PITRArchiveHistoryReset. Start a new archive prefix and take a full backup."
- The same Warning in its fallback form: "… holds N divergent/quarantined rows, and its sidecar has not reported whether its server can reissue their GTIDs …" (a sidecar image that predates `reissuableGtids`, or one whose audit had not evaluated its server yet).
- Later, the site's `lastError` reads "site `<s>`: verified GTID namespace reuse within `<set>` …" and restores from the archive fail `PITRArchiveHistoryReset`.

### Cause
A server reissues GTIDs when it lost transactions it had issued and still has the `server_uuid` it issued them under: its next write takes the lowest free number of that `server_uuid`, which the archive already holds for another transaction. The archive then holds two transactions under one GTID, and every reader refuses the whole archive. A clone gives its recipient a new `server_uuid`, so a site recloned after a lossy failover cannot reissue what it lost; its divergent rows are evidence only (playbook 27). The risk remains for a data directory restored from a snapshot or reset in place (`auto.cnf` kept), for a clone that did not rotate the `server_uuid` (Warning `CloneServerUUIDNotRotated`), and for a site cloned by an earlier release. The sidecar's history audit computes `reissuableGtids` every scan from the active and the quarantined rows of its own manifest (a quarantine moves only metadata, so a quarantined row's transactions can be reissued too) and keeps the record for that source when the numbers return, because the replacement transactions may still be in the active, unarchived binlog. The Warning fires when the active site changes (failover, planned failover, re-promotion, also after a `NoPrimary` interval on a group that has failed over before) to a site whose last archiver status reports a non-empty `reissuableGtids`.

### Diagnostic steps
1. Read every site's verdict:
   ```bash
   scripts/sidecar-probe.sh -n <ns> <group> archiver   # divergentRows, quarantinedRows, reissuableGtids, lastError
   scripts/triage.sh -n <ns> <group>                   # prints reissuableGtids= per site
   ```
   `reissuableGtids` `""` (triage: `none`) means the server cannot reissue anything, whatever `divergentRows` says. A set means it can. Absent (triage: `not-evaluated`) means the audit has no verdict: the server has no history yet (empty `gtid_executed`, a clone in progress, read-only with no replication channel), the sidecar's last maintenance pass could not evaluate the server (no audit has run since the sidecar started, the manifest or the server's state could not be read, or the manifest carries a recorded GTID reuse), or the sidecar image predates the field. A verdict is never kept from an earlier pass, so read `lastError` as well when it is absent.
2. Confirm the server's identity: `kubectl exec -n <ns> deploy/mysql-<group>-<site> -c mysql -- mysql -N -e 'SELECT @@server_uuid'` and compare it with the source UUID of the listed GTIDs. Check for `CloneServerUUIDNotRotated` Events and the site's last reclone (`kubectl logs -n <operator-ns> deploy/bloodraven | jq -c 'select(.msg=="starting bootstrap" and .source=="reclone")'`).
3. Check whether the reuse already reached the archive: fetch the plaintext `manifest-<site>.json` and read `epoch.resetReason` (`scripts/gtid-audit.sh -n <ns> <group> --manifest manifest-<site>.json` prints the divergent rows and records).

### Safe remediation
1. **The site is a replica** (the error stands, nothing reissued yet): reclone it, `kubectl bloodraven reclone <group> <site> -n <ns>`. The clone starts with a new `server_uuid`; on the next scans `reissuableGtids` becomes `""`, the error clears and the condition recovers. The divergent row stays as evidence. If the reclone raises `CloneServerUUIDNotRotated`, fix what it names (usually the site's pod has not rolled onto the current pod template yet) and reclone again. Do not promote the site before that.
2. **The site is already the primary** (the Warning fired, or the error stands on the active site): point `spec.backup.pitr` at a new prefix, wait for the rollout, then take and verify a full backup. Keep the old prefix and its backups for targets before the reissue; it stays usable only until a reissued GTID is archived there.
3. Quarantining the row does not remove the risk (`reissuableGtids` still lists its transactions), and neither quarantine nor acknowledgement clears a verified reuse.
4. A fallback Warning with `reissuableGtids` `""` on the promoted site is a false positive: nothing to do.

---

## 42. PITR refused: divergent history, lost at promotion, split brain, gap, order conflict or inversion, reuse

### Symptoms
A restore or verification fails with one of `PITRArchiveDivergentHistory`, `PITRArchiveSplitBrain`, `PITRArchiveGap`, `PITRArchiveOrderConflict`, `PITRArchiveOrderInversion` or `PITRArchiveNamespaceReuse`. The archive, the dump and the target were accepted; the archive does not prove a single history from the backup to the target.

### How the planner decides
- Λ is the history of the witness (the first archived transaction at or after T outside the backup B and `excludeGtids` X), or the archive head in latest mode.
- **D ⊆ X.** D is every archived transaction (active or quarantined row) committed after the backup's newest transaction and before T that is outside Λ ∪ B ∪ X. A non-empty D refuses `PITRArchiveDivergentHistory` and prints D (1 KiB; the full set is in the `pitr-download` log line `BLOODRAVEN_PITR_DIVERGENT_SET` and in `coverage.json`). Transactions before the backup's newest transaction never count.
- **Frontier.** The backup's newest commit is read from archived bytes; a member of B archived with a commit time after the dump finished means the GTID was reissued (`PITRArchiveNamespaceReuse`). Any downloaded copy, quarantined rows included, counts.
- **Anchors.** A witness w archived only as a replica copy is accepted when its predecessors are proven on its origin by a promotion record of that server that does not contain w and was observed more than δ (the fixed 5 s margin) before w committed (the whole record anchors), or by an archived origin file of that server (no margin: same server's binlog). An anchor is set aside when a later record of its site (a promotion or an incarnation `Reset` record) was observed no later than w's commit time + that record's `probeInterval` + δ, or when another server's promotion record observed between the anchor and w (±δ) does not hold w. A record that would anchor by time and whose confirmation (`gtidExecuted` plus `confirmedGtidAdded`) holds w although w committed after `confirmedAt` refuses the target outright, whatever the other copies and anchors say. A record that holds w, or that was observed within δ of w, anchors nothing: its promotion set (`promotionGtidExecuted`) and confirmation are recorded, and the planner does not anchor with them in this release (the promotion-record lag window still refuses). An accepted copy must then agree with its anchor: it follows everything the anchor holds, and every transaction it follows under the origin's `server_uuid` outside the promotion set of a promotion record of the origin observed more than δ before w (the anchor, or an earlier record) has no archived copy committed before that record's episode began (`observedAt` − `probeInterval`). A record without a promotion set dates nothing, so a GTID issued twice by a server that lost its binlog tail and rejoined by replication is not detected there. Clone bridge rows and file times play no part; `excludeGtids` sets no record aside and makes none an anchor, and waives a transaction in the copy checks.
- **Loss evidence (latest mode).** A head transaction g of any source is lost at a promotion record R when g committed more than δ before R was observed, R lacks g, g ∉ X, and g has an archived copy on a site other than R's. Commits after R, or within δ of it, are not evidence. The divergence audit's `divergent` rows (recorded by each sidecar, with no archiver error; playbook 27) are evidence too, and both are reported together. A record is never set aside: the refusal clears only when X holds every flagged transaction.
- **The marker.** Any row of a site with a history-integrity marker refuses `PITRArchiveUnsafeHistory` when the plan, witness or anchor needs it (playbook 40).

### Diagnostic steps
1. Read the refusal message in full; it names the sets, sites and files. Get the full D from the pitr-download log: `kubectl logs <job-pod> -c pitr-download | grep BLOODRAVEN_PITR_DIVERGENT_SET` (or the `pitr plan`/`download site binlogs` record, or `coverage.json` `divergent`/`lost`); latest-mode loss refusals print it too.
2. Correlate with failovers: `kubectl get mfg <group> -n <ns> -o jsonpath='{.status.lastFailover.time} {.status.lastFailover.target} {.status.lastFailover.promotionGtidExecuted}'`, operator Events, and each site's records and divergent rows. Fetch each plaintext `manifest-<site>.json` from the archive prefix and run `scripts/gtid-audit.sh -n <ns> <group> --manifest manifest-a.json --manifest manifest-b.json`: it prints each record (kind, `observedAt`, `probeInterval`), the active and quarantined divergent rows, and a candidate `excludeGtids` union. Prefer the exact set the refusal printed; never exclude anything in the dump's own GTID set (the `gtidExecuted` of the dump's `@.json`, which can hold more than `MysqlBackup status.gtidExecuted`).
3. On a replicated archive copy (DR), first check the copy is complete: a manifest can arrive before the objects it lists, so a missing or unreadable object, a `PITRArchiveNamespaceReuse` "cannot be read and verified", or a `PITRArchiveGap` naming an unreadable row may be replication lag. Wait for the named object to arrive, or compare with the source archive, before applying a permanent remedy (new prefix, quarantine, exclusion).
4. Classify:
   - **`PITRArchiveDivergentHistory` (timestamp)**: D was lost at a failover (in the old primary's archived tail, not in the new primary's promotion record), written on a replica (errant), or another branch of a split brain.
   - **`PITRArchiveDivergentHistory` "lost at the promotion of `<site>`" (latest)**: the newest archived state holds transactions the promoted site never had. Only a promotion record is this evidence: a writable episode whose sidecar was down for all of it leaves none, and a latest-mode run then restores the newest archived state (known limitation "Unrecorded writable episodes in latest mode"); a timestamp target is not affected. `coverage.json` `lost` lists the excluded transactions the records prove lost, also those in files the plan did not stage. A WARN `pitr loss report incomplete` in the `pitr-download` log (`rows`, `count`, `error`) means some archived files could not be read for that list only: the plan or refusal stands, and the list may lack transactions whose copies are in those files.
   - **`PITRArchiveSplitBrain` (latest)**: two archived heads each hold transactions the other lacks; the message lists each head's exclusive set. When a promotion record or the divergence audit proves part of them lost (an archived lost tail), the message also says "The heads include <set>, committed before <site> was promoted … they were lost at that failover" (one clause per failover when there are several) and the full set is in `coverage.json` `divergent` and `BLOODRAVEN_PITR_DIVERGENT_SET` (cut at 64 KiB with `...`; copy from `coverage.json` then): exclude that set, not the other branch. "The backup already holds <set> of them": the backup was taken during the lost tail; use an older backup with the whole set excluded. "the loss evidence is incomplete": files that date the loss could not be read (WARN `pitr loss report incomplete`); fix that before choosing exclusions. "the loss evidence was not evaluated": the Job's memory limit was too small for it. Two heads that remain after the set is excluded are two histories nothing proves lost: concurrent writers, an errant replica transaction, or a loss no promotion record shows; find out which before excluding a branch.
   - **`PITRArchiveGap`**: the history needs transactions no archived file holds: a quarantined row ("it is in quarantined row …"), or a tail that was never archived ("committed on `<site>` and never archived": a primary that died and never came back, or a site recloned before its tail was archived, which the Warning `PITRArchiveTailNotArchived` announces; playbook 46).
   - **`PITRArchiveOrderConflict`**: every transaction is archived but no archived binlog continues from the furthest state; needs commit orders no server produced.
   - **`PITRArchiveOrderInversion`**: two archived binlogs apply the same pair of GTIDs in opposite orders (both named, with their files); usually an errant transaction.
   - **`PITRArchiveNamespaceReuse`**: two copies of a GTID differ, a row that overlaps the history cannot be verified, or a GTID was reissued after the dump (a reclone kept `server_uuid`). "differs between `<site/file>` and `<site/file>` (…)" lists what differs: commit time, origin server, "one copy is empty", or "row changes differ: …". Row changes alone (same commit time and origin) mean one copy is not a faithful copy of the other. "row changes differ: they change different tables": the copies change other tables, or the same tables in another way or order; a repair transaction with other changes was injected under that GTID with `SET GTID_NEXT`, or one server applied only part of it. "row changes differ: the same tables with different row data": a repair with other values was injected, or the two servers' data had already diverged when they applied it (its before images differ). The message ends with both copies' effect digests (tables, encoding and row data parts). The comparison covers the copies the restore downloads and ignores the order of a table's rows (a replica logs the rows of a table without a primary key in its own order). It does not compare the row data of sites that encode the table differently (a column added or widened on one site first, a generated invisible primary key on one site, another `binlog_row_image`), so a rolling schema change does not refuse; it does not see a change that only rearranges a table's row bytes; and it skips statement and DDL text, transactions with `SAVEPOINT`/XA, partial JSON updates, tables with a `JSON` column, and copies that were not both downloaded.

### Safe remediation
- **"Retry" with a changed `pointInTime`** (or any other change to the restore or verification inputs) never edits the existing object. A verification's spec is immutable: create a new `MysqlBackupVerification`. `spec.initFromBackup` is fixed at creation: delete the never-bootstrapped group and create it again with the corrected block, after checking that `status.restore.phase` never reached `Succeeded`; delete it as in site docs Operations, "Deleting a group without losing backups" (foreground, after its own backups are gone) and re-apply only once its PVCs and backups are gone (site docs: Backup and restore, "A failed bootstrap restore").
- **Divergent history**: if D is history you mean to drop (the lost tail, the errant, the other branch), copy it into `pointInTime.excludeGtids` (restore or verification) and retry. Otherwise choose a target at or before the earliest time in D, or use a backup taken after the latest; a backup taken after a lossy failover needs no exclusion. A successful run reports `excludedDivergentTransactionCount` and a Warning `PITRDivergentHistoryExcluded`.
- **Split brain (latest)**: decide which branch the cluster kept and put the other branch's exclusive set into `excludeGtids`.
- **Gap**: un-quarantine a recovered row, or use a backup taken after the gap, or a target before it, as the message says. An unarchived tail cannot be recovered from the archive. The operator rotates the outgoing primary at a planned failover or ordered-update handoff and before a reclone, and a read-only site archives its writable-era tail; when that did not happen, see playbook 46.
- **Order conflict or inversion**: exclude the errant transaction the message names, or use a backup and an archive prefix that start after it. Do not edit binlogs.
- **Reuse**: start a new archive prefix and take a full backup (playbook 41 when a server that kept its `server_uuid` reissued GTIDs it had lost). Never delete or rename archived objects to force a plan.
- **Row changes differ**: no `excludeGtids` accepts one of the copies. Restore from a full backup taken later, once the backup's newest transactions are in binlog files after the two the message names (the planner then no longer reads them). Find out which site diverged before trusting it: compare the named transaction on both sites (`mysqlbinlog --include-gtids='<gtid>' --base64-output=DECODE-ROWS -vv <binlog>`; "different tables" shows as other `### INSERT INTO`/`UPDATE`/`DELETE FROM` targets, "different row data" as other values in the `@n=` lines), run `scripts/gtid-audit.sh`, and reclone the site whose data is wrong (playbook 33).
- After excluding transactions that are on the target history (for example a bad `UPDATE`), the result is not certified for them: check `pointInTime.onHistoryExclusions` and the Warning `PITROnHistoryTransactionsExcluded`, and inspect the affected rows.

## 43. Backups or verifications kept or deleted against expectation (retention)

### Symptoms
- More successful `MysqlBackup` CRs (and artifacts) remain than the profile should keep, with no `RetentionDeferred` Events. Check first for kept backups (`spec.retentionPolicy: Keep`, the `Retention` column): they are never pruned and do not count.
- Failed `MysqlBackup` or `MysqlBackupVerification` CRs disappear as soon as they finish, or Succeeded verifications vanish right after their run.

### How retention decides
<!-- bloodraven:allow-legacy-tokens:start -->

- It runs whenever a finished (`Succeeded` or `Failed`) backup or verification is reconciled, over the CRs of the same group and `spec.profileName` (labels are not used), skipping CRs already being deleted.
- A successful backup is kept when **any** rule keeps it: it is one of the newest `spec.backup.profiles[].retention.keepLast` (default 7, at least 1, so the newest successful backup is never pruned), or it completed within `keepWithinDays` (unset: no age rule). It is deleted only outside both, and then only when no verification may be reading it (playbook 36).
- Failed backups are capped by `keepFailed` (default 10), separately. An explicit `keepFailed: 0` keeps none: a failed backup is deleted once a newer backup of its schedule exists (its retry or the next run), and its leftovers go through artifact cleanup (playbook 35). That is configuration, not a fault. The latest failed backup of a schedule in `spec.backup.schedules` is never pruned, whatever `keepFailed` says, so `spec.backup.retry` can retry it and `status.backupSchedules` still reports it; the last backup of a removed or renamed schedule is pruned like any other. Under `keepFailed: 0` any other failed backup, an ad-hoc one included, is pruned two minutes after the operator records its verdict, or after an operator start, whichever is later (the grace lets `kubectl bloodraven backup --wait` read the verdict, also when the operator saw the Job finish late).
- Verifications use `verification.retention.keepLast` (default 30) for Succeeded and `keepFailed` (default 10) for Failed runs; `0` keeps none, two minutes after the operator records each run's verdict. They apply to hand-made verifications of the profile too.
- A backup whose profile is no longer in the group keeps every successful CR (only the default failed cap applies): no rules, no deletion.
- A backup with `spec.retentionPolicy: Keep` is skipped entirely: never deleted, successful or failed, and it takes no `keepLast` or `keepFailed` slot. Its `KeptPastRetention` condition says whether the last retention pass would have deleted it without the Keep (`True`/`RetentionPolicyKeep`) or not (`False`/`WithinRetention`); a Normal `KeptPastRetention` Event marks the turn to `True`. The condition is not refreshed by time passing. Setting it back to `Profile` ranks it by completion time again at that pass: outside the retention it is deleted, inside it can push the oldest other backup out. A kept backup does not hold PITR binlogs: once the archive prunes past it, a point-in-time restore from it fails closed (`PITRArchiveGap`, or `PITRNoArchivedReplay` / `PITRTargetNotCovered`) while its dump-only restore still works. An operator from before the field ignores the Keep entirely.
- There is no profile-wide "never prune" setting. Released manifests with `retention: 0` (or the profile-level `spec.backup.profiles[].retentionPolicy`, not the per-backup `MysqlBackup` field, with `count: 0` and `maxAgeDays: 0`) disabled pruning; that has no equivalent and must become an explicit `keepLast`.

<!-- bloodraven:allow-legacy-tokens:end -->

### Diagnostic steps
1. Read the effective retention (defaults are stored, so what you see is what applies):
   ```bash
   kubectl get mfg <group> -n <ns> -o json | jq '.spec.backup.profiles[] | {name, retention, verificationRetention: .verification.retention}'
   ```
2. List the profile's backups newest first, with phase, retention policy, `KeptPastRetention` and deletion state:
   ```bash
   kubectl get mysqlbackups -n <ns> -o json | jq -r '.items[] | select(.spec.failoverGroupRef.name=="<group>" and .spec.profileName=="<profile>") | [.status.completionTime, .metadata.name, .status.phase, (.spec.retentionPolicy // "Profile"), ((.status.conditions // [])[] | select(.type=="KeptPastRetention") | .status + "/" + .reason) // "-", (.metadata.deletionTimestamp // "-")] | @tsv' | sort -r
   ```
3. A backup outside both windows that stays with no `RetentionDeferred` Event: check that a finished backup of the same profile has been reconciled since the profile changed (a new backup finishing is enough), and that the CR names the profile exactly. One that is Terminating is in artifact cleanup (playbook 35), not retention.

### Safe remediation
- Change `retention` on the profile; it applies the next time a finished backup or verification of that profile is reconciled. To keep failed runs for investigation, set `keepFailed` above 0 (or omit it for 10).
- To keep one backup past the retention, set `spec.retentionPolicy: Keep` on it (`kubectl bloodraven keep-backup <backup>`). Releasing a finished kept backup (`--release --yes`) can delete it, or another backup, at once: a change that needs the user's approval, whatever `KeptPastRetention` says.
- Do not delete a held backup by hand to enforce retention (playbook 36), and do not delete backups to free the PITR archive faster than retention would: the binlog cutoff follows the oldest successful backup under the profile's retention (kept backups do not count).

## 44. A site workload is refused (`WorkloadSelectorMismatch`) or an internal payload is unreadable (`MetadataVersionUnsupported`)

### Symptoms
- `Degraded=True` with reason `WorkloadSelectorMismatch` and a `WorkloadSelectorMismatch` Warning Event naming a Deployment (`mysql-<group>-<site>`) or a Dragonfly StatefulSet (`<group>-dragonfly-<site>`). Spec changes no longer reach that site; its Services may have no endpoints when the old pods carry other label keys. The deployment API reports `unstableReason: WorkloadSelectorMismatch`.
- `Degraded=True` with reason `MetadataVersionUnsupported` and a Warning Event of the same reason naming `bloodraven.shipstream.io/planned-failover-terminal` or a deployment Lease (`bloodraven.shipstream.io/deployment-lease`). Lease requests fail while a lease record is unreadable. On a `MysqlBackupVerification`, `Verified=False/MetadataVersionUnsupported` ends the run.

### Diagnostic steps
1. Compare the live selector with what the message says the operator renders:
   ```bash
   kubectl get deployment mysql-<group>-<site> -n <ns> -o jsonpath='{.spec.selector.matchLabels}{"\n"}'
   kubectl get statefulset <group>-dragonfly-<site> -n <ns> -o jsonpath='{.spec.selector.matchLabels}{"\n"}'
   ```
   <!-- bloodraven:allow-legacy-tokens:start -->
   The operator renders `app.kubernetes.io/name`, `app.kubernetes.io/instance` and `bloodraven.shipstream.io/site`. A selector with `shipstream.io/site` is an object left by an earlier release; one with other keys was created by hand under the operator's name.
   <!-- bloodraven:allow-legacy-tokens:end -->
2. For `MetadataVersionUnsupported`, read the payload's `schemaVersion`. A higher number than this operator reads means a newer operator wrote it (a downgrade, or two operator versions running against one group):
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{.metadata.annotations.bloodraven\.shipstream\.io/planned-failover-terminal}{"\n"}'
   kubectl get leases -n <ns> -l bloodraven.shipstream.io/deployment-kind -o json | jq -r '.items[] | [.metadata.name, (.metadata.annotations["bloodraven.shipstream.io/deployment-lease"] | fromjson? | .schemaVersion)] | @tsv'
   ```

### Safe remediation
- **Selector mismatch.** The selector is immutable, so the operator never updates the object and does not retry in a loop. Delete the object and the operator re-creates it with the rendered selector:
  ```bash
  kubectl delete deployment mysql-<group>-<site> -n <ns>      # the PVC mysql-<group>-<site>-data is kept
  kubectl delete statefulset <group>-dragonfly-<site> -n <ns>
  ```
  Delete one site at a time, and never the active primary's Deployment while the other sites cannot take over: its MySQL pod stops until the new Deployment's pod starts. Prefer a planned failover away from the site first. The condition clears on the next reconcile after the object is re-created. A snapshot-restore Dragonfly upgrade never touches a refused StatefulSet: it waits (`DragonflyUpgradeDeferred`) while any site is refused, and a run in flight ends `status.dragonfly.upgrade.phase=Failed` with `reason=WorkloadSelectorMismatch` before its next SAVE, pod delete or image change; after the fix, retry it as for any failed run (playbook 4, steps 5 and 6; the retry steps are in the docs' Snapshot-restore upgrade section).
- **Unknown payload version.** Run the operator release that wrote it. A terminal marker naming a run with outcome `ManualRecoveryRequired` still holds automatic failover (fail closed): resolve the run and acknowledge it (playbook 38); any other terminal marker proves nothing and is ignored. A Lease record of an unknown version: once no deployment client uses it, delete the Lease; the refusal and its `Degraded` reason clear without an operator restart once the operator sees the Lease is gone. A refused verification: create a new verification.

Do not:
- Patch the selector of a refused workload (the API server rejects it) or edit a payload's `schemaVersion` by hand: a payload of a known version but foreign content can be read as proof.

## 45. Binary log rotation failed at a promotion, planned handoff or reclone (`promotion binlog rotation failed`)

### Symptoms
- Operator log WARN `promotion binlog rotation failed` (`site`, `durationMs`, `timedOut`, `error`) during an emergency failover, an ordered-update handoff or a planned failover. The promotion is unaffected: it went on with the same steps and succeeded or failed for its own reasons.
- WARN `outgoing primary binlog rotation failed` (same fields, plus `runId` for a planned failover or `candidate` for an ordered-update handoff): the same statement, sent to the fenced source of a planned handoff.
- INFO `planned failover: fenced source binlog not rotated` (`runId`, `site`, `reason`): a planned failover proved its fence on the source without sending the rotation, because only the pass that sends the fence and reads it back rotates. `reason` is `fenceReplyLost` or `fenceSentByEarlierProcess` (an operator restart mid-fence). The consequence and the remedy are those of a failed rotation.
- WARN `pre-reclone binlog rotation failed` (`site`, `durationMs`, `timedOut`, `error`): the same statement, sent to a site before its reclone. It is retried on every topology poll; if it is never acknowledged the reclone ends in playbook 46.

### Cause
The operator sends one best-effort `FLUSH BINARY LOGS`, bounded at 1 second (connection setup included), on a connection of its own:
- to the site being promoted, after `RESET REPLICA ALL` and before its writes are enabled, so everything it logged as a replica is in sealed files its sidecar can archive;
- to the fenced source of a planned failover or ordered-update handoff, so the last transactions it took as the primary are in a sealed file;
- to a site before `CLONE INSTANCE` wipes it (PITR enabled only).

A failed or timed-out rotation changes nothing else. The site's last binary log stays unsealed until the next rotation (`max_binlog_size`, a mysqld restart, a manual flush), so the PITR archive lags until then. The matching INFO lines (`promotion binlog rotated`, `outgoing primary binlog rotated`, `pre-reclone binlog rotated`) carry the measured `durationMs`.

### Diagnostic steps
1. Read the record:
   ```bash
   kubectl logs -n <operator-ns> deploy/bloodraven | jq -c 'select(.msg | test("binlog rotation failed$"))'
   ```
   - `timedOut: true` (`error`: `no answer within 1s; continuing without it`): the site or the path to it was slow at that moment. Check the site's load then (commit stalls, disk latency, a slow connection handshake across regions). The server may still have completed the rotation afterwards.
   - `error` containing `Error 1227` (`Access denied; you need (at least one of) the RELOAD privilege(s)`): the operator account lacks `RELOAD`. Check `SHOW GRANTS FOR CURRENT_USER()` as the operator account. `ALL PRIVILEGES ON *.*` includes it; `SUPER` does not.
   - A connection error (refused, TLS, authentication): the rotation uses its own connection, so compare with the operator's probes of that site at the same time.
   - `context canceled`: the pass or the topology manager stopped while the rotation was in flight.
2. Check whether the file has been sealed and archived since: `scripts/sidecar-probe.sh -n <ns> <group> archiver` prints each site's `tail` (`activeFile`, `newestSealedFile`, `state`, `pendingFiles`, `reason`); compare `tail.activeFile` with `SHOW BINARY LOG STATUS` on the site.

### Safe remediation
- Nothing is needed for the failover, handoff or reclone itself.
- To seal the file now, run `FLUSH BINARY LOGS` on the site that holds it (the new primary for the promotion WARN, the fenced former primary for the outgoing-primary WARN). The statement is not written to the binary log, creates no GTID and works under `super_read_only=ON`:
  ```bash
  kubectl exec -n <ns> <pod> -c mysql -- mysql -e "SHOW BINARY LOG STATUS; FLUSH BINARY LOGS;"
  ```
  Then confirm the upload: the site's `/archiver/status` reports `tail.state: Drained` with `tail.newestSealedFile` naming the file that was active, or (plaintext archives) `manifest-<site>.json` lists it under `files[].name`. A read-only former primary uploads its tail too; if it reports `tail.state: Blocked`, continue with playbook 46.
- Missing `RELOAD`: restore the operator account's documented grant (`ALL PRIVILEGES ON *.*`), or at least `GRANT RELOAD ON *.*` to it on the primary.

Do not:
- Restart mysqld or run `PURGE BINARY LOGS` to force a rotation, and do not treat this WARN as a failed failover.

## 46. A reclone started without its binary log tail archived (`PITRArchiveTailNotArchived`), or a read-only site does not archive its tail

### Symptoms
- Warning Event `PITRArchiveTailNotArchived` on the group: "site `<s>` is being recloned although its binary log tail was not confirmed archived in time: `<cause>`. CLONE wipes the site's binary logs; a point-in-time restore whose window needs transactions only they held refuses PITRArchiveGap."
- Operator log INFO `pre-reclone archive tail wait started` (`site`, `timeout`) followed by WARN `pre-reclone archive tail not archived` (`site`, `waitedMs`, `reason`) instead of INFO `pre-reclone archive tail archived`.
- Sidecar log WARN `binlog tail not archived while read-only` (`reason`, `pendingFiles`), and `/archiver/status` `tail.state: Blocked` on a read-only site.
- Later, a restore or verification refuses `PITRArchiveGap` with "committed on `<site>` and never archived".

### Cause
A read-only site's sidecar archives the tail of its last writable era: every unarchived sealed binlog up to the last one that holds a transaction its own server originated, never pure replica copies. It uploads only with a verified archive session, no history-integrity marker, no pending incarnation-reset record, and when the latest record in its manifest is a promotion record of the same server incarnation. `/archiver/status` reports the result in `tail{state, activeFile, newestSealedFile, pendingFiles, reason}`: `Drained`, `Pending` or `Blocked`. The state is about the index in which `activeFile` was the active file: compare `activeFile` with `SHOW BINARY LOG STATUS` before trusting `Drained` for a file sealed recently. A scan that could not read the index reports no file names. The block is absent until a scan has read the binlog index, and from older sidecars. A tail upload that fails sets `lastError` and `backlogFiles`, which stay set until a scan uploads the file or finds nothing left to upload.

Before a reclone (PITR enabled only) the operator reads that block (the baseline), sends the site one `FLUSH BINARY LOGS`, reads the name of the file the server writes afterwards (`rotatedFile` in the operator log), and waits for `tail.state: Drained` from a scan that saw the rotation: `tail.activeFile` is that file or a later one. A `Drained` that names an earlier file is a scan from before the rotation and does not count. The sidecar gets 2 minutes from the acknowledged rotation; an unacknowledged rotation is retried for 2 minutes, and the wait never lasts longer than 4 minutes. Then the operator clones regardless, and records the Event when the tail was not confirmed. The wait runs in the background: a site that does not answer does not slow failover detection. The cause in the message is one of:
- `the site's sidecar did not answer: …`: the sidecar was unreachable (playbook 31, `SidecarUnreachable`).
- `the site's sidecar reports no archive tail …`: no scan has read the binlog index yet, or the sidecar image predates the `tail` block.
- `FLUSH BINARY LOGS on the site was not acknowledged, or the name of the file it opened could not be read`: playbook 45 (`pre-reclone binlog rotation failed`; its `error` says which). `FLUSH BINARY LOGS on the site was not sent: …` means another topology change (a planned failover, an ordered update, a promotion) held the sites.
- `the site's sidecar has not reported a scan of the rotated binary log yet (its last scan saw <file> as the active file; the rotation opened <file>)`: the sidecar has not scanned since the rotation, or its scans name earlier files than the rotation opened (the binlog numbering started again after the rotation).
- `the site's sidecar last scanned with <file> as the active binary log, but the rotation opened <file>: the numbering of the site's binary logs started again …`: the sidecar's last scan before the rotation names the rotated file or a later one, so it is a scan of an earlier numbering (`RESET BINARY LOGS AND GTIDS`, a new data directory). The rotation is sent again until the sidecar has scanned the current files.
- `… which cannot be compared with <file> …`: the two names have different base names or no numeric suffix.
- `the status request to the site's sidecar or the rotation of its binary log did not return within 10s`: a call hung past its own timeouts.
- `the site's archiver still had N sealed binary log(s) to archive`: the upload did not finish in time (a large file, a slow store).
- `the site's archiver cannot archive the tail: <reason>`: `Blocked`. The reason is a failed upload (`lastError`), or a refusal: the site's latest record is not a promotion record (it was recloned or reset since it last wrote), it has no promotion record, the archive session is not verified, or a binlog file cannot be read (`read the header of mysql-bin.NNNNNN: …`; when the text names the keyring or an encrypted binlog, see playbook 49).
- `the site's sidecar runs no binlog archiver`: the pod has not rolled onto the PITR configuration. This one ends the wait at once. When the group's writers archive nothing either (PITR is being disabled, or enabled and the active site has not rolled yet) and the wait ran only because the recipient's Deployment may still run an archiver, the same answer ends it with INFO `pre-reclone archive tail wait skipped` and no Event.

### Diagnostic steps
1. Read the Event and the operator's records of the wait:
   ```bash
   kubectl get events -n <ns> --field-selector involvedObject.name=<group>,reason=PITRArchiveTailNotArchived
   kubectl logs -n <operator-ns> deploy/bloodraven | jq -c 'select(.msg | startswith("pre-reclone"))'
   ```
2. Read every site's tail now: `scripts/sidecar-probe.sh -n <ns> <group> archiver` (or `scripts/triage.sh`, which prints `tail=` per site). For a site that has not been recloned yet, `tail.reason` and `lastError` say what blocks it.
3. Decide which restore targets are affected. Only windows that need transactions that tail alone held are affected; the candidates are the transactions the site committed as the primary after its last archived binlog. Fetch the plaintext `manifest-<site>.json` and note its newest `files[].name` and time range (`scripts/gtid-audit.sh -n <ns> <group> --manifest manifest-<site>.json` prints the records). To test a specific target, run a `MysqlBackupVerification` with `pointInTime`; a `PITRArchiveGap` refusal lists the safe targets and backups. Targets served by a backup taken after the reclone are not affected.
4. If the reclone followed a lossy failover and the tail was archived (no Event), the recloned site's audit records its own tail row as divergent: `divergentRows` above 0, no `lastError`, `PITRArchiveReady` still `True` with the site named in its message. That is expected evidence (playbook 27), not a failure, and needs no quarantine. Only a site whose `/archiver/status` reports a non-empty `reissuableGtids` (its server kept its `server_uuid`) needs action: playbook 41.

### Safe remediation
- Nothing recovers a wiped tail. Take a full backup now and verify it, so later targets do not depend on it: `kubectl bloodraven backup <group> -n <ns>`.
- For a target inside the lost tail, use the safe targets or backups the `PITRArchiveGap` message names (playbook 42).
- Before recloning an old primary, check its tail first: `tail.state: Drained` means nothing is left to archive. For `Blocked`, fix the reason when it is fixable (store unreachable, archive session not verified, rotation not acknowledged). A site whose latest record is a reset record, or that has no promotion record, has no tail the archive accepts. A site with `binlog_encryption=ON` archives its tail like any other; when its reason is a decryption error, follow playbook 49 first.
- A tail that was archived with transactions the new primary never received makes restores across it refuse `PITRArchiveDivergentHistory` until they are in `excludeGtids` (playbook 42).

Do not:
- Delete or edit manifest rows, or copy binlog files into the archive by hand, to close a gap.

---

## 47. A cloned site kept its `server_uuid` (`CloneServerUUIDNotRotated`)

### Symptoms
- Warning Event `CloneServerUUIDNotRotated` on the group: "site `<s>` was cloned and kept its server_uuid `<uuid>`: the mysql container's launcher did not remove auto.cnf on the restart that installed the clone. …".
- Operator log WARN `clone recipient kept its server_uuid` (`site`, `serverUuid`) where a healthy clone logs INFO `clone recipient server_uuid rotated` (`site`, `previousServerUuid`, `serverUuid`). INFO or WARN `clone recipient server_uuid rotation not verified` (`reason`) means the operator could not read the value before or after the clone; it says nothing either way.
- Nothing else: the bootstrap completes, the site replicates and stays a failover candidate.

### Cause
`CLONE INSTANCE` does not copy `auto.cnf`, so a recipient keeps its `server_uuid` unless something removes that file before mysqld starts on the cloned data. The mysql container's `command` is the operator's launcher (a bash script that ends by running the image's entrypoint). On the start that installs a finished clone (`/var/lib/mysql/#clone/#replace_files` present, `#status_error` absent) it removes `/var/lib/mysql/auto.cnf`, mysqld generates a new `server_uuid`, and the recipient's own transactions start at `<new uuid>:1`. That is what keeps a recloned old primary from reissuing the GTIDs of transactions it lost at a failover (playbook 41). The operator reads `@@server_uuid` before the clone and after the restart, and reports an unchanged one. The launcher did not rotate because:
- the pod was created before the operator release that introduced the launcher (its mysql container has no `command`); it rolls with the group's pending update;
- `spec.image` starts mysqld in a way that bypasses the launcher;
- the launcher could not remove `auto.cnf` or read `#clone` (an unusual volume ownership or security context);
- with encryption at rest and an encrypted binary log, the clone was installed by a sealed pod (the keyring is read-only): a new `server_uuid` needs a new binary log encryption key, which mysqld could not store, so the launcher keeps the old identity on purpose. The operator keeps a recipient `Unsealed`/`Clone` until its clone's restart is confirmed, also across an operator restart, so this takes a lost hold (the `bloodraven.shipstream.io/clone-server-uuid` annotation removed by hand). With `coverage.binaryLog: false` a sealed pod rotates, unless `mysqld-auto.cnf` names `binlog_encryption`.

The Event does not need the operator that issued the clone: the pre-clone `server_uuid` is recorded in the group annotation `bloodraven.shipstream.io/clone-server-uuid` before `CLONE INSTANCE`, and a clone that finished after an operator restart is compared by the next operator (its next bootstrap of the site, or a poll). The annotation goes away when the clone has its outcome. An entry that stays means the site's clone is still copying, the site does not answer, or mysqld was killed during the copy (the site is then empty and needs a clone anyway).

An ordinary restart, a pod replacement and a clone that failed or was killed never change `server_uuid`; none of them raises this Event.

### Diagnostic steps
1. Read the Event and the operator's verdict:
   ```bash
   kubectl get events -n <ns> --field-selector involvedObject.name=<group>,reason=CloneServerUUIDNotRotated
   kubectl logs -n <operator-ns> deploy/bloodraven | jq -c 'select(.msg | startswith("clone recipient") or startswith("clone restart not confirmed"))'
   kubectl get mysqlfailovergroup -n <ns> <group> -o jsonpath='{.metadata.annotations.bloodraven\.shipstream\.io/clone-server-uuid}{"\n"}'
   ```
2. Check that the pod runs the launcher and read its line (it logs only on a start that finds a clone staged):
   ```bash
   kubectl get pod -n <ns> <pod> -o jsonpath='{.spec.containers[?(@.name=="mysql")].command[0]}{"\n"}'   # /bin/bash
   kubectl logs -n <ns> <pod> -c mysql | grep bloodraven-launcher
   kubectl get mysqlfailovergroup -n <ns> <group> -o jsonpath='{.status.conditions[?(@.type=="Updating")]}'
   ```
   `removed auto.cnf so mysqld generates a new server_uuid` is the healthy line. `WARNING: … NOT rotated` names the reason (the file could not be removed, `#clone` could not be read, the keyring is sealed). No line and no `command` means the pod has not rolled onto the current pod template.
3. Decide whether it matters now: `scripts/sidecar-probe.sh -n <ns> <group> archiver` and read the site's `reissuableGtids`. A set means the site lost transactions it issued under the `server_uuid` it still has (playbook 41). `""` means nothing can be reissued today; the site still should get a new identity at its next clone.

### Safe remediation
- Let the pending update finish (or fix the image or the volume ownership the launcher's line names), then reclone the site: `kubectl bloodraven reclone <group> <site> -n <ns>` (add `--cold` when it has no recorded divergence). The operator logs `clone recipient server_uuid rotated`.
- Until then, do not promote a site whose `reissuableGtids` is not empty. If it is promoted, follow playbook 41 (new archive prefix and a full backup).
- A custom `spec.image` needs `/bin/bash` and its entrypoint at `/usr/local/bin/docker-entrypoint.sh` or `/entrypoint.sh`, or `docker-entrypoint.sh` on `PATH`. Without one the mysql container exits with code 127 and `bloodraven-launcher: no MySQL image entrypoint found …` (the line names the remedy), the pod reads `mysql not ready: crash looping, last exit code 127`, and an ordered update stalls on that site with the primary untouched; under `updateStrategy.type: Recreate` every site crash-loops at once. Check an image with `docker run --rm --entrypoint /bin/bash <image> -c 'test -x /usr/local/bin/docker-entrypoint.sh || test -x /entrypoint.sh || command -v docker-entrypoint.sh >/dev/null' && echo ok`.

Do not:
- Delete `auto.cnf` by hand on a running or stopped site to "fix" the identity. On a site that was not just cloned, its own transactions are still in its `gtid_executed`, and a new identity on the primary starts a new archive incarnation. Reclone instead.
- Remove the mysql container's `command` or edit the Deployment: the operator renders it and rolls the pod back.
- Remove the `bloodraven.shipstream.io/clone-server-uuid` annotation while a clone has no outcome: the clone is then never checked, and with encryption at rest the recipient may be sealed before the restart that installs the clone.


## 48. A site lacks transactions it issued itself (`OwnTransactionsLost`, `recoveryState: RecloneRequired`)

### Symptoms
- Warning Event `OwnTransactionsLost` on the group: "`<site>` lacks N transactions it issued itself that `<other site>` holds (`<set>`); …". The rest of the message says which of two cases this is (see Cause): "replication cannot bring them back … The operator does not replicate or promote it and reclones it", or "the primary does not hold them either, so the site keeps replicating and is not recloned automatically; it is not promoted while `<other site>` holds them".
- A report can be over before you look: the operator's own reclone can finish within the poll that made the report, so no stored status ever showed it. The Events still record it: `OwnTransactionsLost` followed by Normal `OwnTransactionsLostResolved` "… it was recloned", and the log lines `own transactions lost` and `own transactions lost cleared: the site was recloned`. Nothing is left to do for such a report: the reclone made the site a copy of the primary, which holds the transactions. The cause of the older volume is still worth finding. The Event carries only the first 48 characters of the set and expires after about an hour; the whole set is in the `lostGtid` field of the WARN `own transactions lost` line, so capture it before the operator logs rotate.
- `status.sites[].recoveryState: RecloneRequired` with `lostGtid`, `lostTransactionCount` and `lostComparedTo` (the site that holds the transactions); `RecoveryPending=True` and `Degraded=True` with reason `OwnTransactionsLost`; `bloodraven_own_transactions_lost{site}` above 0; the deployment API reports `unstableReason: RecloneRequired`. `kubectl bloodraven status <group>` lists the set and the whole condition message under "Site reports".
- Operator log WARN `own transactions lost` (`site`, `lostGtid`, `comparedTo`, `serverUUIDs`, `detectedBy`, `remedy`), then, for a site that lacks what the primary holds, INFO `reclone requested for a site that lacks transactions it issued itself` and the usual `starting bootstrap` with `source=reclone`.
- A site that lacks what the primary holds is read-only and fenced. If it has no replication channel, none is configured; `sourceConvergenceReason: OwnTransactionsLost` on a site whose stopped channel is not restarted. A site whose report rests on another site keeps replicating.
- A site with `lostGtid` and `recoveryState: RecoveryBlocked` both lacks transactions it issued and holds transactions the primary lacks: playbook 2 or 33 applies first, and nothing is cloned over it automatically. WARN `automatic reclone not started: the check before the clone does not allow it` with `extraGtid` is the operator finding that when a clone was about to start.
- Warning `OwnTransactionsLostRecloneFailing`: the automatic reclone has failed three or more times in a row.
- A planned failover that ended `SourceLeftFenced` with operator WARN `planned failover: rollback leaves the source fenced, it lacks transactions it held` found the same condition on its source during the rollback (playbook 37 for the run; the source is then reported here). Its `lostGtid` is what the source lacks by the evidence of the fenced set, the target or any other site that answered. An ordered update that logged ERROR `maintenance handoff: source left read-only: …` left a restarted active site read-only for the same reason. ERROR `maintenance handoff: source is writable and no longer holds transactions it held before the handoff` is the same finding on an active site that came back writable: it is the primary, nothing fences it, the standby that holds the transactions reads `RecoveryBlocked`, and ERROR `the primary lacks transactions it issued itself, which another site holds` names the pair. Decide which history to keep (playbook 33 for the standby; to keep the standby's, stop writes, make it the primary by hand and reclone the former primary).
- With the primary lost: Warning `PromotionRefusedOwnTransactionsLost`, `Degraded` reason `NoPrimary` with "refusing to promote `<site>` (lacks transactions it issued itself; …)". WARN `primary re-assert refused: a peer holds transactions the target issued itself and lacks` is the same refusal for the last primary.
- A reported site that turned up writable beside another writable site: WARN `split-brain: fencing a writable site that lacks transactions it issued itself`. This also holds when `status.lastFailover.target` names the reported site. When every writable site carries a report nothing is fenced (`PromotionRefusedOwnTransactionsLost`): decide by hand.
- INFO `replica GTID audit: the follower lacks transactions under its own server_uuid that the primary holds, and its applier has not executed the primary's log that far yet; …`: not a report. The site's replication runs and it is behind; this is what a replay of its transactions onto the primary looks like. Nothing is reported unless the transactions are still missing once its applier has passed the primary's position.
- INFO `own transactions lost kept: the primary does not hold the transactions, the report stands until every other site has been compared`: a report that was restored after an operator restart, or made against a former primary, was compared with the primary and found clean there. It stays, as a report that rests on another site. If the stored report named the primary itself, it now names no site (`lostComparedTo` is empty): the primary is known not to hold the transactions.
- On an installed CRD from before this state existed, the site reads `recoveryState: RecoveryBlocked` with no `divergentGtid` and no `lostGtid`, and the operator logged WARN `status written with the values an older CRD accepts; the installed CRD is older than the operator` once. The conditions and Events still say `OwnTransactionsLost`. An operator that restarts on that status restores the report without its set (INFO `restored own transactions lost state from CR status without its set: the installed CRD is older than the operator`): the site stays out of promotion, the `RecoveryPending` message says the set was not stored, and the report ends once every other site has been compared and none holds transactions the site lacks. Apply the CRDs of the running release. With the CRDs applied such a report reads `recoveryState: RecloneRequired` with no `lostGtid` until it ends or a comparison finds the set again, and a further operator restart restores it from that (INFO `restored own transactions lost state from CR status without its set`).

### Cause
The site came back with fewer transactions than it issued: its volume came back older (a snapshot rollback, a restore outside the operator, `RESET BINARY LOGS AND GTIDS`), or a crash lost the end of the redo log and the binary log together. Another site still holds them. A MySQL replication receiver drops every event that carries the replica's own `server_id` (the filter is by `server_id`, not by `server_uuid`; verified on MySQL 9.7: the events never reach the relay log, `Retrieved_Gtid_Set` never lists them, both threads report `Yes`, no error). So replication never returns transactions the holder received from the site, and promoted under the same `server_uuid` the site would issue the same GTIDs for other transactions.

One exception matters for remediation: transactions that were applied on the primary from a decoded binary log (`mysqlbinlog | mysql`) keep their `server_uuid` and are logged with the primary's `server_id`, so every replica receives them, the site that issued them included (verified on MySQL 9.7). While such a replay runs, that site lacks transactions under its own `server_uuid` that the primary holds, and is only behind.

Two cases, told apart by who holds the transactions (`comparedTo` in the log line, the site named in the Event):

1. **The primary holds them.** The site has a hole replication cannot fill. The operator does not start its replication, does not promote it, and reclones it. It finds this when it compares a site with the primary: before it configures or restarts a site's replication, in the replica GTID audit (every 30 s per replicating site), before an ordered update starts a restarted site's replication, and when a clone is about to start. This comparison runs under every `server_uuid` the site has had (group annotation `bloodraven.shipstream.io/server-uuid-history`, because a site keeps its `server_id` across reclones and changes its `server_uuid` at each). For a site whose replication from the primary runs, the operator counts a deficit only once the site's applier (`Relay_Source_Log_File`, `Exec_Source_Log_Pos`) has executed the primary's binary log past the position at which the primary held the transactions (`SHOW BINARY LOG STATUS`): before that it may be lag. A site without a running channel is compared once.
2. **Only another site holds them** (a witness: a replica or disaster-recovery site that itself reads `RecoveryBlocked` because it holds transactions the primary lacks, or any site that answers while there is no primary). Against the primary the reported site lacks nothing, so it replicates normally; it is not promoted, because it would issue those GTIDs again while the witness holds the first ones. The operator finds this when the audit or recovery finds the divergent site, and when it chooses a promotion target with the primary gone. A witness counts only under a `server_uuid` of the site that no clone has superseded (the annotation records a `clone` entry when a clone is known to have installed, never for one that failed; a `server_uuid` the site is seen under after a `clone` entry is recorded again): what a site lacks of an identity it had before a clone, it gave up at that clone. A site listed in `status.restoreReclones.pending` is never a witness.

What ends a report: the site's reclone; for case 1, a clean comparison with the same primary; for case 2 (and for a report restored after an operator restart, or made against a former primary), one pass in which every other site of the group answers (the primary as the writable site, every other site read-only) and none holds transactions the site issued and lacks. The operator makes that pass every 30 seconds. A clean comparison with the primary alone does not end a case-2 report, and neither does a site that does not answer. A failed primary is a site that does not answer: no such report ends during a primary outage, and if the reported site is the only candidate there is no automatic failover until the primary returns (the last three items of Safe remediation are the ways out; no annotation overrides a report). `status.sites[].lostComparedTo` stores the holder, so the report survives an operator restart with it.

### Diagnostic steps
1. What the operator recorded:
   ```bash
   kubectl bloodraven status <group> -n <ns>
   kubectl get mysqlfailovergroup <group> -n <ns> -o jsonpath='{range .status.sites[*]}{.name}{": "}{.recoveryState}{" lost="}{.lostTransactionCount}{" "}{.lostGtid}{" divergent="}{.divergentGtid}{"\n"}{end}'
   kubectl get mysqlfailovergroup <group> -n <ns> -o jsonpath='{.status.conditions[?(@.type=="RecoveryPending")].message}'
   ```
   The `RecoveryPending` message names the site that holds the transactions (also in `status.sites[].lostComparedTo`) and says whether the operator is recloning the reported site, or why not ("automatic reclone waiting: …", or "the transactions are held by `<site>`, not by the primary").
2. Confirm on the servers (read-only): `./scripts/gtid-audit.sh -n <ns> <group>` prints `OWN TRANSACTIONS LOST` with the set for a follower that lacks transactions under its current `server_uuid` which the primary holds (case 1), and says whether that is proven (the follower's applier has passed the primary's position) or the follower has no running channel. It prints `BEHIND, NOT LOST (so far)` for a follower whose replication runs and whose applier has not reached the primary's position: wait and run it again. For case 2 it prints that the operator records `lostGtid` (with `lostComparedTo`) although the primary holds nothing the site provably lacks, and reports the witness as `DIVERGENT`. By hand, on the site: `SELECT @@server_uuid, GTID_SUBTRACT('<holder gtid_executed>', @@GLOBAL.gtid_executed)` and keep the intervals of the site's own uuid.
3. The recorded identities: `kubectl get mysqlfailovergroup <group> -n <ns> -o jsonpath='{.metadata.annotations.bloodraven\.shipstream\.io/server-uuid-history}'`. A lost set under a uuid the site no longer runs under means its volume came back from before a reclone. The uuid it runs under is `status.sites[].serverUUID` (the operator's last read) or `SELECT @@server_uuid` on the site.
4. Is an in-place restore unfinished? `kubectl get mysqlfailovergroup <group> -n <ns> -o jsonpath='{.status.restoreReclones}'`. Sites in `pending` hold the data from before the restore. They are never the right copy to promote or to clone from, whatever their GTID sets say.
5. Why the volume regressed is outside the operator: check the storage layer (snapshot restores, a PV re-bound to an older volume) and the site's mysqld log around its last start.

### Safe remediation
- Case 1, usually none: the operator reclones the site from the primary and the report ends (`OwnTransactionsLostResolved` with "it was recloned", INFO `own transactions lost cleared: the site was recloned`). Before the clone starts the operator fences the site and compares it with the primary once more; the clone runs only if the primary holds everything the site holds. With PITR the site's binary log tail is archived first (playbook 46 if that fails).
- Case 1, the automatic reclone is waiting (the `RecoveryPending` message says for what):
  - "the last automatic reclone did not complete" / "the last N automatic reclones did not complete": `Degraded` reads `BootstrapFailed` with the clone's error. Fix the cause (the `BootstrapFailed` row of the alert matrix). The operator asks again after 5, 10, 20, 40 and 80 minutes and then every 2 hours; the message gives the next time. To reclone now: `kubectl bloodraven reclone <group> <site> -n <ns> --cold`.
  - "an in-place restore holds the site": its reclone queue reclones the site (playbook 20).
  - "there is no confirmed writable primary to clone from": restore the primary first (below).
  - "another reclone is pending" / "another clone is running": it starts when that one ends.
  - "another topology change holds the sites": an ordered update, a planned failover or its automation hold. It starts when that ends (an automation hold needs its acknowledgement, playbook 37).
  - "the report was restored from status …" / "the report was made against `<site>` …": the operator has not compared the site with the current primary yet. It does within about 30 s once nothing holds the sites. With no writable site and the reported site being the recorded primary, the primary re-assert makes that comparison against every peer once all of them answer read-only: the report then either names the peer that holds the transactions, or ends (INFO `own transactions lost cleared: no site holds transactions the site lacks`) and the primary is made writable again.
- Case 2: no automatic reclone is coming. Resolve the witness, which is `RecoveryBlocked` (playbook 2 or 33). Reclone it to discard the transactions (the report on the other site ends within 30 s), or keep them: replay them onto the primary (`mysqlbinlog --include-gtids=… | mysql` on the primary). The primary logs them with its own `server_id`, so the reported site receives them by replication like every other replica; while the replay runs the operator reports nothing new about it (INFO `replica GTID audit: the follower lacks transactions under its own server_uuid …` once), and its report ends when it has applied them. Do not stop the reported site's replication during the replay: a site without a running channel is compared once, reported against the primary and recloned (harmless, but a full copy). Recloning the reported site instead also ends its report, because the clone gives it a new `server_uuid`: `kubectl bloodraven reclone <group> <site> -n <ns> --cold`. Until one of these happens the reported site is not a failover candidate, and an ordered update or planned failover onto it is refused with the same instructions.
- A report stays although the site it names was repaired. The report ends only when every other site of the group has answered in one pass: look for a site that is unreachable or not classified read-only (`status.sites[].state`), or another site that holds the same transactions (the report then moves to it: check `lostComparedTo`).
- The site that held the transactions is gone for good and the report stays. A report is evidence the operator had, and it is not dropped because a site stopped answering (a site with no report, by contrast, is promoted when no holder answers: silence is not evidence either way). A case-2 report ends by itself when every other site answers without the transactions; a site that was removed from `spec.sites`, or queued for a post-restore reclone, is not asked; a site that is merely unreachable keeps it. If the holder will not return, either remove it from `spec.sites` (case 2), or reclone the reported site if a primary exists, or follow the next item if none does.
- The primary is lost and the remaining site carries a report. The operator will not promote it. Prefer bringing the primary back: a case-1 site is then recloned from it. If the primary is gone for good, the site is the best copy left and you accept the loss of everything it lacks: first make sure no other site is writable and that the site is **not** listed in `status.restoreReclones.pending` (step 4); then stop its mysqld, remove `auto.cnf` from its data directory so it starts under a new `server_uuid` (this is the one case where that is right: under its old identity it would issue the lost GTIDs again), start it, and make it writable (`SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF`). The operator adopts the unique writable site. It records `OwnTransactionsLostSitePromoted` and drops the report only once every other site of the group is seen read-only; while the dead primary is still in `spec.sites` and does not answer, the adopted site stays reported (`RecoveryPending`: "the site was made writable without a reclone; the report stays until every other site is seen read-only"), so that it, not the old primary, is fenced if the old primary turns up writable. Remove the dead site from `spec.sites` to end that. Start a new PITR archive prefix and take a full backup afterwards (playbook 41).
- The recorded primary itself restarted without part of its history and a replica holds it (all sites read-only, the primary `RecloneRequired` compared with the replica): the operator elects nobody. Check step 4 first. If the replica is listed in `status.restoreReclones.pending`, it holds the data from before an in-place restore: do **not** make it writable (that undoes the restore, and the operator would then clone the restored primary from it); the operator does not report a restored primary on the evidence of such a site, so in that state look for another cause (playbook 20). Otherwise make the replica that holds everything writable by hand; the operator adopts it and reclones the former primary.

Do not:
- Configure or start replication by hand on a site that lacks what the primary holds (`CHANGE REPLICATION SOURCE`, `START REPLICA`). It will run without errors and never apply the lost transactions; the replica GTID audit reports it again.
- Inject the lost GTIDs as empty transactions on the site to make the sets equal: the site then claims transactions whose changes it does not hold.
- Replay a divergent replica's transactions onto the primary of a group that logs WARN `own transactions lost: the primary's binary log position could not be read` while the replicas replicate. The line means the primary will not report a position (its binary log is off, or the operator's account on the primary gets error 1227 for `SHOW BINARY LOG STATUS`): without the position the operator cannot tell lag from loss, reports the sites that issued those transactions and reclones them. Grant `REPLICATION CLIENT` first. (`SHOW REPLICA STATUS` needs the same privilege. An operator account that lacks it on the replicas too cannot read their channels, and then no loss is concluded for any replica until it is granted; the line is not logged in that case. A read that fails for a passing reason, such as a timeout, is retried and concludes nothing.)
- Remove the `bloodraven.shipstream.io/server-uuid-history` annotation or edit its `clone` entries: a site back on a volume from before a reclone is then compared under its current `server_uuid` only, and a recloned site can be refused as a failover target for transactions it discarded on purpose.
- Remove `status.sites[].lostGtid` by hand to make the site a failover candidate.
- Make a reported site writable while another site is writable: the operator fences it again.
- Promote, or clone from, a site in `status.restoreReclones.pending` to "get the lost transactions back" after an in-place restore. Those transactions were discarded by the restore.

---

## 49. PITR archiver cannot decrypt a binary log (encryption at rest)

On a group with `spec.encryptionAtRest` MySQL encrypts the binary log (`binlog_encryption=ON`) unless `coverage.binaryLog` is `false`. The sidecar decrypts each local binlog file with the binary log encryption key the file's header names, read from the site's keyring file (the file mysqld uses, mounted read-only into the sidecar), and archives the plaintext, exactly what a group without `binlog_encryption` archives. An encrypted file is read correctly or not at all: this playbook is for a file that is not, and for the report about an archive without encryption of its own.

### Symptoms
- `PITRArchiveReady=False` with reason `ArchiverError` and a Warning `PITRArchiveNotReady`; `status.pitr.message` reads `<site>: archive mysql-bin.NNNNNN: <text>`. Pods are Ready and applications are unaffected. `/archiver/status` of the writable site shows the same `lastError`, a rising `backlogFiles` and `consecutiveFailedScans`; sidecar WARN `archive binlog` with the text in `error`. The texts:
  - `the keyring does not hold the binary log encryption key the file names: MySQLReplicationKey_<server_uuid>_<n>`
  - `the binlog file is encrypted by MySQL (binlog_encryption=ON) and the sidecar has no keyring file to decrypt it with (BLOODRAVEN_KEYRING_FILE is not set)`
  - `encrypted binlog header version N is not supported (only version 1 is)`, or another text that starts with `encrypted binlog header:`
  - `the binlog file does not decrypt to a binlog with keyring key <key id> (magic …)`
  - `read the keyring file: …` or `the keyring file is not the JSON component_keyring_file writes`
  - `invalid binlog magic`, with `filesArchived: 0` or an archive that stops where binary log encryption began: the pod's sidecar predates the release that archives encrypted binlogs.
- `/archiver/status` of a read-only site: `tail.state: Blocked` with `reason` `read the header of mysql-bin.NNNNNN: <one of the texts above>` and WARN `binlog tail not archived while read-only`. A reclone of that site waits 2 minutes for its tail and then raises Warning `PITRArchiveTailNotArchived`.
- Sidecar INFO `promotion set not recorded` with `reason="read the header of mysql-bin.NNNNNN: …"` at a promotion; that promotion record has no `promotionGtidExecuted`.
- Separately, with archiving healthy: a Warning Event `PITRArchiveNotEncrypted`, and the `EncryptionAtRestReady` condition's message ends with `; the PITR archive (backup profile "<name>") has no encryption of its own: archived binary logs are protected only by what the store provides (archive through a profile that has spec.backup.profiles[].encryption, or encrypt the bucket or volume)`. Operator INFO `PITR archive of an encrypted group has no client-side encryption` with `profile`.

### Cause
By error text:
- **`the keyring does not hold the binary log encryption key the file names`**: on an unsealed site (first start, a clone, a keyring rotation) mysqld has not written the key to the keyring file yet; it passes within a few scans. If it stays, the file was encrypted under another keyring: a binlog file copied onto the volume from another server, or a volume paired with the wrong keyring.
- **`the sidecar has no keyring file to decrypt it with`**: the sidecar was started without `BLOODRAVEN_KEYRING_FILE`, which the operator renders only with `spec.encryptionAtRest`, yet the server wrote encrypted binlog files. `binlog_encryption` was turned on outside the operator.
- **`encrypted binlog header version N is not supported`** and the other `encrypted binlog header:` texts: the MySQL image writes an encrypted binlog file format this sidecar does not know. The reader knows version 1 (MySQL 8.0.14 through 9.7.4) and refuses anything else.
- **`does not decrypt to a binlog`**: the key the header names does not decrypt the file. A header read while `ALTER INSTANCE ROTATE BINLOG MASTER KEY` rewrote it passes on the next scan; a lasting error means the file or the keyring file is damaged.
- **`read the keyring file` / `not the JSON component_keyring_file writes`**: the keyring file is unreadable or not in the expected format. Check the site's keyring phase and the keyring playbooks first.
- **`invalid binlog magic`**: the pod runs a sidecar from before encrypted binlogs were archived (the pod has not rolled since the operator upgrade, or `spec.sidecar.image` pins an older image). That sidecar does not decrypt anything.
- **`PITRArchiveNotEncrypted`**: not a fault. The archive holds the plaintext of the binary logs, and the PITR profile has no `encryption`. The operator cannot see whether the store encrypts, so it reports the combination and does not refuse it.

A group that ran with encryption at rest and PITR before the release that archives encrypted binlogs archived nothing until the upgrade. After it, the sidecar archives the encrypted binlogs still on the data volume; the ones MySQL had purged (`binlog-expire-logs-seconds`, 14 days unless overridden) are a gap, and promotion records from before have no promotion set. A point-in-time restore that needs a purged binlog refuses `PITRArchiveGap`.

### Diagnostic steps
1. Confirm both features and the binary log setting:
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{.spec.encryptionAtRest.enabled} {.spec.encryptionAtRest.coverage.binaryLog} {.spec.backup.pitr.enabled} {.spec.backup.pitr.profileName}{"\n"}'
   kubectl get mfg <group> -n <ns> -o jsonpath='{range .status.encryptionAtRest.sites[*]}{.name} phase={.phase} binlogEncrypted={.coverage.binlogEncrypted}{"\n"}{end}'
   ```
2. Read the archiver: `scripts/sidecar-probe.sh -n <ns> <group> archiver`. Take the exact `lastError` (writable site) or `tail.reason` (read-only site) and match it against the list above. Any other `lastError` (storage, credentials, manifest) is playbook 31.
3. For `invalid binlog magic`, compare the sidecar image of the pod with the one the operator renders:
   ```bash
   kubectl get pod -n <ns> <pod> -o jsonpath='{range .spec.containers[*]}{.name}={.image}{"\n"}{end}'
   kubectl get mfg <group> -n <ns> -o jsonpath='{.spec.sidecar.image}{"\n"}'
   ```
4. For a missing key, check whether the site is unsealed (`phase` in step 1) and whether the error is still there a minute later. Then compare the key the error names with the server's identity (the key id holds the `server_uuid` of the server that wrote the file):
   ```bash
   kubectl exec -n <ns> <pod> -c mysql -- mysql -N -e "SELECT @@server_uuid, @@GLOBAL.binlog_encryption; SHOW BINARY LOGS"
   ```
5. For the `PITRArchiveNotEncrypted` report, read the profile:
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{range .spec.backup.profiles[*]}{.name} encryption={.encryption}{"\n"}{end}'
   kubectl get mfg <group> -n <ns> -o jsonpath='{.status.conditions[?(@.type=="EncryptionAtRestReady")].message}{"\n"}'
   ```

### Safe remediation
- `invalid binlog magic`: let the pod roll onto the current sidecar image (finish the ordered update; remove or raise a `spec.sidecar.image` pin). The new sidecar archives the encrypted binlogs still on the volume.
- A missing key on an unsealed site: wait. One that stays on a sealed site, or that names another server's `server_uuid`: the file does not belong to this keyring and cannot be archived. Do not delete it by hand; it stops blocking once MySQL purges it. Take a full backup on the primary so later targets do not depend on it.
- An unsupported header version or field: report it with the MySQL image tag and the error text. Until a sidecar that reads the format is released, `spec.encryptionAtRest.coverage.binaryLog: false` makes MySQL write plaintext binary and relay logs (tablespaces, redo and undo logs stay encrypted). It rolls every site and narrows the encryption claim, so it is the owner's decision; the unreadable files written before still fail until MySQL purges them.
- No keyring file: find out how `binlog_encryption` came to be on (`SELECT * FROM performance_schema.persisted_variables`). The supported way to encrypt the binary log is `spec.encryptionAtRest`.
- After any of these, and after the upgrade of a group that ran with both features before: wait for `PITRArchiveReady=True`, then take a full backup. Point-in-time restores are possible from that backup on; windows that cross binlogs that were never archived stay unrestorable.
- `PITRArchiveNotEncrypted`: if the store encrypts the archive (bucket encryption, an encrypted volume) and the owner relies on that, nothing needs to change; the message stays. To encrypt client-side, `encryption` cannot be added to a profile that already archives: admission rejects the edit, and an edit it cannot see is refused at reconcile (`PITRArchiveBindingReady=False`/`EncryptionChangeRefused`, Warning `PITRArchiveEncryptionChangeRefused`). Follow the rotation procedure of the backup encryption docs: create a passphrase Secret, add a new profile with a new prefix (or sub-path) and `encryption`, switch `spec.backup.pitr.profileName` to it (the sites roll once), wait for `PITRArchiveBindingReady=True`, then take a full backup. Keep the old prefix for as long as restores from the old history are needed; it remains unencrypted.

### What NOT to do
- Do not copy binlog files into the archive by hand or edit the manifest: restores verify every object against its manifest row, and `mysqlbinlog` cannot read an encrypted file (`Reading encrypted log files directly is not supported`).
- Do not run `SET GLOBAL binlog_encryption=OFF` or `SET PERSIST` it: the operator owns the setting, the launcher reads a persisted value on a clone's restart, and the next pod restart restores the `my.cnf` value.
- Do not run `ALTER INSTANCE ROTATE BINLOG MASTER KEY` to clear an error. The operator never issues it and a sealed site refuses it; it does not change what the sidecar can read.
- Do not edit, replace or copy the keyring file, and do not restart sidecars or change the archive prefix to clear a decryption error.
- Do not add `encryption` to the bound profile in place or edit its Secret: the change is refused and the condition stays `False` until it is reverted.
- Do not try to disable `spec.encryptionAtRest`: admission refuses turning it off.

## 50. Pods did not roll after an operator upgrade, or the paced rollout is halted

### Symptoms
- After an operator upgrade some or all groups still run the previous release's pods (no launcher `command` on the mysql container, the old sidecar image), and no ordered update started for them.
- A spec change that should restart a group's pods (`spec.image`, MySQL configuration) is accepted and nothing rolls.
- `status.rollout.phase` is `Pending`, `Stalled`, or absent on every group; alerts `BloodravenRolloutStalled`, `BloodravenRolloutPendingTooLong` or `BloodravenRolloutRecordNotStored`; Events `RolloutStalled`, `RolloutDeferred`, `RolloutRecordNotStored`.

### Cause
The operator rolls a pod change that its own release causes (a new launcher, a pod render change, a new default sidecar image) one failover group at a time. Each site Deployment and Dragonfly StatefulSet carries `bloodraven.shipstream.io/rendered-by`, the release that last wrote its pod template. A workload another release wrote, whose template the running operator would change, is written only once the group is admitted in `status.rollout`. The drift check reads the same record, so an unadmitted group starts no ordered update. Consequences that look like faults and are not:
- Waiting groups keep their old pods. That is the design: one group holds the slot at a time, in namespace and name order, with a soak (`rollout.soak`, 1m) between groups.
- While a group waits, spec changes that restart its pods wait with it, together with the site ConfigMaps.
- A group that is not stable (not `Ready`, a restore, a planned failover, an ordered update, `AutomaticFailoverHeld`) is passed over (`Pending` / `GroupNotStable`) and is never admitted on its own while it stays unstable.
- A group whose roll started and cannot finish keeps the slot (`Stalled`). Every other group reports `Pending` / `RolloutHalted`. A bad release stops at that first group.
- With a `MysqlFailoverGroup` CRD older than the operator the API server drops `status.rollout`, no admission can be stored, and no group is rolled at all.

Not held by the pacer: a change that comes from the group itself on a workload the running release already wrote, a new site's Deployment, and the restart of a clone recipient under encryption at rest (`unsealReason: Clone`).

### Diagnostic steps
1. Read every group's record:
   ```bash
   kubectl get mysqlfailovergroup -A -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name}{"\t"}{.status.rollout.phase}{"\t"}{.status.rollout.reason}{"\t"}{.status.rollout.message}{"\n"}{end}'
   ```
   `scripts/triage.sh` prints the same record for one group as `Paced rollout:`, and `kubectl bloodraven status <group>` as `Rollout:` while it is not `Complete`.
2. No group has a record although pods should roll: check the CRD and the operator.
   ```bash
   kubectl get crd mysqlfailovergroups.shipstream.io -o yaml | grep -c 'rollout:'      # 0 = CRD older than the operator
   kubectl get events -A --field-selector reason=RolloutRecordNotStored
   kubectl logs -n <operator-ns> deploy/bloodraven | jq -c 'select(.msg | startswith("paced rollout"))'
   ```
   `paced rollouts are disabled (BLOODRAVEN_ROLLOUT_PACING)…` at operator start means `rollout.pacing=false`: nothing is paced and `status.rollout` is not written. No `paced rollout: pacer started` line means this pod is not the leader or the operator predates pacing.
3. One group is `Stalled`: that group is the problem, not the waiting ones. `reason: OrderedUpdateStalled` copies the `Updating` condition's message (site, pod, cause): continue with [playbook 34](#34-ordered-update-stalled-on-a-pod-that-is-not-ready-orderedupdatestalled). `reason: StallTimeout` lists what is outstanding after `rollout.stallAfter` (30m): workloads not rolled yet, rollouts not finished, or why the group is not stable (a handoff that keeps being refused: playbooks 23 and 33).
4. Groups are `Pending` and none is `Rolling` or `Stalled`: read each reason. `GroupNotStable` names the unstable reason in the message; `NotStarted` follows a `RolloutDeferred` Event whose message says what held the group after it was admitted.
5. Compare a workload's renderer with the record when in doubt:
   ```bash
   kubectl get deploy -n <ns> -l bloodraven.shipstream.io/failover-group=<group> -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.metadata.annotations.bloodraven\.shipstream\.io/rendered-by}{"\n"}{end}'
   kubectl get mysqlfailovergroup <group> -n <ns> -o jsonpath='{.status.rollout.renderer}{"\n"}'
   ```
   A Deployment whose annotation equals the record's `renderer` was written by the running release.

### Safe remediation
- **CRD older than the operator**: apply the CRDs of the release the operator runs with server-side apply. The rollout starts within seconds. Never apply v1.7.0 or later CRDs to a cluster that still runs v1.6.0.
- **Stalled, cause in the group** (a custom `spec.image` without `/bin/bash` or the entrypoint, an unschedulable pod, a divergent standby): fix the group. It is admitted, so its spec changes are not held. When its roll completes the next group is admitted after the soak.
- **Stalled, cause in the release**: roll the operator back to the release that ran before. Waiting groups then have nothing to roll; the groups already rolled are rolled back one at a time, the stalled one first. A rollback to v1.7.0, which has no pacing, rolls them back at the same time.
- **Stalled, cause in the group, no fix soon**: `kubectl annotate mysqlfailovergroup <group> -n <ns> bloodraven.shipstream.io/rollout-release-slot=true` lets the next group be admitted. The group's own roll continues and its record stays `Stalled`. Remove the annotation when it has completed.
- **One waiting group must roll now** (a spec change waits, or the group is never stable): check the group first, then `kubectl annotate mysqlfailovergroup <group> -n <ns> bloodraven.shipstream.io/rollout-admit=true`. This admits it outside the queue, past a halt and without the stability check. Remove the annotation when the roll has completed: while it is set every later release rolls this group without waiting, and the operator reads the key, not the value.
- **Every group must roll now**: `helm upgrade … --reuse-values --set rollout.pacing=false` rolls every group with a pending change at once. State the blast radius before proposing it: an ordered update with a handoff in every `OrderedUpdate` group at the same time, every site of every `Recreate` group restarted together.

Do not:
- Edit `status.rollout` or the `rendered-by` annotation by hand, or patch a site Deployment to "push" the new template: the operator reverts workloads and decides on the record.
- Delete pods to make them pick up the release: a pod is recreated from the Deployment's template, which has not changed.
- Use `rollout-release-slot` or `rollout.pacing=false` while it is unknown why the first group stalled. If the release is the cause, the next groups fail the same way.
- Switch a group to `Recreate` to get it past a stall: every site then restarts together.

## 51. The operator does not start: the CRD check refuses, or objects still need the storage migration

### Symptoms
- The operator pod is in `CrashLoopBackOff` right after a chart upgrade, and its log ends with ERROR `refusing to start`.
- `kubectl get` on a Bloodraven kind prints `Warning: shipstream.io/v1alpha1 … is deprecated`.
- A CRD update is refused with `status.storedVersions[…]: Invalid value: "v1alpha1": must appear in spec.versions`.
- Groups carry a `NewerCRDDetected` Warning Event.
- The operator logs WARN `CRD check: owner references name an old API version` (the leader, shortly after it starts), or WARN `CRD check: owner references could not be checked`.

### Cause
From v1.8.0 on every Bloodraven CRD serves `shipstream.io/v1beta1` (stored) and the deprecated `v1alpha1`, with one schema. Before it starts any controller, the operator compares the installed CRDs with the ones it was built with and validates every object of the five kinds against the installed schema:

- A CRD that is missing or **older** than the operator needs refuses the start. This is a chart-only `helm upgrade`: Helm does not upgrade a chart's `crds/`.
- A stored object that does not have the shape the schema describes refuses the start. It was stored by v1.6.0 or earlier.
- A CRD that is **newer** only warns (`NewerCRDDetected`): the operator was rolled back, or the upgrade is between its two steps.

During a chart upgrade the previous operator pod keeps running and keeps the leader lease while the new pod refuses (the Deployment is a rolling update with `maxUnavailable: 0`), so failover stays automatic: `kubectl get pods` shows one Running pod and one in `CrashLoopBackOff`, and `kubectl get lease bloodraven.shipstream.io` names the Running one. No operator runs, and nothing fails over automatically, when no previous pod is left: the only pod restarted for another reason, or `leaderElection.enabled: false` (`Recreate`).

Separately, objects created before the upgrade to v1.8.0 stay encoded as `v1alpha1` until `kubectl bloodraven migrate-storage` rewrites them, and `status.storedVersions` of each CRD lists both versions until then.

The objects the operator created before v1.8.0 (site Deployments, StatefulSets, PVCs, Services, ConfigMaps, Secrets, Jobs, CronJobs, PodDisruptionBudgets, Leases, the schedule ServiceAccount, Role and RoleBinding, the DNSEndpoint, a group's `MysqlBackup` and `MysqlBackupVerification` objects, the Jobs and Secrets of a backup or verification) also name their owner as `shipstream.io/v1alpha1` in `metadata.ownerReferences`. The operator rewrites them to `v1beta1` on the first reconcile of each owner after it starts, retrying failures within minutes, and `migrate-storage` rewrites them in every namespace when the account also holds the owner reference ClusterRole. The leader's scan after start lists the ones that remain; with `partial=true` it could not read every kind. They are harmless while `v1alpha1` is served; once a release stops serving it, the garbage collector cannot resolve their owner, and deleting a group leaves them behind.

### Diagnostic steps
1. Read what the check found. Each problem is one line:
   ```bash
   kubectl logs -n <operator-ns> deploy/bloodraven --previous | jq -c 'select(.msg | startswith("CRD check") or . == "refusing to start")'
   ```
   `--previous` reads the pod that refused to start. The owner reference lines come from a running operator: read them without `--previous`.
   `subject` is a CRD name or `<Kind> <namespace>/<name>`; `detail` says what is missing or wrong.
2. See what each CRD serves and stores:
   ```bash
   kubectl get crd -o custom-columns='NAME:.metadata.name,VERSIONS:.spec.versions[*].name,STORED:.status.storedVersions' | grep shipstream.io
   ```
   No `v1beta1` under `VERSIONS` with a v1.8.0 operator: the CRDs are v1.7.0's. `STORED` with both versions: the storage migration has not run.
3. For a refused object, do **not** read it for old field names: the API server no longer shows them. The check's `detail` names the paths that are missing or of the wrong type.
4. List the objects whose owner reference still names `v1alpha1` (read-only). The preferred check is the command's own dry run, which reads metadata only, covers exactly the kinds the operator owns and reports a kind it could not read (it needs the owner reference ClusterRole's `list`):
   ```bash
   kubectl bloodraven migrate-storage --dry-run
   ```
   Without the plugin, per kind, metadata only (no Secret data is fetched). DNSEndpoint is listed only where external-dns is installed; a `kubectl` error on a kind means that kind was not checked:
   ```bash
   for r in deployments statefulsets services configmaps secrets persistentvolumeclaims serviceaccounts \
       poddisruptionbudgets jobs cronjobs leases roles rolebindings mysqlbackups.shipstream.io \
       mysqlbackupverifications.shipstream.io dnsendpoints.externaldns.k8s.io; do
     kubectl get "$r" -A -o custom-columns='KIND:.kind,NS:.metadata.namespace,NAME:.metadata.name,OWNERS:.metadata.ownerReferences[*].apiVersion,OWNERKINDS:.metadata.ownerReferences[*].kind' \
       --no-headers 2>&1 | grep -E 'shipstream.io/v1alpha1|error|forbidden' || true
   done
   ```
   Only a reference to `MysqlFailoverGroup`, `MysqlDatabase`, `MysqlBackup`, `MysqlBackupVerification` or `MysqlStandbyCluster` through `shipstream.io/v1alpha1` is Bloodraven's to rewrite.

### Safe remediation
- **CRD older than the operator**: apply the CRDs of the release the operator runs, with server-side apply. The operator starts at its next restart. If the CRDs cannot be applied now, roll the chart back; the previous operator starts again.
- **A stored object does not fit**: the object is from v1.6.0 or earlier, and there is no in-place upgrade from v1.6.0. Scale the operator to 0, write no Bloodraven object, and follow "Upgrading from v1.6.0 to v1.7.0" in the upgrade policy, including its part on new CRDs applied to an old cluster by mistake.
- **`NewerCRDDetected`**: finish the upgrade (upgrade the chart), or roll forward again after a rollback. The operator runs meanwhile, without the fields it does not know.
- **`storedVersions` lists `v1alpha1`**: run `kubectl bloodraven migrate-storage --dry-run`, then without `--dry-run`, with an account bound to `examples/storage-migrator-clusterrole.yaml`. It lists objects that do not conform and missing permissions before it writes anything, and it can be run again.
- **Deprecation warnings**: change `apiVersion` to `shipstream.io/v1beta1` in the manifests and scripts that still say `v1alpha1`. Nothing else changes.
- **Owner references name `v1alpha1`**: right after an upgrade, wait: the operator rewrites them for each owner it reconciles. If the warning stays after a restart, read the operator's log for `owner references not rewritten` (a refusal by RBAC or admission is retried hourly, any other failure within minutes). Then run `kubectl bloodraven migrate-storage` with an account bound to both `examples/storage-migrator-clusterrole.yaml` and `examples/owner-reference-migrator-clusterrole.yaml` (its step 6 rewrites them; `--dry-run` lists them). It changes only the `apiVersion` of such a reference. A reference that stays after that run is listed in its `Owner references not finished:` section with the reason, and the run exits non-zero; a reference that comes back after a clean run was written again by an older operator (a rollback) or a restore of objects. On a cluster with the `OwnerReferencesPermissionEnforcement` admission plugin (OpenShift), changing an owner reference also needs `delete` on the object: run the command as a cluster administrator, or add `delete` on the kinds the dry run lists.
- **`CRD check: owner references could not be checked`**: with `kind`, the operator may not list that kind (RBAC maintained by hand: add the `list` rule from `config/rbac/role.yaml`); without it, the scan failed or timed out. Nothing is affected but the warning; `migrate-storage --dry-run` gives the same answer.

Do not:
- Set `crdCheck: warn` to get past an older CRD or a refused object. It makes the operator run against a schema that drops what it writes, or against objects it cannot decode.
- Re-apply the previous release's CRDs. Once `status.storedVersions` lists `v1beta1` the API server refuses them.
- Edit `status.storedVersions` by hand, or delete and recreate an object to "migrate" it: a `MysqlFailoverGroup` owns its data volumes.
- Remove an owner reference to get rid of the warning: the object then outlives its owner.

## 52. Site storage growth

Compare the group's desired size with the PVC request and capacity.

```bash
kubectl -n "$NAMESPACE" get mysqlfailovergroup "$MFG_NAME" \
  -o jsonpath='{range .status.storage.sites[*]}{.name}{" "}{.phase}{" desired="}{.desiredSize}{" requested="}{.requestedSize}{" capacity="}{.capacity}{" "}{.message}{"\n"}{end}'
```

- **Underspecified.** A live claim requests more than the group records. Raise that site's group request to match before a claim is lost.
- **Unsupported.** Read the live claim's StorageClass and its `allowVolumeExpansion` setting. For storage that cannot expand in place, plan a storage migration.
- **Failed or Retrying.** Inspect the site's message, PVC events, quota, the operator's `get` on `storageclasses`, and driver health. Keep the source data until the underlying issue is resolved. The group's size cannot be lowered, and the operator raises a lowered PVC request again unless it records the lowering: after a failed expansion, lower the PVC request (the Kubernetes recovery) and confirm the site shows `abandonedSize`, as in [Recovering from a failed expansion](https://bloodraven.dev/docs/operations/operations#recovering-from-a-failed-expansion).
- **FileSystemResizePending.** Check whether the driver expands a mounted filesystem online. If it requires a remount, follow the [storage procedure](https://bloodraven.dev/docs/operations/operations#scaling-storage). Monitor MySQL disk space until the reported capacity reaches the request.

## 53. Emergency failover refused: the candidate has not caught up with a reachable old primary

### Symptoms

- Warning Event `PromotionRefusedCandidateBehind`: `emergency failover to <candidate> refused: the old primary <site> answered the fence and <candidate> did not catch up with it (N transactions missing, waited …: <reason>); old primary <outcome>; next attempt at <time>`.
- `bloodraven_failover_catchup_refusals_total{target_site="<candidate>"}` increases.
- Operator WARN `failover refused: candidate has not caught up with the old primary, which answered the fence`, then INFO `failover deferred: backing off after a catch-up refusal; the old primary still answers` while the backoff runs.

### Cause

The operator declared the primary `Unreachable` (`failureThreshold` failed polls) and started an emergency failover, but the primary answered the fence: it is alive, and it holds transactions the candidate had not received. Promoting the candidate would have discarded them (issue #202), so the operator waited up to 30s, with the old primary fenced, for the candidate's `GTID_EXECUTED` to contain the old primary's, and it did not. Typical causes: the candidate lags (large transactions, a slow applier), its applier stopped with an error, its receiver stopped (for example error 1236: the old primary purged binary logs the candidate needs) or cannot connect to the old primary, or the old primary flaps under load so its polls fail.

### Diagnostic steps

1. Read the outcome in the Event or the `oldPrimaryFence` log field:
   - `unfenced`: the old primary was writable and serves again; the group is up on it.
   - `leftFenced`: it was read-only before the failover (its sidecar's fence, or a restarted `mysqld`); the group is `NoPrimary` until the re-assert restores it or the candidate catches up and the next attempt promotes it.
   - `leftFencedBesideAnother`: it was writable before the fence, but another old primary that was writable too got its writes back (Event: `left fenced: it was writable, and old primary <site> got its writes back`; WARN `emergency failover aborted; old primary left fenced: another old primary keeps its writes`, field `keeps`). Two writable sites were a split brain; at most one of a refused failover's old primaries serves again. With `keepsReleased=false` (Event: `left fenced: it was writable, and so was old primary <site>, whose release did not unfence it`) that release refused or failed, nobody was released in its place, and neither serves writes: read the release's ERROR line before it; the primary re-assert or a human decides. The left-fenced site still holds what it committed before its fence, which the other one may lack.
   - `notReleased`: it was writable, but it restarted, no longer holds the set it was fenced with, or could not be unfenced (its identity read kept failing, or its GTID set could not be read); the ERROR `emergency failover: …` line before the refusal says which (every such line names it in `oldPrimary`).
2. On the candidate, `SHOW REPLICA STATUS\G`: `Last_SQL_Error`, `Last_IO_Error`, `Replica_IO_Running`, `Retrieved_Gtid_Set` and `Executed_Gtid_Set`. Compare with the old primary's `SELECT @@global.gtid_executed`.
3. On the operator, why the primary's polls failed: `state transition` lines for the site, probe errors, the network path from the operator to the primary, its load.

### Safe remediation

- Fix what keeps the candidate behind (the applier error, the receiver's connection or purged logs, the lag). The next attempt then promotes it, or the old primary stabilises and no failover is needed.
- Fix what makes the primary's polls fail, if it should stay the primary.
- To give up the old primary and its unreplicated transactions, stop it so it no longer answers (scale its site down, or cut it off from the operator): the next decision promotes the candidate at once without waiting, and old primary recovery reports what was lost (`divergentGtid`).

### What NOT to do

- Do not make the candidate writable by hand while the old primary answers: that discards the transactions only the old primary holds and makes two primaries.
- Do not unfence a `leftFenced` old primary by hand without comparing its `GTID_EXECUTED` with the candidate's; the re-assert does that comparison.
- Do not reclone a `leftFencedBesideAnother` site to clear the state before comparing its `GTID_EXECUTED` with the site named in `keeps` (`gtid-audit.sh`): it may hold transactions only it committed. Let old primary recovery report them (`divergentGtid`), and decide with the application owner which history to keep.

## 54. An encrypted site's roll is held for its keyring, or its pod crash-loops with `MY-013279` after an ordered update

### Symptoms
- Held (the operator protecting the site): operator INFO `ordered update: holding site; replacing its pod now would lose keyring keys` with `site` and `reason`, every 10s, or with `updateStrategy.type: Recreate` INFO `site deployment held; replacing its pod would lose keyring keys`. The site keeps its pod and its spec drift; an active site is not handed off. Typical right after a clone (`bootstrap completed successfully` for an auto-clone, reclone or post-restore reclone) or a rotation, while `status.encryptionAtRest.sites[<site>].phase` is `Unsealed`.
- Broken (an operator up to v1.8.0 rolled the site anyway): the site's new mysql container exits at once and restarts forever; its previous log reads `[ERROR] [MY-013279] [Repl] Can't find key from keyring`, then `[MY-010958] Cannot get file password for encrypted replication log file`, `[MY-010041] Can't init tc log`, `Aborting`. The ordered update reports `ordered update: stalled; site pod not Ready` for the site. `status.encryptionAtRest.sites[<site>]` shows `phase: Unsealed` with no `unsealReason`, message `waiting for the Deployment to roll onto the writable keyring rendering`, and its sidecar escrows a "new" version with the digest of an older one.

### Cause
An unsealed site (bootstrap, a clone, a rotation) runs its keyring in a memory-backed `emptyDir`. A key MySQL stores there, such as the binary log encryption key the restart after a clone stores for the recipient's new `server_uuid`, exists only in that pod until the sidecar escrows it and the operator records the escrow in `status.encryptionAtRest.sites[].keyringSecret`. A new pod takes its keyring from the recorded Secret (projected when sealed, copied in as the seed when unsealed). Replacing the pod before the record therefore starts mysqld without keys its data directory needs. The operator now checks the running keyring's digest (sidecar `/keyring/status`) before any write that replaces an unsealed pod and holds the write until the record catches up; up to v1.8.0 it did not, and an ordered update that had been waiting for a fresh clone recipient to replicate rolled it seconds after the clone.

### Diagnostic steps
1. The site's keyring state and the escrow versions it has:
   ```bash
   kubectl get mfg <group> -n <ns> -o jsonpath='{range .status.encryptionAtRest.sites[*]}{.name} phase={.phase} reason={.unsealReason} secret={.keyringSecret} digest={.keyringDigest} msg={.message}{"\n"}{end}'
   kubectl get secret -n <ns> -l app.kubernetes.io/name=mysql-keyring,bloodraven.shipstream.io/failover-group=<group>,bloodraven.shipstream.io/site=<site> -o custom-columns=NAME:.metadata.name,CREATED:.metadata.creationTimestamp
   ```
2. The running keyring: `scripts/sidecar-probe.sh -n <ns> <group> keyring` (`digest`, `escrowedDigest`, `lastError`). For a hold, compare `digest` with the recorded `keyringDigest`: they differ until the escrow is recorded.
3. Which Secret the pod takes its keyring from: `kubectl get deploy mysql-<group>-<site> -n <ns> -o jsonpath='{range .spec.template.spec.volumes[?(@.name=="keyring")]}{.secret.secretName}{.emptyDir}{end} seed={.spec.template.spec.volumes[?(@.name=="keyring-seed")].secret.secretName}{"\n"}'`.
4. For a crash loop, the mysql container's previous log: `kubectl logs -n <ns> <pod> -c mysql --previous | grep -E 'MY-013279|MY-010958|MY-013288'`.

### Safe remediation
- Held: wait. The sidecar retries its escrow push every 5s and the operator records a matching escrow on its next pass, after which the roll goes ahead. A hold that lasts is an escrow that does not complete: the site's `message` and the sidecar's `lastError` say why (escrow listener, CA, token), as in [playbook 3](#3-keyring--encryption-at-rest-troubleshooting). Fix that; the hold then ends by itself. A hold whose `reason` is `cannot read the keyring of its running pod … from the sidecar` needs the sidecar reachable again.
- Held, and you decide to give up that site's unescrowed keys (it is a replica that will be recloned): delete its pod. The replacement starts from the same seed; once its mysqld has failed without storing a key (the usual case), its keyring is the seed again and the roll is no longer held. Then replace its claim as below. Never do this to the active primary.
- Broken (crash loop on `MY-013279` after an upgrade from v1.8.0 or older): the site is a replica whose keys are gone from its keyring, and the operator does not repair that. Upgrade the operator first, so the replacement is not rolled the same way, then follow the PVC loss recovery runbook, step 3 "Replace an unusable replica claim" (https://bloodraven.dev/docs/operations/operations#pvc-loss-recovery-runbook): the replacement claim is cloned from the primary and escrowed and sealed before its next roll.

### What NOT to do
- Do not delete or restart the pod of a held site you mean to keep, and never the active primary's: that is what discards the keys the hold protects.
- Do not patch `status.encryptionAtRest` by hand to end a hold. Pointing `keyringSecret` at a version that lacks the running keys is the failure itself; the operator records the right version on its own.
- Do not edit or copy keyring files into the pod.

## 55. A reclone of an encrypted site never starts (`bootstrap deferred: waiting for the recipient keyring to be unsealed`)

### Symptoms
- A reclone was requested (`bloodraven.shipstream.io/reclone-site`, often the one `RecoveryPending=True/DivergentTransactions` advises for a divergent old primary), or the operator's own reclone, a post-restore reclone or an auto-clone is due, and `Bootstrapping` never turns `True`.
- Operator INFO `bootstrap deferred: waiting for the recipient keyring to be unsealed` (`recipient`, `source`) on every poll.
- `status.encryptionAtRest.sites[<recipient>]`: `phase: Unsealed`, `unsealReason: Clone`, message `waiting for the Deployment to roll onto the writable keyring rendering`; `EncryptionAtRestReady=False/KeyringNotSealed`.
- With `updateStrategy.type: OrderedUpdate` on v1.8.2 or older, also INFO `ordered update: deferring follower update; no drifted follower is a healthy direct replica` with `driftSites` naming the recipient, every 30s.

### Cause
A clone recipient needs a writable keyring, so the clone gate unseals it, which changes its pod template. Under `OrderedUpdate` only the ordered update applies that change, and up to v1.8.2 it rolled only drifted followers that replicate directly from the active site. A site being recloned rarely does (it is divergent, broken or empty), so the update waited for it to replicate and the clone waited for the roll, for ever. Fixed releases roll the site a clone waits for whatever its replication (operator INFO `ordered update: updating clone recipient that is not a direct replica`), and the clone starts on the next poll. The roll is bound to the clone (its request, its donor, the site's `Unsealed`/`Clone` state, checked again right before the write) and fenced: `super_read_only=ON` is set and `@@super_read_only` read back on one pinned connection to the same server (`@@server_uuid`) right before the write. That is the only way the operator rolls such a site. A recipient whose MySQL does not answer is **never rolled automatically**: nothing Kubernetes reports proves an isolated host stopped serving. Its roll waits (WARN `ordered update: holding clone recipient; its MySQL does not answer`, Warning Event `CloneRecipientRollHeld`, retried every 30s) until it answers. The one exception is a sealed recipient that lost its data volume: every pod of it refused to initialize the empty data directory on the read-only keyring (exit code 78, `sealed-keyring-uninitialized-datadir`), so it has no mysqld, and it is rolled without a fence (playbook 58). A recipient seen writable is never rolled this way, and a roll that would lose keyring keys is still held (playbook 54). If the active primary is not confirmed writable (it does not answer, or answers `read_only=ON`) for about 10s during the rollout and the wait after it, the update ends so emergency failover or the re-assert can act.

### Diagnostic steps
1. The recipient's keyring state: `kubectl get mfg <group> -n <ns> -o jsonpath='{range .status.encryptionAtRest.sites[*]}{.name} phase={.phase} reason={.unsealReason} msg={.message}{"\n"}{end}'`.
2. Which sites have spec drift: the `driftSites` field of the operator's `ordered update: …` lines. Note whether the active site is in it.
3. Whether the Deployment renders the writable keyring yet: `kubectl get deploy mysql-<group>-<site> -n <ns> -o jsonpath='{range .spec.template.spec.volumes[?(@.name=="keyring")]}{.secret.secretName}{.emptyDir}{end}{"\n"}'` (a Secret name: still sealed; `{}`/`{"medium":"Memory"}`: writable).
4. On a fixed release, if the roll does not happen, the operator says why:
   - WARN `ordered update: retaining unsafe follower drift` with `… is writable`, or `ordered update: retaining clone recipient drift` with `… is writable` or `could not be fenced`: the recipient accepts writes. That is a split brain (playbook 1 and the split-brain runbook), not something the update resolves.
   - WARN `ordered update: holding clone recipient; its MySQL does not answer` and the Warning Event `CloneRecipientRollHeld`: the operator cannot reach the recipient's MySQL, so it cannot fence it, and it never rolls such a site on its own. The Event lists each pod with its UID, node and last reported `mysql` container state, as diagnostics only. First try to make the site answer again (NetworkPolicy, the `-internal` Service, the node): once it answers, it is fenced and rolled automatically. If the host is gone for good, see Safe remediation below. `kubectl get events -n <ns> --field-selector reason=CloneRecipientRollHeld` shows it.
   - `ordered update: retaining clone recipient drift` with `super_read_only reads OFF`, `could not be fenced`, `cannot be identified` or `the server answering is …`: the fence was not confirmed on the server that was fenced; the next attempt tries again.
   - `ordered update: retaining clone recipient drift` with `was withdrawn, started or superseded`, `the active site moved`, or `no longer Unsealed for a clone`: the clone it was for is gone; nothing to do.
   - INFO `ordered update: holding site; …` (playbook 54), or `ordered update: stalled; site pod not Ready` (the rolled pod does not become Ready; its logs say why).
   - No `bootstrap deferred: waiting for the recipient keyring to be unsealed` in the last two polls: the clone is not waiting (refused, held by an in-place restore, or the request is gone), so no roll is due.

### Safe remediation
- Upgrade the operator to a release with the fix. Nothing else is needed for a recipient that answers: the reclone request stays and proceeds.
- A recipient whose MySQL does not answer (`CloneRecipientRollHeld`) and whose host is gone for good: the operator will not roll it, and there is no annotation or other switch that makes it. The administrator may make the roll by hand with the temporary `Recreate` procedure below, **only after verifying outside Kubernetes that the host of every pod the Event lists is powered off or fenced at the infrastructure level** (the VM stopped in the cloud console, the machine powered down through its BMC, its switch port shut; not "the Node is NotReady", not "the pod looks stopped"). List the pods and their nodes with `kubectl get pods -n <ns> -l app.kubernetes.io/instance=<group>,bloodraven.shipstream.io/site=<site> -o custom-columns=NAME:.metadata.name,UID:.metadata.uid,NODE:.spec.nodeName`, and record in your incident log who verified each host and how.
- The `Recreate` procedure (also the workaround on v1.8.2 or older, which never roll a recipient that is not a direct replica): use it only when **only the recipient** is in `driftSites`, and either the recipient answers and you have fenced it yourself (`SET GLOBAL super_read_only=ON`), or its hosts are verified off as above. Set `spec.updateStrategy.type: Recreate` on the group. The reconciler then applies the recipient's Deployment directly (still under the keyring roll check), the clone starts, and once `Bootstrapping` has returned to `False/NotBootstrapping` and the site replicates, set `OrderedUpdate` back. `Recreate` is an administrator's action: it fences and checks nothing, and it writes every site Deployment that differs from its render at once, so if the active site is also in `driftSites` it restarts the primary: do not use it then; upgrade instead (on a fixed release, wait for the site to answer).

### What NOT to do
- Do not patch `status.encryptionAtRest` to "unstick" it: the hold is correct, only the roll is missing. Removing the reclone annotation withdraws the reclone (the operator drops the queued request, and a clone whose admission is under way does not start: `bootstrap not started: the reclone request was withdrawn or replaced during admission`); do that only if you no longer want the site recloned. The keyring hold the clone gate put on the site is then released (`released the keyring hold of a clone that never started`), within a few polls and also across an operator restart, and the site seals again: straight back to `Sealed` if its pod never rolled; if it did, `Unsealed`/`CloneAbandoned`, then `Escrowed`/`CloneAbandoned`, then a fenced roll back onto the sealed rendering (`ordered update: resealing a site whose clone did not complete; it is not a direct replica`), which needs the site's MySQL to answer, as the clone roll does. Once the clone has started (`Bootstrapping=True`), removing the annotation does not stop it.
- Do not delete the recipient's pod by hand to force the roll; a new pod of the same (sealed) template changes nothing.
- Do not use `Recreate` for a recipient that does not answer and whose host you have not verified outside Kubernetes, and do not force-delete the pod or delete its Node to get past `CloneRecipientRollHeld`: none of these stops an isolated mysqld, which can keep accepting writes that the clone then discards.
- Do not start replication on a divergent recipient to make it a "healthy direct replica": it keeps its extra transactions and replicates on top of them.

---

## 56. Backup, restore or verification Job fails at start (`exec format error`, or mysqlsh connects to a local socket)

### Symptoms

- A backup, restore or verification pod's `mysqlsh` (or `verify`) container exits at once and its log is `exec /usr/bin/mysqlsh: exec format error` (or `/bin/bash: exec format error`).
- Or the log is `MySQL Error 2002 (HY000): Can't connect to local MySQL server through socket '/var/run/mysqld/mysqld.sock'` and no `BLOODRAVEN_DUMP_START` / `BLOODRAVEN_LOAD_START` line follows.

### Diagnostic steps

1. Read the group's backup image and the failed pod's node architecture (read-only):
   `kubectl get mysqlfailovergroup <name> -n <ns> -o jsonpath='{.spec.backup.image}{"\n"}'` and
   `kubectl get node "$(kubectl get pod <pod> -n <ns> -o jsonpath='{.spec.nodeName}')" -o jsonpath='{.status.nodeInfo.architecture}{"\n"}'`.
2. `exec format error` on an `arm64` node with `container-registry.oracle.com/mysql/community-server:9.7` (or any amd64-only image) is the cause: that tag is amd64-only. Groups created before issue #327 stored it as the default, and an operator upgrade does not change a stored value. Check an image's platforms with `docker buildx imagetools inspect <image>`.
3. The socket error means an operator older than the #327 fix runs `mysqlsh` from an image whose `/etc/my.cnf` has a `[client]` socket (the Docker Official Image `mysql:8.4` or `mysql:9.7`): mysqlsh reads that group and connects at start. Fixed operators run `mysqlsh --no-defaults`; check the container `command` and the `verify.sh` in the backup scripts ConfigMap.

### Safe remediation

1. Changing `spec.backup.image` is a change and needs the user's approval. Propose `kubectl patch mysqlfailovergroup <name> -n <ns> --type merge -p '{"spec":{"backup":{"image":"mysql:9.7"}}}'` (multi-arch, the sites' default image). It affects only Jobs started afterwards; MySQL site pods are not restarted. A user who pins an image should pin the multi-arch index digest, not one platform's manifest.
2. For the socket error, upgrade the operator, or until then set `spec.backup.image` to an image without a `[client]` socket in its option files (Oracle's `community-server` image on amd64 nodes).
3. Then retry: `kubectl bloodraven backup <group> -n <ns>` for a backup; a new `MysqlBackupVerification` for a verification; follow the restore runbook for a restore.

## 57. Pods are not created on OpenShift (`unable to validate against any security context constraint`)

### Symptoms
- A site Deployment, a Dragonfly StatefulSet, or a backup, restore, verification, cleanup or `pitr-archive-check` Job has no pod. Its ReplicaSet, StatefulSet or Job has `FailedCreate` Events with `unable to validate against any security context constraint`; the `restricted-v2` part names `runAsUser` `999` or `27` (`must be in the ranges`) or the fsGroup `27`.
- The group then reports the site unreachable, or the backup never leaves `Running`/`Pending`.
- The operator's own Deployment shows the same with `65532`.

### Cause
OpenShift's default `restricted-v2` SCC assigns each pod a uid and fsGroup from the namespace's range and refuses a pod that asks for any other. With `spec.idAssignment` unset or `Operator` the operator asks for fixed IDs: uid/gid 999 for the sidecar, and uid/gid/fsGroup 27 for Jobs. The chart asks for 65532 for the operator unless its `idAssignment` value is `Platform`.

### Diagnostic steps
1. Confirm the platform: `kubectl api-resources --api-group=security.openshift.io` lists `securitycontextconstraints`.
2. The group's mode: `kubectl get mfg <group> -n <ns> -o jsonpath='{.spec.idAssignment}{"\n"}'` (empty means `Operator`).
3. The refusal: `kubectl get events -n <ns> --field-selector reason=FailedCreate -o custom-columns=OBJECT:.involvedObject.name,MESSAGE:.message`.
4. IDs that the user set: `kubectl get mfg <group> -n <ns> -o jsonpath='{.spec.podSecurityContext}{"\n"}{.spec.containerSecurityContext}{"\n"}{.spec.backup.podSecurityContext}{"\n"}'`. Any uid or fsGroup there must be in the namespace's range (`kubectl get ns <ns> -o jsonpath='{.metadata.annotations.openshift\.io/sa\.scc\.uid-range}'`).

### Safe remediation
- Operator pod: set the chart value `idAssignment: Platform` (`helm upgrade --reuse-values --set idAssignment=Platform`).
- A group that has not stored data yet: set `spec.idAssignment: Platform` (JSON patch: `kubectl patch mfg <group> -n <ns> --type json -p '[{"op":"add","path":"/spec/idAssignment","value":"Platform"}]'`). Remove pinned IDs outside the namespace's range from the security context fields of step 4.
- A group that already holds data under another uid (it ran under `anyuid`, for example): switching the mode rolls its MySQL pods onto a uid that does not own the data directory. Restore a backup into a new group created with `spec.idAssignment: Platform` instead (see the OpenShift section of the production install guide).

### What NOT to do
- Do not grant `anyuid` or `privileged` to the namespace's ServiceAccounts to get the pods admitted. It widens what every pod in the namespace may do, and a later move to `restricted-v2` leaves data owned by a uid the platform will not assign.
- Do not edit the rendered Deployments or Jobs: the operator writes them back.

## 58. An encrypted site does not come back after losing its data PVC

### Symptoms
- Encryption at rest is on, and a site that was `Sealed` got a new, empty data PVC: the claim was deleted, the volume was lost, or the data directory was wiped.
- The site is `Unreachable`, and its `mysql` container crash-loops. There are three variants:
  - **Fixed releases (after v1.8.3), normal and temporary:** the container exits with code 78 and logs `bloodraven-launcher: sealed-keyring-uninitialized-datadir: the data directory <datadir> is empty and the keyring … is read-only (the site is sealed); not starting mysqld …`. The same reason is in its termination message (`kubectl get pod <pod> -n <ns> -o jsonpath='{.status.containerStatuses[?(@.name=="mysql")].lastState.terminated}'`). `<datadir>` is mysqld's own datadir, read with `mysqld --verbose --help` as the image entrypoint reads it, so a `datadir` set in `spec.mysqlConf` is the one checked.
  - **Fixed releases, files without a `mysql` directory:** the container exits with code 78 and `sealed-keyring-unusable-datadir: …`: the data directory holds files but no `mysql` directory (the residue of an aborted initialization), or cannot be listed. The operator never takes that as an empty site. Replace the claim (remediation below).
  - **v1.8.3 or older (#334), permanent:** the first start logged `InnoDB Database creation was aborted with error Generic error` during `Initializing database files`. Every later start logs `--initialize specified but the data directory has files in it. Aborting.` A cold reclone of the site is held by `CloneRecipientRollHeld` (playbook 55).

### Cause
A new data directory needs a new InnoDB master key, and a binary log key for its new `server_uuid`. A sealed site's keyring is the read-only projection of its escrow Secret and cannot store them. Up to v1.8.3 the image entrypoint ran `mysqld --initialize` there anyway. That aborted and left `ibdata1`, `auto.cnf`, the redo and doublewrite files and `mysql-bin.index` without a `mysql` directory, so the volume was unusable on every later start, whatever keyring the pod got. Auto-clone only takes a site that answers, and the ordered update never rolls a clone recipient whose MySQL does not answer, so the site never came back.

Fixed releases do not start mysqld on a sealed keyring over an uninitialized data directory, and they leave the volume as they found it. The operator treats a site as empty only when **every** pod of the site meets these conditions:
- The pod renders the sealed keyring: a Secret volume, mounted read-only.
- Its `mysql` container is not running and last ended with the `sealed-keyring-uninitialized-datadir` refusal (exit code 78, and the termination message starting with that reason).
- No container the operator does not render (from `spec.extraContainers` or `spec.extraInitContainers`, or an ephemeral container) mounts the data volume.

The refusal proves what that start found: mysqld's datadir held nothing (or only `lost+found`), so no mysqld had written there. The pod's keyring mount cannot change, so a later start refuses again as long as nothing but a mysqld could write into the volume, which is what the last condition is for. A report that a container stopped is not proof, because an isolated host can outlive it. The ordered update reads the pods again, uncached, right before the roll, and does not roll unfenced if the site's MySQL answered SQL during that attempt.

The operator auto-clones such a site on its own only under `OrderedUpdate`, while a writable active site can donate the clone, and when the site is not under old-primary recovery (`recoveryState` `Blocked` or `InProgress`) and its keyring is not `Failed`.

The operator then auto-clones the site from the active site. It unseals the site, and the ordered update rolls it onto the writable keyring without a fence (INFO `ordered update: clone recipient never initialized its data directory on the sealed keyring; rolling it without a fence`, then `ordered update: updating clone recipient that is not a direct replica` with `fence=none (…)`). The new pod initializes the directory, the clone runs (`starting bootstrap` with `source=auto-clone`), and the site seals again on a new escrow version. A lost active site fails over first.

### Diagnostic steps
1. Find out which variant you have from the `mysql` container's current and previous logs: `kubectl logs <pod> -n <ns> -c mysql` and `kubectl logs <pod> -n <ns> -c mysql --previous`.
2. Check the site's keyring state and the operator's progress:
   - Keyring state: `kubectl get mfg <group> -n <ns> -o jsonpath='{range .status.encryptionAtRest.sites[*]}{.name} phase={.phase} reason={.unsealReason} v={.keyringVersion}{"\n"}{end}'`.
   - Operator progress: operator logs with `bootstrap deferred: waiting for the recipient keyring to be unsealed`, `never initialized its data directory`, `starting bootstrap`.
3. On a fixed release, if nothing progresses after a few minutes:
   - The PVC may be `Pending`. On local-path storage the provisioner's helper must be able to run on the node; a `db-readonly` taint can block it (PVC loss runbook, step 2).
   - The site may have a pod that did not refuse, for example one still running or one that ended another way. The roll then stays held (`CloneRecipientRollHeld`), on purpose.
   - `RecoveryState` may be `Blocked` or `InProgress`. Auto-clone never takes a site under old-primary recovery: it waits for the approved reclone of the divergent old primary runbook. Confirm the lost transactions are not needed first. If the site has a recorded `divergentGtid` (`kubectl get mfg <group> -n <ns> -o jsonpath='{.status.sites[?(@.name=="<site>")].divergentGtid}'`), run `kubectl bloodraven reclone <group> <site>` without `--cold`, which binds the reclone to that set (`--cold` is refused there; `--gtid-prefix` as in playbooks 48 and 55 also works). Otherwise use `kubectl bloodraven reclone <group> <site> --cold`.
   - The keyring may be `Failed` (its escrow is missing or does not match its record). Auto-clone does not seed a writable pod from such an escrow. Follow the escrow playbooks first, or reclone the site with approval.
   - The group may use `Recreate`. The operator does not auto-clone a never-initialized site there; start a cold reclone.
   - There may be no donor. If the site that lost its volume was the active one and no other site was promoted, nothing is cloned and writes are down. Use the no-primary and total-loss runbooks: recover a surviving copy, or restore from a backup or PITR.
   - The pod may report `sealed-keyring-unusable-datadir`. Replace the claim as in step 4 below.

### Safe remediation
- **Fixed release, code 78 with `sealed-keyring-uninitialized-datadir`, conditions above met:** nothing to do. Wait for the auto-clone, which takes about 2 minutes on a small dataset plus the clone time. Otherwise, follow diagnostic step 3.
- **Broken by v1.8.3 or older:** the volume is unusable and the pod still runs the old launcher until it rolls. The operator holds that roll, so recover the site by hand:
  1. Upgrade the operator. Wait for the ordered update to roll the other sites, so that the broken site is the only one in `driftSites`. If the broken site is the group's only other primary candidate (two candidate sites, as in the playground), the active site cannot hand off and stays in `driftSites` as well: step 3 then restarts the active primary too, a short write outage. Get approval for that window before step 3.
  2. Confirm from step 1 of the diagnostics that every start of the site's `mysql` container ended in the init abort or in `data directory has files in it`. A mysqld that never initialized its directory never served.
  3. Set `spec.updateStrategy.type: Recreate`. The site's Deployment is rewritten with the new launcher, and with the writable keyring if a reclone holds the site `Unsealed`/`Clone`. Before step 4, confirm the Deployment carries the new launcher: `kubectl get deployment mysql-<group>-<site> -n <ns> -o yaml | grep -c sealed-keyring-uninitialized-datadir` must not print `0`. A pod of the old launcher would break the new claim the same way.
  4. Replace the claim. Under `Recreate` the operator restores the replica count, so delete the claim without waiting, then the pod: `kubectl delete pvc mysql-<group>-<site>-data -n <ns> --wait=false`, then `kubectl delete pod <pod> -n <ns>`. The operator creates an empty claim. A reclone that already holds the site runs once the new pod initializes. Otherwise the new pod refuses on the sealed keyring, and under `Recreate` the operator does not clone it by itself: start the reclone as in diagnostic step 3.
  5. Once the site replicates and its keyring is `Sealed`, set `OrderedUpdate` back.

### What NOT to do
- Do not copy files into the data directory, or delete some of them, to get past `data directory has files in it`. Replace the claim.
- Do not patch `status.encryptionAtRest` to unseal the site. The clone's own unseal is what makes the roll safe and binds it to the clone.
- Do not use `Recreate` while another site with a running mysqld is in `driftSites`: it restarts that site too, the active one included.

## 59. Tenant databases not verified, stalled, or repaired after a failover

After every change of primary (failover, planned failover, reclone of the primary, in-place restore), the operator checks each `Ready` `MysqlDatabase` on the new primary with one bulk, read-only query set per group, and repairs a tenant only when it drifted. Tenants stay `Ready` while that runs. `status.verifiedEpoch`, `status.verifiedTime` and `status.activeSite` are a tenant's receipt for the primary it was last applied or verified on. See [Tenant databases: Failover](https://bloodraven.dev/docs/configuration/tenant-databases#failover).

### Symptoms
- `MysqlDatabase` `Pending` with `Ready=False/PrimaryNotVerified`: the message reads `cannot verify database <name> on the primary of group <group> (site <site>) since <time>: <cause>`.
- `bloodraven_mysqldatabase_unverified{namespace,group}` above `0` for more than 10 minutes (alert `BloodravenTenantSweepStalled`).
- A `Ready` tenant whose `status.activeSite` is not the group's, or whose `status.verifiedTime` is empty or older than the group's `status.lastFailover.time`, more than 5 minutes after the failover. `triage.sh` lists them under `Tenant databases`.
- Normal Event `TenantRepairedAfterFailover`, or `bloodraven_mysqldatabase_verifications_total{result="drift"}` rising (alert `BloodravenTenantRepairedAfterFailover`).
- Warning Event `TenantPasswordUnverifiable` (operators before the `NO_BACKSLASH_ESCAPES` fix only; the current operator no longer emits it).
- Tenants re-applied after every failover: `bloodraven_mysqldatabase_verifications_total{result="inconclusive"}` rises with each one.

### Diagnostic steps
1. Run `./.agents/skills/bloodraven-doctor/scripts/triage.sh -n <namespace> <group>` and read `Tenant databases`. Then read the group's primary as the tenants see it:
   ```bash
   kubectl get mysqlfailovergroups.shipstream.io <group> -n <namespace> -o jsonpath='{.status.activeSite}{" lastFailover="}{.status.lastFailover.time}{"\n"}{range .status.sites[*]}{.name}{" "}{.state}{" serverUUID="}{.serverUUID}{"\n"}{end}'
   ```
   Nothing is verified until the active site is `Writable` with a `serverUUID`, the newest failover record is published in status, no restore fences the group and no planned write pause holds it (a planned failover, or an ordered update's handoff: the group's `Ready` is `False/PlannedWritePause` and `activeSite` is empty). A tenant waits through all of that while it stays `Ready`; only a tenant with a spec or Secret change goes `Pending` (`PlannedFailoverInProgress` or `PlannedWritePause`) until the pause ends. An empty `activeSite` without `PlannedWritePause` is an outage, and tenants report `Pending/NoActiveSite`.
2. Read the operator's bulk reads for the group (the operator Deployment's namespace and name may differ in your install):
   ```bash
   kubectl logs -n <operator-namespace> deploy/bloodraven --since=30m | grep '"tenant verification snapshot"' | grep '"group":"<group>"'
   ```
   Route by `outcome`:
   - `readOnly`: the promoted site still has `super_read_only` on. This is a failover or fencing problem of the group, not a tenant problem: follow the group's `Ready`/`Degraded` reasons.
   - `serverUUIDMismatch`: the connection reached another server than `status.sites[].serverUUID` names for the active site. Usually seconds after a reclone or a promotion, before the operator's next poll; if it persists, check the primary Service's endpoints.
   - `error`: the session or a query failed; `error` says why (connection, credentials of the operator account, a query over its 20-second deadline, the whole read over 45 seconds). Compare `bloodraven_mysqldatabase_snapshot_duration_seconds`. A read that keeps failing part-way is retried after 2 seconds, doubling to 30 seconds between attempts; waiting tenants reach `PrimaryNotVerified` after the bound.
   - `tooLarge`: the read passed its limits (100,000 accounts, 200,000 schemas, 200,000 kept privilege entries, 3,000,000 scanned privilege rows). Tenants are not stuck: they are re-applied, as before verified sweeps. The verdict is held for 60 seconds, so expect about one line a minute while tenants re-apply.
   - `partialRevokesOff`: `partial_revokes` is off on the new primary. One tenant re-applies and enables it; the next read sees it on. If it stays off, see [playbook 9](#tenant-pending-with-partialrevokesoff-or-ready-with-escaped-grants).
   - No line for the group since the failover: the primary is not settled yet (step 1), or no tenant needed verification.
3. Read the sweep summary: `tenant failover sweep complete` with `verified`, `repaired`, `inconclusive`, `notVerified` and `partial` (`true`: a newer primary superseded the sweep). Only the process that ran the sweep logs it, and the `bloodraven_mysqldatabase_unverified` gauge is that leader's view too: after a leader change it counts only the tenants the new leader has seen.
4. For a repaired tenant, read the Event: it names the failed checks (`schema`, `characterSet`, `collation`, `account`, `plugin`, `password`, `passwordExpired`, `passwordAge`, `limits`, `restriction`, `grantPrincipal`, `privilegesMissing`, `privilegesSurplus`) and the accounts, never a value. Then decide why the new primary differed: a lossy failover (the group's `OwnTransactionsLost` or `DivergentPromotion` condition: continue with [playbook 60](#60-lossy-failover-check-for-resurrected-tenant-credentials-and-grants)), or a change made directly in MySQL.
5. For a tenant re-applied at every failover, check its accounts' authentication format on the primary through an approved admin connection. The first seven characters of `authentication_string` are only the format and the rounds, not the hash:
   ```sql
   SELECT User, Host, plugin, LEFT(authentication_string, 7) AS format, password_lifetime, password_last_changed
   FROM mysql.user WHERE User IN ('<owner>', '<users[] username>');
   ```
   Verification judges only `caching_sha2_password` with `$A$` and at most 50,000 rounds (`$A$032$` is 50,000; MySQL 9.7 writes `$A$00A$`, 10,000). Another plugin, more rounds, or an unknown password age under a password lifetime is inconclusive, so the tenant is re-applied: correct, only slower.
6. A tenant password containing a backslash under a global `sql_mode` with `NO_BACKSLASH_ESCAPES`. Older operators: `TenantPasswordUnverifiable`; MySQL stored the password with its backslashes doubled, so the account's clients could not log in with the Secret's password, and the tenant was re-applied at every failover without effect. Current operator: its sessions run without `NO_BACKSLASH_ESCAPES`, so an apply stores the Secret's password; a tenant an older operator stored doubled shows `password` drift once (in `TenantRepairedAfterFailover`) and that re-apply fixes it. Check what a session of the operator sees: the global mode keeps the flag, the operator's sessions do not (`SELECT @@GLOBAL.sql_mode` on the primary).

### Safe remediation
1. A tenant `Pending` with `PrimaryNotVerified` recovers by itself once the primary answers: it is verified on each retry and goes back to `Ready` without a re-apply unless it drifted. Fix the group's primary, not the tenant.
2. **Never patch `status.verifiedEpoch`, `status.verifiedTime` or `status.lastAppliedHash`.** A forged receipt makes the operator skip verification and report `Ready` for a primary nobody checked. To force a full apply of a tenant, rotate its owner Secret or edit its spec; a metadata-only edit does not run SQL.
3. A backslash password stored doubled (step 6). Older operators (`TenantPasswordUnverifiable`): upgrade the operator; do not remove `NO_BACKSLASH_ESCAPES` from the global `sql_mode` for this. Current operator: the tenant is repaired by its next full apply, at the next failover or on a spec or Secret change; to repair it sooner, force a full apply (step 2). The group's own accounts (operator, roles, replication) are repaired by the operator once after the upgrade: `credential encoding repaired` in the operator log, or a `CredentialEncodingNotRepaired` Warning on the group, whose manual procedure is on the [credentials page](https://bloodraven.dev/docs/configuration/credentials-and-tls#passwords-with-a-backslash).
4. Repeated re-applies because of another plugin or high rounds need no action. To make such tenants verifiable, the accounts must use `caching_sha2_password` at the server's default rounds; changing `caching_sha2_password_digest_rounds` affects only passwords set afterwards.

---

## 60. Lossy failover: check for resurrected tenant credentials and grants

A lossy failover can bring back what a tenant's completed apply had removed, because the removal was among the lost transactions and the CR no longer records it: `Ready` forgot the name. Verification checks only the declared state, so it does not remove these again. Five classes: a rotated-away owner or `users[]` username, a removed `users[]` entry's account, an account on a removed host, a removed `grants[]` entry's privileges, and a whole tenant (schema and accounts) deleted under `deletionPolicy: Delete`. A rotation done because a credential leaked is exactly what can come back. See [Tenant databases: Known gaps](https://bloodraven.dev/docs/configuration/tenant-databases#known-gaps).

### Symptoms
- The group's `OwnTransactionsLost` or `DivergentPromotion` condition after a failover, `status.sites[].lostGtid` on the old primary, or `TenantRepairedAfterFailover` Events: the failover lost transactions, tenant writes possibly among them.

### Diagnostic steps
1. **Bound the window.** The lost transactions are the old primary's `lostGtid` set or the `DivergentPromotion` set. If the old primary's binary logs still exist (on its volume before its automatic reclone, or in the PITR archive if it archived them; the old primary's recovery is [playbook 48](#48-a-site-lacks-transactions-it-issued-itself-owntransactionslost-recoverystate-reclonerequired)), decode that set with `mysqlbinlog --include-gtids=<set>` and read the `DROP USER`, `REVOKE` and `DROP DATABASE` statements directly: that is exact evidence. Never reclone or wipe a site only to read this. Without the binary logs, treat every tenant retirement that completed in the hour before the failover (longer if the group showed replication lag) as suspect.
2. **List the retirements in the window from durable history**, not from the cluster: Kubernetes Events expire after about an hour, a removed `grants[]` entry's revoke emits no Event, and `status` forgets a retired name once the tenant is `Ready` again.
   - The `MysqlDatabase` specs' history in GitOps or the Kubernetes API audit log: removed `users[]` entries, removed hosts, removed `grants[]` entries, tenants deleted under `deletionPolicy: Delete`.
   - The secret store's version history (for example the OpenBao or External Secrets source): earlier usernames of owner and `users[]` Secrets, i.e. rotations.
   - Events still present on the tenants: `OwnerUserRotated`, `UserRotated`, `UserRemoved`, `OwnerHostsRemoved`, `UserHostsRemoved`, `DatabaseDropped`.
   When none of that history is available, a retired name cannot be reconstructed. Fall back to listing the primary's accounts and schema privileges on the group's tenant databases, and review every account no tenant record and no group credential explains with the tenants' owners. Do not drop on that basis alone.
3. **Check each candidate on the current primary** through an approved admin connection (read-only):
   ```sql
   -- rotated-away names, removed users[] entries, removed hosts
   SELECT User, Host FROM mysql.user WHERE User IN ('<old or removed username>', ...);
   -- compare each name's hosts with the hosts the tenant declares now

   -- removed grants[] entries: explicit privileges on the database, literal and legacy escaped spelling
   SELECT GRANTEE, TABLE_SCHEMA, PRIVILEGE_TYPE FROM information_schema.SCHEMA_PRIVILEGES
   WHERE TABLE_SCHEMA IN ('<database>', REPLACE('<database>', '_', '\\_'));
   -- any GRANTEE that is not the owner, a users[] account or a grants[] principal the tenant declares is suspect

   -- tenants deleted under deletionPolicy: Delete
   SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = '<database>';
   ```
4. **Before removing anything, confirm nothing else claims the name.** A name is claimed when any live `MysqlDatabase` on the group records it or grants on it:
   ```bash
   kubectl get mysqldatabases.shipstream.io -n <namespace> -o jsonpath='{range .items[?(@.spec.failoverGroupRef.name=="<group>")]}{.metadata.name}{" owner="}{.status.ownerUser}{" pendingOwner="}{.status.pendingOwnerUser}{" users="}{.status.appliedUsers[*].username}{" pendingUsers="}{.status.appliedUsers[*].pendingUsername}{" grants="}{.spec.grants[*].username}{" db="}{.spec.databaseName}{"\n"}{end}'
   ```
   and when it is a group-level principal: `root`, `replicator`, `mysql.sys`, `mysql.session`, `mysql.infoschema`, or the username of a Secret named in the group's `spec.credentials` (read only the Secret's `username` key). A schema is claimed when a live `MysqlDatabase` on the group declares it as `spec.databaseName`. A claimed name is not resurrected, it is in use: leave it.

### Safe remediation
Each step changes MySQL on the primary and replicates to every site. State the root cause, the accounts and grants affected, and the blast radius (clients still using a resurrected credential lose access), and get approval for each statement.
1. A resurrected account no live tenant and no group credential claims: `DROP USER IF EXISTS '<user>'@'<host>';`, one `user@host` at a time.
2. Resurrected privileges of a removed `grants[]` entry: revoke exactly the privileges step 3 listed, on the exact `TABLE_SCHEMA` spelling it showed, for example ``REVOKE IF EXISTS SELECT, INSERT ON `<schema>`.* FROM '<user>'@'%';``. Never use a blind `REVOKE ALL` on the schema: with `partial_revokes=ON` it can deny the principal's independent global access (see [playbook 10](#10-shared-principal-loses-global-access-to-a-tenant-schema)). Never drop a `grants[]` principal: it is shared.
3. A resurrected schema of a deleted tenant holds data again. Back it up first, and drop it only once its owners confirm it is not wanted (`DROP DATABASE`, then its owner and `users[]` accounts per step 1).
4. Record what you removed. If a credential that leaked came back, treat the window in which it was usable as exposure.

## 61. A sealed site has no InnoDB master key (`KeyringMissingInnoDBMasterKey`), or a site will not seal without one

### Symptoms
- Warning Event `KeyringMissingInnoDBMasterKey`, `bloodraven_keyring_innodb_master_key_missing{site} == 1`, or a `Sealed` site whose `status.encryptionAtRest.sites[].message` ends with `MySQL has no usable InnoDB master key and the sealed keyring cannot store one`.
- A client gets `ERROR 3185 (HY000): Can't find master key from keyring` creating a table (typically in a new schema) on the primary.
- A replica's SQL thread stopped with error 1533 (`Failed to alter: TABLESPACE mysql`) or another encrypted DDL.
- A site waits at `Unsealed` (or `Failed` after `keyring.escrowTimeout`) with `not sealing until it has an InnoDB master key` in its message.

### Cause
Every encrypted InnoDB tablespace is wrapped by the server's InnoDB master key (`INNODBKey-<server_uuid>-<id>` in the keyring). A sealed keyring is read-only, so a site sealed without one can never create it. With the default coverage, redo and undo log encryption create the key at the first start. Only with `coverage.redoLog` and `coverage.undoLog` both `false` does a site start without one: the binary log key is a different key, and `coverage.tables: false` does not prevent `ENCRYPTION='Y'`.

The operator no longer seals such a site (the seal gate). On the primary its sidecar creates the key. On a replica the topology manager creates it inside the follower-mutation gate: it lowers `super_read_only` for one `ALTER INSTANCE ROTATE INNODB MASTER KEY` with binary logging off, then restores it and reads it back. A site sealed by an older operator release can still be `Sealed` without a key; the operator reports it and leaves it `Sealed`.

### Diagnostic steps
1. Read the sidecar's verdict on every site: `./.agents/skills/bloodraven-doctor/scripts/sidecar-probe.sh -n <ns> <group> keyring`. `innodbMasterKey: false` is the finding. `unknown` means the sidecar cannot tell right now (MySQL not answering or restarting, or the keyring changed since it last checked the server's identity around it; it clears at the next poll); `not-reported` means it predates the field. Read neither as `false`. A key of the server's previous identity (after a clone) counts only while the `mysql` tablespace, redo or undo log is encrypted; a tenant's encrypted table is not enough.
2. Find the coverage: `kubectl get mfg <group> -n <ns> -o jsonpath='{.spec.encryptionAtRest.coverage}'`.
3. On each replica, read its applier: `SHOW REPLICA STATUS\G` (`Replica_SQL_Running`, `Last_SQL_Errno`, `Last_SQL_Error`).
4. For a site held at `Unsealed`: the message names who creates the key. On a replica it carries the operator's last attempt error. Operator logs: `created innodb master key on follower`, `could not create innodb master key on follower`, `follower super_read_only not restored after master key creation`. Metric: `bloodraven_keyring_innodb_master_key_creations_total{outcome}`.

### Safe remediation
A site held at `Unsealed` heals on its own once the key exists. Fix what the last attempt error names (privileges, a site the operator does not observe as a reachable read-only replica) and wait. The operator only creates keys on a poll with one healthy writable primary, no failover pending and no old-primary recovery in progress (a site blocked in recovery holds back only itself), one replica per poll, so a degraded group waits until it is healthy again.

For a `Sealed` site without a key, follow this order. Each rotation is a pod roll of that site and needs approval:
1. **Each keyless replica, one at a time:** rotate it (`kubectl annotate mfg <group> -n <ns> bloodraven.shipstream.io/rotate-keyring=<site> --overwrite`) and wait for `Sealed`. The rotation unseals it, and the gate holds it until it has a key. The rotation's statement, which the operator runs on the replica once its pod runs the writable keyring (and only while the primary is healthy), gives it one; the operator does not create a key for a site that is rotating. If its applier already stopped on error 1533, the writable keyring after the roll lets the stopped event apply. If the rotation waits after the roll, follow [the rotation playbook](#a-replicas-keyring-rotation-waits-or-fails): the site stays `Unsealed` (`Failed` after `keyring.escrowTimeout`) with `unsealReason: Rotation` on its writable keyring and is not promoted, and a reclone cannot replace it meanwhile (clone admission waits for the rotation). A keyless `Sealed` replica whose applier stopped on 1533, with no rotation in progress, can be recloned instead of rotated (`kubectl bloodraven reclone <group> <site> -n <ns> --cold`): it keeps the key of a donor whose `mysql` tablespace is encrypted, and otherwise the operator creates its key before resealing it. Then confirm the stopped event applied and the replica caught up (`Replica_SQL_Running: Yes`, `Seconds_Behind_Source` falling). Never skip the event.
2. **Planned failover onto a repaired replica** (playbook 5 preflight). The active primary cannot be rotated.
3. **Rotate the former primary, now a replica, promptly.** Until it is rotated, its applier can stop on error 1533 when the new primary runs encrypted DDL. That is expected, and it resumes after its rotation.

### What NOT to do
- Never run `ALTER INSTANCE ROTATE INNODB MASTER KEY` by hand with binary logging on. It replicates: every replica gets an errant GTID, and the statement fails on every sealed replica.
- Never lower a replica's `super_read_only` by hand. The operator serializes that with planned failover, ordered updates, promotion and clones; a manual lift races them.
- Never skip the stopped event on a replica (`sql_replica_skip_counter`, an empty transaction for its GTID). The replica would silently miss the DDL.
- Do not patch `status.encryptionAtRest` to unseal or seal a site.

## 62. Emergency failover held back until the old primary is fenced

### Symptoms

- Normal Event `FailoverAwaitingOldPrimaryFence` (`emergency failover to <candidate> held back until the old primary <site> is fenced: its fence is not proven yet; <reason>`), or Warning `FailoverBlockedOldPrimaryFenceFailed` when blocked.
- Operator WARN `emergency failover: demoting the old primary before promoting; its sidecar fences it` (once per site added to the demotion set), then WARN (ERROR with `blocked=true`) `emergency failover waits for the old primary's fence` with `oldPrimary` and a `reason`, per old primary.
- The group is `NoPrimary` or `SiteUnhealthy` with no promotion yet.
- Warning `FailoverLegacyOldPrimaryUnproven` and WARN `emergency failover: promoting past an old primary whose sidecar may predate the operator lease` after a promotion during the first roll after an upgrade from v1.10.0.
- Every site read-only after an operator outage (`NoPrimary`), with `status.fenceGate.lastPrimary` set: the self-fenced last primary of issue #391.
- INFO `emergency failover deferred: another pod of the candidate's site may still be writable` (`candidate`, `otherPods`) or `emergency failover deferred: pods of the candidate's site the operator has not heard may still hold a lease` (`candidate`, `armedAt`): the old primaries may be proven, but the promotion would leave a second writable pod on the candidate's own site.
- INFO `fence gate: a silent witness pod no longer exists; it no longer keeps its site from vouching` (`site`, `pod`): a witness pod that left without a termination report was looked up and is gone from the API; the gate no longer waits for it.
- INFO `split-brain auto-resolve: promoting the policy's winner the fence gate held back` (`winner`): with `sitePriorities`, the winner is promoted once the losers are proven fenced.
- WARN `emergency failover aborted; old primary left fenced: another old primary keeps its writes` with a `PromotionRefusedCandidateBehind` outcome `leftFencedBesideAnother`: a refused failover had several writable old primaries and gave the writes back to one (`keeps`); with `keepsReleased=false` that release refused or failed and neither serves writes; see playbook 53.
- INFO `operator fence hold: the source is demoted while the operator holds its fence` (`site`, `owner`) and `operator fence hold ended` (`site`, `reason`): a maintenance handoff or planned failover holds the fence it set on its source. The source's sidecars report it demoted and fenced, renew no lease and do not clear the fence. Not an emergency failover; the gate does not wait on it.
- INFO `maintenance handoff: waiting for a safety-net clear of the source's fence that may still land` (`candidate`, `until`), or a planned failover attempt retried with `a sidecar of the source "<site>" may still clear its fence until <time>`: the grant waits up to about 8s, then re-proves the source's fence. An abort whose `error` contains `the source's fence is not proven right before the grant` granted nothing.
- INFO `emergency failover: restarted the candidate's replication after a refused promotion`, WARN `… could not restart …`, or WARN `emergency failover: the refused promotion left the candidate without a replication channel; old-primary recovery re-points it`: the gate refused a promotion after `STOP REPLICA` (restarted) or after `RESET REPLICA ALL` (no channel until recovery re-points it).
- INFO `primary re-assert: its last lift was undone; re-asserting again before the cooldown` (`site`): the re-asserted primary was fenced again; retried after 10s, at most twice per cooldown.
- INFO `failover: promoting the last failover's target again before the cooldown` (`site`, `lastFailover`, `cooldown`): the new primary turned read-only while the site it replaced was still down; the same site is promoted again without waiting for the cooldown, at most twice in a row.
- Sidecars briefly report the operator answering `503` on `/active-site` right after a spec edit: the replaced (or retired) topology manager answers nothing and records nothing; the sidecar asks again and its successor answers. Not an incident unless it lasts.

### Cause

Every emergency failover waits for the fence gate, whether or not the operator's own `super_read_only` write landed: its connection reaches the site's address, which may already reach a replacement pod while the old pod still runs (#394). The operator demotes every site that may still be writable (the last failover target, every writable site, `status.fenceGate.lastPrimary`, the last active site, every promotable `Unreachable` or `Unknown` site) in one publication; each sidecar of a demoted site fences its MySQL or kills `mysqld`. The candidate is promoted once every old primary is proven:

- **Pod proof.** Every pod of the site the operator heard from in the fence window (its own report, a peer's relay, the operator's SQL `@@hostname` read, or an answer naming it `activePod`) reported `fenced`, `killed` or `absent` with its member's token or confirmed after the demotion, or reported during its shutdown that `mysqld` stopped. A replacement pod's report proves only the replacement. And a **witness** (a peer site's sidecar) must vouch, from what it reported later, that no pod the operator never heard can still hold a lease.
- **Lease bound.** Otherwise, `sidecar.leaseTimeout` + about 10s after the demotion (30s with the defaults), once a witness vouches that no peer kept the old primary writable past its lease.
- **No witness:** the gate waits until one reports. In a two-site group the only witness is the candidate's own sidecar.
- **Cold window:** a new operator process (restart, leader change) proves nothing from before its start; a failover within about 60s of the start waits until about 60s after it (`bloodraven_fence_gate_pod_proof_armed` 0).
- **Legacy window:** while `status.fenceGate.sidecarTiming.legacyPossible` is true (`bloodraven_fence_gate_legacy_primary` 1; a v1.10.0 sidecar may still run), the gate promotes on the labelled legacy path: `early` on the pods' proofs or a pinned `super_read_only=1` read-back, `deadline` at the lease deadline, unproven.
- **Blocked:** a pod's sidecar reported `failed` (it could neither set `super_read_only` nor kill `mysqld`). The failure is kept in `status.fenceGate.unresolvedFenceFailures`, survives operator restarts, never ages out, and is lifted only by a later proof of the same pod or by an administrator. A failure beyond the 32 status entries keeps blocking in memory.
- **The candidate's own site:** before the clears the gate also requires that no other pod of the candidate's site may be writable: every other pod of it heard in the window has a standing proof of its fence, and, when the site was the last primary's, every other pod that may hold its writes (`bloodraven.shipstream.io/last-writer`) has ended or is out of its lease. A read-only or fenced answer of the old pod is no such proof. A split-brain winner's own pod is excluded.
- **Witness pods that left:** every heard pod of a witness site must vouch. A witness pod silent for longer than its check interval plus the request timeout is looked up (uncached `GET`); NotFound means its containers stopped (a force deletion is the exception), so it no longer blocks. It counts from the lookup plus the attestation lifetime (about 38s with the defaults), whether its last report came before or after the demotion: until it went it may have told the old primary's pods the operator was down.
- The old primary set counts the last failover target, `lastPrimary`, the last active site and every writable site whatever their role now; only the `Unreachable`/`Unknown` expansion is limited to `PrimaryCandidate` sites. A read-only site whose latest probe answered writable (someone lifted its fence) holds the promotion back until it is classified: INFO `emergency failover deferred: a site answered writable and is not classified yet` (`candidate`, `site`), a few seconds.

### Diagnostic steps

1. Run `triage.sh`: section 2b prints `status.fenceGate` (last primary, timing ceiling with `legacyPossible`, unresolved failures), this group's fence gate gauges and the gate's Events.
2. Read the wait's `reason`:
   - `no peer sidecar vouches that the old primary's operator-outage attestations have ended (witnesses: <sites>, last heard <time>)`: no witness. Find why every other site's sidecar is silent: `sidecar-probe.sh -n <ns> <group> ping` (`operatorReachable`), the pods' sidecar containers (crash loop, image pull), the auxiliary Service and NetworkPolicy between the sidecars and the operator.
   - `pods of <site> this operator has not heard may still hold a lease (pod proof armed at <time>)`: the cold window after an operator start. Bounded; wait.
   - `waiting until <time> for its sidecar to fence it`: the lease bound. Bounded; wait. A `; no pod proof: pod <pod> ...` tail names the pod that keeps the pod proof from holding (a pod heard only over SQL, an old pod beside its replacement).
   - `legacy sidecar possible: waiting until <time>`: the legacy deadline. Bounded.
   - `its sidecar still reports it writable past the fence deadline` or `blocked=true`: a pod is not fenced. Go to step 4.
3. `sidecar-probe.sh -n <ns> <group> ping` on every site: the candidate's sidecar should show `operatorReachable: true` and a `view` whose `demotes` lists the old primary; the old primary's, if it answers, its `fence.state`. `... peer` prints each pod's view with its `activePod` and says which pod is the active pod.
4. For `blocked`: the failing pod's sidecar logs (`SELF-FENCING FAILED: could not kill mysqld`, with the error). Check `shareProcessNamespace: true` and that the `sidecar` and `mysql` containers run as the same uid (`kubectl get pod <pod> -o jsonpath='{.spec.shareProcessNamespace} {.spec.containers[*].securityContext}'`). For a pod listed in `unresolvedFenceFailures` that no longer exists, confirm where it ran: `kubectl get pod <pod>` (gone?), its node (`NotReady`, deleted, or powered off as confirmed by the infrastructure).
5. An ERROR `two pods of one site answered writable`: check both pods; only the active pod may be writable. It is logged only while the earlier pod's latest read is still writable, so a replacement after the old pod was fenced does not log it.
6. An INFO `emergency failover deferred: …candidate's site…`: list the candidate's site's pods (`kubectl get pods -l bloodraven.shipstream.io/site=<candidate>`). `otherPods` names pods without a standing fence proof: usually an old pod beside its replacement, or a pod on a lost node. A pod that is gone (`NotFound`) stops counting once it leaves the fence window; a running one needs its sidecar to report a fence or its graceful shutdown. `lastPrimaryPods` names pods that may still hold the last primary's writes: one that shut down cleanly is let go at once (INFO `last primary pod: the pod has ended; its mysqld cannot start again`), one that was lost needs a witness and about 60s without contact, whatever the API says about it. `armedAt` empty means no witness vouches yet (as in step 2).
7. A WARN `pod identity unavailable: MySQL @@hostname may be truncated`: the site's hostname names no listed pod, so its failovers take the lease bound, and while it is the primary the answers name no active site. Look for a pod with a name over 63 characters carrying the site's labels (the Deployment never creates one) and check that the operator can list the group's pods. Long group or site names alone do not cause it.
8. After an operator outage with every site read-only: look for `re-asserting fenced promoted primary` (`authority=lastPrimary`, `podCheck=samePod`; `podCheck=ghostFree`, with an empty `pod` for a site whose hostname names none; never while `legacyPossible` is true, and not while a pod of the last primary's site is heard that may still run: see step 7) or INFO `primary re-assert deferred: ...` (another pod of the site may still be writable, or unheard pods may still hold a lease). The re-assert needs every peer reachable and read-only and holding nothing the last primary lacks. Legacy sidecars that still poll elsewhere in the group do not stop the `samePod` re-assert.
9. A re-asserted primary that its own sidecar fenced again right away: the sidecar's logs around the lift. A sidecar that had proven its fence asks the operator again before it treats a writable read as a lift to undo, so a re-fence means the operator still demoted the site, named another pod, or did not answer (check `operatorReachable`). From just before the lift the operator's answers already name the re-asserted site, so a sidecar that restarted while it was fenced does not fence the lift with its safety net. A lift that was undone is re-asserted again after 10s, at most twice per `failoverCooldown` (INFO `primary re-assert: its last lift was undone; re-asserting again before the cooldown`); after that the next re-assert waits the cooldown.
10. A maintenance handoff or planned failover in progress: INFO `operator fence hold: …` names the held source. Its sidecars show it in `demotes` (`sidecar-probe.sh ... ping`); that is the operator's own hold, not an emergency failover. Once the promotion is recorded the answers name its target while it is pending (until a poll observes it; at most 30s, or `2×pollInterval+10s` when longer), never the source from a read made before the promotion; the recorded promotion keeps the source held until a poll observes another site active (`operator fence hold ended`, `reason` `another site is the active site`), or lapses it at the first poll after that window when the target was never observed (`the promotion that held it lapsed before a poll observed it`). A spec edit during the handoff hands the promotion to the successor (INFO `took over a promotion a retired topology manager recorded`). If `operator fence hold ended` never follows after the operation ended, check whether the handoff's `read_only=OFF` was unconfirmed (`ordered update: handoff promotion returned an error …`), its release was left fenced beside another writable site (step 12), or the planned run ended in an automation hold; the hold ends once the topology settles or the automation hold is acknowledged. With a `pollInterval` longer than a pod's replacement time, the source's replacement pod may boot while the hold stands: its sidecar logs WARN `SELF-FENCING: mysqld refuses connections (booting or stopping); not killing it, fencing again when it answers` and fences `mysqld` once it answers; it no longer kills the booting `mysqld`.
11. A refused promotion (`failover failed` after the gate no longer held): `emergency failover: restarted the candidate's replication after a refused promotion` is normal. With `… left the candidate without a replication channel …` the candidate has no channel until a primary is confirmed and old-primary recovery re-points it; check `SHOW REPLICA STATUS` on it, and expect its lag to grow until then.
12. If the operator logged WARN `maintenance handoff: source left fenced: another site answers writable` or `emergency failover: old primary left fenced: another site answers writable` (`oldPrimaryFence=notReleased`), read `sites`, `pendingClears` and `pendingProofs`. Check `gtid-audit.sh`, read-only flags and hand edits only for writers listed in `sites`. Read each `site/pod: reason` entry in `pendingProofs`. A writable SQL result on the original pod stands until a later read-only result on it, a permanent end or a covering gate proof. A replacement cannot answer for the original. For `no pod listing`, check API visibility and accepted reports. For `no read since floor`, check every listed pod, including evicted and stuck Terminating pods. A silent pod can be witnessed out after the restart wait only while the site has no unresolved fence failure. A pending clear by itself gives no evidence of a manual write. WARN `planned failover: rollback leaves the source fenced: another site answers writable` (run `SourceLeftFenced`) and INFO `primary re-assert deferred: another site answers writable` use `sites` for observed writers. Never unfence the source by hand while another site may be writable. If `primary re-assert: failed to restore super_read_only after deferring the lift` appears, check both flags on the target.
13. A planned or handoff grant in `triage.sh` section 2b. Match `by` (`planned:<runID>` or `handoff`), `site`, `pod` and `at` to the operation. A blank pod means its identity is unknown. On ERROR `write grant held before the clears`, that pass sent neither clear. Check `error`, the operator's ability to read and patch the group within the 2s budget, its leadership and the source fence. INFO `restored a pod an unrecorded promotion sent its clears to` means a previous process may have sent clears. An API write can land just before a crash. Keep both the source and any replacement fenced until the operator resolves the grant. A replacement with the same UUID and GTIDs cannot prove the old pod stopped. A plain clear stalled in MySQL can still install late.
14. Warning Event `WriteGrantPending` and WARN `maintenance deferred: an unrecorded write grant is outstanding` can appear beside a healthy primary. Match `site`, `pod` and `by` to the grant and check `previousPods` for earlier identities. Restore group patch access for a pending withdrawal. Even if neither clear was sent, the source can remain fenced until the patch succeeds. For a live replica, restore contact, check the sidecar receives the site's `demotes` entry and allow one or two polls after the clear deadlines for a fresh token confirmation or verified pinned read. A restored grant normally waits about 22 seconds cold or 15 seconds warm with default timing. In `NoPrimary` check `pendingProofs` and the evidence demotion. A crash between clears can leave `read_only=ON` and `super_read_only=OFF`. The operator can verify that exact target pod on a pin and remove its grant durably before source recovery. Re-assertion separately raises and verifies the peer fence. A transient MySQL stop or a replacement's read cannot prove the pod permanently stopped. A blank pod, including in `previousPods`, needs a fresh uncached list after the deadlines and a peer witness for unheard pods. Use `confirm-pod-gone --site <site> --pod <pod>` only for a named pod proven permanently stopped. Even confirming every listed pod leaves the witness requirement. If every pod except the one answering has verifiably stopped for good, `--unknown-pod --survivor <pod>` can cover the unheard siblings. On the active site the survivor must be the verified serving pod. Never confirm that pod gone or edit the grant away.

### Safe remediation

- Bounded waits (lease, cold window, legacy deadline): nothing to do.
- A grant can block rollback before the target's channel is restored. Restore contact with the granted pod or a witness. If `LastPrimaryPodUnproven` names a target that has no replacement yet, use its explicit `--site` in the preview below. Do not edit `last-writer` or downgrade with grants outstanding.
- Replacement of the primary's pod held back (`lastPrimaryPods`) with the other site down: restore that site's sidecar (its `mysqld` need not run); the replacement is promoted about 60s after the old pod was last heard. Do not make the replacement writable by hand.
- The same, and that sidecar cannot be brought back (Warning `LastPrimaryPodUnproven` names the pod): only a human can end the wait. Run the plugin without `--yes` first, which writes nothing and prints the pods, their nodes and the nodes' state:
  ```bash
  kubectl bloodraven confirm-pod-gone <group> -n <ns> --site <site> --pod <pod>
  ```
  Ask the user how they know that the pod's `mysqld` is stopped. Sufficient: its node is powered off or destroyed (hypervisor, cloud console), or on the node the kubelet is stopped and `crictl ps` lists no container of the pod. Not sufficient: `NotReady`, `Terminating`, absent from the API, force-deleted, unreachable. Then, with explicit approval, delete the pod if the API still runs it (never `--force`) and repeat the command with `--yes`. The operator answers with Event `PodConfirmedGone`, or `ConfirmPodGoneRejected` with the reason (heard again: it still runs). When the Event names several pods, each needs its own proof and its own command. `--unknown-pod --survivor <pod that answers>` replaces `--pod` when the Event speaks of a pod the operator could not identify; it speaks of every pod of the site but the one that answers, so each of their nodes needs the same proof.
- No witness: restore a peer sidecar's path to the operator (fix its image or crash loop, the auxiliary Service, NetworkPolicy). The failover proceeds within a few seconds of its first report.
- Blocked, the pod still exists: with approval, stop it gracefully (`kubectl delete pod <pod>` without `--force`, or scale its site down). Its sidecar keeps running until `mysqld` has exited and reports that, which proves that pod's fence and lifts its failure (sidecar logs `sidecar terminating: mysqld stopped`, then `sidecar terminating: done reason=acknowledged`). Then let the group roll onto the current pod template.
- Blocked, the pod is gone for good (its node was lost and you have confirmed its `mysqld` is not running): with approval, remove its entry from status, a break-glass status write that needs RBAC on `mysqlfailovergroups/status` (the `test` guards the index):
  <!-- bloodraven:break-glass-status-write:start -->
  ```bash
  kubectl -n <ns> get mysqlfailovergroup <group> -o jsonpath='{.status.fenceGate.unresolvedFenceFailures}'
  kubectl -n <ns> patch mysqlfailovergroup <group> --subresource=status --type=json -p \
    '[{"op":"test","path":"/status/fenceGate/unresolvedFenceFailures/<i>/pod","value":"<pod>"},
      {"op":"remove","path":"/status/fenceGate/unresolvedFenceFailures/<i>"}]'
  ```
  <!-- bloodraven:break-glass-status-write:end -->
  The operator logs WARN `fence gate: an unresolved fence failure was removed from status; it no longer blocks failover`. A sidecar that still runs and still cannot fence reports the failure again within a second.
- Legacy window: let the ordered update replace the old sidecars and hand off each primary promptly; avoid maintenance on primary nodes until `legacyPossible` clears. After a `FailoverLegacyOldPrimaryUnproven` promotion, check that the old primary is not writable (`gtid-audit.sh`, its `@@read_only`/`@@super_read_only`).
- For a self-fenced last primary (#391), let the operator re-assert it. The first 22s after operator startup also cover the previous leader's answers. An in-process manager replacement inherits the original deadlines. During this interval a new planned failover waits in admission and a new ordered update waits before fencing. An already fenced run waits before the grant, including a `WasWritable` resume.
- For INFO `primary re-assert deferred: a safety-net clear of a peer's fence may still land`, compare `until` with UTC now. The deadline can move with a later answer naming `peer` active without demoting it. Look at DEBUG for repeats. Match the read-only probe to the pod in `pendingProofs` and check that it started at or after the deadline. Without a witness, use `kubectl bloodraven confirm-pod-gone <group> --site <site> --pod <pod>` only when independent evidence establishes that the pod cannot run MySQL again. Never infer a stop from a terminal phase, deletion or a lost node alone. The handoff and emergency release warnings about a writable site can also mean a clear is pending. A planned rollback retries until its deadline. A permanent end of the named pod can predate its deadline. A reader that has never been a writer adds no restart delay even if it answered once and then disappeared.
- A hold with `owner=evidence` can start without a failover. Check both the held site and every pod of its witness. The operator rechecks on each poll in `NoPrimary`. A writable report past the fence deadline starts a new proof clock. For `unidentified writer needs site proof`, restore an authenticated witness and resolve fence failures. A named pod confirmation cannot establish the identity of that writer. The re-assert target stays unnamed until the last proof succeeds.
- When no witness can cover the unidentified read, first verify on **every** relevant node that every other server of this site is stopped permanently. A missing API object alone proves nothing. Check that the only survivor is answering with both read-only flags on. Preview `kubectl bloodraven confirm-pod-gone <group> -n <ns> --site <site> --unknown-pod --survivor <pod>`. The assertion covers every pod except that survivor. Obtain explicit approval before adding `--yes`. Expect a quiet window and the `PodConfirmedGone` Event. A wrong confirmation can create two writers and lose data.
- For INFO `primary re-assert deferred: a peer's fence is not proven right before the lift`, read `error`. Compare the named peer's pod, `server_uuid`, flags and `GTID_EXECUTED`. The operator restores the target's fence and retries. Restore peer reachability if probes fail. Keep the fence in place. Pre-protocol-3 sidecars lack a proven 22s bound, and a plain clear stalled inside MySQL may still install late (#435).
- Operator fence hold, handoff waiting for a safety-net clear, refused promotion that restarted the candidate's replication: nothing to do. A candidate left without a channel: let old-primary recovery re-point it; do not re-create the channel by hand.

### What NOT to do

- Do not make the replica writable by hand while the old primary may still take writes: that is the dual-writable window the wait exists to prevent, and every transaction the old primary commits meanwhile becomes divergent.
- Do not `SET GLOBAL super_read_only=OFF` (or `read_only=OFF`) by hand on a self-fenced unique primary: the operator re-asserts it with the checks a hand edit skips (every peer read-only and behind, no other pod of the site writable).
- Do not lower `sidecar.leaseTimeout` mid-incident to shorten the wait: the gate waits the longest timing any running sidecar may still have, until the rollout finishes.
- Do not restart or kill the old primary's sidecar: it is the agent that fences it.
- Do not force-delete a pod on a partitioned or unreachable node: a force delete gives no shutdown report, so the gate waits the full lease (or stays blocked when that pod reported `failed`), and the pod's `mysqld` may keep serving its clients meanwhile.
- Do not remove an `unresolvedFenceFailures` entry before confirming that pod's `mysqld` is not running.
- Do not remove the `bloodraven-aux-token` projection from the group's pods or the operator's `create tokenreviews` grant to quiet rejected reports: without the projection the group takes the legacy path, without the grant no report is accepted (playbook 63). A `curl` of `/active-site` by hand is harmless now: without the pod's token it carries no weight.
- Do not force-delete a witness pod (any pod of a site other than the old primary's) whose node may still run it: the gate takes a pod the API no longer has for stopped (residual 4).
- Do not grant `SUPER` or `CONNECTION_ADMIN` to application users: `read_only`, which a restarted `mysqld` boots with, does not stop them.

## 63. Sidecar reports not authenticated

The operator counts a sidecar's `/active-site` report as fence evidence only when the report carries the sidecar's projected ServiceAccount token (audience `bloodraven-aux`, mounted at `/var/run/secrets/bloodraven/aux/token` in the sidecar container only), a TokenReview accepts the token, and the token's pod is the pod, site and group the report names. Reports without it are answered (the sidecar still learns the active site) but prove nothing: the old primary's fence then needs the lease bound (about 30s) instead of its pod's own report, and the sidecar's safety net does not lift its fence on an unaccepted answer.

**Signals**
- Warning `SidecarReportsUnauthenticated` on the group (hourly per pod), `bloodraven_fence_gate_unauthenticated_pods` > 0.
- Sidecar WARN `operator did not accept this sidecar's report` (`reason`, `operator`), or `aux token unreadable; reporting to the operator without it`; its `/status` `operatorReport` shows `accepted: false` and the reason.
- Operator WARN `aux report rejected` (`namespace`, `group`, `site`, `pod`, `reason`), at most once per 10 minutes per pod and reason; `bloodraven_aux_auth_total{result="rejected"}` by `reason`.
- Operator ERROR `aux authentication unavailable` (`check`, `reason`), `bloodraven_aux_auth_ready` 0, Warning `AuxAuthenticationUnavailable`: the operator cannot review any token. `check=slow` means its canary review worked but took longer than 1s in two rounds in a row: fresh reviews of sidecar tokens time out, so treat it like an outage and look at the API server's latency.
- Operator WARN `aux authentication canary slow`, `bloodraven_aux_auth_canary_slow` 1 while `bloodraven_aux_auth_ready` stays 1: one slow round, a blip. Nothing to do unless it repeats.
- `bloodraven_aux_token_cache_entries{cache="bound"}` near 4096: the fleet has more pod tokens than the cache holds, and those pods' reports each cost a TokenReview, so a TokenReview fault hits them at once. Tokens of pods outside the managed groups never count there (they go to `cache="unbound"`, which evicts its oldest).
- Warning `SidecarPodIPSignalUnavailable`, `bloodraven_aux_pod_ip_signal_available` 0: requests arrive through SNAT, a mesh or a proxy.

**Diagnose**
```bash
# Each pod's view of the operator's verdict.
./scripts/sidecar-probe.sh -n <ns> <group> status
# Why the operator rejected them.
kubectl -n <operator-ns> logs deploy/bloodraven | grep 'aux report rejected' | tail
# Whether the operator can review tokens at all.
kubectl auth can-i create tokenreviews.authentication.k8s.io --as=system:serviceaccount:<operator-ns>:<operator-sa>
kubectl -n <operator-ns> logs deploy/bloodraven | grep 'aux authentication' | tail
```

**By reason**
- `no-token`, `malformed`: the sidecar sent no usable token. Check that the pod has the `bloodraven-aux-token` projected volume and that the sidecar container mounts it (a pod of a template from before authenticated reports sets `legacyPossible` instead; let its rollout finish). A proxy or mesh in `spec.sidecar.operatorEndpoint` that strips the `Authorization` header does the same: exempt the operator's port 8082 from it.
- `wrong-audience`, `invalid`: the token is not one the cluster issued for `bloodraven-aux` (a hand-made token, a token of another cluster, or the API server's service account issuer changed). Restart the pod only after checking the issuer. An `invalid` with a `reviewError` in the operator's `aux report rejected` line carries the TokenReview's own error: a bad signature, an expired or invalidated token is a credential problem; an authenticator that could not finish (a webhook timeout, a lookup error) is transient, is not cached, and the next request is reviewed again.
- `pod-mismatch`, `site-mismatch`: a valid token of another pod or site. Either something replays tokens (treat as a security incident: find the client in the operator's `aux report rejected` lines) or a proxy merges requests. Never "fix" it by relabelling pods.
- `pod-mismatch` from a pod whose `bloodraven.shipstream.io/failover-group-uid` label is not the group's current `metadata.uid` (`kubectl -n <ns> get pods -l bloodraven.shipstream.io/failover-group=<group> -L bloodraven.shipstream.io/failover-group-uid` against `kubectl -n <ns> get mfg <group> -o jsonpath='{.metadata.uid}'`): a pod of an earlier incarnation of a group deleted and recreated under the same name, still terminating. Expected; it ends when the old pod is gone. The new group's pods carry the new UID. Never copy the new UID onto the old pod: its token would then prove for the new group.
- `unverifiable`: the TokenReview failed, timed out (1s), or the pod is not listed yet. Transient right after a pod starts; persistent together with `aux authentication unavailable` means the operator lost the `create tokenreviews` grant (restore the chart's ClusterRole) or cannot reach the API server.
- `rate-limited`: more requests than the review budget. Each listed pod has its own allowance for tokens whose claims name it by UID, so a pod's own sidecar is rate-limited only by a client that names its pod UID (it read the group's pods from the API): find the client in the `aux report rejected` lines. Otherwise look for a flood from outside the group.

**Effects to expect**
- With warm caches (tokens reviewed within the last hour) an authentication outage changes nothing.
- During a group-wide outage with cold caches, every emergency failover that needs sidecar evidence waits until authentication works: the gate's wait reason names `no accepted report from its sidecar`. Restoring authentication lets the next report prove, within a poll.
- With `SidecarPodIPSignalUnavailable`, the same outage puts the group on the labelled legacy path (`deadline` ~30s) instead.

**Do not**
- Do not remove the aux token projection or the `tokenreviews` grant to silence the Warnings.
- Do not hand-clear a sidecar's fence because its reports are rejected: it stays fenced on purpose until the operator accepts a report naming its pod as active.

## PITR binlog seal waiting or failed

Read the latest seal using `kubectl bloodraven seal-binlog <group> -n <namespace> --status -o json`. Compare `status.request.id` with the submitted UUIDv7 before interpreting the phase. For `Pending`, check the current writable site's identity, `PITRArchiveBindingReady`, the sidecar version, and `status.lastAttemptAt`. For `AwaitingArchive`, check archive identity and backlog on the named site. Use the failure message to investigate primary churn, an ambiguous rotation, or an upload that could not be verified. Submit a fresh ID after resolving the cause. Use the normal restore verification flow to assess a target time.

## A replica's keyring rotation waits or fails

### Symptoms
- A replica stays `Unsealed` (or `Failed` after `keyring.escrowTimeout`) with `unsealReason: Rotation` after its rotation roll, with one of these messages:
  - `waiting for the operator to rotate the replica's InnoDB master key`, possibly with `(the operator rotates replicas only while the primary is healthy)` or `(once the group's topology manager runs)`, and `; the last attempt failed: <error>; retrying`;
  - `the new master key is escrowed; waiting for MySQL to finish re-wrapping the tablespace keys`;
  - `rotation escrowed as <secret>; waiting for the rotate-keyring request to be cleared before sealing` (phase `Escrowed`).
- Operator WARN `could not rotate innodb master key on follower`, `follower super_read_only not restored after master key rotation`; INFO `follower innodb master key rotation aborted`.
- `bloodraven_keyring_follower_rotations_total{outcome="failure"}` or `{outcome="aborted"}` increasing; planned failovers waiting with `RecoveryInFlight` while a rotation runs.

### Cause
Since #393 the operator, not the replica's sidecar, rotates a replica: its topology manager lifts `super_read_only` (`read_only` stays ON), runs `ALTER INSTANCE ROTATE INNODB MASTER KEY /* bloodraven:follower-key-rotation */` with binary logging off, and sets the fence back ON. It does so only on a poll with exactly one healthy writable primary and no failover, re-assert or recovery pending, one section at a time, and never on a site another flow owns (a reclone, an old-primary recovery). The rotation re-wraps every encrypted tablespace key: seconds at tens of thousands of tablespaces, more beyond; meanwhile it holds the follower-mutation gate, so planned failovers, ordered updates and pod replacements wait. MySQL stores the new key when the rotation starts, so the operator seals only once the verified escrow holds a key of the replica's own `server_uuid` outside `status.encryptionAtRest.sites[].rotationBaseline` and its own check finds no rotation running and the fence ON.

Common causes of a wait: no healthy primary; the operator's topology manager not running; ERROR 1290 when the sidecar's safety net raised the fence between the lift and the statement (retried after 5s, reported after three in a row); missing privileges; a rotation still running in MySQL (large datasets beyond `innodb_open_files`, a slow disk); an aborted rotation whose fence waits for MySQL to finish.

### Diagnostic steps
1. Read the site's status: `kubectl get mfg <group> -n <ns> -o jsonpath='{.status.encryptionAtRest.sites[?(@.name=="<site>")]}'` (`phase`, `unsealReason`, `message`, `rotationBaseline`).
2. Read the operator's logs for the site: the messages above, with `error` or `reason`.
3. On the replica, see whether a rotation runs: `SELECT ID, COMMAND, TIME, STATE, INFO FROM information_schema.PROCESSLIST WHERE INFO LIKE '%ROTATE INNODB MASTER KEY%';` (an operator rotation carries `/* bloodraven:follower-key-rotation */`), and the flags: `SELECT @@read_only, @@super_read_only;`.
4. Read the replica's keys against the baseline: `SELECT KEY_ID FROM performance_schema.keyring_keys WHERE KEY_ID LIKE CONCAT('INNODBKey-', @@server_uuid, '-%');`. A key not in `rotationBaseline.innodbKeys` means the rotation has started or finished.
5. `./.agents/skills/bloodraven-doctor/scripts/sidecar-probe.sh -n <ns> <group> keyring`: the escrow (`escrowedDigest`, `escrowedVersion`) must catch up with the live keyring after the rotation.

### Safe remediation
- **No healthy primary**: restore it (the rotation target cannot be promoted meanwhile). The rotation proceeds on the first poll with one healthy primary.
- **Rotation running in MySQL**: wait. It cannot be killed (a `KILL` does not stop it), and neither the operator nor the replica's sidecar sends a fence write to a `read_only=ON` server while it runs, because one would wait behind it for the global read lock and stall the applier; the sidecar fences on its first attempt after the rotation ends. A server that reads `read_only=OFF` is always fenced: its sidecar's write gives up after 2s behind the rotation and the sidecar restarts `mysqld` (playbook 65). Size `spec.encryptionAtRest.keyring.escrowTimeout` above the expected rotation time if the site keeps turning `Failed` (it still completes).
- **Repeated failures**: fix what the error names (privileges of the operator account, a site the operator does not observe as a reachable read-only replica). The operator retries on its own.
- **`Escrowed`, waiting for the request to be cleared**: the operator removes the `rotate-keyring` annotation itself; if a patch keeps failing, look for an admission webhook or RBAC rejecting metadata patches of the group. Removing the annotation by hand is safe only when it still names this site and the site is `Escrowed`.
- **After an operator restart mid-rotation**: nothing; the new process checks the server first and does not rotate again when the new key exists, and its fence audit raises a fence a lift left down.
- **After the operator was rolled back to a release before #393 mid-rotation** (the site message reads `waiting for MySQL to complete the requested keyring rotation` or `keyring rotation failed; waiting for retry: …`, which only an older operator writes): the older operator waits for the sidecar's `rotateDone`, and a pod this release started never reports it (it no longer gets `BLOODRAVEN_KEYRING_ROTATE`; under `OrderedUpdate` the older operator does not restart the pod for that difference alone, because the spec hash is the same). Roll the operator forward to the release that started the rotation (or later): it proves and finishes the rotation from the server and the escrow, without the sidecar, and seals the site. Nothing else makes the older operator progress reliably. Until then the replica is not a promotion target.
- **A pod replacement refused with `a keyring rotation of <site> still runs on its server` or `the session that sent the keyring rotation of <site> … is still open`**: an aborted rotation still runs (or may still start) in that mysqld; wait, the reconcile retries. A refusal ending `which did not answer, and nothing shows its mysqld gone` means MySQL does not answer while Kubernetes still shows its mysql container running on a Ready node (connections exhausted, a network path cut): find out why the operator cannot reach it. The refusal ends by itself once the site has no pod, its pod terminates, its mysql container stops running (a crash loop) or its node turns NotReady; INFO `replacing the pod of a site whose keyring rotation's fence is owed: its server does not answer` names the `evidence`.

### What NOT to do
- Never lower or raise the replica's `super_read_only` by hand, and never run `ALTER INSTANCE ROTATE INNODB MASTER KEY` yourself.
- Never delete or restart the replica's pod before its new key is escrowed: the key lives only in the pod's memory-backed keyring until then. Never delete it to make an older operator progress after a rollback either: the new pod is seeded from the pre-rotation escrow.
- Never roll the operator back to a release before #393 while any site has `unsealReason: Rotation` or any group carries a `bloodraven.shipstream.io/rotate-keyring` annotation (a deferred request is admitted by the outgoing operator as soon as its blocker ends): let each rotation reach `Sealed`, or remove the annotation of a request whose site is still `Sealed` (an admission being written at that moment is withdrawn with it), then rerun the check after the next reconcile: a site it now lists with `unsealReason: Rotation` was admitted first and must reach `Sealed`. The check is in "Rolling the operator back to a release before #393" in the encryption-at-rest docs.
- Do not remove the `rotate-keyring` annotation of a site that is still `Unsealed` or `Failed` with `unsealReason: Rotation`: the rotation stays admitted (the site stays promotion-blocked) whatever the annotation says.
- Do not patch `status.encryptionAtRest` (`rotationBaseline` included).

## 64. Emergency promotion attempt unresolved or its store unavailable

### Symptoms

- Warning `FailoverAttemptUnresolved` on the group, operator WARN `emergency promotion attempt unresolved` (`attempt`, `candidate`, `reason`), `bloodraven_failover_attempt_unresolved` 1. Often after ERROR `promotion succeeded but writable confirmation failed; DNS not flipped` with `recorded=false` and an `attempt` id, or after an operator restart or leader change during a failover.
- Warning `FailoverAttemptDiverged` / ERROR `emergency promotion attempt unresolved` with `gtidExecuted` and `watermark`.
- Warning `FailoverAttemptStoreUnavailable`, ERROR `emergency promotion held: attempt marker not durable` (`attempt`, `phase`, `annotationError`, `configMapError`): the group lost its primary and the operator does not fail over. Or the leader's probe: ERROR `emergency promotion attempt store unavailable` (`namespace`, `annotation`, `configMap`), `bloodraven_failover_attempt_store_ready{store=…}` 0.
- ERROR `emergency promotion held: leadership not provably valid` (`heldSince`): the operator could not prove it still leads when it was about to clear; a new leader decides.
- WARN `emergency promotion attempt markers unreadable; topology decisions held until they are read` (`error`), `bloodraven_failover_attempt_unresolved` 1 with no attempt named: a new leader or a restarted operator could not read the markers (neither store answered). Until a later poll reads them (`emergency promotion attempt markers read`) every marker is unknown: no recovery, DNS steering, bootstrap, re-assert lift or cross-site action runs (`cross-site action deferred: the emergency promotion attempt markers could not be read`).
- INFO `emergency failover deferred: an unresolved emergency promotion attempt's clears may still apply` (`candidate`, `until`): a failover to another site waits at most about 3s for an earlier attempt's clears to expire (normal, see Cause).
- A failover to another site waits on the candidate's fence with `pod <pod> is the candidate of an unresolved emergency promotion attempt, and its sidecar has not reported a fence confirmed after it ended the promotion sessions` (in the gate's wait reason): the candidate's sidecar has not reported `promoEnded=1` yet (an old sidecar never does; the gate then waits for the lease bound). A candidate proven by a time bound (its lease, no pod heard, the legacy deadline) also waits `until <time> for its sidecar to end the attempt's sessions`: the attempt's deadline plus about 51s with the default timings (normal; the sidecar, cut off from the operator, ends them when its lease runs out and whenever it reads `super_read_only` OFF). A wait reason `… whose session the operator found still listed after its KILL: only its sidecar's proof that it ended the promotion sessions, or mysqld stopped, proves it fenced` has no time bound: the operator's resolution read the attempt's connection alive, so the failover waits for the candidate's sidecar to report `promoEnded=1` or `mysqld` stopped, or for a resolution that reads the connection gone; a proof the gate had already latched by a time bound is dropped then (WARN `emergency failover: the attempt candidate's session is listed after KILL; its latched fence proof is dropped`). A listing error after the `KILL` counts as listed, and an unreachable candidate keeps the listed state. If it stands, check that the candidate's sidecar runs and reaches the operator (see **Session outlives the KILL** below).
- Sidecar WARN `fencing: ended the operator's promotion sessions before the fence` (`sessions`, `attributesUnavailable`): normal on a demoted candidate; ERROR `fencing: the operator's promotion sessions could not be ended; the fence is not confirmed` followed by `SELF-FENCING: the operator's promotion sessions outlived the fence budget; killing mysqld`: a promotion session did not end within the fence budget and the sidecar killed `mysqld` (see Cause).

### Cause

No emergency promotion clears a candidate's `super_read_only`/`read_only` until an attempt marker naming it is durable: in the group's annotation `bloodraven.shipstream.io/emergency-promotion-attempt`, or, when that write fails, in the group's `<group>-emergency-attempt-<hash>` ConfigMap. A promotion whose clear or confirmation answer was lost leaves its marker; every poll (of this or any later operator process) resolves markers before it decides anything else:

- the candidate is writable, or holds transactions past the marker's watermark: the promotion landed and is recorded at the attempt's time (`outcome=landed`);
- read-only at exactly the watermark: it did not land (`notLanded`; a `super_read_only` the clear removed is set again first, and the outcome is written as phase `retired` to every store that holds the `prepared` marker or may before anything is released; the `retired` marker is a tombstone without the watermark, session or members, smaller than the `prepared` one, so a store at its size limit still takes it; a store that holds only the `intent` marker needs none; the `retired` copy is removed last), and the failover decision runs again;
- another `server_uuid` (a clone): `superseded`; already recorded or older than a later failover: `stale` (a recorded marker stays while no durable copy of the record holds its watermark: WARN `emergency promotion attempt: the failover record lacks the attempt's watermark; restored from the marker`; the operator writes the record again with it, and an admission policy that strips `bloodraven.shipstream.io/promotion-gtid-executed` from the group keeps the marker until it is fixed; the attempt counts as recorded meanwhile, so the kept marker holds no failover, re-assert or recovery decision, unless its watermark cannot be read, which keeps it unresolved);
- the promotion's connection is still listed on the same boot: it is ended with `KILL` first, and the attempt stays unresolved while it is listed (a clear the server already evaluated installs before the session ends); still listed after the `KILL` past the sidecars' fence budget (5s), the candidate is demoted (WARN `emergency promotion attempt: demoting the candidate; its session outlived KILL`), so its sidecar ends the session or kills `mysqld`, and the next poll reads the restarted server;
- unreachable, unidentifiable, or a connection that outlives the `KILL`: unresolved; a read-only set that neither equals nor contains the watermark: diverged.

While an attempt is unresolved its candidate is a possible writer: the re-assert lifts no other site and never the candidate itself, old-primary recovery, DNS steering, bootstrap, auto-clone, reclones, follower mutations and planned failovers or maintenance handoffs (`PromotionInFlight`) wait, the candidate stays in the fence gate's demotions and is not named `activePod`, the split-brain rule keeps the candidate, the anti-flap cooldown counts from the attempt, and a failover to another site must fence and prove the candidate fenced first.

The clears themselves are guarded: each is sent as `SET GLOBAL … = IF(<server time> < <deadline>, 0, @@global.…)`, with a deadline 2s after the clock reading of the operator's leadership check. A clear that reaches the server after the deadline changes nothing. A clear the server evaluated before the deadline still installs its value afterwards when its thread stalls in between (MySQL evaluates every assignment of a `SET`, then installs them): the deadline does not bound that. So the promotion runs on a connection of its own tagged `program_name=bloodraven-operator-promotion`, and a sidecar that fences (its site is demoted, or it fences itself) first `KILL`s every such session, and every session whose running statement is a guarded clear (by its text, for a server that keeps no connection attributes), and waits until none is listed; its report then carries `promoEnded=1`, which the fence gate requires of a pod of an unresolved attempt's candidate (or a report that its `mysqld` stopped). A session that does not end within the fence budget gets `mysqld` killed. A failover to another site also waits until the deadline plus 1s has passed on the operator's clock (`emergency failover deferred: an unresolved emergency promotion attempt's clears may still apply`), which assumes the candidate's clock does not step back by more than that 1s slack.

### Diagnose (read-only)

1. Read the marker(s), without changing them:
   `kubectl get mfg <group> -n <ns> -o jsonpath='{.metadata.annotations.bloodraven\.shipstream\.io/emergency-promotion-attempt}'` and
   `kubectl get configmap -n <ns> -l bloodraven.shipstream.io/resource=emergency-attempt -o yaml`. Each marker names `candidate.site`, `candidate.serverUUID`, `candidate.connID`, `phase`, `attemptAt` and the `watermark` (or `watermarkRef`).
2. The candidate: is its pod running and its `mysqld` answering? `kubectl get pods -o wide -l bloodraven.shipstream.io/site=<candidate>`, then `./.agents/skills/bloodraven-doctor/scripts/sidecar-probe.sh -n <ns> <group> ping` and read the lines of the pods it marks `(site <candidate>)`.
3. The operator log for the attempt id: `emergency promotion attempt recorded` (which store, which phase), `… unresolved` (`reason`), `… ending the attempt's session`, `… demoting the candidate; its session outlived KILL`.
4. Diverged: `gtid-audit.sh` between the candidate and the other sites.
5. Store unavailable: `kubectl auth can-i patch mysqlfailovergroups.shipstream.io -n <group-ns> --as=system:serviceaccount:<operator-ns>:<operator-sa>`, and `get`/`create`/`update`/`delete` on `configmaps`; then admission webhooks, quotas or policies that reject the operator's writes (the `annotationError`/`configMapError` text says which).

### Fix (each change needs approval)

- **Candidate unreachable**: restore it (its node, pod, network path). The next poll resolves the attempt by itself. If the candidate's data is gone for good, give the site an empty volume (delete its PVC and pod): the server it starts runs under a new `server_uuid`, and the next poll resolves the attempt as `superseded` before anything else (a reclone request cannot run while the candidate is unreachable; there is nothing to clone into).
- **Session outlives the KILL**: no action. A statement that stays listed is still running on the server (a clear it evaluated installs before it ends, and the resolution then records the attempt as landed). Past 5s the operator demotes the candidate itself (`emergency promotion attempt: demoting the candidate; its session outlived KILL`): its sidecar ends the session or kills `mysqld` (`SELF-FENCING: the operator's promotion sessions outlived the fence budget; killing mysqld`), and the next boot resolves the attempt. Do not restart `mysqld` by hand before that. If the demotion stands and nothing restarts, the candidate's sidecar is not running or not talking to the operator (`sidecar-probe.sh … ping`, the sidecar's logs): fix that; a restart of the candidate's `mysqld` then needs approval like any change. Until one of those happens a failover to another site (three sites or more) waits too: no time bound proves the candidate fenced while its connection is listed. The demotion stays while another site is the only writable one.
- **Candidate's sidecar killed `mysqld`** (`SELF-FENCING: the operator's promotion sessions outlived the fence budget; killing mysqld`): expected when a promotion session was stuck while its site was demoted or its sidecar had lost the operator (also on a read-only replica: an end that cannot list or end the sessions within 3s kills `mysqld`); `mysqld` restarts read-only and the next poll resolves the attempt. If it repeats, look for what holds the server's global-variable lock (a stuck `SET GLOBAL`, a plugin) in `performance_schema.threads`.
- **Diverged** (or a GTID set or watermark that does not parse): the attempt does not resolve by itself, and while it holds, nothing replicates into the candidate, no follower is repointed and no reclone but the one below runs. The candidate's session is ended and it is read-only, so the old primary is no longer kept demoted for it: the re-assert lifts it once the candidate answers read-only holding nothing the old primary lacks (a candidate that holds more keeps the group without a writable site: WARN `primary re-assert refused: peer has transactions the target lacks`). Audit the sets (`gtid-audit.sh`) and decide with a human which is authoritative. To keep the old primary's data (the usual decision), reclone the candidate: `kubectl bloodraven reclone -n <ns> <group> <candidate>`, with `--cold` when the plugin says the site has no recorded divergent GTID (it writes `bloodraven.shipstream.io/reclone-site`). That administrator's reclone of the candidate is the one remedy the attempt's hold admits: it runs although no site is writable, from the site the re-assert lifts afterwards (the recorded failover target, else the last active site or `status.fenceGate.lastPrimary`; when that site is the candidate itself, the peer that holds every transaction the other peers hold and the recorded promotion watermark, and the re-assert then lifts the recloned candidate), operator WARN `reclone of the emergency promotion attempt's candidate admitted: it discards the candidate's data and supersedes the attempt` (`site`, `donor`). The donor is read-only; only this reclone clones from a read-only donor (INFO `cloning from a read-only donor: the reclone that supersedes an emergency promotion attempt`). With encryption at rest under `OrderedUpdate` the operator first rolls the candidate alone onto its writable keyring, which the ordered update cannot do while the attempt holds the group (WARN `reclone of the emergency promotion attempt's candidate: rolling it onto the writable keyring; the ordered update cannot while the attempt holds the group`; WARN `reclone of the emergency promotion attempt's candidate: keyring roll did not complete` says in `error` why a roll stopped, and it is retried); do not roll the Deployment by hand. While the clone runs the polls leave the attempt as it is and do not fence the candidate (DEBUG `emergency promotion attempt: not resolved while a bootstrap clones its candidate`): an unchanged `emergency promotion attempt unresolved` state during the clone is expected. The clone gives the candidate a new `server_uuid`, the next poll resolves the attempt as `superseded`, and the candidate replicates from the primary again (the re-assert lifts the old primary first if it is still demoted). It discards every transaction only the candidate holds: export what must be kept first. When an older attempt to another site waits behind the diverged one (`emergency promotion attempt unresolved` reason `... but the newer emergency promotion attempt <id> is unresolved ...` with the older candidate writable or past its watermark), the same reclone of the diverged candidate is admitted with that older candidate as donor (`donor` in the WARN), once it answers and is fenced (the resolution raises `super_read_only` on it); after the clone the diverged attempt ends as `superseded` and the older one is recorded, so its candidate becomes the authority. Do not reclone the older candidate instead: that is refused, and it would discard the landed transactions. A restore queue's or the operator's own reclone, and every other remedy, stay held. ERROR `reclone of the emergency promotion attempt's candidate deferred: no donor` (`site`, `error`) says why no donor qualifies (none recorded, or it is unreachable); restore that site first. Keeping the candidate's data instead has no operator action: escalate.
- **Stores unavailable**: restore the operator's ClusterRole from the chart (it grants `get` and `patch` on `mysqlfailovergroups` and the ConfigMap verbs), or remove what blocks the writes, including a mutating admission policy that strips or rewrites the marker annotation or the ConfigMap's data (the operator counts such a write as failed). A `<group>-emergency-attempt-<hash>` ConfigMap with a `deletionTimestamp` waits for a finalizer someone else added: the operator writes no marker to it (`configMapError` says `the emergency attempt ConfigMap is being deleted`) until the finalizer's owner removes it; the operator empties the ConfigMap before it deletes it, so such a finalizer holds no marker. The held failover runs on the next poll; a marker that landed late is reused.
- **Markers unreadable**: restore the operator's `get` on `mysqlfailovergroups` and ConfigMaps (the same RBAC as the stores); the next poll reads them and the hold ends. `bloodraven_failover_attempt_restore_ready` 0 warns of this before a restart or leader change needs the reads.
- **Leadership not provably valid**: check the operator's leader Lease renewals (API server latency, the operator's CPU throttling). The next leader decides; nothing was cleared.

### What NOT to do

- Do not edit or delete the attempt annotation or ConfigMap by hand: an attempt removed while it is unresolved lets the operator lift the old primary beside a candidate that may have taken writes. A diverged attempt ends through the reclone of its candidate (Fix).
- Do not make the old primary writable by hand while an attempt is unresolved, and do not hand-`SET` `read_only=OFF` on the candidate: the resolution records a promotion that landed, and it fences one that did not.
- Do not restart the operator to "clear" the attempt: the marker is durable, and a new leader resolves it the same way.
- Do not kill sessions named `bloodraven-operator-promotion` by hand on a site that is not being demoted: it is a promotion in progress. Its own sidecar ends them when the site must fence.

## 65. A sidecar's fence deferred, or mysqld restarted, behind a master key rotation

### Symptoms
- Sidecar WARN `SELF-FENCING: deferred behind a master key rotation on a read-only server` (fields `reason`, `sessions`), or INFO `safety net: master key rotation running; super_read_only deferred` (field `sessions`), once per rotation.
- The site's sidecar `/status` reports `rotation_in_flight: true` (only while the fence deferred behind the rotation is still owed: it turns false once the fence lands, the operator restores or confirms the site, or the fence is no longer required); its fence state reported to the operator is `readOnly`, not `fenced`.
- Or, on a site that was writable: ERROR `SELF-FENCING: watchdog super_read_only write failed; killing mysqld` with `error` naming `1205` (`Lock wait timeout exceeded`), then `SELF-FENCED: killed mysqld; it restarts read-only`. The startup line `safety net: could not set initial super_read_only; the fencing monitor will retry` may carry `outcome=timedOutBehindRotation`.
- Sidecar INFO `keyring: master key rotation held while a fence is owed` (fields `rotation`, `reason`).

### Cause
`ALTER INSTANCE ROTATE INNODB MASTER KEY` re-wraps every encrypted tablespace key and cannot be killed. A `SET GLOBAL super_read_only=ON` sent while it runs waits for the global read lock, and every statement that needs the lock (the replica's applier included) queues behind the waiting `SET` until the rotation ends. The sidecar therefore reads the flags and the running rotations before it writes (its account holds `PROCESS`, as the operator's account does):
- a `read_only=ON` server that rotates gets no write: it takes no application writes, so nothing is at risk, and the fence is written once the rotation ends (the safety net stays armed; the watchdog tries the fence rules' fence again each second while their reason stands, demotion or not). If the rotation listing itself fails (a statement timeout on a busy server), a `read_only=OFF` server still gets the write; a `read_only=ON` one gets it only from the watchdog, never from the safety net. A sidecar that starts on such a server keeps its safety net pending and arms no kill: `mysqld` is restarted only if it turns writable or the site is demoted and the fence then does not land;
- a `read_only=OFF` server always gets the write, with a 2s `lock_wait_timeout`. Behind a rotation it gives up with 1205, and the watchdog kills `mysqld`, which restarts `read_only=ON`: a rotation never keeps a writable server unfenced past the fence budget. This is data-safe (InnoDB recovers; the rotation's stored key stays in the keyring), but the site restarts.

The sidecar also holds its own rotations (the InnoDB master key bootstrap, the legacy requested rotation) while it owes a fence (`reason`: `selfFenced`, `safetyNetPending`, `demoted`, or a fence rule), so it never starts one that a fence it owes would then wait behind.

### Diagnostic steps
1. On the site: `SELECT ID, TIME, STATE, INFO FROM information_schema.PROCESSLIST WHERE REGEXP_LIKE(INFO, 'ROTATE[[:space:]]+INNODB[[:space:]]+MASTER[[:space:]]+KEY', 'i');` and `SELECT @@read_only, @@super_read_only;`. The `sessions` in the log are these IDs.
2. `SELECT COUNT(*) FROM performance_schema.processlist WHERE STATE = 'Waiting for global read lock';` should be `0`. A waiter means a fence write from something other than this release's sidecar or operator (a hand-run `SET GLOBAL`, an older sidecar).
3. `./.agents/skills/bloodraven-doctor/scripts/sidecar-probe.sh -n <ns> <group> status` for `rotation_in_flight` and `self_fenced`.
4. Who started the rotation: an operator rotation carries `/* bloodraven:follower-key-rotation */` (see "A replica's keyring rotation waits or fails"); any other is by hand or by a sidecar of an older release.

### Safe remediation
- **Deferred on a read-only replica**: wait for the rotation. The fence follows within a second of its end; the operator's fence audit also raises it. Nothing to do.
- **mysqld restarted on a writable site**: the restart is the fence. Let the operator finish its failover or re-assert; the restarted server boots `read_only=ON` and the safety net fences it. Then find out why a rotation ran on a server that had to be fenced (step 4).
- **Rotation held**: it starts by itself once the fence is no longer owed (the operator names the site active again, the safety net settles). If the site is self-fenced, only the operator restores it.

### What NOT to do
- Never run `SET GLOBAL super_read_only=ON` by hand on a server that runs a rotation: it stalls the applier (and every writer) until the rotation ends.
- Never run `ALTER INSTANCE ROTATE INNODB MASTER KEY` by hand on a primary or a demoted site; never lower `read_only` on a rotating replica.
- Do not `KILL` the rotating session: it stays listed until the rotation completes.

## 66. Emergency promotion held: the promotion session is not discoverable

### Symptoms

- Warning `FailoverPromotionSessionUndiscoverable` on the group, operator WARN `emergency promotion held: promotion session not discoverable` (`attempt`, `candidate`, `reason`, `programName`, `error`), repeated every poll: the primary is lost and the operator does not promote `candidate`. The candidate is untouched: still read-only and still replicating.
- When another candidate holds every transaction the held one holds (an equal or larger executed GTID set), the poll after a definite refusal (any `reason` but `readFailed`) promotes that one instead: WARN `failover picker: passing over a candidate whose promotion session is not discoverable` (`site`, `reason`, `alternative`, `gtid`, `alternativeGtid`). The held one stays a replica; fix its settings all the same. The repeated hold above means no such candidate exists: promoting any other site would lose transactions only the held one has.
- Ahead of any failover: `bloodraven_promotion_session_discoverable{namespace,group,site}` 0, WARN `promotion session not discoverable` (`site`, `reason`, `performanceSchema`, `connectAttrsSize`, `connectAttrsNeeded`, `connectAttrsLost`) and Warning `PromotionSessionUndiscoverable` when the answer changed; triage.sh section 2b prints `Emergency promotion held on site(s): …`.

### Cause

An emergency promotion clears the candidate's `super_read_only` and `read_only` on a session of its own tagged `program_name=bloodraven-operator-promotion`. A guarded clear the server evaluated before its deadline can install after it, so the candidate's sidecar ends every such session before it reports a fence (`promoEnded=1`). It finds a session that is running a clear by its statement text, but a session between two statements only by its tag. A server that keeps no connection attributes for the session lists it untagged, so the operator refuses to promote on it: right after it pins and identifies the session, before the intent marker's wait and `STOP REPLICA`, it reads the session's own `program_name` from `performance_schema.session_connect_attrs`.

`reason`:

- `performanceSchemaOff`: `performance_schema=OFF` (its tables answer empty, not an error);
- `connectAttrsSizeTooSmall`: `performance_schema_session_connect_attrs_size` is 0, or smaller than the promotion's attributes (`connectAttrsNeeded`; the server truncates a session's attributes from the end, and the tag is last); `connectAttrsLost` above 0 is the server's count of truncated sessions;
- `tagMissing`: no tag for a reason the settings do not tell;
- `tagMismatch`: the session carries another tag (`programName`; the operator's own `bloodraven-operator` means a session pinned from its pool, an operator build without the promotion connector);
- `performanceSchemaUnreadable`: the operator's account cannot read `performance_schema.session_connect_attrs` (no table, no privilege);
- `readFailed`: the read itself failed (a broken connection; `error`). Transient: the next poll retries.

Planned failovers and maintenance handoffs do not use the promotion's tag and are not affected.

### Diagnose (read-only)

1. Which override: `kubectl get mfg <group> -n <ns> -o jsonpath='{.spec.mysqlConf}{"\n"}{range .spec.sites[*]}{.name}{" "}{.mysqlConf}{"\n"}{end}'` and look for `performance_schema` / `performance-schema` or `performance_schema_session_connect_attrs_size` (either spelling, `loose-` prefixed too).
2. What the server runs with, on the site's pod: `kubectl exec -n <ns> <pod> -c mysql -- sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -N -e "SELECT @@performance_schema, @@performance_schema_session_connect_attrs_size"'` (the single quotes keep the password inside the container). `0` for the first, or `0` (or a value under `connectAttrsNeeded` from the operator's WARN) for the second, is the cause.
3. `reason=performanceSchemaUnreadable`: check the operator account's grants on `performance_schema` (`SHOW GRANTS FOR 'operator'@'%'` on the primary).

### Fix (each change needs approval)

- Remove the override from `spec.mysqlConf` or the site's `mysqlConf`. Both settings are read at `mysqld` start: the change rolls the affected sites through the ordered update (with `Recreate`, both sites restart at once). The gauge returns to 1 within a minute of the site answering, and a held failover promotes on the next poll after the candidate's restart.
- If the primary is down now and the candidate is the only site left, the rollout restarts the candidate read-only; it promotes once it answers with the tag. Plan the change for the shortest outage: the group has no writer until then.
- `performanceSchemaUnreadable`: restore the operator account's `SELECT` on `performance_schema` (it is created with `ALL PRIVILEGES`; something revoked it).

### What NOT to do

- Do not make the candidate writable by hand (`SET GLOBAL read_only=OFF`) to get around the hold: the fence gate granted nothing, and the old primary may still be writable.
- Do not restart the operator to clear the hold: the next process checks the same session the same way.
- Do not set `performance_schema=OFF` (or shrink the attributes buffer) to save memory on a `primary-candidate` site: it disables automatic emergency failover to that site.

## 67. A restore's replication channel `bloodraven_pitr` is left on a server

### Symptoms

- `status.restore.message` says `the replication channel of the binlog replay is being removed; MySQL first waits up to a minute for a transaction it received only in part`, or `the replication channel of the binlog replay could not be removed`. The second one stays until a removal succeeds, also while the next one runs.
- Warning `RestoreReplayChannelOrphaned`, operator WARN `replay channel without a restore` (`site`, `channel`).
- Configuring or starting the site's own replication (after a reclone, a recovery or a repair) fails with `the server has the replay channel bloodraven_pitr, which a START REPLICA would start too; it has to be removed first`.
- `status.restore.message` ends with `the retry waits until site <s> is clean after restore Job <j>: <reason>`: the Job was deleted before the operator had cleaned up after it. The phase stays `Failed`, with the failure before it, or is `Pending` for a Job that was deleted while it ran.
- The restore Job's log has `BLOODRAVEN_PITR_PARALLEL_STALLED executed=<n> of <n> transactions, and none in the last 10m0s ... Workers: ...`: the replay itself does not move.
- `gtid-audit.sh` prints `REPLAY CHANNEL` or `ORPHANED REPLAY CHANNEL`.

### Cause

The Job of an `initFromBackup` restore with `pointInTime` replays the binary logs through this channel and removes it. A Job that is killed cannot. The server then goes on applying what it has received, so the operator removes the channel itself: after the restore's pods have stopped, before it puts the MySQL settings back, before the restore counts as `Succeeded` and before a new restore Job. Without an `initFromBackup` restore in progress it only reports the channel. That takes a channel made by hand, or a clone of a server that had one. A promotion of such a site is not refused: it removes every replication channel, this one included, for which `STOP REPLICA` can take up to a minute longer. Split-brain resolution (`spec.splitBrainPolicy.sitePriorities`) that chooses the site an unfinished restore loads does not promote it: it is writable already, so the other sites are fenced and the replay goes on. The operator sees an orphan on read-only sites only; `gtid-audit.sh` also looks on the active one.

### Diagnose (read-only)

1. `kubectl get mfg <group> -n <ns> -o jsonpath='{.status.restore}'`: `phase`, `message`, `targetSite`, `jobName`.
2. The channel and its errors: `SHOW REPLICA STATUS FOR CHANNEL 'bloodraven_pitr'\G` on the site. `Source_Host` is the restore pod's IP, `Source_Port` 3307.
3. Whether a pod of the restore still runs: `kubectl get pods -n <ns> -l app.kubernetes.io/name=mysql-restore,bloodraven.shipstream.io/failover-group=<group>`. The operator waits for it.
4. The operator log: ERROR `could not remove the replay channel a restore left` (`error`), INFO `the failed restore's target is not clean yet; retrying` (`reason`, `error`).

### Fix (each change needs approval)

- **A restore is in progress or failed** (`phase` is not `Succeeded`): wait. The removal takes up to a minute, and the operator retries every 15 s. If it keeps failing, restore the operator's connection to the site, or its `REPLICATION_SLAVE_ADMIN`, `RELOAD` and `REPLICATION CLIENT` privileges.
- **`the operator's MySQL account lacks the REPLICATION CLIENT privilege`** in the message: grant it to the account of `spec.credentials.operatorSecretName`. A restore with `pointInTime` requires it; the operator goes on by itself.
- **The replay does not move** (`BLOODRAVEN_PITR_PARALLEL_STALLED`, logged once after 10 minutes without a finished transaction): compare its `Workers:` list with `SHOW PROCESSLIST` on the target. A worker that builds an index or changes many rows is only slow: wait, but check that the Job's `activeDeadlineSeconds` (`spec.backup.activeDeadlineSeconds`, 2 hours by default) leaves enough time, because the Job is stopped then. If every busy worker waits for another one (`Waiting for preceding transaction to commit`) and nothing changes for several minutes, the replay hangs. Nothing ends it before the deadline. Annotate the group with `bloodraven.shipstream.io/pitr-replay-mode=serial`, then end this attempt by deleting its restore pod (step 3 above finds it), or wait for the deadline. **Go on only once `status.restore.phase` reads `Failed` and no restore pod is left**: until then the replay can still finish, and applications then use this data. If it reads `Succeeded`, stop: there is nothing to recover. After `Failed`, recover as in site docs, Backup and restore, "A failed bootstrap restore": empty the target first and delete the Job last, because the operator creates the next Job by itself once the old one is deleted. With encryption at rest, delete the group and create it again with the annotation instead.
- **The removal does not finish** (the message stays for more than 5 minutes, and the operator can reach the site): `STOP REPLICA` waits for a transaction that a worker is still applying. Look at it with `SELECT WORKER_ID, APPLYING_TRANSACTION, APPLYING_TRANSACTION_START_APPLY_TIMESTAMP, LAST_ERROR_MESSAGE FROM performance_schema.replication_applier_status_by_worker WHERE CHANNEL_NAME = 'bloodraven_pitr'` and `SHOW PROCESSLIST`. A long `ALTER TABLE` or a large transaction that makes progress ends by itself. If nothing moves and `status.restore.phase` reads `Failed`, the data of this attempt is of no use: empty the target (delete the group's MySQL pods and PVCs together, never if the restore has succeeded) and delete the failed Job, as after any failed bootstrap restore. With encryption at rest, delete and recreate the group instead. The new server has no channel.
- **Orphaned** (Event `RestoreReplayChannelOrphaned`): once the user has confirmed that nobody replays binary logs into this server on purpose, run on that site exactly these two statements, with the channel name:

  ```sql
  STOP REPLICA FOR CHANNEL 'bloodraven_pitr';
  RESET REPLICA ALL FOR CHANNEL 'bloodraven_pitr';
  ```

  The first can take a minute. The operator then logs `orphaned replay channel is gone`.
- A failed parallel replay is retried like any failed bootstrap restore. To retry with the serial replay, annotate the group with `bloodraven.shipstream.io/pitr-replay-mode=serial` before the failed Job is deleted.

### What NOT to do

- Do not run `STOP REPLICA`, `START REPLICA` or `RESET REPLICA ALL` without `FOR CHANNEL`: they act on every channel, the site's own replication included.
- Do not run `START REPLICA` for this channel, and do not accept the data of a failed replay because its GTID set looks complete.
- Do not set the group's MySQL settings back by hand while the channel is there.

## Measuring restart cost

### Symptoms

- `BloodravenMySQLShutdownNotClean`, or operator WARN `mysql container did not shut down cleanly` (`trigger`, `outcome`, `exitCode`, `reason`, `duration`): a mysql container was killed before its shutdown finished.
- `BloodravenOrderedUpdatePreflushTimedOut`, or operator INFO `ordered update: pre-flush ended` with `outcome=timeout`: a planned pre-flush ran out of its 120 s budget.
- An ordered update, a node drain or a pod delete takes minutes per site; a restarted site takes long to become `Ready`, or is slow for a while after.
- `triage.sh` prints `🟠 innodb_max_dirty_pages_pct is 0 and no ordered update runs`, or `🟠 mysql last exited 137 (SIGKILL)`.
- The question itself: "how long would a restart of this site take?", "why did the update take so long?", "what should terminationGracePeriodSeconds be?".

### Cause

A clean mysqld shutdown (`innodb_fast_shutdown=1`, the default) writes every modified buffer pool page to disk before it exits, as fast as the storage allows, and then dumps the buffer pool's page list so the next start warms up quickly. The time that takes is the dirty bytes divided by the flush rate. If the pod's `terminationGracePeriodSeconds` ends first, kubelet kills mysqld: the next start runs InnoDB crash recovery and loads no dump. Committed transactions are recovered either way; the cost is time.

What bounds it:

- **Planned restarts (ordered updates).** Before an ordered update replaces a site's pod (a direct follower, and the old active after the handoff), it pre-flushes the site on one pinned session while the site is fenced and still serves reads: it lowers `innodb_max_dirty_pages_pct_lwm` and `innodb_max_dirty_pages_pct` to 0 and raises `innodb_io_capacity` to the live `innodb_io_capacity_max`, polls the dirty bytes every second, and stops when they are under 64 MiB or the rest would flush in 10 s (`clean`), stop falling while the cleaners keep flushing at least twice what they fall by (`plateau`, a replicating follower that writes pages again as fast as they are flushed; a slow but steady drain is not a plateau and runs on), the 120 s budget ends (`timeout`, which includes a drain too slow to finish) or the update ends (`aborted`, for example the primary was lost; the pod is then not replaced). It then restores the three settings to what `spec.mysqlConf` configures, and those it does not set to the server's own default (`SET GLOBAL … = DEFAULT`; the defaults differ between MySQL versions), before it writes the Deployment. A restore on a connection the driver closed runs again on a new connection to the same server (`server_uuid` checked). After the pre-flush, the write waits for the primary watch to find the primary writable, and the update checks again that the pods on the new template are Ready and the follower is still a fenced direct replica. A site under 64 MiB is not changed. The handoff's write pause is unchanged; the old active stays out of service up to 120 s longer.
- **Unplanned restarts** (a pod deleted by hand, an eviction, a node drain, a container restart) get no pre-flush: only the grace period bounds the shutdown. The mysql container's preStop only fences (`super_read_only=ON`, time-bounded); it does not flush or wait.
- **A deleted writable primary** is killed by its own sidecar about 5 seconds after its probe fails (its listener closes when the shutdown starts). That kill is what makes the failover take about 6 seconds, and it always ends in crash recovery: `outcome=killed`, `trigger=pod_deleted`. It is expected.
- **Node shutdown and preemption** are bounded by the kubelet's `shutdownGracePeriod` or the provider's notice, not by the pod's grace period.

Groups created before the default became 600 store `terminationGracePeriodSeconds: 60` and keep it until the field is set.

### Diagnose (read-only)

1. The operator's view (leader only; a new leader starts from what it observes):
   - `sum by (namespace, group, site, trigger, outcome) (increase(bloodraven_mysql_shutdowns_total[1d]))`: how shutdowns ended. `unknown` is a pod that went away while mysqld was running (force delete, lost node).
   - `histogram_quantile(0.9, sum by (le, namespace, group, site) (rate(bloodraven_mysql_shutdown_duration_seconds_bucket[7d])))`: delete request to mysql exit, preStop included, against `terminationGracePeriodSeconds`.
   - `bloodraven_mysql_start_to_ready_seconds`: mysql start to the pod's next `Ready`. Healthy is tens of seconds; minutes after a killed shutdown is crash recovery.
   - `bloodraven_ordered_update_preflushes_total` by `outcome`, and the log line `ordered update: pre-flush ended` (`dirtyBytesStart`, `dirtyBytesEnd`, `pagesPerSecond`, `reason`).
2. The sidecar's view (port `sidecar-metrics`, 9180; needs the chart's `metrics.sidecarPodMonitor` or another scrape):
   - `bloodraven_mysql_buffer_pool_dirty_bytes` and `_dirty_pages` against `bloodraven_mysql_buffer_pool_pages`: what a shutdown would flush now.
   - `rate(bloodraven_mysql_buffer_pool_pages_flushed_total[5m])` (pages of 16 KiB) against `bloodraven_mysql_innodb_io_capacity_max`.
   - `bloodraven_mysql_innodb_max_dirty_pages_pct`, `_lwm`, `bloodraven_mysql_innodb_io_capacity`: the live settings.
   - No series from a site: the sidecar image is pinned to an older release, the PodMonitor is not selected, or a NetworkPolicy blocks 9180.
3. Without metrics, `triage.sh` prints per pod the mysql container's `restartCount` and `lastState.terminated` (`reason`, `exitCode`, `finishedAt`), the live settings, and dirty pages against the pool. The same by hand: `kubectl exec -n <ns> <pod> -c mysql -- sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -N -e "SELECT @@innodb_max_dirty_pages_pct, @@innodb_io_capacity, @@innodb_io_capacity_max, @@innodb_buffer_pool_size; SHOW GLOBAL STATUS LIKE \"Innodb_buffer_pool_%dirty\""'` (the single quotes keep the password inside the container).
4. The group's grace period: `kubectl get mfg <group> -n <ns> -o jsonpath='{.spec.terminationGracePeriodSeconds}'`.

What healthy looks like: pre-flushes end `clean` (or `plateau` on a busy follower), shutdown durations well under the grace period, no `grace_expired`, start-to-ready in the tens of seconds, and `innodb_max_dirty_pages_pct` at its configured value outside updates.

### Fix (each change needs approval)

- **Size the grace period.** `terminationGracePeriodSeconds ≥ worst dirty bytes ÷ measured shutdown flush rate + 60 s`, where the worst dirty bytes are `innodb_buffer_pool_size × innodb_max_dirty_pages_pct / 100` and the shutdown flush rate is measured, never assumed: the dirty bytes just before a shutdown (`bloodraven_mysql_buffer_pool_dirty_bytes`) divided by its duration (`bloodraven_mysql_shutdown_duration_seconds`), taken on the site's own storage under the I/O contention it sees in production (other pods on the node, backups). `innodb_io_capacity_max` is a ceiling, not a throughput the storage guarantees, so do not size from it: a client NVMe measured about 120 MiB/s uncontended and less than half that under contention. It is a maximum, not a delay: mysqld exits as soon as the flush ends; the cost of a large value is that a hung mysqld is killed later. Setting the field rolls every site of the group; set it together with other changes that roll.
- **Tune the flush capacity.** Raise `innodb_io_capacity` and `innodb_io_capacity_max` through `spec.mysqlConf` to what the storage sustains. The operator deliberately leaves the server defaults alone (they differ between MySQL versions; read the live values, `bloodraven_mysql_innodb_io_capacity` and `_max`): the right value depends on the storage. A pre-flush that ends `timeout` with `pagesPerSecond` near `innodb_io_capacity_max` is limited by the setting. The change rolls every site.
- **Lower the steady-state dirty volume.** A lower `innodb_max_dirty_pages_pct` in `spec.mysqlConf` keeps fewer dirty pages at all times. It costs more write I/O in normal operation, and it is the only lever for node shutdowns and preemptions, which no pre-flush precedes.
- **`innodb_max_dirty_pages_pct` left at 0.** An operator that stopped in the middle of a pre-flush, or a restore that failed (WARN `ordered update: could not restore a site's dirty page settings after its pre-flush`), leaves it at 0 until the site's next restart. The site flushes harder than it needs to and is otherwise correct. Wait for the next restart, or `SET GLOBAL` the configured values on that site, and `SET GLOBAL <variable> = DEFAULT` for one `spec.mysqlConf` does not set (never `SET PERSIST`, never a hard-coded default: they differ between MySQL versions).
- **`killed` on a primary.** To restart a primary without its crash recovery, move the primary first with a planned failover, or let an ordered update replace it (it hands off, then pre-flushes the old active).
- **`oom_killed`.** Raise the mysql container's memory limit or lower `innodb_buffer_pool_size`.

### What NOT to do

- Never set `innodb_fast_shutdown=2`: it skips the flush, so every start runs crash recovery, which is what this playbook avoids.
- Never delete a MySQL pod with `--grace-period=0` (or `--force`) to make a restart faster: it forces crash recovery, and for a primary it skips the fence.
- Never raise the sidecar's `terminationLingerCap` or `terminatingKillAfter`, or edit the mysql container's preStop: the kill of a deleted primary is what keeps its failover fast.
- Never `SET GLOBAL` any of these settings without approval, and never `SET PERSIST` them: a persisted value outlives `spec.mysqlConf`.
