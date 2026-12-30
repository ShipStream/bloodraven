# Deterministic Simulation Testing (DST)

This package runs the **real** failover control loop — `TopologyManager.Poll`,
`FailoverController.Execute`, old-primary recovery, source convergence, DNS
reconcile, primary re-assert — against an in-memory model of a multi-site
MySQL cluster, under seeded random fault schedules. It is the fast,
reproducible complement to the playground chaos suite: a trial takes
milliseconds instead of minutes, and every failure replays exactly from its
seed.

## Running

```sh
make test            # includes the quick sweep (TestDST_Quick, 400 seeds, shared with the 600-seed actor-reachability sweep)
make dst             # full saturation campaign; report → playground/chaos-results/dst-report.txt
DST_SEED=61 make dst-repro              # replay one trial with events + operator logs
DST_SEED=61 DST_SKIP=1,3 make dst-repro # replay with schedule ops 1 and 3 masked out
DST_SEED=61 go test ./internal/dst -run PlannedRepro -v  # replay one seed with the planned-failover actors on
DST_SEED=61 DST_SKIP=2 DST_ACTOR_SKIP=0,4 go test ./internal/dst -run PlannedRepro -v  # mask fault ops and actor ops
DST_SEED=61 DST_LOG=1 go test ./internal/dst -run PlannedRepro -v  # with topology-manager and engine logs
DST_PLANNED=1 make dst                  # saturation campaign over actors-on trials, shrunk over both schedules
DST_PLANNED_START=16001 DST_PLANNED_TRIALS=16000 go test ./internal/dst -run 'TestDST_PlannedQuick$' -v  # a wider planned sweep, one range per process
DST_ROLLOUT=1 make dst                  # saturation campaign over paced-rollout trials (a fleet of groups; see "Paced rollouts")
DST_SEED=77 go test ./internal/dst -run RolloutRepro -v  # replay one paced-rollout seed with its step log
```

`make test` also runs `TestDST_PlannedQuick`: 300 seeds with the
planned-failover actors enabled (see below; `DST_PLANNED_TRIALS` overrides
the count). The planned fidelity tests share one 400-seed actors-on sweep,
run in parallel; `TestPlannedSweep_ReachesEveryOutcome` searches further
seeds, in parallel batches up to seed 3000, for any terminal outcome the
shared range misses: `PromotedUnconfirmed` and `ManualRecoveryRequired` need
a fault inside the few polls between a target's `read_only=OFF` and its
confirmation, so an engine change that moves a run's timing by one poll
moves them to other seeds.

`make test` also runs `TestDST_RolloutQuick`: 64 seeds of the paced-rollout
trials (a fleet of failover groups, an operator release, operator restarts
mid-rollout; see "Paced rollouts"), in parallel, with
`TestRolloutSweep_ReachesTheMidRollStates` on the same results.
`DST_ROLLOUT_START` and `DST_ROLLOUT_TRIALS` run another range.

Campaign knobs (env): `DST_BATCH` (default 1000), `DST_DRY_BATCHES` (default
3), `DST_MAX_TRIALS` (500000), `DST_WALL_SECONDS` (1800), `DST_REPORT`.

**Stalled trials.** Every trial runs on a goroutine of its own under a stall
guard (`stall_guard.go`): a trial that makes no progress for
`DST_STALL_SECONDS` (default 300) fails as **`TrialStalled`**, with the poll
it stalled in, its schedule and every goroutine's stack, instead of hanging
the sweep until the test binary's `-timeout`. Progress is a poll started;
the rollout and restore-guard trials report none, so for them the bound runs
from the trial's start. A trial takes milliseconds (a rollout trial about a
second), so the bound is reached only by a trial that will never finish: a
deadlock between the harness's goroutines, a production goroutine waiting
for something the model never produces, or a loop that never returns.
`TrialStalled` is never allowed, and the campaign does not shrink it (each
attempt would wait out the bound). The stalled trial's goroutines are
abandoned where they are blocked; one that comes back to life stops at its
next poll.

The campaign stops at **coverage saturation**: a batch is "dry" when it
produces no new failure fingerprint and fewer than 1% of its trials yield a
new behavior signature; after `DST_DRY_BATCHES` consecutive dry batches, more
trials are diminishing returns. Failures are deduplicated by the set of
violated invariants (see Finding classes)
and shrunk to a minimal fault schedule.

Every actor added to the model widens the signature space, so keep an eye on
the stop reason: `wall-clock cap` rather than `saturated` means the run was
cut off mid-exploration, and either `DST_WALL_SECONDS` needs raising or a
newly added signature dimension is too fine-grained to ever go dry. The
signature is deliberately coarse for exactly this reason — fault-injection
events are excluded entirely, and mid-`Execute` deaths collapse to one
dimension rather than one per statement.

## How a trial works

1. `GenerateTrial(seed)` derives everything from the seed: 2 or 3 sites and
   their roles, split-brain priorities, anti-flap cooldown, whether failover
   history is rehydrated, the sidecar deployment shape (lease timeout,
   topology-aware fencing on/off, whether its tick lands before or after the
   operator's poll), and an explicit fault-op schedule (crashes with
    fenced/writable boot modes, operator↔site partitions, symmetric
    site↔site partitions (`partitionPair`, both directed cuts) and one-way
    peer cuts (`partitionOneWay`),
   operator restarts, mid-`Execute` operator deaths, ambiguous mutations —
   applied but the operator saw an error — failing mutations, replication
   fetch/apply stalls, relay-drain stalls, rogue fences, rogue `read_only=0`,
   CR-status write outages, out-of-band anti-flap store outages, DNS
   outages). Fault kinds are drawn from the `faultWeights` table, whose
   weights must sum to 100 (checked at `init`). The binary log rotation
   faults (`failFlush`, `slowFlush`) and the pre-reclone wait
   (`recloneWait`) are drawn from a PRNG stream of their own
   (`flushFaults`), so they add ops to a seed's schedule without changing
   the ones it had before they existed
   (`TestGenerateTrial_FlushFaultsOnlyAdd`). The data-directory regress
   (`regressSite`, with the `regressBoot` that boots the site again) is
   drawn from a third stream (`ownLossFaults`,
   `TestGenerateTrial_OwnLossFaultsOnlyAdd`), and the evidence faults
   (`failedClone`, and `silentWitness` with its `silentWitnessHeal`) from
   a fourth (`ownLossEvidenceFaults`,
   `TestGenerateTrial_OwnLossEvidenceFaultsOnlyAdd`), and the pod faults
   (`terminatePod` with its `bootReplacementPod`, and `ghostPod`) from a
   fifth (`podFaults`, `TestGenerateTrial_PodFaultsOnlyAdd`; see
   [Pod faults](#pod-faults-389)), and a ghost's booting replacement
   (`ghostBoot`) from one of its own (`TestGenerateTrial_GhostBootsOnlyAdd`). Execution consumes no randomness after
   generation. Four faults cut a site off from the operator: an ordinary
   partition (`partitionOperatorSite`/`healOperatorSite`), a silent witness,
   a long master key rotation with `K=1`
   (`sidecarRotation`/`sidecarRotationHeal`) and a held clear's whole-site
   cut (`holdClear` with `isolate`). Each is a cause of its own:
   the link is down while any cause holds, and a heal releases only its
   own, so overlapping faults never end each other's cut
   (`TestSidecarRotation_HealReleasesOnlyItsOwnPartition`). The directed
   site-to-site links work the same way: the ordinary pair and one-way
   partitions are one cause, the held clear's cut another, and the
   sidecar's own cut from the operator (a ghost's, a held clear's) is kept
   per fault too (`TestIsolation_HoldsLinkCausesOfItsOwn`).
2. The harness builds a production `TopologyManager` via
   `NewTopologyManagerWithClock` with a `FakeClock`, the simulated
   `mysql.Checker`s, DNS updater/reader, tainter, and out-of-band anti-flap
   store. `StatusCallback` snapshots act as the simulated CR status
   subresource and `simFailoverStore` as the annotation store; an
   operator-restart fault rebuilds the manager and rehydrates it with the
   production restore (`RestoreFailoverStateForSim`, `runner.go`'s
   `restoreFailoverRecordFrom`): the failover record from whichever durable
   copy is newer, the promotion watermark, and the observed authority
   (`status.activeSite`). The trials without actors keep their simulated
   status as the production merge (`MergeTopologySnapshotStatus`) writes it,
   round-tripped through JSON as the API server stores it, so a restart
   sees what a real one would: a NO PRIMARY status write blanks
   `status.activeSite`, for example. (Before, these trials restored only
   the failover record and never the observed authority.) The actor
   harness restores from its simulated object the same way.
3. Every site also runs a **real `sidecar.FencingMonitor`** (`sidecar.go`)
   on the same fake clock — the real `Check` → `evaluate` → `doFence` path,
   the real `TopologyCache` including peer relay, and the operator's
   `/healthz` + `/active-site` and the peers' `/peer/ping` +
   `/peer/active-site` served in-process by an `http.RoundTripper`. It is
   driven synchronously once per poll rather than by `Run`, so ordering
   stays exact. Each sidecar reports its pod's name (`WithPod`,
   `mysql-<site>-<n>`: a crash and recovery keeps the name, a replaced pod
   gets the next one, and a new sidecar container with it), so the
   operator's per-pod fence gate runs on real reports. The site's MySQL
   reports the same name as `@@hostname` (`session_identity.go`): the
   pooled checker is a `mysql.IdentityProber`, so the topology poll runs
   the operator's SQL census and names the writable pod the
   `/active-site` answers address (`ActivePod`), and a pinned session reads
   the identity of the incarnation it pinned (the pinned fence read-back,
   the pinned promotion and the re-assert's pod condition). The peers'
   `/peer/active-site` relays a view that names an active site or a
   demotion set, with its age, as `relayView` does. The fence gate runs in
   every trial, as in production: a trial whose sidecars hold no operator
   lease (`topologyAware=false`, rule 4 only) stands for sidecars of
   v1.10.0 and older, so the operator runs it with `LegacyPossible` and
   promotes past such an old primary only on its labelled legacy path
   (decision D5 of the #394 work). The trial's first operator process
   stands for one that ran long before the trial, as its first sidecars
   do, so its gate's coverage starts an hour before (a warm gate); a
   restarted process is cold, its coverage starting at the restart, and a
   manager replacement takes over its predecessor's gate
   (`InheritFenceGateForSim`), as the runner's `startManager` does.
   Each sidecar has a mysqld killer (`simKiller`), as `RunDaemon` wires the
   `/proc` one: when a required fence write does not land the sidecar
   kills mysqld, the site is down while its pod and sidecar run, and its
   container starts mysqld again three polls later, `read_only=ON`
   (`sidecarKillMySQLD`). Without it every failed or ambiguous sidecar
   fence write ended in a fence failure report, which production sends
   only when the kill fails too, and which blocks every promotion past the
   site until a human clears it. A topology-aware sidecar runs the safety
   net (`WithSafetyNet`), and a restarted container arms it
   (`ArmSafetyNet`, what `RunDaemon` hands over when its startup check
   could not settle): its first tick where MySQL answers fences the site
   unless the operator names this pod of this site active, so its lease
   grace keeps no unconfirmed pod writable, which the gate's lease
   reasoning rests on. The safety net's clear is refused
   (`sidecarSafetyNetClear` events, outcome `notModelled`): every grant of
   a trial is the operator's, made through its checks.
   Right after the sidecars' requests the harness serves the
   operator's fence-gate wake (`ServeFenceWakeForSim`), as `Run`'s select
   would, so a proof that arrives between polls decides the failover at
   once (`TrialResult.FenceWakes` counts the wakes that did).
4. Each poll: apply due fault ops → restart the operator if a mid-`Execute`
   death's down window has expired → advance the data plane one tick (app
   writes land on every writable site; replication fetch/apply moves GTID
   ranges subject to links and stalls) → tick every live sidecar and run
   `tm.Poll(ctx)`, in the trial's chosen order → run per-poll invariants →
   advance the clock one poll interval. All faults heal at `HealAt`; the
   settle window outlasts the cooldown, the 30s recovery stabilization
   delay, and debounce thresholds, so end-state invariants judge a genuinely
   quiesced cluster.

## Planned-failover actors (#235)

`GeneratePlannedTrial(seed)` is `GenerateTrial(seed)` plus `Trial.Actors`,
drawn from a PRNG stream of its own (`rand.NewPCG(seed, 0x9f1a2b3c)`), so the
fault schedule of every seed is byte-identical with or without the actors
(`TestGenerateTrial_ScheduleUnchangedByActors` pins a hash of seeds
1..2000). Only the settle window is longer (at least 150 polls), so a request
made just before `HealAt` can wait out its admission deadline, and it starts
after the last long outage ends (`Trial.settleStart`) rather than at
`HealAt`. The zero
`Actors` (what `GenerateTrial` returns) disables the whole machinery, and
those trials run exactly as before. With the actors on, a trial runs the
production planned-failover path end to end:

- **The engine and the claim.** The production `PlannedFailoverEngine`
  (deterministic run IDs through `SetRunIDSourceForSim`) over the production
  facade (`NewPlannedFailoverTopology`) on `simRegistry`, the real
  `PlannedClaimSlot`, and `SimHooks.Yield` wired to the scheduler on both.
  The engine passes when its requeue is due or when the object's
  resourceVersion moved since its last pass (a watch event). A restart
  builds a new engine and facade: the memos die with the process.
- **The object and the store.** `simPlannedStore` is the simulated API
  server for the group: one `MysqlFailoverGroup` (spec sites and roles,
  cooldown, a 20s lag wait; annotations and status) with an integer
  `resourceVersion`, implementing `controller.PlannedFailoverStore`
  (conditioned writes, settlement through the status-fence annotation, the
  terminal marker, the durable deadline annotations, the hold). The
  topology manager's snapshot writes merge into it through the production
  `MergeTopologySnapshotStatus` (a replaced manager's writes are dropped, as
  the runner drops them), and the production out-of-band recorder
  (`NewAnnotationFailoverStateRecorder`) writes the failover record through
  `storeClient`, a client serving only Get and a metadata merge Patch
  conditioned on the resourceVersion. Every writer contends on one
  `resourceVersion`; a no-op write does not move it.
  The snapshot write is the runner's two steps (`updateCRStatus`): read and
  merge, a scheduler yield (`store.snapshotCommit`), then a re-read that
  keeps the planned block, the hold and `AutomaticFailoverHeld` from the
  fresh object and merges the failover record again over the fresh one
  (K058), so a newer record committed between the two steps (a run's
  terminal write) is not moved back.
- **Restore.** Every manager start reads the object uncached through the
  store (`startView`), so a read outage or a dead process fails it, as the
  runner's `plannedFailoverView` does: a fresh start with an empty slot
  fails and the next reconcile retries it (the restart's anti-flap check
  waits for the start that succeeds); a replacement, or a start whose slot
  already holds a claim, proceeds with no view (no hydration, no planned
  restore). The manager is then restored by the production
  `restoreFailoverState` / `restorePlannedFailoverState` logic
  (`RestoreFailoverStateForSim` from the cached object,
  `RestorePlannedFailoverStateForSim` from the view) and wired with
  `WireRegisteredManager`.
- **The registry and manager replacement.** `simRegistry`
  (`controller.ManagerRegistry`) is one operator process: the current
  manager, retiring managers and one slot. `replaceManager` retires the
  current manager (`RetireForSim`); it keeps polling for 0–3 polls (a Poll
  in flight), its successor sees it through `ManagerWiring.RetiringBusy`
  (`ChangingSitesForSim`) and `RetiringUpdateInFlight`, and the slot is
  shared. The registry keeps the runner's retired-record stash and passes it
  as `ManagerWiring.RetiredFailover`. `managerAbsent` retires the current
  manager and leaves the group without one for N polls (its replacement's
  starts fail); the window's end starts a fresh manager, restored from the
  object. While no manager is registered the operator's `/active-site`
  answers 503. A restart builds a new registry (the slot and the stash are
  dropped).
- **Ordered updates.** `update_actor.go` runs the real production
  `UpdateController.ExecuteTargets` and `FailoverController.ExecuteHandoff`
  over a lockstep coroutine goroutine and a fake-timer quiescence detector
  (`quiesceClock`), driving the production `claimOrderedUpdate` and
  `recordHandoffPromotion` paths. Yields inside `ExecuteHandoff`, slow
  statements, `ApplyUpdate`, fake timers, and `followerMutationGate` waits
  hand control back to the main DST goroutine so every actor interleaves
  deterministically without data races. It keeps stepping on a retired
  manager; when it ends, the successor's predecessor guard is cleared. An
  operator restart (and the trial's end) stops it: its context is
  cancelled and its goroutine released to unwind on its own (the
  handoff's abort releasing the source's fence, a recovery statement in
  flight), as a process's cleanup runs on `SIGTERM`, while the harness
  waits for it. The yield scheduler is suspended meanwhile
  (`yieldScheduler.suspend`): a yield of that goroutine steps no actor and
  runs no observer, and a stopping update actor is never stepped again.
  Before, such a yield ran the scheduler on that goroutine, which could step
  the update actor being stopped, and its `stepOnce` blocked sending on the
  channel only that same goroutine receives (the planned seeds 552 and 677
  of origin/main, below).
- **Follower-mutation actor and TM-internal yields.** `TopologyManager` and
  `FailoverController` carry nil-in-production yield hooks inside emergency
  promotions, primary re-asserts, and admitted follower-mutation sections
  (`tm.promotionClaimed`, `tm.promotionMid`, `tm.followerMutation`), and
  `followerMutationActor` holds a section through the production
  `followerMutationGate` (`BeginFollowerMutationForSim`) so the planned-failover
  engine's non-blocking `tryAdmit` gate and the updater's blocking `admit`
  gate are both exercised. Together with mid-mutation manager replacement
  yields, DST reaches #235 interleavings 1–3 and 9 with the production updater.
- **Status-write loss.** `pfWriteLost`, `pfWriteAmbiguous`, `pfWriteLate`,
  `pfReadOutage` and `pfStatusDenied` (with restarts inside the outage)
  script the store; the fault stream's status and out-of-band outages apply
  to the same object. Half the `pfWriteLate` draws are a next-poll late
  commit paired with a settlement read outage (`pfSettleOutage`) and a lost
  metadata write, so the settlement ends Unknown and the late commit lands
  while the engine is alive. `pfMetaFault` makes the engine's next metadata
  writes (marker, request consumption, deadline annotations, ack cleanup)
  time out, commit with the response lost, or be forbidden; a no-op write is
  decided from its base and cannot meet one. A settlement fence always
  moves the resourceVersion (a fence that changes nothing is Unknown).
- **Long outages.** A quarter of the status denials and manager absences
  are long (`pfStatusDeniedLong` 130-169 polls, `managerAbsentLong` 310-349
  polls), start just after a planned request, and outlive `HealAt`, so the
  2m status-stall marker and the 5m `ManagerUnavailable` end are generated.
- **Hold acknowledgements.** `pfAckHold` acknowledges a standing hold K
  polls after it appears (some values whitespace-padded), inside the fault
  window only.
- **Pinned sessions.** `simChecker.PinSession` returns a `simSession` pinned
  to the site's server incarnation; a crash, restart or pod replacement
  moves the incarnation and every later call on the session fails, and so
  does every call after a transport failure on the session (a timed-out
  statement, applied or not), as go-sql-driver discards the connection. A
  MySQL error leaves it usable. Pooled calls reach whichever server runs
  now.
- **Actor attribution.** Every statement carries its actor (`WithActor`:
  `tm`, `pf`, `upd`, `sidecar`; untagged is `tm`), recorded on the event.
- **Slow statements and the scheduler.** A statement the trial marks slow
  yields between issue and apply and between apply and acknowledgement, with
  `Cluster.mu` released. At each yield the scheduler steps a PRNG-chosen
  subset of the other actors (the managers' Poll, the engine, the update
  actor, one sidecar, rogue writability inside the fault window), at most
  three deep, never re-entering an actor on the stack, and panics if a
  tracked mutex (`Cluster.mu`, the store's and registry's, and every
  manager's `tm.mu`, `failoverStateWriteMu`, `restoreProtectionMu`,
  `restoreFenceMu`) is held. The scheduler tracks the running actor and
  cross-checks it against the caller identity recorded on each
  `ClaimReleaseNote` (K177), so a claim release is directly attributed to
  its caller. The production yield points are aliases of the controller's
  `Yield*ForSim` constants. A manager polls once per tick: on a scheduler
  draw the engine pass runs first and a yield inside it may pull the tick's
  Poll forward, but never adds a second one (that would advance debounce
  with no time passing). Only the planned and update actors' statements can
  be slow; `TopologyManager` yields only on its main poll goroutine
  (promotions and follower-mutation sections), never from its per-site probe
  goroutines.
- **Ops.** `plannedFailover`, `orderedUpdate`, `replaceManager`,
  `managerAbsent` (and its long form), the store faults above,
  `oobLateWrite` (an older record replayed through the production recorder,
  and its original patch delivered late with its resourceVersion
  precondition; both must leave the newer record), `restartPromotedTarget`
  (after the run's `read_only=OFF` an application write lands on the target
  and it restarts, so it boots `read_only=ON` with its own transactions: the
  §7.1 `WasWritable` stage), `replacePod` (optionally onto a regressed data
  directory under a fresh `server_uuid`; never the writable site or the
  last copy of a transaction) and `pfAckHold`.
- **Invariants.** `plannedMonitor` checks the §15.1 planned invariants
  (`PlannedFenceWithoutAuthority`, `PlannedPromoteBesideWritable`,
  `PlannedPromoteWithoutGate`, `SucceededBesideWritable`,
  `UnfenceBesideWritable`, `UnfenceUnattributed`,
  `ForeignMutationUnderClaim`, `PlannedMutationWithoutRun`, `ClaimRevoked`,
  `ZombieClaim`, `OutcomeDishonest`, `RepeatedPromotion`,
  `WatermarkRegressed`, `StatusRecordRegressed`, `OOBRecordRegressed`,
  `AutomationHeldByPendingRequest`, `HoldNotHonoured`, `MarkedRunResumed`,
  `UnconfirmedBlocksEmergency`, `HoldWithoutDataAtRisk`,
  `FencedSourceNeverHealed`, `PlannedRunStuck`) on the events, the landed
  mutations, the store's commits, the yields and the slot
  (`HeldForSim`/`ReleasesForSim`). All of them count rogue writability, with
  the documented scope:
  - a rogue `read_only=0`, or a pod booting writable, landing after the
    run's own last peer probe is the §18 R2 residual (`RogueRaceResidual`),
    not a violation; a writable peer the operator cannot read does not
    block a rollback's unfence (§9 step 1; `UnfenceBesideUnreadable`);
  - a read-only reader the operator cannot read is allowed at the fence,
    the gate and the confirmation (§4.1: only primary-candidate and dr-only
    peers must answer), so a reader made writable where the operator cannot
    see it does not count against `PlannedFenceWithoutAuthority`,
    `PlannedPromoteBesideWritable`, `SucceededBesideWritable` or
    `OutcomeDishonest` (`UnreadableReaderWritable`); a reader it can read,
    and every promotable site, still count;
  - a writable primary-candidate or dr-only site (the source included) the
    operator cannot read at the confirmation does not count against
    `SucceededBesideWritable` or `OutcomeDishonest` only when the confirming
    process last read it read-only, at its pre-write gate or an earlier
    confirm probe of the run, and an external writer made it writable
    after that probe (§7.3; `UnreadablePeerResidual`). A site that process
    never read for the run, last read writable, or that only an earlier
    process read, counts: those are the `(unreadablePeer)` classes;
  - a target unfence needs a pre-write gate probe in the same engine pass;
    the gate window closes at the end of the pass and of the run;
  - a run ended by its terminal marker is judged when the marker commits,
    and a `ManualRecoveryRequired` marker is judged as a hold then;
  - every landed planned mutation belongs to a live run; only the engine
    releases the claim; an ordered update and another run are bound by a
    standing hold like the topology manager;
  - outcomes are judged with what the run could know: `Succeeded` at its
    confirm probe (the claim is released at Publishing), both for the
    other writable sites and for whether the target held the fenced set
    (a target that loses part of it afterwards, on an older data
    directory, is not a promotion the run got wrong); `SourceLeftFenced`
    with an unreachable source by its reason (§6.2) or ended while no
    manager was registered; and a cross-process re-run's
    `PromotedUnconfirmed` / `ManualRecoveryRequired` without the promotion
    memo (§7.1). `RolledBack` over a source that is not writable is honest
    when the source was writable at a yield of the rollback (the run read
    it so; its sidecar may fence it again before the record commits), or,
    for a run that ends `RolledBack` straight from `Fencing`, at the peer
    probe of the pass that ended it, with no fence of the run's own after
    that probe, or, for a run a status stall ended before any fence of
    its own landed, with no reading at all: the stall end touches no
    server, and its record says that the source is untouched, not that
    it is writable (`StalledBeforeFence`). `RolledBack` after a
    `read_only=OFF` that reached the
    target (one the process died before sending did not) is judged by what
    the target held when the rollback was decided, not by the statement:
    the server that stood in for the target when the `RollingBack` record
    committed must have read read-only with nothing outside F. That is the
    re-proof's evidence for the server the intent names and the DST-3
    ruling's for one that replaced it. A target still writable by the run's
    clear, or holding a transaction outside F, is `OutcomeDishonest`, also
    when its pod is replaced between the decision and the terminal record;
  - a hold is justified (`HoldWithoutDataAtRisk` is quiet) when a promotion
    intent exists, the deciding pass cannot read the target and another
    site is writable (`UnreadableTargetHold`): the target may hold the
    run's writes beside that writer. A hold over a target found replaced
    (another `server_uuid`, or the intent's server without part of F: its
    volume came back older) is justified when the deciding process cannot
    prove that no clear reached the replaced data directory (another
    process than the one that wrote `Promoting`, or that process after it
    sent one) and the DST-3 ruling's evidence is missing: the run's own
    record is durable, a site is writable, the source or a promotable
    peer is unreachable (a read-only reader that does not answer is not
    missing evidence), the source is not fenced by the run or lacks part
    of F, or the replacement holds transactions outside F
    (`ReplacedTargetHold`). With that evidence the hold is
    `HoldWithoutDataAtRisk`, and so is one set by the process that wrote
    `Promoting` and sent no clear. A hold set by a rollback that read the
    source writable without part of F, or without transactions of one of
    its own streams that a site the operator can read holds (the target
    or any other; a stream a clone into the source superseded does not
    count), is justified whatever the run sent (`SourceLostHold`): two
    histories exist from then on, although the GTID sets show it only
    until the source has issued as many transactions as it lost;
  - `FencedSourceNeverHealed` judges only the run's own fence (landed, in
    the source's current incarnation, still set, never healed) under the
    re-assert's preconditions, and only until the topology manager takes
    authority away from the source: it counts another site as the group's
    primary (its `Status().ActiveSite` after a poll names another site:
    the one writable promotable site it observed, or one it promoted), or
    it fences the source or repoints it at another site itself. After that
    the re-assert no longer names the source and the manager owns it. A
    site that is only writable for a while without being adopted does not
    count: a read-only reader an external writer opened (the manager fences
    it and never adopts it), or a site writable while no manager polled;
  - `UnconfirmedBlocksEmergency` is judged over a window in which, at every
    poll, no site was writable, the target stayed unreachable, an operator
    with a manager ran, and the source was reachable and complete; the
    operator owes the source's promotion within the grace of such a window:
    the debounce and 10s, plus the fence gate's bound for proving the fence
    of an old primary it cannot hear, which the unconfirmed target cut off
    from the operator is (`fenceGateGracePolls`: the request timeout, the
    lease or a witness's coverage of the target's attestations, the fence
    budget or the witness's next report, the slack and a poll; the labelled
    legacy deadline is no longer). The window opens when the run ends
    `PromotedUnconfirmed`, whether or not its target answers at that
    moment.
    The source becoming writable, or the manager counting any site as the
    primary, ends the judgment. Everything else only starts the window
    again, at that poll: a target that answers (for one poll or for good),
    a writable site the manager has not adopted, an operator death or
    restart, a poll without a manager, and an injected fault on a promotion
    statement the manager sent to the source (the relay drain, `STOP
    REPLICA`, `RESET REPLICA ALL`, the two read-only clears). A failing or
    abandoned `FLUSH BINARY LOGS` does not: a rotation never stops a
    promotion;
  - a standing automation hold is the documented manual-recovery state: the
    end-state convergence invariants and the dual-writable check do not
    judge it, but every acknowledged transaction must still exist on some
    site (`SilentDataLoss`);
  - while a run holds the claim with its status writes stalled, the
    manager's split-brain fence is deferred up to the 2m stall deadline
    (§6.4), and `DualWritableUnresolved` counts only past it; the same
    holds while a run that is rolling back keeps the claim, up to the 30s
    rollback deadline (§9: it retries a target it cannot read back at
    `super_read_only=ON`);
  - a request annotation left unconsumed after the settle window is
    `PlannedRunStuck`.

  The planned harness also adjusts three pre-existing invariants for the
  actors: promotions by the planned run and the update actor are detected
  across polls and armed for anti-flap bookkeeping when recorded; an ordered
  update is not held by the cooldown (it is a maintenance handoff); and a
  window with no registered manager is no operator, like a dead one.

## Binary log rotations (#229, #264)

The operator's best-effort `FLUSH BINARY LOGS` (the promotion candidate
before its writes are enabled, the fenced source at a planned failover or an
ordered update's handoff, a reclone recipient before CLONE) runs through the
production `FailoverController.rotateBinlog`, bounded by the trial's fake
clock: the harness builds the controller with
`NewFailoverControllerWithClock`.

- **The model.** Each site has a file counter and the active file's
  `Previous_gtids` (the executed set when a rotation opened it). A rotation
  changes nothing else, works on a fenced replica, and spends neither the
  mutation-fault counters nor the mid-`Execute` crash countdown, so a fault
  armed for a promotion statement still hits that statement.
- **Faults.** `failFlush site n`: the next n rotations fail, nothing
  rotated. `slowFlush site n [k=1]`: the next n outlive the operator's
  bound. The simulated call advances the fake clock by
  `controller.BinlogRotationTimeout`, which fires the operator's timer, and
  then blocks until the operator cancels it; with `k=1` the server completes
  the rotation at the next tick, after the operator has moved on (the
  promotion may have enabled writes by then). `rotateBinlog` calls the
  flush from a goroutine and waits for it or the timer, so the model still
  sees one actor at a time, and nothing touches the model after the
  cancellation.
- **Time inside a poll.** A slow rotation takes one second of fake time
  inside a poll, so a poll is no longer always one second. The cooldown
  invariant is judged on the fake clock for that reason (the window of each
  promotion's poll), not on poll numbers.
- **The pre-reclone wait.** `recloneWait site n k` requests a reclone of a
  site with PITR archiving "on": the manager's `checkReclone` reads the
  site's simulated sidecar status, rotates the site's binary log
  (`RotateBinaryLog`, which also names the file the rotation opened) and
  waits for a Drained scan of that file. In production each step of the
  wait (the status request and the rotation) runs on a goroutine of its own
  and a later poll picks its result up; a trial runs the step inline
  (`SetRecloneTailStepRunnerForSim`), inside the Poll that started it, so
  the model still sees one actor at a time and a seed replays exactly. What
  that leaves out, a step that returns between two polls or never, is
  covered by controller and component tests
  (`reclone_archive_tail_test.go`,
  `TestReclone_HungRecipientDoesNotSlowThePollLoop`). The simulated sidecar
  never reports the tail archived (k: unreachable, still uploading, blocked,
  or a scan from before the rotation), and the harness withdraws the request
  n polls later or at heal-all, before the wait's deadline (2 minutes after
  the acknowledged rotation), because CLONE is not modelled
  (`HarnessRecloneWaitExpired` guards that). The request is applied again
  to every manager that replaces the one it was given to, as the annotation
  would be, so a restart or a manager replacement mid-wait starts the wait
  over. What is covered: the wait interleaved with failovers, planned runs
  and restarts. What is not: a wait that ends (archived, or at its bound)
  and the clone after it; component tests cover those
  (`test/component/binlog_rotation_test.go`).
- **Invariants.** `FlushAfterWriteGrant`: an actor never rotates a site
  after it enabled that site's writes. The grant stands until the site is
  fenced again by anyone (an operator actor, its sidecar, an external
  writer) or its server restarts or is replaced. A rotation that failed or
  was abandoned counts like one that rotated; one the server completes late
  does not. A planned failover's and an ordered update's grants are carried
  across polls while the site stays writable (a `super_read_only` clear
  that left `read_only` on ends with its poll, so a new process that finds
  the target read-only may rotate it again). The topology manager's are
  judged inside the poll only: its promotion is one call in one poll, and
  the two rotations it sends to a site it made writable in an earlier poll
  are by design. The split-brain priorities path fences the losers and runs
  the whole promotion on the policy winner, which is already writable, so
  that rotation lands on a writable site and the file it opens need not
  start at the recorded promotion GTID (carried across polls, the rule
  flagged that path and nothing else; nothing writes inside a poll in the
  model, so a trial cannot show the difference). The pre-reclone
  rotation's recipient can be a former primary an operator partition has
  kept writable. With
  the actors on: a planned run's rotation of a target it made writable,
  while that target is still writable or holds its own transactions
  outside F, is `RepeatedPromotion` (a promotion resumed from `WasWritable`
  or `Writable` sends none; a target that restarted read-only with exactly
  F before any write landed is `ReplicaReset` again, and a new process
  rotates it once more); every rotation by the planned
  path belongs to a live run (`PlannedMutationWithoutRun`,
  `MarkedRunResumed`), and a run that ends `NotStarted` sent none
  (`OutcomeDishonest`); a rotation by the topology manager or an ordered
  update while a planned run holds the claim is `ForeignMutationUnderClaim`
  (the pre-reclone rotation waits for the claim for this reason).
- **Signature.** A rotation adds two keys to the behavior signature
  (rotated, not rotated); why it did not rotate is repro detail, and a late
  rotation is the model's doing, like a fault.

## A site that lost its own transactions, and its reclone

A MySQL replication receiver drops every event that carries the replica's
own `server_id`, whatever `server_uuid` issued it (measured on MySQL 9.7).
A site that restarts on an older data directory while another site holds
what it issued can therefore never get those transactions back by
replication: it replicates everything else, both threads run, no error is
raised, and promoted it issues the same GTIDs again. The operator's answer
is `controller/own_transactions_lost.go`. It asks two questions with
different evidence: against the confirmed primary, under each
`server_uuid` the site has had, whether the site can be a replica (if not:
never start its replication, never promote it, reclone it); and against
every other site that answers (a witness), under the `server_uuid`s no
clone of the site has superseded, whether the site may be made writable
(if not: never promote it).

- **The model** (`ownloss.go`). `Cluster.Tick` no longer lets a site fetch
  a stream it owns: the stream under its original uuid and under every
  `server_uuid` a pod replacement or a clone gave it (`ownsStream`).
  Without that the model let a regressed site refetch its own lost tail,
  which no server does, and the defect could not show.
- **The fault.** `regressSite site k` crashes the site and rolls its data
  directory back `k` ticks under the same `server_uuid` (a volume that came
  back older); `regressBoot` boots it one to twelve polls later, fenced or
  with the read_only boot. One trial in four has one, three times out of
  five on the initial primary. Like `replacePod`'s regress it never
  destroys the last copy of a transaction. Unlike it, the site keeps its
  identity and may have been the writable primary.
- **The reclone.** CLONE is modelled as its effect, applied in one step
  inside the `Poll` that starts it: `Cluster.Reclone` gives the recipient
  the donor's executed set, no channel and a new `server_uuid`, and refuses
  when the operator cannot reach the recipient or the recipient cannot
  reach a running donor. The operator's side is production code up to that
  point: the request (`requestOwnLossReclone`, made again every poll),
  `checkReclone`'s donor confirmation, its claim checks, the check before
  the clone (`verifyOwnLossReclone`: the fenced recipient is read, then
  the donor, and the clone runs only if the donor holds everything the
  recipient holds and still holds transactions it issued and lacks) and
  the pre-reclone archive-tail wait. `SetRecloneRunnerForSim` replaces
  only the bootstrap goroutine (CLONE INSTANCE, the wait for the restart,
  the replication setup, and that goroutine's second run of the check),
  which runs on wall-clock retries a trial cannot replay. After the clone
  the site has no channel, and old-primary recovery configures it on a
  later poll, as after an operator restart between a clone and its
  replication setup. Not covered: a clone that fails or is killed
  part-way, an operator restart during a clone, the clone identity record
  and the keyring hold; unit and component tests cover those
  (`own_transactions_lost_test.go`, `own_transactions_lost_evidence_test.go`,
  `clone_server_uuid_record_test.go`,
  `test/component/own_transactions_lost_test.go`).
- **Durable state.** Each site's timeline, its `server_uuid`s and where a
  clone was installed into it, outlives every manager of a trial
  (`simSiteIdentityStore`, the group annotation in production). A manager
  loads it when it starts, as the runner does, so a manager that starts
  into an outage knows it before its first promotion decision. A site's
  own-loss report is restored from the simulated status at every manager
  start (`restoreSites`), as the runner restores it: with the lost set and
  the site it was compared with (`lostComparedTo`), and without its kind,
  which the first comparison with the primary settles. A manager that
  replaces another in the same process takes over its predecessor's
  reports as they are (`CarryOwnLossReportsForSim`), as the runner's
  `startManager` does.
- **The evidence faults** test what that evidence survives.
  `failedClone site` is a clone the operator issued into a site that
  failed before it installed: the harness calls the production
  `recordCloneIdentity` for the site (`CloneIssuedAndFailedForSim`) and
  clones nothing, so the site keeps its data and its `server_uuid`. One
  trial in five has one. `silentWitness site n k` cuts a site off from
  the operator for `n` polls (3 to 42) and, in the same poll, restarts
  the operator (`k=0`) or replaces the group's manager (`k=1`; a restart
  in a trial without the actors): the new manager starts from status
  while one site does not answer. One trial in four has one. Neither
  changes the model's truth; both change only what the operator knows.
- **The witness wait** runs on the manager's clock (250 ms in production).
  The trial clock stands still during a poll, so a promotion decision
  waits for the witness reads themselves, which return at once in the
  model; no special value is configured.
- **Invariant `PromotedWithoutOwnTransactions`** (model-level, at the
  statement). An operator actor never makes a site writable while a site
  the operator can read holds transactions of one of that site's own
  streams that the site lost. A statement on a site that was writable
  already is no grant. A holder the operator cannot read (crashed, or cut
  off from it) is not counted: with no evidence the promotion is the
  documented residual, see below. A stream a clone into the site
  superseded is not judged (`supersededByClone`): after a clone the site
  holds of its earlier streams exactly what its donor held and never
  receives more, so what another site holds beyond that the site gave up
  at the clone. Those are the transactions an administrator discards by
  recloning a divergent site, and refusing the recloned site for them
  would be the operator's defect, not its duty. Three constructed cases
  pin what the invariant still catches
  (`TestModel_PromotedWithoutOwnTransactions_ClonedSites`): a site regressed under
  its own `server_uuid`, a site whose pod was replaced on an older data
  directory under a fresh `server_uuid` (no clone superseded the earlier
  one), and a site that was recloned and then regressed.
- **The update actor** (`update_actor.go`) is a step model, but the
  invariant judges two things it used to do differently from
  `ExecuteHandoff`, so it follows production there: it reads the
  standby's handoff eligibility (`HandoffRefusalForSim`, the recorded
  blocks), confirms the active site is writable and reads the standby's
  and the active site's sets before it fences anything, and an abort
  lifts only the handoff's own fence (a source with `read_only` but not
  `super_read_only`, or without part of the set the handoff read from it,
  restarted in between and is left read-only).
- **What the sweeps found in the operator**, fixed with the changes:
  - an emergency failover promoted the regressed candidate although a
    disaster-recovery site that answered held its lost transactions (the
    picker reads the other sites too);
  - a planned failover's rollback unfenced a source that had restarted on
    an older data directory under the same `server_uuid` (it ends
    `SourceLeftFenced`);
  - the same rollback, when the source restarted before the fence was
    read (so the fenced set is the short one) and the target was cut off
    from the operator: it compared the source with the fenced set and the
    target only, and unfenced it although a disaster-recovery site that
    answered held the lost transactions. The rollback reads every other
    site, by the picker's rules
    (`TestDSTPF_RollbackLeavesASourceFencedThatLostWhatAnotherSiteHolds`);
  - the automatic reclone ran on a comparison made before a hold: a site
    that took acknowledged writes meanwhile (made writable by an external
    writer while partitioned) was cloned over, and those writes existed
    nowhere (`ModelHole`). The clone now rests on the check made when it
    starts;
  - the primary re-assert set a peer's recorded divergence aside before
    it compared, so it re-asserted a primary although the peer held
    transactions that primary had issued and lost;
  - an ordered update's abort unfenced an active site that had restarted
    on an older data directory during the handoff;
  - an ordered update handed off to a standby that lacked transactions it
    had issued which only a third, divergent site held: nothing compared
    the standby with that site. The audit and recovery now report such a
    standby when they find the divergent site;
  - a manager that started into an outage chose a promotion target before
    it had loaded the sites' earlier `server_uuid`s;
  - a site with an own-loss report that an external writer made writable
    was left writable beside the primary when the split-brain policy
    preferred it (the operator refused to resolve). It is fenced;
  - a recorded primary that restarted without part of its history was
    reported against its peer and then became complete again (its pod
    was replaced onto the data directory that still had the tail). With
    no writable site nothing compared it again, the report stood, and the
    re-assert refused it for good (`WedgedNoPrimary`). A witness's report
    is now reviewed every 30 seconds with or without a primary; one
    restored from status after an operator restart, whose kind is not
    known, is settled by the re-assert's own comparison with every peer
    (`TestTrial_RestoredOwnLossReportDoesNotWedgeACompletePrimary`,
    `TestOwnLoss_ReassertComparesAStandingReportAgain`);
  - a witness report did not survive a manager replacement, or an
    operator restart, while its witness did not answer: the restored
    report carried neither its holder nor its kind, a clean comparison
    with the primary cleared it, and a planned failover promoted the site
    in the poll after the witness came back. A report now names its
    holder, a replaced manager takes its predecessor's reports over, and
    one rule ends a report that is not a hole against the current
    primary: every other site answered and none holds the set
    (`TestTrial_WitnessReportSurvivesASilentWitness`, which fails with
    `PromotedWithoutOwnTransactions` on the earlier code for the restart
    and for the replacement);
  - a clone that was issued and failed left its marker on the site's
    timeline, and the cross-check that finds a site which lost what a
    divergent site holds filtered on the identities no clone had
    superseded without reading the site: it never read a site whose
    only recorded `server_uuid` stood before the marker, made no report,
    and a planned failover promoted the site. The model could not see
    this before `failedClone` existed (it marked only installed clones).
    The marker is now written when a clone is known to have installed,
    a `server_uuid` a site is seen under after a marker is recorded
    again, and the cross-check filters on every recorded `server_uuid`
    (`TestTrial_FailedCloneDoesNotHideAWitnessReport`, which fails with
    `PromotedWithoutOwnTransactions` on the earlier code; it runs with
    scheduler seed 6, because with seed 1 the scheduler replaces the
    manager twice in the middle of beta's promotion, the retired manager's
    promotion is refused by the promotion's last gate check, and alpha is
    re-asserted on its return, so beta never issues what the trial needs);
  - a rollback unfenced its source, the record of that end did not
    commit, and the operator restarted while the source did not answer:
    past the rollback deadline the new process ended the run
    `SourceLeftFenced` with "source left fenced" over a source that was
    writable (`OutcomeDishonest`; found by `silentWitness`, which makes a
    cut-off site and a restart in one poll common). A rollback whose
    deadline passes on a pass that could not read the source now ends
    `SourceLeftFenced{SourceLost}`, the outcome of a run that ended
    without reaching its source, and says that an earlier attempt may
    have unfenced it
    (`TestDSTPF_RollbackThatCannotReachTheSourceDoesNotCallItFenced`).
- **Residual, by design.** A site promoted while every holder of its lost
  transactions is down or unreachable: the operator cannot know. A trial
  then ends with one GTID naming two transactions, which the model's
  per-stream counters cannot show and no invariant flags. A recorded
  primary that restarts in place without part of its history while its
  replica holds it ends with no writable site and the primary reported
  `RecloneRequired`: re-assert refuses a target a peer is ahead of, and the
  operator elects nobody among read-only sites (`WedgedNoPrimary` exempts a
  target that is not GTID-complete, as before). The same end for a source
  a planned failover's rollback left fenced for that reason. A report
  that is not a hole against the current primary stands for as long as
  any other site does not answer: it is evidence the operator had, and
  silence does not end it.
- **Not modelled.** An in-place restore and its reclone queue (the model
  has none), so the rule that a queued site is no witness, at the picker,
  the re-assert and the rollback, is covered by unit tests only
  (`own_transactions_lost_evidence_test.go`,
  `planned_failover_rollback_witness_test.go`). CLONE INSTANCE as a
  statement: a reclone is its effect, applied in one step (above).
  Binary log coordinates, and a replay onto the primary of transactions
  another site issued: in production a follower whose channel runs is
  reported only once its applier has executed the primary's binary log
  past the point where the primary held the transactions, because a
  replay is logged with the primary's `server_id` and does replicate
  (measured on MySQL 9.7). The model's checkers read no coordinates, so
  the audit there takes a deficit for a hole at once, which is exact in
  the model: `Cluster.Tick` never delivers a site its own streams. The
  proof by position is covered by controller tests
  (`own_transactions_lost_lag_test.go`). An installed CRD older than the
  operator, which stores a report without its set
  (`TestStartManager_RestoresAnOwnLossReportDegradedForAnOlderCRD`,
  `test/envtest/status_older_crd_test.go`).

## Paced rollouts (#244)

`GenerateRolloutTrial(seed)` is a trial family of its own
(`Trial.Rollout`, drawn from the PRNG stream `rolloutStream`): a fleet of
two to four failover groups under one operator process, an operator
release that makes every group's workloads release-pending
(`proposals/23-paced-rollouts.md`), and a schedule of operator restarts,
pods that do not become Ready and administrator annotations. `RunTrial`
runs it like any other trial; `GenerateTrial` and `GeneratePlannedTrial`
do not know it (`TestGenerateTrial_UnchangedByRollout`), so no failover
seed moved.

It is not a fault kind of the failover trials for two reasons. What is
judged is the fleet (one slot, who waits behind whom), and a failover
trial is one group. And the ordered updater runs here as the production
code, on its own goroutine, which the harness joins after every attempt
(below); the failover trials wire no updater at all, because their faults
land between the statements of one actor and an updater that runs beside
`Poll` cannot be replayed.

**Real code.** The `RolloutPacer` (`planRollout` and its conditional
writes); the group reconciler with the gate on the Deployment write path
(`gateDeploymentRollout`, `admitRolloutWrite`, the restamp), for
`Recreate` groups as their roller; the runner's drift check
(`rolloutHoldsSite`, through `CheckSpecDriftForSim`) and its status write
(`updateCRStatus`); one `TopologyManager` per group with the production
`FailoverController` and `UpdateController`, so an admitted group is
rolled by `ExecuteTargets`, handoff included, through
`ReconcileSiteDeployment`; and `DeploymentUnstableReason` on the status
those managers wrote, which is what the pacer calls stable.

**Modelled.**

- *The API server* is controller-runtime's fake client behind an
  interceptor (`rolloutSim.write`). Every write the operator sends is
  counted (a death can be armed on the n-th), observed with the stored
  object before and after it (the invariants), and dropped once the
  process is dead. Reads are served from decoded copies until something in
  their namespace is written (`readCache`): the fake client encodes and
  decodes on every read, and a trial spent most of its time there.
- *The Deployment controller and the kubelet* are `simPod`: a pod is
  replaced when its Deployment's pod template is written, and the new one
  is Ready at once, some steps later, or not until it is fixed. The
  Deployment's status says "rolled out" exactly when the pod is Ready. A
  replaced pod restarts the site's MySQL, which boots `read_only=ON`; a
  pod that is not Ready has a MySQL that answers all the same (#209).
- *Each group's MySQL* is a `Cluster` of its own.
- *An operator release* (`rolloutSim.release`). The running renderer's
  name is fixed by the binary under test, so the model renames every
  stored trace of it instead: the Deployments it wrote get the name and
  the spec hash of an earlier release, and so do the rollout records
  written for it. The renderer compares names and hashes for equality
  only, so this is the state a new release finds, a second one mid-rollout
  included (the retarget of an unfinished admission). The release
  restarts the operator.
- *An operator restart* builds a new reconciler, runner, pacer and
  topology managers over the same API objects, pods and MySQL. A death at
  an API write (`crashOperatorAtWrite`) also cancels the process's
  context and fails every later call it makes, to the API server and to
  MySQL, so the rest of the pass it died in changes nothing; the
  replacement starts up to two steps later.

**A step** is five seconds of fake time: due ops, pods whose time has
come, one tick of every group's data plane, then the pacer's pass and
each group's pass (the reconcile its last change woke, the manager's
`Poll`, the drift check, the ordered update attempt), in the trial's
order of pacer and groups. A trial ends six quiet steps after the fleet
has converged past the heal, or at the end of its settle window.

**One actor at a time.** `Poll` starts an update attempt on a goroutine
and goes on to write status, so the two would race for the same object.
The harness polls with `ApplyUpdate` unset (no attempt starts), then sets
it, calls `CheckUpdateForSim` (Poll's update step by itself) and waits
with `WaitOrderedUpdateIdleForSim`. A stall recheck that `Poll` starts
waits at its pod probe until `Poll` returned (`pollGate`). The wall-clock
waits of the write path and the updater are bounded
(`SetRolloutWaitForSim`, `SetRolledSiteTimeoutForTest`): a pod that is not
Ready when its Deployment is written is not Ready for the rest of the
step, so one read decides. `TestRolloutDeterminism` replays seeds
byte for byte, step log included.

**Ops** (`rollout_schedule.go`): `release` (the first at the end of the
warm-up; a second in four trials out of ten, a third now and then),
`badBuild` (no pod of the fleet becomes Ready after its next roll; one
trial in four) or single `podNotReadyAfterRoll` (for some steps, or until
a `podReady`), `restartOperator`, `crashOperatorAtWrite`, `siteDown` /
`siteUp` (the MySQL of a read-only site: a group that is not `Ready`),
`rolloutAdmit` and `rolloutReleaseSlot` (the annotations, for some steps).
At `HealAt` every pod is Ready, every site runs, the annotations are gone
and a dead operator starts.

**Invariants.** Judged where the fact is made: on every committed write of
a rollout record or a Deployment, on every `ApplyUpdate`, after every
step, and at the end.

1. *One slot.* `TwoSlotHolders` (after every step: at most one group
   holds an unfinished admission that the annotations neither made nor
   released), `SecondAdmission` (an admission from the queue while another
   group's unfinished admission holds the slot), `AdmittedDuringSoak`,
   `AdmittedByAnnotationWithoutIt`. An unfinished admission holds the slot
   unless the group carries `rollout-release-slot`, or carries
   `rollout-admit` and has not started within the start grace
   (`slotHeld`). The second case is the documented rule for an admission
   by hand that cannot start: it is never withdrawn while the annotation
   stands, so it stops holding the slot and the queue does not wait behind
   it without a halt. Removing the annotation withdraws it in the same
   pass.
2. *A group outside its slot is not touched.* `TemplateWrittenOutsideSlot`
   and `TemplateWrittenBeforeLatch` (a pod template another renderer wrote
   is changed only for an admitted group whose `startedTime` is already
   stored), `RestampedPendingWorkload`, `TemplateRewritten`,
   `DriftOutsideSlot` (the drift check reports nothing for a group that is
   not admitted), `UpdaterRanOutsideSlot` (no `ApplyUpdate` for one),
   `UpdaterTouchedMySQLOutsideSlot` (the update's statements, told apart
   from the manager's by the actor tag, only for a group whose roll has
   started).
3. *A started roll keeps the slot.* `StartedAdmissionWithdrawn`,
   `StartLatchLost`, `StallCleared`, `AdmissionRewritten`, across restarts
   and retargets (`RetargetedAway`, `StartedForAnotherRenderer`); with
   invariant 1 no other group is admitted meanwhile.
4. *Completion is real, and once.* `CompletedNotRolled` (at the write of
   `Complete` every workload carries the running renderer's name and a
   current spec hash, and every pod is Ready), `CompletedWithoutStart`,
   `AdmittedTwice` and `RolledTwice` (one roll per group and per pod
   template for one release).
5. *Liveness.* `RolloutNotConverged` and `GroupWithoutOnePrimary`: after
   the heal and the settle window every group has one writable site and a
   completed roll.

Each has been seen to fire: nine one-line mutations of `rollout.go` and
`rollout_pacer.go` (the drift check or the write path not holding, the
slot or the soak ignored, the latch skipped, completion not waiting for
the pods, a started admission withdrawn after the grace, a retarget that
forgets the stall or drops the admission) fail the quick range, each with
the invariant written for it.

**Fixed: a group left for a human after a restart mid-roll** (#391). A
`Recreate` roll replaces the primary's pod, mysqld boots `read_only=ON`,
and the group's status names no active site until the operator that
rolled it has made the primary writable again from memory
(`lastActiveSite`). An operator that restarted in between used to have
only the status to go by and, in a group that never failed over, no
failover record: it found read-only sites and no authority on record,
elected nobody, and the fleet waited behind the group. First seen as seed
77 (`DST_ROLLOUT_SKIP=1,2,3`). The status now keeps the last unique
primary (`status.fenceGate.lastPrimary`), which NoPrimary never clears,
and the new process re-asserts it. The minimal schedule is two releases
one step apart on a `Recreate` group
(`TestRollout_OperatorRestartDuringRecreateRollReassertsThePrimary`,
hand-built, with its control: one release); both complete. The model
needs the second release to restart the primary under the new process,
because its pods are away for no time at all; in a cluster they are away
for a minute and any operator restart in that minute does it. Pinned as
`TestOperatorRestartDuringRecreateRollReassertsThePrimary` in
`test/component/paced_rollout_test.go`. `RolloutResult.NeedsHuman` still
excuses a group whose status never recorded a primary (`rolloutSim.needsHuman`),
which these trials no longer produce.

**Not modelled.** An update attempt runs to its end inside one step, so
`status.updatePhase` is never stored mid-update and a restart lands
between attempts or at an API write, not between two MySQL statements of
a handoff (the failover trials' `crashOperatorMid` covers deaths inside
`Execute`, with the step model of the update). No spec edit while a group
waits, no site added to a waiting group, no Dragonfly StatefulSet, no
encryption at rest (the clone recipient's exemption), no CRD older than
the operator (`RolloutRecordNotStored`), no second operator process (the
pacer runs under leader election). MySQL faults are one stopped
read-only site.

```sh
go test ./internal/dst -run 'TestDST_RolloutQuick$' -v            # the quick range, with what it reached
DST_ROLLOUT_START=65 DST_ROLLOUT_TRIALS=5000 go test ./internal/dst -run 'TestDST_RolloutQuick$' -v   # another range
DST_SEED=77 DST_ROLLOUT_SKIP=1,2,3 go test ./internal/dst -run RolloutRepro -v   # replay one seed with its step log, ops masked by their r-index
DST_ROLLOUT=1 make dst                                            # saturation campaign over rollout trials, shrunk over their ops
```

Measured on 2026-11-12, on the tree that introduced this section, on a
16-thread machine that was busy with other work (a later change to the
generator, the model or the rollout code makes these numbers history):

| Sweep | Seeds | Trials | Failing | Notes |
|---|---|---|---|---|
| `TestDST_RolloutQuick` (`make test`) | 1–64 | 64 | 0 | 174 groups, 168 completed, 2 left for a human, 4 behind them; 98 releases, 230 operator restarts (101 mid-roll, 57 after a death at an API write, 3 of those at the start latch), 38 stalls, 25 retargets, 167 handoffs. About 26 s under `-race`. |
| `TestDST_RolloutQuick` | 1–1,000 | 1,000 | 0 | 31 groups left for a human |
| `DST_ROLLOUT=1 make dst` | 1–7,000 | 7,000 | 0 | Stopped at a 15-minute wall-clock cap, not saturated; 221 behavior signatures, new per batch of 1,000: 105, 37, 17, 21, 15, 14, 12 (dry is under 10) |

Measured again on 2026-11-13 on the tree of #290 (8 threads, the machine
busy with a kind cluster): `DST_ROLLOUT=1 make dst` ran seeds 1–6,000 in a
15-minute cap, 202 behavior signatures, one failing trial:
`SecondAdmission` at seed 5093, which reproduces on the tree #290 started
from (#295).

Seed 5093 was a defect of the invariant, not of the pacer: an admission
from the queue beside an annotation's admission that had not started
within the start grace, which is the documented rule (invariant 1). With
the invariant modelling it, the same campaign on 2026-11-16 (8 threads,
15-minute cap) ran seeds 1–6,000 with 202 behavior signatures and no
failing trial. The mutation that makes an annotated admission never hold
the slot still fails seed 5093 with `SecondAdmission`; it is too rare a
schedule for the quick range to reach.

A rollout trial costs some 0.7 CPU-seconds, far more than a failover
trial: most of it is the fake API server's codec on writes and the group
reconciler, which is why the quick range is 64 seeds.

## Invariants

Per poll:
- **PromoteWhileObservedWritable** — never grant writability while another
  site is observed writable, unless it was fenced in the same cycle.
- **FenceAfterPromote** — fencing of other sites precedes the writable
  grant, for the sites that owed a fence: those possibly writable when the
  grant landed, judged on model truth the model captured at that instant
  (`GrantRecord`, `grants.go`), not reconstructed from the poll's events. A
  site is possibly writable when it was up with `read_only=0`, or an old
  pod of it still ran writable (`ghostPod`). A site with `read_only=1`
  takes no application write: application users hold neither `SUPER` nor
  `CONNECTION_ADMIN` (the gate's documented residual R1: mysqld boots
  `read_only=ON`, not `super_read_only=ON`), the rule TwoWritersAtGrant
  judges writers by too. So a site its own sidecar fenced in an earlier
  poll, and nobody unfenced since, owed nothing, and a later fence of it
  (old-primary recovery's defensive fence) is in order: that is what
  `GenerateTrial(619)` reported, a checker artefact; and so does a site
  that booted `read_only=1` (a replacement pod, a restarted or killed
  mysqld), whose `super_read_only` recovery adds after the grant (the
  saturation's seed 34506 of the #394 work, judged out of order until
  then). A fence sent before
  the grant counts whatever its outcome (the same poll retries a failed one
  after the grant), and a site an external writer made writable after the
  grant is not a fence the promotion owed. A grant the model has no record
  of owes every fence, as before.
- **TwoWritersAtGrant** — at every write grant that lands (a promotion, a
  re-assert, a fence clear: a `read_only=0` or `Promote` on a site that
  was not writable, by any actor), no other site is writable on model
  truth, and no old pod of any site (`ghostPod`, the granted site's own
  included) may still be writable (before its lease, as its relay renewals
  extended it, and the fence budget ran out). It judges truth, not what
  the operator observed: a site cut off from the operator that still takes
  writes counts. **The only exemption is the operator's labelled legacy
  path** (decision D5 of the #394 work): an emergency promotion past an old
  primary whose sidecar may predate the operator lease. The label is the
  operator's own documented WARN line, `emergency failover: promoting past
  an old primary whose sidecar may predate the operator lease` (with
  `oldPrimary`, `candidate`, `path`), which the trial's logger keeps
  (`legacyGrantTap`) and which labels the operator's grant on that
  candidate in the same poll (`labelLegacyGrants`). It exempts only the old
  primaries it names (and their old pods): another writer at the same
  grant is still two writers, and a line with no grant of the candidate in
  its poll is a violation of its own (**LegacyLabelWithoutGrant**). A
  process that dies between its grant and that line (`crashOperatorMid`)
  never logs it: while a legacy sidecar is possible every member the gate
  proves is proven on the legacy path, so the grant of a process that died
  in that poll is labelled from its `initiating failover` line, past its
  `oldPrimaries` (a live process must log the line itself). A writer of a
  role the operator never promotes (a reader, a disaster-recovery site) is
  not judged: the operator never grants it writes, so only an external
  write (`rogueWritable`, a writable boot) makes it writable, and such a
  site is never a suspect of the gate, by design (plans §4.1, scenario 58);
  the operator fences it as soon as it reads it writable, which
  PromoteWhileObservedWritable and DualWritableUnresolved judge. Nor is a
  site that an external `read_only=0` (`rogueWritable`, a human's `SUPER`
  write) lifted after the operator published its demotion, with no grant
  of the operator's on it since (`overriddenDemotion`). Both are read from
  the grant's own record and ordered by event sequence: the lift must have
  begun the writer's writable period before the grant, and the last
  demotion published before the grant must precede the lift, so a write
  later in the grant's own poll, or one on a site that was writable
  already, excuses nothing. A human lift of a
  demoted old primary overrides the operator, its sidecar takes the
  `SUPER` write for a lift and re-arms its lease (by design), and nothing
  bounds it; the gate's tolerance for a pod still writable inside its
  fence budget and slack can meet it (the final saturation's seeds 165876
  and 294556 of the #394 work). This is the boundary of the gate's residual
  R1 (application users hold no `SUPER`). An external write before the
  demotion is still judged: the site is a suspect, and its writable
  observation reopens its proof. Nor, exactly, is a writer that an
  external write opened (`rogueWritable`, or a pod that booted writable)
  and that the granting operator process never heard answer writable
  before it issued the grant, and never demoted at or after that write's
  poll (`unseenExternalWriter`): the same residual, met before the grant.
  It covers a site opened after the operator's last look at it, at a
  yield inside the grant's own sequence or while it was cut off from the
  operator and from every peer that could relay it; no check the operator
  can make before its grant sees such a writer. The model keeps what the
  operator process heard for this (`Cluster.writableEvidence`): an
  operator actor's SQL read of a site that answered `read_only=0`, and
  every sidecar report the operator recorded that names a site, or a
  peer, writable. The grant record carries what it had heard when the
  statement was issued (a slow statement yields between its issue and its
  apply) and what began each writer's writable period
  (`GrantRecord.Evidence`, `External`); a restart forgets the evidence
  once the old process's cleanup has run (`ForgetOperatorEvidence`). With
  evidence after the external write the grant is judged: the operator
  granted beside a writer it knew of (the wider planned sweep's finding,
  under Open findings). Old pods (`ghostPod`) are never exempt. The
  simulated sidecar never clears a fence, so the safety net's clear is not
  modelled. A violation names the shape it was found in
  (`(shape legacyPossible)`: a trial run with `LegacyPossible`, whose
  unlabelled grants are judged like any other; `(shape restartNoHistory)`:
  a manager started by a restart or a replacement with no history, the
  fixed #394 item 1), which the sweep's fingerprint keeps apart.
- **DualWritableUnresolved** — a dual-writable state that is fully
  operator-observable, with a resolution policy available (failover history
  or split-brain priorities), must be fenced within a grace window.
- **RepointDivergent** (model-level) — `CHANGE REPLICATION SOURCE` must never
  point a site at a source missing that site's transactions.
- **PromotedWithoutOwnTransactions** (model-level) — an operator actor never
  makes a site writable while a site the operator can read holds
  transactions the site issued itself and lost; a stream a clone into the
  site superseded is not judged (see above).
- **GhostPodPromoted** — while a `ghostPod`'s old pod may still be
  writable (before its operator lease, renewed last when the ghost started
  or, in the RelayRenewed variant, by the latest peer view that named its
  site active without demoting it, plus the sidecar's request timeout and
  fence budget, have run out), no other pod is granted writes, neither on
  another site nor the ghost's own replacement. A fence
  gate that took the replacement pod's fence for the site's would grant at
  once. Every grant is judged: the exemption of an operator process that
  restarted with no failover history is gone, because such a process now
  gates the lost primary too (issue #394 item 1, the suspect set and
  `status.fenceGate.lastPrimary`).

At end of trial (post-heal, post-settle):
- **EndSplitBrain / WedgedNoPrimary / NonConvergence** — the cluster
  converges to exactly one writable primary with healthy, caught-up replicas,
  unless the end state is an explicitly reported blocked condition
  (`RecoveryBlocked` divergence, source-convergence `Blocked`) or a
  documented needs-human state. `checkWedge` judges a no-writable end
  against the re-assert's authority: the last failover target, or with no
  failover history the last primary the running manager observed or
  restored (`status.fenceGate.lastPrimary`, `LastPrimaryForSim`), except
  that a source a planned run named for the re-assert, which answers as
  another server than the one the run's fence names (its pod was
  replaced), is the documented manual state: the re-assert never lifts it
  (F2; `ReassertBindingForSim`). Otherwise a
  self-fenced lone primary with no history is a wedge now (issue #391,
  fixed; class `WedgedNoPrimary(noHistory)`). A group whose operator
  knows no primary needs a human. Planned seed 78 also requires a human.
  The operator restarted, then the harness replaced a peer that the
  operator listed before the deadline but could never reach. With only legacy sidecars
  there is no lease witness, and a read of the replacement cannot prove the
  old pod safe. The checker requires an actual replacement after restart,
  the specific outstanding pre-deadline pod and a post-deadline read-only
  result on its replacement (`LegacyPeerWaitForSim`). The component test
  `TestDSTRegression_LegacyPeerReplacedDuringRestart` verifies the hold
  and recovery after an API confirmation. The re-assert lifts a pod only
  when it is the last primary's own pod (`samePod`) or no unheard pod of
  the site can still hold a lease (`ghostFree`); while a legacy sidecar is
  possible only `samePod`, so a trial run with `LegacyPossible` whose
  target's pod was replaced since is the documented legacy-window state
  (D5), not a wedge. A pod of the target other than its current one keeps
  the re-assert waiting until it is out of the gate's window (or proves its
  fence), and a restarted operator until its gate's coverage bounds the
  unheard pods: a trial that ends within that window plus a lease bound of
  the last such pod's activity (`podActivity`: a replacement, a ghost's
  relays, a terminating pod's reports, an accepted answer that named the
  site without its pod) or of the last restart is not judged
  (`reassertPodWindowOver`). Such an answer counts only while a promotion
  the operator recorded names the site and no poll has read its pod, at
  most `pendingPromotionTTL` after the record; any other is
  **UnaddressedAnswer** (zero tolerance) and excuses nothing. A candidate
  the operator holds for an administrator's reclone
  (`AttemptAwaitsRecloneForSim`) is excused from **NonConvergence** only
  when the harness's truth agrees (`attemptDivergedInTruth`): a prepared
  marker names it under its current `server_uuid` with a known
  watermark, an `OpRegressSite` rolled its data back after that marker
  was sent, and its executed set does not contain the watermark.
  **StatusClaimMismatch** and
  **DNSStale** give a primary granted in the trial's last
  `claimSettlePolls` (3) polls the next poll's status write and DNS flip.
  **NonConvergence** gives the peers of a
  primary granted late `convergeSettlePolls` (45) after the grant: a gate
  that waits for a restarted witness's attestations can hold a re-assert
  or a failover well into the settle window, and the old primary's
  recovery (a reclone, its 30s stabilization window) follows it.
- **SilentDataLoss** — every application-acked transaction is on the final
  primary, or covered by a reported divergence, or held only by sites that
  never came back (inherent async-DR RPO). Anything else is data loss the
  operator failed to surface.
- **CooldownViolated** — successive promotions respect the anti-flap
  cooldown. Promoting the last failover's target again is excused, as
  production allows it (`repromotionAt`): at least 10 seconds later, and at
  most twice in a row between operator restarts.
- **StatusClaimMismatch / DNSStale** — the CR's `activeSite` claim and the
  DNS record match ground truth once settled.

At every operator restart:
- **AntiFlapStateLost** — a restarted process must rehydrate an anti-flap
  record at least as new as the last promotion the harness observed, unless
  both durable paths were unavailable to preserve it: the out-of-band store
  had an unhealed rejection, and the status path never landed a
  post-promotion copy either. The operator writes the out-of-band record at
  promotion time and retries it every poll, so a healthy store means a
  current record; and a status write the promoting process landed without
  the record is the operator dropping it, not the path failing. Only a
  snapshot taken after the record was made counts: a status write already
  in flight when an ordered update records its handoff commits without it.
  The record is judged at its own precision, whole seconds (RFC 3339 in
  status and in the annotation): one that names the promotion's second is
  the promotion's, although the trial clock stood at a fraction of it (a
  fence release's retry sleeps 200ms on it).
  A planned run's Publishing record that commits after a later promotion
  does not move the harness's target back, as it does not move the
  operator's.

## Pod faults (#389)

Fence protocol 3 binds the evidence the emergency failover's fence gate
trusts to a pod: each sidecar names its pod, echoes the demotion's token
with a fence it confirmed after learning it, and reports its pod's
termination once mysqld is gone. The gate proves the old primary's fence
only when every pod of the site heard of in the lease window proves its
own with evidence observed after the demotion (a termination counts only
when reported, and acknowledged, while the demotion stands). The pod
faults (`pod_faults.go`) drive that evidence against the real gate:

- **`terminatePod site bootFenced`** deletes the site's pod. Its sidecar,
  while it reaches the operator, reports mysqld absent, terminating, under
  its pod's name: every poll until the operator acknowledges it or the
  30-poll linger cap passes if the site was writable, for 5 polls
  otherwise. Every request lists a pod that shuts down, and a ghost, as
  ending (`AuxRequest.Listed`), as the operator's informer does. The site is
  down until
  **`bootReplacementPod`** boots the replacement under the next pod name.
  The real sidecar sends these requests from its termination linger, which
  needs a mysqld process check the model does not have, so the harness
  sends them in its place. In one trial in five, on the first site three
  times in four, with the replacement 1–15 polls later.
- **`ghostPod site n bootFenced`** replaces the site's pod while the old one
  keeps running, writable, on a node cut off from the operator for `n`
  polls: the operator hears of it only through the peers' relays (the
  harness adds a report of the old pod to every other site's
  `/active-site` request: writable until its lease and fence budget ran
  out, fenced after, when its own sidecar fenced it), and the
  replacement's sidecar (also sent by the harness) learns the demotion's
  token and reports the fence with it. The site's MySQL does not answer
  the operator meanwhile and boots as the replacement's when the ghost
  ends. Only on a writable primary, and not in the actor harnesses. In one
  trial in ten, on the first site, for 5–30 polls. Judged by
  **GhostPodPromoted** and **TwoWritersAtGrant** (above).
- **`ghostBoot site bootFenced`** (half of the ghosts) boots the replacement
  while the ghost still runs, so the operator reads the site again, on
  another pod, and could promote or re-assert it beside the old one (issues
  #415 and #416). **GhostPodPromoted** and **TwoWritersAtGrant** count the
  old pod as a writer for a grant to its own site too.
- **`ghostPod site n bootFenced k`** (`k > 0`, half of the ghosts) is the
  **RelayRenewed** variant (issue #394 item 6). First an asymmetric phase
  of `k` polls: the site's sidecar cannot reach the operator while the
  operator still reads the site's MySQL writable, so the real sidecar
  keeps its lease through a peer's relayed view naming its site active,
  addressed to its pod (`ActivePod`). Then the pod is replaced and the old
  pod runs on as the ghost for `n` polls. The peers' pings of the site now
  reach the replacement and relay it, never the old pod: the operator
  heard the old pod only over SQL and through relays before the
  replacement. The old pod's lease keeps extending to the observation time
  of every peer view it can fetch that names its site active, addressed to
  its pod or to no pod, without demoting it (the sidecar's relay renewal,
  `ghostRelayRenewalLocked`), taken at the most it can extend to: the
  ghost is assumed not to learn the demotion. A phase that ends with the
  site no longer writable ends the fault (`sidecarOperatorCut` and
  `sidecarOperatorHeal` events).

`TestGhostPod_ReplacementFenceDoesNotPromote` fails at once when the gate
proves the site from the replacement's fence (checked by disabling the pod
proof), `TestGhostPod_RelayRenewedOldPodWaitsForItsLease` and
`TestGhostPod_RestartWithoutHistoryWaitsForTheOldPod` pin the variant and
the restarted process with no history, and
`TestPodFaults_SweepReachesTheGate` pins that the generated pod faults run
clean and reach the gate's wake.

## Session and lift faults (#394 fix round 1)

Two faults drive the evidence paths the review of the fence gate found
broken, against the real operator and the real sidecar:

- **`breakPinnedSession site n`** (`session_faults.go`) breaks the
  connection of a pinned session to the site: the `n`th statement sent on
  any pinned session to it, counted from the op, finds its connection broken
  (`invalid connection`), and that session is dead afterwards. The server
  is untouched, and a new pin reaches it. In production a read cancelled at
  its timeout closes the connection, and a sidecar's fence eviction used to
  kill the operator's sessions (V2). The emergency catch-up must re-pin the
  fenced old primary and prove it is the same server, still fenced with the
  fenced set, rather than count it lost after `OldPrimaryLossWindow` and
  promote without its transactions; every other pinned path (the fence's
  read-back, the planned failover, the handoff, the re-assert, the release)
  ends its step on it as on any transport failure (K079). Generated from a
  stream of its own (`sessionFaults`): in one trial in four, on the first
  site three times in four, breaking its 1st to 10th pinned statement
  (`TestGenerateTrial_SessionFaultsOnlyAdd` pins that it only adds ops).
  `TestSessionBreak_EmergencyCatchUpRepinsTheFencedOldPrimary` is a hand
  trial (`GenerateTrial(8)`'s schedule, written out) whose break lands on
  the catch-up's first read: it asserts the re-pin, the catch-up and no
  `stopped answering during catch-up`.
- **`staleAnswerAtLift site`** (`lift_recheck.go`, hand trials only) models
  a sidecar request the operator answers just before it withdraws the
  site's demotion and lifts its fence, and whose answer the sidecar reads
  after the lift: at the operator's next promotion-claimed yield for the
  site (a re-assert or a promotion of it, before the withdrawal) the harness
  has the operator answer the site's sidecar as of its last request, and
  hands that answer to its next request. The plain harness installs the
  manager's yield hook only in trials that schedule it, so no other trial
  changes. `TestLiftRecheck_OperatorLiftAfterWithdrawalNotRefenced` pins
  the sidecar's recheck after a lift (V6: the sidecar asks again and does
  not fence; before the fix it fenced on the stale membership and the
  re-assert waited its cooldown), and
  `TestLiftRecheck_HumanLiftWhileDemotedStillFences` the control (a human
  lift while the operator still demotes the site is fenced at once, after
  the recheck asked). Both assert the recheck's second request through
  `TrialResult.ActiveSiteRequests`.

The first saturation campaign with `breakPinnedSession` found one operator
defect, under two fingerprints (`GenerateTrial` seeds 17561, 47322 and
61110: `AntiFlapStateLost`; 38152: `WedgedNoPrimary`): the break hit the
emergency promotion's confirmation read after the candidate had
acknowledged both clears. The operator logged
`promotion succeeded but writable confirmation failed; DNS not flipped` and
recorded nothing, so the candidate served while the failover record still
named the old primary: a restart rehydrated the old record, and once the
new primary was lost too the re-assert chose the stale target and refused.
**Fixed in the operator**: a promotion whose clears the server acknowledged
is recorded although its confirmation read failed
(`PromotionUnconfirmedError.ClearsAcknowledged`, `recorded=true` on the
log line); a read that answers read-only or another pod still records
nothing and retries. Pinned by
`TestDSTRegression_UnconfirmedPromotionWhoseClearsLandedIsRecorded` in
`test/component`. A regression now.

The same campaign, after that fix, found one trial in 379,000
(`GenerateTrial(355565)`, `TwoWritersAtGrant`) whose minimal repro does
not need the new fault and fails on the commit before this round too: the
group sat in `NoPrimary` (a human fenced the primary), its DR site went
unreachable, and in the poll that decided the failover to alpha a human
made beta writable. The poll read beta writable once, the debounce kept it
`ReadOnly`, so it was no old primary, and alpha was granted writes beside
it. **Fixed in the operator**: an emergency promotion waits while another
site that was classified read-only has answered writable, until the
debounce classifies it (`unconfirmedWritableSite`), as at an operator
start. Making that site an old primary was tried first and rejected: the
next campaign found `GenerateTrial(82483)` (`TwoWritersAtGrant`, four
trials), where the failover fenced it, the catch-up refused because the
candidate lacked its write, and the refusal gave it its writes back next to
an old primary cut off from the operator and still writable. Pinned by
`TestDSTRegression_PromotionWaitsForASiteThatAnsweredWritable` in
`test/component`. A regression now.

The sim's operator endpoint answers through `AnswerActiveSite`: a manager
that was stopped, retired or replaced answers `503` and records nothing,
as the runner's handler does (V11), and a lingering pod's termination
report or a ghost's report sent to it counts for nothing.

## Emergency promotion attempt marker

`emergency_attempt.go` gives every manager the harness builds a
`simAttemptStore` (`SetAttemptStore` with a holder of
`sim-operator/<start>`, then `RestoreAttempts`). The store lives on the
trial runner, so markers survive a restart or a leader change. It keeps
the annotation and ConfigMap copies apart, so either can be denied alone.
It fails every call while the operator is dead and writes inline
(`SynchronousAttemptWrites`). Each pinned session has a connection ID.
The candidate's boot time follows its incarnation, so the resolution's
identify, list and kill steps run against the model.

Three faults come from a stream of their own (`attemptFaults`;
`TestGenerateTrial_AttemptFaultsOnlyAdd` pins that the stream only adds
ops, and `scheduleGolden` moved with it):

- **`denyAttemptStore K N`** rejects writes to the annotation (K=0), the
  ConfigMap (1) or both (2) for N polls, never past `HealAt`. Reads still
  work.
- **`loseClearAnswer site K N`** arms the next emergency promotion's
  clears. K=0 applies `super_read_only=0` and loses its answer. K=1
  applies `read_only=0` and loses its answer. K=2 lets both land and
  breaks the confirmation read. With K<2 and N>0 the operator process dies
  right after the lost answer, and a new process starts N-1 polls later.
- **`holdClear site K N`** holds the clear on the server: the operator
  gets a broken connection, and the statement applies at the start of
  poll f+1+N unless the connection was killed or the server restarted
  first. Until then `ConnectionListed` lists it, and `KillConnection`
  drops it. An evaluated hold (`evaluated=true`) is a clear the server
  computed before its deadline: it still installs when released, and only
  ending its session first (or a restart) stops it. One evaluated hold in
  three stalls for 30 to 79 polls, past every lease bound, and its site
  loses something for `isolate` polls from the next one, until heal-all at
  the latest (`fault.siteIsolated`, `fault.siteIsolationEnded`): in a third
  of them the site is cut off whole, from the operator and every peer; in
  a third (`cut=sidecarOperator`) only its sidecar's path to the operator
  is cut; in a third (`cut=sidecarStopped`) its sidecar container is down
  while mysqld runs on, answers the operator and its resolution's `KILL`
  (which an evaluated clear outlives), and a new container starts when the
  cut ends. In half of each the cut is shorter than the stall, so the
  candidate or its sidecar is back while the clear is still pending
  The last two are the shape of a long stall
  on a candidate the operator reads whose sidecar cannot act. Such a trial
  runs its settle after the latest release (heal-all plus N), so its end
  state is judged with the clear released.

Three invariants, checked every poll:

- **`ClearWithoutDurableMarker`** (zero tolerance) fails when an emergency
  promotion's clear reaches the server while the store holds no prepared
  marker that names its candidate and connection.
- **`PromotionUnrecorded`** fails when a promotion clear made a site the
  only writable one, and for more than 3 polls neither a failover record
  (in memory, status or out-of-band) names it nor a prepared marker
  covers it.
- **`PromotionRecordedTwice`** fails when more than one distinct record
  event for the same landed grant names the site.

A fourth fault, **`wipeAttemptStore`** (hand trials only), removes every
marker from both stores. It models a human deleting the annotation and the
ConfigMap, or a restore from before the attempt.

The prepared marker is a third durable carrier of an emergency
promotion's cooldown, alongside status and the out-of-band record. The
next process resolves it as landed and records the promotion as of the
attempt. `checkRehydratedAntiFlap` therefore does not raise
`AntiFlapStateLost` while a durable prepared marker covers the current
target. `TestAttemptMarker_CarriesTheCooldownWhenBothRecordPathsAreDenied`
pins this behaviour, and `TestAntiFlapLostWhenEveryDurablePathIsDenied`
now wipes the marker so that it still reaches the inherent residue.

A grant whose clear's answer the operator never read (a lost answer, a
death after the clear, a held clear's release) is an "unread" grant
(`answerUnread`). The resolution decides its fate in a later poll, so the
harness treats it as follows:

- It counts for the anti-flap bookkeeping (`CooldownViolated`,
  `AntiFlapStateLost`) from the poll it lands in, as of its attempt,
  because production stamps the cooldown from an unresolved attempt's
  `attemptAt` (`armUnreadAttempts`). When the resolution logs `notLanded`,
  `notSent`, `superseded` or `stale` for the attempt (the trial's log tap
  keeps those lines once a trial has an unread grant), the grant is
  disarmed: the target it replaced is restored, and its poll leaves the
  promotions unless a later promotion came while it was unresolved, which
  is then judged against it. A landed attempt stays counted once.
- While a legacy sidecar is possible, `labelLegacyGrants` labels it from
  the poll's `initiating failover` line, as it labels the grant of a
  process that died (`pathAnswerUnread`).
- The resolution's legacy line comes in a later poll.
  `settleLateLegacyNotes` takes it for any candidate an emergency
  promotion sent clears to earlier. It labels the earlier grant when one
  of the attempt's clears made one. A candidate that became writable
  otherwise (it restarted writable: the resolution records it as landed) has
  no grant to label.

The hand trials in `emergency_attempt_test.go` pin each path: a lost
answer, a death after the clear, a partial clear (not landed, retried), a
held clear killed before it applies, both stores denied (the promotion is
held), and one store denied (the promotion goes ahead).

## Model fidelity notes

Faithful where correctness depends on it: `super_read_only=ON` forces
`read_only=ON` and `read_only=OFF` clears `super_read_only`; `RESET REPLICA
ALL` / `CHANGE REPLICATION SOURCE` require stopped threads (error 3081) and
purge relay logs; a replica whose GTID set exceeds its source breaks the IO
thread like error 1236; a receiver whose source is unreachable reports a
connect error in `LastIOError`; relay drain aborts only on an applier
(`LastSQLError`) error and applies local backlog even when the source is
unreachable or the receiver has errored; crashed sites keep durable state and can boot fenced
or writable (both happen in production); a receiver drops every event
that carries its own `server_id`, whatever `server_uuid` issued it; a site
can restart on an older data directory under the `server_uuid` it had; a
clone makes the recipient a copy of its donor under a new `server_uuid`
with no channel (see "A site that lost its own transactions" above).

Operator death is modeled as "the process stops interacting", not as a
panic: the fatal statement lands (or does not, per the op's `PreApply`), and
from then until the harness builds a replacement every operator-side call —
reads, mutations, DNS, status, the anti-flap store — fails or is dropped, so
the remainder of the dying `Poll` cannot change the model. Unwinding the
real stack would be no more faithful (the manager is discarded either way)
and would risk unwinding through one of `Poll`'s per-site goroutines. The
sidecars are unaffected: they are separate processes, and a dead operator is
exactly what their lease rule exists for.

Not modeled (excluded from trials, guarded by loud errors): the bootstrap
goroutine and CLONE INSTANCE as statements (the bootstrap controller is
real and production-shaped, but the model never produces an empty site so
no clone goroutine can start; a reclone the operator requests for a site
that lost its own transactions is applied as its effect in one step,
through `SetRecloneRunnerForSim`, so no clone fails, is killed part-way or
spans an operator restart; and a scripted reclone request is withdrawn
before its pre-reclone wait ends), an in-place restore and its reclone
queue (`status.restoreReclones` is always empty, so no site is ever left
out as a witness and no reclone is held by a restore), Dragonfly (the engine skips its Dragonfly phases with no Dragonfly ops; the
Dragonfly rows of the #235 table are controller unit tests), deployment
leases, and wall-clock `context.WithTimeout` expiry (timeouts are modeled as
injected call errors instead; the engine's pass bounds are wall time and
never fire in a trial). Planned failovers, real ordered updates (`UpdateController.ExecuteTargets`
and `FailoverController.ExecuteHandoff`), TM-internal promotion and
follower-mutation yields, manager replacement and status-write loss are
modeled in trials with the actors on, reaching rows 1–3 and 9 of the #235
interleaving table. An update actor keeps stepping on a manager retired by
a `managerAbsent` window, as the runner's retired manager's update worker
does. The topology manager's cross-site retry decisions (including planned
deferrals) are observed directly through `SetCrossSiteRetryObserverForSim`,
and claim releases record their caller identity on `ClaimReleaseNote` (K177).

The simulator only contains failure modes we teach it. When the playground or
production surfaces a new MySQL behavior, encode it here too — and keep the
playground E2E suite as the fidelity check for this model.

## Finding classes

A failing trial is reported under a fingerprint: the set of invariants it
violated, with a tag in parentheses where one invariant covers several
findings (`fingerprint` in `campaign.go`). Every fingerprint is one of
three things:

- **inherent**: the operator cannot do better, the limitation is
  documented, and `TestDST_PlannedQuick` allows it. There is one;
- **a regression**: a finding that was fixed, in the operator or in the
  monitor. Its fingerprint must not appear again, and the quick sweeps fail
  on it. A fixed operator finding is pinned as a component test in
  `test/component/dst_regression_test.go` (or beside it) by its shape,
  never by its seed: a seed's schedule changes whenever a fault or actor
  generator does (the data-directory regress added one op to a quarter of
  all schedules), so a seed quoted here would stop reproducing its
  finding, while the component test keeps doing so. A fixed monitor
  finding keeps a constructed history on which the rule still fires;
- **open**: a real finding nobody has fixed. It gets a fingerprint of its
  own, a row in the table under [Open findings](#open-findings), and is
  never added to the allowed set.

Anything else is new: triage it.

### Inherent

- **`CooldownViolated(restart+stateLost)`**: a restart between the two
  promotions that came up without the durable anti-flap record. That
  requires **both** durable paths (CR status and the out-of-band annotation
  store) to have been rejecting writes at once; nothing could then have
  carried the cooldown across the restart. With the actors on,
  `pfStatusDenied` deliberately puts restarts inside a status outage, so a
  trial whose fault stream also denies the out-of-band store lands here;
  `TestDST_PlannedQuick` allows exactly this fingerprint and nothing else
  (`plannedAllowedClasses` in `planned_test.go`). See
  `site/content/docs/3.get-started/1.known-limitations.md` → Operator
  availability.

`CooldownViolated` splits three ways so the inherent class cannot absorb a
regression, and only the third is expected:

| Fingerprint | Meaning | Verdict |
|---|---|---|
| `CooldownViolated` | no restart between the promotions | regression |
| `CooldownViolated(restart)` | a restart, but the record survived it | regression |
| `CooldownViolated(restart+stateLost)` | a restart with every durable path denied | inherent |

`CooldownViolated(restart)` was the expected class before the out-of-band
store existed. It is a regression now: the restarted process had the record
and promoted anyway.

### Fixed in the operator (regressions now)

- **`…(replacement)`: `CooldownViolated(replacement)`,
  `AntiFlapStateLost(replacement)`, `WedgedNoPrimary(replacement)`** (DST-1).
  An ordered update's handoff recorded on a manager that is then replaced,
  or that finishes on a retired manager, used to never reach its
  replacement. The record is now carried into the successor
  (`ManagerWiring.Predecessors`, `CarryRetiredFailoverRecord`, the runner's
  retired-record stash). The `(replacement)` tags stay so a regression
  reports where the record was lost;
  `CooldownViolated(restart+stateLost)` keeps precedence over the tag.
  `TestDSTPF_RetiredManagerHandoffReachesReplacement`.
- **`DualWritableUnresolved(confirmedClaim)`** (DST-4). A confirmed run's
  claim used to be held through a stalled Publishing write, blocking the
  manager's split-brain fence. The confirmed tail now releases the claim
  once the run's own record is durable.
  `TestDSTPF_ConfirmedRunReleasesBeforePublishing`.
- **`HoldWithoutDataAtRisk(writableTargetWithChannel)`**. The
  operator restarts in `Promoting`
  before `RESET REPLICA ALL`, and before the new process classifies the
  target an external `read_only=0` makes it writable. Writable with a
  channel and no memo used to be `Inconsistent(ForeignWritable)`: a hold.
  The run clears the target's flags only after `RESET REPLICA ALL` and the
  gate's no-channel read, so no process of the run made that target
  writable; the new process now ends `SourceLeftFenced{ForeignWritable}`
  without a hold, as the process with the memo does. Only the process
  whose memo says it sent a clear still holds. The new process cannot
  rule out that an earlier one cleared the flags and the channel came
  afterwards; the outcome is the same and safe in both readings, and its
  record says which of the two it knows.
  `TestDSTPF_WritableTargetWithChannelLeavesSourceFenced`.
- **`HoldWithoutDataAtRisk(replacedTargetSameProcess)`**.
  `super_read_only=OFF` is applied but answers with an error, then the
  target pod is replaced under a new `server_uuid` and reads read-only
  inside F. The process that sent the clear used to hold, where another
  process rolls back by the DST-3 ruling on the same evidence. Both now
  take the facade's one decision (`replacedTargetRollbackSafe`); without
  the ruling's evidence the hold stands and is counted
  (`ReplacedTargetHold`). `TestDSTPF_ReplacedTargetAfterALostClearRollsBack`.
- **`HoldWithoutDataAtRisk(regressedTarget)`**. The operator dies
  in `Promoting` after `RESET REPLICA ALL`; the target restarts on an older
  data directory under the same `server_uuid` and reads read-only, without
  a channel, short of F, with nothing outside it. A process without the
  memo used to hold: no writable site, with the source intact under the
  run's fence. An older copy of the intent's server is the same finding as
  a replaced pod (what a clear let onto the promoted copy is gone either
  way), so the same ruling decides it now, in the promotion attempt and in
  the re-proof (`replacedTargetWithinFence`). The re-proof used to roll
  back over any read-only target inside F, also over a replaced one with
  the ruling's evidence missing (a promotable peer that does not answer,
  the run's record durable); it now holds there, as the promotion attempt
  does. `TestDSTPF_RegressedTargetAfterAPossibleClearRollsBack`,
  `TestDSTPF_CrossProcessReplacedTargetRuling`.
- **`OutcomeDishonest(unreadablePeer)+SucceededBesideWritable(unreadablePeer)`**.
  The confirmation used to take every unreadable
  primary-candidate as a warning. It now does so only for a site the
  confirming process last read read-only at its gate or an earlier confirm
  probe; a site it last read writable (the run's `ManualRecoveryRequired`
  write did not commit, then the peer stopped answering) is still a
  writer, and a site it never read (a new process finds the target
  writable and cannot read the source) leaves the run `Promoting` until
  the site answers or the promotion deadline ends it `PromotedUnconfirmed`.
  `TestDSTPF_NoSuccessBesideAnUnreadWriter`.
- **`RepointDivergent` by the planned path**. The source restarts
  during a run on an older data directory under the same `server_uuid` and
  comes up writable; the run rolls back; the rollback's "source already
  writable" branch checked only the `server_uuid` and gave the target,
  which holds the transactions the source lost, a channel from that
  source. The rollback now compares the source with F and with what the
  other sites hold (`plannedSourceLost`, `plannedSourceTrustFor`): no path
  creates or starts the target's channel toward a source that answers
  short of either, and a writable source in that state ends the run
  `ManualRecoveryRequired{SourceUnfenced}` with the hold (a second history
  has begun; the monitor counts it, `SourceLostHold`). A read-only one is
  left fenced. `TestDSTPF_RollbackHoldsOverASourceThatLostTransactions`.
- **`PromotedWithoutOwnTransactions` by the planned path**. The source
  restarts on an older data directory before the run's fence is read, so
  F is the short set; the target is cut off from the operator and the lag
  wait times out. The rollback compared the source with F and with the
  target only, and unfenced it although a disaster-recovery site that
  answered held the transactions it had issued and lost. The rollback now
  reads every other site that answers, by the picker's rules: the target
  and the other sites are witnesses (live `server_uuid`s only, never a
  site queued for a post-restore reclone), F counts whole.
  `TestDSTPF_RollbackLeavesASourceFencedThatLostWhatAnotherSiteHolds`,
  `TestRollback_ComparesTheSourceWithEverySiteThatAnswers`.
- **`FencedSourceNeverHealed`**. The fence lands, its `Draining`
  record never commits, the source is cut off, the operator restarts and
  the run ends `SourceLeftFenced{SourceLost}` with only the fence intent
  durable. The process that ended the run had neither the fence memo nor
  an `Applied` record, so it did not name the source for the re-assert,
  and with no other candidate up nothing ever lifted the fence: no
  writable site, no hold, no warning. A restarted manager already named
  the source from that record; the live engine now does too, by §4.3's
  rule (the durable intent names the server), and the name is bound to
  that server: the re-assert lifts a fence only while the source answers
  under the intent's `server_uuid`, and, like every re-assert, only when
  no peer holds transactions the source issued and lacks
  (`TestReassert_PlannedNamedSourceAndOwnTransactions`).
  `TestDSTPF_FenceKnownOnlyByItsIntentIsHealed`.
- **`WedgedNoPrimary` over a standing own-loss report**. See "What the
  sweeps found in the operator" in the own-loss section above: a recorded
  primary that is complete again was refused for a report nothing compared
  again. `TestTrial_RestoredOwnLossReportDoesNotWedgeACompletePrimary`,
  `TestOwnLoss_ReassertComparesAStandingReportAgain`.
- **`PromotedWithoutOwnTransactions` after lost evidence**, two
  histories, both in the same section: a witness report that did not
  survive a manager replacement or an operator restart while its witness
  was silent, and a failed clone whose marker hid a site from the
  cross-check. `TestTrial_WitnessReportSurvivesASilentWitness`,
  `TestTrial_FailedCloneDoesNotHideAWitnessReport` (constructed trials in
  this package: the histories need the simulation's faults), and the
  controller tests they name.
- **`OutcomeDishonest` at a rollback deadline**: `SourceLeftFenced` with
  "source left fenced" over a source an earlier operator process had
  unfenced and the ending process could not read. It ends
  `SourceLeftFenced{SourceLost}` now.
  `TestDSTPF_RollbackThatCannotReachTheSourceDoesNotCallItFenced`.

The findings of the plain (actors-off) sweeps are pinned in the same file
(`TestSplitBrainFence_*`, `TestRecovery_*`, `TestFreshDeploy_*`,
`TestAntiFlapRecordSurvivesStatusOutage`) and, for the own-loss model, in
`test/component/own_transactions_lost_test.go`; `TestSweep_OwnLossSeedsStayClean`
names them.

`TestFixedFindings_AreClassesOfTheirOwn` keeps the tagged fingerprints
firing on the histories they name.

### Fixed in the monitor (regressions now)

Each of these judged an honest record against something the run could not
have read. The rules were narrowed, not removed:
`TestOutcomeFindings_AreClassesOfTheirOwn` and the tests it names keep each
firing, under its fingerprint, on the history it was written for.

- **`OutcomeDishonest(targetLacksFencedSet)`**. The run confirms over a
  target that holds F; before the terminal record lands the target loses
  part of F (its pod is replaced, or since the data-directory regress it
  simply restarts, on an older directory: the fault may hit the new
  primary one poll after the confirmation). The monitor compared F with
  the target at the terminal record. `Succeeded` is now judged against the
  target at the confirm probe, like the rest of that outcome. A run that
  confirms over a target short of F still fires. The fault itself is
  legitimate and stays: `regressSite`, like `replacePod`'s regress, never
  rolls back a transaction no other site holds, so no acknowledged write
  is lost for good, and a primary that comes back on an older volume while
  its old source still holds the tail is a state the operator must cope
  with after the run.
- **`OutcomeDishonest(rolledBackAfterClear)`**. Both clears reach the
  target; before a transaction commits it is fenced again; a new process
  finds the same server read-only with exactly F and rolls back by the
  re-proof's rule. The monitor counted every `read_only=OFF` that reached
  the target's current server against `RolledBack`. It now judges by GTIDs
  and state, at the moment the rollback was decided (the `RollingBack`
  record): a target still writable by the run's clear, or holding a
  transaction outside F, fires; so does one whose pod is replaced after
  the decision, which the earlier rule (judged at the terminal record)
  let through.
- **`OutcomeDishonest(rolledBackFencedSource)`**, two histories.
  (1) The fence is never sent; the pass that ends the run from `Fencing`
  reads the source writable beside another writer (`RolledBack`: authority
  moved before the fence was sent), and the source's sidecar fences it
  before the record commits. The monitor now accepts a source the deciding
  pass read writable at its peer probe, as it already did for a rollback.
  The related misleading record, a run that ends `SourceLeftFenced` over a
  source it never fenced or never proved fenced, was the operator's to
  make exact: the outcome stays (it is the conservative one), and the
  terminal message now says what the run knows of its fence
  (`sourceLeftClause`).
  (2) The fence is never sent; the source restarts and comes back
  read-only, or its sidecar fences it; status writes fail for two minutes
  and the run is ended in memory, with no MySQL access:
  `RolledBack{StatusStalled}`, "status writes stalled before the fence was
  sent; the source is untouched". That is what the process that granted
  the claim knows, and what the planned-failover page documents for a
  stall before the fence. The monitor judges that record by what it says:
  no fence of the run landed on the source (`StalledBeforeFence`).
  In both, a `RolledBack` over a source no pass read writable still
  fires, and so does a stalled one after the run's own fence landed.

### Open findings

None open. When a sweep finds one that needs a decision rather than a
fix, it goes here, with the seed it was found under, its history and the
verdict, under a fingerprint of its own, and it stays out of
`plannedAllowedClasses`. The findings of the #394/#391 work, and those a
campaign on origin/main reported during it, were opened here and are
closed now (seeds as of their finding and on the tree they were found on;
they move with the generators):

| Fingerprint | Found | History | Verdict |
|---|---|---|---|
| `FenceAfterPromote` | `GenerateTrial(619)` (issue #389 work, 2026-12-14; outside the quick sweep) | alpha cut off from the operator at p13, a `silentWitness` on beta with an operator restart at p34, heal at p39: the restarted process promotes gamma and fences alpha in the same poll after the grant. Reproduces on the base commit 5fb36bb7 with the pod faults removed, so it predates them. | **Fixed (checker artefact, issue #394 item 5).** alpha's sidecar had fenced it at p16 and nobody unfenced it, so it was `super_read_only` when gamma was granted and owed no fence before the grant; the fences after it are old-primary recovery's. `FenceAfterPromote` now judges truth at the grant. Pinned by `TestSeed619_SecondFailoverOverSelfFencedSite` (the trial without the restart) and `TestCheckPoll_FenceAfterPromote` here, and by `TestDSTRegression_Seed619SecondFailoverOverSelfFencedRecoveringSite` in `test/component`. A regression now. The 2026-12-15 campaign on origin/main 7092af85 found it again there (main has neither fix; its `GenerateTrial(619)` adds a `ghostPod` of alpha at p21): that trial, op for op, is clean on this branch. |
| `TwoWritersAtGrant(restartNoHistory)` | the new check (issue #394 item 1, 2026-12-14); `TestDST_Quick` seeds 25 and 211, `TestDST_PlannedQuick` seeds 11, 25, 38 and 117 | A manager started by an operator restart or a manager replacement with no failover history to restore knew no old primary, so it skipped the fence gate and promoted while the old primary, cut off from it, was still writable (seed 211: the old pod of a `ghostPod`, which `GhostPodPromoted` exempted then). | **Fixed in the operator** (the suspect set, `possibleOldPrimaries`, with `status.fenceGate.lastPrimary` restored on start). `TestRestartWithNoHistory_NoGrantBeforeTheOldPrimaryIsFenced` runs unconditionally, `TestGhostPod_RestartWithoutHistoryWaitsForTheOldPod` covers both ghost variants, and the `GhostPodPromoted` restart exemption is gone. Pinned by `TestFenceGate_RestartWithNoHistoryGatesTheLostPrimary` (controller) and `TestFenceGate_OperatorRestartMidGateKeepsTheOldPrimary` (`test/component`). A regression now. |
| `TwoWritersAtGrant` (no shape) | the new check, 2026-12-14; `TestDST_Quick` seeds 120 and 176, `TestDST_PlannedQuick` seed 255 | A promotable site writable on truth that the operator did not observe writable (cut off from it, seed 120; made writable by an external write while cut off, seed 255; or booted writable in the poll of the grant, seed 176) was not an old primary to the gate, so nothing waited for its fence. | **Fixed in the operator**: every promotable `Unreachable` or `Unknown` site is a suspect, demoted and proven with the others (`TestPossibleOldPrimaries_StaleTargetAndUnrecordedWriter`). A regression now. |
| `TwoWritersAtGrant(noGate)` | the new check, 2026-12-14; `TestDST_Quick` 9 of 400 (first seed 23), `TestDST_PlannedQuick` 5 of 300 | Trials whose sidecars run lease-only (`topologyAware=false`) configured no `SidecarFence`, so the operator ran without the fence gate, which production never does. | **Closed (model).** Such trials run the gate with `LegacyPossible` (their rule-4 sidecars are the ones without the operator lease, v1.10.0 and older), and the operator's legacy promotion line labels its grants (`labelLegacyGrants`): only the old primaries it names are exempt. Their unlabelled grants are judged as `(shape legacyPossible)`; none has been found. |
| `TwoWritersAtGrant` (candidate's own site) | the RelayRenewed ghost, 2026-12-14; `GenerateTrial(6648)` | A failover to beta waits for alpha's fence; alpha comes back on a replacement pod, fenced, with every transaction, and the picker prefers it. alpha is no suspect of its own failover, so the operator promoted the replacement at once while the old pod, last heard writable and keeping its lease through a peer's relayed view, could still take writes: two writers in one site. | **Fixed in the operator** (`candidatePodsWait`, before the decision and in the gate before and after the relay-log drain): no other pod of the candidate's site heard in the window may have a latest observation that is writable or an unresolved fence failure, and when the candidate is the last primary's site its pod must have been heard not writable, or `GhostFree` must hold (not applied while a legacy sidecar is possible). Pinned by `TestDSTRegression_CandidateSiteOtherPodWritableBlocksTheGrant` in `test/component` (it promoted at the first tick before the fix). A regression now. |
| `TwoWritersAtGrant` (a refused failover's release) | the #394 work's saturation, 2026-12-14; `GenerateTrial(70115)`, also 56119 and 88855 | An emergency failover fences two members that were both writable (the primary back from a partition, and a site whose pod booted writable and took a write) and is refused: the candidate never receives that write. The refusal gave every member writable before its writes back: both, the split brain the fences had ended. | **Fixed in the operator** (`refuseEmergencyFailover`, and the refusal of a member that answers writable and cannot be fenced): the writes go back to the first member in the catch-up precedence that was writable before, at most one; the others stay fenced, logged `emergency failover aborted; old primary left fenced: another old primary keeps its writes`. Pinned by `TestDSTRegression_RefusedFailoverRestoresOneWriter` in `test/component` (it restored both before the fix). A regression now. |
| `GhostPodPromoted` | a `make dst` campaign on origin/main 7092af85, 2026-12-15: `GenerateTrial(5195)` there | The operator restarts at p26 with no failover history; at p27 alpha's pod is replaced while the old pod keeps running writable, cut off from the operator (`ghostPod`, 26 polls), and the restarted manager never hears alpha answer. On main it knew no old primary (`previousPrimary` returned "") and promoted beta at p29 without the fence gate, inside the old pod's lease (to p49). | **Closed (model gap on main).** main's plain trials restarted without the production status restore (`restoreFailoverRecordFrom`), which sets the last active site from `status.activeSite`: alpha here. Replayed on main with that restore, the trial gates alpha (`oldPrimary=alpha`, waiting on pod `mysql-alpha-0`) and re-asserts it, with no violation. This branch's plain restart runs the production restore (`restoreView`), and the restarted manager also knows alpha from `status.fenceGate.lastPrimary` and as a promotable unreachable site: no other site is granted while the old pod may be writable, and alpha's fenced replacement is re-asserted at p51. Pinned by `TestMainCampaign_Seed5195RestartBeforeGhostPodGatesTheOldPod` (main's trial, op for op; it fails on main) and `TestPlainRestart_RestoresTheStatusAuthority` here, and by `TestDSTRegression_RestartBeforeThePrimaryIsLostGatesIt` in `test/component` (the production side: it promotes about 6s after the restart without those inputs). |
| `TrialStalled` (the harness hung) | the same campaign: `GeneratePlannedTrial(552)` and `(677)` on main, which hung the test binary | An operator restart stops the old process's ordered update; its goroutine unwinds on its own (552: a slow `CHANGE REPLICATION SOURCE` of old-primary recovery; 677: the handoff's abort releasing the source's fence) while the harness goroutine waits for it in `updateActor.shutdown`. A yield of that goroutine ran the yield scheduler on it, which stepped the update actor being stopped (552 from inside a planned-engine step it also ran), and `stepOnce` blocked sending on `resume`, which only that goroutine receives. | **Fixed in the harness** (`yieldScheduler.suspend` while a stopped goroutine is joined; a stopping update actor is never ready). A harness bug, not the operator's: both trials complete clean on main with the fix. Main's 552 still hung on this branch before it; 677's interleaving no longer reaches the stop here. The stall guard turns any future hang into a `TrialStalled` failure (552 without the fix: `TrialStalled @p042` after the 30s bound of its test). Pinned by `TestMainCampaign_PlannedRestartJoinsTheStoppedUpdate` (both trials, op for op, under a 30s bound), `TestYieldScheduler_SuspendedYieldStepsNothing` and `TestUpdateActor_StoppingIsNeverReady`. |
| `WedgedNoPrimary` with no history | excused until 2026-12-14 (`checkWedge`: "no failover history: all-read-only needs a human") | A lone primary that fenced itself (no peer attested for it during an operator outage) with no failover history was never re-asserted: the restarted operator found no authority on record (issue #391). | **Fixed in the operator** (`status.fenceGate.lastPrimary`, never cleared by NoPrimary, as the re-assert's last authority). `checkWedge` judges it now (`WedgedNoPrimary(noHistory)`); `TestSelfFencedLonePrimary_NoHistoryReasserted` here, `TestPrimaryReassert_LastPrimarySurvivesNoPrimaryStatus` in `test/component`. A regression now. |
| `TwoWritersAtGrant` (a release or lift beside a site the operator heard writable) | the wider planned sweep (`TestDST_PlannedQuick`, seeds 301–6300, on the tree after the harness hang fix, 2026-12-15): 38 of its 55 `TwoWritersAtGrant` trials (first seed 326). 36 were the ordered update's abort (`by upd`), one the planned rollback's unfence (1262), one the re-assert (5497) | Every writer was opened by an external `read_only=0` (`rogueWritable`), never by the operator. The grant released or lifted a fence the operator had set, beside it: the handoff's abort gave its source its writes back after the candidate turned writable, read writable by the abort itself (it read nothing) or relayed writable by the source's sidecar (326, where the manager that started the handoff had been replaced and the relay reached its successor); the planned rollback unfenced its source after its peer probe, with the peer's writable report heard at the unfence's own yield; the re-assert cleared `read_only` after its peer reads while a predecessor manager, still finishing a poll after a replacement, read the peer writable, an observation that landed on the predecessor's emptied gate. Main has the same release, rollback and lift with no such check and no `TwoWritersAtGrant` to see it, so the shape predates this work. | **Fixed in the operator** (`write_grant_evidence.go`): right before such a grant, no other site's latest observation within the gate's window may be writable (its tracker, its latest probe answer, a pod's report, relay or SQL read; a tie counts as writable), read on the manager that holds the gate now (`fenceHolder`). The handoff's abort also reads the candidate itself; held, the source stays fenced and held (`maintenance handoff: source left fenced: another site answers writable`), the emergency abort likewise (`emergency failover: old primary left fenced: another site answers writable`), the planned rollback ends `SourceLeftFenced` (`planned failover: rollback leaves the source fenced: another site answers writable`), and the re-assert defers, putting `super_read_only` back after a mid-lift deferral (`primary re-assert deferred: another site answers writable`). A replaced manager's SQL reads reach its heir's gate (`observeSQL`). Pinned by `TestDSTRegression_HandoffAbortLeavesSourceFencedBesideAWritableCandidate`, `…OnARelayedWritableCandidate` and `TestDSTRegression_ReassertDeferredWhenAPeerAnswersWritableMidLift` in `test/component`, by `TestObserveSQL_RetiredManagerReachesTheHeir` and `TestPF_RollbackLeavesTheSourceFencedBesideAReportedWriter` in `internal/controller`, and by `TestWideSweepTrials` (326, 5497). A regression now. |
| `TwoWritersAtGrant` (an external writer the operator never heard) | the same sweep: the other 17 (first seed 339; 8 by the planned run, 8 by the topology manager, one by the update) | A rogue `read_only=0` at a yield inside the grant's own sequence (between a re-assert's two clears, between a planned run's gate probe and its clear), or on a site cut off from the operator and from every peer that could relay it, with nothing the operator heard of the site in between. | **Closed (checker, the residual R1)**: `unseenExternalWriter` exempts exactly a writer an external write opened that the granting process never heard answer writable before it issued the grant and never demoted since (see TwoWritersAtGrant above). `TestCheckGrant_UnseenExternalWriter`, `TestGrantRecord_ExternalStartAndEvidence`, `TestWideSweepTrials` (1182). |
| `RepointDivergent` | the same sweep: 14 trials (first seed 627) | A handoff resets its candidate's channel; its source then restarts on an older data directory (`regressSite`) or its pod is replaced onto one (`replacePod`), so the re-proof of its fence before the grant fails (9 trials) or the promotion fails, and the abort re-created the candidate's channel toward the source's address, which now lacked transactions the candidate held. Main restores the channel the same way, without the re-proof that makes the abort reachable here. (The violation's text also counted the wrong direction: "lacks 0 of its transactions".) | **Fixed in the operator**: the abort re-creates the channel only toward a source that holds every transaction the candidate holds, read right before (`sourceHoldsCandidate`); otherwise the candidate is left without one, for recovery (the existing WARN `maintenance handoff: failed to restore candidate replication channel after abort`). Pinned by `TestDSTRegression_HandoffAbortDoesNotRepointTheCandidateAtARegressedSource` in `test/component` and `TestWideSweepTrials` (627); the count by `TestRepointDivergent_CountsWhatTheSourceLacks`. A regression now. |
| `WedgedNoPrimary(noHistory)` (a stale planned naming) | the same sweep: 3 trials (929, 3714, 4394) | A planned run ends `SourceLeftFenced{ForeignWritable}` after an external write opened a third site, which the topology manager took as the group's primary and repointed the source to. The run named its source for the re-assert all the same, at its end and at every manager start from its terminal record, and took the re-assert's authority back from the observed primary: once that primary was lost and came back fenced, the re-assert targeted the source, which lacked its writes (refused, "peer has transactions the target lacks"), or, with a legacy sidecar, whose pod was not the last primary's. Main names the source the same way; its `checkWedge` excused every no-history wedge. | **Fixed in the operator** (`plannedNamingSupersededLocked`): a run does not name its source over a primary the operator observed after the run started that is neither the run's source nor its target (`lastPrimaryAt`, restored from `status.fenceGate.lastPrimary.observedAt`; INFO `planned failover: fenced source not named for re-assert: the operator observed another primary since the run started`). Pinned by `TestPF_SourceLeftFencedNotNamedOverALaterObservedPrimary` and `TestPF_NameFencedSourceRefusedOverALaterObservedPrimary` in `internal/controller`, and `TestWideSweepTrials` (3714). A regression now. |
| `WedgedNoPrimary(noHistory)` (a replaced named source) | the same sweep: seed 5828 | A planned run leaves its source fenced through a long manager absence, during which the source's pod is replaced (a new `server_uuid`). The re-assert refuses a named source that answers as another server (F2, plans §4.5.3), and the group ends with no writable site. | **Closed (checker)**: the documented manual state ("A named source that came back as another server (a replaced pod) behind a fence", the planned-failover docs; doctor playbook 37); `checkWedge` excuses exactly it (`ReassertBindingForSim`). `TestCheckWedge_PlannedBindingToAReplacedServer`, `TestWideSweepTrials` (5828). |
| `UnconfirmedBlocksEmergency` | the same sweep: 3 trials (1533, 2200, 6262) | The unconfirmed target, cut off from the operator, cannot report its fence itself, so the gate proves it by its lease or a witness's coverage (a 30s lease in 6262; the labelled legacy deadline after a 30s lease in 2200; in 1533 the source, the only witness, was cut off from the operator two polls before the window, which moves the witness's bound). The invariant's fixed 15-poll grace predates that gate. | **Closed (checker)**: the grace adds the gate's bound for an old primary it cannot hear (`fenceGateGracePolls`). `TestPlannedInvariant_UnconfirmedBlocksEmergency_GateBound`. |
| `AntiFlapStateLost` | the same sweep: seed 482 | The restart rehydrated a record at 00:00:36 for a promotion the harness stamped at 00:00:36.4: the record keeps whole seconds, and the trial clock stood at a fraction (a fence release's 200ms retry sleeps on it, new in this work). | **Closed (checker)**: the record is judged at its own precision. `TestAntiFlapStateLost_RecordPrecision`. |

### Sweeps

`TestDST_PlannedQuick`'s 300 seeds and `TestDST_Quick`'s 400 run in
`make test`. Wider ranges are run by hand, one range per process
(`DST_PLANNED_START`, `DST_PLANNED_TRIALS`, `DST_QUICK_TRIALS`).

Measured on 2026-11-11, on the tree that introduced this section (every
later change to the fault or actor generators, the model or the failover
code makes these numbers history):

| Sweep | Seeds | Trials | Failing | By fingerprint |
|---|---|---|---|---|
| `TestDST_PlannedQuick` | 1–336,000 | 336,000 | 61 | `CooldownViolated(restart+stateLost)` 61 |
| `TestDST_PlannedQuick` | 336,001–440,000 | 104,000 | 18 | `CooldownViolated(restart+stateLost)` 18 |
| `TestDST_Quick` | 1–20,000 | 20,000 | 0 | |
| `make dst` (8 threads) | 1–413,000 | 413,000 | 2 | `CooldownViolated(restart+stateLost)` 2. Stopped at the 30-minute wall-clock cap, not saturated; 17,724 behavior signatures |
| `DST_PLANNED=1 make dst` (8 threads) | 1–308,000 | 308,000 | 55 | `CooldownViolated(restart+stateLost)` 55. Stopped at the 30-minute wall-clock cap, not saturated; 136,268 behavior signatures |

Every failing trial is the inherent class. The tree these sweeps started
from (the merge of the own-loss and the planned-failover fixes) had, over
planned seeds 1–336,000, ten `PromotedWithoutOwnTransactions` trials (the
rollback finding above) and one `OutcomeDishonest(rolledBackFencedSource)`
(the stall before the fence), beside 62 of the inherent class; no
`HoldWithoutDataAtRisk` and no `WedgedNoPrimary`. The trials differ
between the two trees also because a manager start now restores own-loss
reports in the model.

Measured again on 2026-11-11 on the tree that added the evidence faults
(`failedClone`, `silentWitness`), which add an op to about four seeds in
ten, so these are other trials than the ones above:

| Sweep | Seeds | Trials | Failing | By fingerprint |
|---|---|---|---|---|
| `TestDST_PlannedQuick` | 1–120,000 | 120,000 | 27 | `CooldownViolated(restart+stateLost)` 27 |
| `TestDST_PlannedQuick` | 440,001–520,000 | 80,000 | 19 | `CooldownViolated(restart+stateLost)` 19 |
| `TestDST_Quick` | 1–10,000 | 10,000 | 0 | |

Every failing trial is the inherent class. The first sweep of these
ranges with the evidence faults, before the rollback-deadline fix, had
one more: seed 22948, `OutcomeDishonest` (the rollback finding above).
The earlier code, replayed on these faults, fails the two constructed
trials named above; a sweep of it over planned seeds 1–40,000 did not
reach either history by chance, which is why they are written out.

Measured on 2026-11-13 for #290 (the handoff and planned promotions mark
their fenced source, a recorded promotion's target is not debounced, a
re-assert names its target), 8 threads, a 30- or 15-minute cap:

| Sweep | Seeds | Trials | Failing | By fingerprint |
|---|---|---|---|---|
| `DST_PLANNED=1 make dst`, on the tree #290 started from | 1–457,000 | 457,000 | 101 | `CooldownViolated(restart+stateLost)` 101 |
| `DST_PLANNED=1 make dst`, #290 | 1–305,000 | 305,000 | 55 | `CooldownViolated(restart+stateLost)` 55 |
| `make dst`, #290 | 1–217,000 | 217,000 | 6 | `CooldownViolated(restart+stateLost)` 6 |

Every failing trial is the inherent class; the three planned-failover
findings of #252 (fixed above) did not come back. None of the campaigns
saturates within its cap: the planned trials still find about 360 new
behavior signatures per batch of 1,000 after 300,000 trials, the plain ones
about 35, against the dry threshold of 10.

Measured on 2026-12-15 for the #394/#391 work's wider planned sweep (the
findings under Open findings), one range in eight parallel processes:

| Sweep | Seeds | Trials | Failing | By fingerprint |
|---|---|---|---|---|
| `TestDST_PlannedQuick`, before the fixes | 301–6,300 | 6,000 | 77 | `TwoWritersAtGrant` 29, `TwoWritersAtGrant(restartNoHistory)` 16, `TwoWritersAtGrant(legacyPossible)` 10, `RepointDivergent` 14, `WedgedNoPrimary(noHistory)` 4, `UnconfirmedBlocksEmergency` 3, `AntiFlapStateLost` 1 |
| `TestDST_PlannedQuick`, after them | 301–6,300 | 6,000 | 0 | |
| `make dst`, after them | 1–311,000 | 311,000 | 0 | About 30 minutes, ended at the campaign's wall-clock cap (stopped from outside before it wrote its report), not saturated: 12,835 behavior signatures, still about 25 new per batch |
| `TestDST_PlannedQuick` on origin/main 7092af85 | 1,801–4,800 | 3,000 | 0 | (main has neither `TwoWritersAtGrant` nor `WedgedNoPrimary(noHistory)`, and its generators make other trials of these seeds; its other ranges hang the harness, which main has no stall guard for: the planned seeds 552 and 677 above) |

What the planned path leaves to others, by design:

| State | Who owns it |
|---|---|
| A source that has issued as many transactions as it lost before the rollback reads it | Nobody can see it: the GTID sets are equal again (the residual of the own-loss check, above). |
| A source that lost transactions which only sites that do not answer hold | Nobody can see it then; the topology manager reports the source, or the holder, when the holder answers. |
| A primary that restarts on an older data directory after a run confirmed | The topology manager (the own-loss check and its reclone). |
| A source the rollback left fenced because it lacks its own transactions | The topology manager: it reports the source and elects nobody; an administrator promotes the site that holds everything. |
| A target whose channel ran all along while the source regressed | Not stopped by the rollback; the hold's record says to look. |

## Model coverage gaps (documented, not yet closed)

- The cluster is always seeded with baseline data, so **empty/fresh sites
  never occur in trials** — the operator's empty-site guards and clone paths
  are covered by component tests only (CLONE is modeled only as the effect
  of a reclone of a site that lost its own transactions).
- **Own-loss evidence is modeled as far as the model has the state for
  it.** In trials: the data-directory regress, the receiver's `server_id`
  filter, reports against the primary and against a witness, the witness
  review, the automatic reclone's request, its check before the clone and
  its effect, the `server_uuid` timeline with its clone markers, a clone
  that was issued and failed, reports restored at a manager start with
  their holder and carried across a manager replacement, and a site that
  falls silent as the operator restarts or its manager is replaced. Not
  in trials: a replay onto the primary and the proof by binary log
  position that tells a hole from lag,
  a witness read that answers late (a simulated site answers at once or
  fails at once, so the 250 ms grace is covered by
  `TestOwnLoss_PickerDoesNotWaitForASilentWitness`), a site queued for a
  post-restore reclone (no in-place restore exists in the model), a
  reclone that fails (so the retry backoff never runs), and the installed
  CRD being older than the operator.
- Fault injection applies to mutations; **reads never fail independently**,
  so "mutation applied, subsequent read fails" interleavings inside a single
  operator action are unexplored. The sidecar shares the operator's
  ambiguous/failing-mutation counters, so its own fence write can be
  ambiguous, but its reads cannot fail independently either.
- Sidecars tick exactly once per operator poll, at a per-trial phase. Real
  monitors run on their own interval, so sub-poll interleavings (two sidecar
  ticks inside one operator action) are unexplored.
- **Keyring rotation is unmodeled.** Encryption phase, `UnsealReason`, and
  the rotate-keyring annotation do not exist in the simulator. Adding a
  random `OpKind` would change `faultWeights` and shift every seed, and
  would still only test a synthetic gate. The coupling "do not promote a
  site with `UnsealReason=Rotation`" is pinned by component tests in
  `test/component/keyring_promotion_gate_test.go`. `PromotionBlocked`
  defaults false, so existing DST seeds are unaffected.
- **The fence gate's timing ceiling and its lowering are not modelled.**
  A trial's `LegacyPossible` is fixed for the whole trial: lease-only
  sidecars never upgrade, and sidecars with the operator lease are taken
  to have reported protocol 3 long before it (the reconciler's
  `status.fenceGate.sidecarTiming`, its raise before a template write and
  its lowering are envtest- and controller-tested). So a legacy trial's
  re-assert of a replaced pod never comes (it waits for the legacy window
  to end, which a trial never reaches; `checkWedge` excuses it), and the
  legacy path's pinned SQL read-back exit is reached only when the old
  primary answers the operator.
- **The paced-rollout fleet runs without the fence gate** (its groups have
  no sidecars and no `SidecarFence`): its invariants are the pacing's, and
  its promotions are the ordered update's handoffs, not emergency
  failovers. The fence gate is judged by the failover trials.
- **A stopped process's cleanup always runs, before its replacement
  starts.** An operator restart stops the old process's ordered update by
  cancelling its context, and its goroutine unwinds against the model
  before the new manager is built: the handoff's abort releases the
  source's fence (`releaseFence`, under `context.WithoutCancel`), as
  production's cleanup does on `SIGTERM` when it finishes before the
  process exits. A cleanup cut short by the exit is not modelled. Nor is
  the crash case exactly: a process that died mid-execute is revived before
  its update goroutine is joined, so that goroutine's cleanup could land
  although the process is gone; a census of planned seeds 1–3,000
  (2026-12-15) found cleanup statements landing only after instant
  restarts (24 trials, the fence releases above), never after a death.
- **A sidecar-only cut between peers is not modelled.** A `ghostPod`'s
  old pod is relayed by its peers (relayed variant) or not at all
  (RelayRenewed, after the replacement); during the RelayRenewed
  asymmetric phase the peers still ping the old pod, which is the only
  pod, so the operator always hears it by relay or SQL before the
  replacement. A peer that cannot ping a pod that still fetches its view
  would need a sidecar-only directed cut; the gate's census then rests on
  the SQL read and on `ActivePod` (an answer naming the site without a pod
  moves `GhostFree`'s base), which component tests cover
  (`TestFenceGatePods_GhostSeenOnlyOverSQLMustProve`).
