package v1beta1

// Event reasons. Every reason an Event is recorded with is declared here,
// one const block per section of the generated Event reference in
// site/content/docs/8.observability/2.monitoring.md: internal/apiregistry
// derives every reason the code records, with its Event type and the kinds
// it is recorded on, checks them against this file and generates that page
// (make events-doc). A block's doc comment starts with
// "Events: <section>. On: <kinds>."; each constant's doc comment is its
// description.
//
// Names follow <Subject><PastTenseVerb>[<Qualifier>], the qualifier naming
// the cause: Succeeded and Failed for an operation, Rejected for a user
// request that is not admitted, Refused for an automatic action blocked
// for safety. US spelling, and PITR is the only acronym form. A
// condition-mirror Event repeats the reason of the condition the same
// step sets, so it is declared as that condition-reason constant and keeps
// the condition's noun; mirrors without a doc comment share one row,
// described by their block. Each reason is recorded with one Event type.

// Events: Topology and failover. On: MysqlFailoverGroup.
const (
	// A failover completed and a new primary was promoted.
	EventFailoverExecuted = "FailoverExecuted"
	// Divergent transactions found on old primary after emergency
	// failover.
	EventDataLossDetected = "DataLossDetected"
	// The replica GTID audit found a replica holding transactions the
	// primary lacks; emitted on first detection and when the count
	// changes.
	EventDivergentReplicaDetected = "DivergentReplicaDetected"
	// A replica's divergence report was cleared by a fresh containment
	// proof (after a reclone, or after the primary was made to contain the
	// set).
	EventDivergenceResolved = "DivergenceResolved"
	// A site carrying a divergence report became the primary (an emergency
	// failover with no clean candidate); its extra transactions are now
	// authoritative. Also recorded as the `DivergentPromotion` condition.
	EventDivergentSitePromoted = ReasonDivergentSitePromoted
	// The old primary recovered after a failover and is now replicating
	// from the new primary.
	EventOldPrimaryRecovered = "OldPrimaryRecovered"
	// A site lacks transactions it issued itself under a `server_uuid` it
	// has had, and the primary holds them: its volume came back older, or
	// a crash lost them. Replication cannot bring them back, because the
	// site's receiver drops events that carry its own `server_id`, and a
	// promoted site would issue the same GTIDs again. The message names
	// the site, the set (`status.sites[].lostGtid`) and the primary it was
	// compared with. The operator does not start the site's replication,
	// does not promote it and reclones it (`recoveryState:
	// RecloneRequired`); a site that also holds transactions the primary
	// lacks stays `RecoveryBlocked` for an administrator. When the holder
	// is not the primary but another site that holds transactions the
	// primary lacks, the message says so: the site keeps replicating and
	// is not recloned, and it is not promoted until no other site holds
	// the transactions (that site is recloned, or they are replayed onto
	// the primary and replicate back). For a site whose replication from
	// the primary runs, raised only once the deficit cannot be replication
	// lag. Emitted on detection and when the set changes, also for a
	// report that ended before any status write showed it (the
	// operator's own reclone can finish within the poll that made the
	// report); once more after an operator restart when the installed
	// CRD does not store `lostGtid`. A report restored from status at an
	// operator start is not announced again. The own-loss Events are
	// submitted in order, at least once per change, by the operator
	// process that made the change, after its next status write
	// succeeds; like every Kubernetes Event they are best-effort (the
	// API server expires them after about an hour, and a recorder under
	// load can drop them), so they are no durable record: the operator
	// log line `own transactions lost` carries the whole set. See [A
	// returning site that lost its own transactions](/docs/operations/failover#a-returning-site-that-lost-its-own-transactions).
	EventOwnTransactionsLost = ReasonOwnTransactionsLost
	// A site's `OwnTransactionsLost` report ended. The message gives the
	// cause: the site was recloned; a new comparison with the primary it
	// was reported against found it holds every transaction it issued;
	// or every other site was compared and none holds transactions the
	// site issued and lacks (the site that held them was recloned, or
	// they were replayed onto the primary and the site received them).
	// A report that ends is closed by this Event, or by
	// `OwnTransactionsLostSitePromoted` when the site was made the
	// primary without a reclone; also one that began and ended between
	// two status writes, one restored from status after an operator
	// restart, and one whose set the status did not store. A report
	// whose end the process that saw it could not announce (it stopped
	// first, or more than 64 changes waited for a status write that
	// succeeds) has no closing Event; status (no `lostGtid`) and the
	// `own transactions lost cleared: …` log line still show its end.
	EventOwnTransactionsLostResolved = "OwnTransactionsLostResolved"
	// The automatic reclone of a site that lacks transactions it issued
	// itself has failed three or more times in a row. The operator keeps
	// asking, with a wait that doubles from 5 minutes to at most 2 hours;
	// every failed clone made the primary send its whole data set. The
	// message gives the count and the next attempt; the clone's error is
	// in the `BootstrapFailed` Degraded condition. Emitted for the third
	// and every later failure.
	EventOwnTransactionsLostRecloneFailing = "OwnTransactionsLostRecloneFailing"
	// Automatic promotion refused: the remaining candidates lack
	// transactions they issued themselves (`recoveryState:
	// RecloneRequired`) and would issue those GTIDs again. The group stays
	// without a writable primary until the primary returns (the sites are
	// then recloned from it) or an administrator promotes one by hand.
	EventPromotionRefusedOwnTransactionsLost = "PromotionRefusedOwnTransactionsLost"
	// Emergency failover refused: the old primary answered the fence, so
	// it is alive and holds transactions the candidate has not received,
	// and the candidate did not execute its whole fenced GTID set within
	// 30s (or its applier or receiver stopped short of it). Nothing was
	// sent to the candidate. An old primary that was writable before the
	// fence was unfenced and keeps serving; one that was already read-only
	// stays fenced for the primary re-assert. With several old primaries
	// writable before the fence only the first, in the catch-up's order,
	// gets its writes back: the others stay fenced beside it (`left fenced:
	// it was writable, and old primary <site> got its writes back`) and keep
	// what they committed, so compare them with it before any reclone.
	// When that first one's release refused or failed, nobody gets writes
	// back (`left fenced: it was writable, and so was old primary <site>,
	// whose release did not unfence it`): neither is to be recloned before
	// their transactions are compared. The message names both sites,
	// the missing transaction count, what was done with the old primary and
	// when the failover is tried again: consecutive refusals of the same
	// pair back off from 10s to 2 minutes, unless the old primary stops
	// answering. See [Catch-up with a reachable old
	// primary](/docs/operations/failover#catch-up-with-a-reachable-old-primary).
	EventPromotionRefusedCandidateBehind = "PromotionRefusedCandidateBehind"
	// Emergency failover held back: the fence of an old primary (a site
	// that may still take writes) is not proven yet, whether or not the
	// operator's own fence reached it. The operator has told every sidecar
	// that the old primary is being demoted, and promotes once every pod of
	// its site proves its fence, or once a peer sidecar vouches that its
	// operator lease has run out (sidecar.leaseTimeout plus about 10s after
	// the demotion; up to about 60s after an operator start). With no
	// witness sidecar it waits. The message names both sites and what the
	// failover waits for. See [Fencing an old primary the operator cannot
	// reach](/docs/operations/failover#fencing-an-old-primary-the-operator-cannot-reach).
	EventFailoverAwaitingOldPrimaryFence = "FailoverAwaitingOldPrimaryFence"
	// Emergency failover promoted past an old primary without a lease
	// proof: a pod of the group may still run a sidecar without the
	// operator lease (v1.10.0 or older), so the gate could not prove the
	// old primary fenced and promoted at the legacy deadline, or on its
	// pods' evidence alone. One Event per promotion: the message names the
	// candidate, every old primary promoted past this way and each one's
	// path (`early` or `deadline`). Let the ordered update hand the primary off
	// to a current sidecar; `bloodraven_fence_gate_legacy_primary` shows
	// the exposure beforehand. See [Fencing an old primary the operator
	// cannot reach](/docs/operations/failover#fencing-an-old-primary-the-operator-cannot-reach).
	EventFailoverLegacyOldPrimaryUnproven = "FailoverLegacyOldPrimaryUnproven"
	// A pod's sidecar has carried the aux token projection for longer than
	// the grace without one /active-site report the operator accepted
	// (Warning, per pod, at most once an hour while it lasts). The message
	// names the pod, the latest reason its reports were refused (as its
	// /status operatorReport.rejectReason shows) and since when. Its
	// evidence does not count: an emergency failover past its site waits
	// for other evidence or takes the labelled legacy path. See
	// [Authenticated sidecar reports](/docs/configuration/security-model#authenticated-sidecar-reports).
	EventSidecarReportsUnauthenticated = "SidecarReportsUnauthenticated"
	// Nearly every accepted /active-site request of the group comes from
	// an address that is not its pod's own IP (SNAT, a service mesh, a
	// proxy in spec.sidecar.operatorEndpoint), so the operator cannot tell
	// a current sidecar's unauthenticated report from a forged one
	// (Warning, at most once an hour while it lasts). During a group-wide
	// authentication fault the group's unverified pods then count as
	// legacy: emergency failovers take the labelled ~30s path instead of
	// waiting. There is no setting to change; this is a known, weaker
	// posture.
	EventSidecarPodIPSignalUnavailable = "SidecarPodIPSignalUnavailable"
	// The operator cannot authenticate sidecar reports (its capability
	// probe failed: no permission to create TokenReviews, or a review of
	// its own aux token did not authenticate it, with the audience and pod
	// identity). Warning, on every managed group, at most once an hour per
	// group while it lasts. Cached tokens keep failovers working for up to
	// an hour; past that, an emergency failover that needs sidecar evidence
	// waits until authentication works.
	EventAuxAuthenticationUnavailable = "AuxAuthenticationUnavailable"
	// A sidecar template update is held: before it writes a Deployment
	// whose sidecar lease, check interval or peer list changes, the
	// operator records the longest fence timing a sidecar may still run
	// (status.fenceGate.sidecarTiming), and that status write failed. The
	// Deployment keeps its template until the write succeeds on a later
	// reconcile; the message carries the error. See [Fencing an old primary
	// the operator cannot
	// reach](/docs/operations/failover#fencing-an-old-primary-the-operator-cannot-reach).
	EventSidecarFenceTimingRecordFailed = "SidecarFenceTimingRecordFailed"
	// Emergency failover blocked: the old primary's sidecar reports that it
	// had to fence its MySQL and could neither set super_read_only nor kill
	// mysqld. Promoting would leave two writable primaries, so the failover
	// waits until the sidecar reports the fence, or mysqld stops (stop the
	// old primary's pod, with approval). See [Fencing an old primary the
	// operator cannot
	// reach](/docs/operations/failover#fencing-an-old-primary-the-operator-cannot-reach).
	EventFailoverBlockedOldPrimaryFenceFailed = "FailoverBlockedOldPrimaryFenceFailed"
	// A site carrying an `OwnTransactionsLost` report became the primary
	// without a reclone (an administrator made it writable) while every
	// other site is read-only. Unless its
	// `server_uuid` was changed first, it issues the lost GTIDs again:
	// the same GTID then names two transactions, replicas that hold the
	// first skip the second, and the PITR archive of the group cannot be
	// trusted across them. The message names the site and the set. It
	// closes the report in place of `OwnTransactionsLostResolved`. A
	// report that ended first because no other site holds its
	// transactions, before the site was made the primary, is closed by
	// `OwnTransactionsLostResolved`.
	EventOwnTransactionsLostSitePromoted = "OwnTransactionsLostSitePromoted"
	// The source a planned failover left fenced (`SourceLeftFenced`) was
	// made writable again by the primary re-assert although it no longer
	// holds part of the GTID set it reported under the run's fence, and no
	// other site holds that part either: the source restarted on older
	// data while it was fenced, and those acknowledged transactions are
	// lost. The re-assert restores the primary all the same, because
	// every other site was compared and none is a better one. The message
	// names the site, the run and the set. With PITR, see also
	// `PITRArchiveReissueRiskDetected`.
	EventPlannedSourceTransactionsLost = "PlannedSourceTransactionsLost"
	// Both sites are writable (split brain). Also emitted when a second
	// site answers writable before the debounce confirms it; the message
	// names the unconfirmed sites, and fencing waits for the confirmation.
	EventSplitBrainDetected = "SplitBrainDetected"
	// Both sites are read-only (no primary). Not emitted when the cause is
	// a mid-rotation or pending-reclone promotion refusal (that is
	// `KeyringPromotionRefused` or `PromotionRefusedReclonePending`),
	// while the group is `Initializing` after an operator start, or while
	// the operator itself has paused writes for a maintenance handoff or a
	// planned failover (`PlannedWritePause`).
	EventNoPrimaryDetected = "NoPrimaryDetected"

	// After status loss, automatic promotion and lease admission wait for
	// a unique writable primary candidate.
	EventAwaitingPrimaryObservation = ReasonAwaitingPrimaryObservation
	// Both sites are unreachable.
	EventTotalLossDetected = "TotalLossDetected"
	// Degraded condition cleared, topology is healthy. Not emitted when
	// the group leaves `Initializing`, which is not a degraded state.
	EventSiteRecovered = "SiteRecovered"
	// Automatic promotion refused: the remaining candidates have not been
	// recloned since a full-instance in-place restore and still hold
	// pre-restore data (`status.restoreReclones.pending`). The group stays
	// without a writable primary until the old primary returns, or until
	// `status.restoreReclones` is removed to accept the stale copy (see
	// [Peer
	// reclones](/docs/backup-and-restore/backup-restore#peer-reclones-after-a-full-instance-restore)).
	EventPromotionRefusedReclonePending = "PromotionRefusedReclonePending"
	// The group has no running topology manager (no polling, status
	// updates or failover) because starting one keeps failing, usually
	// over an operator or TLS Secret that is missing, an operator Secret
	// without a `username` or `password` key, or TLS material that will
	// not load. The message carries the error; the runner retries every
	// 30s. Emitted on the first failure after a running manager was torn
	// down, otherwise once the failure outlives one retry; then at most
	// once per 5 minutes (a changed error) or every 10 minutes
	// (unchanged). The `failed to start topology manager` log line still
	// fires on every attempt.
	EventTopologyManagerStartFailed = "TopologyManagerStartFailed"
	// A topology manager started after a `TopologyManagerStartFailed`
	// Warning; the message gives the number of failed attempts. The
	// operator keeps this history in memory only: after an operator
	// restart a recovery is not announced, so neither Event proves the
	// current state — the `failed to start topology manager` log line,
	// repeated every 30s while the group has no manager, does.
	EventTopologyManagerStarted = "TopologyManagerStarted"
	// An ordered update stopped on a site whose pod is not `Ready`: one it
	// just rolled, or one already on the new pod template. Nothing else is
	// rolled or handed off until that pod has been `Ready` continuously
	// for 30s. The message (also the `Updating` condition's) names the
	// site, pod and cause. Emitted once per stall, not on every retry; a
	// crash loop reads the same (`crash looping, last exit code …`) in
	// every phase of the loop. See [Ordered
	// updates](/docs/operations/failover#ordered-updates).
	EventOrderedUpdateStalled = ReasonOrderedUpdateStalled
	// A valid `bloodraven.shipstream.io/reclone-site` annotation was
	// accepted (an administrator's, or the in-place restore's reclone
	// queue); CLONE INSTANCE will start on the next poll, or once a
	// planned failover, ordered update, promotion or in-place restore
	// holding the sites has finished.
	EventRecloneRequested = "RecloneRequested"
	// The reclone annotation failed the safety interlock, or named a site
	// whose post-restore reclone queue is `Armed` or `Held`. The interlock
	// refuses a value that does not parse as `<site>:confirm=<group>:uid=<group
	// UID>[:gtidPrefix=<prefix>]` (no site, an unknown key, a bare site
	// name), a `confirm=` or `uid=` that does not name this group, an
	// unknown site, and a divergent-GTID prefix that is missing, too short
	// or mismatched, or given for a site with no recorded divergence. The
	// message names the full value to set. The annotation is cleared so the
	// administrator can retry.
	EventRecloneRejected = "RecloneRejected"
	// A clone into a site was refused because an in-place restore holds it
	// (its reclone queue is `Armed` or `Held`, or the topology is frozen).
	// The site keeps its data and its stopped replication.
	EventBootstrapRefusedRestoreHold = "BootstrapRefusedRestoreHold"
	// A site was cloned (a reclone, the fresh-deploy bootstrap, the
	// auto-clone of an empty site, the post-restore reclone queue) and came
	// back with the `server_uuid` it had before. The mysql container's
	// launcher gives every clone recipient a new one by removing
	// `auto.cnf` on the restart that installs the clone; here it did not
	// run (a pod rendered before the launcher, which rolls with the
	// group's pending update, or a `spec.image` that starts mysqld
	// another way) or could not remove the file (its line in the mysql
	// container's log starts with `bloodraven-launcher:`). The message
	// names the site and the `server_uuid`. The site replicates and stays
	// a failover candidate; if it is promoted after losing transactions
	// as a primary it can reissue their GTIDs
	// (`PITRArchiveReissueRiskDetected`). Reclone the site once its pod
	// runs the launcher ([Server identity after a
	// clone](/docs/operations/operations#server-identity-after-a-clone)).
	EventCloneServerUUIDNotRotated = "CloneServerUUIDNotRotated"
	// The out-of-band failover record names its promotion watermark by
	// reference (`bloodraven.shipstream.io/promotion-gtid-executed-ref`)
	// and the ConfigMap that holds it is missing, does not match the
	// reference, or is not the group's own immutable copy. The operator
	// promotes no site automatically and does not re-assert a primary
	// until the watermark can be read again or a planned failover records
	// a new one. See [The promotion watermark
	// ConfigMap](/docs/operations/failover#the-promotion-watermark-configmap).
	EventPromotionWatermarkUnavailable = "PromotionWatermarkUnavailable"
	// The group's sidecar image (a `spec.sidecar.image` pin, or the
	// operator's default `BLOODRAVEN_SIDECAR_IMAGE` when it pins none) is
	// tagged with a different release than the running operator. The two share a rendering contract and are
	// supported only at matching releases; on a group with `spec.tls`, an
	// older sidecar cannot reach MySQL at all. Advisory only: the operator
	// never blocks on it, and it is not emitted for digest-pinned or
	// untagged images.
	EventSidecarVersionSkew = "SidecarVersionSkew"
	// Entries of the group or site `spec.mysqlConf` were left out of the
	// rendered my.cnf: a key outside `[A-Za-z0-9_.-]+` or a value with a
	// line break, or a key that would override an operator-owned setting,
	// including through a `loose-`, `skip-`, `disable-`, `enable-` or
	// `maximum-` spelling. The message names the site and the keys; remove
	// them from `spec.mysqlConf`. Admission refuses the malformed keys and
	// values, so only an object stored before that rule reaches the first
	// case. Also emitted, without a site, when
	// `spec.backup.pitr.maxBinlogSize` is not a byte count with an optional
	// `k`, `m` or `g` suffix (likewise refused at admission): my.cnf gets
	// the `100M` default instead.
	EventMysqlConfIgnored = "MysqlConfIgnored"
	// A container of `spec.extraContainers` or `spec.extraInitContainers`
	// declares TCP port 9180, the sidecar's metrics port. The containers of
	// a pod share its network, so the operator renders the group's sidecars
	// without their metrics listener (no `METRICS_ADDR`, no
	// `sidecar-metrics` port) rather than have the two contend for it; the
	// sidecar's metrics are not served. The message names the container.
	// Move that container's listener to another port to get them back. A
	// listener on 9180 that no container declares cannot be detected.
	EventSidecarMetricsDisabled = "SidecarMetricsDisabled"
)

// Events: Refused workloads and metadata. On: MysqlFailoverGroup, MysqlBackupVerification.
//
// The operator refuses to act on something until a human fixes it, and
// does not retry in a loop. Each Event repeats the condition reason it
// sets and is recorded once per finding.
const (
	// A site's Deployment or Dragonfly StatefulSet has a selector other
	// than the one the operator renders (for example an object left from
	// an older release with other label keys). The selector is immutable,
	// so the operator does not update the object and reports
	// `Degraded=True/WorkloadSelectorMismatch`; the message names the
	// object. Delete it so the operator re-creates it (a MySQL site keeps
	// its PVC).
	EventWorkloadSelectorMismatch = ReasonWorkloadSelectorMismatch
	// An internal annotation payload carries a `schemaVersion` this
	// operator does not know (a newer operator wrote it, or it was
	// edited). It proves nothing: on a MysqlFailoverGroup (the
	// planned-failover terminal marker, a deployment lease record) it is
	// reported as `Degraded=True/MetadataVersionUnsupported` and the
	// payload is refused, except that a terminal marker naming a run with
	// outcome `ManualRecoveryRequired` still holds automatic failover. An
	// unreadable lease record refuses lease requests (the deployment API
	// answers `423 unstable` with this reason), the admission of planned
	// operations, and the reopening of admission after a topology change,
	// until the Lease is deleted or an operator that reads it runs; on
	// a MysqlBackupVerification (the verification Job's source record) the
	// run fails with `Verified=False/MetadataVersionUnsupported`.
	EventMetadataVersionUnsupported = ReasonMetadataVersionUnsupported
)

// Events: Emergency promotion attempts. On: MysqlFailoverGroup.
//
// Before an emergency promotion clears the candidate's read-only flags it
// writes an attempt marker (the `emergency-promotion-attempt` annotation,
// or a ConfigMap when the annotation is refused). See [Failover](/docs/operations/failover).
const (
	// An emergency promotion attempt's outcome cannot be proven yet: the
	// candidate is unreachable, a session of the attempt is still listed
	// after a KILL, or a partial clear could not be fenced again. Until it
	// resolves the candidate is treated as a possible writer: the re-assert
	// of any other site is refused, and a failover to another site must
	// fence it first. Rate-limited. Also given, once, when the session has
	// stayed listed after the KILL past the sidecars' fence budget and the
	// candidate is demoted so its sidecar ends it or restarts mysqld.
	EventFailoverAttemptUnresolved = "FailoverAttemptUnresolved"
	// An emergency promotion attempt was resolved; the message gives the
	// outcome: `landed` (recorded as a failover), `notLanded` (the
	// candidate is read-only with the recorded GTID set; the decision is
	// retried), `notSent`, `superseded` (a clone replaced the candidate's
	// data) or `stale`.
	EventFailoverAttemptResolved = "FailoverAttemptResolved"
	// The attempt marker could not be made durable in either store (the
	// group's annotation or the attempt ConfigMap), or RBAC denies both
	// writes in the namespace. Automatic emergency failover waits, with
	// the candidate untouched or read-only with its replication reset,
	// until a write succeeds. Restore the operator's `patch` on
	// mysqlfailovergroups or its ConfigMap permissions. At most once per
	// hour per group from the permission probe.
	EventFailoverAttemptStoreUnavailable = "FailoverAttemptStoreUnavailable"
	// The candidate of an unresolved attempt is read-only and holds a GTID
	// set that neither equals nor contains the watermark the attempt
	// recorded. The operator never resolves it automatically: compare the
	// sets and decide which site holds the data.
	EventFailoverAttemptDiverged = "FailoverAttemptDiverged"
	// The site that answers cannot get the last primary's writes: another
	// pod of it may still be writable, and no other site's sidecar can rule
	// that out: none runs, or a sidecar of the group is from an older release.
	// The group stays read-only until that changes, or an administrator
	// confirms with
	// `kubectl bloodraven confirm-pod-gone` that the pod's `mysqld` is
	// stopped for good. At most every 5 minutes.
	EventLastPrimaryPodUnproven = "LastPrimaryPodUnproven"
	// Planned failovers and ordered updates wait for a write grant.
	// Restore API patch access for a pending withdrawal. Otherwise
	// restore pod contact or prove the lost pod stopped permanently.
	// An unnamed grant also needs a fresh API list and a peer witness
	// for unheard pods unless all but the survivor are confirmed gone.
	// At most once every five minutes for the same wait.
	EventWriteGrantPending = "WriteGrantPending"
	// An administrator's `confirm-pod-gone` was accepted and stored; the
	// site's other pod may get the writes.
	EventPodConfirmedGone = "PodConfirmedGone"
	// An administrator's `confirm-pod-gone` was refused and removed; the
	// message says why (the pod was heard again, the Kubernetes API still
	// runs it, or no decision waits for it).
	EventConfirmPodGoneRejected = "ConfirmPodGoneRejected"
	// A poll adopted a single writable site that is neither the recorded
	// failover target nor the candidate of an attempt: a promotion the
	// operator did not make (by hand or by another tool). Nothing is
	// recorded for it.
	EventFailoverAdoptedUnrecorded = "FailoverAdoptedUnrecorded"
	// An emergency promotion was held before anything changed the
	// candidate: the candidate's server does not list the promotion's
	// session as `program_name=bloodraven-operator-promotion`
	// (`performance_schema` off, `performance_schema_session_connect_attrs_size`
	// 0 or too small), so its sidecar could not end that session before it
	// reports a fence; or the check could not read it (the message says
	// which). The promotion is retried every poll and never forced; after
	// the server's answer (not a failed read) the retry selects another
	// candidate that holds every transaction this one holds, when there is
	// one. Remove any `spec.mysqlConf` override of those two settings.
	// Rate-limited.
	EventFailoverPromotionSessionUndiscoverable = "FailoverPromotionSessionUndiscoverable"
	// The poll found that an emergency promotion on this primary-candidate
	// site would be held (`FailoverPromotionSessionUndiscoverable`): the
	// server keeps no connection attributes, or too few bytes of them, for
	// the promotion's session. Raised when the answer changes, before a
	// failover needs the site. Remove any `spec.mysqlConf` override of
	// `performance_schema` or `performance_schema_session_connect_attrs_size`.
	EventPromotionSessionUndiscoverable = "PromotionSessionUndiscoverable"
)

// Events: Planned failover. On: MysqlFailoverGroup.
//
// See [Planned failover](/docs/operations/planned-failover) for the phases,
// outcomes and the automation hold.
const (
	// A planned-failover request was accepted, or a deferred one resumed;
	// the message gives the source, the target, `maxLagWait` and
	// `drainTimeout`. The run enters `Admitting`.
	EventPlannedFailoverStarted = "PlannedFailoverStarted"
	// The planned-failover target is already the active primary, so
	// nothing is done and the request is removed. A deferred run that
	// resolves this way then ends `NotStarted` with `AlreadyActive`, which
	// also emits `PlannedFailoverRejected`.
	EventPlannedFailoverSkipped = "PlannedFailoverSkipped"
	// A planned-failover request was refused and the annotation removed:
	// its value is invalid, the run ended `NotStarted` (the message gives
	// the reason, for example `TargetUnhealthy`, `CooldownActive` or
	// `AdmissionTimeout`), another run is still running, an automation
	// hold stands, or an earlier run's fenced source has not healed.
	// Nothing was fenced for that request; fix the cause and re-annotate.
	// The same Event with `planned-failover annotation removed, not
	// admitted: ...` removes a request left over from a run that has ended
	// (one made while it was live, or its own): no new run starts, and that
	// run's terminal record in `status.plannedFailover`, not this Event,
	// says what the run did, including any switchover or fenced source. See
	// [Planned failover
	// outcomes](/docs/operations/planned-failover#outcomes-and-reasons).
	EventPlannedFailoverRejected = "PlannedFailoverRejected"
	// Planned switchover waits for cooldown or a deployment hold.
	// `Deferred/DeploymentHold` status names the blocking operation and
	// instance and gives an expiry-based retry time. No action is required
	// while an expected deployment is progressing; investigate an
	// unexpectedly long hold.
	EventPlannedFailoverDeferred = "PlannedFailoverDeferred"
	// A planned failover is waiting to be admitted; the message gives the
	// `admission.waitReason` (for example `PeerUnreadable`,
	// `TargetNotReady`, `UpdateInFlight` or `AuthorityUnsettled`) and its
	// detail. Emitted when the wait reason or its detail changes. Nothing
	// is fenced while it waits, and the run ends `NotStarted` with
	// `AdmissionTimeout` if it is not admitted within 2 minutes.
	EventPlannedFailoverAdmissionDelayed = "PlannedFailoverAdmissionDelayed"
	// The planned failover was granted the claim; the message names the
	// run, source and target. The topology manager defers emergency
	// failover, ordered updates and other topology changes while the run
	// holds it, and fencing the source starts next.
	EventPlannedFailoverClaimGranted = "PlannedFailoverClaimGranted"
	// The source is fenced (`super_read_only=ON`) and the planned failover
	// is closing application connections on it, for at most
	// `drainTimeout`. Writes are paused from here until the target is
	// promoted or the run rolls back.
	EventPlannedFailoverDrainStarted = "PlannedFailoverDrainStarted"
	// The target applied every transaction in the fenced set; the message
	// gives how long that took. The run promotes the target next, after
	// syncing Dragonfly when it is enabled.
	EventPlannedFailoverTargetCaughtUp = "PlannedFailoverTargetCaughtUp"
	// A planned failover promoted its target but the DNS update failed;
	// the message carries the error. The topology manager retries the
	// update, and the run records the `DNSUpdateFailed` warning on its
	// result. Check the DNS provider if clients still resolve the old
	// primary.
	EventPlannedFailoverDNSUpdateFailed = "PlannedFailoverDNSUpdateFailed"
	// A planned failover failed before anything was written to its target
	// and entered `RollingBack`; the message gives the reason (for example
	// `LagTimeout`, `FenceFailed`, `SourceLost`, `DivergentTarget`,
	// `DragonflySyncTimeout` or `DragonflyPromotionFailed`). The operator
	// unfences the source unless another site is writable; the run then
	// ends `Failed`, normally `RolledBack` or `SourceLeftFenced`, with
	// `PlannedFailoverFailed`.
	EventPlannedFailoverRollbackStarted = "PlannedFailoverRollbackStarted"
	// The planned failover completed: the target is the primary and
	// `status.lastFailover` records it. The message lists any warnings the
	// run recorded, such as `DNSUpdateFailed`, or `none`.
	EventPlannedFailoverSucceeded = "PlannedFailoverSucceeded"
	// A planned failover ended `Failed` with outcome `RolledBack`,
	// `SourceLeftFenced` or `PromotedUnconfirmed`; the message gives the
	// outcome, reason and status message. `NotStarted` runs emit
	// `PlannedFailoverRejected` instead. See [Planned failover
	// outcomes](/docs/operations/planned-failover#outcomes-and-reasons).
	EventPlannedFailoverFailed = "PlannedFailoverFailed"
	// `super_read_only=OFF` may have reached the target but the promotion
	// could not be confirmed. Check which site is writable.
	EventPlannedFailoverPromotionConfirmationFailed = "PlannedFailoverPromotionConfirmationFailed"
	// A planned failover that holds its claim has had no topology manager
	// for 30 seconds; it ends after 5 minutes.
	EventPlannedFailoverStalledManagerAbsent = "PlannedFailoverStalledManagerAbsent"
	// A planned failover's status writes failed for 2 minutes and the run
	// ended with the `planned-failover-terminal` annotation, or the
	// operator cannot write the group at all.
	EventPlannedFailoverStatusStalled = "PlannedFailoverStatusStalled"
	// A planned-failover block written by an older operator was refused
	// after an upgrade. A `SourceLeftFenced` refusal (the old run was
	// draining or waiting for lag) or a `PromotedUnconfirmed` refusal (it
	// was promoting or resuming, so the target may be writable) needs a
	// human.
	EventPlannedFailoverLegacyRunRefused = "PlannedFailoverLegacyRunRefused"
	// A planned failover may have written to its target and cannot explain
	// the result. Automation is held (`AutomaticFailoverHeld=True`) until
	// acknowledged. Page on it; see the [hold
	// runbook](/docs/operations/runbooks#planned-failover-automation-hold).
	EventPlannedFailoverManualRecoveryRequired = ReasonPlannedFailoverManualRecoveryRequired
	// Repeated every 10 minutes while an automation hold stands.
	EventPlannedFailoverHoldPersisted = "PlannedFailoverHoldPersisted"
	// The hold was acknowledged and cleared; automation resumes.
	EventPlannedFailoverHoldAcknowledged = ReasonPlannedFailoverHoldAcknowledged
	// The `acknowledge-planned-failover-hold` annotation resumed nothing:
	// it names a run other than the held one, no automation hold is
	// standing for the run it names, or the planned-failover claim is held
	// for another run. When no hold stands the annotation is removed
	// anyway.
	EventPlannedFailoverHoldAcknowledgmentIgnored = "PlannedFailoverHoldAcknowledgmentIgnored"
)

// Events: Deployment coordination. On: MysqlFailoverGroup.
const (
	// The group's deployment authority was revoked by a topology change
	// (`TopologyChanged`) or an explicit operator request
	// (`OperatorRevoked`). Stop the affected deployment clients; uncertain
	// post-DDL state needs manual recovery. See [deployment
	// coordination](/docs/operations/operations#deployment-coordination).
	EventDeploymentLeaseRevoked = "DeploymentLeaseRevoked"
)

// Events: Paced rollouts. On: MysqlFailoverGroup.
//
// The operator rolls a pod change that its own release causes one group
// at a time. See [Paced rollouts](/docs/operations/upgrade-policy#paced-rollouts).
const (
	// The group was given the slot in the operator's paced rollout of a
	// release-driven pod change, and may now roll its pods. The message
	// names the renderer and says when an annotation admitted it.
	EventRolloutAdmitted = "RolloutAdmitted"
	// An admission that had not changed any workload was withdrawn: the
	// group did not start its roll in time (the message says what held
	// it). The group keeps its pods and goes to the back of the queue.
	EventRolloutDeferred = "RolloutDeferred"
	// The group's admitted roll has started and not finished in time, or
	// its ordered update stopped on a pod that is not Ready. The group
	// keeps the rollout slot, so no other group is rolled: a bad release
	// stops here. See [Paced rollouts](/docs/operations/upgrade-policy#paced-rollouts).
	EventRolloutStalled = "RolloutStalled"
	// Every workload of the group runs the release's pod template and the
	// group is stable; the slot is free for the next group.
	EventRolloutCompleted = "RolloutCompleted"
	// The operator could not store the group's rollout record: the
	// installed CRD is older than the operator and prunes status.rollout.
	// No group is rolled until the release's CRDs are applied.
	EventRolloutRecordNotStored = "RolloutRecordNotStored"
)

// Events: Site storage. On: MysqlFailoverGroup.
//
// The operator grows a site's data claim to spec.sites[].storage.size and
// reports its progress in status.storage.sites.
const (
	// The operator raised a site's claim request to the group's storage
	// size. The message names the claim and both sizes.
	EventStorageExpansionRequested = "StorageExpansionRequested"
	// A site's claim is smaller than the group's storage size and cannot
	// grow: its StorageClass does not allow volume expansion, is gone, or
	// the claim has no class. The claim is kept as it is.
	EventStorageExpansionUnsupported = "StorageExpansionUnsupported"
	// A site's claim cannot reach the group's storage size: the API
	// server refused the operator's request to grow it or its read of the
	// claim's StorageClass, the storage driver reports the expansion
	// infeasible or a resize error on the claim, or the claim's request was
	// lowered below the size after a failed expansion. The message has the
	// cause.
	EventStorageExpansionFailed = "StorageExpansionFailed"
	// A site's claim requests more than the group's storage size (it was
	// expanded directly). The claim is kept, but a replacement would be
	// created at the smaller size: raise spec.sites[].storage.size.
	EventStorageSizeUnderspecified = "StorageSizeUnderspecified"
)

// Events: Dragonfly. On: MysqlFailoverGroup.
const (
	// The operator is promoting a Dragonfly replica: in a planned
	// failover's `PromotingDragonfly` phase, because the MySQL active site
	// differs from the Dragonfly master and the replica there is in sync,
	// because the Dragonfly master is unreachable and a healthy replica can
	// take over, or because the master restarted without the cache its
	// replica holds.
	EventDragonflyPromotionStarted = "DragonflyPromotionStarted"
	// A Dragonfly target was promoted with `REPLTAKEOVER` and the active
	// Service now points at it. A promotion that fell back to `REPLICAOF
	// NO ONE` emits `DragonflySessionsLost` instead.
	EventDragonflyPromotionSucceeded = "DragonflyPromotionSucceeded"
	// A Dragonfly target was not promoted: it was unreachable,
	// `REPLTAKEOVER` failed or its reply was lost, it already reported
	// master before the takeover, the Dragonfly master was neither the
	// run's source nor its target, or `PromotingDragonfly` passed its
	// deadline. The source's traffic label is restored; a planned failover
	// then continues best-effort or rolls back, as `onSyncTimeout` says.
	// Outside a planned failover, a `REPLTAKEOVER` that failed while the
	// old master still answers as a master is not followed by `REPLICAOF
	// NO ONE`: the old master keeps the role and the promotion is tried
	// again later.
	// Also emitted when the old master could not be demoted after a
	// promotion: it is kept out of the active Service and needs manual
	// intervention.
	EventDragonflyPromotionFailed = "DragonflyPromotionFailed"
	// A planned failover reached `PromotingDragonfly` while another
	// Dragonfly promotion, usually an emergency one, was still running.
	// MySQL writes stay paused on the fenced source until it finishes, at
	// most about 40 seconds. Emitted once per wait;
	// `status.plannedFailover.dragonfly.message` says the same.
	EventDragonflyPromotionDeferred = "DragonflyPromotionDeferred"
	// A planned failover's target Dragonfly replica did not catch up
	// within `spec.dragonfly.plannedFailover.maxSyncWait`, or the wait
	// was ended at once because the source gave no replication position
	// for another reason than refusing the command. With
	// `onSyncTimeout: Proceed` (the default) the takeover goes ahead and
	// `status.plannedFailover.dragonfly.sessions` records `Lost`; with
	// `Fail` the run rolls back before MySQL is promoted.
	EventDragonflySyncTimedOut = "DragonflySyncTimedOut"
	// The sync of a Dragonfly replica with its master could not be proven
	// by replication position before a takeover (a planned failover, a
	// rollout of the active site, or the take-back to the MySQL active
	// site): a site refuses `DFLY REPLICAOFFSET` or `DEBUG REPLICA OFFSET`
	// (no such command, or the operator's ACL user may not run it), or the
	// two report positions in different forms. The replica reports a
	// healthy link to that master, so the operator goes on with
	// `REPLTAKEOVER` alone, which waits for the replica itself and changes
	// nothing when it fails; it never falls back to `REPLICAOF NO ONE`
	// then. Give the operator's Dragonfly user the two commands to get the
	// proof back. Emitted once per run, rollout or take-back.
	EventDragonflySyncUnproven = "DragonflySyncUnproven"
	// A Dragonfly promotion succeeded without `REPLTAKEOVER`: with
	// `REPLICAOF NO ONE` after the takeover failed or was skipped because
	// the old master was unreachable, or because the target held the
	// cache of a master that restarted without it; or the takeover's
	// reply was lost and the target was then observed as master. The
	// target is writable and keeps every key it held. What the old master
	// had written and the target had not received is lost (for a
	// restarted master: what was written to the restarted instance).
	EventDragonflySessionsLost = "DragonflySessionsLost"
	// A Dragonfly site other than the active one reports the master role.
	// The operator reattaches it as a replica, which discards what it
	// holds, only if no replica is attached to it (`connected_slaves=0`),
	// and not while it holds keys and the active site holds none;
	// otherwise it stays out of the active Service until you decide
	// whether its data can be discarded. Repeated at most every 5 minutes
	// per site.
	EventDragonflyStaleMasterDetected = "DragonflyStaleMasterDetected"
	// A stale Dragonfly master on a non-active site with no replica
	// attached (`connected_slaves=0`) was reattached as a replica of the
	// active master.
	EventDragonflyOldSiteReconfigured = "DragonflyOldSiteReconfigured"
	// The active Dragonfly master restarted without the cache, and its
	// replica was not promoted in its place because the operator had seen
	// the replica cut off from the master while the master was still
	// running: its copy is stale by however long that lasted and can hold
	// keys the application has since deleted. The replica is re-attached
	// to the restarted master and takes its content, so with an empty
	// master the cache starts empty. Check why the replica could not reach
	// the master (a NetworkPolicy, a firewall, the replication password).
	EventDragonflyStaleReplicaNotPromoted = "DragonflyStaleReplicaNotPromoted"
	// The Dragonfly master is on another site than the MySQL active site
	// and the operator has waited two minutes to take it over: the
	// Dragonfly replica on the MySQL active site is not linked to the
	// master, is still behind it, or cannot be read (the message says
	// which). The master stays where it is, serving, until the replica is
	// in sync. Emitted once per stall.
	EventDragonflyFollowStalled = "DragonflyFollowStalled"
	// Dragonfly advertises `REPLTAKEOVER` again after a
	// `DragonflyReplTakeoverUnsupported` Warning, typically after an image
	// change.
	EventDragonflyReplTakeoverSupported = "DragonflyReplTakeoverSupported"
	// A Dragonfly site does not advertise `REPLTAKEOVER`. Emergency
	// promotions fall back to `REPLICAOF NO ONE`, which does not preserve
	// session continuity; over an old master that still serves, only for a
	// target that reports stable sync with it. Emitted when the capability
	// probe changes to unsupported; use a Dragonfly image that supports
	// the command.
	EventDragonflyReplTakeoverUnsupported = "DragonflyReplTakeoverUnsupported"
	// A Dragonfly template rollout (a changed pod template) has waited two
	// minutes and changes no StatefulSet until the cause is gone. The
	// message names the state: `NotLinked`, `Behind` or `Unreadable` (the
	// replica to promote before the active site is not in sync with it),
	// `MasterUnknown` (the operator cannot tell which site is the master,
	// or status and the sites disagree), `SiteInFlight` (a site the rollout
	// restarted is not back in sync) or `TakeoverFailed` (`REPLTAKEOVER`
	// keeps failing). The active site keeps its pod: it is restarted only
	// after a takeover moved the master away from it, or when an
	// administrator sets `bloodraven.shipstream.io/dragonfly-restart-in-place`.
	// Emitted once per stall.
	EventDragonflyRolloutStalled = "DragonflyRolloutStalled"
	// An administrator set `bloodraven.shipstream.io/dragonfly-restart-in-place`
	// and the rollout applied the named site's pod template without first
	// moving the Dragonfly master away from it. If the site held the
	// master, its cache is lost.
	EventDragonflyRestartedInPlace = "DragonflyRestartedInPlace"
	// A snapshot-restore upgrade run started: `spec.dragonfly.upgradeStrategy`
	// is `SnapshotRestore` and a site's live StatefulSet runs an image other
	// than `spec.dragonfly.image`. `status.dragonfly.upgrade` records it;
	// the message gives the source and target images. Dragonfly promotions
	// and replication changes pause until the run ends.
	EventDragonflyUpgradeStarted = "DragonflyUpgradeStarted"
	// The active Dragonfly site was removed from the active Service and
	// the operator is saving a snapshot. Cache and session traffic is
	// unavailable until the upgrade completes or fails.
	EventDragonflyUpgradeSnapshotStarted = "DragonflyUpgradeSnapshotStarted"
	// `SAVE` completed on the active Dragonfly master into
	// `spec.dragonfly.snapshot.dir`. The active pod is restarted on the
	// target image next and restores from the snapshot.
	EventDragonflyUpgradeSnapshotCompleted = "DragonflyUpgradeSnapshotCompleted"
	// Every Dragonfly site runs the target image and the active site
	// serves traffic again with its replicas attached.
	EventDragonflyUpgradeSucceeded = "DragonflyUpgradeSucceeded"
	// A Dragonfly snapshot-restore upgrade failed, once per run; the
	// message gives the reason. On `DragonflySnapshotDialFailed`,
	// `DragonflySnapshotSaveFailed`, `UnknownPhase`,
	// `WorkloadSelectorMismatch`, `ActiveWorkloadDeleted`, `SpecChanged`,
	// `DragonflyDisabled` or `TimedOut` the operator restores the active
	// site's traffic label, except that an active the run restarted and
	// that is still loading its snapshot keeps it off until it answers as
	// loaded (the message says so); on `ActiveWorkloadDeleted` it re-creates the
	// active site's StatefulSet. On `ActiveSiteChanged` the upgrade was
	// abandoned because MySQL failed over or a promotion moved the
	// Dragonfly master. `SpecChanged`: `spec.dragonfly` changed during the
	// run, and the operator decides again for the new spec. `TimedOut`: the
	// run had not finished an hour after it started. The run is not
	// restarted while `spec.dragonfly` is unchanged: change it to retry.
	// When every site still runs one image, setting `spec.dragonfly.image`
	// back to it and then forward again also retries; when the sites run
	// different images, that starts a run back to the old image instead.
	EventDragonflyUpgradeFailed = "DragonflyUpgradeFailed"
	// A snapshot-restore upgrade run is needed but waits: `status.activeSite`
	// is empty, a site's StatefulSet is refused for its selector
	// (`WorkloadSelectorMismatch`), a planned failover run or automation
	// hold owns the sites, the Dragonfly master is not on the MySQL active
	// site, or the sites do not run the other `spec.dragonfly` settings
	// (snapshot flags, credentials, service account) yet. Emitted when the
	// cause changes; the run is retried every 10 seconds and starts once
	// the cause clears. No site's image moves meanwhile; the render rolls
	// out the other settings, keeping each site's image.
	EventDragonflyUpgradeDeferred = "DragonflyUpgradeDeferred"
	// A snapshot-restore upgrade run in flight is held and changes nothing
	// in Dragonfly: with no topology manager naming the active site, the
	// failover record carries the very sequence the run started with
	// (`status.dragonfly.upgrade.failoverSequence`) but is not the record
	// it started with (`failoverBaseline`) and names another site than the
	// one the run retained. Two operator processes numbered different
	// failovers alike, so the number does not say which is the later. The
	// run continues, or is abandoned as `ActiveSiteChanged`, once the
	// topology manager names the active site or renumbers its record.
	// Emitted when the cause changes; the run is retried every 2 seconds.
	EventDragonflyUpgradeHeld = "DragonflyUpgradeHeld"
)

// Events: Encryption at rest. On: MysqlFailoverGroup.
const (
	// `spec.encryptionAtRest.enabled` was turned on for a group that is
	// already serving, with `spec.encryptionAtRest.existingData: Refuse`
	// (the default). Existing tablespaces would stay plaintext, so
	// `EncryptionAtRestReady` is `False` with `AdoptionRefused`.
	// `enabled` cannot be turned back off. Restore a backup into a new
	// encrypted group and move the applications to it, or set
	// `existingData: LeavePlaintext` to accept partial coverage.
	EventEncryptionAdoptionRefused = "EncryptionAdoptionRefused"
	// A site's keyring moved to another phase (`Pending`, `Unsealed`,
	// `Escrowed`, `Sealed` or `Failed`); the message gives the old and new
	// phase and the site's status message. A move to `Failed` comes with
	// its own Warning, such as `KeyringEscrowTimedOut` or
	// `KeyringEscrowMissing`.
	EventKeyringPhaseChanged = "KeyringPhaseChanged"
	// A site was unsealed for a `CLONE INSTANCE`: its pod rolls onto a
	// writable keyring so the clone can rewrap the donor's tablespace
	// keys. The site is escrowed and sealed again after the clone.
	EventKeyringUnsealed = "KeyringUnsealed"
	// A site's keyring was not escrowed within `keyring.escrowTimeout`
	// (default `10m`) of being unsealed, and the site goes `Failed` (or
	// stays `Unsealed`, with the timeout in its message, when it records an
	// earlier escrow and has no unseal reason). The
	// site stays unsealed and the operator keeps retrying; the message
	// carries the last reason. See [Keyring not
	// sealed](/docs/operations/runbooks#keyring-not-sealed).
	EventKeyringEscrowTimedOut = "KeyringEscrowTimedOut"
	// A sealed site's escrow Secret, its only copy of its keys, no longer
	// exists, so the site cannot restart. The site goes `Failed`. Do not
	// restart or delete the pod: recreate the Secret from it following
	// [Keyring escrow
	// lost](/docs/operations/runbooks#keyring-escrow-lost).
	EventKeyringEscrowMissing = "KeyringEscrowMissing"
	// A sealed site's escrow Secret, its only copy of its keys, no longer
	// matches the recorded digest. The site goes `Failed`. Do not restart
	// the pod; follow [Keyring escrow
	// lost](/docs/operations/runbooks#keyring-escrow-lost).
	EventKeyringEscrowCorrupt = "KeyringEscrowCorrupt"
	// A site's pod runs a keyring that does not match its escrow Secret,
	// either when it was about to be declared `Sealed` or later, when the
	// pod may be projecting a superseded version. The site goes `Failed`;
	// tablespaces rewrapped under a newer master key will not decrypt.
	// Check which escrow version the site's Deployment projects.
	EventKeyringDigestMismatch = "KeyringDigestMismatch"
	// MySQL reports a writable keyring component on a site the operator
	// considers `Sealed`, so the site is not protected as reported. The
	// site goes `Failed`; check the site's keyring rendering.
	EventKeyringNotReadOnly = "KeyringNotReadOnly"
	// A `Failed` site returned to `Sealed`: its escrow Secret is present
	// and matches the recorded digest, and MySQL confirms it runs that
	// keyring.
	EventKeyringRecovered = "KeyringRecovered"
	// A `Sealed` site's MySQL has no usable InnoDB master key, and its
	// read-only keyring cannot store one: the first encrypted DDL there
	// fails (`ERROR 3185` on a primary, a replica's applier stops with
	// error 1533). Possible only with `coverage.redoLog` and
	// `coverage.undoLog` both off, on a site sealed by an operator release
	// that did not yet check for the key. The site stays `Sealed`; the
	// message names the remedy.
	// See [Sealed site without an InnoDB master
	// key](/docs/configuration/encryption-at-rest#sealed-site-without-an-innodb-master-key).
	EventKeyringMissingInnoDBMasterKey = "KeyringMissingInnoDBMasterKey"
	// A `rotate-keyring` request was refused. For the active primary the
	// annotation is removed: rotate the replicas, run a planned failover,
	// then rotate the former primary. Any other refusal (an ordered
	// update, planned failover or promotion in flight, an unsettled
	// topology, no running topology manager) keeps the annotation and
	// retries every 10 seconds, with one Event per reason.
	EventKeyringRotationRejected = "KeyringRotationRejected"
	// Emergency failover skipped a site whose `UnsealReason` is `Rotation`
	// and promoted another candidate.
	EventKeyringPromotionSkipped = "KeyringPromotionSkipped"
	// Emergency failover refused: every remaining candidate is
	// mid-keyring-rotation. The group stays without a writable primary
	// until the site is `Sealed`.
	EventKeyringPromotionRefused = "KeyringPromotionRefused"
	// A clone into a site waits for its pod to roll onto the writable
	// keyring, and the ordered update did not roll it: the site's MySQL
	// does not answer, so it cannot be fenced, and an unreachable
	// recipient is not rolled (an isolated host can keep
	// serving). The message lists the site's pods with their UIDs, nodes
	// and last reported mysql container state, as diagnostics only. The
	// roll goes ahead once the site answers; the update retries every 30
	// seconds. A site whose every pod refused to initialize an empty data
	// directory on its sealed keyring (a sealed site that lost its PVC) is
	// not held: it is rolled without a fence, unless its MySQL answered in
	// the same attempt. A hold of such a site that clears on the next
	// attempt is expected: a crash-looping pod briefly reports its mysql
	// container running. See [Clone
	// recipients](/docs/operations/failover#clone-recipients).
	EventCloneRecipientRollHeld = "CloneRecipientRollHeld"
)

// Events: Restore. On: MysqlFailoverGroup.
const (
	// Restore Job created.
	EventRestoreStarted = "RestoreStarted"
	// Restore completed (with or without PITR). Not emitted for a partial
	// outcome.
	EventRestoreSucceeded = "RestoreSucceeded"
	// Restore Job failed. Emitted once per Job; PITR failures carry a
	// stable reason in `status.restore.reason`. For `initFromBackup` the
	// message also states the recovery: the group stays out of service (no
	// DNS record, no Service endpoints) and nothing is cloned. If the load
	// had started, empty the target: delete and recreate the group, or
	// delete the group's MySQL pods and PVCs together, wait until the
	// operator has re-created every claim `Bound` and every pod `Running`,
	// then delete the restore Job. With encryption at rest, only delete and
	// recreate the group. If the Job is already gone, the operator creates
	// the next one by itself. `Ready=False` with reason
	// `InitFromBackupFailed` says the same.
	EventRestoreFailed = "RestoreFailed"
	// The active site an `initFromBackup` restore would load into is
	// unreachable or in an unknown state; the restore waits in `Pending`.
	EventRestoreTargetUnavailable = "RestoreTargetUnavailable"
	// mysqld on the site an `initFromBackup` restore loads into was killed
	// while the load ran without InnoDB's redo log, and refuses to start
	// again (`MY-013598` in its log). The data directory is lost and held
	// only this load: delete the group's MySQL pods and PVCs, wait until they
	// are back, then delete the restore Job if there still is one. With
	// encryption at rest, delete the group and create it again instead. The
	// message says which applies and has the command.
	EventRestoreTargetLost = "RestoreTargetLost"
	// The operator could not confirm that a MySQL setting a restore changes
	// for its own run is back at the configured value. After an
	// `initFromBackup` restore, `sync_binlog`, `innodb_flush_log_at_trx_commit`,
	// `local_infile` and InnoDB's redo log, which its load turns off, must be
	// back first: the operator retries, and the group stays out of service
	// until they are. `innodb_redo_log_capacity`, and after an in-place
	// restore `local_infile`, hold nothing up: the message has the statements
	// to run, and a restart of `mysqld` puts them back too. The operator log
	// has the error.
	EventRestoreSettingsNotRestored = "RestoreSettingsNotRestored"
	// A site has the replication channel `bloodraven_pitr`, through which an
	// `initFromBackup` restore replays archived binary logs, but no such
	// restore is in progress. The operator does not start replication on the
	// site or change its source while the channel is there, so a repair of
	// replication waits. A promotion of the site is not held up, and removes
	// the channel. The message has the statements that remove it.
	EventRestoreReplayChannelOrphaned = "RestoreReplayChannelOrphaned"
	// Failed to build restore Job spec, or the `backupRef` backup could
	// not be held for the restore (it is being deleted, or was replaced by
	// another backup of the same name after the restore pinned it; the
	// message says which). PITR render refusals
	// (`PITRArchiveDestinationShared` when
	// `pointInTime.archiveProfileName` resolves to the group's own active
	// PITR destination, `PITRTargetInvalid` for an unparsable or
	// fractional target, a missing or unknown `archiveProfileName`, or an
	// `excludeGtids` entry without a server UUID or longer than 64 KiB
	// canonical, `PITRBackupIdentityUnknown` for a backup with no recorded
	// source identity (no stamp) or a direct S3/PVC source at the root of
	// its store, `PITRBackupFiltered` for a filtered load) also set
	// `status.restore.reason`. `PITRBackupAfterTarget` is not raised here:
	// the restore Job checks the target against the dump itself. A cause
	// inside `spec.initFromBackup`, which is fixed at creation, names the
	// recreate remedy (delete the group and create it again with the
	// corrected block); a `restoreInPlace` cause names the edit.
	EventRestoreBuildFailed = "RestoreBuildFailed"
)

// Events: Point-in-time replay results. On: MysqlFailoverGroup, MysqlBackupVerification.
const (
	// `allowPartial` replayed to the archive head because nothing is
	// archived at or after the requested target (`pointInTime.outcome:
	// Partial`: `status.restore.provenance.pointInTime` on a group,
	// `status.pointInTime` on a verification). Names the requested target
	// and the newest replayed commit time.
	EventPITRReplayTruncated = "PITRReplayTruncated"
	// The replay excluded N archived transactions committed before the
	// target that are outside the target history
	// (`pointInTime.excludedDivergentTransactionCount`).
	EventPITRDivergentHistoryExcluded = "PITRDivergentHistoryExcluded"
	// An excluded transaction on the target history precedes a replayed
	// one: "excluded `<set>` precedes replayed transactions on the target
	// history; their GTIDs were skipped but later row images may carry
	// their effects; the result is not certified for them".
	EventPITROnHistoryTransactionsExcluded = "PITROnHistoryTransactionsExcluded"
)

// Events: In-place restore. On: MysqlFailoverGroup.
const (
	// A new in-place restore was accepted and entered `Preflight`; the
	// message gives the scope and confirm.
	EventRestoreInPlaceStarted = "RestoreInPlaceStarted"
	// The in-place restore Job was created against the active site; the
	// run is `Restoring`.
	EventRestoreInPlaceJobCreated = "RestoreInPlaceJobCreated"
	// The restore Job succeeded and the load is complete; the operator
	// lifts the fence (`Resuming`) and then marks the run `Succeeded`.
	EventRestoreInPlaceLoaded = "RestoreInPlaceLoaded"
	// The in-place restore finished `Succeeded`, and
	// `status.restoreInPlace.confirmTokenUsed` records the confirm it ran
	// with. After a full-instance restore the peers are recloned from the
	// restored primary next.
	EventRestoreInPlaceSucceeded = "RestoreInPlaceSucceeded"
	// The run's restore Job failed; the run ends `Failed` with the Job's
	// failure in the message. The confirm the Job ran with is used
	// (`confirmTokenUsed`), so bump `confirm` to retry. A full-instance
	// loader failure keeps the primary and peers fenced until repair or
	// explicit dataset acceptance.
	EventRestoreInPlaceFailed = "RestoreInPlaceFailed"
	// The run ends `Failed` with nothing restored because the request was
	// refused: the spec is invalid (for example more than one
	// `loadOptions.includeSchemas` entry) or the operator account lacks
	// privileges a full-instance restore needs (the message names them;
	// re-checked about once a minute). The confirm is not consumed, so a
	// fixed spec runs with the same `confirm`. Neither is it for a request
	// made before the group's `initFromBackup` restore has succeeded, which
	// starts by itself after that. Also emitted when the scope
	// was edited after the run was accepted and before its Job was
	// created: that confirm authorised the accepted scope only and is
	// used, so bump `confirm` to restore with the new scope.
	EventRestoreInPlaceRejected = "RestoreInPlaceRejected"
	// The run could not be turned into a restore Job: the restore
	// credentials Secret or the restore Job spec could not be built (for
	// example a `backupRef` whose profile is gone or moved to another
	// backend), or the `backupRef` backup could not be held for the run (it
	// is gone, not `Succeeded`, being deleted, or was replaced by another
	// backup of the same name; checked in `Preflight`, before anything is
	// fenced, and again before the Job is created). The run ends `Failed`
	// with nothing restored. The confirm counts as used, in `Preflight` too,
	// so a backup that appears or finishes later under the name never
	// starts the restore by itself: bump `confirm` to retry, once the
	// source is usable (for a backup, `Succeeded` and not being deleted).
	EventRestoreInPlaceBuildFailed = "RestoreInPlaceBuildFailed"
	// The run ends `Failed` before its restore Job was created, and
	// nothing was restored, because `spec.restoreInPlace` was removed,
	// `confirm` was changed to a value that does not advance past the
	// run's own, or a site was added to `spec.sites` after the restore was
	// accepted. A removal leaves the confirm unused, so applying the
	// request again runs it; a site added makes the run start again with
	// the current peers. A confirm moved back uses the run's confirm, so
	// neither value starts anything: set a newer `confirm` to restore.
	EventRestoreInPlaceCanceled = "RestoreInPlaceCanceled"
	// `spec.restoreInPlace` was removed while its restore Job runs; the
	// fence and guards hold until the Job finishes.
	EventRestoreInPlaceSpecRemoved = "RestoreInPlaceSpecRemoved"
	// The run's restore Job disappeared before its outcome was seen; the
	// run ends `Failed` with the outcome unknown.
	EventRestoreInPlaceJobLost = "RestoreInPlaceJobLost"
	// A Job with the in-place restore name from an earlier request is
	// still running, so this run waits for it to finish instead of
	// deleting a destructive restore in flight. Repeated until it
	// finishes.
	EventRestoreInPlaceJobBusy = "RestoreInPlaceJobBusy"
	// A finished Job with the in-place restore name, left by an earlier
	// request, was deleted so this run can create its own.
	EventRestoreInPlaceStaleJobRemoved = "RestoreInPlaceStaleJobRemoved"
	// `spec.restoreInPlace.confirm` advanced before the restore Job was
	// created; the Job runs under the new confirm, recorded in
	// `status.restoreInPlace.runConfirm`.
	EventRestoreInPlaceConfirmRebound = "RestoreInPlaceConfirmRebound"
	// `spec.restoreInPlace.confirm` changed while the run's restore Job is
	// running; the Job is never interrupted. A newer confirm starts its
	// own run once this one is terminal, and one that does not advance
	// past it starts nothing. Repeated while the Job runs.
	EventRestoreInPlaceConfirmDeferred = "RestoreInPlaceConfirmDeferred"
	// After an in-place restore ended, `spec.restoreInPlace.confirm` was
	// changed to a value that is not an RFC 3339 timestamp, so no new run
	// starts and the previous terminal status stays. Set `confirm` to a
	// valid timestamp newer than `status.restoreInPlace.confirmTokenUsed`.
	// Admission refuses such a value, so only an object stored before that
	// rule reaches it.
	EventRestoreInPlaceConfirmIgnored = "RestoreInPlaceConfirmIgnored"
	// The restore credentials Secret could not be refreshed while the
	// run's restore Job exists. The Job is left running; the refresh is
	// retried on the next pass.
	EventRestoreInPlaceCredsRefreshFailed = "RestoreInPlaceCredsRefreshFailed"
	// A new in-place restore (bumped `confirm`) has not started because
	// the previous restore's reclone queue is not settled yet: its Job's
	// pods may still be running, or the primary is briefly unreadable (at
	// most ten minutes). `status.restoreInPlace` still shows the previous
	// run.
	EventRestoreInPlaceDeferredPreviousQueue = "RestoreInPlaceDeferredPreviousQueue"
	// A full-instance in-place restore set `offline_mode=ON` on the
	// primary and verified that no client session from before the fence
	// remains; the restore Job is created next.
	EventRestoreOfflineFenceApplied = "RestoreOfflineFenceApplied"
	// The operator account lacks `SYSTEM_USER`, so it could not kill the
	// named `SYSTEM_USER` accounts' sessions when the fence went up. They
	// stay connected during the restore.
	EventRestoreOfflineFenceSessionsKept = "RestoreOfflineFenceSessionsKept"
	// The restore finished and `offline_mode` on the primary is back to
	// its prior value.
	EventRestoreOfflineFenceReleased = "RestoreOfflineFenceReleased"

	// The loader write-ahead keeps the primary fenced until a full-instance
	// repair or explicit dataset acceptance.
	EventRestoreInPlaceDamagedPrimaryFenced = "RestoreInPlaceDamagedPrimaryFenced"

	// An administrator accepted the fenced dataset and the operator verified
	// that the loader and peer receivers stopped.
	EventRestoreInPlaceDamagedPrimaryReleased = "RestoreInPlaceDamagedPrimaryReleased"
	// The operator could not put `offline_mode` back after the restore; it
	// retries. Applications without `CONNECTION_ADMIN` cannot connect
	// until it succeeds.
	EventRestoreOfflineFenceReleaseFailed = "RestoreOfflineFenceReleaseFailed"
	// A full-instance restore stopped the replication receiver of every
	// queued peer in Fencing, before creating its Job.
	EventRestorePeerReplicationStopped = "RestorePeerReplicationStopped"
	// A peer's receiver was stopped before it received every transaction
	// the primary committed before the fence (it was connecting, or did
	// not catch up within 30 s). The message names the missing GTIDs; the
	// peer keeps its pre-restore data without them.
	EventRestorePeerReplicationStoppedBehind = "RestorePeerReplicationStoppedBehind"
	// The receivers of the peers could not be verified stopped within two
	// minutes (unreachable peer, refused `STOP`). The run ends `Failed`
	// without a Job, nothing was restored, the confirm is consumed, and
	// the peers resume.
	EventRestoreInPlacePeerStopFailed = "RestoreInPlacePeerStopFailed"
)

// Events: Peer reclones after an in-place restore. On: MysqlFailoverGroup.
const (
	// The in-place restore's reclone queue requested the reclone of its
	// next peer.
	EventRestoreRecloneRequested = "RestoreRecloneRequested"
	// A newer full-instance restore was accepted; the old queue's reclone
	// request that had not started was withdrawn.
	EventRestoreRecloneWithdrawn = "RestoreRecloneWithdrawn"
	// A queued peer was recloned from the restored primary and left the
	// queue.
	EventRestoreRecloneSucceeded = "RestoreRecloneSucceeded"
	// A queued peer's reclone failed, or did not start within ten minutes.
	// The site stays queued; the other queued sites go first and it is
	// retried after a minute.
	EventRestoreRecloneFailed = "RestoreRecloneFailed"
	// Every peer of the in-place restore has been recloned;
	// `status.restoreReclones` is cleared.
	EventRestoreReclonesDrained = "RestoreReclonesDrained"
	// The in-place restore that armed the queue did not succeed and left
	// the primary unchanged: it never created its Job, or every pod of its
	// Job terminated and the primary's `gtid_executed` still equals
	// `status.restoreReclones.fencedGtidExecuted`. The peers resume
	// replicating and are eligible for promotion again.
	EventRestoreReclonesDiscarded = "RestoreReclonesDiscarded"
	// A restore that had replaced an earlier restore's reclone queue ended
	// without changing the primary. The earlier queue drains again.
	EventRestoreReclonesRestored = "RestoreReclonesRestored"
	// A full-instance loader may have changed the primary. Every peer,
	// including the sites of a replaced queue, keeps its pre-restore
	// dataset with its replication receiver stopped. Repair the primary
	// or explicitly accept the inspected dataset before draining the queue.
	EventRestoreReclonesHeld = "RestoreReclonesHeld"
	// A queued site became the primary (a manual promotion; a planned
	// failover refuses a queued target) before it was recloned. It keeps
	// its pre-restore data and the rest of the queue is dropped.
	EventRestoreReclonesAbandoned = "RestoreReclonesAbandoned"
)

// Events: PITR archiving. On: MysqlFailoverGroup.
//
// The archive identity reasons are refusals, not transient errors: they do not
// clear by themselves. They are listed in [Archive
// identity](/docs/backup-and-restore/backup-restore#archive-identity).
//
// Divergent rows in a site's manifest (archived transactions its server no
// longer has, for example the tail an old primary archived before it was
// recloned) are evidence for restores, not an archiver error. They fire no
// Event and leave the condition `True`; its message lists them, for example
// `Every site reports a running archiver with a ready store and no error;
// iad: 1 divergent row (...)`. Only a server that could issue those GTIDs
// again is an error: its sidecar reports `reissuableGtids`, and the condition
// turns `False` with reason `ArchiverError` ([Reissue
// risk](/docs/backup-and-restore/pitr-history-repair#reissue-risk)).
//
// A `PITRArchiveNotReady` → `PITRArchiveRecovered` pair is expected, not an
// incident, when:
//
//   - A pod takes more than 60 s to come back during a rollout or node move
//     (`SidecarUnreachable`), for example while an RWO volume detaches and
//     reattaches.
//   - A new group's pods, or a bootstrapped site, take more than 5 minutes to
//     start answering (`SidecarUnreachable`).
//   - A pod keeps running without the PITR configuration after its Deployment
//     rolled, or a site has still not rolled onto it 30 minutes after its
//     rollout was first seen pending (`ArchiverDisabled`). While PITR is being
//     enabled, a site whose ordered update is pending, whose Deployment the
//     operator has not written yet, or whose old pod is still being replaced
//     (also under `Recreate`) reports `Unknown`/`AwaitingRollout` with no
//     Event, the old primary too while it waits for its turn after the
//     handoff.
//   - MySQL takes more than about a minute to accept connections after a pod
//     start, for example during a long InnoDB crash recovery (`ArchiverError`,
//     `role check: ...`).
//
// Two failed archiver scans in a row (about 2 minutes at the default 60 s scan
// interval) also produce a pair if the third scan succeeds. Alert on a
// `PITRArchiveNotReady` without a following `PITRArchiveRecovered` within,
// say, 10 minutes, or on the condition itself.
const (
	// The `PITRArchiveReady` condition entered `False` (from absent,
	// `Unknown` or `True`). The message reads "PITRArchiveReady is False
	// (<reason>): <message>", with the reason (`ArchiveStoreInitFailed`,
	// an archive identity refusal such as `ArchiveLegacy`,
	// `ArchiveForeign`, `ArchiveCopy`, `ArchiveDescriptorMissing`,
	// `ArchiveEncryptionMismatch`, `ArchiveKeyMismatch`,
	// `ArchiveVersionUnsupported`, `ArchiveStoreUnsupported` or
	// `ArchiveUnsafeHistory`, then `ArchiverError`, `SidecarOutdated`,
	// `ArchiverDisabled`, `SidecarUnreachable`) and every affected site.
	// Not repeated while the condition stays `False`, even if the reason
	// changes, and not re-fired by an operator restart.
	EventPITRArchiveNotReady = "PITRArchiveNotReady"
	// The `PITRArchiveReady` condition returned from `False` to `True`
	// after 2 clean poll rounds: "PITRArchiveReady is True again: every
	// site reports a running archiver with a ready store and no error".
	EventPITRArchiveRecovered = "PITRArchiveRecovered"
	// Edge-triggered on entering `PITRArchiveReady=False` /
	// `ArchiveUnsafeHistory`: a site persisted its history-integrity
	// marker after an out-of-band change (`SET GLOBAL`, a hand-edited
	// my.cnf): such options in `spec.mysqlConf` are refused instead
	// (`PITRMysqlConfRefused`). Fires in addition to
	// `PITRArchiveNotReady`. The marker removes every restore target that
	// needs that site's bytes, including targets before the violation.
	// Remedy: undo the change, new prefix plus full backup ([Unsafe
	// history
	// marker](/docs/backup-and-restore/pitr-history-repair#unsafe-history-marker)).
	EventPITRArchiveUnsafeHistoryDetected = "PITRArchiveUnsafeHistoryDetected"
	// The active site changed to a site whose server could reissue GTIDs
	// its archive already holds: its manifest has divergent or quarantined
	// rows with transactions the server no longer has, issued under the
	// `server_uuid` it still has (a data directory restored or reset
	// without a clone, or a clone by a release that kept the recipient's
	// `server_uuid`). The message lists them; a sidecar that has not
	// reported that verdict warns on the row counts instead. Its new
	// writes reuse those GTIDs: start a new archive prefix and take a full
	// backup ([Reissue
	// risk](/docs/backup-and-restore/pitr-history-repair#reissue-risk)).
	EventPITRArchiveReissueRiskDetected = "PITRArchiveReissueRiskDetected"
	// A reclone started although the recipient's binary log tail was not
	// confirmed archived: before CLONE wipes a site's binary logs the
	// operator rotates them and waits up to 2 minutes for the site's
	// sidecar to archive the sealed tail. The message names the site and
	// why the wait ended (the sidecar did not answer, the rotation was
	// not acknowledged, the archiver was still uploading or could not
	// upload). A point-in-time restore whose window needs transactions
	// only that tail held refuses `PITRArchiveGap`. Not emitted when PITR
	// is not enabled.
	EventPITRArchiveTailNotArchived = "PITRArchiveTailNotArchived"
	// While PITR is enabled, group or site `spec.mysqlConf` sets an option
	// that breaks PITR replay (a replication or binlog filter,
	// `binlog_format≠ROW`, `binlog_row_image≠FULL`). The option is left
	// out of the rendered my.cnf and `PITRMysqlConfAccepted` is `False` /
	// `PITRUnsafeSettingRefused`; fires once per refused set. Remove the
	// option from `spec.mysqlConf`.
	EventPITRMysqlConfRefused = "PITRMysqlConfRefused"
)

// Events: PITR archive encryption bindings. On: MysqlFailoverGroup, MysqlStandbyCluster.
//
// Events for the [archive encryption
// bindings](/docs/backup-and-restore/backup-encryption#archive-encryption-bindings)
// of a group and of a standby (condition `PITRArchiveBindingReady`). On a
// `MysqlStandbyCluster` the key source is `spec.source.decryption` and a
// binding is proven by the standby's own scan.
const (
	// A binding became `Bound` by sidecar proof or a check Job, or, on a
	// standby, by a scan that verified the archive's descriptor. Not
	// emitted when status-loss recovery rebuilds a binding; watch for the
	// `pitr archive binding changed` (or `standby pitr archive binding
	// changed`) log line with `cause=recovery` instead ([log
	// schema](/docs/observability/log-schema)).
	EventPITRArchiveBound = "PITRArchiveBound"
	// A binding was released. A group deletes its key snapshots; a
	// standby keeps them, labelled
	// `bloodraven.shipstream.io/pitr-binding-released=true`, and names
	// them (or says that nothing matched).
	EventPITRArchiveBindingReleased = "PITRArchiveBindingReleased"
	// A profile in archive use, or a standby's `spec.source.decryption`,
	// has encryption that differs from its `Bound` binding. Pods, and what
	// a standby reads, are unchanged. Edge-triggered.
	EventPITRArchiveEncryptionChangeRefused = "PITRArchiveEncryptionChangeRefused"
	// A profile in archive use, or a standby's `spec.source.decryption`,
	// has passphrase bytes that differ from its `Bound` binding's key
	// snapshot (rotation, alias, rename while PITR was off, an edited DR
	// Secret). Pods, and what a standby reads, are unchanged.
	// Edge-triggered.
	EventPITRArchiveKeyChangeRefused = "PITRArchiveKeyChangeRefused"
	// The profile's (or the standby's decryption) Secret or key is gone;
	// the snapshot still serves. On a standby the binding condition turns
	// `False/KeySourceRemoved`, because a restore reading that Secret would
	// have no key.
	EventPITRArchiveKeySourceRemoved = "PITRArchiveKeySourceRemoved"
	// A `Bound` binding's key snapshot is missing and cannot be reproduced
	// ("Secret `<s>` held the accepted key of archive `<id>`: restore it
	// from a backup of it, ..."), or is present but no longer passes the
	// check of the accepted key ("... do not delete it, it may hold the
	// only copy of that key; ..."). MySQL keeps running; the archiver
	// fails closed. A standby reads with `spec.source.decryption` meanwhile
	// and publishes no archive window unless that verifies; it never
	// re-creates the snapshot.
	EventPITRArchiveKeyMaterialLost = "PITRArchiveKeyMaterialLost"
	// A key snapshot's acceptance annotation is malformed; it is never
	// used for recovery and never deleted.
	EventPITRArchiveKeySnapshotReadFailed = "PITRArchiveKeySnapshotReadFailed"
	// A release annotation is malformed or its `confirm` is not the
	// object's name; the annotation is removed.
	EventPITRArchiveBindingReleaseRejected = "PITRArchiveBindingReleaseRejected"
	// A destination in use gets no binding because 16 entries that stay
	// (`Bound`, or used by a target) exist, or status-loss recovery found
	// more accepted snapshots than free slots.
	EventPITRArchiveBindingLimitReached = "PITRArchiveBindingLimitReached"
)

// Events: PITR archive encryption bindings of a group. On: MysqlFailoverGroup.
const (
	// The group has encryption at rest and archives binary logs through a
	// backup profile without `spec.backup.profiles[].encryption`. The
	// archive holds the plaintext of the binary logs, so it is protected
	// only by what the store provides. Raised when the combination
	// appears; the `EncryptionAtRestReady` condition's message carries it
	// afterwards.
	EventPITRArchiveNotEncrypted = "PITRArchiveNotEncrypted"
	// A binding was refused (check Job or correlated sidecar refusal), a
	// write target is not eligible (`ArchiveForeign`/`ArchiveCopy`), or
	// site Deployments without a decodable render annotation are deferred
	// until a check verifies (the message names only those: "Deployments
	// `<names>` are not updated until the archive accepts a key: ...").
	// Check refusals name the role: "... reported by the writer check of
	// ..." or "... reported by the reader check of ...".
	EventPITRArchiveBindingRefused = "PITRArchiveBindingRefused"
	// A release annotation names a binding still in use; retried every
	// minute.
	EventPITRArchiveBindingReleaseRefused = "PITRArchiveBindingReleaseRefused"
	// A deleted key snapshot was re-created under the same name from
	// matching live bytes; no roll. Not emitted when another object of
	// that name appeared first. A standby never re-creates one: it reports
	// `KeyMaterialLost`.
	EventPITRArchiveKeySnapshotRecreated = "PITRArchiveKeySnapshotRecreated"
)

// Events: Backup and verification scheduling. On: MysqlFailoverGroup.
const (
	// Schedule references an unknown backup profile. Admission refuses
	// such a schedule, so only an object stored before that rule reaches
	// it.
	EventBackupScheduleInvalid = "BackupScheduleInvalid"
	// The schedule's profile is
	// [read-only](/docs/backup-and-restore/backup-encryption#read-only-profiles)
	// (an unfinished `initFromBackup` archive profile, or a destination
	// whose binding is foreign or refused `ArchiveForeign`/`ArchiveCopy`,
	// or the archive profile of a succeeded `initFromBackup` restore whose
	// destination has no binding): no CronJob is rendered. Once per
	// change.
	EventBackupScheduleRefused = "BackupScheduleRefused"
	// Retry scheduled for a failed backup.
	EventBackupRetryScheduled = "BackupRetryScheduled"
	// Existing deterministic retry name has different lineage; emitted
	// when the schedule's `retryConflict` status marker changes. Only that
	// retry is skipped while other schedules and rollups continue.
	EventBackupRetryConflict = "BackupRetryConflict"
	// An encrypted backup profile's passphrase Secret is missing, lacks
	// the configured key (default `passphrase`), holds an empty value, or
	// holds a passphrase shorter than 32 bytes; the message names the
	// profile and the problem. While the Secret or key is missing, backups
	// of the profile wait `Pending` with `PassphraseSecretMissing`. A
	// short passphrase only warns: backups keep using it, so replace it
	// with a long random value.
	EventBackupEncryptionInvalid = "BackupEncryptionInvalid"
	// `spec.backup.pitr.enabled` is `true` but
	// `spec.backup.pitr.profileName` is empty or names no entry in
	// `spec.backup.profiles`. Binlog archiving stays disabled and
	// `PITRArchiveReady` reports `ArchiverDisabled` with a detail naming
	// `profileName` and why; set `profileName` to
	// an existing profile. Admission refuses both, so only an object
	// stored before that rule reaches it.
	EventBackupPITRInvalid = "BackupPITRInvalid"
	// A backup profile sets `verification.enabled: true` but leaves
	// `verification.schedule` empty, so no verification CronJob is created
	// for it. Set a schedule or disable verification. Admission refuses
	// it, so only an object stored before that rule reaches it.
	EventVerificationScheduleInvalid = "VerificationScheduleInvalid"
)

// Events: Credentials and secrets. On: MysqlFailoverGroup.
const (
	// Failed to reconcile MySQL users.
	EventCredentialReconcileFailed = "CredentialReconcileFailed"
	// Referenced Secret not found.
	EventSecretNotFound = "SecretNotFound"
	// A credential Secret is missing a required key, has an empty
	// `username` or `password`, sets only one of `MYSQL_REPLICATION_USER` and
	// `MYSQL_REPLICATION_PASSWORD`, or names the operator account in
	// `MYSQL_REPLICATION_USER` with a different `MYSQL_REPLICATION_PASSWORD`;
	// the message names the Secret and key.
	EventSecretMissingKey = "SecretMissingKey"
	// A `credentialsSecretName` the group references for S3 storage is
	// missing, or lacks a non-empty `AWS_ACCESS_KEY_ID` or
	// `AWS_SECRET_ACCESS_KEY`; the message names each Secret and key.
	// `S3CredentialsReady` is `False`, and backup, restore and cleanup
	// Jobs fail because they do not fall back to ambient cloud
	// credentials. Add both keys to the Secret. The
	// `initFromBackup.source.s3` Secret is checked only until the
	// bootstrap restore succeeds; after that it can be deleted.
	EventS3CredentialsIncomplete = "S3CredentialsIncomplete"
	// A `credentialsSecretName` a GCS backup profile names is missing, or
	// its `credentials.json` is empty or not a service account key (a
	// user's credentials or an external account configuration are refused);
	// the message names each Secret.
	// `GCSCredentialsReady` is `False`, and that profile's backup, restore,
	// verification and cleanup Jobs fail (and its PITR archiver, when it
	// holds the archive, stops archiving) because a Secret is never
	// replaced by Workload Identity. Add the service account key to the
	// Secret, or remove `credentialsSecretName` to use Workload Identity.
	EventGCSCredentialsIncomplete = "GCSCredentialsIncomplete"
	// A `credentialsSecretName` an Azure Blob backup profile or restore
	// source names is missing, or has neither or both of a non-empty
	// `AZURE_STORAGE_KEY` and `AZURE_STORAGE_SAS_TOKEN`; the message names
	// each Secret. `AzureBlobCredentialsReady` is `False`, and that
	// profile's Jobs fail (and its PITR archiver, when it holds the
	// archive, stops archiving) because a Secret is never replaced by
	// Workload Identity. Keep exactly one of the two keys, or remove
	// `credentialsSecretName` to use Workload Identity.
	EventAzureBlobCredentialsIncomplete = "AzureBlobCredentialsIncomplete"
	// A Secret named in `spec.imagePullSecrets` or
	// `spec.backup.imagePullSecrets` is missing from the group's namespace,
	// or its type is neither `kubernetes.io/dockerconfigjson` nor
	// `kubernetes.io/dockercfg`, so the kubelet cannot pull with it. The
	// message names the field, each Secret and its problem. Advisory only:
	// the operator renders the pods anyway, and a pod that has to pull an
	// image from a registry only that Secret grants waits in
	// `ImagePullBackOff`. Create or fix the Secret under that name.
	EventImagePullSecretInvalid = "ImagePullSecretInvalid"
	// The one-time credential encoding check found an operator-managed
	// account (operator, app, readonly, monitor, backup or the replication
	// account) whose Secret password contains a backslash, and whose
	// stored password it could not prove to be either the Secret's or the
	// form an older operator stored under `NO_BACKSLASH_ESCAPES` (every
	// backslash doubled): the password was changed by hand, the account is
	// missing or uses another authentication plugin, or its hash has more
	// rounds than the operator computes. The message names the account
	// and the reason, never a value. The operator writes nothing to the
	// account and does not retry until the Secret or the active site
	// changes; set the password by hand (see the credentials page). Once
	// per account per check.
	EventCredentialEncodingNotRepaired = "CredentialEncodingNotRepaired"
)

// Events: Operator lifecycle and license. On: MysqlFailoverGroup.
const (
	// Graceful shutdown started or completed.
	EventGracefulShutdown = "GracefulShutdown"
	// A presented token newly verified offline. Also used when a valid
	// token's update period has already ended (perpetual state).
	EventLicenseVerified = "LicenseVerified"
	// A presented token failed offline verification. Operator behavior is
	// unchanged.
	EventLicenseInvalid = "LicenseInvalid"
	// The installed CRDs have fields or values this operator does not
	// know: they are from a newer release. Expected between the two steps
	// of an upgrade (CRDs first, then the chart) and after a rollback of
	// the operator alone; the message lists what differs. Recorded once
	// per group for each operator start. See
	// [The operator's check at start](/docs/operations/upgrade-policy#the-operators-check-at-start).
	EventNewerCRDDetected = "NewerCRDDetected"
)

// Events: Backup lifecycle. On: MysqlBackup.
const (
	// Backup Job created.
	EventBackupStarted = "BackupStarted"
	// Backup completed successfully.
	EventBackupSucceeded = "BackupSucceeded"
	// Backup Job failed, or it succeeded at a destination other than the
	// recorded `status.artifactStorage` (`Ready=False/DestinationMismatch`).
	EventBackupFailed = "BackupFailed"
	// Completion logs are unavailable, missing, or disagree with the Job.
	// Check `MetadataComplete`; a recovered location remains usable, while
	// `DestinationUnavailable` keeps `Ready=False`.
	EventBackupMetadataIncomplete = "BackupMetadataIncomplete"
	// Backup encryption status repaired from its producing Job's launch
	// configuration.
	EventEncryptionAttributionCorrected = "EncryptionAttributionCorrected"
	// Active site changed while a backup was in progress.
	EventInFlightFailover = "InFlightFailover"
	// The backup was created with no PITR archive stamp
	// (`status.pitrArchiveID` empty), so it is no point-in-time baseline:
	// the site renders disagree or one is unreadable (a backup of a
	// profile other than the active PITR profile, which does not wait for
	// the roll), or the render is deferred (any site Deployment lacks a
	// decodable render while the write binding is not
	// `Bound`/`Establishing`: the pre-v1.7.0 deferral, which a backup of
	// the active profile does not wait for). The message says why; when
	// the renders disagree it also names Deployments of sites no longer in
	// `spec.sites` ("... belong to sites no longer in spec.sites and are
	// never re-rendered: scale them to zero or delete them").
	EventPITRArchiveStampSkipped = "PITRArchiveStampSkipped"
	// Retention kept a backup past its window because a verification, or
	// a restore (`initFromBackup` or `restoreInPlace` with `backupRef`),
	// is reading it. The message names the verifications and the restoring
	// groups.
	EventRetentionDeferred = "RetentionDeferred"
	// Retention would delete this backup, and keeps it because its
	// `spec.retentionPolicy` is `Keep` (`KeptPastRetention=True`). Emitted
	// once, when the condition turns True; the message gives the profile's
	// rules and says that setting `retentionPolicy: Profile` deletes the
	// backup.
	EventKeptPastRetention = "KeptPastRetention"
	// A Job named `mysqlbackup-<backup>` exists but is not owned by this
	// `MysqlBackup` (a Job orphaned by an earlier backup of the same name,
	// or an older operator's cleanup Job for a backup named `<backup>`
	// minus `-cleanup`). The backup waits in `Pending` with
	// `Ready=False/BackupJobConflict`, never adopts that Job, and fails
	// with `PendingTimedOut` after 30 minutes if it is still there.
	// Emitted once on entering the wait.
	EventBackupJobConflict = ReasonBackupJobConflict

	// A new backup waits while its source might hold partial restore data.
	EventRestoreDamagedPrimary = ReasonRestoreDamagedPrimary

	// No site qualifies as the backup's source (unreachable, not
	// replicating, or lagging beyond `maxLagSecondsForSource`). The backup
	// waits in `Pending` with `Ready=False/WaitingForHealthySource` and
	// retries. Emitted once on entering the wait.
	EventWaitingForHealthySource = ReasonWaitingForHealthySource
	// Terminal: no healthy source appeared within 30 minutes, or a pinned
	// `spec.sourceSite` cannot be used. The backup is `Failed` with
	// `Ready=False/NoHealthySource`.
	EventNoHealthySource = ReasonNoHealthySource
	// Terminal: the backup waited longer than 30 minutes for anything
	// other than a healthy source. The backup is `Failed` with
	// `Ready=False/PendingTimedOut`; the message reads `pending for
	// <duration> (<pending reason>): <message>`.
	EventPendingTimedOut = ReasonPendingTimedOut
	// The backup's profile is
	// [read-only](/docs/backup-and-restore/backup-encryption#read-only-profiles)
	// for this group (the `initFromBackup` archive profile before the
	// restore succeeds or without a binding, or a destination whose
	// binding names another group or was refused
	// `ArchiveForeign`/`ArchiveCopy`). The backup is `Failed` with
	// `Ready=False/ProfileReadOnly` and writes nothing.
	EventProfileReadOnly = ReasonProfileReadOnly
	// A backup of the active PITR profile waits while the site Deployments
	// roll onto a new archive render, so it can become that archive's
	// baseline. The backup waits in `Pending` with
	// `Ready=False/PITRArchiveRolloutPending` and fails with
	// `PendingTimedOut` after 30 minutes. Emitted once on entering the
	// wait.
	EventPITRArchiveRolloutPending = ReasonPITRArchiveRolloutPending
	// The Secret the encrypted backup would use as its dump-key snapshot
	// (`mysqlbackup-<backup>-dump-key-<uid>`) exists but is not labelled
	// as this backup's snapshot. The backup waits in `Pending` with
	// `Ready=False/DumpKeySnapshotConflict` and fails with
	// `PendingTimedOut` after 30 minutes; delete or rename that Secret.
	// Emitted once on entering the wait.
	EventDumpKeySnapshotConflict = ReasonDumpKeySnapshotConflict
	// The encrypted profile's `encryption.passphraseSecretKeyRef` Secret
	// is missing, or its key is missing or empty, so no dump-key snapshot
	// can be taken. The backup waits in `Pending` with
	// `Ready=False/PassphraseSecretMissing` and fails with
	// `PendingTimedOut` after 30 minutes. Emitted once on entering the
	// wait.
	EventPassphraseSecretMissing = ReasonPassphraseSecretMissing
	// Terminal: the profile's owned claim `mysql-<group>-backup-<profile>`
	// has another StorageClass than `pvc.provisioned.storageClassName`, or
	// requests less than `pvc.provisioned.size` (the claim was created for
	// an earlier profile of the same name). The backup is `Failed` with
	// `Ready=False/BackupStorageMismatch` and never writes to that claim;
	// delete the claim or restore the profile's values.
	EventBackupStorageMismatch = ReasonBackupStorageMismatch
	// The profile's owned claim requests more than `pvc.provisioned.size`,
	// for example after it was expanded out of band. The backup uses it.
	// Emitted when a backup's Job is created.
	EventBackupStorageExpansionAccepted = "BackupStorageExpansionAccepted"
)

// Events: Backup and verification setup. On: MysqlBackup, MysqlBackupVerification.
const (
	// The referenced `MysqlFailoverGroup` does not exist. The
	// `MysqlBackup` is `Failed` with `Ready=False/GroupNotFound`, or the
	// `MysqlBackupVerification` is `Failed` with
	// `Verified=False/GroupNotFound`.
	EventGroupNotFound = ReasonGroupNotFound
	// The named backup profile is not in the group's
	// `spec.backup.profiles`. A `MysqlBackup` without a Job yet is
	// `Failed` with `Ready=False/ProfileNotFound`; a
	// `MysqlBackupVerification` is `Failed` with
	// `Verified=False/ProfileNotFound`.
	EventProfileNotFound = ReasonProfileNotFound
	// The operator could not build the Job spec. On a `MysqlBackup` the
	// backup is `Failed` with `Ready=False/BuildJobFailed`, also when the
	// backup Job is gone mid-run and a replacement built from the current
	// profile would not write to the destination recorded at launch. On a
	// `MysqlBackupVerification` the run is `Failed` with
	// `Verified=False/BuildJobFailed`; a PITR refusal uses its refusal
	// token as the reason instead.
	EventBuildJobFailed = ReasonBuildJobFailed
)

// Events: Artifact cleanup. On: MysqlBackup.
const (
	// Cleanup Job created for backup artifact.
	EventArtifactCleanupStarted = "ArtifactCleanupStarted"
	// Artifact removed; the message gives the object count.
	EventArtifactCleanupSucceeded = "ArtifactCleanupSucceeded"
	// Cleanup found nothing at the recorded destination; the finalizer is
	// released.
	EventArtifactCleanupNothingFound = "ArtifactCleanupNothingFound"
	// A cleanup Job failed, once per Job. The `ArtifactCleanup` condition
	// names the cause; a new Job runs after 5 minutes (transient) or 30
	// minutes (refusal), and the finalizer blocks deletion until one
	// succeeds. Counted by
	// `bloodraven_backup_artifact_cleanup_failures_total`.
	EventArtifactCleanupFailed = "ArtifactCleanupFailed"
	// A failed cleanup Job is being replaced.
	EventArtifactCleanupRetry = "ArtifactCleanupRetry"
	// A `MysqlBackupVerification` (`ArtifactCleanup=False/HeldByVerification`)
	// or a restore (`ArtifactCleanup=False/HeldByRestore`) is still reading
	// the artifact; cleanup waits until its pods stop.
	EventArtifactCleanupDeferred = "ArtifactCleanupDeferred"
	// Deleting an abandoned backup (never succeeded, or its group or
	// profile is gone) waits for its producing backup Job's pods to stop,
	// and one has not stopped after 10 minutes
	// (`ArtifactCleanup=False/ProducerStopStuck`). The deletion stays
	// held; once the pod's node is confirmed down, force-delete the pod
	// (`kubectl delete pod --force --grace-period=0`).
	EventArtifactCleanupStalledProducerStop = "ArtifactCleanupStalledProducerStop"
	// Cleanup cannot start (`DestinationMismatch`,
	// `CredentialsUnavailable`, `OperatorImageUnset`,
	// `CleanupJobConflict`, `CleanupJobInvalid`); the message carries the
	// reason.
	EventArtifactCleanupBlocked = "ArtifactCleanupBlocked"
	// Referenced failover group or profile is gone, or no artifact
	// destination can be recovered; or the best-effort cleanup of a backup
	// that never succeeded (its stamp and any partial dump) could not run
	// or failed, or found no stamp but objects at the location
	// (`BLOODRAVEN_CLEANUP_SKIPPED`; nothing is deleted). Cleanup is
	// skipped and the finalizer is released; the message names what is
	// left (for the skipped verdict, the location, the stamp key and the
	// kept dump-key snapshot). An encrypted backup that recorded neither
	// its producing Job nor its artifact destination, or whose abandoned
	// cleanup was skipped, keeps its dump-key snapshot (`… is kept because
	// encrypted artifacts may exist; delete it once you have confirmed
	// none remain`).
	EventArtifactCleanupSkipped = "ArtifactCleanupSkipped"
	// The backup was deleted with `spec.deletionPolicy: Retain`: no
	// cleanup ran, and the artifact and its dump-key snapshot Secret (an
	// encrypted backup's key) are left in place; the message names both.
	// The finalizer is released at once, or for a backup that never
	// succeeded, once its producing Job's pods have stopped. Delete them
	// by hand once they are no longer needed.
	EventArtifactRetained = "ArtifactRetained"
)

// Events: Backup verification. On: MysqlBackupVerification.
const (
	// The verification Job was created and the run moved to `Restoring`;
	// the message names the Job, backup and profile.
	EventVerificationStarted = "VerificationStarted"
	// The verification run reached `Succeeded`.
	EventVerificationSucceeded = "VerificationSucceeded"
	// The verification run reached `Failed`. A PITR failure's `Verified`
	// condition reason is the refusal token, also when building the Job
	// was refused (for example `PITRTargetInvalid` for a verification
	// against a group with `spec.backup.pitr` disabled), not
	// `BuildJobFailed`.
	EventVerificationFailed = "VerificationFailed"
	// A verification's recorded source cannot be reconciled with its Job
	// inputs. The run fails without certifying a different backup.
	EventBackupIdentityMismatch = ReasonBackupIdentityMismatch
	// The verification has no usable backup: the `backupRef` backup is
	// missing, not `Succeeded`, being deleted or for another group or
	// profile, no `Succeeded` backup exists for the group and profile, or
	// the pinned backup was deleted, replaced by a same-name backup or
	// lost this verification's hold. The run is `Failed` with
	// `Verified=False/BackupNotAvailable`; create a new verification.
	EventBackupNotAvailable = ReasonBackupNotAvailable
	// An older verification for the same group and profile has not
	// finished, so this one is refused rather than run concurrently. The
	// run is `Failed` with `Verified=False/BlockedByActiveVerification`.
	EventBlockedByActiveVerification = ReasonBlockedByActiveVerification
)

// Events: PITR verification refusals. On: MysqlBackupVerification.
//
// A point-in-time verification was refused: the Event repeats the
// `Verified=False` reason, the refusal token. The tokens are listed in
// [Restore
// refusals](/docs/backup-and-restore/backup-restore#restore-refusals);
// `PITRReplayFailed` is the replay script's own failure.
const (
	EventPITRArchiveBindingNotReady    = string(PITRTokenArchiveBindingNotReady)
	EventPITRArchiveCopy               = string(PITRTokenArchiveCopy)
	EventPITRArchiveDescriptorMissing  = string(PITRTokenArchiveDescriptorMissing)
	EventPITRArchiveDestinationShared  = string(PITRTokenArchiveDestinationShared)
	EventPITRArchiveDivergentHistory   = string(PITRTokenArchiveDivergentHistory)
	EventPITRArchiveEncryptionMismatch = string(PITRTokenArchiveEncryptionMismatch)
	EventPITRArchiveForeign            = string(PITRTokenArchiveForeign)
	EventPITRArchiveGap                = string(PITRTokenArchiveGap)
	EventPITRArchiveHistoryReset       = string(PITRTokenArchiveHistoryReset)
	EventPITRArchiveIdentityMismatch   = string(PITRTokenArchiveIdentityMismatch)
	EventPITRArchiveKeyMismatch        = string(PITRTokenArchiveKeyMismatch)
	EventPITRArchiveLegacy             = string(PITRTokenArchiveLegacy)
	EventPITRArchiveListFailed         = string(PITRTokenArchiveListFailed)
	EventPITRArchiveNamespaceReuse     = string(PITRTokenArchiveNamespaceReuse)
	EventPITRArchiveNotFound           = string(PITRTokenArchiveNotFound)
	EventPITRArchiveObjectInvalid      = string(PITRTokenArchiveObjectInvalid)
	EventPITRArchiveOrderConflict      = string(PITRTokenArchiveOrderConflict)
	EventPITRArchiveOrderInversion     = string(PITRTokenArchiveOrderInversion)
	EventPITRArchiveSplitBrain         = string(PITRTokenArchiveSplitBrain)
	EventPITRArchiveStoreUnsupported   = string(PITRTokenArchiveStoreUnsupported)
	EventPITRArchiveUnsafeHistory      = string(PITRTokenArchiveUnsafeHistory)
	EventPITRArchiveVersionUnsupported = string(PITRTokenArchiveVersionUnsupported)
	EventPITRBackupAfterTarget         = string(PITRTokenBackupAfterTarget)
	EventPITRBackupDumpKeyMissing      = string(PITRTokenBackupDumpKeyMissing)
	EventPITRBackupFiltered            = string(PITRTokenBackupFiltered)
	EventPITRBackupIdentityMismatch    = string(PITRTokenBackupIdentityMismatch)
	EventPITRBackupIdentityUnknown     = string(PITRTokenBackupIdentityUnknown)
	EventPITRBackupIncomplete          = string(PITRTokenBackupIncomplete)
	EventPITRBackupInconsistent        = string(PITRTokenBackupInconsistent)
	EventPITRBackupNotOnLineage        = string(PITRTokenBackupNotOnLineage)
	EventPITRCoverageInvalid           = string(PITRTokenCoverageInvalid)
	EventPITRExcludeIntersectsBackup   = string(PITRTokenExcludeIntersectsBackup)
	EventPITRNoArchivedReplay          = string(PITRTokenNoArchivedReplay)
	EventPITRPlanTooLarge              = string(PITRTokenPlanTooLarge)
	EventPITRReplayFailed              = string(PITRTokenReplayFailed)
	EventPITRReplayMismatch            = string(PITRTokenReplayMismatch)
	EventPITRReplayUnsupported         = string(PITRTokenReplayUnsupported)
	EventPITRStopAmbiguous             = string(PITRTokenStopAmbiguous)
	EventPITRTargetInvalid             = string(PITRTokenTargetInvalid)
	EventPITRTargetNotCovered          = string(PITRTokenTargetNotCovered)
)

// Events: MysqlDatabase. On: MysqlDatabase.
//
// See [Tenant databases](/docs/configuration/tenant-databases) for the
// lifecycle these Events report.
const (
	// Under `deletionPolicy: Delete` the operator dropped the database and
	// the CR's accounts, only the database (owner left untouched), or only
	// the accounts (the database is still declared by another CR); the
	// message says which. The finalizer is released.
	EventDatabaseDropped = "DatabaseDropped"
	// Under `deletionPolicy: Delete` this CR never applied any DDL
	// (`status.databaseCreated` is unset), so there is nothing of its own
	// to drop. The finalizer is released and MySQL is untouched.
	EventDatabaseDropSkipped = "DatabaseDropSkipped"
	// Under `deletionPolicy: Delete` another live `MysqlDatabase` on the
	// group still declares the same `databaseName`, so the database is not
	// dropped. The CR's own accounts are still vetted and dropped
	// separately.
	EventDatabaseDropRefused = "DatabaseDropRefused"
	// Under `deletionPolicy: Delete` the DROP cannot run yet: the group
	// has no active site, its primary is fenced by a restore or planned
	// failover, a group credential Secret cannot be read, the primary is
	// unreachable, a transient MySQL error hit, or the active site moved
	// during the DROP. The finalizer stays and the drop is retried; set
	// `deletionPolicy: Retain` to release the CR without dropping.
	EventDatabaseDropDeferred = "DatabaseDropDeferred"
	// `deletionPolicy: Retain`: the finalizer is removed and the database,
	// the owner and the `users[]` principals are left untouched in MySQL.
	EventDatabaseRetained = "DatabaseRetained"
	// Under `deletionPolicy: Delete` the `MysqlFailoverGroup` is gone
	// (before the DROP, or it disappeared during it), so there is nothing
	// to connect to. The finalizer is released; the database and accounts
	// may remain in MySQL.
	EventDatabaseCleanupSkipped = "DatabaseCleanupSkipped"
	// The username in the owner Secret changed: the new owner user was
	// created and granted, then the previous one was revoked and dropped.
	// Also emitted when an abandoned rotation target is dropped before
	// rotating to a newer username.
	EventOwnerUserRotated = "OwnerUserRotated"
	// Hosts were removed from `spec.owner.hosts`; the owner user was
	// revoked and dropped on exactly those hosts.
	EventOwnerHostsRemoved = "OwnerHostsRemoved"
	// An owner account was not dropped because something else still claims
	// it: this CR's own `spec.grants[]`, or another live `MysqlDatabase`
	// (its owner Secret or user, its `spec.grants[]`, or its `users[]`
	// ledger). Emitted on deletion under `deletionPolicy: Delete`, and on
	// an owner rotation or host removal, where the account still loses its
	// rights on this database unless this CR's own `spec.grants[]`
	// declares it.
	EventOwnerUserDropSkipped = "OwnerUserDropSkipped"
	// An owner account this CR recorded has since become a group-level
	// principal, so it is never dropped. Emitted on deletion under
	// `deletionPolicy: Delete`, and on an owner rotation or host removal,
	// where its rights on this database are still revoked.
	EventOwnerUserReservedSkipped = "OwnerUserReservedSkipped"
	// The username in a `spec.users[]` Secret changed: the new principal
	// was created and granted, then the previous one was revoked and
	// dropped. Also emitted when an abandoned rotation target is dropped
	// before rotating to a newer username.
	EventUserRotated = "UserRotated"
	// Hosts were removed from a `spec.users[]` entry's `hosts`; that
	// principal was revoked and dropped on exactly those hosts.
	EventUserHostsRemoved = "UserHostsRemoved"
	// A `spec.users[]` entry was removed; its principal was revoked and
	// dropped on the hosts recorded for it.
	EventUserRemoved = "UserRemoved"
	// A `spec.users[]` entry was removed, but its principal is now
	// declared by another surface of this CR (another `users[]` entry, the
	// owner or `spec.grants[]`), so the account is kept and no
	// `UserRemoved` follows.
	EventUserTransferred = "UserTransferred"
	// A `users[]` principal was not dropped because this CR's own
	// `spec.grants[]` declares it or another live `MysqlDatabase` still
	// claims it. Emitted on deletion under `deletionPolicy: Delete`, and
	// on a rotation, entry removal or host removal, where the principal
	// still loses its rights on this database unless this CR's own
	// `spec.grants[]` declares it.
	EventUserDropSkipped = "UserDropSkipped"
	// A `users[]` principal this CR recorded has since become a
	// group-level principal, so it is never dropped. Emitted on deletion
	// under `deletionPolicy: Delete`, and on a rotation, entry removal or
	// host removal, where its rights on this database are still revoked.
	EventUserReservedSkipped = "UserReservedSkipped"
	// The operator removed a restriction on an impossible legacy escaped
	// spelling of the database name from an account this CR recorded; such
	// restrictions were left by older operator builds.
	EventPartialRevokeLifted = "PartialRevokeLifted"
	// The best-effort repair of legacy escaped-schema restrictions found
	// something it will not or could not fix: the operator account is
	// restricted on the database (repairs on that spelling are skipped for
	// every account), a recorded tenant account has a restriction on the
	// real schema that needs review by the privilege owner, or a repair
	// step failed. Normal tenant reconciliation continues; see the
	// privilege restriction recovery playbook.
	EventTenantPrivilegeRestriction = "TenantPrivilegeRestriction"
	// After a failover the tenant's state on the new primary did not
	// match its declared state, and the operator re-applied it. The
	// message names the failed post-conditions (schema, account, password,
	// password age, limits, restriction, privileges) and the accounts,
	// never a value. Once per repaired tenant per primary, also when the
	// repair needed a retry; a lossy failover is the usual cause, see the
	// lossy failover playbook.
	EventTenantRepairedAfterFailover = "TenantRepairedAfterFailover"
	// The spec failed validation at reconcile time (for example an
	// identifier or a username from a Secret that does not match the
	// allowed pattern, or a MySQL system schema as `databaseName`). The CR
	// is `Failed` with `Ready=False/InvalidSpec` and no SQL runs.
	EventInvalidSpec = ReasonInvalidSpec
	// MySQL refused a statement with a non-transient error while applying
	// the database, its accounts or grants, or while revoking or dropping
	// a retired account. The CR is `Failed` with `Ready=False/MySQLError`
	// and the message carries the error; retried every minute.
	EventMySQLError = ReasonMySQLError
	// An older `MysqlDatabase` on the same group already declares this
	// `databaseName`. This CR is `Failed` with
	// `Ready=False/DatabaseNameConflict` before any SQL runs, and
	// re-checked every minute.
	EventDatabaseNameConflict = ReasonDatabaseNameConflict
	// The schema already exists and `status.databaseCreated` does not say
	// this CR created it, so adoption is refused. The CR is `Failed` with
	// `Ready=False/DatabasePreExists`; re-checked every minute.
	EventDatabasePreExists = ReasonDatabasePreExists
	// Another `MysqlDatabase` on the same group claims this CR's owner
	// username. A name another CR has recorded in its status (as its owner,
	// pending owner or `users[]` ledger entry) wins whatever the two CRs'
	// ages while this CR has not recorded it; when both have, the older CR
	// wins. While neither has, the older CR wins when the two share an owner
	// Secret or their Secrets name the same username; another CR's Secret
	// never outranks a name this CR has recorded. This CR is `Failed` with
	// `Ready=False/OwnerConflict` and runs no SQL for the contested name in
	// that reconcile (it may still drop its own abandoned rotation target);
	// point its owner Secret at a tenant-unique username rather than
	// deleting either CR.
	EventOwnerConflict = ReasonOwnerConflict
	// The owner Secret names a group-level principal (`root`,
	// `replicator`, a MySQL system account or a `spec.credentials` user).
	// The CR is `Failed` with `Ready=False/OwnerUserReserved` and no SQL
	// runs; use a tenant-specific username.
	EventOwnerUserReserved = ReasonOwnerUserReserved
	// An owner account `user@host` already exists and no record of this CR
	// names that user on that host, so adoption is refused. The CR is
	// `Failed` with `Ready=False/PreExistingOwnerUser`; re-checked every
	// minute.
	EventPreExistingOwnerUser = ReasonPreExistingOwnerUser
	// A `spec.users[]` account `user@host` already exists and no record of
	// this CR names it on that host, so adoption is refused. The CR is
	// `Failed` with `Ready=False/PreExistingUser`; re-checked every
	// minute.
	EventPreExistingUser = ReasonPreExistingUser
	// A `spec.users[]` username is already claimed by another
	// `MysqlDatabase` on the group (as its owner, in its `spec.grants[]`,
	// or in its `users[]` ledger) and this CR has not recorded it, or both
	// have recorded it and the other CR is older. The CR is `Failed` with
	// `Ready=False/UserClaimedBySibling` before any SQL runs; share a
	// group-level principal through `spec.grants[]` instead.
	EventUserClaimedBySibling = ReasonUserClaimedBySibling
	// A `spec.users[]` Secret names a group-level principal (`root`,
	// `replicator`, a MySQL system account or a `spec.credentials` user).
	// The CR is `Failed` with `Ready=False/UserReserved` and no SQL runs.
	EventUserReserved = ReasonUserReserved
	// A `spec.grants[]` user does not exist at host `%`; the operator
	// never creates it. The CR is `Failed` with
	// `Ready=False/GrantUserMissing`; create the principal at the group
	// level and the CR goes `Ready` on its own (re-checked every minute).
	EventGrantUserMissing = ReasonGrantUserMissing
	// The operator cannot confirm or enable `partial_revokes=ON` on the
	// primary, so tenant changes are deferred. The CR is `Pending` with
	// `Ready=False/PartialRevokesOff` and retries; existing accounts and
	// grants are left intact.
	EventPartialRevokesOff = ReasonPartialRevokesOff
)

// Events: MysqlStandbyCluster. On: MysqlStandbyCluster.
const (
	// A discovery scan changed `status.discovered` (the newest dump, the
	// archive identity or its binlog window). The message gives the dump,
	// its location (which names its namespace directory) and the manifest
	// and binlog counts. Rescans that find nothing new emit nothing.
	EventBucketScanned = "BucketScanned"
	// A binlog manifest under the source prefix could not be read or
	// parsed. The source archive is refused: `SourceConfigKnown=False`
	// with the archive reason (for example `ArchiveLegacy`,
	// `ArchiveVersionUnsupported` or `ArchiveUnreadable`), and
	// `latestDump` is published without `binlogArchive`.
	EventManifestParseFailed = "ManifestParseFailed"
	// The newest dump's `@.json` or `@.done.json` metadata is unreadable
	// or malformed; the message names the dump and its location.
	// `SourceConfigKnown` is `False` with reason `MetadataUnreadable`; the
	// bucket itself stays readable.
	EventMetadataParseFailed = "MetadataParseFailed"
	// On a `MysqlStandbyCluster`: the source archive was refused
	// (`SourceConfigKnown=False` with an archive reason); emitted when the
	// reason changes.
	EventPITRArchiveRefused = "PITRArchiveRefused"
	// The archive store for the source bucket could not be constructed
	// (for example bad credentials or an unusable endpoint).
	// `BucketReadable` and `SourceConfigKnown` are `False` with reason
	// `AuthFailed`; discovery retries every discovery interval and the
	// Event repeats on each failed attempt.
	EventAuthFailed = ReasonAuthFailed
	// The standby's storage backend could not be resolved: an invalid
	// `spec.source.s3` bucket, prefix or endpoint (a prefix must name more
	// than the bucket root), an unreadable `credentialsSecretName` Secret,
	// or no key to read the archive with: a
	// `spec.source.decryption.passphraseSecretKeyRef` Secret or key that is
	// missing or empty while the current destination is unbound (or its
	// key snapshot is unusable too). With a usable key snapshot a missing
	// Secret is `PITRArchiveKeySourceRemoved` instead. `BucketReadable` and `SourceConfigKnown`
	// are `False` with reason `ConfigError`; retried every discovery
	// interval.
	EventConfigError = ReasonConfigError
	// Listing the source bucket prefix failed. `BucketReadable` is `False`
	// with reason `ListFailed` and `status.discovered` keeps the last
	// successful scan; retried every discovery interval.
	EventListFailed = ReasonListFailed
)

// Events: Application workload routing. On: MysqlFailoverGroup.
const (
	// Best-effort syncing of `bloodraven.shipstream.io/workload-role` on
	// opt-in Strategy 3 application pods failed for one or more pods or
	// namespaces; the message carries the error. Database and Dragonfly
	// reconciliation continue unaffected, and the operator retries on a
	// bounded requeue.
	EventWorkloadRoutingSyncFailed = "WorkloadRoutingSyncFailed"
)
