package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	PollLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bloodraven_poll_latency_seconds",
		Help:    "Latency of MySQL poll operations.",
		Buckets: prometheus.DefBuckets,
	}, []string{"site"})

	StateTransitions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_state_transitions_total",
		Help: "Number of state transitions per site.",
	}, []string{"site", "from", "to"})

	TaintOperations = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_taint_operations_total",
		Help: "Number of taint/untaint operations.",
	}, []string{"site", "action"})

	WSClientCount = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "bloodraven_websocket_connected_clients",
		Help: "Number of currently connected WebSocket clients.",
	})

	DNSFlipCount = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_dns_flips_total",
		Help: "Number of DNS flips per target site.",
	}, []string{"site"})

	FailoversTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_failovers_total",
		Help: "Total number of failovers executed. Incremented after successful MySQL promotion.",
	}, []string{"target_site"})

	// FailoverCatchUpRefusalsTotal counts emergency failovers refused
	// because the old primary answered the fence and the candidate did not
	// catch up with its fenced GTID set (issue #202). Each one paused the
	// old primary's writes for up to 30s.
	FailoverCatchUpRefusalsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_failover_catchup_refusals_total",
		Help: "Total emergency failovers refused because the old primary answered the fence and the candidate did not catch up with it. The label is the candidate.",
	}, []string{"target_site"})

	DeployLeasesActive = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_deploy_leases_active",
		Help: "Number of active deployment leases per group and kind.",
	}, []string{"group", "kind"})

	DeployLeaseGrantsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_deploy_lease_grants_total",
		Help: "Deployment lease grant requests by result: granted, conflict, unstable, or unauthorized.",
	}, []string{"group", "kind", "result"})

	DeployLeaseExpirationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_deploy_lease_expirations_total",
		Help: "Total deployment lease expirations per group and kind.",
	}, []string{"group", "kind"})

	DeployLeaseRevocationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_deploy_lease_revocations_total",
		Help: "Total deployment lease revocations by reason.",
	}, []string{"group", "kind", "reason"})

	DeployLeaseAgeSeconds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_deploy_lease_age_seconds",
		Help: "Age in seconds of the oldest active deployment lease per group and kind.",
	}, []string{"group", "kind"})

	// RolloutGroups is the paced rollout of a release-driven pod change at
	// a glance: how many groups wait for the slot (pending), hold it
	// without having changed a workload (admitted), are rolling, or
	// started their roll and stalled. A stalled group keeps the slot, so
	// stalled > 0 with pending > 0 is a halted rollout.
	RolloutGroups = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_rollout_groups",
		Help: "Failover groups by phase of the paced rollout of a release-driven pod change (pending, admitted, rolling, stalled).",
	}, []string{"phase"})

	// RolloutGroupPhase is 1 for the phase a group is in while it waits
	// for or holds the rollout slot. No series exists for a group with
	// nothing to roll or whose roll completed.
	RolloutGroupPhase = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_rollout_group_phase",
		Help: "1 for the paced-rollout phase (pending, admitted, rolling, stalled) of a failover group that waits for or holds the rollout slot.",
	}, []string{"namespace", "group", "phase"})

	RolloutAdmissionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_rollout_admissions_total",
		Help: "Total admissions of a failover group to the paced rollout, by reason (Admitted, AdmittedByAnnotation).",
	}, []string{"reason"})

	RolloutDeferralsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "bloodraven_rollout_deferrals_total",
		Help: "Total paced-rollout admissions withdrawn because the group did not start its roll in time.",
	})

	RolloutStallsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_rollout_stalls_total",
		Help: "Total paced-rollout rolls recorded as stalled, by reason (OrderedUpdateStalled, StallTimeout).",
	}, []string{"reason"})

	RolloutCompletionsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "bloodraven_rollout_completions_total",
		Help: "Total failover group rolls completed under the paced rollout.",
	})

	// RolloutRecordNotStored counts the groups whose status.rollout the
	// API server pruned: the installed CRD is older than the operator, and
	// no group is rolled until the release's CRDs are applied.
	RolloutRecordNotStored = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "bloodraven_rollout_record_not_stored",
		Help: "Failover groups whose paced-rollout record could not be stored because the installed CRD is older than the operator.",
	})

	PlannedFailoversDeferredTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_planned_failovers_deferred_total",
		Help: "Total planned failover deferrals by reason.",
	}, []string{"group", "reason"})

	// PlannedFailoversTotal counts admin-triggered (graceful)
	// switchovers separately from the automatic failover counter above,
	// so existing dashboards and alerts keyed on bloodraven_failovers_total
	// keep their meaning. The "result" label is the kebab-case of the run's
	// status.plannedFailover.result.outcome (labels.PlannedFailoverResult):
	// succeeded, not-started, rolled-back, source-left-fenced,
	// promoted-unconfirmed or manual-recovery-required.
	PlannedFailoversTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_planned_failovers_total",
		Help: "Total number of admin-triggered (graceful) planned failovers, labelled by the run's outcome.",
	}, []string{"target_site", "result"})

	// PlannedFailoverDurationSeconds is the end-to-end wall-clock
	// duration of a planned failover, measured from
	// status.plannedFailover.startTime to completionTime. Buckets span
	// typical switchover times (1s) to worst-case lag timeouts (300s).
	PlannedFailoverDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bloodraven_planned_failover_duration_seconds",
		Help:    "Wall-clock duration of an admin-triggered planned failover from acceptance to terminal phase.",
		Buckets: []float64{1, 2, 5, 10, 30, 60, 120, 300},
	}, []string{"target_site"})

	// PlannedFailoverLagWaitSeconds is the time spent in the
	// WaitingForLag phase alone: how long the target took to catch up
	// before it was promoted. Populated on every terminal run,
	// including rollbacks, so a high distribution here is the canary
	// for "planned switchover would have timed out".
	PlannedFailoverLagWaitSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bloodraven_planned_failover_lag_wait_seconds",
		Help:    "Time spent waiting for the target GTID to cover the fenced source GTID during a planned failover.",
		Buckets: []float64{0.5, 1, 2, 5, 10, 30, 60, 120, 300},
	}, []string{"target_site"})

	// PlannedFailoverOutcomesTotal counts the same terminal runs as
	// PlannedFailoversTotal, by outcome and reason
	// (status.plannedFailover.result). It is a separate family so that the
	// labels of bloodraven_planned_failovers_total, which dashboards and
	// recording rules select on, stay as they are. outcome is the kebab-case
	// of result.outcome ("other" outside the enum); reason is result.reason
	// as the API spells it, like every reason label, and empty for a run
	// without one (every Succeeded run). Both are bounded by the API enums:
	// the CRD validates status, and a terminal marker keeps only enum
	// reasons.
	PlannedFailoverOutcomesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_planned_failover_outcomes_total",
		Help: "Total admin-triggered planned failovers by the run's result.outcome (kebab-case) and result.reason (empty for none).",
	}, []string{"outcome", "reason"})

	// PlannedFailoverAdmissionWaitSeconds is the time from a run's
	// acceptance (status.plannedFailover.startTime) to the grant of its
	// claim, deferrals included. Observed once per run, by the process
	// whose Fencing write committed. A run that never gets its claim has no
	// sample; it is counted as not-started. The buckets reach the longest
	// cooldown deferral (failoverCooldown is at most 24h).
	PlannedFailoverAdmissionWaitSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bloodraven_planned_failover_admission_wait_seconds",
		Help:    "Time from the acceptance of a planned failover to the grant of its claim, deferrals included.",
		Buckets: []float64{0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 7200, 14400, 28800, 86400},
	}, []string{"target_site"})

	// PlannedFailoverWritePauseSeconds is how long a planned failover kept
	// the group from taking writes: from the fence on the source to the
	// confirmed promotion of the target (outcome succeeded) or the end of
	// the rollback that unfenced the source (outcome rolled-back). Other
	// outcomes leave writes paused or their end unknown, so they have no
	// sample. DNS propagation and client reconnects are not included. The
	// buckets reach the longest pause the settings allow (maxLagWait 1h,
	// drainTimeout 10m, the fence, promotion and rollback deadlines).
	PlannedFailoverWritePauseSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bloodraven_planned_failover_write_pause_seconds",
		Help:    "Time a planned failover kept the source fenced before writes resumed on the target (succeeded) or on the source (rolled-back).",
		Buckets: []float64{0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1200, 1800, 3600, 5400},
	}, []string{"target_site", "outcome"})

	// PlannedFailoverStatusSettlementsTotal counts the settlements of
	// ambiguous planned-failover status writes (a timeout, a reset or a
	// 5xx) by their result: committed, not-committed (proven never to
	// land), gone (the group was deleted) or unknown (still undecided; the
	// run keeps its claim and retries).
	PlannedFailoverStatusSettlementsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_planned_failover_status_settlements_total",
		Help: "Settlements of ambiguous planned-failover status writes by result (committed, not-committed, gone, unknown).",
	}, []string{"outcome"})

	// PlannedFailoverWatermarkMismatchTotal counts planned-failover runs
	// that found the group's durable failover record naming their own
	// promotion (their target, not before their promotion intent) with a
	// promotion watermark other than their fenced GTID set. The run then
	// treats the record as another writer's. Counted once per run per
	// operator process. Any increase is unexpected.
	PlannedFailoverWatermarkMismatchTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_planned_failover_watermark_mismatch_total",
		Help: "Planned-failover runs that found their own failover record carrying a promotion watermark other than their fenced GTID set.",
	}, []string{"namespace", "group"})

	// AutomaticFailoverHeld is 1 while a planned-failover automation hold
	// stands on a group (status.plannedFailoverHold, a True
	// AutomaticFailoverHeld condition, or a ManualRecoveryRequired terminal
	// marker). No series exists for a group without a hold. The held run
	// and its reason are in status.plannedFailoverHold.
	AutomaticFailoverHeld = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_automatic_failover_held",
		Help: "1 while a planned-failover automation hold (AutomaticFailoverHeld) stands on a failover group.",
	}, []string{"namespace", "group"})

	// PlannedFailoverSourceLeftFenced is 1 while a group's latest planned
	// failover ended SourceLeftFenced and its source has not taken writes
	// since (not observed writable, no failover recorded after the run).
	// No series exists otherwise. It names the group the outcome counter
	// cannot, and lasts as long as the condition rather than 15 minutes.
	PlannedFailoverSourceLeftFenced = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_planned_failover_source_left_fenced",
		Help: "1 while a failover group's latest planned failover ended SourceLeftFenced and its source has not taken writes since.",
	}, []string{"namespace", "group"})

	SplitBrainAutoResolveTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_split_brain_auto_resolve_total",
		Help: "Total successful losing-site fences while auto-resolving split brain by spec.splitBrainPolicy.sitePriorities. The label is the preferred (winning) site.",
	}, []string{"prefer_site"})

	// PrimaryReassertTotal counts restorations of writability on the last
	// failover target after it was found fenced with no writable site
	// anywhere (typically the target's own sidecar re-fenced it with a
	// stale lease right after a promotion). A steadily increasing counter
	// means something keeps fencing the primary — check the sidecars'
	// connectivity to the operator's auxiliary Service.
	PrimaryReassertTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_primary_reassert_total",
		Help: "Total number of times the operator restored writability on the promoted primary after finding it fenced with no writable site remaining.",
	}, []string{"site"})

	// FenceGatePodProofArmed is 1 while the emergency failover gate could
	// prove the active site's fence from its pods' evidence at detection
	// time: a witness sidecar vouches that no pod of the active site the
	// operator never heard can still hold a lease, and no legacy sidecar
	// is possible. 0 right after an operator start (until about 55s with
	// the default timing), with no witness sidecar, or while a sidecar
	// without the operator lease may run. A failover while it is 0 waits
	// for the lease bound instead.
	FenceGatePodProofArmed = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_fence_gate_pod_proof_armed",
		Help: "1 while an emergency failover could prove the active site's fence from its pods' evidence at detection time (a witness sidecar bounds the pods the operator never heard); 0 otherwise.",
	}, []string{"fg"})

	// FenceGateLegacyPrimary is 1 while a pod of the group may still run a
	// sidecar without the operator lease (v1.10.0 or older):
	// status.fenceGate.sidecarTiming.legacyPossible. An emergency failover
	// then promotes at the legacy deadline, labelled unproven.
	FenceGateLegacyPrimary = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_fence_gate_legacy_primary",
		Help: "1 while a pod of the group may still run a sidecar without the operator lease (v1.10.0 or older); an emergency failover then promotes without a lease proof.",
	}, []string{"fg"})

	// FenceGateLegacyPromotionsTotal counts emergency promotions past an
	// old primary whose sidecar may predate the operator lease, by path:
	// early (every heard pod proved its fence) or deadline (promoted at the
	// lease deadline, unproven).
	FenceGateLegacyPromotionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_fence_gate_legacy_promotions_total",
		Help: "Total emergency promotions past an old primary whose sidecar may predate the operator lease, by path (early or deadline).",
	}, []string{"fg", "path"})

	ReplicationLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_replication_lag_seconds",
		Help: "Replication lag in seconds on a follower site. -1 if lag is NULL (not replicating). role is spec.sites[].role in kebab-case (primary-candidate, disaster-recovery, or read-only).",
	}, []string{"namespace", "group", "site", "role"})

	ReplicationRunning = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_replication_running",
		Help: "Whether a replication thread is running (1=yes, 0=no). Thread label is 'io' or 'sql'. role is spec.sites[].role in kebab-case.",
	}, []string{"namespace", "group", "site", "role", "thread"})

	ReplicationSourceState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_replication_source_state",
		Help: "Direct-primary replication source convergence as a state-set.",
	}, []string{"namespace", "group", "site", "state"})

	SiteState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_site_state",
		Help: "Current site state as a state-set (1 for current state, 0 for others). State is 'writable', 'read-only', 'unreachable', or 'unknown'. role is spec.sites[].role in kebab-case.",
	}, []string{"namespace", "group", "site", "role", "state"})

	// --- Recovery metrics -----------------------------------------------

	// DivergentTransactions is the number of transactions on a site that the
	// primary lacks: a returning old primary after an emergency failover, or a
	// follower found by the replica GTID audit. 0 when healthy.
	DivergentTransactions = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_divergent_transactions",
		Help: "Number of transactions on a site that the primary lacks (old-primary recovery or replica GTID audit). 0 when healthy.",
	}, []string{"site"})

	// OwnTransactionsLost is the number of transactions a site issued
	// itself that the primary holds and the site no longer does. 0 when
	// healthy.
	OwnTransactionsLost = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_own_transactions_lost",
		Help: "Number of transactions a site issued under a server_uuid it has had, that the primary holds and the site lacks (status.sites[].lostGtid). The site is recloned; 0 when healthy.",
	}, []string{"site"})

	// RecloneOperations counts reclone operations per site: requested by
	// an administrator, by an in-place restore's reclone queue, or by the
	// operator for a site that lost transactions it issued.
	RecloneOperations = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_reclone_operations_total",
		Help: "Total number of reclone operations per site (an administrator's, an in-place restore's reclone queue, or the operator's for a site that lost its own transactions).",
	}, []string{"site"})

	// --- Backup metrics ------------------------------------------------
	//
	// These five metrics are emitted exactly-once per terminal backup
	// observation by MysqlBackupReconciler.emitTerminalMetrics. The
	// reconciler short-circuits status patches via a semantic-equality
	// check on the computed next status, which guarantees idempotent
	// emission across reconciles of the same terminal CR.

	// BackupRunsTotal counts terminal backup attempts by result label
	// ("success" or "failure"). Labels are (group, profile, result).
	BackupRunsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_backup_runs_total",
		Help: "Total number of terminal MysqlBackup runs labelled by result (success|failure).",
	}, []string{"group", "profile", "result"})

	// BackupDurationSeconds is the wall-clock duration from Job
	// StartTime to CompletionTime, observed once per terminal run.
	BackupDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "bloodraven_backup_duration_seconds",
		Help: "Wall-clock duration of a MysqlBackup Job from StartTime to CompletionTime.",
		// Buckets cover ~15 seconds up to ~8 hours.
		Buckets: []float64{
			15, 30, 60, 120, 300, 600, 900, 1800,
			3600, 7200, 14400, 28800,
		},
	}, []string{"group", "profile"})

	// BackupLastSuccessTimestamp is the Unix timestamp of the most
	// recent successful backup per (group, profile). Useful for the
	// classic "backup is stale" alert.
	BackupLastSuccessTimestamp = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_backup_last_success_timestamp_seconds",
		Help: "Unix timestamp of the last successful MysqlBackup completion per (group, profile).",
	}, []string{"group", "profile"})

	// BackupLastAttemptTimestamp is the Unix timestamp of the most
	// recent terminal backup attempt regardless of result.
	BackupLastAttemptTimestamp = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_backup_last_attempt_timestamp_seconds",
		Help: "Unix timestamp of the last terminal MysqlBackup attempt per (group, profile) regardless of result.",
	}, []string{"group", "profile"})

	// BackupLastSizeBytes is the size of the most recent successful
	// backup, in bytes.
	BackupLastSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_backup_last_size_bytes",
		Help: "Size in bytes of the last successful MysqlBackup artifact per (group, profile).",
	}, []string{"group", "profile"})

	// --- Backup verification metrics ----------------------------------
	//
	// Verification is periodic restore-of-the-latest-backup into a
	// throwaway MySQL instance. The headline signal is
	// BackupVerifiedTimestamp: users alert on
	// `time() - bloodraven_backup_verified_timestamp_seconds > <SLO>`
	// to catch "backup ran but is not actually restorable."

	// BackupVerifiedTimestamp is the Unix timestamp of the most
	// recent Succeeded MysqlBackupVerification per (group, profile).
	// This is the gauge wishlist item #8 explicitly names; dashboards
	// and alerts should anchor freshness checks on it.
	BackupVerifiedTimestamp = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_backup_verified_timestamp_seconds",
		Help: "Unix timestamp of the last Succeeded MysqlBackupVerification per (group, profile).",
	}, []string{"group", "profile"})

	// BackupVerificationLastAttemptTimestamp is the Unix timestamp of
	// the most recent terminal verification attempt regardless of
	// result. Lets operators distinguish "verification never ran" from
	// "verification ran but failed".
	BackupVerificationLastAttemptTimestamp = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_backup_verification_last_attempt_timestamp_seconds",
		Help: "Unix timestamp of the last terminal MysqlBackupVerification attempt per (group, profile) regardless of result.",
	}, []string{"group", "profile"})

	// BackupVerificationRunsTotal counts terminal verification
	// attempts labelled by result ("success" or "failure"). Labels are
	// (group, profile, result).
	BackupVerificationRunsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_backup_verification_runs_total",
		Help: "Total number of terminal MysqlBackupVerification runs labelled by result (success|failure).",
	}, []string{"group", "profile", "result"})

	// BackupVerificationDurationSeconds is the wall-clock duration of
	// a verification run from StartTime to CompletionTime. Buckets
	// mirror the backup duration histogram (15s → 8h).
	BackupVerificationDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "bloodraven_backup_verification_duration_seconds",
		Help: "Wall-clock duration of a MysqlBackupVerification run from StartTime to CompletionTime.",
		Buckets: []float64{
			15, 30, 60, 120, 300, 600, 900, 1800,
			3600, 7200, 14400, 28800,
		},
	}, []string{"group", "profile"})

	// BackupVerificationReplayLagSeconds is the difference between the
	// verification's CompletionTime and the timestamp of the last binlog
	// event the PITR replay caught up to. Measures PITR archive freshness
	// at verification time: a high value means the archived binlog stream
	// lags the live primary and a real PITR restore would recover less
	// than operators expect. Emitted only for Succeeded runs whose
	// spec.pointInTime.mode is not "none".
	BackupVerificationReplayLagSeconds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_backup_verification_replay_lag_seconds",
		Help: "Difference in seconds between the verification completion time and the timestamp of the last replayed binlog event.",
	}, []string{"group", "profile"})

	// --- Restore metrics ----------------------------------------------
	//
	// Restore metrics are emitted once per successful restore Job. Labels
	// are bounded to (namespace, group, restore_kind, target_site), where
	// restore_kind is "init_from_backup" or "in_place".

	RestoreDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "bloodraven_restore_duration_seconds",
		Help: "Data-plane duration of a successful restore Job from Job StartTime to terminal success observation.",
		Buckets: []float64{
			15, 30, 60, 120, 300, 600, 900, 1800,
			3600, 7200, 14400, 28800,
		},
	}, []string{"namespace", "group", "restore_kind", "target_site"})

	RestoreLastSuccessTimestamp = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_restore_last_success_timestamp_seconds",
		Help: "Unix timestamp of the last successful restore Job observation per restore target.",
	}, []string{"namespace", "group", "restore_kind", "target_site"})

	RestoreLastSourceSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_restore_last_source_size_bytes",
		Help: "Source backup artifact size in bytes for the most recent successful restore when known.",
	}, []string{"namespace", "group", "restore_kind", "target_site"})

	// --- PITR archiver metrics ----------------------------------------
	//
	// These three gauges mirror per-site sidecar archiver state that the
	// operator polls via /archiver/status. They use Gauge (not Counter)
	// because the operator doesn't observe individual increments — it
	// reports the sidecar's current cumulative value. Labels are
	// (namespace, group, site) so multi-cluster Prometheus scrapes can
	// disambiguate.

	// ArchiverUploadFailures is the cumulative count of failed archive
	// attempts reported by the sidecar since its last start. Resets on
	// sidecar restart; dashboards should use `increase()` / `rate()` to
	// handle resets gracefully.
	ArchiverUploadFailures = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_archiver_upload_failures",
		Help: "Cumulative PITR archiver upload failures reported by the per-site sidecar. Monotonic except across sidecar restarts.",
	}, []string{"namespace", "group", "site"})

	// ArchiverLastUploadTimestamp is the Unix timestamp of the most
	// recent successful binlog archive, per site. 0 when the sidecar
	// has not archived anything since start.
	ArchiverLastUploadTimestamp = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_archiver_last_upload_timestamp_seconds",
		Help: "Unix timestamp of the last successful PITR binlog archive per site.",
	}, []string{"namespace", "group", "site"})

	// ArchiverBacklogFiles is the count of sealed binlogs not yet
	// present in the manifest at the end of the last scan. >0 means
	// the archiver is behind and RPO is drifting.
	ArchiverBacklogFiles = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_archiver_backlog_files",
		Help: "Sealed binlogs that have not been uploaded yet at the end of the last archiver scan.",
	}, []string{"namespace", "group", "site"})

	// --- HTTP RED metrics (aux server + sidecar) ---------------------
	//
	// Label set kept narrow (handler, method, status) to bound
	// cardinality — status is the string form of the class ("2xx",
	// "4xx", ...) rather than the exact code so the series count stays
	// manageable across dozens of cluster installs. AUDIT M6.
	HTTPRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_http_requests_total",
		Help: "Total HTTP requests served by the operator aux and sidecar mux handlers.",
	}, []string{"server", "handler", "method", "status"})

	HTTPRequestDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bloodraven_http_request_duration_seconds",
		Help:    "End-to-end server-side latency of HTTP requests served by the operator aux and sidecar mux handlers.",
		Buckets: prometheus.DefBuckets,
	}, []string{"server", "handler", "method"})

	// --- Backup encryption data-plane metrics ------------------------
	//
	// Emitted by the cmd/bloodraven encrypt-upload / decrypt-download
	// subcommands via a BLOODRAVEN_ENCRYPT_METRICS sentinel the
	// reconciler parses. See AUDIT M5. Labels are (group, profile) to
	// match the rest of the backup metric family; stage is one of
	// encrypt|decrypt|upload|download.
	BackupEncryptDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bloodraven_backup_encrypt_duration_seconds",
		Help:    "Wall-clock duration of the encrypt-upload data plane per (group, profile).",
		Buckets: []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600},
	}, []string{"group", "profile"})

	BackupDecryptDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bloodraven_backup_decrypt_duration_seconds",
		Help:    "Wall-clock duration of the decrypt-download data plane per (group, profile).",
		Buckets: []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600},
	}, []string{"group", "profile"})

	BackupEncryptBytesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_backup_encrypt_bytes_total",
		Help: "Plaintext bytes processed by the encrypt-upload data plane per (group, profile).",
	}, []string{"group", "profile"})

	BackupEncryptFailuresTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_backup_encrypt_failures_total",
		Help: "Total failures in the encrypt/decrypt data plane labelled by (group, profile, stage).",
	}, []string{"group", "profile", "stage"})

	// BackupArtifactCleanupFailuresTotal counts failed artifact-cleanup Jobs
	// of deleted MysqlBackups, once per Job. reason is CleanupFailed
	// (transient or unknown) or CleanupRejected (refusal or configuration).
	// Use increase(): the counter resets when the operator restarts.
	BackupArtifactCleanupFailuresTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_backup_artifact_cleanup_failures_total",
		Help: "Failed artifact-cleanup Jobs of deleted MysqlBackups, counted once per Job, labelled by (group, profile, reason).",
	}, []string{"group", "profile", "reason"})

	// DragonflySiteUp is 1 when the operator's most recent poll
	// successfully completed INFO replication against a site's
	// Dragonfly instance, 0 otherwise.
	DragonflySiteUp = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_dragonfly_site_up",
		Help: "Dragonfly site reachability (1=reachable, 0=unreachable) per (group, site).",
	}, []string{"group", "site"})

	// DragonflyPromotionsTotal counts Dragonfly promotion attempts and
	// their outcome. Result labels: "success", "failed", "skipped",
	// "sessions_lost". sessions_lost is a successful REPLICAOF NO ONE
	// fallback after REPLTAKEOVER failed — the target is writable but
	// session continuity is not guaranteed.
	DragonflyPromotionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_dragonfly_promotions_total",
		Help: "Number of Dragonfly promotion attempts labelled by result (success|failed|skipped|sessions_lost).",
	}, []string{"group", "target_site", "result"})

	// DragonflyManagerPanicsTotal counts panics recovered in the
	// DragonflyManager polling loop. A non-zero value means a Tick
	// would have killed the goroutine without the recovery guard;
	// alert and inspect the stack trace logged alongside.
	DragonflyManagerPanicsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_dragonfly_manager_panics_total",
		Help: "Number of panics recovered in DragonflyManager.Tick (per group).",
	}, []string{"namespace", "name"})
)

// --- encryption at rest ---------------------------------------------

// KeyringPhase reports the per-site keyring lifecycle phase as a set of
// one-hot gauges. Alert on bloodraven_keyring_phase{phase="sealed"} == 0
// for a site that should be protected: any other phase means the site is
// running with a writable keyring or failed to escrow one.
var KeyringPhase = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_keyring_phase",
	Help: "1 for the site's current keyring phase, 0 for the others.",
}, []string{"namespace", "group", "site", "phase"})

// KeyringEscrowVersion is the escrow Secret version a site is currently
// sealed against. Monotonic per site; a jump means a rotation or a
// clone re-wrapped the keyring.
var KeyringEscrowVersion = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_keyring_escrow_version",
	Help: "Current keyring escrow Secret version per site.",
}, []string{"namespace", "group", "site"})

// KeyringEscrowPushesTotal counts sidecar escrow pushes by outcome.
// Sustained failures mean a site cannot be sealed and is therefore
// running unprotected.
var KeyringEscrowPushesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_keyring_escrow_pushes_total",
	Help: "Keyring escrow pushes from the sidecar to the operator, by outcome.",
}, []string{"group", "site", "outcome"})

// KeyringRotationsTotal counts master-key rotations by outcome.
var KeyringRotationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_keyring_rotations_total",
	Help: "InnoDB master key rotations attempted by the sidecar, by outcome.",
}, []string{"group", "site", "outcome"})

// KeyringPromotionsBlockedTotal counts promotion decisions that skipped
// or refused a site because it is mid-keyring-rotation. outcome is
// skipped (another candidate was chosen) or refused (no candidate
// remained). Incremented once per actual decision, not per Event
// reminder. namespace/group/site match the operator-side keyring gauges.
var KeyringPromotionsBlockedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_keyring_promotions_blocked_total",
	Help: "Promotion decisions that skipped or refused a site mid-keyring-rotation.",
}, []string{"namespace", "group", "site", "outcome"})

// KeyringInnoDBMasterKeyCreationsTotal counts the InnoDB master keys the
// operator created on read-only followers whose keyring held none, so
// they can be sealed (issue #175). outcome is success (the key was
// created) or failure (the attempt failed and is retried). A creation is
// not a rotation: KeyringRotationsTotal does not count it.
var KeyringInnoDBMasterKeyCreationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_keyring_innodb_master_key_creations_total",
	Help: "InnoDB master keys the operator created on read-only followers before sealing them, by outcome.",
}, []string{"namespace", "group", "site", "outcome"})

// KeyringInnoDBMasterKeyMissing is 1 for a sealed site whose MySQL has no
// usable InnoDB master key: the sealed keyring cannot store one, so the
// first encrypted DDL fails there (ERROR 3185 on a primary, a stopped
// applier with error 1533 on a replica). 0 otherwise.
var KeyringInnoDBMasterKeyMissing = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_keyring_innodb_master_key_missing",
	Help: "1 when a sealed site has no usable InnoDB master key, 0 otherwise.",
}, []string{"namespace", "group", "site"})

// EncryptionCoverageGaps counts observed coverage shortfalls per site:
// user tablespaces still reporting ENCRYPTION='N'. Non-zero on a cluster
// adopted from unencrypted data whose tables were never rebuilt.
var EncryptionCoverageGaps = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_encryption_unencrypted_tablespaces",
	Help: "User tablespaces still reporting ENCRYPTION='N' on a site.",
}, []string{"namespace", "group", "site"})

// EncryptionCoverageFlag reports individual coverage booleans observed
// on the live instance (1 = encrypted). The `aspect` label is one of
// system_tablespace, redo_log, undo_log, binlog, keyring_read_only.
var EncryptionCoverageFlag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_encryption_coverage",
	Help: "Observed data-at-rest encryption coverage per aspect (1 = on).",
}, []string{"namespace", "group", "site", "aspect"})

// LicenseInfo is a constant-1 info gauge for the license observed on
// a failover group. valid is the string "true" or "false"; edition is
// community, production, or organization. Community (no license) is
// valid=true. An invalid token is valid=false and edition=community.
// An expired update period stays valid=true.
var LicenseInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_license_info",
	Help: "License observation for a failover group. Value is always 1.",
}, []string{"namespace", "group", "organization", "edition", "valid"})

// LicenseUpdatesExpiry is the unix timestamp when the paid update
// period ends. Absent for community and invalid licenses. A past
// value is the supported perpetual state, not an error.
var LicenseUpdatesExpiry = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_license_updates_expiry_timestamp_seconds",
	Help: "Unix timestamp when the paid update period ends for a failover group's license.",
}, []string{"namespace", "group", "organization", "edition"})

// UpdateAvailable is 1, labelled with the release, when the usage report's
// response names a release newer than the running operator. No series
// exists while the operator is current or the report is off.
var UpdateAvailable = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_update_available",
	Help: "1 when a newer Bloodraven release exists; latest_version names it. Absent when current or when usage reporting is off.",
}, []string{"latest_version"})

// Tenant failover sweep (MysqlDatabase verification). Labels are the
// group's namespace and name; no tenant name is a label, so the series
// count is bounded by the number of groups.
var (
	// MysqlDatabaseVerificationsTotal counts tenant verification outcomes:
	// verified (read-only, nothing drifted), drift (repaired by a full
	// apply), inconclusive (re-applied because the state could not be
	// judged), wait (the primary could not be read yet) and error.
	MysqlDatabaseVerificationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_mysqldatabase_verifications_total",
		Help: "Tenant verifications after a primary change by result: verified, drift, inconclusive, wait or error.",
	}, []string{"namespace", "group", "result"})

	// MysqlDatabaseUnverified is the number of tenants this operator
	// process has seen with a receipt for an older primary and not yet
	// verified or repaired on the current one. It is this leader's view.
	MysqlDatabaseUnverified = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_mysqldatabase_unverified",
		Help: "Tenants seen with a stale verification receipt and not yet verified on the group's current primary (this operator process's view).",
	}, []string{"namespace", "group"})

	// MysqlDatabaseSnapshotDurationSeconds is the duration of each group
	// snapshot read, successful or not.
	MysqlDatabaseSnapshotDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bloodraven_mysqldatabase_snapshot_duration_seconds",
		Help:    "Duration of tenant verification snapshot reads per group.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 45},
	}, []string{"namespace", "group"})

	// MysqlDatabaseSnapshotRows is the size of the group's last
	// successful snapshot by kind: schemas, accounts and privileges
	// (retained) and scanned (SCHEMA_PRIVILEGES rows read).
	MysqlDatabaseSnapshotRows = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bloodraven_mysqldatabase_snapshot_rows",
		Help: "Rows of the last tenant verification snapshot per group by kind: schemas, accounts, privileges (retained) and scanned.",
	}, []string{"namespace", "group", "kind"})

	// MysqlDatabasePeerWakesDeferredTotal counts peer-originated wakes of a
	// tenant that were deferred to its retry deadline because its last
	// reconcile ended Failed or Pending for a non-arbitration reason.
	MysqlDatabasePeerWakesDeferredTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bloodraven_mysqldatabase_peer_wakes_deferred_total",
		Help: "Peer-originated MysqlDatabase wakes deferred to the tenant's retry deadline.",
	}, []string{"namespace", "group"})
)

// SetMysqlDatabaseSnapshotRows records the size of a group's snapshot.
func SetMysqlDatabaseSnapshotRows(namespace, group string, schemas, accounts, privileges, scanned int) {
	MysqlDatabaseSnapshotRows.WithLabelValues(namespace, group, "schemas").Set(float64(schemas))
	MysqlDatabaseSnapshotRows.WithLabelValues(namespace, group, "accounts").Set(float64(accounts))
	MysqlDatabaseSnapshotRows.WithLabelValues(namespace, group, "privileges").Set(float64(privileges))
	MysqlDatabaseSnapshotRows.WithLabelValues(namespace, group, "scanned").Set(float64(scanned))
}

// DeleteMysqlDatabaseGroup removes the tenant-sweep series of a group
// that is gone.
func DeleteMysqlDatabaseGroup(namespace, group string) {
	labels := prometheus.Labels{"namespace": namespace, "group": group}
	MysqlDatabaseVerificationsTotal.DeletePartialMatch(labels)
	MysqlDatabaseUnverified.DeletePartialMatch(labels)
	MysqlDatabaseSnapshotDurationSeconds.DeletePartialMatch(labels)
	MysqlDatabaseSnapshotRows.DeletePartialMatch(labels)
	MysqlDatabasePeerWakesDeferredTotal.DeletePartialMatch(labels)
	MysqlDatabaseSnapshotBudgetRefusalsTotal.DeletePartialMatch(labels)
}

// SiteIdentity is the shared identity of a site-scoped gauge series.
// Extra labels (role, state, thread) are not included so callers can
// DeletePartialMatch without knowing the last emitted role.
func SiteIdentity(namespace, group, site string) prometheus.Labels {
	return prometheus.Labels{"namespace": namespace, "group": group, "site": site}
}

// DeleteSiteState removes every bloodraven_site_state series for a site.
func DeleteSiteState(namespace, group, site string) {
	SiteState.DeletePartialMatch(SiteIdentity(namespace, group, site))
}

// DeleteReplicationGauges removes lag and thread-running series for a site.
func DeleteReplicationGauges(namespace, group, site string) {
	id := SiteIdentity(namespace, group, site)
	ReplicationLag.DeletePartialMatch(id)
	ReplicationRunning.DeletePartialMatch(id)
}

// DeleteSiteGauges removes every site-scoped gauge series for a site
// (state, lag, replication threads, promotion session discoverability)
// and its restart-cost series (DeleteRestartCostSite). Used when a site or
// group goes away, and when its topology manager stops.
func DeleteSiteGauges(namespace, group, site string) {
	DeleteSiteState(namespace, group, site)
	DeleteReplicationGauges(namespace, group, site)
	PromotionSessionDiscoverable.DeletePartialMatch(SiteIdentity(namespace, group, site))
	DeleteRestartCostSite(namespace, group, site)
}

// DeleteFenceGateGauges drops the fence gate gauges of group fg
// ("namespace/name"): a replaced manager's, which its successor sets again
// on its first poll, or a deleted group's.
func DeleteFenceGateGauges(fg string) {
	FenceGatePodProofArmed.DeleteLabelValues(fg)
	FenceGateLegacyPrimary.DeleteLabelValues(fg)
}

// DeleteFenceGateGroup drops every fence gate series of a deleted group
// fg ("namespace/name"), its legacy promotions counter included.
func DeleteFenceGateGroup(fg string) {
	DeleteFenceGateGauges(fg)
	FenceGateLegacyPromotionsTotal.DeletePartialMatch(prometheus.Labels{"fg": fg})
	deleteAuxAuthFenceGateGroup(fg)
}

// DeleteKeyringSiteMetrics removes every gauge series for a site that is
// no longer present in the failover-group spec.
func DeleteKeyringSiteMetrics(namespace, group, site string) {
	labels := prometheus.Labels{"namespace": namespace, "group": group, "site": site}
	KeyringPhase.DeletePartialMatch(labels)
	KeyringEscrowVersion.DeletePartialMatch(labels)
	KeyringInnoDBMasterKeyMissing.DeletePartialMatch(labels)
	KeyringInnoDBMasterKeyCreationsTotal.DeletePartialMatch(labels)
	deleteFollowerKeySiteMetrics(labels)
	EncryptionCoverageGaps.DeletePartialMatch(labels)
	EncryptionCoverageFlag.DeletePartialMatch(labels)
}

// Register registers all metrics with the given registerer.
func Register(reg prometheus.Registerer) {
	registerFollowerKeyMetrics(reg)
	registerAuxAuthMetrics(reg)
	reg.MustRegister(PollLatency, StateTransitions, TaintOperations, WSClientCount, DNSFlipCount, FailoversTotal, FailoverCatchUpRefusalsTotal,
		PlannedFailoversTotal, PlannedFailoverDurationSeconds, PlannedFailoverLagWaitSeconds,
		PlannedFailoverOutcomesTotal, PlannedFailoverAdmissionWaitSeconds, PlannedFailoverWritePauseSeconds,
		PlannedFailoverStatusSettlementsTotal, PlannedFailoverWatermarkMismatchTotal, AutomaticFailoverHeld,
		PlannedFailoverSourceLeftFenced,
		DeployLeasesActive, DeployLeaseGrantsTotal, DeployLeaseExpirationsTotal,
		DeployLeaseRevocationsTotal, DeployLeaseAgeSeconds, PlannedFailoversDeferredTotal,
		SplitBrainAutoResolveTotal, PrimaryReassertTotal,
		FenceGatePodProofArmed, FenceGateLegacyPrimary, FenceGateLegacyPromotionsTotal,
		ReplicationLag, ReplicationRunning, ReplicationSourceState, SiteState, DivergentTransactions, OwnTransactionsLost, RecloneOperations,
		RestoreReclonePending,
		BackupRunsTotal, BackupDurationSeconds,
		BackupLastSuccessTimestamp, BackupLastAttemptTimestamp, BackupLastSizeBytes,
		BackupVerifiedTimestamp, BackupVerificationLastAttemptTimestamp,
		BackupVerificationRunsTotal, BackupVerificationDurationSeconds,
		BackupVerificationReplayLagSeconds,
		RestoreDurationSeconds, RestoreLastSuccessTimestamp, RestoreLastSourceSizeBytes,
		ArchiverUploadFailures, ArchiverLastUploadTimestamp, ArchiverBacklogFiles,
		HTTPRequestsTotal, HTTPRequestDurationSeconds,
		BackupEncryptDurationSeconds, BackupDecryptDurationSeconds,
		BackupEncryptBytesTotal, BackupEncryptFailuresTotal, BackupArtifactCleanupFailuresTotal,
		DragonflySiteUp, DragonflyPromotionsTotal, DragonflyManagerPanicsTotal,
		KeyringPhase, KeyringEscrowVersion, KeyringEscrowPushesTotal, KeyringRotationsTotal,
		KeyringPromotionsBlockedTotal, KeyringInnoDBMasterKeyCreationsTotal, KeyringInnoDBMasterKeyMissing,
		EncryptionCoverageGaps, EncryptionCoverageFlag,
		LicenseInfo, LicenseUpdatesExpiry, UpdateAvailable,
		RolloutGroups, RolloutGroupPhase, RolloutAdmissionsTotal, RolloutDeferralsTotal,
		RolloutStallsTotal, RolloutCompletionsTotal, RolloutRecordNotStored,
		MysqlDatabaseVerificationsTotal, MysqlDatabaseUnverified, MysqlDatabaseSnapshotDurationSeconds,
		MysqlDatabaseSnapshotRows, MysqlDatabasePeerWakesDeferredTotal)
	registerSnapshotBudgetMetrics(reg)
	registerFailoverAttemptMetrics(reg)
	registerRestartCostMetrics(reg)
}

// SetAutomaticFailoverHeld records a standing hold on the group.
func SetAutomaticFailoverHeld(namespace, group string) {
	AutomaticFailoverHeld.WithLabelValues(namespace, group).Set(1)
}

// DeleteAutomaticFailoverHeld removes the group's hold series: the hold
// ended, or the group is gone.
func DeleteAutomaticFailoverHeld(namespace, group string) {
	AutomaticFailoverHeld.DeleteLabelValues(namespace, group)
}

// InitPlannedFailoverWatermarkMismatch creates the group's watermark-mismatch
// series at zero, so its first mismatch is an increase.
func InitPlannedFailoverWatermarkMismatch(namespace, group string) {
	PlannedFailoverWatermarkMismatchTotal.WithLabelValues(namespace, group)
}

// SetPlannedFailoverSourceLeftFenced records whether the group's latest
// planned failover left its source fenced; false removes the series.
func SetPlannedFailoverSourceLeftFenced(namespace, group string, fenced bool) {
	if fenced {
		PlannedFailoverSourceLeftFenced.WithLabelValues(namespace, group).Set(1)
		return
	}
	PlannedFailoverSourceLeftFenced.DeleteLabelValues(namespace, group)
}

// DeletePlannedFailoverGroup removes the group-scoped planned-failover
// series of a deleted group.
func DeletePlannedFailoverGroup(namespace, group string) {
	DeleteAutomaticFailoverHeld(namespace, group)
	PlannedFailoverSourceLeftFenced.DeleteLabelValues(namespace, group)
	PlannedFailoverWatermarkMismatchTotal.DeleteLabelValues(namespace, group)
}

// LicenseLabels is the identity of a license series for one group.
func LicenseLabels(namespace, group string) prometheus.Labels {
	return prometheus.Labels{"namespace": namespace, "group": group}
}

// DeleteLicense removes every license series for a failover group.
func DeleteLicense(namespace, group string) {
	labels := LicenseLabels(namespace, group)
	LicenseInfo.DeletePartialMatch(labels)
	LicenseUpdatesExpiry.DeletePartialMatch(labels)
}

// SetLicenseInfo writes the constant-1 info series. Callers that are
// replacing a previous label set must Delete the old labels first.
func SetLicenseInfo(namespace, group, organization, edition, valid string) {
	LicenseInfo.WithLabelValues(namespace, group, organization, edition, valid).Set(1)
}

// SetLicenseUpdatesExpiry writes the absolute update-period end.
func SetLicenseUpdatesExpiry(namespace, group, organization, edition string, unixSeconds float64) {
	LicenseUpdatesExpiry.WithLabelValues(namespace, group, organization, edition).Set(unixSeconds)
}

// DeleteLicenseInfo deletes one info series by exact labels.
func DeleteLicenseInfo(namespace, group, organization, edition, valid string) {
	LicenseInfo.DeleteLabelValues(namespace, group, organization, edition, valid)
}

// DeleteLicenseUpdatesExpiry deletes one expiry series by exact labels.
func DeleteLicenseUpdatesExpiry(namespace, group, organization, edition string) {
	LicenseUpdatesExpiry.DeleteLabelValues(namespace, group, organization, edition)
}

// StatusClass returns "2xx", "3xx", "4xx", "5xx" for an HTTP status
// code. Narrowing to a class keeps the label cardinality bounded for
// Prometheus; the exact code remains available in access logs via the
// auxLoggingMiddleware in cmd/bloodraven/main.go (AUDIT M4/M6).
func StatusClass(code int) string {
	switch {
	case code >= 500:
		return "5xx"
	case code >= 400:
		return "4xx"
	case code >= 300:
		return "3xx"
	case code >= 200:
		return "2xx"
	default:
		return "1xx"
	}
}
