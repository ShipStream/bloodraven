package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
)

const (
	// defaultHandoffCatchUp bounds each catch-up phase of a maintenance
	// handoff. The fenced phase, which runs from the fence to the proof of
	// catch-up, is the write pause the handoff imposes before it either
	// promotes or aborts, so it matches the 30s relay-log drain bound of
	// the emergency path.
	defaultHandoffCatchUp = 30 * time.Second
	// defaultHandoffPollInterval is how often the candidate's
	// GTID_EXECUTED is read while waiting.
	defaultHandoffPollInterval = 100 * time.Millisecond
	// handoffRollbackTimeout bounds the source unfence after an abort. It
	// runs on a context detached from the caller's so a cancelled update
	// still hands the source its writes back.
	handoffRollbackTimeout = 10 * time.Second
	// handoffLostSourceRollbackTimeout bounds the unfence attempt when the
	// abort is because the source stopped answering: it will most likely
	// fail, and emergency failover is waiting for the update to end.
	handoffLostSourceRollbackTimeout = 2 * time.Second
)

// HandoffWriteAttemptedError is a maintenance handoff whose candidate
// read_only=OFF returned an error: the statement may have applied, so the
// candidate may already accept writes, and the source stays fenced.
// PromotionGtid is the candidate's set proven equal to the fenced source
// set after RESET REPLICA ALL. A caller that finds the candidate writable
// must record the handoff as the promotion it is.
type HandoffWriteAttemptedError struct {
	Candidate     string
	PromotionGtid string
	Err           error
}

func (e *HandoffWriteAttemptedError) Error() string {
	return fmt.Sprintf("maintenance handoff: promote %s: %v (source left fenced: the candidate may already accept writes)", e.Candidate, e.Err)
}

func (e *HandoffWriteAttemptedError) Unwrap() error { return e.Err }

// HandoffOptions bounds a maintenance handoff. Zero values use the defaults.
type HandoffOptions struct {
	// PreFenceCatchUp bounds everything before the source is fenced: the
	// candidate and source GTID reads and the wait for the candidate to
	// reach the source's current set. Writes continue during this phase.
	PreFenceCatchUp time.Duration
	// CatchUp bounds the fenced phase: from the fence, through evicting
	// application connections and reading the fenced GTID set, to the
	// candidate containing it. Every probe in the phase shares this
	// deadline. After it, the handoff promotes or rolls back.
	CatchUp time.Duration
	// PollInterval is how often the candidate is probed while waiting.
	PollInterval time.Duration
	// SourceLossWindow is how long the source may fail its probes in a row
	// during either wait before the handoff gives up, so the emergency
	// failover that ordered updates hold off can act on a lost primary.
	SourceLossWindow time.Duration
	// RestoreReplication is the channel the candidate replicated through
	// (source host and replication credentials). An abort after RESET
	// REPLICA ALL re-creates it so the standby keeps replicating; an empty
	// Host leaves the channel for an operator to restore.
	RestoreReplication mysql.ReplicationSourceOpts
	// SourceSite names the source in the log lines about its binary log
	// rotation.
	SourceSite string
	// Clock bounds the handoff's catch-up budgets and poll intervals. Nil
	// falls back to the FailoverController's clock.
	Clock clock.Clock
	// SourceFenced runs as soon as the handoff's fence of the source
	// succeeded: the topology manager holds the source's fence from then
	// on, its /active-site answers demoting the source, so a sidecar of the
	// source that restarts cannot clear the handoff's fence through its
	// safety net, and the source's pods renew no lease
	// (operator_fence_hold.go). Not before the fence: told it is demoted,
	// the source's sidecar must fence within its fence budget or kill
	// mysqld, and the operator's own fence may wait behind a long
	// transaction for longer than that; once the fence stands, the
	// sidecar's fence is a no-op. An answer served before the hold is
	// covered by SourceClearsSettledAt and the pinned re-proof.
	// AfterSourceRelease ends the hold: right before the abort lifts the
	// fence (withdraw, then lift), and when ExecuteHandoff returns without
	// a promotion. When the candidate was promoted, or may accept writes
	// (HandoffWriteAttemptedError), LeaveSourceHeld runs instead: the
	// source stays demoted until the topology settles (a poll that observes
	// another site active, a re-assert's withdrawal), and the promotion,
	// recorded after the handoff returns, takes the hold over. Ending it at
	// the return would leave the answers naming the source active, with its
	// pod and not demoted, until the next poll: a restarted sidecar of the
	// source would clear its fence while the candidate is writable.
	SourceFenced       func()
	AfterSourceRelease func()
	LeaveSourceHeld    func()
	// SourceClearsSettledAt is when every safety-net clear of the source's
	// fence that an /active-site answer served before the hold may have
	// started has settled, including the preceding leader's answers
	// (forwardClearsSettledAt). The handoff re-proves the fence on its pinned
	// session, immediately before the candidate's clears, no earlier.
	SourceClearsSettledAt func() time.Time
	// Granting is asked right before the candidate's clears, on the session
	// they run on: another pod of the candidate's site that may hold writes
	// refuses them (TopologyManager.targetPodGate). The returned dispatch
	// tracks withdrawal or acknowledgement. A wait for storage requires
	// recheck to prove the source fence again.
	Granting func(ctx context.Context, sess mysql.Session, recheck func(context.Context) error) (*grantDispatch, error)
	// CheckClear repeats the exclusions at each statement.
	CheckClear func() error
	// ObservePromoted receives the identity of the pod the promotion made
	// writable, read on the promotion's own connection (V8).
	ObservePromoted func(probe mysql.IdentityProbe, start, end time.Time)
	// ProbePeer publishes the abort's direct candidate read for later grants.
	ProbePeer func(context.Context, string, mysql.Checker) (bool, error)
	// ReleaseCheck is the topology manager's snapshot of writable
	// observations and pending clears right before an abort's release.
	ReleaseCheck func() ReleaseBlockers
}

func (f *FailoverController) handoffClk(opts HandoffOptions) clock.Clock {
	if opts.Clock != nil {
		return opts.Clock
	}
	return f.clk()
}

func isRealClock(clk clock.Clock) bool {
	_, ok := clk.(clock.RealClock)
	return ok
}

func (o HandoffOptions) withDefaults() HandoffOptions {
	if o.PreFenceCatchUp <= 0 {
		o.PreFenceCatchUp = defaultHandoffCatchUp
	}
	if o.CatchUp <= 0 {
		o.CatchUp = defaultHandoffCatchUp
	}
	if o.PollInterval <= 0 {
		o.PollInterval = defaultHandoffPollInterval
	}
	if o.SourceLossWindow <= 0 {
		o.SourceLossWindow = defaultActivePrimaryLossWindow
	}
	return o
}

// ExecuteHandoff moves the primary role from a healthy, writable source to a
// direct replica without losing committed transactions. It is the
// maintenance counterpart of Execute: where the emergency path promotes
// whatever the candidate has after a best-effort fence and relay-log drain,
// the handoff promotes only once the candidate provably contains everything
// the fenced source committed, and otherwise gives the source back its
// writes and returns an error.
//
// The sequence:
//  1. Confirm the source is writable (that is the state an abort restores).
//  2. Read the candidate's GTID_EXECUTED, then the source's, and refuse a
//     candidate holding transactions the source lacks: promoting it would
//     make that history authoritative. Then wait, unfenced, for the
//     candidate to contain the source's set, so the fenced phase below is
//     normally short. A refusal here pauses no writes.
//  3. Fence the source with super_read_only=ON. A failed fence aborts.
//  4. Kill application connections on the source (best effort).
//  5. Read the fenced source's GTID_EXECUTED; nothing can be added to it now.
//     Then rotate the source's binary log, best effort and bounded by
//     BinlogRotationTimeout, so the tail it wrote as the primary is a
//     sealed file its sidecar can archive.
//  6. Wait for the candidate to contain that set. A candidate applier error,
//     an unreadable or unparseable set, or the CatchUp budget, which runs
//     from step 3, aborts.
//  7. Promote the candidate, re-checking after STOP REPLICA and after
//     RESET REPLICA ALL that its set equals the fenced set: nothing
//     missing, nothing extra. Its binary log is rotated, best effort,
//     before its writes are enabled (promoteVerifiedFrom).
//
// Both waits probe the source too: if it stops answering for
// SourceLossWindow, the handoff ends with errActivePrimaryLost so emergency
// failover is not held off for the rest of the budget.
//
// Any abort before the candidate's read_only=OFF is issued clears both
// super_read_only and read_only on the source, provided the source still
// holds every transaction this handoff last read from it (abortHandoff).
// Once read_only=OFF has been issued the candidate may be accepting
// writes, so the source stays fenced.
func (f *FailoverController) ExecuteHandoff(ctx context.Context, candidate, source mysql.Checker, candidateSite string, opts HandoffOptions) (string, error) {
	opts = opts.withDefaults()
	clk := f.handoffClk(opts)

	// The source's probe, fence, connection kill and GTID reads all run on
	// one pinned session, so they reach the server the handoff identified:
	// a pooled call could reach a replacement pod behind the same address.
	var src mysql.Session
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		src, err = source.PinSession(probeCtx)
		return err
	}); err != nil {
		return "", f.refuseHandoff(candidateSite, fmt.Errorf("maintenance handoff: probe source: %w", err))
	}
	defer func() { _ = src.Close() }()
	var sourceReadOnly bool
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		sourceReadOnly, err = src.CheckReadOnly(probeCtx)
		return err
	}); err != nil {
		return "", f.refuseHandoff(candidateSite, fmt.Errorf("maintenance handoff: probe source: %w", err))
	}
	// The release of this handoff's fence unfences only the server it
	// fenced, so a source that cannot be identified is not fenced (V23).
	srcID, err := identifyServer(ctx, src)
	if err != nil {
		return "", f.refuseHandoff(candidateSite, fmt.Errorf("maintenance handoff: identify source: %w", err))
	}
	if sourceReadOnly {
		return "", f.refuseHandoff(candidateSite, errors.New("maintenance handoff: source is read-only; refusing to hand off from a fenced primary"))
	}

	// Everything before the fence (both reads and the catch-up wait) shares
	// one PreFenceCatchUp deadline, so a slow candidate cannot hold the
	// update, and with it emergency failover, for longer than that.
	preFenceDeadline := clk.Now().Add(opts.PreFenceCatchUp)
	preFenceCtx, cancelPreFence := ctx, func() {}
	if isRealClock(clk) {
		preFenceCtx, cancelPreFence = context.WithTimeout(ctx, opts.PreFenceCatchUp)
	}
	defer cancelPreFence()
	// Candidate first, then source: a transaction the candidate applies
	// between the two reads is already in the source's set when the source
	// is read, so anything left over is history the source never had.
	candidateSet, err := readGTIDSet(preFenceCtx, candidate)
	if err != nil {
		return "", f.refuseHandoff(candidateSite, fmt.Errorf("maintenance handoff: read candidate GTID set: %w", err))
	}
	current, err := readGTIDSet(preFenceCtx, src)
	if err != nil {
		return "", f.refuseHandoff(candidateSite, fmt.Errorf("maintenance handoff: read source GTID set: %w", err))
	}
	if extra := candidateSet.Subtract(current); !extra.IsEmpty() {
		divergent := newDivergentCandidateError(candidateSite, extra)
		f.logger.Warn("maintenance handoff refused; candidate has transactions the source lacks",
			"candidate", candidateSite, "extraTransactions", divergent.Transactions, "extraGtid", divergent.Gtid)
		return "", fmt.Errorf("maintenance handoff: %w", divergent)
	}
	remaining := max(preFenceDeadline.Sub(clk.Now()).Round(time.Millisecond), 0)
	if err := f.waitForCandidateGTIDs(preFenceCtx, candidate, source, current, remaining, opts); err != nil {
		return "", f.refuseHandoff(candidateSite,
			fmt.Errorf("maintenance handoff: candidate %s did not reach the source GTID set before fencing: %w", candidateSite, err))
	}

	// The fenced phase: fence, evict, read the fenced set and prove
	// catch-up, all against one deadline that starts with the fence.
	fencedDeadline := clk.Now().Add(opts.CatchUp)
	fencedCtx, cancelFenced := ctx, func() {}
	if isRealClock(clk) {
		fencedCtx, cancelFenced = context.WithTimeout(ctx, opts.CatchUp)
	}
	defer cancelFenced()
	endHold := func() {
		if opts.AfterSourceRelease != nil {
			opts.AfterSourceRelease()
		}
	}
	// releaseBlocked: the abort left the source fenced because another
	// site answers writable (writableBesideSource).
	releaseBlocked := false
	abort := func(budget time.Duration, held mysql.GTIDSet, cause error) error {
		// Withdraw, then lift: the hold ends right before the release
		// clears the fence, so the source's sidecars do not fence the
		// lift again (the deferred end below covers a release that lifts
		// nothing).
		return f.releaseFenceUnless(ctx, budget, handoffFenceRelease, candidateSite, "", source, srcID, held, cause, endHold,
			func(c context.Context) ReleaseBlockers {
				b := f.writableBesideSource(c, candidate, candidateSite, opts)
				releaseBlocked = b.blocked()
				return b
			})
	}
	// writeAttempted: the candidate may accept writes; promoted: it does.
	writeAttempted, promoted := false, false
	defer func() {
		if writeAttempted || promoted || releaseBlocked {
			// The source stays fenced and demoted until the topology
			// settles: the answers name it active until the promotion is
			// recorded, and the trackers until a poll reads the sites. A
			// source the abort left fenced beside a writable site stays
			// held too (until a poll observes another site active, or a
			// re-assert withdraws it): told it is active again, a
			// restarted sidecar of it would clear its fence through its
			// safety net beside that writer.
			if opts.LeaveSourceHeld != nil {
				opts.LeaveSourceHeld()
			}
			return
		}
		endHold()
	}()
	if err := withMySQLSafetyTimeout(fencedCtx, func(probeCtx context.Context) error {
		return src.SetSuperReadOnly(probeCtx, true)
	}); err != nil {
		// The statement may have applied before the error was returned.
		return "", abort(handoffRollbackTimeout, current, fmt.Errorf("maintenance handoff: fence source: %w", err))
	}
	if opts.SourceFenced != nil {
		opts.SourceFenced()
	}
	var killed int
	if err := withMySQLSafetyTimeout(fencedCtx, func(probeCtx context.Context) error {
		var err error
		killed, err = src.KillAppSessions(probeCtx)
		return err
	}); err != nil {
		f.logger.Warn("maintenance handoff: failed to kill app connections on source", "candidate", candidateSite, "error", err)
	} else {
		f.logger.Info("maintenance handoff: killed app connections on source", "candidate", candidateSite, "count", killed)
	}

	fencedRaw, fenced, err := readGTIDSetRaw(fencedCtx, src)
	if err != nil {
		return "", abort(handoffRollbackTimeout, current, fmt.Errorf("maintenance handoff: read fenced source GTID set: %w", err))
	}
	if !fenced.Contains(current) {
		// The fence can only stop the set from growing. A fenced set that
		// lacks transactions the source held a moment ago is a source
		// that restarted on older data in between; the abort finds the
		// same and leaves it read-only.
		return "", abort(handoffRollbackTimeout, current,
			errors.New("maintenance handoff: the fenced source no longer holds every transaction it held before the fence"))
	}
	f.logger.Info("maintenance handoff: fenced source", "candidate", candidateSite, "sourceGtid", fencedRaw)
	if f.simYield != nil {
		f.simYield(YieldHandoffFencedForSim + ":" + opts.SourceSite)
	}
	// The source is read-only and its set is final: rotate its binary log,
	// best effort, so the last transactions it took as the primary sit in
	// a sealed file its sidecar can archive (see rotateBinlog). Bounded by
	// BinlogRotationTimeout inside the fenced phase; whether it was
	// acknowledged changes nothing below.
	f.rotateBinlog(fencedCtx, source, opts.SourceSite, outgoingPrimaryRotation, "candidate", candidateSite)
	fencedRemaining := max(fencedDeadline.Sub(clk.Now()).Round(time.Millisecond), 0)
	if err := f.waitForCandidateGTIDs(fencedCtx, candidate, source, fenced, fencedRemaining, opts); err != nil {
		cause := fmt.Errorf("maintenance handoff: candidate %s did not reach the fenced source GTID set: %w", candidateSite, err)
		if errors.Is(err, errActivePrimaryLost) {
			return "", abort(handoffLostSourceRollbackTimeout, fenced, cause)
		}
		return "", abort(handoffRollbackTimeout, fenced, cause)
	}
	cancelFenced()
	f.logger.Info("maintenance handoff: candidate caught up to fenced source", "candidate", candidateSite, "sourceGtid", fencedRaw)
	if f.simYield != nil {
		f.simYield(YieldHandoffPromotingForSim + ":" + candidateSite)
	}

	// A safety-net clear of the source's fence that an answer served before
	// the hold started may still land after the fence: the grant waits it
	// out, and the gate below re-proves the fence on the pinned session
	// right before the clears. The wait is short and bounded (the startup
	// request's timeout, the clear's and the gate's slack, from an answer
	// that preceded the fence), so it is not held to the catch-up budget.
	if opts.SourceClearsSettledAt != nil {
		if settled := opts.SourceClearsSettledAt(); clk.Now().Before(settled) {
			f.logger.Info("maintenance handoff: waiting for a safety-net clear of the source's fence that may still land",
				"candidate", candidateSite, "until", settled.UTC().Format(time.RFC3339Nano))
			if err := f.sleepCatchUp(ctx, settled.Sub(clk.Now())); err != nil {
				return "", abort(handoffRollbackTimeout, fenced, fmt.Errorf("maintenance handoff: %w", err))
			}
		}
	}
	gate := func(gateCtx context.Context) error {
		return reproveSourceFence(gateCtx, src, srcID, fenced)
	}
	promotionGtid, stage, err := f.promoteVerifiedWith(ctx, candidate, candidateSite, fenced,
		promoteHooks{confirmed: opts.ObservePromoted, gate: gate, granting: opts.Granting, checkClear: opts.CheckClear})
	if err != nil {
		if stage == promoteStageWriteAttempted {
			writeAttempted = true
			return "", &HandoffWriteAttemptedError{Candidate: candidateSite, PromotionGtid: promotionGtid, Err: err}
		}
		abortErr := fmt.Errorf("maintenance handoff: promote %s: %w", candidateSite, err)
		switch stage {
		case promoteStageReplicaStopped:
			// The channel is intact; let the candidate keep replicating.
			if restartErr := f.restartCandidateReplication(ctx, candidate, source, candidateSite, nil); restartErr != nil {
				abortErr = fmt.Errorf("%w (candidate replication restart failed: %v)", abortErr, restartErr)
			}
		case promoteStageReplicaReset:
			// The channel may be gone; re-create it so the standby keeps
			// replicating from the source it was proven against.
			if opts.RestoreReplication.Host == "" {
				abortErr = fmt.Errorf("%w (candidate replication may have been reset and must be reconfigured)", abortErr)
				f.logger.Warn("maintenance handoff: failed to restore candidate replication channel after abort",
					"candidate", candidateSite, "error", "no replication source configured for the handoff")
			} else if restoreErr := f.restartCandidateReplication(ctx, candidate, source, candidateSite, &opts.RestoreReplication); restoreErr != nil {
				abortErr = fmt.Errorf("%w (candidate replication may have been reset and could not be restored: %v)", abortErr, restoreErr)
			}
		}
		return "", abort(handoffRollbackTimeout, fenced, abortErr)
	}
	promoted = true
	return promotionGtid, nil
}

// errSourceFenceNotHeld refuses a maintenance handoff's grant whose pinned
// re-proof of the source's fence failed: the source is (or may be) the
// writer, so the candidate is given nothing.
var errSourceFenceNotHeld = errors.New("maintenance handoff: the source's fence is not proven right before the grant")

// reproveSourceFence is the maintenance handoff's last check before the
// candidate's clears (Sol-2): on the session pinned to the source it
// fenced, the source must be the same server (pod and server_uuid, when
// the handoff identified them), read super_read_only=1, and hold exactly
// the fenced set. A safety-net clear that landed after the fence, or any
// write since, fails it, and the handoff aborts with nothing granted.
func reproveSourceFence(ctx context.Context, src mysql.Session, fencedID sessionIdentity, fenced mysql.GTIDSet) error {
	if fencedID.identified {
		now, err := probeSessionIdentity(ctx, src)
		if err != nil {
			return fmt.Errorf("%w: read the source's identity: %v", errSourceFenceNotHeld, err)
		}
		if now.probe.Hostname != fencedID.probe.Hostname {
			return fmt.Errorf("%w: the pinned session reaches pod %q, not %q", errSourceFenceNotHeld, now.probe.Hostname, fencedID.probe.Hostname)
		}
		if !now.probe.SuperReadOnly {
			return fmt.Errorf("%w: the source reads super_read_only=0", errSourceFenceNotHeld)
		}
	} else {
		// A session that cannot identify its server (a test fake): its
		// super_read_only, or read_only where it cannot read that either.
		var fenced bool
		err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
			var err error
			fenced, err = src.CheckSuperReadOnly(c)
			if errors.Is(err, mysql.ErrSessionUnsupported) {
				fenced, err = src.CheckReadOnly(c)
			}
			return err
		})
		if err != nil {
			return fmt.Errorf("%w: read the source's super_read_only: %v", errSourceFenceNotHeld, err)
		}
		if !fenced {
			return fmt.Errorf("%w: the source reads super_read_only=0", errSourceFenceNotHeld)
		}
	}
	var snap mysql.GTIDSnapshot
	if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		snap, err = src.ReadGTIDSnapshot(c)
		return err
	}); err != nil {
		if errors.Is(err, mysql.ErrSessionUnsupported) {
			return nil
		}
		return fmt.Errorf("%w: read the source's GTID set: %v", errSourceFenceNotHeld, err)
	}
	if fencedID.serverUUID != "" && !strings.EqualFold(snap.ServerUUID, fencedID.serverUUID) {
		return fmt.Errorf("%w: the pinned session reaches server_uuid %s, not %s", errSourceFenceNotHeld, snap.ServerUUID, fencedID.serverUUID)
	}
	have, err := mysql.ParseGTIDSet(snap.GtidExecuted)
	if err != nil {
		return fmt.Errorf("%w: parse the source's GTID set: %v", errSourceFenceNotHeld, err)
	}
	if !have.Contains(fenced) || !fenced.Contains(have) {
		return fmt.Errorf("%w: the source's GTID set changed since the fence", errSourceFenceNotHeld)
	}
	return nil
}

// restartCandidateReplication restarts replication on the candidate after
// an aborted promotion, best effort, on the pooled checker (the pinned
// promotion connection may be what failed). With channel set, it first
// re-creates the channel, for an abort that may have followed RESET
// REPLICA ALL; CHANGE REPLICATION SOURCE with auto-positioning is safe on
// a stopped channel that still exists.
//
// The channel is re-created only toward a source that holds every
// transaction the candidate holds, read on the pooled checkers right
// before (the address the channel names, whichever server it reaches
// now): the source may have restarted on an older data directory since
// the candidate was proven against it, or its pod been replaced, and a
// replica pointed at a source that lacks its transactions is divergent
// with no error to show it. Without that proof the candidate is left
// without a channel, for the topology manager's recovery, which compares
// the sites before it configures one.
func (f *FailoverController) restartCandidateReplication(ctx context.Context, candidate, source mysql.Checker, candidateSite string, channel *mysql.ReplicationSourceOpts) error {
	restartCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handoffRollbackTimeout)
	defer cancel()
	if channel != nil {
		if err := sourceHoldsCandidate(restartCtx, candidate, source); err != nil {
			f.logger.Warn("maintenance handoff: failed to restore candidate replication channel after abort", "candidate", candidateSite, "error", err)
			return err
		}
		if err := candidate.ChangeReplicationSource(restartCtx, *channel); err != nil {
			f.logger.Warn("maintenance handoff: failed to restore candidate replication channel after abort", "candidate", candidateSite, "error", err)
			return err
		}
	}
	if err := candidate.StartReplica(restartCtx); err != nil {
		f.logger.Warn("maintenance handoff: failed to restart replication on candidate after abort", "candidate", candidateSite, "error", err)
		return err
	}
	if channel != nil {
		f.logger.Info("maintenance handoff: restored candidate replication channel", "candidate", candidateSite, "host", channel.Host)
	}
	return nil
}

// sourceHoldsCandidate reads the candidate's GTID_EXECUTED, then the
// source's, and fails unless the source holds the candidate's set.
// Candidate first: what it applies between the reads is already in the
// source's set when the source is read.
func sourceHoldsCandidate(ctx context.Context, candidate, source mysql.Checker) error {
	have, err := readGTIDSet(ctx, candidate)
	if err != nil {
		return fmt.Errorf("read the candidate's GTID set before re-creating its channel: %w", err)
	}
	src, err := readGTIDSet(ctx, source)
	if err != nil {
		return fmt.Errorf("read the source's GTID set before re-creating the candidate's channel: %w", err)
	}
	if missing := have.Subtract(src); !missing.IsEmpty() {
		return fmt.Errorf("the source lacks %d transactions the candidate holds (%s): the channel is not re-created",
			missing.TransactionCount(), truncateGtidSet(missing.String()))
	}
	return nil
}

// The abort reads the candidate directly as well as checking the
// topology manager's current evidence. No SQL runs under the gate locks.
func (f *FailoverController) writableBesideSource(ctx context.Context, candidate mysql.Checker, candidateSite string, opts HandoffOptions) ReleaseBlockers {
	var readOnly bool
	err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		if opts.ProbePeer != nil {
			readOnly, err = opts.ProbePeer(c, candidateSite, candidate)
		} else {
			readOnly, err = candidate.CheckReadOnly(c)
		}
		return err
	})
	var b ReleaseBlockers
	if opts.ReleaseCheck != nil {
		b = opts.ReleaseCheck()
	}
	if err == nil && !readOnly && !slices.Contains(b.Writable, candidateSite) {
		b.Writable = append(b.Writable, candidateSite)
		sort.Strings(b.Writable)
	}
	return b
}

// refuseHandoff logs a handoff refused before the source was fenced, so
// no writes were paused and there is nothing to roll back.
func (f *FailoverController) refuseHandoff(candidateSite string, cause error) error {
	f.logger.Warn("maintenance handoff refused; source not fenced", "candidate", candidateSite, "error", cause)
	return cause
}

// The handoff's abort (releaseFence with handoffFenceRelease) gives the
// source its writes back after a handoff failed
// before the candidate could accept writes, and returns cause annotated with
// the rollback outcome. Both flags are cleared: super_read_only=ON also sets
// read_only=ON, and clearing super_read_only alone leaves it set.
//
// The abort lifts this handoff's fence and nothing else. A source that
// restarted since it was fenced is read-only by its own start, and
// whether it may be written again is the topology manager's re-assert to
// decide, which compares it with its peers once the update has ended: it
// may have come back on older data (its volume came back older, or a
// crash lost the tail of its logs), and made writable it would issue the
// lost GTIDs again. Two things show a restart:
//
//   - read_only is ON while super_read_only is OFF. The fence sets
//     super_read_only; mysqld starts with read_only alone.
//   - the source no longer holds every transaction of held, its GTID set
//     as this handoff last read it. This also covers a source whose
//     sidecar fenced it at its start, which the flags cannot tell from
//     this handoff's fence.
//
// What neither shows: a source that restarted between the fence and the
// read of its fenced set, was fenced by its sidecar at its start, and
// lost fewer transactions than it had committed since the read before
// the fence. The release needs both reads: the source's identity and
// flags, read again within the rollback budget while it fails (the abort
// may be for that very read failing), and its GTID set. Without either it
// unfences nothing and logs the unfence failure with the read's error
// (V22, V23); the primary re-assert decides about the source later.

// fenceReleaseText is the wording of one caller of releaseFence: its log
// messages (each is in the log schema) and the suffixes it appends to the
// cause. The *Err formats take the cause (%w), then a transaction count
// (%d) or, for failedErr, the unfence error (%v).
type fenceReleaseText struct {
	restartedLog, restartedErr       string
	writableLossLog, writableLossErr string
	unknownLossLog, unknownLossErr   string
	readOnlyLossLog, readOnlyLossErr string
	failedLog, failedErr             string
	doneLog                          string
	// anotherServerLog is logged, and anotherServerErr (the cause, %w)
	// returned, when the source's address now reaches a server other than
	// the one the operation fenced: nothing is unfenced.
	anotherServerLog, anotherServerErr string
	// otherWritableLog is logged, and otherWritableErr (the cause, %w, then
	// the sites, %s) returned, when another site answers writable right
	// before the release (releaseFenceUnless): nothing is unfenced.
	otherWritableLog, otherWritableErr string
	pendingClearsErr                   string
}

var (
	// handoffFenceRelease is the maintenance handoff's abort.
	handoffFenceRelease = fenceReleaseText{
		restartedLog:     "maintenance handoff: source left read-only: it restarted during the handoff",
		restartedErr:     "%w; source left read-only: it restarted during the handoff and is read-only by its own start, not by the handoff's fence",
		writableLossLog:  "maintenance handoff: source is writable and no longer holds transactions it held before the handoff",
		writableLossErr:  "%w; source is writable without %d transactions it held before the handoff (restarted on older data, and not fenced by the handoff any more); it was left as found",
		unknownLossLog:   "maintenance handoff: source not unfenced: it no longer holds transactions it held before the handoff",
		unknownLossErr:   "%w; source not unfenced: it lacks %d transactions it held before the handoff (restarted on older data?); whether it is read-only could not be read",
		readOnlyLossLog:  "maintenance handoff: source left read-only: it no longer holds transactions it held before the handoff",
		readOnlyLossErr:  "%w; source left read-only: it lacks %d transactions it held before the handoff (restarted on older data?)",
		failedLog:        "maintenance handoff: rollback failed: source may be left read-only",
		failedErr:        "%w; source unfence failed: %v",
		doneLog:          "maintenance handoff aborted; source unfenced",
		anotherServerLog: "maintenance handoff: not unfencing: the source's address now reaches another server",
		anotherServerErr: "%w; source not unfenced: its address now reaches another server than the one the handoff fenced",
		otherWritableLog: "maintenance handoff: source left fenced: another site answers writable",
		otherWritableErr: "%w; source left fenced: %s answers writable",
		pendingClearsErr: "%w; source left fenced: safety-net clears pending on %s",
	}
	// emergencyFenceRelease is the abort of an emergency failover whose
	// candidate did not catch up with the old primary it fenced.
	emergencyFenceRelease = fenceReleaseText{
		restartedLog:     "emergency failover: old primary left read-only: it restarted during the failover",
		restartedErr:     "%w; old primary left read-only: it restarted during the failover and is read-only by its own start, not by the failover's fence",
		writableLossLog:  "emergency failover: old primary is writable and no longer holds transactions it held at the fence",
		writableLossErr:  "%w; old primary is writable without %d transactions it held at the fence (restarted on older data, and not fenced by the failover any more); it was left as found",
		unknownLossLog:   "emergency failover: old primary not unfenced: it no longer holds transactions it held at the fence",
		unknownLossErr:   "%w; old primary not unfenced: it lacks %d transactions it held at the fence (restarted on older data?); whether it is read-only could not be read",
		readOnlyLossLog:  "emergency failover: old primary left read-only: it no longer holds transactions it held at the fence",
		readOnlyLossErr:  "%w; old primary left read-only: it lacks %d transactions it held at the fence (restarted on older data?)",
		failedLog:        "emergency failover: unfence failed: old primary may be left read-only",
		failedErr:        "%w; old primary unfence failed: %v",
		doneLog:          "emergency failover aborted; old primary unfenced",
		anotherServerLog: "emergency failover: not unfencing: the old primary's address now reaches another server",
		anotherServerErr: "%w; old primary not unfenced: its address now reaches another server than the one the failover fenced",
		otherWritableLog: "emergency failover: old primary left fenced: another site answers writable",
		otherWritableErr: "%w; old primary left fenced: %s answers writable",
		pendingClearsErr: "%w; old primary left fenced: safety-net clears pending on %s",
	}
)

// releaseFence lifts the fence one operation set on source and nothing
// else, after that operation aborted before any other site could accept
// writes; see the handoff's abort above for what it refuses to lift. held is the
// source's GTID set as the operation last read it. It returns cause
// annotated with the outcome, and logs it with t's wording.
//
// Every read and the unfence run on one pinned session, and only once that
// session reaches the server the operation fenced (fencedID: the same pod
// and server_uuid; not checked when the operation could not identify it).
// A source whose address now reaches another server, a replacement pod, is
// left as it is: lifting that server's fence would make a pod writable
// that no operation proved anything about. before (the emergency path's
// demotion withdrawal) runs after that check, right before the release.
// oldPrimary names the source in the emergency path's log lines.
func (f *FailoverController) releaseFence(ctx context.Context, budget time.Duration, t fenceReleaseText, candidateSite, oldPrimary string, source mysql.Checker,
	fencedID sessionIdentity, held mysql.GTIDSet, cause error, before func()) error {
	return f.releaseFenceUnless(ctx, budget, t, candidateSite, oldPrimary, source, fencedID, held, cause, before, nil)
}

// releaseFenceUnless is releaseFence with blockedBy, asked right before
// the release (after every check of the source, before before and the
// clears): the sites it names answer writable, and the release, a write
// grant, would run past them. Nothing is unfenced then and before does not
// run; t.otherWritableLog is logged (plans/final.md §1, write_grant_evidence.go).
func (f *FailoverController) releaseFenceUnless(ctx context.Context, budget time.Duration, t fenceReleaseText, candidateSite, oldPrimary string, source mysql.Checker,
	fencedID sessionIdentity, held mysql.GTIDSet, cause error, before func(), blockedBy func(context.Context) ReleaseBlockers) error {
	rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()
	// Every line names the old primary in the emergency path (V21).
	named := func(fields ...any) []any {
		if oldPrimary != "" {
			return append([]any{"oldPrimary", oldPrimary}, fields...)
		}
		return fields
	}
	failed := func(err error) error {
		f.logger.Error(t.failedLog, named("candidate", candidateSite, "cause", cause, "error", err)...)
		return fmt.Errorf(t.failedErr, cause, err)
	}
	// The source's identity and flags as they are now, on a pinned
	// session, read again while the read fails (releaseProbeAttempts, within
	// the budget): a failed read is no evidence about the server (V22).
	clk := f.clk()
	start := clk.Now()
	var sess mysql.Session
	var now sessionIdentity
	for attempt := 1; ; attempt++ {
		var err error
		if err = withMySQLSafetyTimeout(rbCtx, func(probeCtx context.Context) error {
			var perr error
			sess, perr = source.PinSession(probeCtx)
			return perr
		}); err == nil {
			if now, err = probeSessionIdentity(rbCtx, sess); err != nil {
				_ = sess.Close()
				sess = nil
			}
		}
		if err == nil {
			break
		}
		if attempt >= releaseProbeAttempts || rbCtx.Err() != nil || clk.Since(start) >= budget {
			return failed(err)
		}
		if serr := f.sleepCatchUp(rbCtx, releaseProbeRetryInterval); serr != nil {
			return failed(errors.Join(err, serr))
		}
	}
	defer func() { _ = sess.Close() }()
	if fencedID.identified || fencedID.serverUUID != "" {
		if err := withMySQLSafetyTimeout(rbCtx, func(probeCtx context.Context) error {
			snap, err := sess.ReadGTIDSnapshot(probeCtx)
			if err == nil {
				now.serverUUID = snap.ServerUUID
			}
			return err
		}); err != nil && !errors.Is(err, mysql.ErrSessionUnsupported) && fencedID.serverUUID != "" {
			return failed(fmt.Errorf("read the source's server_uuid: %w", err))
		}
		same, unknown := serverMatch(fencedID, now)
		if unknown {
			// The pod matches, but only one read has the server_uuid: the
			// pod name alone does not prove the server is the one fenced
			// (Sol-4). Nothing is unfenced; the re-assert decides later.
			return failed(fmt.Errorf("pod %q answers, but its server_uuid cannot be compared with the fenced server's", now.probe.Hostname))
		}
		if !same {
			f.logger.Warn(t.anotherServerLog, named("candidate", candidateSite, "pod", now.probe.Hostname, "fencedPod", fencedID.probe.Hostname)...)
			return fmt.Errorf(t.anotherServerErr, cause)
		}
	}
	readOnly, superReadOnly := now.probe.ReadOnly, now.probe.SuperReadOnly
	if now.sroKnown && readOnly && !superReadOnly {
		f.logger.Error(t.restartedLog, named("candidate", candidateSite, "cause", cause)...)
		return fmt.Errorf(t.restartedErr, cause)
	}
	// The set it holds now: without it nothing says the source still holds
	// what it held (V23).
	_, current, readErr := readGTIDSetRaw(rbCtx, sess)
	if readErr != nil {
		return failed(fmt.Errorf("read the source's GTID set: %w", readErr))
	}
	if missing := held.Subtract(current); !missing.IsEmpty() {
		if !readOnly {
			// Not behind any fence: it restarted on older data and came up
			// writable, or something else made it writable. Nothing is
			// sent to it. It is the group's primary now, without
			// transactions it issued; the replica GTID audit reports them
			// on the site that still holds them, and that it is the
			// primary which lacks them (crossCheckOwnLoss).
			f.logger.Error(t.writableLossLog, named(
				"candidate", candidateSite, "cause", cause,
				"missingTransactions", missing.TransactionCount(), "missingGtid", truncateGtidSet(missing.String()))...)
			return fmt.Errorf(t.writableLossErr, cause, missing.TransactionCount())
		}
		f.logger.Error(t.readOnlyLossLog, named(
			"candidate", candidateSite, "cause", cause,
			"missingTransactions", missing.TransactionCount(), "missingGtid", truncateGtidSet(missing.String()))...)
		return fmt.Errorf(t.readOnlyLossErr, cause, missing.TransactionCount())
	}
	if blockedBy != nil {
		if b := blockedBy(rbCtx); b.blocked() {
			sites, pending := strings.Join(b.Writable, ","), strings.Join(b.PendingClears, ",")
			f.logger.Warn(t.otherWritableLog, named("candidate", candidateSite, "sites", sites, "pendingClears", pending, "pendingProofs", strings.Join(b.PendingProofs, ", "), "cause", cause)...)
			if sites != "" {
				return fmt.Errorf(t.otherWritableErr, cause, sites)
			}
			return fmt.Errorf(t.pendingClearsErr, cause, pending)
		}
	}
	if before != nil {
		before()
	}
	rbErr := errors.Join(sess.SetSuperReadOnly(rbCtx, false), sess.SetReadOnly(rbCtx, false))
	if rbErr != nil {
		return failed(rbErr)
	}
	f.logger.Warn(t.doneLog, named("candidate", candidateSite, "error", cause)...)
	return cause
}

// releaseProbeAttempts and releaseProbeRetryInterval bound releaseFence's
// reads of a source whose identity read failed, within its budget: a few
// quick retries for a connection that broke, not the whole budget for a
// source that is gone (a lost source's release is bounded short so the
// emergency failover the update holds off can act).
const (
	releaseProbeAttempts      = 3
	releaseProbeRetryInterval = 200 * time.Millisecond
)

// identifyServer reads the pod and server_uuid of the server sess is
// pinned to, for a later sameServer check. A session that cannot identify
// its server (mysql.ErrSessionUnsupported: a test fake) returns the zero
// identity, which the check skips; any other failure is returned, and the
// caller does not fence a server it could not identify (V23).
func identifyServer(ctx context.Context, sess mysql.Session) (sessionIdentity, error) {
	var id sessionIdentity
	err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		p, err := sess.ProbeIdentity(probeCtx)
		if errors.Is(err, mysql.ErrSessionUnsupported) {
			return nil
		}
		if err != nil {
			return err
		}
		id.probe, id.identified, id.sroKnown = p, true, true
		snap, err := sess.ReadGTIDSnapshot(probeCtx)
		if errors.Is(err, mysql.ErrSessionUnsupported) {
			return nil
		}
		if err != nil {
			return err
		}
		id.serverUUID = snap.ServerUUID
		return nil
	})
	return id, err
}

// waitForCandidateGTIDs polls the candidate until its GTID_EXECUTED contains
// want, the candidate's applier reports an error, the source stops
// answering for opts.SourceLossWindow, or timeout elapses. Every probe runs
// under the wait's deadline, so a slow probe cannot stretch it.
func (f *FailoverController) waitForCandidateGTIDs(ctx context.Context, candidate, source mysql.Checker, want mysql.GTIDSet, timeout time.Duration, opts HandoffOptions) error {
	clk := f.handoffClk(opts)
	deadline := clk.Now().Add(timeout)
	waitCtx, cancel := ctx, func() {}
	if isRealClock(clk) {
		waitCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()
	budgetExpired := func() bool {
		return (waitCtx.Err() != nil && ctx.Err() == nil) || timeout <= 0 || !clk.Now().Before(deadline)
	}
	var (
		have            mysql.GTIDSet
		lastReadErr     error
		sourceLostSince time.Time
	)
	for {
		_, parsed, err := readGTIDSetRaw(waitCtx, candidate)
		switch {
		case err == nil:
			have, lastReadErr = parsed, nil
			if have.Contains(want) && !budgetExpired() && ctx.Err() == nil {
				return nil
			}
		case errors.Is(err, errUnparseableGTID):
			return err
		default:
			lastReadErr = err
		}

		var rs *mysql.ReplicaStatus
		if probeErr := withMySQLSafetyTimeout(waitCtx, func(probeCtx context.Context) error {
			var err error
			rs, err = candidate.ShowReplicaStatus(probeCtx)
			return err
		}); probeErr == nil && rs != nil && rs.LastSQLError != "" {
			return fmt.Errorf("candidate SQL thread error: %d: %s", rs.LastSQLErrno, rs.LastSQLError)
		}

		sourceErr := withMySQLSafetyTimeout(waitCtx, func(probeCtx context.Context) error {
			_, err := source.CheckReadOnly(probeCtx)
			return err
		})
		switch {
		case sourceErr == nil:
			sourceLostSince = time.Time{}
		case budgetExpired() || ctx.Err() != nil:
			// The wait's own deadline or cancellation, not evidence
			// about the source.
		case sourceLostSince.IsZero():
			sourceLostSince = clk.Now()
		case clk.Since(sourceLostSince) >= opts.SourceLossWindow:
			return fmt.Errorf("%w: %v", errActivePrimaryLost, sourceErr)
		}

		if !budgetExpired() && ctx.Err() == nil {
			sleep := opts.PollInterval
			if left := deadline.Sub(clk.Now()); left < sleep {
				sleep = left
			}
			if sleep > 0 {
				t := clk.NewTimer(sleep)
				select {
				case <-waitCtx.Done():
					t.Stop()
				case <-t.C():
					if !budgetExpired() {
						continue
					}
				}
			}
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return ctx.Err()
		}
		if have == nil {
			return fmt.Errorf("timed out after %s; last GTID read failed: %w", timeout, lastReadErr)
		}
		missing := want.Subtract(have)
		if missing.IsEmpty() {
			return fmt.Errorf("timed out after %s: catch-up was confirmed only after the budget expired", timeout)
		}
		return fmt.Errorf("timed out after %s with %d transactions missing (%s)",
			timeout, missing.TransactionCount(), truncateGtidHint(missing.String()))
	}
}

var errUnparseableGTID = errors.New("unparseable GTID set")

// DivergentCandidateError reports a maintenance handoff refused because the
// candidate holds transactions the source never committed. Promoting it
// would make that history authoritative, so the handoff never does.
type DivergentCandidateError struct {
	Candidate string
	// Transactions and Gtid describe the candidate's extra set (Gtid may
	// be truncated for very long sets).
	Transactions int64
	Gtid         string
}

func (e *DivergentCandidateError) Error() string {
	return fmt.Sprintf("candidate %s has %d transactions the source lacks (%s); reclone it or make the source contain them",
		e.Candidate, e.Transactions, e.Gtid)
}

func newDivergentCandidateError(candidate string, extra mysql.GTIDSet) *DivergentCandidateError {
	return &DivergentCandidateError{
		Candidate:    candidate,
		Transactions: extra.TransactionCount(),
		Gtid:         truncateGtidSet(extra.String()),
	}
}

// maxLoggedGtidSet bounds a GTID set copied into a log record or error:
// a long-diverged site can carry thousands of intervals.
const maxLoggedGtidSet = 1024

func truncateGtidSet(s string) string {
	if len(s) <= maxLoggedGtidSet {
		return s
	}
	return s[:maxLoggedGtidSet] + "…"
}

func readGTIDSet(ctx context.Context, c gtidExecutedReader) (mysql.GTIDSet, error) {
	_, set, err := readGTIDSetRaw(ctx, c)
	return set, err
}

// readGTIDSetRaw reads and parses GTID_EXECUTED with the MySQL safety
// timeout. A parse failure wraps errUnparseableGTID.
// gtidExecutedReader is what readGTIDSetRaw needs: a mysql.Checker or a
// pinned mysql.Session.
type gtidExecutedReader interface {
	GetGtidExecuted(ctx context.Context) (string, error)
}

func readGTIDSetRaw(ctx context.Context, c gtidExecutedReader) (string, mysql.GTIDSet, error) {
	var raw string
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		raw, err = c.GetGtidExecuted(probeCtx)
		return err
	}); err != nil {
		return "", nil, err
	}
	set, err := mysql.ParseGTIDSet(raw)
	if err != nil {
		return "", nil, fmt.Errorf("%w %q: %v", errUnparseableGTID, truncateGtidHint(raw), err)
	}
	return raw, set, nil
}
