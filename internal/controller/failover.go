package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// FailoverController orchestrates MySQL failover between sites.
type FailoverController struct {
	logger *slog.Logger
	// clock bounds the best-effort binary log rotations (rotateBinlog) and
	// the emergency catch-up gate, so a simulation's fake clock decides
	// when one has taken too long.
	clock clock.Clock
	// catchUpSleep, when set, replaces the wait between the catch-up
	// gate's probes (SetCatchUpSleepForSim).
	catchUpSleep func(ctx context.Context, d time.Duration) error
	// simYield, when set (DST only), yields inside promote outside all locks.
	// Nil in production.
	simYield func(point string)
}

// NewFailoverController creates a new FailoverController.
func NewFailoverController(logger *slog.Logger) *FailoverController {
	return NewFailoverControllerWithClock(logger, clock.RealClock{})
}

// NewFailoverControllerWithClock creates a FailoverController with an
// injectable clock, for tests and simulations that drive time themselves.
func NewFailoverControllerWithClock(logger *slog.Logger, clk clock.Clock) *FailoverController {
	return &FailoverController{logger: logger, clock: clk}
}

// BinlogRotationTimeout bounds one best-effort FLUSH BINARY LOGS on the
// failover path, connection setup included. A flush that has not answered
// by then is abandoned and the promotion, handoff or reclone continues.
const BinlogRotationTimeout = time.Second

// binlogFlusher is the part of mysql.Checker a rotation needs.
type binlogFlusher interface {
	FlushBinaryLogs(ctx context.Context) error
}

// binlogRotation names one use of rotateBinlog by its two log messages
// (both are in the log schema).
type binlogRotation struct {
	done   string
	failed string
}

var (
	// promotionRotation seals a promotion candidate's replica-era binary
	// log before its writes are enabled.
	promotionRotation = binlogRotation{done: "promotion binlog rotated", failed: "promotion binlog rotation failed"}
	// outgoingPrimaryRotation seals a fenced primary's writable-era tail
	// during a planned handoff, so its sidecar can archive it.
	outgoingPrimaryRotation = binlogRotation{done: "outgoing primary binlog rotated", failed: "outgoing primary binlog rotation failed"}
	// preRecloneRotation seals a reclone recipient's binary log before
	// CLONE wipes its data directory.
	preRecloneRotation = binlogRotation{done: "pre-reclone binlog rotated", failed: "pre-reclone binlog rotation failed"}
)

// rotateBinlog sends one best-effort FLUSH BINARY LOGS to site and reports
// whether it was acknowledged within BinlogRotationTimeout. It never blocks
// its caller longer than that and never fails it: on an error, a timeout or
// a cancelled ctx it logs r.failed at WARN and returns false; on success it
// logs r.done with the duration, so the cost is measurable.
//
// The flush runs in a goroutine and the wait is bounded by the controller's
// clock rather than by a context deadline: the caller continues at the
// bound even if the statement, or the connection attempt behind it, ignores
// cancellation (a blackholed address answers only at the driver's own I/O
// deadline). The abandoned call is cancelled; mysql.Checker.FlushBinaryLogs
// runs on a connection of its own, so that neither breaks a pinned session
// nor occupies a pooled connection. The server may still complete an
// abandoned rotation later, even after writes were enabled. That is one
// more rotation at an arbitrary point, which nothing depends on.
func (f *FailoverController) rotateBinlog(ctx context.Context, c binlogFlusher, site string, r binlogRotation, attrs ...any) bool {
	clk := f.clock
	if clk == nil {
		clk = clock.RealClock{}
	}
	start := clk.Now()
	if err := ctx.Err(); err != nil {
		fields := append([]any{"site", site, "durationMs", clk.Since(start).Milliseconds()}, attrs...)
		f.logger.Warn(r.failed, append(fields, "timedOut", false, "error", err)...)
		return false
	}
	// The timer exists before the flush starts: a simulated flush advances
	// a fake clock from inside the call.
	timer := clk.NewTimer(BinlogRotationTimeout)
	defer timer.Stop()
	flushCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.FlushBinaryLogs(flushCtx) }()
	var err error
	timedOut := false
	select {
	case err = <-done:
	case <-timer.C():
		timedOut = true
		err = fmt.Errorf("no answer within %s; continuing without it", BinlogRotationTimeout)
	case <-ctx.Done():
		err = ctx.Err()
	}
	fields := append([]any{"site", site, "durationMs", clk.Since(start).Milliseconds()}, attrs...)
	if err != nil {
		f.logger.Warn(r.failed, append(fields, "timedOut", timedOut, "error", err)...)
		return false
	}
	f.logger.Info(r.done, fields...)
	return true
}

// Execute performs an emergency failover with the default options; see
// ExecuteWithOptions.
// Returns the candidate's GTID executed set captured just before promotion (before it accepts writes).
func (f *FailoverController) Execute(ctx context.Context, candidate mysql.Checker, oldPrimary mysql.Checker, candidateSite string) (string, error) {
	return f.ExecuteWithOptions(ctx, candidate, oldPrimary, candidateSite, FailoverOptions{})
}

// ExecuteWithOptions performs an emergency failover: it publishes the
// demotion of every old primary (opts.PublishDemotion), fences each one it
// reaches on a pinned session, waits for the candidate to catch up with
// every member that answered the fence, asks the fence gate, drains the
// candidate's relay log, asks the gate again and promotes the candidate.
//
// The members are opts.OldPrimaries, or oldPrimary alone. A member the gate
// already proved gone (its mysqld stopped) is sent nothing.
//
// When a member answers the fence it is still the only holder of whatever
// it committed that the candidate has not received, so the candidate must
// execute the member's whole fenced GTID_EXECUTED before it is promoted
// (waitForEmergencyCatchUp, within opts.CatchUp), read on the member's
// pinned session. If it does not, nothing is sent to the candidate and a
// *CandidateNotCaughtUpError is returned; the first member in catch-up
// precedence that was writable before this fence is made writable again on
// the server it fenced (releaseFence); every other member stays fenced:
// one that was read-only before is left as it was (OldPrimaryLeftFenced),
// one that was writable too stays fenced beside the one that got its
// writes back (OldPrimaryLeftFencedBesideAnother). A member that answers
// writable after its fence failed refuses the failover too
// (*OldPrimaryNotFencedError).
//
// The operator's own fence never skips the gate (plans/final.md D13): the
// address may have reached a replacement pod, and the old pod may still
// run. opts.OldPrimaryFenceGate is asked before the candidate is touched and
// again after the drain, so a fence failure reported during the drain still
// stops the promotion.
//
// When a member does not answer (the usual emergency, a dead primary), or
// stops answering during the wait, nothing is waited for: availability
// comes first, and what the candidate never received is reported by
// old-primary recovery. opts.AllowDivergentOldPrimary skips the wait for a
// split-brain winner, which can never contain the loser's writes.
//
// Application connections on a member are killed only once it is fenced,
// on the fence's own connection: an unfenced primary would take them back.
func (f *FailoverController) ExecuteWithOptions(ctx context.Context, candidate mysql.Checker, oldPrimary mysql.Checker, candidateSite string, opts FailoverOptions) (string, error) {
	return f.executeEmergency(ctx, candidate, oldPrimary, candidateSite, opts, nil)
}

// executeEmergency is ExecuteWithOptions with the attempt marker's hooks
// (emergency_attempt.go; nil writes none). With hooks, the phase-1 (intent)
// marker write starts right after the first gate pass and runs alongside
// the relay-log drain; promote awaits it before STOP REPLICA, and awaits
// the phase-2 (prepared) write before the final gate.
func (f *FailoverController) executeEmergency(ctx context.Context, candidate mysql.Checker, oldPrimary mysql.Checker, candidateSite string,
	opts FailoverOptions, attempt *attemptHooks) (string, error) {
	opts = opts.withDefaults()
	members := opts.members(oldPrimary)
	if opts.PublishDemotion != nil && len(members) > 0 {
		opts.PublishDemotion()
	}
	// A catch-up refusal can come after a safety-net deadline that
	// had not passed when we first fenced the members.
	opts.releaseStart = f.clk().Now()
	var fenced []*fencedOldPrimary
	defer func() {
		for _, m := range fenced {
			m.close()
		}
	}()
	var gone []string
	for _, m := range members {
		if m.Checker == nil {
			continue
		}
		if m.Gone {
			f.logger.Info("emergency failover: the old primary's mysqld is proven stopped; not contacting it",
				"oldPrimary", m.Site)
			gone = append(gone, m.Site)
			continue
		}
		res, err := f.fenceOldPrimaryPinned(ctx, m, opts)
		if err != nil {
			// Writable and not fenced: the failover is refused and m keeps
			// its writes. Every member this attempt fenced that was
			// writable before stays fenced: giving it its writes back
			// beside m would restore a split brain (refuseEmergencyFailover
			// gives them back to one member at most).
			for _, other := range fenced {
				if other.wasWritable {
					f.logLeftFencedBesideAnother(candidateSite, other.Site, m.Site, true, err)
				}
			}
			return "", err
		}
		if res.fenced {
			fenced = append(fenced, res)
		}
	}
	// required is every fenced set a member's catch-up reached: the
	// promotion re-proves it on its own pinned connection (V13).
	var required mysql.GTIDSet
	if !opts.AllowDivergentOldPrimary {
		for _, m := range fenced {
			mopts := opts
			mopts.OldPrimarySite = m.Site
			_, held, outcome, refusal := f.waitForEmergencyCatchUp(ctx, candidate, &catchUpMember{f: f, m: m, opts: mopts}, candidateSite, mopts)
			if refusal != nil {
				return "", f.refuseEmergencyFailover(ctx, candidateSite, m, fenced, held, refusal, opts)
			}
			if outcome == catchUpReached && held != nil {
				if required == nil {
					required = held
				} else {
					required = required.Union(held)
				}
			}
		}
	}
	// No write is granted unless the gate proves every member.
	gate := func(selfPod string) error {
		if opts.refreshCandidate != nil {
			opts.refreshCandidate()
		}
		if len(members) == 0 && opts.CandidatePodGate != nil {
			// No other site to fence: the candidate's own site may still
			// hold another writable pod.
			if p := opts.CandidatePodGate(selfPod); !p.proven {
				return &OldPrimaryFenceUnprovenError{Reason: p.reason, RetryAt: p.retryAt}
			}
			return nil
		}
		if opts.OldPrimaryFenceGate == nil || len(members) == 0 {
			return nil
		}
		p := opts.OldPrimaryFenceGate(selfPod)
		if !p.proven {
			return &OldPrimaryFenceUnprovenError{OldPrimarySite: firstOldPrimary(members), Reason: p.reason, Blocked: p.blocked, RetryAt: p.retryAt}
		}
		// A member left alone because its mysqld was proven stopped must
		// not be promoted past once a newer report says it may run: it may
		// hold transactions the catch-up gate would wait for.
		for _, site := range gone {
			if !p.gone(site) && !(len(members) == 1 && p.mysqldGone) {
				return &OldPrimaryRunningAgainError{OldPrimarySite: site}
			}
		}
		return nil
	}
	if err := gate(opts.CandidatePod); err != nil {
		return "", err
	}
	// Phase 1 of the attempt marker, alongside the drain (nil: a durable
	// marker of this decision is reused, or there are no hooks).
	var intent *attemptWrite
	if attempt != nil && attempt.intent != nil {
		intent = attempt.intent()
	}

	// On candidate: WaitForRelayLogDrain (30s timeout).
	if err := candidate.WaitForRelayLogDrain(ctx, 30*time.Second); err != nil {
		f.logger.Warn("relay log drain did not complete cleanly, proceeding with promotion", "error", err)
	} else {
		f.logger.Info("relay log drain complete")
	}

	// Re-check after the drain so a FenceStateFailed report received during
	// it still aborts the promotion before writes are granted.
	if err := gate(opts.CandidatePod); err != nil {
		return "", err
	}
	return f.promote(ctx, candidate, candidateSite, promoteOptions{
		observe:  opts.ObservePromoted,
		before:   opts.ObserveCandidate,
		required: required,
		gate: func(selfPod string) error {
			if err := gate(selfPod); err != nil {
				return err
			}
			if opts.admitCandidate != nil {
				return opts.admitCandidate(selfPod)
			}
			return nil
		},
		candidatePod: opts.CandidatePod,
		onlyPod:      opts.OnlyPod,
		attempt:      attempt,
		intent:       intent,
	})
}

// promoteOptions are promote's proofs and hooks.
type promoteOptions struct {
	// observe receives the promotion's confirmation read.
	observe func(probe mysql.IdentityProbe, identified bool, start, end time.Time)
	// before receives the promotion's identification of the candidate.
	before func(probe mysql.IdentityProbe, identified bool)
	// required is the GTID set the server made writable must contain
	// (every fenced set the catch-up reached); nil requires nothing.
	required mysql.GTIDSet
	// gate is the fence gate, asked last immediately before the clears for
	// the candidate's own pod.
	gate func(selfPod string) error
	// candidatePod is the candidate's pod as the decision knew it, used by
	// the gate when the promotion cannot identify the candidate itself.
	candidatePod string
	// onlyPod is FailoverOptions.OnlyPod.
	onlyPod string
	// attempt is the attempt marker's hooks (nil: no marker), and intent
	// its phase-1 write in flight (nil: reused or none).
	attempt *attemptHooks
	intent  *attemptWrite
}

// firstOldPrimary names the first member, for errors.
func firstOldPrimary(members []OldPrimary) string {
	if len(members) == 0 {
		return ""
	}
	return members[0].Site
}

// PromotionUnconfirmedError is a promotion whose writes were sent but
// whose confirmation read on the same pinned connection failed or still
// answered read-only. The caller records no failover and decides again,
// unless ClearsAcknowledged.
type PromotionUnconfirmedError struct {
	Site string
	Err  error
	// Ambiguous: a clear itself returned an error (with an attempt
	// marker). It may have applied; the attempt's resolution decides.
	Ambiguous bool
	// ClearsAcknowledged: the server acknowledged both clears on the
	// promotion's pinned connection, to the server the promotion identified
	// and gated, the acknowledgements prove they applied, and only the
	// confirmation read failed (the connection broke, or the read timed
	// out). The promotion took effect there: the caller records it as a
	// failover, so a restart, the re-assert and the split-brain rule never
	// take the old primary for the last failover target while the candidate
	// serves (the DST found AntiFlapStateLost and WedgedNoPrimary under
	// breakPinnedSession without it). A plain clear's acknowledgement
	// proves it applied. A guarded one's (an emergency promotion with an
	// attempt marker) proves it only when it arrived early enough
	// (guardProvenPassed): an expired guard answers OK too, so a later one
	// leaves the promotion Ambiguous, and the attempt's resolution records
	// it once it finds the candidate writable (recording nothing instead
	// caused DST regressions).
	ClearsAcknowledged bool
	// Hostname is what the promotion's connection read of the server the
	// clears went to, before them ("" when it cannot be identified): with
	// ClearsAcknowledged, the pod that holds the writes. AckAt is when the
	// last clear was acknowledged.
	Hostname string
	AckAt    time.Time
}

func (e *PromotionUnconfirmedError) Error() string { return e.Err.Error() }
func (e *PromotionUnconfirmedError) Unwrap() error { return e.Err }

// promoteStage records how far promote got before it returned, so a caller
// that can still undo the handoff knows what it is undoing.
type promoteStage int

const (
	// promoteStageNotStarted: nothing was sent to the candidate.
	promoteStageNotStarted promoteStage = iota
	// promoteStageReplicaStopped: STOP REPLICA was issued (and may have
	// taken effect even if it returned an error); the channel is still
	// configured.
	promoteStageReplicaStopped
	// promoteStageReplicaReset: RESET REPLICA ALL was issued (and may have
	// taken effect even if it returned an error); the candidate may no
	// longer have a replication channel but is still read-only.
	promoteStageReplicaReset
	// promoteStageWriteAttempted: read_only=OFF was issued. Whether or not
	// it returned an error, the candidate may accept writes.
	promoteStageWriteAttempted
)

// promote turns a candidate into a writable primary for the emergency
// path, all on one pinned connection to the candidate (plans/final.md
// §4.3f, V13, V14):
//
//  1. identify the candidate (its flags and pod, h_c), and require the
//     server to list the session as program_name=
//     bloodraven-operator-promotion, so the candidate's sidecar can end it
//     (verifyPromotionSessionDiscoverable; a refusal changes nothing);
//  2. STOP REPLICA;
//  3. read its GTID_EXECUTED and require it to contain every fenced set
//     the catch-up reached (o.required): the catch-up read the candidate
//     through the pool, which may since reach another pod behind the same
//     address; a server without the set fails the attempt, which the
//     caller retries;
//  4. RESET REPLICA ALL, and read the server_uuid and GTID_EXECUTED (the
//     recorded promotion GTID);
//  5. rotate the binary log (best effort, rotateBinlog, on a connection of
//     its own);
//  6. ask the fence gate a last time, for h_c's pod (o.gate): a fence
//     failure reported while the steps above ran (STOP can block long
//     after a drain timeout) stops the promotion here, before any write
//     is granted. The candidate is then left read-only with its
//     replication reset; the next attempt or old-primary recovery takes it
//     from there;
//  7. clear super_read_only, then read_only;
//  8. read the server's identity back: the promotion is confirmed only
//     when the same connection answers writable as the server h_c named,
//     and that answer names the pod that became the primary (observe; the
//     operator's ActivePod).
//
// A connection that breaks fails the attempt: the candidate restarted, or
// its address now reaches another pod, and nothing proves the server made
// writable is the one that was checked. A failed read of the recorded
// promotion GTID is only logged: with the primary gone, availability comes
// first.
//
// The rotation sits after the GTID read and before the clears: the
// candidate is read-only with no replication channel, so its executed set
// cannot change in between, and the file the rotation opens has a
// Previous_gtids header equal to the recorded promotion GTID. Everything
// the candidate logged as a replica is then in sealed files its sidecar can
// archive, and its first own transaction starts a file.
//
// That property is an expectation, not something this path proves, and a
// reader of the returned (recorded) promotion GTID must treat an empty or
// mismatching one as unknown. It does not hold:
//
//   - when the rotation was not acknowledged: a failed one leaves the
//     replica-era file open, and one abandoned at its bound may still
//     complete on the server later, even after the clears. The promotion
//     is the same either way.
//   - when the GTID read failed: the rotation is still sent and the
//     returned set is empty, so the recorded promotion GTID says nothing
//     about the file the rotation opened.
//   - when the rotation's own connection reaches another server than the
//     pinned one (it dials the same address), or the candidate is
//     already writable: nothing re-reads read_only between the GTID read
//     and the rotation, so a writable candidate can commit in between, and
//     the new file then starts past the recorded set. An already writable
//     candidate is a path the operator takes by design: a split brain with
//     no failover history, resolved by spec.splitBrainPolicy.sitePriorities,
//     fences the other sites and runs this promotion on the preferred site,
//     which is one of the writable ones.
func (f *FailoverController) promote(ctx context.Context, candidate mysql.Checker, candidateSite string, o promoteOptions) (_ string, retErr error) {
	sess, err := pinPromotionSession(ctx, candidate)
	if err != nil {
		return "", err
	}
	defer func() { _ = sess.Close() }()
	// A session that cannot identify its server (a test fake, the
	// simulation) leaves h_c unidentified: the pinned connection is all it
	// can say, and nothing more is read.
	var hc sessionIdentity
	if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		p, err := sess.ProbeIdentity(c)
		if errors.Is(err, mysql.ErrSessionUnsupported) {
			return nil
		}
		if err == nil {
			hc.probe, hc.identified, hc.sroKnown = p, true, true
		}
		return err
	}); err != nil {
		return "", fmt.Errorf("identify the candidate %q on the promotion's connection: %w", candidateSite, err)
	}
	if o.onlyPod != "" && (!hc.identified || !samePodHostname(hc.probe.Hostname, o.onlyPod)) {
		// Refused before anything is sent to the candidate: the pod checks
		// were made for another pod. The next decision sees this one.
		return "", fmt.Errorf("the candidate %q answers from pod %q; only pod %q, which the decision was made for, may be promoted now",
			candidateSite, hc.probe.Hostname, o.onlyPod)
	}
	// Nothing changes the candidate unless its sidecar can find this
	// session by its tag (promotion_session_discoverability.go): a server
	// that keeps no connection attributes for it would let a sidecar's end
	// of the promotion sessions miss it, and a guarded clear sent later
	// could install after that sidecar reported its fence. The refusal
	// comes before the intent marker's wait and STOP REPLICA, so the
	// candidate keeps replicating, and the next poll tries again.
	if err := verifyPromotionSessionDiscoverable(ctx, sess, candidateSite); err != nil {
		return "", err
	}
	if o.before != nil {
		o.before(hc.probe, hc.identified)
	}
	// A refusal below gives the candidate its channel back (Sol-6).
	stage := promoteStageNotStarted
	defer func() {
		if retErr != nil {
			f.restoreRefusedPromotionReplication(ctx, sess, candidateSite, stage)
		}
	}()
	// Phase 1: nothing is sent to the candidate unless an intent marker is
	// durable. The candidate keeps its channel.
	if o.attempt != nil {
		if err := o.intent.await(ctx, f.clk(), attemptWriteBound); err != nil {
			return "", &AttemptMarkerNotDurableError{Phase: AttemptPhaseIntent, Err: err}
		}
	}
	// From STOP REPLICA on, the session's thread never returns to the pool:
	// the attempt marker records its id, and a successor that finds the id
	// listed must know it is this session.
	if d, ok := sess.(mysql.SessionDiscarder); ok {
		d.DiscardOnClose()
	}
	stage = promoteStageReplicaStopped
	if err := sess.StopReplica(ctx); err != nil {
		return "", err
	}
	if !o.required.IsEmpty() {
		raw, have, rerr := readGTIDSetRaw(ctx, sess)
		if rerr != nil {
			return "", fmt.Errorf("read the candidate's GTID set after STOP REPLICA: %w", rerr)
		}
		if missing := o.required.Subtract(have); !missing.IsEmpty() {
			return "", fmt.Errorf("the server the promotion reached (pod %q) lacks %d transactions of the fenced old primaries' sets the catch-up proved (%s; it holds %s): its address may reach another pod now",
				hc.probe.Hostname, missing.TransactionCount(), truncateGtidHint(missing.String()), truncateGtidHint(raw))
		}
	}
	stage = promoteStageReplicaReset
	if err := sess.ResetReplicaAll(ctx); err != nil {
		return "", err
	}
	// Record GTID before promotion (high-water mark of replicated data),
	// with the session's id and the server's boot time for the attempt
	// marker.
	var promotionGtid string
	snapSent := f.clk().Now()
	snap, extended, err := readPromotionSnapshot(ctx, sess)
	prep := attemptPrepared{hostname: hc.probe.Hostname, sentAt: snapSent, readAt: f.clk().Now()}
	if err != nil {
		f.logger.Warn("failed to record promotion GTID", "error", err)
	} else {
		promotionGtid = snap.GtidExecuted
		hc.serverUUID = snap.ServerUUID
		prep.serverUUID, prep.bootTime, prep.connID = snap.ServerUUID, snap.BootTime, snap.ConnectionID
		prep.serverTimeMicros = snap.ServerTimeMicros
		prep.watermark, prep.watermarkKnown = snap.GtidExecuted, true
		if snap.Hostname != "" && prep.hostname == "" {
			prep.hostname = snap.Hostname
		}
	}
	if o.attempt != nil && !extended {
		// The marker needs the session a successor may have to end. A
		// session that cannot say is a fake's (no id to record); one that
		// fails to is refused: a marker without the id could not end a
		// statement of this session that is still on its way.
		idSent := f.clk().Now()
		id, ierr := readSessionIdentity(ctx, sess)
		if ierr != nil && !errors.Is(ierr, mysql.ErrSessionUnsupported) {
			return "", fmt.Errorf("identify the promotion's session on %q: %w", candidateSite, ierr)
		}
		if ierr == nil {
			if prep.serverUUID == "" {
				prep.serverUUID = id.ServerUUID
			}
			prep.bootTime, prep.connID = id.BootTime, id.ConnectionID
			prep.serverTimeMicros, prep.sentAt, prep.readAt = id.ServerTimeMicros, idSent, f.clk().Now()
			if id.Hostname != "" && prep.hostname == "" {
				prep.hostname = id.Hostname
			}
		}
	}
	// Phase 2 alongside the rotation.
	var prepared *attemptWrite
	if o.attempt != nil && o.attempt.prepare != nil {
		prepared = o.attempt.prepare(prep)
	}
	f.rotateBinlog(ctx, candidate, candidateSite, promotionRotation)
	if f.simYield != nil {
		f.simYield(YieldPromotionMidForSim + ":" + candidateSite)
	}
	if o.attempt != nil {
		if err := prepared.await(ctx, f.clk(), attemptWriteBound); err != nil {
			return "", &AttemptMarkerNotDurableError{Phase: AttemptPhasePrepared, Err: err}
		}
	}
	if o.gate != nil {
		selfPod := o.candidatePod
		if hc.identified && hc.probe.Hostname != "" {
			selfPod = hc.probe.Hostname
			if samePodHostname(selfPod, o.onlyPod) {
				// The same pod under its full name.
				selfPod = o.onlyPod
			}
		}
		if err := o.gate(selfPod); err != nil {
			return "", err
		}
	}
	// The leadership check: an in-memory read, like the gate above. Nothing
	// that does I/O runs between the two and the clears.
	var leadership leadershipProof
	if o.attempt != nil && o.attempt.leadershipValid != nil {
		if leadership = o.attempt.leadershipValid(f.clk().Now()); !leadership.ok {
			return "", &LeadershipUnprovenError{HeldSince: leadership.heldSince}
		}
	}
	// The clears of an attempt are bounded by one absolute deadline, the
	// end of the window the leadership check proved: attemptClearBudget
	// after the very clock sample the check compared with the renew
	// deadline (leadershipProof.deadline), never a window derived from a
	// later reading, so a process paused after the check cannot stretch it
	// It is carried to the candidate's clock: its time at the snapshot plus
	// what elapsed here between the snapshot's answer and the deadline. The
	// snapshot's server time is the start of its statement and readAt the
	// arrival of its answer, so the server's deadline falls at or before
	// the operator's. The server computes each clear's value when it starts
	// to run it, so a clear that reaches it past the deadline (a held
	// socket, a partition, a queue) leaves the flag as it is
	// (mysql.GuardedClearer). Past the deadline no statement of this
	// attempt that had not started can make the candidate writable; one the
	// server evaluated in time and stalled before it changed the flag is
	// ended by the candidate's sidecar before it reports a fence
	// (internal/mysql/promotion_sessions.go; the session is tagged
	// program_name=bloodraven-operator-promotion, pinPromotionSession).
	// Another site's promotion waits for both (attemptClearsLiveUntil, and
	// the fence gate's promotion-session proof for the candidate), and a
	// successor that restored the marker knows the deadline ended before
	// its own start.
	var clears promotionClears = plainClears{sess}
	var deadline time.Time
	guarded := false
	if o.attempt != nil {
		now := f.clk().Now()
		deadline = leadership.deadline
		if deadline.IsZero() {
			// Hooks without a leadership check (tests): the window starts
			// now.
			deadline = now.Add(attemptClearBudget)
		}
		if !now.Before(deadline) {
			// The proven window ended before the first clear: nothing is
			// sent, and the next attempt checks the leadership again.
			return "", &LeadershipUnprovenError{HeldSince: leadership.heldSince}
		}
		if g, ok := sess.(mysql.GuardedClearer); ok {
			if prep.serverTimeMicros <= 0 || prep.readAt.IsZero() {
				return "", fmt.Errorf("the promotion of %q cannot bound its clears: the candidate's clock was not read", candidateSite)
			}
			serverDeadline := prep.serverTimeMicros + deadline.Sub(prep.readAt).Microseconds()
			clears = guardedClears{g: g, deadline: serverDeadline}
			guarded = true
		}
	}
	// From the first clear on, writes may have been granted: a refusal no
	// longer gives the candidate its channel back.
	stage = promoteStageWriteAttempted
	if o.attempt != nil && o.attempt.clearsSent != nil {
		o.attempt.clearsSent(deadline)
	}
	clearCtx := ctx
	if o.attempt != nil {
		var cancel context.CancelFunc
		clearCtx, cancel = context.WithTimeout(ctx, deadline.Sub(f.clk().Now()))
		defer cancel()
	}
	// Clear super_read_only (may have been set by sidecar fencing or previous state).
	if err := clears.superReadOnly(clearCtx); err != nil {
		if o.attempt != nil {
			return promotionGtid, &PromotionUnconfirmedError{Site: candidateSite, Err: fmt.Errorf("clear super_read_only on %q: %w", candidateSite, err), Ambiguous: true}
		}
		return "", err
	}
	if o.attempt != nil && !f.clk().Now().Before(deadline) {
		// The proven window ended with the first clear: the second is not
		// sent (it could not apply), and the first may have.
		return promotionGtid, &PromotionUnconfirmedError{Site: candidateSite,
			Err: fmt.Errorf("the clears' window ended after the super_read_only clear on %q; read_only was not cleared", candidateSite), Ambiguous: true}
	}
	if err := clears.readOnly(clearCtx); err != nil {
		if o.attempt != nil {
			return promotionGtid, &PromotionUnconfirmedError{Site: candidateSite, Err: fmt.Errorf("clear read_only on %q: %w", candidateSite, err), Ambiguous: true}
		}
		return "", err
	}
	start := f.clk().Now()
	// A guarded clear may be acknowledged without changing the flag: past
	// its deadline the server sets the flag to itself and answers OK. Its
	// acknowledgement proves the guard passed only when it arrived early
	// enough (guardProvenPassed): the read_only clear, which clears
	// super_read_only with it, was then evaluated before the server's
	// deadline.
	acknowledged := !guarded || guardProvenPassed(prep, deadline, start)
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		// Acknowledged clears that provably applied took effect on the
		// server the promotion identified and gated: the caller records
		// them. Otherwise the attempt's resolution decides.
		return promotionGtid, &PromotionUnconfirmedError{Site: candidateSite, Err: fmt.Errorf("confirm writable on %q: %w", candidateSite, err),
			ClearsAcknowledged: acknowledged, Ambiguous: !acknowledged, Hostname: hc.probe.Hostname, AckAt: start}
	}
	if !id.probe.Writable() {
		return promotionGtid, &PromotionUnconfirmedError{Site: candidateSite, Err: fmt.Errorf("site %q still read_only after promotion", candidateSite)}
	}
	// The same pinned session: the server_uuid it read after RESET is this
	// server's; the pod is compared (a broken and silently re-dialled
	// connection is not possible on a pinned session, but its pod is the
	// cheap proof).
	id.serverUUID = hc.serverUUID
	if !sameServer(hc, id) {
		return promotionGtid, &PromotionUnconfirmedError{Site: candidateSite, Err: fmt.Errorf("site %q: the promotion's connection reached pod %q, then %q", candidateSite, hc.probe.Hostname, id.probe.Hostname)}
	}
	if o.observe != nil {
		o.observe(id.probe, id.identified, start, f.clk().Now())
	}
	f.logger.Info("failover complete", "promotedSite", candidateSite, "promotionGtid", promotionGtid)
	return promotionGtid, nil
}

// restoreRefusedPromotionReplication gives a candidate whose emergency
// promotion was refused after it stopped its replication (stage
// ReplicaStopped) the channel back, on the promotion's own connection, best
// effort and within its own bound: START REPLICA on the channel it had, so
// the candidate keeps receiving what the next attempt's catch-up waits for
// (Sol-6). A refusal after RESET REPLICA ALL (stage ReplicaReset) removed
// the channel: it is not re-created here, since pointing the candidate at
// an old primary needs the GTID comparison old-primary recovery makes (the
// old primary may have come back without transactions the candidate holds),
// and recovery re-points it once a primary is confirmed. A refusal before
// STOP leaves the channel untouched, and one after the first clear never
// touches it (writes may have been granted).
func (f *FailoverController) restoreRefusedPromotionReplication(ctx context.Context, sess mysql.Session, candidateSite string, stage promoteStage) {
	switch stage {
	case promoteStageReplicaStopped:
	case promoteStageReplicaReset:
		f.logger.Warn("emergency failover: the refused promotion left the candidate without a replication channel; old-primary recovery re-points it",
			"candidate", candidateSite)
		return
	default:
		return
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handoffRollbackTimeout)
	defer cancel()
	if err := sess.StartReplica(rctx); err != nil {
		f.logger.Warn("emergency failover: could not restart the candidate's replication after a refused promotion",
			"candidate", candidateSite, "error", err)
		return
	}
	f.logger.Info("emergency failover: restarted the candidate's replication after a refused promotion",
		"candidate", candidateSite)
}

// promoteVerified is the maintenance handoff's promotion: the same steps
// as promote, all on one pinned connection to the candidate, with the
// fenced source set re-proven on that connection after STOP REPLICA and on
// the recorded promotion GTID after RESET REPLICA ALL. The connection
// cannot silently move to another server, so the server that passed the
// proof is the one made writable; if the connection breaks (the candidate
// restarted or its address now reaches a different pod), the next
// statement fails and the promotion stops. An unreadable or unparseable
// set, a set missing fenced transactions, or one holding transactions the
// fenced source lacks (a *DivergentCandidateError) also stops it.
//
// confirmed, when set, receives the identity of the server made writable,
// read on the same connection after the clears (promoteHooks.confirmed).
func (f *FailoverController) promoteVerified(ctx context.Context, candidate mysql.Checker, candidateSite string, require mysql.GTIDSet,
	confirmed func(probe mysql.IdentityProbe, start, end time.Time)) (string, promoteStage, error) {
	return f.promoteVerifiedWith(ctx, candidate, candidateSite, require, promoteHooks{confirmed: confirmed})
}

// promoteVerifiedWith is promoteVerified with hooks (the maintenance
// handoff's gate re-proves its source's fence).
func (f *FailoverController) promoteVerifiedWith(ctx context.Context, candidate mysql.Checker, candidateSite string, require mysql.GTIDSet,
	hooks promoteHooks) (string, promoteStage, error) {
	sess, err := candidate.PinSession(ctx)
	if err != nil {
		return "", promoteStageNotStarted, err
	}
	defer func() { _ = sess.Close() }()
	return f.promoteVerifiedFrom(ctx, sess, candidate, candidateSite, require, PromotionStageNotStarted, hooks)
}

// promoteHooks instrument promoteVerifiedFrom for the planned failover.
// The maintenance handoff passes its gate (the pinned re-proof of its
// source's fence) and its confirmation hook.
type promoteHooks struct {
	// before and after bracket the statement for the simulator. A yield
	// in before can invalidate the grant before dispatch.
	before func(promoteMemoStage)
	after  func()
	// sending advances the planned promotion memo after the last local
	// refusal point. Once we call MySQL even a lost reply counts as sent.
	sending func(promoteMemoStage)
	// gate runs immediately before SET super_read_only=OFF; an error
	// stops the promotion with nothing written by this attempt.
	gate func(ctx context.Context) error
	// guard runs immediately before each statement, after the gate's
	// probes for the writes: the planned failover re-checks the leader
	// context and the run's claim there (§3.3), so a pass that lost either
	// while it waited on a probe sends nothing more. An error stops the
	// promotion before the statement.
	guard func() error
	// statementTimeout, when positive, bounds each statement on its own
	// (§2.4 step 8: 5s per statement for the planned failover), so one slow
	// statement cannot use up the pass.
	statementTimeout time.Duration
	// planned suppresses the "failover complete" log line: the planned
	// failover emits it only after its live confirmation.
	planned bool
	// flush wraps the promotion's FLUSH BINARY LOGS: it calls send to send
	// it, or returns without calling it. The planned failover sends it at
	// most once per run and process. nil sends it on every attempt.
	flush func(send func())
	// granting, when set, is asked right before the clears, after gate, with
	// the session they run on. Repeat gate after waiting for storage.
	granting func(ctx context.Context, sess mysql.Session, recheck func(context.Context) error) (*grantDispatch, error)
	// checkClear repeats the local exclusions before each clear and at
	// dispatch. A sibling can return while the first clear waits on MySQL.
	checkClear func() error
	// confirmed, when set, receives the pod of the server the clears made
	// writable: read on sess right after them (V8), so it names the pod
	// the promotion reached, never one an earlier observation left. A read
	// that fails, answers read-only or cannot name a pod gives nothing;
	// the promotion's outcome does not depend on it.
	confirmed func(probe mysql.IdentityProbe, start, end time.Time)
}

func (h promoteHooks) send(ctx context.Context, s promoteMemoStage, stmt func(context.Context) error) error {
	if h.guard != nil {
		if err := h.guard(); err != nil {
			return err
		}
	}
	clear := s == promoteMemoSROClearSent || s == promoteMemoROClearSent
	if clear && h.checkClear != nil {
		if err := h.checkClear(); err != nil {
			return err
		}
	}
	if h.before != nil {
		h.before(s)
	}
	if h.after != nil {
		defer h.after()
	}
	if h.statementTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, h.statementTimeout)
		defer cancel()
	}
	if clear && h.checkClear != nil {
		if err := h.checkClear(); err != nil {
			return err
		}
	}
	if h.sending != nil {
		h.sending(s)
	}
	return stmt(ctx)
}

// promoteVerifiedFrom resumes the staged pinned promotion on sess from the
// classified stage (§7.1). It never repeats a STOP or RESET the live stage
// is already past, and never sends KILL or anything to another site:
//
//	NotStarted      STOP, prove (= require), RESET, prove, gate, clear SRO, clear RO
//	ReplicaStopped  prove, RESET, prove, gate, clear SRO, clear RO
//	ReplicaReset    gate, clear SRO, clear RO
//	WasWritable     gate, clear SRO, clear RO
//
// From ReplicaReset and WasWritable the gate re-reads the GTID set itself.
// The returned promoteStage is promoteVerified's: how far it got.
//
// Before the gate, every stage but WasWritable rotates the candidate's
// binary log through flusher (nil skips it), best effort, as promote does:
// the candidate is read-only, has no channel and holds exactly the proven
// set, so the file the rotation opens starts at the promotion GTID set.
// As in promote that holds only for an acknowledged rotation, and it rests
// on flusher's connection reaching the server sess is pinned to (it dials
// the same address; only sess is proven). A promotion resumed from
// WasWritable, and a planned failover whose re-run finds the target
// already writable (it never gets here), send none: whether the attempt
// that cleared the fences rotated first is not known to them, and a new
// operator process does not rotate again.
// The rotation is not a stage and has no memo entry: it changes nothing
// classifyPromotionStage reads, so a resumed attempt classifies the same
// with or without it, and repeating it only adds an empty file. It is sent
// on flusher's own connection, not on sess: cancelling a statement on sess
// would close the pinned connection and fail the clears that follow. It is
// guarded like a statement (h.guard), so a pass that lost its claim does
// not send it. From WasWritable the candidate already holds its own
// transactions and may take writes again at once; a rotation there would
// seal nothing the promotion is about.
func (f *FailoverController) promoteVerifiedFrom(ctx context.Context, sess mysql.Session, flusher binlogFlusher, candidateSite string, require mysql.GTIDSet,
	from PromotionStage, h promoteHooks) (string, promoteStage, error) {
	reached := promoteStageNotStarted
	promotionGtid := ""
	switch from {
	case PromotionStageNotStarted, PromotionStageReplicaStopped:
		if from == PromotionStageNotStarted {
			if err := h.send(ctx, promoteMemoStopSent, sess.StopReplica); err != nil {
				return "", promoteStageReplicaStopped, err
			}
		}
		reached = promoteStageReplicaStopped
		if _, err := requireCandidateGTIDs(ctx, sess, candidateSite, require); err != nil {
			return "", reached, fmt.Errorf("after STOP REPLICA: %w", err)
		}
		if err := h.send(ctx, promoteMemoResetSent, sess.ResetReplicaAll); err != nil {
			return "", promoteStageReplicaReset, err
		}
		reached = promoteStageReplicaReset
		raw, err := requireCandidateGTIDs(ctx, sess, candidateSite, require)
		if err != nil {
			return "", reached, fmt.Errorf("after RESET REPLICA ALL: %w", err)
		}
		promotionGtid = raw
	case PromotionStageReplicaReset, PromotionStageWasWritable:
		reached = promoteStageReplicaReset
		promotionGtid = require.String()
	default:
		return "", reached, fmt.Errorf("promotion cannot resume from stage %q", from)
	}
	if flusher != nil && from != PromotionStageWasWritable {
		if h.guard != nil {
			if err := h.guard(); err != nil {
				return "", reached, err
			}
		}
		send := func() { f.rotateBinlog(ctx, flusher, candidateSite, promotionRotation) }
		if h.flush != nil {
			h.flush(send)
		} else {
			send()
		}
	}
	if h.gate != nil {
		if err := h.gate(ctx); err != nil {
			return "", reached, err
		}
	}
	var dispatch *grantDispatch
	if h.granting != nil {
		w, err := h.granting(ctx, sess, h.gate)
		if err != nil {
			return "", reached, err
		}
		dispatch = w
	}
	sendClear := func(stage promoteMemoStage, set func(context.Context, bool) error) (bool, error) {
		sent := false
		err := h.send(ctx, stage, func(c context.Context) error {
			sent = true
			return set(c, false)
		})
		if !sent {
			f.logger.Warn("promotion clear refused before dispatch", "site", candidateSite, "statement", stage.statement(), "error", err)
		}
		return sent, err
	}
	// Only a refusal before the first dispatch proves neither clear
	// reached the server in this attempt. Never withdraw an earlier send.
	if sent, err := sendClear(promoteMemoSROClearSent, sess.SetSuperReadOnly); err != nil {
		if !sent && dispatch != nil {
			dispatch.withdraw()
		}
		return "", reached, err
	}
	sent, err := sendClear(promoteMemoROClearSent, sess.SetReadOnly)
	// The first statement was acknowledged. Only a refusal or a
	// successful reply bounds the second. A timeout cannot bound a SET
	// that may still be executing inside MySQL.
	if dispatch != nil && (!sent || err == nil) {
		dispatch.acknowledged()
	}
	if err != nil {
		// The first clear was sent even if the second was refused. Keep
		// the grant and the proven set for a caller confirming the writer.
		return promotionGtid, promoteStageWriteAttempted, err
	}
	if h.confirmed != nil {
		start := f.clk().Now()
		var probe mysql.IdentityProbe
		if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
			var err error
			probe, err = sess.ProbeIdentity(c)
			return err
		}); err == nil && probe.Writable() && probe.Hostname != "" {
			h.confirmed(probe, start, f.clk().Now())
		}
	}
	if !h.planned {
		f.logger.Info("failover complete", "promotedSite", candidateSite, "promotionGtid", promotionGtid)
	}
	return promotionGtid, promoteStageWriteAttempted, nil
}

// errCandidateGTIDMismatch marks a proof that read the candidate's set and
// found it missing part of the required set (as opposed to a failed read);
// a candidate holding extras returns a *DivergentCandidateError instead.
var errCandidateGTIDMismatch = errors.New("candidate GTID set does not equal the fenced source set")

// requireCandidateGTIDs reads the candidate's GTID_EXECUTED and fails
// unless it equals want: it must contain every fenced source transaction
// and hold none the source lacks. It returns the raw set on success.
func requireCandidateGTIDs(ctx context.Context, candidate gtidExecutedReader, candidateSite string, want mysql.GTIDSet) (string, error) {
	raw, have, err := readGTIDSetRaw(ctx, candidate)
	if err != nil {
		return "", fmt.Errorf("read candidate GTID set: %w", err)
	}
	if !have.Contains(want) {
		missing := want.Subtract(have)
		return "", fmt.Errorf("%w: candidate GTID set no longer contains the fenced source set: %d transactions missing (%s)",
			errCandidateGTIDMismatch, missing.TransactionCount(), truncateGtidHint(missing.String()))
	}
	if extra := have.Subtract(want); !extra.IsEmpty() {
		return "", newDivergentCandidateError(candidateSite, extra)
	}
	return raw, nil
}

// promotionClears sends a promotion's two clears.
type promotionClears interface {
	superReadOnly(ctx context.Context) error
	readOnly(ctx context.Context) error
}

// plainClears are SET GLOBAL super_read_only/read_only = OFF: a promotion
// without an attempt (planned failover, handoff, re-assert paths do not
// come here), or an attempt on a session that cannot guard its clears (a
// test double).
type plainClears struct{ s mysql.Session }

func (c plainClears) superReadOnly(ctx context.Context) error {
	return c.s.SetSuperReadOnly(ctx, false)
}
func (c plainClears) readOnly(ctx context.Context) error { return c.s.SetReadOnly(ctx, false) }

// guardedClears are the clears bounded by the candidate's clock
// (mysql.GuardedClearer): past deadline they change nothing.
type guardedClears struct {
	g        mysql.GuardedClearer
	deadline int64
}

func (c guardedClears) superReadOnly(ctx context.Context) error {
	return c.g.ClearSuperReadOnlyBefore(ctx, c.deadline)
}
func (c guardedClears) readOnly(ctx context.Context) error {
	return c.g.ClearReadOnlyBefore(ctx, c.deadline)
}

// guardProvenPassed reports whether a guarded clear whose answer arrived at
// ackAt (the manager's clock) was evaluated before its server deadline.
// The server's deadline is prep.serverTimeMicros + (deadline - readAt),
// and prep.serverTimeMicros is the server's clock when it ran the
// snapshot, at some instant s0 between sentAt and readAt. The clear was
// evaluated at some e before ackAt, when the server's clock read
// prep.serverTimeMicros + (e - s0) at most (clocks that run at the same
// rate over these seconds, the assumption the clears' slack rests on).
// That is before the server's deadline whenever
// e < deadline - (readAt - s0), which ackAt < deadline - (readAt - sentAt)
// guarantees. A forward step of the candidate's clock inside the window
// breaks it; the failover is then recorded while the candidate stayed
// read-only, which the re-assert of the recorded target lifts (no second
// writer can follow from it).
func guardProvenPassed(prep attemptPrepared, deadline, ackAt time.Time) bool {
	if prep.sentAt.IsZero() || prep.readAt.IsZero() || prep.readAt.Before(prep.sentAt) {
		return false
	}
	return ackAt.Before(deadline.Add(-prep.readAt.Sub(prep.sentAt)))
}

// pinPromotionSession pins the emergency promotion's session on a
// connection of its own tagged program_name=bloodraven-operator-promotion
// (mysql.PromotionSessionPinner), so the sidecar of a site that must fence
// can end it before it reports its fence: a guarded clear the server
// evaluated before its deadline can still install its value after it, and
// only the session's end rules that out (internal/mysql/promotion_sessions.go).
// A checker without it (a test fake, the simulation) pins from its pool;
// a production session pinned from the pool carries the operator's own tag,
// which promote refuses (verifyPromotionSessionDiscoverable).
func pinPromotionSession(ctx context.Context, candidate mysql.Checker) (mysql.Session, error) {
	if p, ok := candidate.(mysql.PromotionSessionPinner); ok {
		sess, err := p.PinPromotionSession(ctx)
		if !errors.Is(err, mysql.ErrSessionUnsupported) {
			return sess, err
		}
	}
	return candidate.PinSession(ctx)
}
