package controller

import (
	"context"
	"errors"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// Admin keyring rotation of a replica, run by the operator (issue #393).
//
// A rotation (kubectl annotate ... rotate-keyring=<site>) unseals the
// replica onto a writable keyring and asks for a new InnoDB master key.
// MySQL refuses ALTER INSTANCE ROTATE INNODB MASTER KEY under
// super_read_only=ON (ERROR 1290), and a replica is fenced by its
// sidecar's safety net within seconds of its start, so the sidecar's own
// rotation succeeded only when it won that race. The topology manager
// rotates instead, the way it creates a follower's missing key: inside the
// follower-mutation gate, with super_read_only lifted for the statement
// and binary logging off (mysql's RotateFollowerInnoDBMasterKey).
//
// Unlike a key creation, a rotation re-wraps the key of every encrypted
// tablespace: milliseconds for a few thousand tablespaces whose files are
// open, about 0.3 ms per tablespace beyond innodb_open_files (about 3 s at
// 10,000 on mysql:9.7, tens of seconds at 100,000). So it does not run in
// the poll. The poll starts it, under the key creation's window and its
// one-section rule, and a section of its own holds the follower-mutation
// gate until the rotation ends. Meanwhile:
//
//   - the poll goes on: failure detection, DNS and emergency failover of
//     this manager are not delayed (the target is promotion-blocked, and
//     emergency failover does not use the gate);
//   - a planned failover's claim, an ordered update's claim and a direct
//     pod replacement of any site wait for the gate, as for any follower
//     mutation;
//   - a manager that is replaced or stopped aborts the section
//     (abortFollowerKeyRotation). The abort is client-side only: MySQL
//     keeps rotating whatever the client does (a KILL does not interrupt
//     it either), and a SET GLOBAL super_read_only=ON sent now would wait
//     behind the rotation for the global read lock, stalling the replica's
//     applier. So nothing is sent, the fence is owed (kind rotate), and
//     the section ends within milliseconds: a retiring manager's section
//     never holds the new manager's emergency promotion
//     (RetiringBusy) for longer than the abort. The new manager receives
//     the obligation (carryFollowerKeyFences) and raises the fence once no
//     rotation is listed in PROCESSLIST any more.
//
// Completion is not key existence: MySQL stores the new key when the
// rotation starts and re-wraps the tablespace keys afterwards. The
// encryption reconciler seals (and so rolls the pod) only once the new key
// is in the verified escrow and this manager reports the site settled
// (FollowerKeyRotationSettled): its last check, before any write, found
// the new key, no rotation running and super_read_only ON. Settled is
// recomputed from the server by every check and never persisted, so an
// operator that restarts mid-rotation cannot seal early: its first check
// finds the rotation still running.

// followerKeyRotationTimeout bounds how long a rotation section waits for
// the server. A rotation takes about 30 s at 100,000 encrypted
// tablespaces, so this only ends the wait for a server that hangs; the
// server goes on rotating, and the section ends as an abort.
const followerKeyRotationTimeout = 15 * time.Minute

// followerKeyFenceRaisedRetryDelay is how long a rotation refused with
// ERROR 1290 (the fence was raised again between the lift and the
// statement) waits before the next attempt, and
// followerKeyFenceRaisedSurfaceAfter how many such refusals in a row are
// reported in the site's status.
const (
	followerKeyFenceRaisedRetryDelay   = 5 * time.Second
	followerKeyFenceRaisedSurfaceAfter = 3
)

// followerKeyRotator is the optional checker method that rotates a
// follower's InnoDB master key. The production checker and the DST model
// implement it; a site whose checker does not is skipped.
type followerKeyRotator interface {
	RotateFollowerInnoDBMasterKey(ctx context.Context, baseline []string) (mysql.FollowerKeyRotationResult, error)
}

// Causes of a rotation section's abort.
var (
	errRotationManagerRetired    = errors.New("the topology manager was replaced or stopped")
	errRotationManagerStopped    = errors.New("the topology manager's run ended")
	errRotationTimedOut          = errors.New("the rotation outlived followerKeyRotationTimeout")
	errRotationTargetUnreachable = errors.New("the rotating site became unreachable")
)

// followerKeyRotationSection is a rotation section admitted to the
// follower-mutation gate.
type followerKeyRotationSection struct {
	site string
	ctx  context.Context
	// cleanup releases the section's context and its watch on the poll's.
	cleanup func()
}

// beginFollowerKeyRotationLocked records a rotation section on name as in
// flight and returns it. Its context is detached from pollCtx, the
// manager's run context, but aborted when that ends (Run's exit) or by
// abortFollowerKeyRotation (retire), and bounded by
// followerKeyRotationTimeout. Must hold tm.mu, inside the gate.
func (tm *TopologyManager) beginFollowerKeyRotationLocked(pollCtx context.Context, name string) *followerKeyRotationSection {
	ctx, abort := context.WithCancelCause(context.WithoutCancel(pollCtx))
	ctx, cancelTimeout := context.WithTimeoutCause(ctx, followerKeyRotationTimeout, errRotationTimedOut)
	stopWatch := context.AfterFunc(pollCtx, func() { abort(errRotationManagerStopped) })
	tm.followerMasterKey.inFlight = &followerKeyInFlight{site: name, kind: followerKeyRotate, abort: abort}
	return &followerKeyRotationSection{
		site: name,
		ctx:  ctx,
		cleanup: func() {
			stopWatch()
			cancelTimeout()
			abort(nil)
		},
	}
}

// startFollowerKeyRotation runs a rotation section off the poll. The
// section owns the gate entry (release): it records the outcome, which
// may owe the fence, before it releases it.
func (tm *TopologyManager) startFollowerKeyRotation(sec *followerKeyRotationSection, req followerKeyRequest,
	rotator followerKeyRotator, release func()) {
	tm.detachedWork.Add(1)
	tm.followerMasterKey.sections.Add(1)
	run := func() {
		defer tm.detachedWork.Done()
		defer tm.followerMasterKey.sections.Done()
		defer release()
		defer sec.cleanup()
		res, err := rotator.RotateFollowerInnoDBMasterKey(sec.ctx, req.Baseline)
		var cause error
		if sec.ctx.Err() != nil {
			cause = context.Cause(sec.ctx)
		}
		tm.recordFollowerKeyRotationOutcome(req, res, err, cause)
	}
	tm.mu.RLock()
	runner := tm.followerMasterKey.runRotation
	tm.mu.RUnlock()
	if runner != nil {
		runner(run)
		return
	}
	go run()
}

// abortFollowerKeyRotation ends a rotation section's wait for the server,
// client side only (see the file comment), with cause. The runner calls it
// when it retires the manager.
func (tm *TopologyManager) abortFollowerKeyRotation(cause error) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if in := tm.followerMasterKey.inFlight; in != nil && in.kind == followerKeyRotate && in.abort != nil {
		in.abort(cause)
	}
}

// abortRotationOfUnreachableSite aborts the rotation section in flight
// when the poll declared its site Unreachable: a client cut off from the
// server would otherwise hold the follower-mutation gate, and every
// handoff behind it, until followerKeyRotationTimeout. The abort is
// client side and owes the fence, like any other.
func (tm *TopologyManager) abortRotationOfUnreachableSite() {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	in := tm.followerMasterKey.inFlight
	if in == nil || in.kind != followerKeyRotate || in.abort == nil {
		return
	}
	for i := range tm.sites {
		if tm.sites[i].name == in.site && tm.sites[i].state == state.StateUnreachable {
			in.abort(errRotationTargetUnreachable)
		}
	}
}

// recordFollowerKeyRotationOutcome logs, counts and remembers one rotation
// section, which served req, and ends it (inFlight). cause is why the
// section's context ended early, nil when it did not.
//
// The section's check settles only the request it served, the same
// publication (gen): one withdrawn or replaced while the section ran (a
// pass that moved the site on, a direct pod replacement), even one
// published again identical since, is not that request any more, and its
// evidence must not stand for a request published later, which has not
// been checked against the current server. An owed fence is recorded
// whatever the request: it is about the server.
func (tm *TopologyManager) recordFollowerKeyRotationOutcome(req followerKeyRequest, res mysql.FollowerKeyRotationResult, err error, cause error) {
	name := req.Site
	ns, group := tm.cfg.Namespace, tm.cfg.Name
	fenceLost := errors.Is(err, mysql.ErrFenceNotRestored)
	aborted := res.RotationRunning && fenceLost
	fenceRaised := errors.Is(err, mysql.ErrFenceRaisedDuringRotation)
	failed := err != nil && !res.Rotated && !aborted && !(res.AlreadyRotated && fenceLost)
	proof := strings.Join(res.NewKeys, ",")
	if errors.Is(err, mysql.ErrFollowerWritable) {
		// The rotation's check read the server writable: evidence for
		// the write grants (writableElsewhere).
		tm.noteFlagsWritable(name, tm.clock.Now())
	}

	tm.mu.Lock()
	fk := &tm.followerMasterKey
	if fk.inFlight != nil && fk.inFlight.site == name {
		fk.inFlight = nil
	}
	if cur, ok := fk.requests[name]; ok && cur.gen == req.gen && sameFollowerKeyRequest(cur, req) {
		if fk.settled == nil {
			fk.settled = make(map[string]bool)
		}
		fk.settled[name] = res.Settled
	} else {
		delete(fk.settled, name)
	}
	if fenceLost {
		if fk.fenceOwed == nil {
			fk.fenceOwed = make(map[string]owedFence)
		}
		fk.fenceOwed[name] = owedFence{serverUUID: res.ServerUUID, sessionID: res.SessionID, kind: followerKeyRotate}
	}
	if fk.retryAt == nil {
		fk.retryAt = make(map[string]time.Time)
	}
	if fk.lastError == nil {
		fk.lastError = make(map[string]string)
	}
	if fk.fenceRaised == nil {
		fk.fenceRaised = make(map[string]int)
	}
	switch {
	case fenceRaised:
		fk.fenceRaised[name]++
		fk.retryAt[name] = tm.clock.Now().Add(followerKeyFenceRaisedRetryDelay)
		if fk.fenceRaised[name] >= followerKeyFenceRaisedSurfaceAfter {
			fk.lastError[name] = err.Error()
		}
	case failed:
		delete(fk.fenceRaised, name)
		fk.retryAt[name] = tm.clock.Now().Add(followerMasterKeyRetryDelay)
		fk.lastError[name] = err.Error()
	case aborted && errors.Is(cause, errRotationTimedOut):
		// Not retried while its fence is owed; the owed restore waits for
		// the server to finish.
		fk.lastError[name] = "the rotation did not finish within " + followerKeyRotationTimeout.String() +
			"; MySQL may still be re-wrapping the tablespace keys"
	default:
		delete(fk.fenceRaised, name)
		delete(fk.retryAt, name)
		delete(fk.lastError, name)
	}
	newReport := proof != "" && (res.Rotated || res.AlreadyRotated) && fk.reported[name] != proof
	if newReport {
		if fk.reported == nil {
			fk.reported = make(map[string]string)
		}
		fk.reported[name] = proof
	}
	tm.mu.Unlock()

	switch {
	case aborted:
		reason := "aborted"
		if cause != nil {
			reason = cause.Error()
		}
		metrics.KeyringFollowerRotationsTotal.WithLabelValues(ns, group, name, "aborted").Inc()
		tm.logger.Info("follower innodb master key rotation aborted",
			"site", name, "reason", reason+"; the server may still be rotating, and its super_read_only is restored once it is done")
		return
	case res.Rotated:
		if newReport {
			metrics.KeyringFollowerRotationsTotal.WithLabelValues(ns, group, name, "success").Inc()
		}
		tm.logger.Info("rotated innodb master key on follower",
			"site", name, "serverUUID", res.ServerUUID, "newKeys", res.NewKeys, "fenceLifted", res.FenceLifted,
			"durationMs", res.Duration.Milliseconds())
	case res.AlreadyRotated && newReport:
		metrics.KeyringFollowerRotationsTotal.WithLabelValues(ns, group, name, "already").Inc()
		tm.logger.Info("follower innodb master key already rotated", "site", name, "serverUUID", res.ServerUUID)
	case res.RotationRunning:
		tm.logger.Debug("a master key rotation runs on the follower; waiting for it to end", "site", name,
			"sessions", res.RunningSessions)
	}
	if failed {
		metrics.KeyringFollowerRotationsTotal.WithLabelValues(ns, group, name, "failure").Inc()
		tm.logger.Warn("could not rotate innodb master key on follower", "site", name, "error", err)
	}
	switch {
	case fenceLost:
		tm.logger.Warn("follower super_read_only not restored after master key rotation", "site", name, "error", err)
	case res.AlreadyRotated && res.FenceRestored:
		tm.logger.Info("follower super_read_only restored after master key rotation", "site", name)
	}
}

// followerKeyRotationSettled reports whether site's current rotation
// request is settled (followerKeyRotationSettledFor).
func (tm *TopologyManager) followerKeyRotationSettled(site string) bool {
	tm.mu.RLock()
	req, ok := tm.followerMasterKey.requests[site]
	tm.mu.RUnlock()
	return ok && tm.followerKeyRotationSettledFor(req)
}

// followerKeyRotationSettledFor reports whether want, a rotation request,
// is the site's current request and settled: its last check found the
// proof, no rotation running and super_read_only ON, and nothing has been
// in flight or owed on the site since. A settlement of another request of
// the site (another baseline, or a baseline of another server identity)
// does not count: the caller proves against want's baseline.
func (tm *TopologyManager) followerKeyRotationSettledFor(want followerKeyRequest) bool {
	want = normalizeFollowerKeyRequests([]followerKeyRequest{want})[want.Site]
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	fk := &tm.followerMasterKey
	site := want.Site
	req, ok := fk.requests[site]
	if !ok || req.Kind != followerKeyRotate || !sameFollowerKeyRequest(req, want) || !fk.settled[site] {
		return false
	}
	if fk.inFlight != nil && fk.inFlight.site == site {
		return false
	}
	_, owed := fk.fenceOwed[site]
	return !owed
}

// carryFollowerKeyFences hands the fences prev owes to tm, a manager that
// replaces it in this process: the obligations prev recorded, and a
// rotation prev still has in flight (aborted on retire, its own record of
// the obligation may not have landed yet). An owed rotation fence is
// raised only once no rotation runs on the server, so carrying one the old
// section settles itself costs a read.
func (tm *TopologyManager) carryFollowerKeyFences(prev *TopologyManager) {
	if prev == nil || prev == tm {
		return
	}
	prev.mu.RLock()
	carried := make(map[string]owedFence, len(prev.followerMasterKey.fenceOwed)+1)
	for site, fence := range prev.followerMasterKey.fenceOwed {
		carried[site] = fence
	}
	if in := prev.followerMasterKey.inFlight; in != nil && in.kind == followerKeyRotate {
		if _, ok := carried[in.site]; !ok {
			carried[in.site] = owedFence{kind: followerKeyRotate}
		}
	}
	prev.mu.RUnlock()
	if len(carried) == 0 {
		return
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.followerMasterKey.fenceOwed == nil {
		tm.followerMasterKey.fenceOwed = make(map[string]owedFence)
	}
	for site, fence := range carried {
		if _, ok := tm.followerMasterKey.fenceOwed[site]; !ok {
			tm.followerMasterKey.fenceOwed[site] = fence
		}
	}
}

// FollowerKeyRotationSettled reports whether nn's running manager has
// settled want, a site's rotation request
// (TopologyManager.followerKeyRotationSettledFor). False while no manager
// runs: a rotation is never taken as complete without a manager's check
// of the server.
func (r *TopologyManagerRunner) FollowerKeyRotationSettled(nn types.NamespacedName, want followerKeyRequest) bool {
	if r == nil {
		return false
	}
	mt := r.registered(nn)
	if mt == nil {
		return false
	}
	return mt.tm.followerKeyRotationSettledFor(want)
}

// SetFollowerKeyRotationRunnerForSim makes rotation sections run through
// run instead of on a goroutine of their own, so a deterministic
// simulation decides when a section runs. Not for production use.
func (tm *TopologyManager) SetFollowerKeyRotationRunnerForSim(run func(section func())) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.followerMasterKey.runRotation = run
}

// FollowerKeyRequestForSim builds a follower key request. Not for
// production use.
func FollowerKeyRequestForSim(site string, rotate bool, baseline []string) followerKeyRequest {
	req := followerKeyRequest{Site: site, Baseline: baseline}
	if rotate {
		req.Kind = followerKeyRotate
	}
	return req
}

// SetFollowerKeyRequestsForSim publishes follower key requests. Not for
// production use.
func (tm *TopologyManager) SetFollowerKeyRequestsForSim(reqs ...followerKeyRequest) {
	tm.SetFollowerKeyRequests(reqs)
}

// FollowerKeyRotationSettledForSim reports followerKeyRotationSettled.
// Not for production use.
func (tm *TopologyManager) FollowerKeyRotationSettledForSim(site string) bool {
	return tm.followerKeyRotationSettled(site)
}

// FollowerFenceOwedForSim reports whether site's fence is owed, and
// whether by a rotation. Not for production use.
func (tm *TopologyManager) FollowerFenceOwedForSim(site string) (owed, rotation bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	fence, ok := tm.followerMasterKey.fenceOwed[site]
	return ok, ok && fence.kind == followerKeyRotate
}

// AbortFollowerKeyRotationForSim aborts a rotation section the way a
// retiring manager does. Not for production use.
func (tm *TopologyManager) AbortFollowerKeyRotationForSim() {
	tm.abortFollowerKeyRotation(errRotationManagerRetired)
}

// JoinWorkForSim waits for the work the manager's polls started off the
// poll (a rotation section among it). Not for production use.
func (tm *TopologyManager) JoinWorkForSim() { tm.joinWork() }

// CarryFollowerKeyFencesForSim carries prev's owed fences onto tm the way
// a replacement manager is wired. Not for production use.
func (tm *TopologyManager) CarryFollowerKeyFencesForSim(prev *TopologyManager) {
	tm.carryFollowerKeyFences(prev)
}
