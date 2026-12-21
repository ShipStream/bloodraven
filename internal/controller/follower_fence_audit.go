package controller

import (
	"context"
	"sort"
	"time"

	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// Follower fence audit (issue #393).
//
// A follower is fenced at read_only=ON and super_read_only=ON. Several
// ways leave one at read_only=ON with super_read_only=OFF, mysqld's own
// boot state for a replica: a follower key section's lift whose restore
// an operator restart forgot (the obligation is in memory), a lift still
// pending in a dead operator process's session that lands after a
// restore, a fence lowered by hand. The sidecar's fencing monitor does
// not fence a server that already reads read_only=ON, and its safety net
// runs only at its start or after a long outage; every operator fence
// write before this one targeted a writable site. So such a follower
// stayed unfenced until its sidecar restarted.
//
// The audit closes that: on every poll that leaves room for follower work
// (followerMasterKeyWindow), each reachable read-only follower whose probe
// read super_read_only=OFF and that no other flow owns is fenced again:
// inside the follower-mutation gate, on one pinned session that re-reads
// both flags and the running rotations first, never on a server that
// reads read_only=OFF, never while a master key rotation runs there (the
// write would wait behind it for the global read lock and stall the
// applier), and with a short lock_wait_timeout (mysql's
// FenceReadOnlyFollower). One site per poll, taken in turn after the last
// one audited; the others wait for the next poll.
//
// The flag comes from the liveness probe, which reads both flags in one
// statement (CheckReadOnlyFlags), so the audit costs no extra round trip
// until it finds a follower to fence. A checker without that read (test
// fakes) leaves the flag unknown, and such a site is not audited.
//
// It is a writer of super_read_only on followers, serialized with every
// other: it runs in the poll goroutine (with emergency failover and
// re-assert) and inside the gate (with planned promotion, ordered update,
// clone, recovery and follower key sections), never on a promotion target
// (promotedSite, promotionAwaitingPoll, and the window is closed while a
// candidate is pending).

// readOnlyFlagsChecker is the optional checker method that reads both
// read-only flags in one statement (mysql's CheckReadOnlyFlags). The
// liveness probe uses it when a checker implements it.
type readOnlyFlagsChecker interface {
	CheckReadOnlyFlags(ctx context.Context) (readOnly, superReadOnly bool, err error)
}

// auditFollowerFences fences at most one follower that the probe found at
// read_only=ON, super_read_only=OFF (see the file comment). action is this
// poll's cross-site evaluation and reasserted whether it re-asserted the
// primary.
func (tm *TopologyManager) auditFollowerFences(ctx context.Context, action state.CrossSiteAction, reasserted bool) {
	if !tm.followerMasterKeyWindow(action, reasserted) || tm.followerMutationSuppressed() {
		return
	}
	tm.mu.RLock()
	now := tm.clock.Now()
	var candidates []string
	for i := range tm.sites {
		if tm.followerFenceAuditTargetLocked(&tm.sites[i], now) {
			candidates = append(candidates, tm.sites[i].name)
		}
	}
	tm.mu.RUnlock()
	if len(candidates) == 0 {
		return
	}
	sort.Strings(candidates)
	// In turn after the last site audited, as follower key requests are
	// taken: a site the audit cannot fence now (a rotation still runs
	// there, which leaves it a candidate on every poll) must not hold the
	// other followers' repairs back.
	tm.mu.Lock()
	name := candidates[0]
	if i := sort.SearchStrings(candidates, tm.followerMasterKey.auditLastAttempted); i < len(candidates) {
		if candidates[i] == tm.followerMasterKey.auditLastAttempted {
			i++
		}
		if i < len(candidates) {
			name = candidates[i]
		}
	}
	tm.followerMasterKey.auditLastAttempted = name
	tm.mu.Unlock()

	release, admitted := tm.beginFollowerMutation()
	if !admitted {
		// A handoff owns the sites now; the next poll looks again.
		return
	}
	// Decided again inside the gate: this poll's own steps can have
	// changed ownership since.
	tm.mu.RLock()
	var fencer followerFencer
	for i := range tm.sites {
		if tm.sites[i].name == name && tm.followerFenceAuditTargetLocked(&tm.sites[i], tm.clock.Now()) {
			fencer, _ = tm.sites[i].mysql.(followerFencer)
		}
	}
	tm.mu.RUnlock()
	if fencer == nil {
		release()
		return
	}
	c, cancel := context.WithTimeout(ctx, mysql.FollowerFenceRestoreTimeout)
	res, err := fencer.FenceReadOnlyFollower(c)
	cancel()
	release()
	if err == nil && !res.ReadOnly {
		// It turned writable since the probe: nothing is written, and
		// the write grants weigh what was read (writableElsewhere).
		tm.noteFlagsWritable(name, tm.clock.Now())
	}

	ns, group := tm.cfg.Namespace, tm.cfg.Name
	switch {
	case err != nil:
		tm.mu.Lock()
		if tm.followerMasterKey.auditRetryAt == nil {
			tm.followerMasterKey.auditRetryAt = make(map[string]time.Time)
		}
		tm.followerMasterKey.auditRetryAt[name] = tm.clock.Now().Add(followerFenceRetryDelay)
		tm.mu.Unlock()
		metrics.FollowerFenceRepairsTotal.WithLabelValues(ns, group, name, "failed").Inc()
		tm.logger.Warn("follower super_read_only could not be fenced", "site", name, "error", err)
	case res.RotationRunning:
		tm.logger.Debug("follower super_read_only is off while a master key rotation runs; not fencing it now",
			"site", name, "sessions", res.RunningSessions)
	case res.Raised:
		tm.mu.Lock()
		delete(tm.followerMasterKey.auditRetryAt, name)
		for i := range tm.sites {
			if tm.sites[i].name == name {
				tm.sites[i].superReadOnly = true
			}
		}
		tm.mu.Unlock()
		metrics.FollowerFenceRepairsTotal.WithLabelValues(ns, group, name, "fenced").Inc()
		tm.logger.Warn("follower super_read_only was off; fenced", "site", name)
	}
}

// FollowerFenceAuditDueForSim returns the sites the fence audit counts as
// due after the last poll: its targets, when that poll left room for
// follower work and nothing holds the follower-mutation gate (a handoff
// pending or a predecessor's mutation). The DST invariant
// FollowerLeftUnfenced reads it. Not for production use.
func (tm *TopologyManager) FollowerFenceAuditDueForSim() []string {
	if tm.predecessorMutating() {
		return nil
	}
	g := &tm.followerMutationGate
	g.mu.Lock()
	gateHeld := g.pending > 0 || g.tryPendingLocked()
	g.mu.Unlock()
	if gateHeld {
		return nil
	}
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if !tm.followerMasterKey.windowOpen || tm.followerMutationSuppressedLocked() {
		return nil
	}
	var due []string
	now := tm.clock.Now()
	for i := range tm.sites {
		if tm.followerFenceAuditTargetLocked(&tm.sites[i], now) {
			due = append(due, tm.sites[i].name)
		}
	}
	return due
}

// followerFenceAuditTargetLocked reports whether the audit may fence s: a
// reachable read-only follower whose probe read super_read_only=OFF, that
// no other flow owns, that no follower key section serves or owes a fence
// (restoreOwedFollowerFences handles those), and that is not backing off
// a failed repair. Must hold tm.mu.
func (tm *TopologyManager) followerFenceAuditTargetLocked(s *siteTracker, now time.Time) bool {
	if s.state != state.StateReadOnly || s.probeFailed || !s.superReadOnlyKnown || s.superReadOnly {
		return false
	}
	fk := &tm.followerMasterKey
	if fk.inFlight != nil && fk.inFlight.site == s.name {
		return false
	}
	if _, owed := fk.fenceOwed[s.name]; owed {
		return false
	}
	if now.Before(fk.auditRetryAt[s.name]) {
		return false
	}
	return !tm.followerMasterKeyOwnedElsewhereLocked(s.name)
}
