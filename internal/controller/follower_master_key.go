package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// Follower InnoDB master key creation (issue #175).
//
// The encryption reconciler never seals a site whose MySQL has no usable
// InnoDB master key (innodbMasterKeyGate): a sealed keyring can never gain
// one, and the first encrypted DDL would then fail. The primary's key is
// its sidecar's to create. A follower's is created here, by the topology
// manager, because creating it means lowering super_read_only for one
// statement (ALTER INSTANCE ROTATE INNODB MASTER KEY is refused under
// super_read_only=ON), and every other actor that lowers or depends on a
// follower's fence (planned failover, ordered update, promotion, clone,
// old-primary recovery) is an operator flow serialized by the
// follower-mutation gate (beginFollowerMutation). Creating the key inside
// that gate keeps it out of their way.
//
// The reconciler publishes the full set of sites the gate holds on every
// pass (SetFollowerMasterKeySites). Each poll, for each requested site the
// manager observes as a reachable read-only follower that no other flow
// owns, it runs mysql's EnsureFollowerInnoDBMasterKey inside the gate. That
// reads the server's evidence first and does nothing when a key is
// usable, so a request the reconciler has not withdrawn yet costs a read.
//
// Key creation is maintenance, never failover work: it runs only on a
// poll that observed exactly one healthy writable active site and no
// failover, re-assert or recovery decision pending, for at most one site
// per poll, bounded by followerMasterKeyStatementTimeout (and a
// lock_wait_timeout of the same length on the statement). The fence
// restores after it are detached and bounded by
// mysql.FollowerFenceRestoreTimeout each. While the primary is healthy a
// poll is therefore delayed by at most about 4 s (6 s when the pinned
// restore fails and the fresh-connection retry hangs too).
//
// A fence that EnsureFollowerInnoDBMasterKey lifted and could not confirm
// restored is an obligation, recorded before the follower-mutation gate is
// released: every following poll sets super_read_only back ON on that
// site and reads it back, inside the gate and before any key work, until
// it is confirmed or the site has become the active primary (a promotion
// owns its fence then). A restore that times out backs off
// followerFenceRetryDelay. The obligation is in memory: an operator
// restart forgets it, and the site keeps mysqld's own boot state for a
// replica (read_only=ON, super_read_only=OFF), which its sidecar's safety
// net fences at its next start.
//
// A site's request is withdrawn synchronously before anything replaces
// its pod directly (WithdrawFollowerMasterKey): a key created between the
// roll guard's look at the running keyring and the Deployment write would
// be lost with the pod.

// followerMasterKeyRetryDelay is how long a site whose key creation failed
// waits before the next attempt.
const followerMasterKeyRetryDelay = 30 * time.Second

// followerMasterKeyStatementTimeout bounds one key creation's evidence
// reads and key statement.
const followerMasterKeyStatementTimeout = 2 * time.Second

// followerFenceRetryDelay is how long an owed fence restore that timed out
// waits before the next attempt.
const followerFenceRetryDelay = 10 * time.Second

// followerMasterKeyWithdrawTimeout bounds how long a direct pod
// replacement waits for an admitted follower mutation to finish before it
// is refused and retried.
const followerMasterKeyWithdrawTimeout = 10 * time.Second

// followerMasterKeyCreator is the optional checker method that creates a
// follower's InnoDB master key. The production checker implements it;
// fakes and the DST model need not, and such a site is skipped.
type followerMasterKeyCreator interface {
	EnsureFollowerInnoDBMasterKey(ctx context.Context) (mysql.FollowerMasterKeyResult, error)
}

// owedFence is a fence a key creation lowered and could not confirm
// restored: the server and the session (CONNECTION_ID) that lowered it,
// whose statement may still be pending (mysql.FollowerMasterKeyResult).
type owedFence struct {
	serverUUID string
	sessionID  uint64
}

// followerFenceRestorer is the optional checker method that settles an
// owed fence after showing the lowering session gone. The production
// checker implements it; fakes and the DST model fall back to a plain
// set-and-read-back.
type followerFenceRestorer interface {
	RestoreFollowerFence(ctx context.Context, serverUUID string, sessionID uint64) error
}

// followerMasterKeyState is the manager's follower key bookkeeping.
// Protected by tm.mu.
type followerMasterKeyState struct {
	// requested is the sorted set the encryption reconciler last
	// published.
	requested []string
	// retryAt holds back a site whose last attempt failed.
	retryAt map[string]time.Time
	// lastError is each requested site's last failure, reported in the
	// site's keyring status message.
	lastError map[string]string
	// fenceOwed holds the sites whose lifted super_read_only was not
	// confirmed restored, and fenceRetryAt holds back one whose last
	// restore timed out.
	fenceOwed    map[string]owedFence
	fenceRetryAt map[string]time.Time
	// creating is the site an admitted section is creating a key on now
	// (WithdrawFollowerMasterKey waits for it), and lastAttempted the
	// site of the last attempt: the next poll starts after it.
	creating      string
	lastAttempted string
}

// SetFollowerMasterKeySites replaces the set of followers that need an
// InnoDB master key before they can be sealed. Bookkeeping of a withdrawn
// site is dropped; an owed fence is not (it is owed whatever the request).
func (tm *TopologyManager) SetFollowerMasterKeySites(sites []string) {
	if tm == nil {
		return
	}
	cp := append([]string(nil), sites...)
	sort.Strings(cp)
	cp = slices.Compact(cp)
	tm.mu.Lock()
	defer tm.mu.Unlock()
	fk := &tm.followerMasterKey
	fk.requested = cp
	for site := range fk.retryAt {
		if !slices.Contains(cp, site) {
			delete(fk.retryAt, site)
		}
	}
	for site := range fk.lastError {
		if !slices.Contains(cp, site) {
			delete(fk.lastError, site)
		}
	}
}

// FollowerMasterKeyError returns the last failure of site's key creation,
// or "".
func (tm *TopologyManager) FollowerMasterKeyError(site string) string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.followerMasterKey.lastError[site]
}

// followerFenceOwed reports whether site's super_read_only is owed a
// restore.
func (tm *TopologyManager) followerFenceOwed(site string) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	_, ok := tm.followerMasterKey.fenceOwed[site]
	return ok
}

// followerMasterKeyOwnedElsewhereLocked reports whether another flow owns
// site's server, or it is not a follower: the active primary (observed or
// recorded), a promotion target, a clone recipient or a site held or
// queued for one, or an old primary under recovery or divergence handling.
// Must hold tm.mu.
func (tm *TopologyManager) followerMasterKeyOwnedElsewhereLocked(name string) bool {
	switch name {
	case tm.activeSiteLocked(), tm.lastActiveSite, tm.promotedSite, tm.promotionAwaitingPoll, tm.reclonePendingSite:
		return true
	}
	if name == tm.bootstrapRecipient && !bootstrapIdlePhase(tm.bootstrapPhase) {
		return true
	}
	if slices.Contains(tm.cloneHeldSites, name) {
		return true
	}
	if rec := tm.recovery[name]; rec != nil && rec.state != "" {
		return true
	}
	return tm.ownLoss[name] != nil
}

// followerMasterKeyTargetLocked returns the tracker of site when it is
// still requested and this poll observed it as a reachable read-only
// follower that no other flow owns, else nil. Must hold tm.mu.
func (tm *TopologyManager) followerMasterKeyTargetLocked(name string) *siteTracker {
	if !slices.Contains(tm.followerMasterKey.requested, name) {
		return nil
	}
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.name != name {
			continue
		}
		if s.state != state.StateReadOnly || s.probeFailed || tm.followerMasterKeyOwnedElsewhereLocked(name) {
			return nil
		}
		return s
	}
	return nil
}

// restoreOwedFollowerFences sets super_read_only back ON, and reads it
// back, on every site whose fence a key creation lifted and could not
// confirm restored. It runs before any other follower work of the poll, in
// the follower-mutation gate. A site that has become the active primary
// meanwhile is released from the obligation: its promotion owns its fence.
func (tm *TopologyManager) restoreOwedFollowerFences(ctx context.Context) {
	tm.mu.Lock()
	var owed []string
	now := tm.clock.Now()
	owedBy := make(map[string]owedFence)
	for site, fence := range tm.followerMasterKey.fenceOwed {
		if site == tm.activeSiteLocked() || site == tm.promotedSite {
			delete(tm.followerMasterKey.fenceOwed, site)
			delete(tm.followerMasterKey.fenceRetryAt, site)
			tm.logger.Info("follower super_read_only restore dropped: the site is now the primary",
				"site", site, "fg", tm.cfg.Name)
			continue
		}
		if now.Before(tm.followerMasterKey.fenceRetryAt[site]) {
			continue
		}
		owed = append(owed, site)
		owedBy[site] = fence
	}
	tm.mu.Unlock()
	sort.Strings(owed)

	for _, name := range owed {
		release, admitted := tm.beginFollowerMutation()
		if !admitted {
			// A handoff owns the sites now; the next poll retries.
			return
		}
		tm.mu.RLock()
		var site *siteTracker
		for i := range tm.sites {
			if tm.sites[i].name == name && tm.sites[i].state == state.StateReadOnly && !tm.sites[i].probeFailed &&
				name != tm.activeSiteLocked() && name != tm.promotedSite {
				site = &tm.sites[i]
			}
		}
		tm.mu.RUnlock()
		if site == nil {
			release()
			continue
		}
		c, cancel := context.WithTimeout(ctx, mysql.FollowerFenceRestoreTimeout)
		var err error
		if restorer, ok := site.mysql.(followerFenceRestorer); ok {
			// The lowering session is shown gone (or KILLed) first: a
			// read back ON while its statement is still pending is not
			// final.
			fence := owedBy[name]
			err = restorer.RestoreFollowerFence(c, fence.serverUUID, fence.sessionID)
		} else {
			err = confirmSuperReadOnly(c, site.mysql)
		}
		timedOut := errors.Is(c.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded)
		cancel()
		release()
		if err != nil {
			if timedOut {
				// A server that does not answer within the bound is not
				// asked again on every poll: each try delays failure
				// detection by the bound.
				tm.mu.Lock()
				if tm.followerMasterKey.fenceRetryAt == nil {
					tm.followerMasterKey.fenceRetryAt = make(map[string]time.Time)
				}
				tm.followerMasterKey.fenceRetryAt[name] = tm.clock.Now().Add(followerFenceRetryDelay)
				tm.mu.Unlock()
			}
			tm.logger.Warn("follower super_read_only not restored after master key creation",
				"site", name, "error", err, "fg", tm.cfg.Name)
			continue
		}
		tm.mu.Lock()
		delete(tm.followerMasterKey.fenceOwed, name)
		delete(tm.followerMasterKey.fenceRetryAt, name)
		tm.mu.Unlock()
		tm.logger.Info("follower super_read_only restored after master key creation", "site", name, "fg", tm.cfg.Name)
	}
}

// confirmSuperReadOnly sets super_read_only ON on one pinned connection and
// reads it back.
func confirmSuperReadOnly(ctx context.Context, c mysql.Checker) error {
	sess, err := c.PinSession(ctx)
	if err != nil {
		return err
	}
	defer sess.Close()
	if err := sess.SetSuperReadOnly(ctx, true); err != nil {
		return err
	}
	on, err := sess.CheckSuperReadOnly(ctx)
	if err != nil {
		return err
	}
	if !on {
		return errors.New("super_read_only reads OFF after it was set ON")
	}
	return nil
}

// followerMasterKeyWindow reports whether this poll leaves room for key
// creation: exactly one site observed writable, healthy (its last probe
// answered, no failure counted) and the recorded active site, and no
// failover, split-brain, fence, re-assert or old-primary recovery in
// progress. action is this poll's cross-site evaluation and reasserted
// whether it re-asserted the primary.
func (tm *TopologyManager) followerMasterKeyWindow(action state.CrossSiteAction, reasserted bool) bool {
	if reasserted || action.SplitBrain || len(action.PromotionCandidates) > 0 || len(action.FenceSites) > 0 {
		return false
	}
	switch action.Reason {
	case state.ReasonHealthy, state.ReasonSiteUnhealthy:
	default:
		return false
	}
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if tm.crossSiteRetry || tm.promotedSite != "" || tm.promotionAwaitingPoll != "" {
		return false
	}
	active := tm.activeSiteLocked()
	if active == "" || active != tm.lastActiveSite {
		return false
	}
	writable := 0
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.state != state.StateWritable {
			continue
		}
		writable++
		if s.name == active && (s.probeFailed || s.failCount > 0) {
			return false
		}
	}
	if writable != 1 {
		return false
	}
	// An old-primary recovery in progress is a decision still being made
	// for the group. A settled one (RecoveryBlocked, RecloneRequired)
	// waits on an administrator or a reclone and excludes only its own
	// site (followerMasterKeyOwnedElsewhereLocked), not every follower.
	for _, rec := range tm.recovery {
		if rec != nil && rec.state == v1beta1.RecoveryStateInProgress {
			return false
		}
	}
	return true
}

// ensureFollowerMasterKeys gives one requested follower an InnoDB master
// key, in one admitted follower-mutation section, when the poll leaves
// room for it (followerMasterKeyWindow). Requests are taken in turn after
// the last attempted site. A site is skipped while it is not a reachable
// read-only follower, while another flow owns it, while its fence is owed
// a restore, during its retry delay, and when its checker cannot create
// keys.
func (tm *TopologyManager) ensureFollowerMasterKeys(ctx context.Context, action state.CrossSiteAction, reasserted bool) {
	if !tm.followerMasterKeyWindow(action, reasserted) {
		return
	}
	tm.mu.RLock()
	requested := append([]string(nil), tm.followerMasterKey.requested...)
	if i := slices.Index(requested, tm.followerMasterKey.lastAttempted); i >= 0 {
		requested = append(requested[i+1:], requested[:i+1]...)
	}
	tm.mu.RUnlock()

	for _, name := range requested {
		now := tm.clock.Now()
		tm.mu.RLock()
		_, owed := tm.followerMasterKey.fenceOwed[name]
		waiting := now.Before(tm.followerMasterKey.retryAt[name])
		eligible := tm.followerMasterKeyTargetLocked(name) != nil
		tm.mu.RUnlock()
		if owed || waiting || !eligible {
			continue
		}

		release, admitted := tm.beginFollowerMutation()
		if !admitted {
			// A handoff owns the sites now; the next poll retries.
			return
		}
		// Decided again inside the gate: nothing that changes ownership
		// can have been admitted since, but this poll's own steps can,
		// and a withdrawal (WithdrawFollowerMasterKey) can have removed
		// the request. creating is set with that decision, under the same
		// lock, so a withdrawal either sees it or the site is skipped.
		tm.mu.Lock()
		site := tm.followerMasterKeyTargetLocked(name)
		var creator followerMasterKeyCreator
		if site != nil {
			var ok bool
			if creator, ok = site.mysql.(followerMasterKeyCreator); ok {
				tm.followerMasterKey.creating = name
				tm.followerMasterKey.lastAttempted = name
			}
		}
		tm.mu.Unlock()
		if site == nil {
			release()
			continue
		}
		if creator == nil {
			release()
			tm.logger.Debug("site's checker cannot create an innodb master key; skipping", "site", name, "fg", tm.cfg.Name)
			continue
		}
		c, cancel := context.WithTimeout(ctx, followerMasterKeyStatementTimeout)
		res, err := creator.EnsureFollowerInnoDBMasterKey(c)
		cancel()
		// Recorded before the gate is released: a lost fence is owed
		// before any other follower flow can be admitted to the site.
		tm.recordFollowerMasterKeyOutcome(name, res, err)
		release()
		return
	}
}

// recordFollowerMasterKeyOutcome logs, counts and remembers one key
// creation attempt on site, and ends it (creating).
func (tm *TopologyManager) recordFollowerMasterKeyOutcome(name string, res mysql.FollowerMasterKeyResult, err error) {
	ns, group := tm.cfg.Namespace, tm.cfg.Name
	fenceLost := errors.Is(err, mysql.ErrFenceNotRestored)
	keyFailed := err != nil && !res.Created

	tm.mu.Lock()
	fk := &tm.followerMasterKey
	if fk.creating == name {
		fk.creating = ""
	}
	if fenceLost {
		if fk.fenceOwed == nil {
			fk.fenceOwed = make(map[string]owedFence)
		}
		fk.fenceOwed[name] = owedFence{serverUUID: res.ServerUUID, sessionID: res.SessionID}
	}
	if keyFailed {
		if fk.retryAt == nil {
			fk.retryAt = make(map[string]time.Time)
		}
		if fk.lastError == nil {
			fk.lastError = make(map[string]string)
		}
		fk.retryAt[name] = tm.clock.Now().Add(followerMasterKeyRetryDelay)
		fk.lastError[name] = err.Error()
	} else {
		delete(fk.retryAt, name)
		delete(fk.lastError, name)
	}
	tm.mu.Unlock()

	if res.Created {
		metrics.KeyringInnoDBMasterKeyCreationsTotal.WithLabelValues(ns, group, name, "success").Inc()
		tm.logger.Info("created innodb master key on follower",
			"site", name, "serverUUID", res.ServerUUID, "fenceLifted", res.FenceLifted, "fg", group)
	}
	if keyFailed {
		metrics.KeyringInnoDBMasterKeyCreationsTotal.WithLabelValues(ns, group, name, "failure").Inc()
		tm.logger.Warn("could not create innodb master key on follower", "site", name, "error", err, "fg", group)
	}
	if fenceLost {
		tm.logger.Warn("follower super_read_only not restored after master key creation", "site", name, "error", err, "fg", group)
	}
}

// withdrawFollowerMasterKey removes site from the requested set and waits
// until no admitted section can be creating its key: one already creating
// it (creating) or, while it was requested, one about to. A section
// admitted afterwards re-checks the request inside the gate and skips it.
func (tm *TopologyManager) withdrawFollowerMasterKey(ctx context.Context, site string) error {
	tm.mu.Lock()
	fk := &tm.followerMasterKey
	wasRequested := slices.Contains(fk.requested, site)
	if wasRequested {
		fk.requested = slices.DeleteFunc(slices.Clone(fk.requested), func(s string) bool { return s == site })
		delete(fk.retryAt, site)
		delete(fk.lastError, site)
	}
	inFlight := fk.creating == site
	tm.mu.Unlock()
	if !wasRequested && !inFlight {
		return nil
	}
	// A no-op handoff: it returns once every admitted follower mutation
	// has exited, refusing new ones meanwhile.
	return tm.admitTopologyHandoff(ctx, func() {})
}

// SetFollowerMasterKeySites publishes the followers of nn that need an
// InnoDB master key (see TopologyManager.SetFollowerMasterKeySites). The
// set is kept per group, so a manager started or replaced later receives
// it before its Run (registerManagerWith).
func (r *TopologyManagerRunner) SetFollowerMasterKeySites(nn types.NamespacedName, sites []string) {
	if r == nil {
		return
	}
	cp := append([]string(nil), sites...)
	r.mu.Lock()
	if len(cp) == 0 {
		delete(r.followerMasterKeySites, nn)
	} else {
		if r.followerMasterKeySites == nil {
			r.followerMasterKeySites = make(map[types.NamespacedName][]string)
		}
		r.followerMasterKeySites[nn] = cp
	}
	mt := r.managers[nn]
	r.mu.Unlock()
	if mt != nil {
		mt.tm.SetFollowerMasterKeySites(cp)
	}
}

// WithdrawFollowerMasterKey withdraws site's follower key request from
// every manager of nn, current and retiring, and returns once none of
// them can be creating its key. The reconciler calls it before a direct
// Deployment write that replaces a pod running the writable keyring, so
// that a key is never created between the roll guard's look at the running
// keyring and the write. The encryption reconciler requests the site again
// only once its Deployment is ready on the new template. An error (ctx
// ended first) means a creation may still be running: the caller must not
// replace the pod.
func (r *TopologyManagerRunner) WithdrawFollowerMasterKey(ctx context.Context, nn types.NamespacedName, site string) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if sites, ok := r.followerMasterKeySites[nn]; ok {
		kept := slices.DeleteFunc(slices.Clone(sites), func(s string) bool { return s == site })
		if len(kept) == 0 {
			delete(r.followerMasterKeySites, nn)
		} else {
			r.followerMasterKeySites[nn] = kept
		}
	}
	var managers []*managedTopology
	if mt := r.managers[nn]; mt != nil {
		managers = append(managers, mt)
	}
	managers = append(managers, r.retiring[nn]...)
	r.mu.Unlock()
	for _, mt := range managers {
		if err := mt.tm.withdrawFollowerMasterKey(ctx, site); err != nil {
			return fmt.Errorf("waiting for the InnoDB master key creation on %s to finish: %w", site, err)
		}
	}
	return nil
}

// FollowerMasterKeyActive reports whether a manager of nn, current or
// retiring, has site's key creation requested or in flight.
func (r *TopologyManagerRunner) FollowerMasterKeyActive(nn types.NamespacedName, site string) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	var managers []*managedTopology
	if mt := r.managers[nn]; mt != nil {
		managers = append(managers, mt)
	}
	managers = append(managers, r.retiring[nn]...)
	r.mu.RUnlock()
	for _, mt := range managers {
		mt.tm.mu.RLock()
		active := slices.Contains(mt.tm.followerMasterKey.requested, site) || mt.tm.followerMasterKey.creating == site
		mt.tm.mu.RUnlock()
		if active {
			return true
		}
	}
	return false
}

// FollowerMasterKeyState reports whether nn has a running topology manager
// and, if so, the last failure of site's key creation ("" for none).
func (r *TopologyManagerRunner) FollowerMasterKeyState(nn types.NamespacedName, site string) (running bool, lastErr string) {
	if r == nil {
		return false, ""
	}
	mt := r.registered(nn)
	if mt == nil {
		return false, ""
	}
	return true, mt.tm.FollowerMasterKeyError(site)
}
