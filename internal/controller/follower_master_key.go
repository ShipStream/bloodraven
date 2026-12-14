package controller

import (
	"context"
	"errors"
	"slices"
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/types"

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
// A fence that EnsureFollowerInnoDBMasterKey lifted and could not confirm
// restored is an obligation: every following poll sets super_read_only
// back ON on that site and reads it back, inside the gate and before any
// key work, until it is confirmed or the site has become the active
// primary (a promotion owns its fence then). The obligation is in memory:
// an operator restart forgets it, and the site keeps mysqld's own boot
// state for a replica (read_only=ON, super_read_only=OFF), which its
// sidecar's safety net fences at its next start.

// followerMasterKeyRetryDelay is how long a site whose key creation failed
// waits before the next attempt.
const followerMasterKeyRetryDelay = 30 * time.Second

// followerMasterKeyCreator is the optional checker method that creates a
// follower's InnoDB master key. The production checker implements it;
// fakes and the DST model need not, and such a site is skipped.
type followerMasterKeyCreator interface {
	EnsureFollowerInnoDBMasterKey(ctx context.Context) (mysql.FollowerMasterKeyResult, error)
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
	// confirmed restored.
	fenceOwed map[string]struct{}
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

// followerMasterKeyTargetLocked returns the tracker of site when this poll
// observed it as a reachable read-only follower that no other flow owns,
// else nil. Must hold tm.mu.
func (tm *TopologyManager) followerMasterKeyTargetLocked(name string) *siteTracker {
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
	for site := range tm.followerMasterKey.fenceOwed {
		if site == tm.activeSiteLocked() || site == tm.promotedSite {
			delete(tm.followerMasterKey.fenceOwed, site)
			tm.logger.Info("follower super_read_only restore dropped: the site is now the primary",
				"site", site, "fg", tm.cfg.Name)
			continue
		}
		owed = append(owed, site)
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
		err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
			return confirmSuperReadOnly(c, site.mysql)
		})
		release()
		if err != nil {
			tm.logger.Warn("follower super_read_only not restored after master key creation",
				"site", name, "error", err, "fg", tm.cfg.Name)
			continue
		}
		tm.mu.Lock()
		delete(tm.followerMasterKey.fenceOwed, name)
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

// ensureFollowerMasterKeys gives each requested follower an InnoDB master
// key, one admitted follower-mutation section per site. A site is skipped
// while it is not a reachable read-only follower, while another flow owns
// it, while its fence is owed a restore, during its retry delay, and when
// its checker cannot create keys.
func (tm *TopologyManager) ensureFollowerMasterKeys(ctx context.Context) {
	tm.mu.RLock()
	requested := append([]string(nil), tm.followerMasterKey.requested...)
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
		// can have been admitted since, but this poll's own steps can.
		tm.mu.RLock()
		site := tm.followerMasterKeyTargetLocked(name)
		tm.mu.RUnlock()
		if site == nil {
			release()
			continue
		}
		creator, ok := site.mysql.(followerMasterKeyCreator)
		if !ok {
			release()
			tm.logger.Debug("site's checker cannot create an innodb master key; skipping", "site", name, "fg", tm.cfg.Name)
			continue
		}
		var res mysql.FollowerMasterKeyResult
		err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
			var err error
			res, err = creator.EnsureFollowerInnoDBMasterKey(c)
			return err
		})
		release()
		tm.recordFollowerMasterKeyOutcome(name, res, err)
	}
}

// recordFollowerMasterKeyOutcome logs, counts and remembers one key
// creation attempt on site.
func (tm *TopologyManager) recordFollowerMasterKeyOutcome(name string, res mysql.FollowerMasterKeyResult, err error) {
	ns, group := tm.cfg.Namespace, tm.cfg.Name
	fenceLost := errors.Is(err, mysql.ErrFenceNotRestored)
	keyFailed := err != nil && !res.Created

	tm.mu.Lock()
	fk := &tm.followerMasterKey
	if fenceLost {
		if fk.fenceOwed == nil {
			fk.fenceOwed = make(map[string]struct{})
		}
		fk.fenceOwed[name] = struct{}{}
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
