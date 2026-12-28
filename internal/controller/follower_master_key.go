package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// Follower InnoDB master key requests: creation (issue #175) and an admin
// rotation of a replica's keyring (issue #393).
//
// The encryption reconciler never seals a site whose MySQL has no usable
// InnoDB master key (innodbMasterKeyGate): a sealed keyring can never gain
// one, and the first encrypted DDL would then fail. The primary's key is
// its sidecar's to create. A follower's is created here, by the topology
// manager, and so is the new key of a replica an administrator rotates,
// because both mean lowering super_read_only (ALTER INSTANCE ROTATE INNODB
// MASTER KEY is refused under super_read_only=ON), and every other actor
// that lowers or depends on a follower's fence (planned failover, ordered
// update, promotion, clone, old-primary recovery) is an operator flow
// serialized by the follower-mutation gate (beginFollowerMutation). Doing
// it inside that gate keeps it out of their way.
//
// The reconciler publishes the full set of requests on every pass
// (SetFollowerKeyRequests): one per site, to create a key or to rotate
// away from a baseline. Each poll, for each requested site the manager
// observes as a reachable read-only follower that no other flow owns, it
// runs mysql's EnsureFollowerInnoDBMasterKey (creation) or starts a
// rotation section (follower_key_rotation.go) inside the gate. Both read
// the server's evidence first and do nothing when it is already done, so a
// request the reconciler has not withdrawn yet costs a read.
//
// Key creation is maintenance, never failover work: it runs only on a
// poll that observed exactly one healthy writable active site and no
// failover, re-assert or recovery decision pending, for at most one site
// per poll, bounded by followerMasterKeyStatementTimeout (and a
// lock_wait_timeout of the same length on the statement). The fence
// restores after it are detached and bounded by
// mysql.FollowerFenceRestoreTimeout each. While the primary is healthy a
// poll is therefore delayed by at most about 4 s (6 s when the pinned
// restore fails and the fresh-connection retry hangs too). A rotation
// starts under the same window and rule, but runs off the poll: it can
// take seconds to minutes (follower_key_rotation.go).
//
// A fence that was lifted and could not be confirmed restored is an
// obligation, recorded before the follower-mutation gate is released:
// every following poll sets super_read_only back ON on that site and
// reads it back, inside the gate and before any key work, until it is
// confirmed or the site has become the active primary (a promotion owns
// its fence then). A restore that times out backs off
// followerFenceRetryDelay. A rotation's obligation waits, read-only, while
// the server still runs a rotation. The obligation is in memory, carried
// to a manager that replaces this one in the process; after an operator
// restart the follower fence audit (follower_fence_audit.go) finds the
// fence down and raises it.
//
// A site's request is withdrawn synchronously before anything replaces
// its pod directly (WithdrawFollowerKey): a key created between the roll
// guard's look at the running keyring and the Deployment write would be
// lost with the pod. A rotation in flight is waited for, not aborted:
// replacing the pod while MySQL re-wraps the tablespace keys is what must
// not happen.

// followerMasterKeyRetryDelay is how long a site whose key creation or
// rotation failed waits before the next attempt.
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

// followerKeyKind is what a follower key request asks for.
type followerKeyKind uint8

const (
	// followerKeyCreate: give a follower without a usable InnoDB master
	// key one of its own (issue #175).
	followerKeyCreate followerKeyKind = iota
	// followerKeyRotate: rotate a replica's InnoDB master key for an
	// admin rotation, away from the request's baseline (issue #393).
	followerKeyRotate
)

func (k followerKeyKind) String() string {
	if k == followerKeyRotate {
		return "rotate"
	}
	return "create"
}

// followerKeyRequest is the encryption reconciler's request for one
// site's InnoDB master key.
type followerKeyRequest struct {
	Site string
	Kind followerKeyKind
	// Baseline is a rotation's baseline: the InnoDB master key data_ids
	// of the escrow the site was sealed against when the rotation was
	// admitted (status.encryptionAtRest.sites[].rotationBaseline). A key
	// of the server's own identity that is not in it proves the rotation.
	Baseline []string
	// BaselineServerUUID is the server identity whose keys Baseline lists
	// when it lists only that identity's (KeyringRotationBaseline
	// .ServerUUID), else "". Part of what the request asks for: a
	// baseline derived again for another identity is another request.
	BaselineServerUUID string

	// gen identifies the publication that made this the site's request:
	// the manager numbers each request that is new or changed when it is
	// published (SetFollowerKeyRequests) and keeps the number while it is
	// published unchanged. A request withdrawn and published again, even
	// identical, is another publication: a section that served the earlier
	// one settles nothing for it (recordFollowerKeyRotationOutcome).
	gen uint64
}

// sameFollowerKeyRequest reports whether a and b ask for the same thing.
func sameFollowerKeyRequest(a, b followerKeyRequest) bool {
	return a.Site == b.Site && a.Kind == b.Kind && a.BaselineServerUUID == b.BaselineServerUUID && slices.Equal(a.Baseline, b.Baseline)
}

// followerMasterKeyCreator is the optional checker method that creates a
// follower's InnoDB master key. The production checker implements it;
// fakes and the DST model need not, and such a site is skipped.
type followerMasterKeyCreator interface {
	EnsureFollowerInnoDBMasterKey(ctx context.Context) (mysql.FollowerMasterKeyResult, error)
}

// owedFence is a fence a follower key section lowered (or found down) and
// could not confirm restored: the server and the session (CONNECTION_ID)
// that lowered it, whose statement may still be pending
// (mysql.FollowerMasterKeyResult), and the kind of section. A rotation's
// statement may still run on the server.
type owedFence struct {
	serverUUID string
	sessionID  uint64
	kind       followerKeyKind
}

// followerFenceRestorer is the optional checker method that settles an
// owed fence of a key creation after showing the lowering session gone.
// The production checker implements it; fakes and the DST model fall back
// to a plain set-and-read-back.
type followerFenceRestorer interface {
	RestoreFollowerFence(ctx context.Context, serverUUID string, sessionID uint64) error
}

// followerFencer is the optional checker method that raises a read-only
// follower's fence unless a master key rotation runs on the server
// (mysql's FenceReadOnlyFollower). The fence audit and a rotation's owed
// fence need it; a checker without it is not audited, and a rotation's
// owed fence falls back to a plain set-and-read-back.
type followerFencer interface {
	FenceReadOnlyFollower(ctx context.Context) (mysql.FollowerFenceResult, error)
}

// followerKeyInFlight is the follower key section admitted now.
type followerKeyInFlight struct {
	site string
	kind followerKeyKind
	// abort ends a rotation section's wait for the server, client side
	// only (abortFollowerKeyRotation). Nil for a creation.
	abort context.CancelCauseFunc
}

// followerMasterKeyState is the manager's follower key bookkeeping.
// Protected by tm.mu.
type followerMasterKeyState struct {
	// requests is what the encryption reconciler last published, by site.
	requests map[string]followerKeyRequest
	// retryAt holds back a site whose last attempt failed.
	retryAt map[string]time.Time
	// lastError is each requested site's last failure, reported in the
	// site's keyring status message.
	lastError map[string]string
	// fenceOwed holds the sites whose super_read_only was not confirmed
	// restored after a key section, and fenceRetryAt holds back one whose
	// last restore timed out.
	fenceOwed    map[string]owedFence
	fenceRetryAt map[string]time.Time
	// inFlight is the section admitted now, if any (WithdrawFollowerKey
	// waits for it), and lastAttempted the site of the last attempt: the
	// next poll starts after it.
	inFlight      *followerKeyInFlight
	lastAttempted string

	// settled records, per rotation request, that its last check found
	// the proof, no rotation running and super_read_only ON
	// (FollowerKeyRotationSettled). Recomputed from the server by every
	// check, never carried or persisted.
	settled map[string]bool
	// fenceRaised counts a site's consecutive rotations refused because
	// the fence was raised again before they ran (ERROR 1290).
	fenceRaised map[string]int
	// reported is the proof each site's rotation was last logged and
	// counted with, so a settled rotation is reported once.
	reported map[string]string
	// sections counts the rotation sections that have not recorded their
	// outcome yet (also counted in tm.detachedWork, with the other work
	// that outlives a poll). A deleted group's follower key series are
	// dropped once it is zero (clearDeletedGroupFollowerKeyMetrics).
	// Self-synchronized.
	sections sync.WaitGroup
	// runRotation runs a rotation section; nil runs it on a goroutine of
	// its own. DST runs it at a point of its schedule
	// (SetFollowerKeyRotationRunnerForSim).
	runRotation func(section func())

	// auditRetryAt holds back a site whose fence audit repair failed, and
	// auditLastAttempted is the site the audit last took: the next poll
	// takes the next candidate after it.
	auditRetryAt       map[string]time.Time
	auditLastAttempted string
	// publications numbers the requests published (followerKeyRequest.gen).
	publications uint64
	// windowOpen is whether the last poll left room for follower key work
	// (followerMasterKeyWindow), for the site's status message.
	windowOpen bool
}

// SetFollowerKeyRequests replaces the follower key requests. Bookkeeping
// of a withdrawn site, one whose request changed, and one newly requested
// is dropped: whatever it holds was learned for another request (a
// section that ended after its request was withdrawn records nothing as
// settled, but a request published again starts from a check of the
// current server either way). An owed fence is kept (it is owed whatever
// the request). A rotate request for a site supersedes a create request
// for it: rotating creates a key.
func (tm *TopologyManager) SetFollowerKeyRequests(reqs []followerKeyRequest) {
	if tm == nil {
		return
	}
	next := normalizeFollowerKeyRequests(reqs)
	tm.mu.Lock()
	defer tm.mu.Unlock()
	fk := &tm.followerMasterKey
	drop := func(site string) {
		delete(fk.retryAt, site)
		delete(fk.lastError, site)
		delete(fk.settled, site)
		delete(fk.fenceRaised, site)
	}
	for site, prev := range fk.requests {
		if req, ok := next[site]; !ok || !sameFollowerKeyRequest(prev, req) {
			drop(site)
		}
	}
	for site, req := range next {
		prev, ok := fk.requests[site]
		if !ok {
			drop(site)
		}
		if ok && sameFollowerKeyRequest(prev, req) {
			req.gen = prev.gen
		} else {
			fk.publications++
			req.gen = fk.publications
		}
		next[site] = req
	}
	fk.requests = next
}

// normalizeFollowerKeyRequests keys reqs by site, a rotation superseding
// a creation, and copies them.
func normalizeFollowerKeyRequests(reqs []followerKeyRequest) map[string]followerKeyRequest {
	out := make(map[string]followerKeyRequest, len(reqs))
	for _, req := range reqs {
		if req.Site == "" {
			continue
		}
		if prev, ok := out[req.Site]; ok && prev.Kind == followerKeyRotate && req.Kind != followerKeyRotate {
			continue
		}
		req.Baseline = slices.Clone(req.Baseline)
		slices.Sort(req.Baseline)
		out[req.Site] = req
	}
	return out
}

// followerKeyRequestedSitesLocked returns the requested sites, sorted.
// Must hold tm.mu.
func (tm *TopologyManager) followerKeyRequestedSitesLocked() []string {
	sites := make([]string, 0, len(tm.followerMasterKey.requests))
	for site := range tm.followerMasterKey.requests {
		sites = append(sites, site)
	}
	sort.Strings(sites)
	return sites
}

// FollowerKeyError returns the last failure of site's follower key
// request, or "".
func (tm *TopologyManager) FollowerKeyError(site string) string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.followerMasterKey.lastError[site]
}

// followerKeyStatus is what a manager reports about a site's follower key
// request, for the site's keyring status message.
type followerKeyStatus struct {
	// Running: the group's topology manager runs.
	Running bool
	// WindowOpen: its last poll left room for follower key work (one
	// healthy writable primary, nothing pending).
	WindowOpen bool
	// LastError is the request's last failure ("" for none).
	LastError string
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
	return name == tm.reclonePendingSite || tm.followerKeyOwnedElsewhereExceptRecloneLocked(name)
}

// followerKeyOwnedElsewhereExceptRecloneLocked is
// followerMasterKeyOwnedElsewhereLocked without a queued reclone. A
// rotation, once admitted, owns its site: a reclone queued afterwards waits
// for it (clone admission refuses a rotating site), so the rotation must
// not wait for the reclone. Must hold tm.mu.
func (tm *TopologyManager) followerKeyOwnedElsewhereExceptRecloneLocked(name string) bool {
	switch name {
	case tm.activeSiteLocked(), tm.lastActiveSite, tm.promotedSite, tm.promotionAwaitingPoll:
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

// followerKeyOwnedElsewhereLocked is the ownership test for req's kind.
// Must hold tm.mu.
func (tm *TopologyManager) followerKeyOwnedElsewhereLocked(req followerKeyRequest) bool {
	if req.Kind == followerKeyRotate {
		return tm.followerKeyOwnedElsewhereExceptRecloneLocked(req.Site)
	}
	return tm.followerMasterKeyOwnedElsewhereLocked(req.Site)
}

// followerMasterKeyTargetLocked returns the tracker of site and its
// request when it is still requested and this poll observed it as a
// reachable read-only follower that no other flow owns, else nil. Must
// hold tm.mu.
func (tm *TopologyManager) followerMasterKeyTargetLocked(name string) (*siteTracker, followerKeyRequest) {
	req, ok := tm.followerMasterKey.requests[name]
	if !ok {
		return nil, followerKeyRequest{}
	}
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.name != name {
			continue
		}
		if s.state != state.StateReadOnly || s.probeFailed || tm.followerKeyOwnedElsewhereLocked(req) {
			return nil, followerKeyRequest{}
		}
		return s, req
	}
	return nil, followerKeyRequest{}
}

// restoreOwedFollowerFences sets super_read_only back ON, and reads it
// back, on every site whose fence a key section lifted (or found down) and
// could not confirm restored. It runs before any other follower work of
// the poll, in the follower-mutation gate. A site that has become the
// active primary meanwhile is released from the obligation: its promotion
// owns its fence. A rotation's obligation is not settled while the server
// still runs a rotation: nothing is sent then (a fence write would wait
// behind it for the global read lock), and the next poll looks again.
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
		if in := tm.followerMasterKey.inFlight; in != nil && in.site == site {
			// The section in flight owns the site's fence.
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
		fence := owedBy[name]
		c, cancel := context.WithTimeout(ctx, mysql.FollowerFenceRestoreTimeout)
		var err error
		waiting := false
		switch {
		case fence.kind == followerKeyRotate:
			waiting, err = restoreRotationFence(c, site.mysql)
		default:
			if restorer, ok := site.mysql.(followerFenceRestorer); ok {
				// The lowering session is shown gone (or KILLed) first: a
				// read back ON while its statement is still pending is not
				// final.
				err = restorer.RestoreFollowerFence(c, fence.serverUUID, fence.sessionID)
			} else {
				err = confirmSuperReadOnly(c, site.mysql)
			}
		}
		timedOut := errors.Is(c.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded)
		cancel()
		release()
		if errors.Is(err, errFollowerReadsWritable) {
			tm.noteFlagsWritable(name, tm.clock.Now())
		}
		if waiting {
			tm.logger.Debug("follower super_read_only restore waits: a master key rotation still runs on the server",
				"site", name)
			continue
		}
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
			if fence.kind == followerKeyRotate {
				tm.logger.Warn("follower super_read_only not restored after master key rotation",
					"site", name, "error", err)
			} else {
				tm.logger.Warn("follower super_read_only not restored after master key creation",
					"site", name, "error", err, "fg", tm.cfg.Name)
			}
			continue
		}
		tm.mu.Lock()
		delete(tm.followerMasterKey.fenceOwed, name)
		delete(tm.followerMasterKey.fenceRetryAt, name)
		tm.mu.Unlock()
		if fence.kind == followerKeyRotate {
			tm.logger.Info("follower super_read_only restored after master key rotation", "site", name)
		} else {
			tm.logger.Info("follower super_read_only restored after master key creation", "site", name, "fg", tm.cfg.Name)
		}
	}
}

// restoreRotationFence settles a rotation's owed fence on c: nothing while
// a rotation runs on the server (waiting), else super_read_only ON and
// read back. A server that reads read_only=OFF is not written: it is not
// a follower now, and the obligation stays until it is one again or the
// site is promoted (restoreOwedFollowerFences drops it then).
func restoreRotationFence(ctx context.Context, c mysql.Checker) (waiting bool, err error) {
	fencer, ok := c.(followerFencer)
	if !ok {
		return false, confirmSuperReadOnly(ctx, c)
	}
	res, err := fencer.FenceReadOnlyFollower(ctx)
	switch {
	case err != nil:
		return false, err
	case res.RotationRunning:
		return true, nil
	case !res.ReadOnly:
		return false, errFollowerReadsWritable
	case !res.Fenced():
		return false, errors.New("super_read_only not confirmed ON")
	}
	return false, nil
}

// errFollowerReadsWritable is restoreRotationFence's answer for a server
// that reads read_only=OFF: it is not written, and the read is evidence for
// the write grants (noteFlagsWritable).
var errFollowerReadsWritable = errors.New("the server reads read_only=OFF; not fencing it")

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

// followerMasterKeyWindow reports whether this poll leaves room for
// follower key work and the fence audit: exactly one site observed
// writable, healthy (its last probe answered, no failure counted) and the
// recorded active site, and no failover, split-brain, fence, re-assert or
// old-primary recovery in progress. action is this poll's cross-site
// evaluation and reasserted whether it re-asserted the primary.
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

// ensureFollowerMasterKeys serves one follower key request, in one
// admitted follower-mutation section, when the poll leaves room for it
// (followerMasterKeyWindow) and no section is in flight. Requests are
// taken in turn after the last attempted site. A site is skipped while it
// is not a reachable read-only follower, while another flow owns it, while
// its fence is owed a restore, during its retry delay, and when its
// checker cannot serve the request. A creation runs in the poll; a
// rotation is started and runs off it (startFollowerKeyRotation).
func (tm *TopologyManager) ensureFollowerMasterKeys(ctx context.Context, action state.CrossSiteAction, reasserted bool) {
	tm.abortRotationOfUnreachableSite()
	open := tm.followerMasterKeyWindow(action, reasserted)
	tm.mu.Lock()
	tm.followerMasterKey.windowOpen = open
	if active := tm.getSite(tm.activeSiteLocked()); active == nil || active.readFailed {
		// Key work also waits for a primary that answers every read of the
		// poll (poll_silence.go). The fence audit does not: it repairs a
		// follower's fence without reading the primary.
		open = false
	}
	tm.mu.Unlock()
	if !open {
		return
	}
	tm.mu.RLock()
	busy := tm.followerMasterKey.inFlight != nil
	requested := tm.followerKeyRequestedSitesLocked()
	if i := slices.Index(requested, tm.followerMasterKey.lastAttempted); i >= 0 {
		requested = append(requested[i+1:], requested[:i+1]...)
	}
	tm.mu.RUnlock()
	if busy {
		// One key section at a time: a rotation runs off the poll.
		return
	}

	for _, name := range requested {
		now := tm.clock.Now()
		tm.mu.RLock()
		_, owed := tm.followerMasterKey.fenceOwed[name]
		waiting := now.Before(tm.followerMasterKey.retryAt[name])
		target, _ := tm.followerMasterKeyTargetLocked(name)
		tm.mu.RUnlock()
		if owed || waiting || target == nil {
			continue
		}

		release, admitted := tm.beginFollowerMutation()
		if !admitted {
			// A handoff owns the sites now; the next poll retries.
			return
		}
		// Decided again inside the gate: nothing that changes ownership
		// can have been admitted since, but this poll's own steps can,
		// and a withdrawal (WithdrawFollowerKey) can have removed the
		// request. inFlight is set with that decision, under the same
		// lock, so a withdrawal either sees it or the site is skipped.
		tm.mu.Lock()
		site, req := tm.followerMasterKeyTargetLocked(name)
		var (
			creator   followerMasterKeyCreator
			rotator   followerKeyRotator
			rotation  *followerKeyRotationSection
			unblocked bool
		)
		if site != nil {
			switch req.Kind {
			case followerKeyRotate:
				// The rotation target can never be promoted while the
				// section runs, so its fence restore can never land on a
				// primary.
				unblocked = !tm.keyringRotationBlockedLocked(name)
				if r, ok := site.mysql.(followerKeyRotator); ok && !unblocked {
					rotator = r
					rotation = tm.beginFollowerKeyRotationLocked(ctx, name)
					tm.followerMasterKey.lastAttempted = name
				}
			default:
				if c, ok := site.mysql.(followerMasterKeyCreator); ok {
					creator = c
					tm.followerMasterKey.inFlight = &followerKeyInFlight{site: name, kind: followerKeyCreate}
					tm.followerMasterKey.lastAttempted = name
				}
			}
		}
		tm.mu.Unlock()
		switch {
		case site == nil:
			release()
			continue
		case unblocked:
			release()
			tm.logger.Debug("rotation target is not promotion-blocked; not rotating it", "site", name)
			continue
		case rotator != nil:
			// The section owns the gate entry from here and releases it
			// when it ends.
			tm.startFollowerKeyRotation(rotation, req, rotator, release)
			return
		case creator == nil:
			release()
			tm.logger.Debug("site's checker cannot serve its follower key request; skipping",
				"site", name, "kind", req.Kind.String())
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
// creation attempt on site, and ends it (inFlight).
func (tm *TopologyManager) recordFollowerMasterKeyOutcome(name string, res mysql.FollowerMasterKeyResult, err error) {
	ns, group := tm.cfg.Namespace, tm.cfg.Name
	fenceLost := errors.Is(err, mysql.ErrFenceNotRestored)
	keyFailed := err != nil && !res.Created

	tm.mu.Lock()
	fk := &tm.followerMasterKey
	if fk.inFlight != nil && fk.inFlight.site == name {
		fk.inFlight = nil
	}
	if fenceLost {
		if fk.fenceOwed == nil {
			fk.fenceOwed = make(map[string]owedFence)
		}
		fk.fenceOwed[name] = owedFence{serverUUID: res.ServerUUID, sessionID: res.SessionID, kind: followerKeyCreate}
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

// withdrawFollowerKey removes site's request and waits until no admitted
// section can be serving it: one already serving it (inFlight) or, while
// it was requested, one about to. A section admitted afterwards re-checks
// the request inside the gate and skips it. A rotation in flight is not
// aborted: the wait is ctx's, and when ctx ends first the caller must not
// replace the pod.
//
// A rotation's owed fence is decided once the wait is over, not before
// it: a section that loses its connection while the withdrawal waits
// records the obligation before it releases the gate, and the server may
// still be re-wrapping its tablespace keys (rotationOwedRefusal).
func (tm *TopologyManager) withdrawFollowerKey(ctx context.Context, site string, gone mysqldGoneProbe) error {
	tm.mu.Lock()
	fk := &tm.followerMasterKey
	_, wasRequested := fk.requests[site]
	if wasRequested {
		next := make(map[string]followerKeyRequest, len(fk.requests))
		for s, req := range fk.requests {
			if s != site {
				next[s] = req
			}
		}
		fk.requests = next
		delete(fk.retryAt, site)
		delete(fk.lastError, site)
		delete(fk.settled, site)
		delete(fk.fenceRaised, site)
	}
	inFlight := fk.inFlight != nil && fk.inFlight.site == site
	tm.mu.Unlock()
	if wasRequested || inFlight {
		// A no-op handoff: it returns once every admitted follower
		// mutation has exited, refusing new ones meanwhile. Each section
		// records its outcome, an owed fence among it, before it exits.
		if err := tm.admitTopologyHandoff(ctx, func() {}); err != nil {
			return err
		}
	}
	tm.mu.RLock()
	fence, owed := tm.followerMasterKey.fenceOwed[site]
	tm.mu.RUnlock()
	if !owed || fence.kind != followerKeyRotate {
		return nil
	}
	return tm.rotationOwedRefusal(ctx, site, fence, gone)
}

// followerRotationQuiescer is the optional checker method that reads
// whether a master key rotation still runs, or can still start from the
// operator's session, on the server (mysql's KeyRotationQuiescence). The
// production checker implements it.
type followerRotationQuiescer interface {
	KeyRotationQuiescence(ctx context.Context, serverUUID string, sessionID uint64) (mysql.KeyRotationQuiescence, error)
}

// mysqldGoneProbe reports whether the site's mysqld that ran a rotation is
// gone, on evidence independent of the operator's MySQL connections (the
// site's pods and nodes as Kubernetes reports them): why names it. err is
// a failed read; gone is then false. The reconciler supplies it
// (sitePodsMysqldGone); nil means no such evidence can be read.
type mysqldGoneProbe func(ctx context.Context) (gone bool, why string, err error)

// rotationOwedRefusal decides whether site's pod may be replaced while a
// rotation's fence is owed on it (the section was aborted client side, so
// the server may still be rotating). The obligation is about the mysqld
// that ran the rotation, so the server is asked first, read-only and
// bounded by mysql.FollowerFenceRestoreTimeout:
//
//   - a rotation runs, or the session that sent the operator's is still
//     listed (its statement may not have started yet, and would store a
//     key the replacement loses): refused, retried by the caller. Such
//     evidence refuses even when the rest of the read failed;
//   - the server answers and neither holds: nothing can store a key or
//     re-wrap a tablespace any more, and the replacement may go ahead;
//   - the server does not answer: an unanswered query is not evidence that
//     mysqld is gone (connections exhausted, a partition between the
//     operator and the pod, a server overloaded by the rotation itself). The
//     replacement goes ahead only on independent evidence that the mysqld
//     is gone (gone): no pod of the site left, the pod terminating, its
//     mysql container not running (a crash loop), or its node NotReady.
//     In each of those the Deployment write does not decide the old
//     mysqld's fate any more, and refusing would wedge the very spec change
//     that repairs the site until an operator restart. Without that
//     evidence it is refused and retried.
//
// The obligation itself is kept whatever the decision: the owed-fence pass
// settles it on the pod that replaces this one (FenceReadOnlyFollower),
// once no rotation runs there.
func (tm *TopologyManager) rotationOwedRefusal(ctx context.Context, site string, fence owedFence, gone mysqldGoneProbe) error {
	tm.mu.RLock()
	var (
		checker mysql.Checker
		tracked bool
	)
	for i := range tm.sites {
		if tm.sites[i].name == site {
			tracked = true
			checker = tm.sites[i].mysql
		}
	}
	tm.mu.RUnlock()
	if !tracked {
		// Not one of this manager's sites (removed from the spec): there
		// is no server of the group to ask, and none to protect.
		return nil
	}
	var err error
	if q, ok := checker.(followerRotationQuiescer); ok {
		c, cancel := context.WithTimeout(ctx, mysql.FollowerFenceRestoreTimeout)
		var res mysql.KeyRotationQuiescence
		res, err = q.KeyRotationQuiescence(c, fence.serverUUID, fence.sessionID)
		cancel()
		switch {
		case len(res.RunningSessions) > 0:
			return fmt.Errorf("a keyring rotation of %s still runs on its server (sessions %v); waiting for it to end", site, res.RunningSessions)
		case res.SessionListed:
			return fmt.Errorf("the session that sent the keyring rotation of %s (%d) is still open on its server; waiting for it to end", site, fence.sessionID)
		case err == nil:
			return nil
		}
	} else {
		err = errors.New("the site's checker cannot ask the server")
	}
	if gone != nil {
		isGone, why, gerr := gone(ctx)
		if gerr == nil && isGone {
			tm.logger.Info("replacing the pod of a site whose keyring rotation's fence is owed: its server does not answer",
				"site", site, "error", err, "evidence", why)
			return nil
		}
		if gerr != nil {
			err = errors.Join(err, fmt.Errorf("read the site's pods: %w", gerr))
		}
	}
	return fmt.Errorf("a keyring rotation of %s may still run on its server, which did not answer, and nothing shows its mysqld gone: %w", site, err)
}

// followerKeyActiveLocked reports whether site has a follower key request,
// a section in flight, or a rotation's fence owed. Must hold tm.mu.
func (tm *TopologyManager) followerKeyActiveLocked(site string) bool {
	fk := &tm.followerMasterKey
	if _, requested := fk.requests[site]; requested || (fk.inFlight != nil && fk.inFlight.site == site) {
		return true
	}
	fence, owed := fk.fenceOwed[site]
	return owed && fence.kind == followerKeyRotate
}

// followerKeyRequestSets is a group's stored follower key requests, by
// the CR incarnation (UID) the encryption pass computed them for. Between
// managers (none registered) two incarnations' passes can both publish;
// each keeps its own set, so neither replaces nor withdraws the other's,
// and the manager that registers takes its own incarnation's.
type followerKeyRequestSets map[types.UID][]followerKeyRequest

// forIncarnation returns the stored requests of uid: its own set, else
// (uid or a stored set without a UID, tests) a set sameIncarnation
// accepts.
func (sets followerKeyRequestSets) forIncarnation(uid types.UID) ([]followerKeyRequest, bool) {
	if reqs, ok := sets[uid]; ok {
		return reqs, true
	}
	for k, reqs := range sets {
		if sameIncarnation(k, uid) {
			return reqs, true
		}
	}
	return nil, false
}

// SetFollowerKeyRequests publishes nn's follower key requests (see
// TopologyManager.SetFollowerKeyRequests), computed for the CR incarnation
// uid. They are kept per group and incarnation, so a manager of that
// incarnation started or replaced later receives them before its Run
// (registerManagerWith). While a manager of another incarnation runs (the
// group was deleted and created again under the same name, and one of the
// two views is stale), the publication changes nothing, neither the
// manager's requests nor any stored set: every pass publishes the full set
// again, so a publication of the incarnation that does run reaches it on
// its next pass. While no manager runs, it replaces only uid's own set.
func (r *TopologyManagerRunner) SetFollowerKeyRequests(nn types.NamespacedName, uid types.UID, reqs []followerKeyRequest) {
	if r == nil {
		return
	}
	cp := make([]followerKeyRequest, 0, len(reqs))
	for _, req := range reqs {
		req.Baseline = slices.Clone(req.Baseline)
		cp = append(cp, req)
	}
	r.mu.Lock()
	mt := r.managers[nn]
	if mt != nil && !sameIncarnation(mt.uid, uid) {
		r.mu.Unlock()
		return
	}
	sets := r.followerKeyRequests[nn]
	if len(cp) == 0 {
		delete(sets, uid)
	} else {
		if sets == nil {
			sets = make(followerKeyRequestSets)
		}
		sets[uid] = cp
	}
	r.storeFollowerKeyRequestSetsLocked(nn, sets)
	r.mu.Unlock()
	if mt != nil {
		mt.tm.SetFollowerKeyRequests(cp)
	}
}

// storeFollowerKeyRequestSetsLocked stores nn's request sets, dropping the
// group's entry when none is left. Must hold r.mu.
func (r *TopologyManagerRunner) storeFollowerKeyRequestSetsLocked(nn types.NamespacedName, sets followerKeyRequestSets) {
	if len(sets) == 0 {
		delete(r.followerKeyRequests, nn)
		return
	}
	if r.followerKeyRequests == nil {
		r.followerKeyRequests = make(map[types.NamespacedName]followerKeyRequestSets)
	}
	r.followerKeyRequests[nn] = sets
}

// WithdrawFollowerKey withdraws site's follower key request from every
// manager of nn, current and retiring, and returns once none of them can
// be serving it. The reconciler calls it before a direct Deployment write
// that replaces a pod running the writable keyring, so that a key is never
// stored between the roll guard's look at the running keyring and the
// write, and a pod is never replaced while its rotation runs. The
// encryption reconciler requests the site again only once its Deployment
// is ready on the new template. An error (ctx ended first, or a rotation
// may still run on the server) means the caller must not replace the pod.
// gone reads whether the site's mysqld is gone, for a site whose
// rotation's fence is owed and whose server does not answer
// (rotationOwedRefusal); nil refuses then.
func (r *TopologyManagerRunner) WithdrawFollowerKey(ctx context.Context, nn types.NamespacedName, site string, gone mysqldGoneProbe) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if sets := r.followerKeyRequests[nn]; sets != nil {
		for uid, reqs := range sets {
			kept := slices.DeleteFunc(slices.Clone(reqs), func(req followerKeyRequest) bool { return req.Site == site })
			if len(kept) == 0 {
				delete(sets, uid)
			} else {
				sets[uid] = kept
			}
		}
		r.storeFollowerKeyRequestSetsLocked(nn, sets)
	}
	managers := r.groupManagersLocked(nn)
	r.mu.Unlock()
	for _, mt := range managers {
		if err := mt.tm.withdrawFollowerKey(ctx, site, gone); err != nil {
			return fmt.Errorf("waiting for the InnoDB master key work on %s to finish: %w", site, err)
		}
	}
	return nil
}

// groupManagersLocked returns nn's current manager and its retiring ones.
// Must hold r.mu.
func (r *TopologyManagerRunner) groupManagersLocked(nn types.NamespacedName) []*managedTopology {
	var managers []*managedTopology
	if mt := r.managers[nn]; mt != nil {
		managers = append(managers, mt)
	}
	return append(managers, r.retiring[nn]...)
}

// FollowerKeyActive reports whether a manager of nn, current or retiring,
// has a follower key request for site, a section serving it, or a
// rotation's fence owed on it.
func (r *TopologyManagerRunner) FollowerKeyActive(nn types.NamespacedName, site string) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	managers := r.groupManagersLocked(nn)
	r.mu.RUnlock()
	for _, mt := range managers {
		mt.tm.mu.RLock()
		active := mt.tm.followerKeyActiveLocked(site)
		mt.tm.mu.RUnlock()
		if active {
			return true
		}
	}
	return false
}

// FollowerKeyState reports whether nn has a running topology manager and,
// if so, whether its last poll left room for follower key work and the
// last failure of site's follower key request.
func (r *TopologyManagerRunner) FollowerKeyState(nn types.NamespacedName, site string) followerKeyStatus {
	if r == nil {
		return followerKeyStatus{}
	}
	mt := r.registered(nn)
	if mt == nil {
		return followerKeyStatus{}
	}
	mt.tm.mu.RLock()
	defer mt.tm.mu.RUnlock()
	return followerKeyStatus{
		Running:    true,
		WindowOpen: mt.tm.followerMasterKey.windowOpen,
		LastError:  mt.tm.followerMasterKey.lastError[site],
	}
}
