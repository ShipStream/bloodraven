package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// The planned-failover topology facade: the engine's only path to the
// topology managers and MySQL. Every mutating call checks the run's claim
// immediately before its first statement (requireRunClaim) and sends
// nothing when that check fails. Reads need no claim.
//
// The facade is process-scoped and owns the run's in-process memos: which
// fence it sent (fence attribution) and how far its promotion statements got
// (stage classification). They are never persisted; a cross-process re-run
// has none and falls back to the durable records plus @@server_uuid.

const (
	// plannedDNSBudget bounds the run's DNS apply (3 attempts).
	plannedDNSBudget   = 10 * time.Second
	plannedDNSAttempts = 3
	// plannedDNSRetryBackoff is the pause before the second attempt; it
	// doubles before the third (500ms, 1s).
	plannedDNSRetryBackoff = 500 * time.Millisecond
)

// promoteMemoStage is how far this process's promotion statements for a
// run got. Each stage is recorded before its statement is sent, so "sent"
// includes a statement whose reply was lost.
type promoteMemoStage int

const (
	promoteMemoNone promoteMemoStage = iota
	promoteMemoStopSent
	promoteMemoResetSent
	promoteMemoSROClearSent
	promoteMemoROClearSent
)

// fenceMemoEntry records that this process sent the run's fence to the
// server with @@server_uuid uuid; an entry exists only once it was sent.
// sentAt is when the last SET super_read_only=ON was sent: a SET is sent
// again only to a source found writable, so the last one is the fence that
// paused writes.
type fenceMemoEntry struct {
	uuid   string
	sentAt time.Time
}

// runnerPlannedTopology implements PlannedFailoverTopology over a
// ManagerRegistry.
type runnerPlannedTopology struct {
	reg   ManagerRegistry
	hooks SimHooks

	mu          sync.Mutex
	fenceMemo   map[string]fenceMemoEntry
	promoteMemo map[string]promoteMemoStage
	// promoteFlushed holds the runs whose promotion this process already
	// sent FLUSH BINARY LOGS for (acknowledged or not), so a promotion
	// retried over several passes rotates the target's binary log once.
	promoteFlushed map[string]bool
	// sourceFlushed is the same for the fenced source's rotation.
	sourceFlushed map[string]bool
	// sourceUnsealedNoted holds the runs for which this process logged
	// that it proved the fence without rotating the source's binary log
	// (noteSourceNotSealed), so the line appears once per run.
	sourceUnsealedNoted map[string]bool
	// sourceLoss and rollbackTargetLoss are the first failed read of a
	// run's loss window inside the facade. sourceLoss is fed by every
	// source observation the facade makes for the run (the drain's kill
	// pass, the lag probe, the pre-write gate), so the gate continues the
	// window the earlier phases opened, as the engine's own window does
	// (§6.2); rollbackTargetLoss is the target at a rollback's
	// precondition. One failed read is no evidence of a lost server; the
	// window decides.
	sourceLoss         map[string]time.Time
	rollbackTargetLoss map[string]time.Time
	// peerAnswers is, per run, the last answer this process read from each
	// site other than the target at or after the pre-write gate: true when
	// it answered read-only (for the source: read-only with nothing past the
	// fenced set), false when it answered writable (or, the source, with
	// transactions past the fenced set). The gate's probes, the confirm's
	// probes and the re-proof's writable findings feed it. The confirmation
	// reads it for a promotable site that does not answer (§7.3): only a
	// site whose last answer was read-only is the documented residual.
	peerAnswers map[string]map[string]bool
	// drains is, per run, the cohort of the Draining phase's drain of the
	// source (KillAppConnections): taken at this process's first drain
	// pass of the run, so a restarted operator takes a new one.
	drains map[string]*plannedDrain
}

// plannedDrain is one run's source drain. mu serializes its passes; the
// facade's mu only guards the map.
type plannedDrain struct {
	mu     sync.Mutex
	source string
	cohort mysql.DrainCohort
}

// NewPlannedFailoverTopology returns the production facade over reg. The
// runner builds one per process; the simulator builds one per simulated
// process.
func NewPlannedFailoverTopology(reg ManagerRegistry) PlannedFailoverTopology {
	return newRunnerPlannedTopology(reg)
}

func newRunnerPlannedTopology(reg ManagerRegistry) *runnerPlannedTopology {
	return &runnerPlannedTopology{
		reg:                 reg,
		fenceMemo:           make(map[string]fenceMemoEntry),
		promoteMemo:         make(map[string]promoteMemoStage),
		promoteFlushed:      make(map[string]bool),
		sourceFlushed:       make(map[string]bool),
		sourceUnsealedNoted: make(map[string]bool),
		sourceLoss:          make(map[string]time.Time),
		rollbackTargetLoss:  make(map[string]time.Time),
		peerAnswers:         make(map[string]map[string]bool),
		drains:              make(map[string]*plannedDrain),
	}
}

var _ PlannedFailoverTopology = (*runnerPlannedTopology)(nil)

func (p *runnerPlannedTopology) leader() context.Context { return p.reg.LeaderContext() }

// manager returns nn's current manager, or errManagerAbsent.
func (p *runnerPlannedTopology) manager(nn types.NamespacedName) (*TopologyManager, error) {
	if tm := p.reg.Snapshot(nn).Current; tm != nil {
		return tm, nil
	}
	return nil, errManagerAbsent
}

func (p *runnerPlannedTopology) fenceMemoFor(runID string) (fenceMemoEntry, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.fenceMemo[runID]
	return e, ok
}

func (p *runnerPlannedTopology) noteFenceSent(runID, uuid string, at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fenceMemo[runID] = fenceMemoEntry{uuid: uuid, sentAt: at}
}

// forgetRun drops every in-process memo of runID. It is called when the
// run's claim is released or becomes a hold: from then on the run sends
// nothing, so nothing reads them, and a long-lived leader must not keep
// one entry per run it ever drove.
func (p *runnerPlannedTopology) forgetRun(runID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.fenceMemo, runID)
	delete(p.promoteMemo, runID)
	delete(p.promoteFlushed, runID)
	delete(p.sourceFlushed, runID)
	delete(p.sourceUnsealedNoted, runID)
	delete(p.sourceLoss, runID)
	delete(p.rollbackTargetLoss, runID)
	delete(p.peerAnswers, runID)
	delete(p.drains, runID)
}

// notePeerAnswer records the answer this process just read from site for
// runID: readOnly is false for a site that answered writable (or a source
// that holds transactions past the fenced set).
func (p *runnerPlannedTopology) notePeerAnswer(runID, site string, readOnly bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	m := p.peerAnswers[runID]
	if m == nil {
		m = make(map[string]bool)
		p.peerAnswers[runID] = m
	}
	m[site] = readOnly
}

// notePeerProbes records every answer in probes (notePeerAnswer); a site
// that did not answer keeps its last answer.
func (p *runnerPlannedTopology) notePeerProbes(runID string, probes []plannedProbe) {
	for _, pr := range probes {
		if pr.err == nil {
			p.notePeerAnswer(runID, pr.name, pr.readOnly)
		}
	}
}

// peerAnswerFor returns the last answer this process read from site for
// runID (notePeerAnswer); known is false when it never read one.
func (p *runnerPlannedTopology) peerAnswerFor(runID, site string) (readOnly, known bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	readOnly, known = p.peerAnswers[runID][site]
	return readOnly, known
}

// lossExpired records a failed read of runID's server in window (the
// first failure starts it) and reports whether plannedFailoverLossWindow
// has passed since, or the hard deadline (zero: none) is due before the
// engine's next poll.
func (p *runnerPlannedTopology) lossExpired(window map[string]time.Time, runID string, now, deadline time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	since, ok := window[runID]
	if !ok {
		since = now
		window[runID] = now
	}
	if !deadline.IsZero() && !now.Add(plannedRequeuePoll).Before(deadline) {
		return true
	}
	return now.Sub(since) >= plannedFailoverLossWindow
}

// noteSourceObserved feeds one source observation of runID into its
// source-loss window.
func (p *runnerPlannedTopology) noteSourceObserved(runID string, reachable bool, now time.Time) {
	if reachable {
		p.lossRecovered(p.sourceLoss, runID)
		return
	}
	p.lossExpired(p.sourceLoss, runID, now, time.Time{})
}

// lossRecovered closes runID's loss window after a successful read.
func (p *runnerPlannedTopology) lossRecovered(window map[string]time.Time, runID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(window, runID)
}

// firstFlush reports whether this process has not yet sent the rotation
// that memo tracks for runID, and records that it now has.
func (p *runnerPlannedTopology) firstFlush(memo map[string]bool, runID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if memo[runID] {
		return false
	}
	memo[runID] = true
	return true
}

// promoteMemoFor returns how far this process's promotion of runID got,
// and whether this process has any promotion memo for it at all.
func (p *runnerPlannedTopology) promoteMemoFor(runID string) (promoteMemoStage, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s, ok := p.promoteMemo[runID]
	return s, ok
}

func (p *runnerPlannedTopology) startPromoteMemo(runID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.promoteMemo[runID]; !ok {
		p.promoteMemo[runID] = promoteMemoNone
	}
}

// notePromoteSent advances runID's memo. A process with no memo for the
// run (a cross-process re-run) keeps none: its memo could not prove what an
// earlier process sent.
func (p *runnerPlannedTopology) notePromoteSent(runID string, s promoteMemoStage) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.promoteMemo[runID]; ok && cur < s {
		p.promoteMemo[runID] = s
	}
}

// memoProvesNoWrite reports whether this process's memo proves the run
// never sent super_read_only=OFF to the target.
func (p *runnerPlannedTopology) memoProvesNoWrite(runID string) bool {
	s, ok := p.promoteMemoFor(runID)
	return ok && s < promoteMemoSROClearSent
}

// ---------- claim ----------

// ClaimPlannedFailover is §3.2: step 0 (the retiring managers, with no
// lock held), then the current manager's claimPlannedFailover.
func (p *runnerPlannedTopology) ClaimPlannedFailover(ctx context.Context, nn types.NamespacedName, req PlannedClaimRequest) (PlannedClaimDecision, error) {
	if l := p.leader(); l != nil && l.Err() != nil {
		return PlannedClaimDecision{}, errLeaderLost
	}
	snap := p.reg.Snapshot(nn)
	if snap.Current == nil {
		return claimDecisionWait(v1beta1.PlannedFailoverWaitManagerAbsent, "no topology manager is registered"), nil
	}
	if d, busy := retiringManagersBusy(snap); busy {
		return d, nil
	}
	return snap.Current.claimPlannedFailover(ctx, req, p.hooks)
}

// retiringManagersBusy is §3.2 step 0, shared by the grant and the
// hydration: a retiring manager still changing the sites, or still
// holding an ordered update, keeps any claim from being published.
func retiringManagersBusy(snap RegistrySnapshot) (PlannedClaimDecision, bool) {
	for _, old := range snap.Retiring {
		if old.changingSites() || old.orderedUpdateClaimed() {
			return claimDecisionWait(v1beta1.PlannedFailoverWaitPredecessorBusy, "a replaced topology manager is still changing the sites"), true
		}
	}
	return PlannedClaimDecision{}, false
}

// EnsureClaim is the engine's hydration (§3.4) for an owns-sites pass: it
// returns Granted when the slot holds the run, waits while another run or
// conflicting work holds the sites, and otherwise hydrates the run's
// claim with needsReprove from fg, the pass's uncached read. A run that is
// not live in fg (marked, another run's, owning no sites), or whose claim
// was released after it recorded its promotion, gets errClaimLost.
//
// For a live run with no current manager it returns Wait{ManagerAbsent},
// after hydrating an empty slot so the next manager is blocked from its
// first poll: the run can send nothing, and the manager-absence deadline
// (§6.3) must keep running rather than restart on a Granted pass.
//
// Hydration on a live manager is published the way a grant is (§3.2 step
// 4): through the follower-mutation gate, so no recovery, drain or source
// convergence admitted earlier is still running on the sites, and under
// tm.mu against the manager-local work a grant also waits for. The
// grant's refusals (unknown or unpromotable target, divergence, the
// active site) are not repeated: the run is past its grant, and its
// re-proof (§4.4) decides those before its next side effect.
func (p *runnerPlannedTopology) EnsureClaim(ctx context.Context, ref PlannedRunRef, fg *v1beta1.MysqlFailoverGroup) (PlannedClaimDecision, error) {
	if l := p.leader(); l != nil && l.Err() != nil {
		return PlannedClaimDecision{}, errLeaderLost
	}
	pf, marked := plannedFailoverRun(fg)
	if pf == nil || marked || pf.RunID != ref.RunID || !plannedFailoverOwnsSites(fg) {
		return PlannedClaimDecision{}, errClaimLost
	}
	snap := p.reg.Snapshot(ref.Group)
	slot, tm := snap.Slot, snap.Current
	now := time.Now()
	if tm != nil {
		now = tm.clock.Now()
	}
	held, ok := slot.snapshot()
	if (!ok || held.runID != ref.RunID) && !PlannedRunNeedsClaim(fg, now) {
		// A recorded promotion released its claim; it is never hydrated
		// back (O-m1). The engine publishes it without a claim.
		return PlannedClaimDecision{}, errClaimLost
	}
	c, hydratable := hydratedRunClaim(pf)
	if tm == nil {
		// No other topology actor exists without a manager. An empty slot
		// is filled now.
		if !ok && hydratable && slot != nil {
			slot.hydrate(c)
		}
		return claimDecisionWait(v1beta1.PlannedFailoverWaitManagerAbsent, "no topology manager is registered"), nil
	}
	if ok {
		switch {
		case held.mode == claimModeHold:
			return claimDecisionReject(v1beta1.PlannedFailoverReasonManualRecoveryPending,
				"automatic failover is held after planned failover run %s", held.runID), nil
		case held.runID != ref.RunID:
			return claimDecisionWait(v1beta1.PlannedFailoverWaitClaimHeld, "planned failover run %s holds the claim", held.runID), nil
		}
		return claimDecisionGranted(&held), nil
	}
	if !hydratable {
		return PlannedClaimDecision{}, errClaimLost
	}
	if d, busy := retiringManagersBusy(snap); busy {
		return d, nil
	}
	if tm.predecessorMutating() {
		return claimDecisionWait(v1beta1.PlannedFailoverWaitPredecessorBusy, "a replaced topology manager is still changing the sites"), nil
	}
	var (
		d              PlannedClaimDecision
		decided, raced bool
	)
	if err := tm.followerMutationGate.tryAdmit(ref.RunID, plannedClaimGateTTL, func() {
		d, decided, raced = tm.hydratePlannedClaim(slot, c, ref.Target)
	}); err != nil {
		return claimDecisionWait(v1beta1.PlannedFailoverWaitRecoveryInFlight, "a recovery or source-convergence step is still running on the sites"), nil
	}
	if raced {
		// Another claim landed between the check above and the lock;
		// decide again against it.
		return p.EnsureClaim(ctx, ref, fg)
	}
	if decided {
		return d, nil
	}
	return claimDecisionGranted(&c), nil
}

// hydratePlannedClaim installs c in slot under tm.mu unless manager-local
// work a grant would also wait for holds the sites (decided, with the
// Wait), or the slot is no longer empty (raced). The caller holds the
// follower-mutation gate.
func (tm *TopologyManager) hydratePlannedClaim(slot *PlannedClaimSlot, c plannedClaim, target string) (d PlannedClaimDecision, decided, raced bool) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	switch {
	case tm.plannedSlot != slot:
		return claimDecisionWait(v1beta1.PlannedFailoverWaitManagerNotReady, "the topology manager is not wired to the group's claim slot"), true, false
	case tm.retired:
		return claimDecisionWait(v1beta1.PlannedFailoverWaitManagerRetiring, "the topology manager is being replaced"), true, false
	case tm.deploymentChanging > 0 || tm.promotionUnobservedLocked():
		return claimDecisionWait(v1beta1.PlannedFailoverWaitPromotionInFlight, "a promotion is in flight or not yet observed"), true, false
	case tm.deploymentUpdateRunning || tm.predecessorUpdateInFlight:
		return claimDecisionWait(v1beta1.PlannedFailoverWaitUpdateInFlight, "an ordered update holds the sites"), true, false
	case tm.topologyFrozen:
		return claimDecisionWait(v1beta1.PlannedFailoverWaitRestoreInFlight, "an in-place restore holds the sites"), true, false
	case tm.bootstrapBlocksCrossSiteLocked():
		return claimDecisionWait(v1beta1.PlannedFailoverWaitBootstrapInFlight, "a bootstrap of a promotable site is running"), true, false
	case slices.Contains(tm.keyringRotationReserved, target):
		return claimDecisionWait(v1beta1.PlannedFailoverWaitKeyringRotation, "a keyring rotation of %q is being admitted", target), true, false
	}
	if !slot.hydrate(c) {
		return PlannedClaimDecision{}, false, true
	}
	tm.crossSiteRetry = true
	return PlannedClaimDecision{}, false, false
}

// ReleasePlannedFailoverClaim releases the claim only when runID holds it,
// and records why (§3.6). It takes slot.mu only, then tm.mu to arm the
// manager's cross-site retry, so the deferred decisions run again.
func (p *runnerPlannedTopology) ReleasePlannedFailoverClaim(nn types.NamespacedName, runID string, why ClaimReleaseReason) bool {
	if why == ReleaseToHold {
		return p.ConvertToHold(nn, runID)
	}
	snap := p.reg.Snapshot(nn)
	if !snap.Slot.releaseBy(runID, why, ClaimReleaseCallerEngine) {
		return false
	}
	p.forgetRun(runID)
	if tm := snap.Current; tm != nil {
		// The run ended: a fence hold it left (operator_fence_hold.go) ends
		// with it. A run that converted to an automation hold keeps it
		// (ReleaseToHold above) until the hold is acknowledged, which
		// releases the claim here. A run whose promotion was recorded left
		// no hold of its own: the promotion took it over
		// (recordPromotionHolds) and keeps the source demoted until a poll
		// observes the target, so the release that follows the record
		// (ReleasePublishing) cannot let a restarted sidecar of the source
		// clear its fence first.
		tm.endOwnerHolds(holdOwnerPlanned+runID, "the planned failover run ended")
		tm.armCrossSiteRetryFor(CrossSiteRetryClaimReleased)
		tm.logger.Info("planned failover: claim released", "runId", runID, "why", string(why))
	}
	return true
}

// ConvertToHold turns runID's claim into an automation hold (why=toHold).
// sites are the hold's ambiguous sites when the caller knows them (logged
// comma-separated, as the engine logs them).
func (p *runnerPlannedTopology) ConvertToHold(nn types.NamespacedName, runID string, sites ...string) bool {
	snap := p.reg.Snapshot(nn)
	if !snap.Slot.toHoldBy(runID, ClaimReleaseCallerEngine) {
		return false
	}
	p.forgetRun(runID)
	if tm := snap.Current; tm != nil {
		// The run is over: a fence it holds stays held, the source demoted,
		// until the automation hold is acknowledged (or the topology
		// settles), not until its next pass.
		tm.leaveOwnerHolds(holdOwnerPlanned + runID)
		tm.logger.Warn("planned failover: automation held pending acknowledgement", "runId", runID, "sites", strings.Join(sites, ","))
	}
	return true
}

// PlannedClaimHeld reports whether nn's slot holds a claim in either mode.
func (p *runnerPlannedTopology) PlannedClaimHeld(nn types.NamespacedName) bool {
	snap := p.reg.Snapshot(nn)
	if snap.Slot.Held() {
		return true
	}
	return snap.Current != nil && snap.Current.plannedClaimHeld()
}

// HeldHoldClaim returns the run of nn's Hold-mode claim ("" for a hold
// rebuilt from a condition that names no run).
func (p *runnerPlannedTopology) HeldHoldClaim(nn types.NamespacedName) (string, bool) {
	held, ok := p.reg.Snapshot(nn).Slot.snapshot()
	if !ok || held.mode != claimModeHold {
		return "", false
	}
	return held.runID, true
}

// HeldRunClaim returns the run of nn's Run-mode claim.
func (p *runnerPlannedTopology) HeldRunClaim(nn types.NamespacedName) (string, bool) {
	held, ok := p.reg.Snapshot(nn).Slot.snapshot()
	if !ok || held.mode != claimModeRun {
		return "", false
	}
	return held.runID, true
}

// ManagerAuthority is the current manager's active site and topology
// generation, as its next snapshot would carry them.
func (p *runnerPlannedTopology) ManagerAuthority(nn types.NamespacedName) (PlannedAuthority, bool) {
	tm := p.reg.Snapshot(nn).Current
	if tm == nil {
		return PlannedAuthority{}, false
	}
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return PlannedAuthority{ActiveSite: tm.effectiveActiveSiteLocked(), DeploymentActiveSite: tm.deploymentActiveSite,
		TopologyGeneration: tm.topologyGeneration, Failover: FailoverRecord{LastFailover: tm.lastFailover,
			LastFailoverTarget: tm.lastFailoverTarget, PromotionGtidExecuted: tm.promotionGtidExecuted,
			Sequence: tm.lastFailoverSequence}}, true
}

// ActiveSite is the current manager's effective active site.
func (p *runnerPlannedTopology) ActiveSite(nn types.NamespacedName) (string, bool) {
	tm := p.reg.Snapshot(nn).Current
	if tm == nil {
		return "", false
	}
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.effectiveActiveSiteLocked(), true
}

// ---------- probes ----------

// plannedProbe is one site's live read_only answer.
type plannedProbe struct {
	name     string
	role     state.SiteRole
	readOnly bool
	err      error
}

// plannedProbeSites reads read_only on every site but skip, concurrently,
// each bounded by withMySQLSafetyTimeout. Site config is immutable after
// construction, so no lock is held.
func (tm *TopologyManager) plannedProbeSites(ctx context.Context, skip ...string) []plannedProbe {
	out := make([]plannedProbe, 0, len(tm.sites))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := range tm.sites {
		site := &tm.sites[i]
		if slices.Contains(skip, site.name) {
			continue
		}
		wg.Add(1)
		go func(site *siteTracker) {
			defer wg.Done()
			var ro bool
			err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
				var err error
				ro, err = tm.probeReleasePeer(probeCtx, site.name, site.mysql)
				return err
			})
			mu.Lock()
			out = append(out, plannedProbe{name: site.name, role: site.role, readOnly: ro, err: err})
			mu.Unlock()
		}(site)
	}
	wg.Wait()
	slices.SortFunc(out, func(a, b plannedProbe) int { return strings.Compare(a.name, b.name) })
	return out
}

// plannedPeerVerdict classifies a probe set by §4.1's site classes.
type plannedPeerVerdict struct {
	writable          []string // any class, positively writable
	unreadable        []string // primary-candidate or dr-only, no answer
	unreadableReaders []string // read-only-role sites, no answer (allowed)
}

func classifyPlannedPeers(probes []plannedProbe) plannedPeerVerdict {
	var v plannedPeerVerdict
	for _, p := range probes {
		switch {
		case p.err == nil && !p.readOnly:
			v.writable = append(v.writable, p.name)
		case p.err != nil && p.role == state.SiteRoleReadOnly:
			v.unreadableReaders = append(v.unreadableReaders, p.name)
		case p.err != nil:
			v.unreadable = append(v.unreadable, p.name)
		}
	}
	return v
}

func (v plannedPeerVerdict) allUnreadable() []string {
	return append(slices.Clone(v.unreadable), v.unreadableReaders...)
}

// plannedEvidence is plannedGrantEvidence's result: a Wait decision, or
// the source's @@server_uuid when the evidence holds.
type plannedEvidence struct {
	wait       *PlannedClaimDecision
	sourceUUID string
}

// plannedGrantEvidence is §4.1 at the grant: the source writable (and its
// @@server_uuid from a pooled snapshot), the target a healthy read-only
// replica of the source, every other primary-candidate and dr-only site
// positively read-only, and no reader writable. It owns nothing.
func (tm *TopologyManager) plannedGrantEvidence(ctx context.Context, source, target string) plannedEvidence {
	wait := func(reason v1beta1.PlannedFailoverWaitReason, format string, args ...any) plannedEvidence {
		d := claimDecisionWait(reason, format, args...)
		return plannedEvidence{wait: &d}
	}
	src, tgt := tm.getSite(source), tm.getSite(target)
	if src == nil || tgt == nil {
		return wait(v1beta1.PlannedFailoverWaitAuthorityUnsettled, "source %q or target %q is not in the topology", source, target)
	}
	var (
		wg      sync.WaitGroup
		srcUUID string
		srcErr  error
		repl    *mysql.ReplicaStatus
		replErr error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		srcErr = withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			r, ok := src.mysql.(gtidSnapshotReader)
			if !ok {
				return mysql.ErrSessionUnsupported
			}
			snap, err := r.ReadGTIDSnapshot(probeCtx)
			srcUUID = snap.ServerUUID
			return err
		})
	}()
	go func() {
		defer wg.Done()
		replErr = withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			var err error
			repl, err = tgt.mysql.ShowReplicaStatus(probeCtx)
			return err
		})
	}()
	probes := tm.plannedProbeSites(ctx)
	wg.Wait()

	for _, pr := range probes {
		switch pr.name {
		case source:
			switch {
			case pr.err != nil:
				return wait(v1beta1.PlannedFailoverWaitPeerUnreadable, "the source %q did not answer: %v", source, pr.err)
			case pr.readOnly:
				return wait(v1beta1.PlannedFailoverWaitAuthorityUnsettled, "the source %q reads read-only", source)
			}
		case target:
			switch {
			case pr.err != nil:
				return wait(v1beta1.PlannedFailoverWaitTargetNotReady, "the target %q did not answer: %v", target, pr.err)
			case !pr.readOnly:
				return wait(v1beta1.PlannedFailoverWaitAuthorityUnsettled, "the target %q reads writable", target)
			}
		default:
			switch {
			case pr.err == nil && !pr.readOnly:
				return wait(v1beta1.PlannedFailoverWaitAuthorityUnsettled, "site %q reads writable beside the source", pr.name)
			case pr.err != nil && pr.role != state.SiteRoleReadOnly:
				return wait(v1beta1.PlannedFailoverWaitPeerUnreadable, "site %q did not answer: %v", pr.name, pr.err)
			}
		}
	}
	switch {
	case srcErr != nil || srcUUID == "":
		return wait(v1beta1.PlannedFailoverWaitPeerUnreadable, "could not read the source's server_uuid: %v", srcErr)
	case replErr != nil:
		return wait(v1beta1.PlannedFailoverWaitTargetNotReady, "could not read the target's replication status: %v", replErr)
	case repl == nil:
		return wait(v1beta1.PlannedFailoverWaitTargetNotReady, "the target %q has no replication channel", target)
	case !repl.IORunning || !repl.SQLRunning:
		return wait(v1beta1.PlannedFailoverWaitTargetNotReady, "the target %q's replication threads are not both running", target)
	case repl.LastSQLError != "":
		return wait(v1beta1.PlannedFailoverWaitTargetNotReady, "the target %q's applier reports an error: %s", target, repl.LastSQLError)
	case canonicalSourceHost(repl.SourceHost) != canonicalSourceHost(src.host):
		return wait(v1beta1.PlannedFailoverWaitTargetNotReady, "the target %q replicates from %q, not the source %q", target, repl.SourceHost, source)
	}
	return plannedEvidence{sourceUUID: srcUUID}
}

// sourceIdentity is the source's live read_only, super_read_only and
// @@server_uuid.
type sourceIdentity struct {
	readOnly, superReadOnly bool
	uuid                    string
	gtid                    string
}

func readSourceIdentity(ctx context.Context, s interface {
	CheckReadOnly(context.Context) (bool, error)
	CheckSuperReadOnly(context.Context) (bool, error)
	ReadGTIDSnapshot(context.Context) (mysql.GTIDSnapshot, error)
}) (sourceIdentity, error) {
	var id sourceIdentity
	err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		if id.readOnly, err = s.CheckReadOnly(probeCtx); err != nil {
			return err
		}
		if id.superReadOnly, err = s.CheckSuperReadOnly(probeCtx); err != nil {
			return err
		}
		snap, err := s.ReadGTIDSnapshot(probeCtx)
		id.uuid, id.gtid = snap.ServerUUID, snap.GtidExecuted
		return err
	})
	return id, err
}

// pooledIdentity adapts a Checker for readSourceIdentity; the optional
// methods fail with ErrSessionUnsupported when the checker lacks them.
type pooledIdentity struct{ c mysql.Checker }

func (p pooledIdentity) CheckReadOnly(ctx context.Context) (bool, error) {
	return p.c.CheckReadOnly(ctx)
}
func (p pooledIdentity) CheckSuperReadOnly(ctx context.Context) (bool, error) {
	if c, ok := p.c.(superReadOnlyChecker); ok {
		return c.CheckSuperReadOnly(ctx)
	}
	return false, mysql.ErrSessionUnsupported
}

// ReadGTIDSnapshot falls back to GetGtidExecuted with an unknown identity
// (ServerUUID "") for a checker without the combined read; an unknown
// identity never matches a recorded @@server_uuid, so attribution then
// fails safe.
func (p pooledIdentity) ReadGTIDSnapshot(ctx context.Context) (mysql.GTIDSnapshot, error) {
	if c, ok := p.c.(gtidSnapshotReader); ok {
		return c.ReadGTIDSnapshot(ctx)
	}
	gtid, err := p.c.GetGtidExecuted(ctx)
	return mysql.GTIDSnapshot{GtidExecuted: gtid}, err
}

// ---------- fence ----------

// Fence is §4.2 plus §4.3 on one pinned source session: re-prove
// authority, check the source is still the intent's server and writable,
// SET super_read_only=ON, read it back, snapshot the fenced set, then run
// the post-fence proof. The fence is not transactional: nothing is undone
// on error; the run's records and the rollback decide.
//
// A source that already reads read-only is never reported "nothing was
// sent" before its super_read_only and @@server_uuid were read and §4.3's
// attribution (this process's memo, or the intent's uuid) applied: the run's
// own fence, set by an earlier attempt whose readback or Draining write was
// lost, goes on to the post-fence proof. A failed identity read is a source
// that did not answer (the loss window), never "nothing was sent".
func (p *runnerPlannedTopology) Fence(ctx context.Context, ref PlannedRunRef, sourceServerUUID string) (FenceProof, error) {
	proof, err := p.fence(ctx, ref, sourceServerUUID)
	if m, ok := p.fenceMemoFor(ref.RunID); ok {
		proof.Sent, proof.SentAt = true, m.sentAt
	}
	return proof, err
}

func (p *runnerPlannedTopology) fence(ctx context.Context, ref PlannedRunRef, sourceServerUUID string) (FenceProof, error) {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return FenceProof{}, err
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return FenceProof{}, err
	}
	src := tm.getSite(ref.Source)
	if src == nil {
		return FenceProof{}, errSiteNotFound
	}
	intent := &v1beta1.PlannedFailoverFenceRecord{State: v1beta1.PlannedFailoverFenceIntended, SourceServerUUID: sourceServerUUID}
	// attributed decides a source found already fenced by §4.3's rule.
	attributed := func(id sourceIdentity) (FenceProof, bool) {
		if !id.readOnly || !id.superReadOnly {
			return FenceProof{}, false
		}
		by := p.fenceAttribution(ref.RunID, intent, id.uuid)
		if by == FenceUnattributed {
			return FenceProof{Kind: FenceNotAttributable, Reason: v1beta1.PlannedFailoverReasonAuthorityChanged, SourceServerUUID: id.uuid}, true
		}
		// The run's fence is in place (a re-run, or a new process): it is
		// held again, as when this process sent it.
		tm.beginOperatorFenceHoldFor(ref.Source, holdOwnerPlanned+ref.RunID)
		p.noteSourceNotSealed(tm, ref, by)
		return p.postFenceProof(ctx, tm, ref, id, by), true
	}
	// A re-run whose fence may already be in place (a lost Draining write,
	// or a new process). The durable intent named sourceServerUUID before
	// this call.
	id, err := readSourceIdentity(ctx, pooledIdentity{src.mysql})
	switch {
	case err != nil && !errors.Is(err, mysql.ErrSessionUnsupported):
		return FenceProof{Kind: FenceSourceUnreachable, Reason: v1beta1.PlannedFailoverReasonSourceLost}, nil
	case err == nil:
		if proof, ok := attributed(id); ok {
			return proof, nil
		}
	}
	// §4.2: the source must still be the unique writable site.
	probes := tm.plannedProbeSites(ctx)
	p.hooks.yield(YieldPeerProbeForSim)
	var srcProbe plannedProbe
	var others []plannedProbe
	for _, pr := range probes {
		if pr.name == ref.Source {
			srcProbe = pr
		} else {
			others = append(others, pr)
		}
	}
	if srcProbe.err != nil {
		return FenceProof{Kind: FenceSourceUnreachable, Reason: v1beta1.PlannedFailoverReasonSourceLost}, nil
	}
	v := classifyPlannedPeers(others)
	switch {
	case srcProbe.readOnly:
		// Read-only since the identity read: decide by attribution before
		// reporting that nothing was sent.
		id, err := readSourceIdentity(ctx, pooledIdentity{src.mysql})
		if err != nil && !errors.Is(err, mysql.ErrSessionUnsupported) {
			return FenceProof{Kind: FenceSourceUnreachable, Reason: v1beta1.PlannedFailoverReasonSourceLost}, nil
		}
		if err == nil {
			if proof, ok := attributed(id); ok {
				return proof, nil
			}
		}
		return FenceProof{Kind: FenceNotSent, Reason: v1beta1.PlannedFailoverReasonAuthorityChanged, SourceServerUUID: id.uuid}, nil
	case len(v.writable) > 0:
		return FenceProof{Kind: FenceNotSent, Reason: v1beta1.PlannedFailoverReasonAuthorityChanged, SourceWritable: true}, nil
	case len(v.unreadable) > 0:
		// Strict evidence: an unreadable primary-candidate or dr-only
		// peer may be a writable site the operator cannot see. Nothing
		// is sent; the engine retries until fenceDeadline.
		return FenceProof{Kind: FenceRetry, Reason: v1beta1.PlannedFailoverReasonPeerUnreadable, UnreadablePeers: v.unreadable}, nil
	}

	sess, err := src.mysql.PinSession(ctx)
	if err != nil {
		return FenceProof{Kind: FenceSourceUnreachable, Reason: v1beta1.PlannedFailoverReasonSourceLost}, nil
	}
	defer func() { _ = sess.Close() }()
	id, err = readSourceIdentity(ctx, sess)
	if err != nil {
		return FenceProof{Kind: FenceSourceUnreachable, Reason: v1beta1.PlannedFailoverReasonSourceLost}, nil
	}
	switch {
	case id.uuid != sourceServerUUID:
		// The source was replaced since the grant; it is untouched.
		return FenceProof{Kind: FenceNotSent, Reason: v1beta1.PlannedFailoverReasonAuthorityChanged,
			SourceWritable: !id.readOnly, SourceServerUUID: id.uuid}, nil
	case id.readOnly:
		if proof, ok := attributed(id); ok {
			return proof, nil
		}
		return FenceProof{Kind: FenceNotSent, Reason: v1beta1.PlannedFailoverReasonAuthorityChanged, SourceServerUUID: id.uuid}, nil
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return FenceProof{}, err
	}
	// A new leader can inherit the intent before the old leader sent the
	// fence. Wait while the source is writable, as for a new claim.
	if tm.clock.Now().Before(tm.safetyNetClearFloor()) {
		return FenceProof{Kind: FenceRetry, SourceWritable: true, SourceServerUUID: id.uuid}, nil
	}
	p.hooks.stmt(true, ref.Source, "super_read_only=ON")
	// Recorded before the statement: a SET whose reply is lost may still
	// have fenced the source.
	p.noteFenceSent(ref.RunID, id.uuid, tm.clock.Now())
	setErr := withMySQLSafetyTimeout(ctx, func(c context.Context) error { return sess.SetSuperReadOnly(c, true) })
	p.hooks.stmt(false, ref.Source, "super_read_only=ON")
	if setErr != nil {
		return FenceProof{Kind: FenceRetry, Reason: v1beta1.PlannedFailoverReasonFenceFailed, SourceServerUUID: id.uuid}, nil
	}
	after, err := readSourceIdentity(ctx, sess)
	if err != nil || !after.superReadOnly || after.uuid != id.uuid {
		return FenceProof{Kind: FenceRetry, Reason: v1beta1.PlannedFailoverReasonFenceFailed, SourceServerUUID: id.uuid}, nil
	}
	// From here the run holds its fence on the source: every answer demotes
	// the source until the promotion is recorded or the run ends
	// (operator_fence_hold.go). Not before the fence stands: told it is
	// demoted, the source's sidecar must fence within its fence budget or
	// kill mysqld.
	tm.beginOperatorFenceHoldFor(ref.Source, holdOwnerPlanned+ref.RunID)
	p.sealFencedSource(ctx, tm, ref, src)
	return p.postFenceProof(ctx, tm, ref, after, FenceByMemo), nil
}

// sealFencedSource rotates the fenced source's binary log, best effort
// (FailoverController.rotateBinlog): the source is read-only and its
// executed set is final, so the file the rotation closes holds the last
// transactions it took as the primary, and its sidecar can archive that
// file although the site no longer is one. Without it the tail stays in
// the active file until some later rotation, which an early reclone of the
// site would never see.
//
// It runs at most once per run and process, on a connection of its own,
// and only while the run still holds the claim. Its outcome changes
// nothing: the run continues the same whether the rotation was
// acknowledged, failed or was abandoned at its bound.
//
// Only the pass that sent the fence and read it back gets here, so some
// runs never rotate their source:
//
//   - the fence statement applied but its reply or its read-back was lost
//     (FenceRetry): the next pass proves the fence by this process's memo
//     and sends nothing;
//   - the operator restarted between the fence and its Draining record: the
//     new process proves the fence by the durable intent and the server's
//     @@server_uuid. Whether the dead process rotated the source first is
//     not known to it;
//   - the run lost its claim while the fence was in flight (the check
//     below): the run sends nothing more, and its fence is the topology
//     manager's to heal.
//
// The first two log noteSourceNotSealed's line. In every case the tail
// stays in the source's active file until its next rotation: a natural one,
// the pre-reclone rotation (recloneArchiveTailSettled), or the promotion
// rotation if the site becomes the primary again.
//
// The claim check and the statement are not atomic: leadership can be
// lost, or the claim released by another goroutine of this process, between
// the two. The rotation then reaches a read-only source the run no longer
// owns, which is one more binary log file there and nothing else.
//
// The once-per-run memo matters when the fence is sent twice in one
// process: an external writer cleared the run's fence between two passes
// (ProveFence reports the source writable and the engine fences it again
// through Fence). The second fence is not followed by a second rotation,
// so a run whose fence is fought over cannot add a file, and up to
// BinlogRotationTimeout of write pause, per pass. The transactions the
// source took between the two fences then stay in its active file, as in
// the cases above.
func (p *runnerPlannedTopology) sealFencedSource(ctx context.Context, tm *TopologyManager, ref PlannedRunRef, src *siteTracker) {
	if tm.requireRunClaim(p.leader(), ref, false) != nil {
		return
	}
	if !p.firstFlush(p.sourceFlushed, ref.RunID) {
		return
	}
	p.hooks.stmt(true, ref.Source, "FLUSH BINARY LOGS")
	tm.failover.rotateBinlog(ctx, src.mysql, ref.Source, outgoingPrimaryRotation, "runId", ref.RunID)
	p.hooks.stmt(false, ref.Source, "FLUSH BINARY LOGS")
}

// The reasons of noteSourceNotSealed's log line (in the log schema).
const (
	// sourceNotSealedFenceReplyLost: this process sent the fence, did not
	// read it back in that pass, and proved it on a later one.
	sourceNotSealedFenceReplyLost = "fenceReplyLost"
	// sourceNotSealedEarlierProcess: an earlier operator process sent the
	// fence; this one proved it from the durable intent.
	sourceNotSealedEarlierProcess = "fenceSentByEarlierProcess"
)

// noteSourceNotSealed logs, once per run and process, that this process
// proved the run's fence by attribution (by) without having rotated the
// source's binary log: sealFencedSource runs only in the pass that sends
// the fence and reads it back. Nothing is sent here. A rotation costs
// write-pause time, the pass that proves a fence by attribution did not
// see the source become read-only, and the tail is sealed by the source's
// next rotation anyway; the line is what tells an operator that the
// outgoing primary's last binary log is not sealed yet.
func (p *runnerPlannedTopology) noteSourceNotSealed(tm *TopologyManager, ref PlannedRunRef, by FenceAttribution) {
	p.mu.Lock()
	if p.sourceFlushed[ref.RunID] || p.sourceUnsealedNoted[ref.RunID] {
		p.mu.Unlock()
		return
	}
	p.sourceUnsealedNoted[ref.RunID] = true
	p.mu.Unlock()
	reason := sourceNotSealedEarlierProcess
	if by == FenceByMemo {
		reason = sourceNotSealedFenceReplyLost
	}
	tm.logger.Info("planned failover: fenced source binlog not rotated", "runId", ref.RunID, "site", ref.Source, "reason", reason)
}

// postFenceProof re-runs the probe set after the fence (§4.3): a writable
// peer of any class is FenceForeignWritable; an unreadable promotable peer
// is recorded and enforced at the pre-write gate.
func (p *runnerPlannedTopology) postFenceProof(ctx context.Context, tm *TopologyManager, ref PlannedRunRef, id sourceIdentity, by FenceAttribution) FenceProof {
	v := classifyPlannedPeers(tm.plannedProbeSites(ctx, ref.Source))
	proof := FenceProof{Kind: FenceApplied, SourceServerUUID: id.uuid, GtidSet: id.gtid, Attribution: by, UnreadablePeers: v.allUnreadable()}
	if len(v.writable) > 0 {
		proof.Kind = FenceForeignWritable
		proof.Reason = v1beta1.PlannedFailoverReasonForeignWritable
	}
	return proof
}

// ProveFence re-proves a fence whose intent is durable but whose result
// is not (§4.3 attribution on a re-run), or re-checks one after a gap.
// super_read_only=ON is the run's only if this process's memo says it sent
// the fence to this server, or (cross process) the intent is durable and
// the server's @@server_uuid is the intent's. A writable source returns
// FenceRetry with SourceWritable: the engine fences it again through Fence,
// which re-proves authority first.
func (p *runnerPlannedTopology) ProveFence(ctx context.Context, ref PlannedRunRef, fence v1beta1.PlannedFailoverFenceRecord) (FenceProof, error) {
	proof, err := p.proveFence(ctx, ref, fence)
	if m, ok := p.fenceMemoFor(ref.RunID); ok {
		proof.Sent, proof.SentAt = true, m.sentAt
	}
	return proof, err
}

func (p *runnerPlannedTopology) proveFence(ctx context.Context, ref PlannedRunRef, fence v1beta1.PlannedFailoverFenceRecord) (FenceProof, error) {
	if l := p.leader(); l != nil && l.Err() != nil {
		return FenceProof{}, errLeaderLost
	}
	tm, err := p.manager(ref.Group)
	if err != nil {
		return FenceProof{}, err
	}
	src := tm.getSite(ref.Source)
	if src == nil {
		return FenceProof{}, errSiteNotFound
	}
	id, err := readSourceIdentity(ctx, pooledIdentity{src.mysql})
	if err != nil {
		return FenceProof{Kind: FenceSourceUnreachable, Reason: v1beta1.PlannedFailoverReasonSourceLost}, nil
	}
	switch {
	case !id.readOnly:
		return FenceProof{Kind: FenceRetry, SourceWritable: true, SourceServerUUID: id.uuid}, nil
	case !id.superReadOnly:
		// mysqld's boot state: neither writable nor fenced by the run.
		return FenceProof{Kind: FenceNotSent, Reason: v1beta1.PlannedFailoverReasonSourceUnfenced, SourceServerUUID: id.uuid}, nil
	}
	by := p.fenceAttribution(ref.RunID, &fence, id.uuid)
	if by == FenceUnattributed {
		return FenceProof{Kind: FenceNotAttributable, Reason: v1beta1.PlannedFailoverReasonAuthorityChanged, SourceServerUUID: id.uuid}, nil
	}
	if fence.State == v1beta1.PlannedFailoverFenceIntended {
		// The fence's result is not recorded yet: this proof is the one
		// that establishes it, in place of the pass that would have
		// rotated the source. A later re-check of a recorded fence is not.
		p.noteSourceNotSealed(tm, ref, by)
	}
	return p.postFenceProof(ctx, tm, ref, id, by), nil
}

// fenceAttribution is §4.3's rule: the memo for this server, or a durable
// intent naming this server's @@server_uuid.
func (p *runnerPlannedTopology) fenceAttribution(runID string, fence *v1beta1.PlannedFailoverFenceRecord, liveUUID string) FenceAttribution {
	if m, ok := p.fenceMemoFor(runID); ok && m.uuid == liveUUID {
		return FenceByMemo
	}
	if fence != nil && fence.SourceServerUUID != "" && fence.SourceServerUUID == liveUUID {
		return FenceByIntentAndUUID
	}
	return FenceUnattributed
}

// appConnectionCounter is the optional count of the sessions a kill pass
// targets that are still connected (mysql.checker implements it). Only the
// drain of a Checker without mysql.AppSessionDrainer uses it.
type appConnectionCounter interface {
	CountAppConnections(ctx context.Context) (int, error)
}

// drainFor returns runID's source drain, taking a new cohort when the run
// has none in this process or names another source.
func (p *runnerPlannedTopology) drainFor(runID, source string) *plannedDrain {
	p.mu.Lock()
	defer p.mu.Unlock()
	d := p.drains[runID]
	if d == nil || d.source != source {
		d = &plannedDrain{source: source}
		p.drains[runID] = d
	}
	return d
}

// KillAppConnections drains the fenced source's application sessions and
// returns how many are still connected (the drain record's
// remainingConnections). It runs one pass of the cohort drain
// (mysql.DrainAppSessions) on a pinned connection: the cohort is the
// application sessions the run's first pass found, and remaining counts the
// cohort sessions still connected, those this pass killed included (KILL is
// asynchronous), so it is 0 only once every one of them is gone. Sessions
// that connected after the first pass, Bloodraven's own (program_name
// bloodraven-operator or bloodraven-sidecar) and server threads are never
// counted: they cannot write past the fence, and counting them held the
// write pause for the whole drainTimeout (#392). A server that restarted
// under the run has ended every cohort session: remaining is 0.
//
// An error means the pass could not tell (no pin, no identity, no list, a
// broken connection): the engine records the remaining count as unknown,
// never 0.
//
// A Checker whose pinned session is not a mysql.AppSessionDrainer (test
// doubles) gets the drain this had before the cohort: kill every session,
// then count the ones still connected.
func (p *runnerPlannedTopology) KillAppConnections(ctx context.Context, ref PlannedRunRef) (int32, error) {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return 0, err
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return 0, err
	}
	src := tm.getSite(ref.Source)
	if src == nil {
		return 0, errSiteNotFound
	}
	p.hooks.stmt(true, ref.Source, "KILL")
	remaining, drained, err := p.drainSourcePass(ctx, ref, src.mysql)
	if !drained {
		remaining, err = legacyKillAppConnections(ctx, tm, src)
	}
	p.hooks.stmt(false, ref.Source, "KILL")
	p.noteSourceObserved(ref.RunID, err == nil, tm.clock.Now())
	return remaining, err
}

// drainSourcePass runs one cohort drain pass on the source. drained is
// false when the source's pinned session has no drainer; nothing was sent
// then, and the caller uses the legacy drain.
func (p *runnerPlannedTopology) drainSourcePass(ctx context.Context, ref PlannedRunRef, c mysql.Checker) (remaining int32, drained bool, err error) {
	d := p.drainFor(ref.RunID, ref.Source)
	d.mu.Lock()
	defer d.mu.Unlock()
	err = withMySQLSafetyTimeout(ctx, func(passCtx context.Context) error {
		sess, perr := c.PinSession(passCtx)
		if perr != nil {
			drained = true
			return perr
		}
		defer func() { _ = sess.Close() }()
		drainer, ok := sess.(mysql.AppSessionDrainer)
		if !ok {
			return nil
		}
		drained = true
		pass, derr := drainer.DrainAppSessions(passCtx, &d.cohort)
		if derr != nil {
			return derr
		}
		remaining = int32(pass.Remaining)
		if pass.Complete {
			remaining = 0
		}
		return nil
	})
	return remaining, drained, err
}

// legacyKillAppConnections is the drain for a source Checker without a
// cohort drainer: one kill pass, then the count of the sessions still
// connected (the killed count when the Checker cannot count).
func legacyKillAppConnections(ctx context.Context, tm *TopologyManager, src *siteTracker) (int32, error) {
	killed, err := tm.KillSiteAppConnections(ctx, src.name)
	if err != nil {
		return int32(killed), err
	}
	c, ok := src.mysql.(appConnectionCounter)
	if !ok {
		return int32(killed), nil
	}
	remaining := killed
	if cerr := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		n, err := c.CountAppConnections(probeCtx)
		if err == nil {
			remaining = n
		}
		return err
	}); cerr != nil {
		// The kill pass answered; only the count did not. The killed count
		// stands in (zero only for a pass that found nobody).
		remaining = killed
	}
	return int32(remaining), nil
}

// ProbeLag observes the target catching up with the fenced set F, and
// whether the source and target answer (for the loss windows).
func (p *runnerPlannedTopology) ProbeLag(ctx context.Context, ref PlannedRunRef, fenced string) (LagProbe, error) {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return LagProbe{}, err
	}
	want, err := mysql.ParseGTIDSet(fenced)
	if err != nil {
		return LagProbe{}, fmt.Errorf("parse fenced GTID set: %w", err)
	}
	src, tgt := tm.getSite(ref.Source), tm.getSite(ref.Target)
	if src == nil || tgt == nil {
		return LagProbe{}, errSiteNotFound
	}
	var out LagProbe
	out.SourceReachable = withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		_, err := src.mysql.CheckReadOnly(c)
		return err
	}) == nil
	p.noteSourceObserved(ref.RunID, out.SourceReachable, tm.clock.Now())
	// An unreadable or unparseable target set both count toward the
	// target-loss window: neither can prove the target holds F.
	_, have, err := readGTIDSetRaw(ctx, tgt.mysql)
	if err != nil {
		return out, nil
	}
	out.TargetReachable = true
	out.CaughtUp = have.Contains(want)
	out.Divergent = !have.Subtract(want).IsEmpty()
	return out, nil
}

// ReadTargetServerUUID reads the target's @@server_uuid on a pinned
// session, for the Promoting intent. Calling it marks the start of this
// process's promotion memo for the run: from here on the memo can prove
// which promotion statements this process did not send.
func (p *runnerPlannedTopology) ReadTargetServerUUID(ctx context.Context, ref PlannedRunRef) (string, error) {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return "", err
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return "", err
	}
	tgt := tm.getSite(ref.Target)
	if tgt == nil {
		return "", errSiteNotFound
	}
	sess, err := tgt.mysql.PinSession(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = sess.Close() }()
	var snap mysql.GTIDSnapshot
	if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		snap, err = sess.ReadGTIDSnapshot(c)
		return err
	}); err != nil {
		return "", err
	}
	if snap.ServerUUID == "" {
		return "", fmt.Errorf("target %q reported an empty server_uuid", ref.Target)
	}
	p.startPromoteMemo(ref.RunID)
	return snap.ServerUUID, nil
}

// RecordPlannedPromotion records the confirmed promotion into the
// topology manager (recordFailover) while the claim is held, once per
// run, and leaves it on the claim for a replacement manager of this
// process. It returns the number the run's record was given.
func (p *runnerPlannedTopology) RecordPlannedPromotion(ctx context.Context, ref PlannedRunRef, confirmedAt time.Time, watermark string) (int64, error) {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return 0, err
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return 0, err
	}
	return tm.recordPlannedPromotion(ctx, ref, confirmedAt, watermark)
}

func (tm *TopologyManager) recordPlannedPromotion(ctx context.Context, ref PlannedRunRef, confirmedAt time.Time, watermark string) (int64, error) {
	tm.mu.Lock()
	done := tm.lastPlannedRunRecorded == ref.RunID
	tm.lastPlannedRunRecorded = ref.RunID
	seq := tm.lastPlannedRunSequence
	slot := tm.plannedSlot
	tm.mu.Unlock()
	if !done {
		slot.update(ref.RunID, func(c *plannedClaim) { c.promotion = &recordedPromotion{confirmedAt: confirmedAt} })
		// The run fenced its source before it promoted: the first poll
		// after the promotion takes a source it cannot read as read-only,
		// as after a maintenance handoff. With the target no longer
		// debounced (promotionAwaitingPoll), a stale Writable source would
		// otherwise read as a split brain for FailureThreshold polls.
		var err error
		seq, err = tm.recordPromotionBy(ctx, confirmedAt, confirmedAt, ref.Target, watermark, ref.Source, "")
		if err != nil {
			tm.mu.Lock()
			tm.lastPlannedRunRecorded = ""
			tm.mu.Unlock()
			slot.update(ref.RunID, func(c *plannedClaim) { c.promotion = nil })
			return 0, err
		}
		tm.mu.Lock()
		tm.lastPlannedRunSequence = seq
		tm.mu.Unlock()
	}
	slot.update(ref.RunID, func(c *plannedClaim) { c.promotion = &recordedPromotion{confirmedAt: confirmedAt, sequence: seq} })
	return seq, nil
}

// ApplyDNS points DNS at the confirmed target while the claim is held.
func (p *runnerPlannedTopology) ApplyDNS(ctx context.Context, ref PlannedRunRef) (v1beta1.PlannedFailoverDNSState, error) {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return "", err
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return "", err
	}
	tgt := tm.getSite(ref.Target)
	if tgt == nil {
		return "", errSiteNotFound
	}
	if tm.dns == nil || tgt.lbIP == "" {
		return v1beta1.PlannedFailoverDNSSkipped, nil
	}
	dnsCtx, cancel := context.WithTimeout(ctx, plannedDNSBudget)
	defer cancel()
	var last error
	backoff := plannedDNSRetryBackoff
	if p.hooks.Yield != nil {
		// A simulation drives a fake clock and never waits on the wall
		// clock.
		backoff = 0
	}
	for i := 0; i < plannedDNSAttempts; i++ {
		if i > 0 {
			// Back off between attempts so a fast-failing provider outage
			// does not use all three at once, and re-check the claim: DNS
			// is never written for a run that no longer holds it.
			t := time.NewTimer(backoff << (i - 1))
			select {
			case <-dnsCtx.Done():
				t.Stop()
			case <-t.C:
			}
			if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
				return v1beta1.PlannedFailoverDNSFailed, err
			}
		}
		if dnsCtx.Err() != nil {
			break
		}
		if last = tm.applyDNS(dnsCtx, ref.Target, tgt.lbIP); last == nil {
			return v1beta1.PlannedFailoverDNSApplied, nil
		}
	}
	if last == nil {
		// The budget (or the pass) ran out before an attempt finished.
		last = fmt.Errorf("planned failover: DNS update for %q not attempted: %w", ref.Target, context.Cause(dnsCtx))
	}
	return v1beta1.PlannedFailoverDNSFailed, last
}

// NameUnconfirmedTarget names a target that may have taken writes but
// could not be confirmed as lastFailoverTarget in the manager's memory only
// (OPEN-1): no lastFailover and no promotedSite, so emergency failover to
// the fenced source is not cooldown-blocked. The name reaches
// status.lastFailover.target through the next snapshot write.
func (p *runnerPlannedTopology) NameUnconfirmedTarget(ref PlannedRunRef) error {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return err
	}
	if err := tm.requireRunClaim(p.leader(), ref, true); err != nil {
		return err
	}
	tm.namePlannedTargetUnconfirmed(ref.Target)
	return nil
}

func (tm *TopologyManager) namePlannedTargetUnconfirmed(target string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.lastFailoverTarget != target {
		// The record keeps its time, watermark and number and names another
		// site: beside the durable copies it is a tie by design, not
		// another process's record (renumberAboveForeignFailover).
		tm.lastFailoverNameOnly = true
	}
	tm.lastFailoverTarget = target
	tm.statusWriteFailed = true
	// The retry replays statusRetrySnapshot, which refreshes the failover
	// record only after a topology-generation bump; a name-only target (no
	// generation bump when read_only=OFF was never sent) must reach
	// status.lastFailover.target all the same.
	if tm.statusRetrySnapshot != nil {
		snap := *tm.statusRetrySnapshot
		snap.LastFailoverTarget = target
		tm.statusRetrySnapshot = &snap
	}
}

// errPlannedNamingSuperseded is NameFencedSource's refusal to name a source
// over a primary the operator observed after the run started
// (plannedNamingSupersededLocked).
var errPlannedNamingSuperseded = errors.New("planned failover: the operator observed another primary since the run started; the source is not named")

// NameFencedSource names the run's own fenced source for the topology
// manager's re-assert (§6.5) before the claim is released, bound to
// sourceServerUUID, the server the run's fence intent names: the re-assert
// lifts a fence only from that server (plannedFencedSource). Nothing is
// read here, so a run that ends without reaching its source can name it.
func (p *runnerPlannedTopology) NameFencedSource(ref PlannedRunRef, sourceServerUUID, fenceGtid string) error {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return err
	}
	if err := tm.requireRunClaim(p.leader(), ref, true); err != nil {
		return err
	}
	tm.mu.Lock()
	if tm.plannedNamingSupersededLocked(ref.RunID, ref.Source, ref.Target, ref.Start) {
		tm.mu.Unlock()
		return errPlannedNamingSuperseded
	}
	named := tm.nameFencedSourceLocked(ref.RunID, ref.Source, sourceServerUUID, fenceGtid)
	tm.mu.Unlock()
	if !named {
		return errors.New("planned failover: the run's fence intent names no server; the source is not named")
	}
	return nil
}

// CheckRunClaim is requireRunClaim for a side effect outside the facade.
func (p *runnerPlannedTopology) CheckRunClaim(ref PlannedRunRef) error {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return err
	}
	return tm.requireRunClaim(p.leader(), ref, false)
}

// ---------- re-proof (§4.4) ----------

// ownFailoverRecord reports whether the durable record rec is the run's
// own (recordFailover flushed it before the Publishing write landed):
// the run's target, not before promotion.intendedAt, carrying the fenced
// set F as its watermark. The watermark is the one of the record
// EffectiveFailoverRecord selected (§4.4 check 1), so a stale out-of-band
// copy of an earlier failover never decides for a newer status record;
// only when the selected copy carries none is the other copy used, and
// only if it describes the same event.
func ownFailoverRecord(fg *v1beta1.MysqlFailoverGroup, rec FailoverRecord, pf *v1beta1.PlannedFailoverStatus) bool {
	if !recordNamesRunPromotion(rec, pf) {
		return false
	}
	return recordCarriesWatermark(fg, rec, *pf.Fence.GtidSet) == watermarkSame
}

// watermarkMatch is how a durable record's watermark compares with a set.
type watermarkMatch int

const (
	watermarkNone  watermarkMatch = iota // the record carries no watermark
	watermarkSame                        // it carries the set
	watermarkOther                       // it carries another set
)

// recordCarriesWatermark compares the watermark of the selected record rec
// with want. A watermark a copy carries inline is compared by value
// (recordWatermark). One the out-of-band record names by reference
// (PromotionGtidExecutedRefAnnotation, a set too large for the annotation)
// is compared by the reference's length and SHA-256 against want's text:
// the run records its fenced set verbatim, so its own record names exactly
// that text, and no read of the watermark ConfigMap is needed.
//
// A matching reference identifies the record (whose it is, and a mismatch
// to report); it is not evidence that the watermark is durable. The
// reference is written also when no object holds the set (a ConfigMap of
// that name that is not the group's, a set the ConfigMap cannot hold), and
// the object can be deleted after it was written. What ends a run on the
// strength of a durable watermark asks runRecordDurable, with the payload
// read.
func recordCarriesWatermark(fg *v1beta1.MysqlFailoverGroup, rec FailoverRecord, want string) watermarkMatch {
	if w := recordWatermark(fg, rec); w != "" {
		if sameGTIDText(w, want) {
			return watermarkSame
		}
		return watermarkOther
	}
	ref, ok, err := failoverWatermarkRefFromAnnotations(fg.GetAnnotations())
	if err != nil || !ok || ref.Binding != failoverWatermarkBinding(rec.LastFailover, rec.LastFailoverTarget) {
		return watermarkNone
	}
	if ref == newFailoverWatermarkRef(FailoverRecord{LastFailover: rec.LastFailover, LastFailoverTarget: rec.LastFailoverTarget,
		PromotionGtidExecuted: want}) {
		return watermarkSame
	}
	return watermarkOther
}

// recordNamesRunPromotion reports whether rec could be the run's own
// failover record by time and target alone: the run's target, not before
// its promotion intent. Its watermark decides whether it is.
func recordNamesRunPromotion(rec FailoverRecord, pf *v1beta1.PlannedFailoverStatus) bool {
	if pf.Promotion == nil || pf.Fence == nil || pf.Fence.GtidSet == nil || rec.LastFailoverTarget != pf.TargetSite {
		return false
	}
	return !rec.LastFailover.Before(pf.Promotion.IntentTime.UTC().Truncate(time.Second))
}

// recordWatermark is the watermark of the selected record rec: its own, or,
// when the selected copy carries none (a set the annotations name by
// reference, or a status write that tied with the annotation but predates
// its watermark), the other copy's if that copy is the same event. "" also
// for a watermark only a reference names: see recordCarriesWatermark.
func recordWatermark(fg *v1beta1.MysqlFailoverGroup, rec FailoverRecord) string {
	if rec.PromotionGtidExecuted != "" {
		return rec.PromotionGtidExecuted
	}
	if st := FailoverRecordFromStatus(fg); st.sameEvent(rec) && st.PromotionGtidExecuted != "" {
		return st.PromotionGtidExecuted
	}
	if oob, err := FailoverRecordFromAnnotations(fg.GetAnnotations()); err == nil && oob.sameEvent(rec) {
		return oob.PromotionGtidExecuted
	}
	return ""
}

// plannedRecordWatermarkMismatch reports whether fg's durable failover
// record names the run's promotion (recordNamesRunPromotion) but carries a
// watermark other than the run's fenced set: ownFailoverRecord then refuses
// it as another writer's. A record without a watermark is not a mismatch.
// recordedAt is the confirmation time this process recorded the run's
// promotion with, or zero: a record later than it is a later failover, not
// the run's event, whatever its target.
func plannedRecordWatermarkMismatch(fg *v1beta1.MysqlFailoverGroup, pf *v1beta1.PlannedFailoverStatus, recordedAt, now time.Time) bool {
	if fg == nil || pf == nil {
		return false
	}
	rec, _, err := EffectiveFailoverRecord(fg, now)
	if (err != nil && rec.IsZero()) || !recordNamesRunPromotion(rec, pf) {
		return false
	}
	if !recordedAt.IsZero() && rec.LastFailover.UTC().Truncate(time.Second).After(recordedAt.UTC().Truncate(time.Second)) {
		return false
	}
	return recordCarriesWatermark(fg, rec, *pf.Fence.GtidSet) == watermarkOther
}

// runRecordDurable reports whether the run's own failover record
// {confirmedAt, target, F} is the durable record of fg, watermark
// included: the selected record is the same event, and a copy of that
// event holds F itself. fg must be an uncached read, and a watermark its
// annotations name by reference must have been read from its ConfigMap and
// placed in fg (failoverWatermarkStore.Resolve, also uncached) by the
// caller: a reference alone, however well its digest matches F, is not
// counted (recordCarriesWatermark), so the answer is evidence that a
// restart finds the watermark: in status beside the same event, inline in
// the annotations, or in the ConfigMap as it was just read.
func runRecordDurable(fg *v1beta1.MysqlFailoverGroup, pf *v1beta1.PlannedFailoverStatus, confirmedAt time.Time, now time.Time) bool {
	if fg == nil || pf == nil || confirmedAt.IsZero() {
		return false
	}
	rec, _, err := EffectiveFailoverRecord(fg, now)
	if err != nil && rec.IsZero() {
		return false
	}
	want := FailoverRecord{LastFailover: confirmedAt.UTC().Truncate(time.Second), LastFailoverTarget: pf.TargetSite}
	if !rec.sameEvent(want) || !recordNamesRunPromotion(rec, pf) {
		return false
	}
	w := recordWatermark(fg, rec)
	return w != "" && sameGTIDText(w, *pf.Fence.GtidSet)
}

// sameGTIDText compares two GTID sets by value, falling back to the text.
func sameGTIDText(a, b string) bool {
	x, errA := mysql.ParseGTIDSet(a)
	y, errB := mysql.ParseGTIDSet(b)
	if errA != nil || errB != nil {
		return strings.TrimSpace(a) == strings.TrimSpace(b)
	}
	return x.Contains(y) && y.Contains(x)
}

// phaseAfterFencing reports whether the run's fence must be in place.
func phaseAfterFencing(phase v1beta1.PlannedFailoverPhase) bool {
	switch phase {
	case v1beta1.PlannedFailoverPhaseDraining, v1beta1.PlannedFailoverPhaseWaitingForLag,
		v1beta1.PlannedFailoverPhaseWaitingForDragonflySync, v1beta1.PlannedFailoverPhasePromotingDragonfly,
		v1beta1.PlannedFailoverPhasePromoting:
		return true
	}
	return false
}

// Reprove is the first mutating call after hydration (§4.4). It clears
// needsReprove when the record is unchanged (or is the run's own), the
// run's fence is intact and the probe set passes, and maps a failure by
// phase. A HandOff result also clears needsReprove: the engine then calls
// Promote, whose pre-write gate and confirm apply the §7.2/§7.3 mappings,
// so a lack of evidence never holds.
func (p *runnerPlannedTopology) Reprove(ctx context.Context, ref PlannedRunRef, fg *v1beta1.MysqlFailoverGroup) (ReproveResult, error) {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return ReproveResult{}, err
	}
	if err := tm.requireRunClaim(p.leader(), ref, true); err != nil {
		return ReproveResult{}, err
	}
	pf, marked := plannedFailoverRun(fg)
	if pf == nil || marked || pf.RunID != ref.RunID {
		return ReproveResult{}, errClaimLost
	}
	src, tgt := tm.getSite(ref.Source), tm.getSite(ref.Target)
	if src == nil || tgt == nil {
		// An endpoint was removed from the spec during the run: nothing
		// can be re-proven, and the engine ends the run (G-M5).
		return ReproveResult{}, errSiteNotFound
	}
	clear := func() { tm.plannedSlot.update(ref.RunID, func(c *plannedClaim) { c.needsReprove = false }) }

	if pf.Phase == v1beta1.PlannedFailoverPhaseRollingBack {
		// Each rollback step is decided live under §9's stricter
		// preconditions (no writable peer of any class, an attributable
		// fence).
		clear()
		return ReproveResult{OK: true}, nil
	}
	F, ferr := plannedFenceGTIDSet(pf)

	// Check 1: the durable record is the baseline, or the run's own.
	var failed *v1beta1.PlannedFailoverReason
	recordChanged := false
	if !plannedRecordUnchanged(fg, pf, tm.clock.Now()) {
		failed, recordChanged = reasonPtr(v1beta1.PlannedFailoverReasonAuthorityChanged), true
	}
	// Check 2: the run's fence is intact, and the source's history has not
	// moved past F under it (someone lifted the fence, wrote, and fenced
	// again: same server, same super_read_only, more transactions).
	lackOfEvidence, sourceWrote := false, false
	var warnings []v1beta1.PlannedFailoverWarning
	if failed == nil && phaseAfterFencing(pf.Phase) {
		id, err := readSourceIdentity(ctx, pooledIdentity{src.mysql})
		switch {
		case err != nil && pf.Phase != v1beta1.PlannedFailoverPhasePromoting:
			// One failed read is no evidence of a lost source: the engine
			// applies the source-loss window (§6.2) before rolling back.
			return ReproveResult{SourceUnreachable: true}, nil
		case err != nil:
			failed, lackOfEvidence = reasonPtr(v1beta1.PlannedFailoverReasonSourceLost), true
		case !id.superReadOnly || pf.Fence == nil || id.uuid != pf.Fence.SourceServerUUID:
			failed, lackOfEvidence = reasonPtr(v1beta1.PlannedFailoverReasonSourceUnfenced), true
		case ferr == nil && sourceAdvancedPast(id, F, plannedPromotionUUID(pf)):
			failed, sourceWrote = reasonPtr(v1beta1.PlannedFailoverReasonAuthorityChanged), true
		default:
			// The run's fence stands: it is held, in this manager too (a
			// new process, or a manager that replaced the one that sent it).
			tm.beginOperatorFenceHoldFor(ref.Source, holdOwnerPlanned+ref.RunID)
		}
		if err == nil && pf.Phase == v1beta1.PlannedFailoverPhasePromoting && (!id.readOnly || sourceWrote) {
			// A second writer this process saw: a confirmation that later
			// cannot read the source counts it as writable still (§7.3).
			p.notePeerAnswer(ref.RunID, ref.Source, false)
		}
	}
	// Check 3: the probe set, with the source read-only.
	v := classifyPlannedPeers(tm.plannedProbeSites(ctx, ref.Source, ref.Target))
	foreignWritable := len(v.writable) > 0
	if pf.Phase == v1beta1.PlannedFailoverPhasePromoting {
		// Only the writable findings are recorded: a read-only answer here
		// is not the pre-write gate's, and the confirmation's residual is
		// for a site the gate or an earlier confirmation read (§7.3).
		for _, site := range v.writable {
			p.notePeerAnswer(ref.RunID, site, false)
		}
	}
	if failed == nil && foreignWritable {
		failed = reasonPtr(v1beta1.PlannedFailoverReasonForeignWritable)
	}
	if len(v.allUnreadable()) > 0 {
		warnings = append(warnings, v1beta1.PlannedFailoverWarningUnreachablePeers)
	}
	if len(v.unreadable) > 0 && pf.Phase == v1beta1.PlannedFailoverPhasePromoting && failed == nil {
		// Only a promotable (primary-candidate or dr-only) peer is missing
		// evidence; an unreadable reader is allowed by §4.1 and the gate.
		lackOfEvidence = true
	}

	if pf.Phase != v1beta1.PlannedFailoverPhasePromoting {
		if failed != nil {
			return ReproveResult{RollBack: failed}, nil
		}
		clear()
		return ReproveResult{OK: true}, nil
	}

	if failed == nil && !lackOfEvidence {
		clear()
		return ReproveResult{OK: true}, nil
	}
	// Promoting: classify the target first.
	if ferr == nil {
		if live, err := readPromotionLive(ctx, tgt.mysql); err == nil && live.readOnly {
			if extra := live.gtid.Subtract(F); extra.IsEmpty() {
				if replacedTargetWithinFence(live, F, plannedPromotionUUID(pf)) && !p.memoProvesNoWrite(ref.RunID) &&
					(plannedOwnRecordDurable(fg, pf, tm.clock.Now()) || !tm.replacedTargetRollbackSafe(ctx, p, ref, pf, F)) {
					// Read-only inside F, but not the data directory the run
					// was promoting (another server, or an older copy of the
					// intent's): what it holds says nothing about what a
					// clear let onto the promoted one. The rollback needs
					// the evidence the promotion attempt needs for the same
					// finding (the DST-3 ruling: the run's record is not
					// durable, the source holds F under the run's fence,
					// every promotable peer answers read-only). Without it
					// the run holds, as that attempt would.
					tm.logger.Warn("planned failover: the re-proof found the target replaced and cannot prove nothing was written; holding",
						"runId", ref.RunID, "site", ref.Target, "targetServerUUID", live.uuid)
					reason := v1beta1.PlannedFailoverReasonExecuteFailed
					if recordChanged {
						reason = v1beta1.PlannedFailoverReasonAuthorityChanged
					}
					return ReproveResult{Hold: reasonPtr(reason)}, nil
				}
				// No transaction of the run committed: put the target back
				// behind super_read_only and roll back. A failed SET is
				// logged here and enforced by the rollback, which never
				// restores the target's channel or unfences the source
				// while the target reads super_read_only=OFF.
				if !live.superReadOnly {
					if err := tm.requireRunClaim(p.leader(), ref, true); err != nil {
						return ReproveResult{}, err
					}
					p.hooks.stmt(true, ref.Target, "super_read_only=ON")
					err := withMySQLSafetyTimeout(ctx, func(c context.Context) error { return tgt.mysql.SetSuperReadOnly(c, true) })
					p.hooks.stmt(false, ref.Target, "super_read_only=ON")
					if err != nil {
						tm.logger.Warn("planned failover: could not restore the target's super_read_only",
							"runId", ref.RunID, "site", ref.Target, "error", err.Error())
					}
				}
				reason := v1beta1.PlannedFailoverReasonPeerUnreadable
				if failed != nil {
					reason = *failed
				}
				return ReproveResult{RollBack: reasonPtr(reason)}, nil
			}
		}
	}
	switch {
	case recordChanged:
		return ReproveResult{Hold: reasonPtr(v1beta1.PlannedFailoverReasonAuthorityChanged)}, nil
	case foreignWritable, sourceWrote:
		return ReproveResult{Hold: reasonPtr(v1beta1.PlannedFailoverReasonForeignWritable)}, nil
	}
	// Only a lack of evidence: hand off to the §7.2/§7.3 mappings for the
	// target's classified stage, run now rather than synthesised, so a
	// re-proof past the promotion deadline still confirms a target that
	// is writable with F (Confirmed plus a warning) instead of ending
	// PromotedUnconfirmed without looking.
	clear()
	out, err := tm.promotePlannedRun(ctx, p, ref, pf)
	if err != nil {
		return ReproveResult{}, err
	}
	out.Warnings = mergeWarnings(out.Warnings, warnings)
	return ReproveResult{HandOff: &out}, nil
}

// sourceAdvancedPast reports whether the source's GTID set, read with id,
// holds transactions outside the fenced set F that the target (@@server_uuid
// U, "" before Promoting) did not write: its history moved on after the
// fence, so F no longer names everything the source acknowledged. The
// target's own transactions replicated back are not lost by the
// promotion. An unparseable set proves nothing either way.
func sourceAdvancedPast(id sourceIdentity, F mysql.GTIDSet, U string) bool {
	have, err := mysql.ParseGTIDSet(id.gtid)
	if err != nil {
		return false
	}
	for sid := range have.Subtract(F) {
		if uuid, _, _ := strings.Cut(sid, ":"); U == "" || !strings.EqualFold(uuid, U) {
			return true
		}
	}
	return false
}

// plannedPromotionUUID is the Promoting intent's target @@server_uuid, or "".
func plannedPromotionUUID(pf *v1beta1.PlannedFailoverStatus) string {
	if pf.Promotion == nil {
		return ""
	}
	return pf.Promotion.TargetServerUUID
}

// plannedFenceGTIDSet parses the run's fenced set F.
func plannedFenceGTIDSet(pf *v1beta1.PlannedFailoverStatus) (mysql.GTIDSet, error) {
	if pf.Fence == nil || pf.Fence.GtidSet == nil {
		return nil, errors.New("the run has no fenced GTID set")
	}
	return mysql.ParseGTIDSet(*pf.Fence.GtidSet)
}

// ---------- rollback (§9) ----------

// Rollback runs one idempotent pass of §9, every step decided live: the
// hard preconditions, the target's channel, then the source. Outcome ""
// means not finished: the engine retries until rollbackDeadline.
func (p *runnerPlannedTopology) Rollback(ctx context.Context, ref PlannedRunRef, pf *v1beta1.PlannedFailoverStatus) (RollbackResult, error) {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return RollbackResult{}, err
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return RollbackResult{}, err
	}
	return tm.rollbackRun(ctx, p, ref, pf)
}

func (tm *TopologyManager) rollbackRun(ctx context.Context, p *runnerPlannedTopology, ref PlannedRunRef, pf *v1beta1.PlannedFailoverStatus) (RollbackResult, error) {
	reason := v1beta1.PlannedFailoverReasonInternalError
	var deadline time.Time
	if pf.Rollback != nil {
		reason = pf.Rollback.Reason
		deadline = pf.Rollback.IntentTime.Add(plannedFailoverRollbackDeadline)
	}
	src, tgt := tm.getSite(ref.Source), tm.getSite(ref.Target)
	if src == nil || tgt == nil {
		return RollbackResult{}, errSiteNotFound
	}
	res := RollbackResult{Reason: reason}
	F, fErr := plannedFenceGTIDSet(pf)

	// Precondition: once a write may have been sent, the target must be
	// reachable and hold nothing outside F. One failed read is no evidence
	// of a lost target: the source stays fenced while the read is retried
	// within the loss window (ending before the rollback deadline), and
	// only then is the run PromotedUnconfirmed.
	live, liveErr := readPromotionLive(ctx, tgt.mysql)
	if liveErr == nil {
		p.lossRecovered(p.rollbackTargetLoss, ref.RunID)
	}
	if pf.Promotion != nil && !p.memoProvesNoWrite(ref.RunID) {
		switch {
		case liveErr != nil:
			if p.lossExpired(p.rollbackTargetLoss, ref.RunID, tm.clock.Now(), deadline) {
				res.Outcome = v1beta1.PlannedFailoverOutcomePromotedUnconfirmed
			}
			return res, nil
		case fErr != nil || !live.gtid.Subtract(F).IsEmpty():
			res.Outcome, res.Reason = v1beta1.PlannedFailoverOutcomeManualRecoveryRequired, v1beta1.PlannedFailoverReasonExecuteFailed
			return res, nil
		}
	}

	// The sites that can show what the source lost: the target, and every
	// other site that answers. They are read before the source, so a
	// transaction a still-writable source issues after its own read is in
	// none of their sets.
	holders := tm.plannedSourceHolders(ctx, ref, live, liveErr)

	// A replacement can have the same UUID and GTID set while the pod
	// the clears went to still runs. Check before any channel repair or
	// unfence. A decision to leave the source fenced (notably beside an
	// already writable target) can finish without either operation.
	restoreChannel := func(trust plannedSourceTrust) bool {
		tm.settleReleaseGrant(ctx, ref.Source, ref.Target, holdOwnerPlanned+ref.RunID)
		err := tm.targetGrantSettled(ctx, tgt)
		if site := tm.pendingGrantSite(ref.Target); site != "" {
			err = fmt.Errorf("site %q still has an unrecorded write grant", site)
		}
		if err != nil {
			if res.Outcome != "" {
				res.Warnings = append(res.Warnings, v1beta1.PlannedFailoverWarningTargetReplicationNotRestored)
			} else {
				tm.logger.Warn("planned failover: rollback waits before it unfences the source",
					"runId", ref.RunID, "site", ref.Source, "reason", err)
			}
			return false
		}
		tm.restorePlannedTargetChannel(ctx, p, ref, src, tgt, live, liveErr, F, fErr, trust, &res)
		return true
	}

	// The source as it is now.
	id, idErr := readSourceIdentity(ctx, pooledIdentity{src.mysql})
	if idErr == nil && !id.readOnly {
		// Already writable (an earlier unfence whose readback was lost, or
		// someone else's). Another writable site beside it is two writers,
		// not a clean rollback: when it is the target and the run may have
		// written to it, the run's own promotion is one of them, so the
		// run holds (§10.5). A writer the run never touched is reported and
		// left to the topology manager's split-brain handling.
		peers := classifyPlannedPeers(tm.plannedProbeSites(ctx, ref.Source))
		p.hooks.yield(YieldPeerProbeForSim)
		if len(peers.writable) > 0 {
			tm.logger.Warn("planned failover: rollback found another writable site beside the source",
				"runId", ref.RunID, "sites", strings.Join(peers.writable, ","))
			if slices.Contains(peers.writable, ref.Target) && pf.Promotion != nil && !p.memoProvesNoWrite(ref.RunID) {
				res.Outcome, res.Reason = v1beta1.PlannedFailoverOutcomeManualRecoveryRequired, v1beta1.PlannedFailoverReasonForeignWritable
				return res, nil
			}
		}
		attributed := p.fenceAttribution(ref.RunID, pf.Fence, id.uuid) != FenceUnattributed
		if !attributed && pf.Fence != nil && pf.Fence.SourceServerUUID != "" {
			res.Warnings = append(res.Warnings, v1beta1.PlannedFailoverWarningSourceReplaced)
		}
		if lost := tm.plannedSourceLost(ref.Source, id.uuid, id.gtid, F, fErr, holders); !lost.IsEmpty() {
			// Writable, and without transactions it held: it restarted on an
			// older data directory and was then made writable (an external
			// read_only=0, or a pod that boots writable). What it commits
			// from here is a second history: it issues the lost GTIDs again
			// for other transactions, and a site that holds the originals
			// skips them without an error. Once it has issued as many as it
			// lost no GTID comparison tells the two histories apart, so the
			// run records what it can still prove and holds automation.
			return tm.sourceLostTransactionsHold(ctx, p, ref, tgt, &live, liveErr, id, F, fErr, lost, res)
		}
		// The target goes back behind super_read_only before the rollback
		// completes: at read_only=ON, super_read_only=OFF it would accept
		// SUPER writes beside the writable source. A re-fence that is not
		// verified (it failed, or the target could not be read at all) is
		// retried until just before the rollback deadline; then the run
		// ends RolledBack (the source does serve writes) saying so, and
		// the target's channel is left alone. No hold: read_only=ON,
		// super_read_only=OFF is also mysqld's boot state for a replica.
		err := tm.refencePlannedTarget(ctx, p, ref, tgt, &live, liveErr)
		if err == nil && liveErr != nil {
			err = fmt.Errorf("the target is unreadable: %w", liveErr)
		}
		if err != nil {
			if plannedClaimError(err) {
				return RollbackResult{}, err
			}
			if deadline.IsZero() || tm.clock.Now().Add(plannedRequeuePoll).Before(deadline) {
				return res, nil
			}
			res.Warnings = append(res.Warnings, v1beta1.PlannedFailoverWarningTargetSuperReadOnlyNotRestored,
				v1beta1.PlannedFailoverWarningTargetReplicationNotRestored)
			res.Outcome = v1beta1.PlannedFailoverOutcomeRolledBack
			return res, nil
		}
		// The run's own server is not enough: it must also hold the fenced
		// set and everything the target holds, or the target is not pointed
		// at it (plannedSourceTrustFor).
		trust := tm.plannedSourceTrustFor(ref.Source, attributed, id.uuid, id.gtid, F, fErr, live, liveErr, holders)
		res.Outcome = v1beta1.PlannedFailoverOutcomeRolledBack
		restoreChannel(trust)
		return res, nil
	}
	// The target must read super_read_only=ON before its channel is
	// restored or the source unfenced: a target left at read_only=ON,
	// super_read_only=OFF (an SRO clear whose reply was lost, a restart
	// between the clears, a failed re-fence in the re-proof) would accept
	// SUPER writes beside the writable source.
	// A slow channel restore can carry this pass past the deadline.
	// Its evidence must already be fresh when we start reading peers.
	releaseStart := tm.clock.Now()
	refenceErr := tm.refencePlannedTarget(ctx, p, ref, tgt, &live, liveErr)
	peers := classifyPlannedPeers(tm.plannedProbeSites(ctx, ref.Source))
	p.hooks.yield(YieldPeerProbeForSim)
	// Attribution is decided whenever the source answered, so every
	// SourceLeftFenced end below carries FenceNotAttributable for a fence
	// that is not the run's (a replaced pod fenced by someone else, say),
	// and the topology manager is never told to lift it (§6.5).
	unattributed := idErr == nil && p.fenceAttribution(ref.RunID, pf.Fence, id.uuid) == FenceUnattributed
	// A source that is left fenced was not verified on a pinned session, so
	// no channel is created toward it. A channel the promotion only stopped
	// is started again, unless the source answered without part of what it
	// held (plannedSourceLacksHistory).
	leftTrust := plannedSourceUnverified
	if idErr == nil {
		leftTrust = tm.plannedSourceTrustFor(ref.Source, false, id.uuid, id.gtid, F, fErr, live, liveErr, holders)
	}
	leftFenced := func() (RollbackResult, error) {
		res.Outcome = v1beta1.PlannedFailoverOutcomeSourceLeftFenced
		if unattributed {
			res.Warnings = append(res.Warnings, v1beta1.PlannedFailoverWarningFenceNotAttributable)
		}
		// The target's channel is not re-pointed at a source whose
		// identity cannot be verified; one this run removed is reported.
		restoreChannel(leftTrust)
		return res, nil
	}
	if len(peers.writable) > 0 {
		return leftFenced()
	}
	if reason == v1beta1.PlannedFailoverReasonSourceLost {
		// §9 step 3: no unfence retries for a lost source.
		return leftFenced()
	}
	if idErr != nil {
		res.SourceUnreachable = true
		return res, nil // unreachable: retry until rollbackDeadline
	}
	if unattributed {
		return leftFenced()
	}
	if refenceErr != nil {
		return res, nil // retry the re-fence until rollbackDeadline
	}

	// Verify the attributed server on a pinned session before anything
	// is pointed at it or unfenced.
	sess, err := src.mysql.PinSession(ctx)
	if err != nil {
		return res, nil
	}
	defer func() { _ = sess.Close() }()
	pinned, err := readSourceIdentity(ctx, sess)
	if err != nil {
		return res, nil
	}
	// What the pinned server lacks decides before anything else: a source
	// without part of the set it was fenced with, or without transactions
	// it issued itself that another site holds, is never unfenced, and the
	// target is never started or pointed at it.
	lost := tm.plannedSourceLost(ref.Source, pinned.uuid, pinned.gtid, F, fErr, holders)
	trust := tm.plannedSourceTrustFor(ref.Source, pinned.uuid == id.uuid, pinned.uuid, pinned.gtid, F, fErr, live, liveErr, holders)
	_, pinnedSetErr := mysql.ParseGTIDSet(pinned.gtid)
	switch {
	case pinned.uuid != id.uuid:
		res.Outcome = v1beta1.PlannedFailoverOutcomeSourceLeftFenced
		res.Warnings = append(res.Warnings, v1beta1.PlannedFailoverWarningFenceNotAttributable)
		restoreChannel(trust)
		return res, nil
	case !lost.IsEmpty() && !pinned.readOnly:
		// Made writable between the pooled read and this one: a second
		// history, as in the already-writable branch above.
		return tm.sourceLostTransactionsHold(ctx, p, ref, tgt, &live, liveErr, pinned, F, fErr, lost, res)
	case !lost.IsEmpty() || pinnedSetErr != nil:
		// The same server_uuid on an older data directory: the source
		// restarted without part of the set it was fenced with, or
		// (restarted before the fence was read) without transactions it
		// issued itself that a site which answers still holds: the target,
		// or any other site, also when the target cannot be read. Unfencing
		// it would have it issue those GTIDs again, and the target is not
		// pointed at it. It stays fenced; the topology manager reports what
		// it lacks (own_transactions_lost.go). A set that does not parse
		// proves nothing about what the source holds, so it is not unfenced
		// either. A site that holds transactions of another server, or of
		// an identity the source gave up at a clone, is a divergent site,
		// which does not keep the source fenced.
		tm.logger.Warn("planned failover: rollback leaves the source fenced, it lacks transactions it held",
			"runId", ref.RunID, "site", ref.Source, "fenceGtid", truncateGtidSet(F.String()),
			"sourceGtid", truncateGtidSet(pinned.gtid), "targetGtid", truncateGtidSet(live.gtidRaw),
			"lostTransactions", lost.TransactionCount(), "lostGtid", truncateGtidSet(lost.String()))
		res.Outcome = v1beta1.PlannedFailoverOutcomeSourceLeftFenced
		restoreChannel(trust)
		return res, nil
	}
	if !pinned.readOnly {
		res.Outcome = v1beta1.PlannedFailoverOutcomeRolledBack
	}
	if !restoreChannel(trust) || !pinned.readOnly {
		return res, nil
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return RollbackResult{}, err
	}
	p.hooks.stmt(true, ref.Source, "unfence")
	// The unfence is a write grant: right before it, no other site's
	// latest observation may be writable (write_grant_evidence.go). The
	// peer probe above read them; an observation since (a sidecar's
	// report or relay, the topology manager's poll) that one turned
	// writable leaves the source fenced, its hold standing, and the
	// target's channel as restored above.
	blockers := tm.releaseCheck(ref.Source, releaseStart)
	if others := blockers.Writable; len(others) > 0 {
		p.hooks.stmt(false, ref.Source, "unfence")
		tm.logger.Warn("planned failover: rollback leaves the source fenced: another site answers writable",
			"runId", ref.RunID, "site", ref.Source, "sites", strings.Join(others, ","), "pendingProofs", strings.Join(blockers.PendingProofs, ", "))
		res.Outcome = v1beta1.PlannedFailoverOutcomeSourceLeftFenced
		return res, nil
	}
	if pending := blockers.PendingClears; len(pending) > 0 {
		p.hooks.stmt(false, ref.Source, "unfence")
		tm.logger.Warn("planned failover: rollback waits before it unfences the source",
			"runId", ref.RunID, "site", ref.Source, "pendingProofs", strings.Join(blockers.PendingProofs, ", "), "reason", fmt.Errorf("safety-net clears pending on %s", strings.Join(pending, ",")))
		// No outcome yet. The engine retries until the rollback deadline,
		// then ends SourceLeftFenced if a clear is still unproven.
		return res, nil
	}
	// Withdraw, then lift: the source's sidecars learn it is no longer
	// demoted before its fence goes, so none fences the lift again
	// (operator_fence_hold.go).
	// Whoever holds it: a lift ends any hold of the site first.
	tm.endOperatorFenceHoldFor(ref.Source, "", "the planned failover rolls back and unfences the source")
	unfenceErr := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		return errors.Join(sess.SetSuperReadOnly(c, false), sess.SetReadOnly(c, false))
	})
	p.hooks.stmt(false, ref.Source, "unfence")
	if unfenceErr != nil {
		return res, nil
	}
	ro := true
	if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		ro, err = sess.CheckReadOnly(c)
		return err
	}); err != nil || ro {
		return res, nil
	}
	tm.forgetOtherUnrecordedGrants(ref.Source, ref.Target)
	res.Outcome, res.Unfenced = v1beta1.PlannedFailoverOutcomeRolledBack, true
	return res, nil
}

// plannedClaimError reports whether err is one of the facade's "nothing
// was sent: the claim or leadership is gone" sentinels.
func plannedClaimError(err error) bool {
	return errors.Is(err, errClaimLost) || errors.Is(err, errLeaderLost) || errors.Is(err, errReproveRequired)
}

// refencePlannedTarget puts a read-only target back behind
// super_read_only, reads it back and records it in live. A target that
// reads super_read_only=ON already, is writable (decided by the caller's
// peer checks) or did not answer is left alone; an error means the target
// still reads OFF.
func (tm *TopologyManager) refencePlannedTarget(ctx context.Context, p *runnerPlannedTopology, ref PlannedRunRef, tgt *siteTracker,
	live *promotionLive, liveErr error) error {
	if liveErr != nil || !live.readOnly || live.superReadOnly {
		return nil
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return err
	}
	p.hooks.stmt(true, ref.Target, "super_read_only=ON")
	err := withMySQLSafetyTimeout(ctx, func(c context.Context) error { return tgt.mysql.SetSuperReadOnly(c, true) })
	p.hooks.stmt(false, ref.Target, "super_read_only=ON")
	if err == nil {
		err = withMySQLSafetyTimeout(ctx, func(c context.Context) error {
			on, err := pooledIdentity{tgt.mysql}.CheckSuperReadOnly(c)
			if err == nil && !on {
				err = errors.New("super_read_only still reads OFF")
			}
			return err
		})
	}
	if err != nil {
		tm.logger.Warn("planned failover: could not restore the target's super_read_only",
			"runId", ref.RunID, "site", ref.Target, "error", err.Error())
		return err
	}
	live.superReadOnly = true
	return nil
}

// plannedSourceTrust is what a rollback knows about the server it would
// leave the target replicating from.
type plannedSourceTrust int

const (
	// plannedSourceUnverified: the server is not proven to be the run's own
	// source holding the target's history: it did not answer, it is another
	// server, the target holds transactions of a third server, or a set did
	// not parse. No channel is created toward it. A channel the promotion
	// only stopped is started again, which puts back what the run found.
	plannedSourceUnverified plannedSourceTrust = iota
	// plannedSourceVerified: the run's own source, holding the fenced set
	// and everything the target holds. A channel may be created toward it.
	plannedSourceVerified
	// plannedSourceLacksHistory: the server answered without part of the
	// fenced set, or without transactions it issued that the target or
	// another site that answers holds (plannedSourceLost). Nothing is
	// started or pointed at it.
	plannedSourceLacksHistory
)

// plannedSourceHolders reads the sites whose GTID sets can show that the
// run's source lacks transactions it issued itself: the target (live, read
// by the caller) and every other site that answers, by the rules of every
// other promotion decision (readOwnLossWitnesses): a site that does not
// answer within the grace is no evidence, and neither is one queued for the
// reclone of an in-place restore, whose data is void. The target is one
// holder among the others. A run's target can be cut off from the operator
// while a disaster-recovery site that answers holds the source's lost
// tail, so the target alone does not decide.
func (tm *TopologyManager) plannedSourceHolders(ctx context.Context, ref PlannedRunRef, live promotionLive, liveErr error) map[string]mysql.GTIDSet {
	holders := tm.readOwnLossWitnesses(ctx, []string{ref.Source, ref.Target})()
	tm.mu.RLock()
	targetVoid := tm.ownLossWitnessExcludedLocked(ref.Target)
	tm.mu.RUnlock()
	if liveErr == nil && !targetVoid {
		holders[ref.Target] = live.gtid
	}
	return holders
}

// plannedSourceLost returns what the source, answering under serverUUID
// with the executed set raw, provably lacks:
//   - the part of the fenced set F it no longer holds. F is what this
//     source reported under the run's fence, so it held all of it, under
//     whatever server_uuid a transaction was issued: nothing is restricted
//     to the source's own identities here;
//   - the transactions it issued itself that one of holders (the target and
//     the other sites that answered, plannedSourceHolders) has and it does
//     not: it restarted on an older data directory before the fence was
//     read, so F is already the short set. No holder is the confirmed
//     primary, so each is a witness and counts only under the source's
//     server_uuids that no clone has superseded (ownLostOnWitness): what a
//     site holds under an identity the source gave up at a clone the source
//     discarded then, and that site is divergent, not the source short.
//
// It is empty when nothing is proven: a set that does not parse, an
// unknown F and no holder that answers prove nothing. It is also empty once
// the source has issued as many transactions as it lost: the GTIDs are
// then the same and only the transactions differ, which no GTID comparison
// shows (the residual documented in own_transactions_lost.go).
func (tm *TopologyManager) plannedSourceLost(site, serverUUID, raw string, F mysql.GTIDSet, fErr error, holders map[string]mysql.GTIDSet) mysql.GTIDSet {
	lost := mysql.GTIDSet{}
	have, err := mysql.ParseGTIDSet(raw)
	if err != nil {
		return lost
	}
	if serverUUID != "" && len(holders) > 0 {
		uuids := tm.liveSiteServerUUIDs(site, serverUUID)
		for _, set := range holders {
			lost = lost.Union(ownLostOnWitness(set, have, uuids))
		}
	}
	if fErr == nil {
		lost = lost.Union(F.Subtract(have))
	}
	return lost
}

// plannedSourceTrustFor classifies the source for
// restorePlannedTargetChannel. ownServer is whether the server that
// answered is proven the run's own source: its fence is attributable to
// the run, or it is the pinned server the rollback is about to unfence.
// Whether the target may replicate from it is a containment question and
// takes the target's whole set, whatever server issued it.
func (tm *TopologyManager) plannedSourceTrustFor(site string, ownServer bool, serverUUID, raw string, F mysql.GTIDSet, fErr error,
	live promotionLive, liveErr error, holders map[string]mysql.GTIDSet) plannedSourceTrust {
	if !tm.plannedSourceLost(site, serverUUID, raw, F, fErr, holders).IsEmpty() {
		return plannedSourceLacksHistory
	}
	have, err := mysql.ParseGTIDSet(raw)
	if err != nil || !ownServer || (fErr == nil && !have.Contains(F)) || (liveErr == nil && !have.Contains(live.gtid)) {
		return plannedSourceUnverified
	}
	return plannedSourceVerified
}

// sourceLostTransactionsHold ends a rollback that found the source
// writable without transactions it held (lost, from plannedSourceLost):
// ManualRecoveryRequired{SourceUnfenced} with LostGtid set, which the
// engine turns into the automation hold. The reason is the existing one for
// a source that is no longer behind the run's fence; the outcome and the
// message say what else is wrong with it. The run sends nothing to the
// source. The target is put back behind super_read_only when it reads
// read-only without it (best effort: the hold stands either way), and its
// channel is neither created nor started: it is the site most likely to
// hold the originals of what the source lost, and replicating from the
// source would have it skip the transactions the source issues under
// those GTIDs.
func (tm *TopologyManager) sourceLostTransactionsHold(ctx context.Context, p *runnerPlannedTopology, ref PlannedRunRef, tgt *siteTracker,
	live *promotionLive, liveErr error, id sourceIdentity, F mysql.GTIDSet, fErr error, lost mysql.GTIDSet, res RollbackResult) (RollbackResult, error) {
	// A simulation observes the sites as this read found them (the pinned
	// read that leads here has no probe yield of its own).
	p.hooks.yield(YieldPeerProbeForSim + ":sourceLost")
	if err := tm.refencePlannedTarget(ctx, p, ref, tgt, live, liveErr); err != nil && plannedClaimError(err) {
		return RollbackResult{}, err
	}
	fence := ""
	if fErr == nil {
		fence = F.String()
	}
	tm.logger.Error("planned failover: rollback found the source writable without transactions it held",
		"runId", ref.RunID, "site", ref.Source, "lostTransactions", lost.TransactionCount(), "lostGtid", truncateGtidSet(lost.String()),
		"fenceGtid", truncateGtidSet(fence), "sourceGtid", truncateGtidSet(id.gtid), "targetGtid", truncateGtidSet(live.gtidRaw))
	res.Outcome, res.Reason = v1beta1.PlannedFailoverOutcomeManualRecoveryRequired, v1beta1.PlannedFailoverReasonSourceUnfenced
	res.LostGtid = lost.String()
	if liveErr != nil || live.repl == nil || !live.repl.IORunning || !live.repl.SQLRunning {
		res.Warnings = append(res.Warnings, v1beta1.PlannedFailoverWarningTargetReplicationNotRestored)
	}
	return res, nil
}

// restorePlannedTargetChannel is §9 step 2: give the target its channel
// back from the source when it is read-only, has no channel and holds a
// non-empty subset of F; restart a stopped channel; otherwise leave it for
// clone or reclone with the warning TargetReplicationNotRestored. A new
// channel is pointed at the source host only when trust is
// plannedSourceVerified (the run's own source, holding the fenced set and
// the target's set): never at a replaced or unverified server. With
// plannedSourceLacksHistory nothing is sent at all, not even the START
// REPLICA of a channel the promotion stopped: the source answered without
// transactions the target holds, and a receiver connected to it skips
// whatever the source later issues under their GTIDs.
//
// Measured on MySQL 9.7 (a source restored to a copy of its data directory
// two transactions old, same server_uuid, the replica holding both): while
// the source is short the replica's receiver stops with error 13114 (fatal
// error 1236, "Replica has more GTIDs than the source has, using the
// source's SERVER_UUID"). Once the source has committed two other
// transactions, which get the same two GTIDs, the receiver connects with no
// error, both threads run, the two executed sets are equal, the replica
// keeps its two rows and never receives the source's two, and every later
// transaction replicates normally.
func (tm *TopologyManager) restorePlannedTargetChannel(ctx context.Context, p *runnerPlannedTopology, ref PlannedRunRef, src, tgt *siteTracker,
	live promotionLive, liveErr error, F mysql.GTIDSet, fErr error, trust plannedSourceTrust, res *RollbackResult) {
	hooks := p.hooks
	warn := func() {
		if !slices.Contains(res.Warnings, v1beta1.PlannedFailoverWarningTargetReplicationNotRestored) {
			res.Warnings = append(res.Warnings, v1beta1.PlannedFailoverWarningTargetReplicationNotRestored)
		}
	}
	if liveErr != nil || fErr != nil || !live.readOnly {
		warn()
		return
	}
	if live.repl != nil && live.repl.IORunning && live.repl.SQLRunning {
		return
	}
	if trust == plannedSourceLacksHistory {
		warn()
		return
	}
	if !live.superReadOnly {
		// Its re-fence failed: it is not handed a channel while it could
		// still take SUPER writes.
		warn()
		return
	}
	if tm.plannedTargetLacksOwnTransactions(ref, live, F) {
		// The target answers without transactions it issued itself that
		// the source holds (the fenced set is the source's): its receiver
		// would drop them, so its channel is neither started nor created.
		// It is reported, and recloned once the source is the primary.
		warn()
		return
	}
	if live.repl != nil {
		if tm.requireRunClaim(p.leader(), ref, false) != nil {
			warn()
			return
		}
		hooks.stmt(true, ref.Target, "START REPLICA")
		err := tm.withReplicaStartGate(ref.Target, func() error {
			return withMySQLSafetyTimeout(ctx, func(c context.Context) error { return tgt.mysql.StartReplica(c) })
		})
		hooks.stmt(false, ref.Target, "START REPLICA")
		if err != nil {
			warn()
		}
		return
	}
	if trust != plannedSourceVerified || live.gtid.IsEmpty() || !live.gtid.Subtract(F).IsEmpty() || tm.bootstrapCfg.ReplUser == "" {
		warn()
		return
	}
	if tm.requireRunClaim(p.leader(), ref, false) != nil {
		warn()
		return
	}
	opts := mysql.ReplicationSourceOpts{Host: src.host, User: tm.bootstrapCfg.ReplUser, Password: tm.bootstrapCfg.ReplPassword, UseSSL: tm.bootstrapCfg.UseSSL}
	hooks.stmt(true, ref.Target, "CHANGE REPLICATION SOURCE")
	err := tm.withReplicaStartGate(ref.Target, func() error {
		return withMySQLSafetyTimeout(ctx, func(c context.Context) error {
			return errors.Join(tgt.mysql.ChangeReplicationSource(c, opts), tgt.mysql.StartReplica(c))
		})
	})
	hooks.stmt(false, ref.Target, "CHANGE REPLICATION SOURCE")
	if err != nil {
		warn()
	}
}

// plannedTargetLacksOwnTransactions reports whether the run's target, as
// read (live), lacks transactions it issued itself that are part of F, the
// set the source was fenced with, and records the report when it does.
//
// A rollback starts or creates the target's channel toward the source. A
// target that restarted on older data during the run (the same
// server_uuid, short of F) may have lost transactions it issued when it
// was the primary; the source holds them, and the target's receiver drops
// them. The replication start gate refuses a site with a report, but
// nothing has compared this target since it restarted, so the rollback
// compares it here, before the gate is asked. The target has no running
// channel at this point (the caller returned for one that runs), so the
// comparison is the single exact one (own_transactions_lost.go).
func (tm *TopologyManager) plannedTargetLacksOwnTransactions(ref PlannedRunRef, live promotionLive, F mysql.GTIDSet) bool {
	if live.uuid == "" {
		return false
	}
	uuids := tm.knownSiteServerUUIDs(ref.Target, live.uuid)
	lost := ownLostTransactions(F, live.gtid, uuids)
	if lost.IsEmpty() {
		return false
	}
	tm.mu.Lock()
	changed, lossLog := tm.settleOwnLossLocked(ref.Target, lost, ref.Source, divergenceDetectedByRecovery, uuids, false)
	tm.mu.Unlock()
	if lossLog != nil {
		lossLog()
	}
	if changed {
		tm.RequestStatusRefresh()
	}
	tm.logger.Warn("planned failover: rollback does not restore the target's replication, it lacks transactions it issued itself that the source holds",
		"runId", ref.RunID, "site", ref.Target, "lostTransactions", lost.TransactionCount(), "lostGtid", truncateGtidSet(lost.String()))
	return true
}

// ---------- promotion (§7) ----------

// promotionLive is the target's state read for stage classification.
type promotionLive struct {
	readOnly, superReadOnly bool
	repl                    *mysql.ReplicaStatus
	replay                  bool // the replay channel is there, running or not
	uuid                    string
	gtid                    mysql.GTIDSet
	gtidRaw                 string
}

type promotionReader interface {
	CheckReadOnly(context.Context) (bool, error)
	ShowReplicaStatus(context.Context) (*mysql.ReplicaStatus, error)
}

// readPromotionLive reads the stage inputs. On a pinned Session every read
// is on that one connection; on a Checker the optional reads go through
// pooledIdentity.
func readPromotionLive(ctx context.Context, r promotionReader) (promotionLive, error) {
	var id interface {
		CheckSuperReadOnly(context.Context) (bool, error)
		ReadGTIDSnapshot(context.Context) (mysql.GTIDSnapshot, error)
	}
	switch c := r.(type) {
	case mysql.Session:
		id = c
	case mysql.Checker:
		id = pooledIdentity{c}
	default:
		return promotionLive{}, errors.New("unsupported promotion reader")
	}
	var live promotionLive
	err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		if live.readOnly, err = r.CheckReadOnly(c); err != nil {
			return err
		}
		if live.superReadOnly, err = id.CheckSuperReadOnly(c); err != nil {
			return err
		}
		if live.repl, live.replay, err = readReplicationChannels(c, r); err != nil {
			return err
		}
		snap, err := id.ReadGTIDSnapshot(c)
		if err != nil {
			return err
		}
		live.uuid, live.gtidRaw = snap.ServerUUID, snap.GtidExecuted
		live.gtid, err = mysql.ParseGTIDSet(snap.GtidExecuted)
		return err
	})
	return live, err
}

// ownExtras reports whether every GTID in extra was written by the server
// with @@server_uuid u.
func ownExtras(extra mysql.GTIDSet, u string) bool {
	for sid := range extra {
		if uuid, _, _ := strings.Cut(sid, ":"); !strings.EqualFold(uuid, u) {
			return false
		}
	}
	return true
}

// classifyPromotionStage is §7.1's table: from the target's live state on
// the pinned session, the fenced set F, the intent's @@server_uuid U,
// whether this process's memo proves super_read_only=OFF was never sent
// (memoNoWrite) and whether this process has a promotion memo for the run
// at all (haveMemo: false in a process that did not write the Promoting
// intent), it returns the stage to resume from and a nil outcome, or, for
// the Aborted and Inconsistent rows, the final outcome the promotion
// returns without sending anything.
//
// A read-only target with the replay channel is at NotStarted whatever its
// own channel does: RESET REPLICA ALL fails while a STOP that did not finish
// leaves the replay running.
//
// The writable-with-a-channel row. The run clears the target's read-only
// flags in one place only (promoteVerifiedFrom), on the pinned session on
// which the pre-write gate has just read the target without a channel, and
// nothing in Promoting configures one. So a channel on a writable target
// was either there before the run's RESET REPLICA ALL, and then no process
// of the run cleared the flags, or someone outside the operator configured
// it after the run's clears (MySQL accepts CHANGE REPLICATION SOURCE on a
// writable server). The replay channel counts as one. Only a process with a
// memo can tell the two apart:
//   - the memo proves no clear was sent: someone else made the target
//     writable. Aborted{ForeignWritable}, SourceLeftFenced;
//   - the memo says this process sent a clear: the run made the target
//     writable and someone then gave it a channel. Inconsistent, a hold;
//   - no memo (another process wrote the intent): the first outcome,
//     without a hold. In either reading the run sends nothing more: the
//     source stays fenced and is not unfenced, and the target is neither
//     reset nor re-pointed, so the run makes no second writer and discards
//     no transaction. The writable target is the topology manager's to
//     adopt, as after any external read_only=0.
func classifyPromotionStage(live promotionLive, F mysql.GTIDSet, U string, memoNoWrite, haveMemo bool) (PromotionStage, *PromoteOutcome) {
	abort := func(reason v1beta1.PlannedFailoverReason, terminal v1beta1.PlannedFailoverOutcome) (PromotionStage, *PromoteOutcome) {
		return PromotionStageTargetReplaced, &PromoteOutcome{Kind: PromoteAborted, Stage: PromotionStageTargetReplaced, Reason: reason,
			Terminal: terminal, TargetServerUUID: live.uuid, TargetReachable: true}
	}
	inconsistent := func(reason v1beta1.PlannedFailoverReason) (PromotionStage, *PromoteOutcome) {
		return PromotionStageInconsistent, &PromoteOutcome{Kind: PromoteInconsistent, Stage: PromotionStageInconsistent, Reason: reason,
			TargetServerUUID: live.uuid, TargetReachable: true, MayHaveWritten: true}
	}
	extra := live.gtid.Subtract(F)
	missing := !live.gtid.Contains(F)
	own := ownExtras(extra, U)
	switch {
	case !strings.EqualFold(live.uuid, U):
		if memoNoWrite {
			return abort(v1beta1.PlannedFailoverReasonTargetChanged, "")
		}
		return inconsistent(v1beta1.PlannedFailoverReasonExecuteFailed)
	case !live.readOnly && (live.repl != nil || live.replay):
		if memoNoWrite || !haveMemo {
			stage, out := abort(v1beta1.PlannedFailoverReasonForeignWritable, v1beta1.PlannedFailoverOutcomeSourceLeftFenced)
			// Without a memo this process cannot rule out the second
			// reading (an earlier process of the run cleared the flags and
			// someone then configured the channel); the record says so.
			out.ClearsUnknown = !memoNoWrite
			return stage, out
		}
		return inconsistent(v1beta1.PlannedFailoverReasonForeignWritable)
	case !live.readOnly && memoNoWrite:
		// Writable although this process never cleared super_read_only:
		// someone else made it writable.
		return abort(v1beta1.PlannedFailoverReasonForeignWritable, v1beta1.PlannedFailoverOutcomeSourceLeftFenced)
	case !live.readOnly && !missing && own:
		return PromotionStageWritable, nil
	case !live.readOnly && missing:
		return inconsistent(v1beta1.PlannedFailoverReasonExecuteFailed)
	case !live.readOnly:
		return inconsistent(v1beta1.PlannedFailoverReasonForeignWritable)
	case live.replay || live.repl != nil && (live.repl.IORunning || live.repl.IOConnecting || live.repl.SQLRunning):
		return PromotionStageNotStarted, nil
	case live.repl != nil:
		return PromotionStageReplicaStopped, nil
	case !missing && extra.IsEmpty():
		return PromotionStageReplicaReset, nil
	case !missing && own:
		if memoNoWrite {
			return abort(v1beta1.PlannedFailoverReasonAuthorityChanged, v1beta1.PlannedFailoverOutcomeSourceLeftFenced)
		}
		return PromotionStageWasWritable, nil
	case missing && own:
		if memoNoWrite {
			return abort(v1beta1.PlannedFailoverReasonTargetChanged, "")
		}
		return inconsistent(v1beta1.PlannedFailoverReasonExecuteFailed)
	}
	return inconsistent(v1beta1.PlannedFailoverReasonForeignWritable)
}

// plannedGateRefusal carries the outcome of a refused pre-write gate
// through promoteVerifiedFrom.
type plannedGateRefusal struct{ out PromoteOutcome }

func (e *plannedGateRefusal) Error() string {
	return fmt.Sprintf("planned failover: pre-write gate refused (%s)", e.out.Reason)
}

// Promote is §7: classify the target's stage on a pinned session, resume
// the staged promotion from it with the pre-write gate immediately before
// super_read_only=OFF, then confirm on the same session.
func (p *runnerPlannedTopology) Promote(ctx context.Context, ref PlannedRunRef, pf *v1beta1.PlannedFailoverStatus) (PromoteOutcome, error) {
	tm, err := p.manager(ref.Group)
	if err != nil {
		return PromoteOutcome{}, err
	}
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return PromoteOutcome{}, err
	}
	return tm.promotePlannedRun(ctx, p, ref, pf)
}

// beginPlannedPromotion claims the topology-change window for the run's
// promotion; the caller defers finishDeploymentTopologyChange.
func (tm *TopologyManager) beginPlannedPromotion() {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.authorityEpoch++
	tm.deploymentChanging++
	tm.deploymentTopologyPendingLocked()
}

func (tm *TopologyManager) promotePlannedRun(ctx context.Context, p *runnerPlannedTopology, ref PlannedRunRef, pf *v1beta1.PlannedFailoverStatus) (PromoteOutcome, error) {
	tgt := tm.getSite(ref.Target)
	if tgt == nil || tm.getSite(ref.Source) == nil {
		return PromoteOutcome{}, errSiteNotFound
	}
	if pf.Promotion == nil || pf.Promotion.TargetServerUUID == "" {
		return PromoteOutcome{}, errors.New("planned failover: the Promoting record names no target server_uuid")
	}
	U := pf.Promotion.TargetServerUUID
	F, err := plannedFenceGTIDSet(pf)
	if err != nil {
		return PromoteOutcome{Kind: PromoteAborted, Reason: v1beta1.PlannedFailoverReasonInvalidGTID}, nil
	}
	if !tgt.isPromotable() {
		// The manager's configuration is the current spec: a claim that
		// survived a manager replacement (a role change restarts the
		// manager) is not re-proven, so the target's role is checked here
		// before any statement, and again at the pre-write gate.
		tm.logger.Warn("planned failover: the target is no longer a primary candidate; not promoting it",
			"runId", ref.RunID, "site", ref.Target, "role", string(APISiteRole(tgt.role)))
		return PromoteOutcome{Kind: PromoteAborted, Reason: v1beta1.PlannedFailoverReasonTargetNotPromotable,
			TargetServerUUID: U, TargetReachable: true, MayHaveWritten: !p.memoProvesNoWrite(ref.RunID)}, nil
	}
	tm.beginPlannedPromotion()
	defer tm.finishDeploymentTopologyChange()

	// The pinned session is closed before the unconfirmed path's pooled
	// reachability probe: the target's pool is small (2 connections), and
	// a probe queued behind the promotion's own session and a concurrent
	// poll could time out and report a reachable target lost.
	var sess mysql.Session
	closeSess := func() {
		if sess != nil {
			_ = sess.Close()
			sess = nil
		}
	}
	defer closeSess()
	unconfirmed := func(stage PromotionStage, warnings ...v1beta1.PlannedFailoverWarning) PromoteOutcome {
		closeSess()
		reachable := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
			_, err := tgt.mysql.CheckReadOnly(c)
			return err
		}) == nil
		return PromoteOutcome{Kind: PromoteUnconfirmed, Stage: stage, Reason: v1beta1.PlannedFailoverReasonPromotionUnconfirmed,
			Warnings: warnings, TargetServerUUID: U, TargetReachable: reachable, MayHaveWritten: !p.memoProvesNoWrite(ref.RunID)}
	}

	pinned, err := tgt.mysql.PinSession(ctx)
	if err != nil {
		return unconfirmed(""), nil
	}
	sess = pinned
	live, err := readPromotionLive(ctx, sess)
	if err != nil {
		return unconfirmed(""), nil
	}
	_, haveMemo := p.promoteMemoFor(ref.RunID)
	stage, verdict := classifyPromotionStage(live, F, U, p.memoProvesNoWrite(ref.RunID), haveMemo)
	if verdict != nil {
		if verdict.Kind == PromoteInconsistent && replacedTargetWithinFence(live, F, U) {
			// The DST-3 ruling, in whichever process decides: the process
			// that sent a clear to the server the intent names knows no more
			// about what that server accepted than one that must assume a
			// clear was sent.
			verdict.RollbackIfUnrecorded = tm.replacedTargetRollbackSafe(ctx, p, ref, pf, F)
		}
		return *verdict, nil
	}
	if !haveMemo && (stage == PromotionStageNotStarted || stage == PromotionStageReplicaStopped) {
		// RESET precedes the clears, but a replacement can have a
		// configured channel, the same UUID and the same GTIDs. An
		// outstanding grant still covers the original server. Preserve
		// the missing memo's uncertainty across STOP, RESET and retries.
		h := tm.lockFenceHolder()
		g := h.fence.unrecorded[ref.Target]
		h.fence.mu.Unlock()
		if !g.writeAhead {
			p.startPromoteMemo(ref.RunID)
		}
	}
	if stage == PromotionStageWritable {
		// The channel and UUID identify the stage, not the pod. A
		// replacement can serve the same data on a different node.
		if tm.fenceGateEnabled() {
			ok, err := tm.bindWritableResume(ctx, ref, sess)
			if err != nil {
				return unconfirmed(stage), nil
			}
			if !ok {
				return PromoteOutcome{Stage: stage, Kind: PromoteInconsistent, Reason: v1beta1.PlannedFailoverReasonForeignWritable,
					Sites: []string{ref.Target}, TargetServerUUID: U, TargetReachable: true, MayHaveWritten: true}, nil
			}
		}
		tm.deploymentPromotionExecuted(ref.Target)
		out := tm.confirmPlannedPromotion(ctx, p, ref, pf, sess, F, U)
		out.Stage = PromotionStageWritable
		if out.Kind == PromoteConfirmed {
			// The pre-clear snapshot of the pass that cleared the fences is
			// not observable any more; the run's watermark F is logged.
			tm.failover.logger.Info("failover complete", "promotedSite", ref.Target, "promotionGtid", F.String())
		}
		return out, nil
	}
	var gateWarnings []v1beta1.PlannedFailoverWarning
	gateGtid := ""
	lastStmt := ""
	hooks := promoteHooks{
		before: func(s promoteMemoStage) {
			lastStmt = s.statement()
			p.hooks.stmt(true, ref.Target, lastStmt)
		},
		after:   func() { p.hooks.stmt(false, ref.Target, lastStmt) },
		sending: func(s promoteMemoStage) { p.notePromoteSent(ref.RunID, s) },
		gate: func(gateCtx context.Context) error {
			w, gtid, err := tm.plannedPreWriteGate(gateCtx, p, ref, pf, sess, F, U, stage == PromotionStageWasWritable)
			gateWarnings, gateGtid = w, gtid
			return err
		},
		checkClear: func() error { return tm.checkTargetClear(ref.Target) },
		granting: func(gateCtx context.Context, sess mysql.Session, recheck func(context.Context) error) (*grantDispatch, error) {
			dispatch, err := tm.targetPodGate(gateCtx, ref.Target, holdOwnerPlanned+ref.RunID, sess, recheck)
			if err != nil {
				return nil, fmt.Errorf("planned failover: the target %w", err)
			}
			return dispatch, nil
		},
		// The claim and the leader are re-checked immediately before
		// every statement, including the SRO clear right after the
		// gate's probes (§3.3): a pass that lost either while it waited
		// on a probe sends nothing more. So are this manager and the
		// target's role (I001): the claim is shared with a replacement
		// manager, so a spec change during the probes must stop a
		// retired manager from clearing the target's fences.
		guard: func() error {
			if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
				return err
			}
			err := tm.checkPlannedPromotionManager(p, ref, U, !p.memoProvesNoWrite(ref.RunID))
			var refusal *plannedGateRefusal
			if errors.As(err, &refusal) {
				tm.logger.Warn("planned failover: the target is no longer a primary candidate; not promoting it",
					"runId", ref.RunID, "site", ref.Target, "role", string(APISiteRole(tgt.role)))
			}
			return err
		},
		statementTimeout: mysqlSafetyProbeTimeout,
		planned:          true,
		// The pod the clears made writable, for the record (V8).
		confirmed: func(probe mysql.IdentityProbe, start, end time.Time) {
			tm.notePromotionConfirmed(ref.Target, probe, start, end)
		},
		// One rotation per run and process: a promotion whose gate is
		// retried over several passes would otherwise add an empty binary
		// log file, and up to BinlogRotationTimeout, on every pass.
		flush: func(send func()) {
			if !p.firstFlush(p.promoteFlushed, ref.RunID) {
				return
			}
			p.hooks.stmt(true, ref.Target, "FLUSH BINARY LOGS")
			send()
			p.hooks.stmt(false, ref.Target, "FLUSH BINARY LOGS")
		},
	}
	promotionGtid, _, err := tm.failover.promoteVerifiedFrom(ctx, sess, tgt.mysql, ref.Target, F, stage, hooks)
	var refusal *plannedGateRefusal
	var divergent *DivergentCandidateError
	switch {
	case errors.As(err, &refusal):
		refusal.out.Stage = stage
		return refusal.out, nil
	case errors.Is(err, errLeaderLost) || errors.Is(err, errClaimLost) || errors.Is(err, errSiteNotFound):
		return PromoteOutcome{}, err
	case errors.Is(err, errCandidateGTIDMismatch) || errors.As(err, &divergent):
		// This attempt stopped before the clears. An earlier attempt
		// may still have sent them to another pod.
		return PromoteOutcome{Kind: PromoteAborted, Stage: stage, Reason: v1beta1.PlannedFailoverReasonTargetChanged,
			TargetServerUUID: U, TargetReachable: true, MayHaveWritten: !p.memoProvesNoWrite(ref.RunID)}, nil
	case err != nil:
		return unconfirmed(stage, gateWarnings...), nil
	}
	if stage == PromotionStageWasWritable && gateGtid != "" {
		// The set the gate read on sess immediately before the clears: F
		// plus the target's own earlier writes, not F alone.
		promotionGtid = gateGtid
	}
	tm.deploymentPromotionExecuted(ref.Target)
	out := tm.confirmPlannedPromotion(ctx, p, ref, pf, sess, F, U)
	out.Stage = stage
	out.Warnings = mergeWarnings(gateWarnings, out.Warnings)
	if out.Kind == PromoteUnconfirmed {
		out.TargetReachable = unconfirmed(stage).TargetReachable
	}
	if out.Kind == PromoteConfirmed {
		// The documented completion line, only once the promotion is
		// confirmed live (§7.3); a pass whose confirm finds a foreign
		// writable peer or cannot read the target never emits it.
		tm.failover.logger.Info("failover complete", "promotedSite", ref.Target, "promotionGtid", promotionGtid)
	}
	return out, nil
}

// bindWritableResume reads the identity on the session that proved U
// and F and will confirm the promotion. On disagreement, preserve the
// writable observation alongside the grant without publishing authority.
func (tm *TopologyManager) bindWritableResume(ctx context.Context, ref PlannedRunRef, sess mysql.Session) (bool, error) {
	start := tm.clock.Now()
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		return false, err
	}
	pod := tm.observeGrantProbe(ref.Target, id, start)
	if !id.probe.Writable() {
		return false, errors.New("the resumed target is no longer writable")
	}
	tm.mu.Lock()
	tm.fence.mu.Lock()
	if tm.retired || tm.heir.Load() != nil || tm.stopped.Load() || ctx.Err() != nil {
		tm.fence.mu.Unlock()
		tm.mu.Unlock()
		return false, errPlannedManagerReplaced
	}
	now := tm.clock.Now()
	g, noted := tm.fence.unrecorded[ref.Target]
	excluded := tm.writersExcludedLocked(ref.Target, pod, "", "", now)
	quiet, _ := tm.peerPodsNotWritableLocked(ref.Target, pod, now)
	ok := pod != "" && excluded.ok && quiet && !tm.fence.writer.foreign && tm.pendingGrantSiteLocked(ref.Target, now) == ""
	disagrees := noted && pod != "" && g.pod != "" && g.pod != pod && !tm.stoppedLocked(ref.Target, g.pod)
	if disagrees {
		ok = false
	}
	if !ok {
		tm.observeWriterLocked(ref.Target, pod, tm.inMemoryFailoverRecordLocked(), now)
	} else {
		// Bind the later record to this pin, including across a manager
		// handover between confirmation and the record pass.
		if !noted || g.pod != pod {
			tm.noteWriteGrantLocked(ref.Target, pod, holdOwnerPlanned+ref.RunID, now)
		}
		tm.getSite(ref.Target).writablePod = pod
		tm.promotedPodNoted = ref.Target
	}
	tm.fence.mu.Unlock()
	tm.mu.Unlock()
	if !ok {
		tm.flushLastWriterSoon(ctx)
		if disagrees {
			tm.logger.Error("promotion not recorded: the writable pod disagrees with the write grant", "fg", tm.cfg.Name, "site", ref.Target, "pod", g.pod, "writablePod", pod)
		} else {
			tm.logger.Error("promotion not recorded: the resumed writer could not be verified", "fg", tm.cfg.Name, "site", ref.Target, "writablePod", pod)
		}
	}
	return ok, nil
}

// errPlannedManagerReplaced: the topology manager that classified the
// promotion's stage was retired or replaced (a spec change restarts it)
// while the promotion ran. Nothing more is sent on this pass; the next pass
// classifies again under the current manager, which checks the target's
// role before any statement.
var errPlannedManagerReplaced = errors.New("planned failover: the topology manager was replaced during the promotion")

// checkPlannedPromotionManager is I001's check immediately before a
// promotion statement: tm must still be the group's current, unretired
// manager (errPlannedManagerReplaced otherwise), and the target must still
// be a primary candidate in its configuration, which is the current spec
// (a *plannedGateRefusal with Aborted{TargetNotPromotable} otherwise,
// carrying mayHaveWritten).
func (tm *TopologyManager) checkPlannedPromotionManager(p *runnerPlannedTopology, ref PlannedRunRef, U string, mayHaveWritten bool) error {
	cur, err := p.manager(ref.Group)
	tm.mu.RLock()
	retired := tm.retired
	tm.mu.RUnlock()
	if err != nil || cur != tm || retired {
		return errPlannedManagerReplaced
	}
	if tgt := tm.getSite(ref.Target); tgt == nil || !tgt.isPromotable() {
		return &plannedGateRefusal{out: PromoteOutcome{Kind: PromoteAborted, Reason: v1beta1.PlannedFailoverReasonTargetNotPromotable,
			TargetServerUUID: U, TargetReachable: true, MayHaveWritten: mayHaveWritten, Sites: []string{ref.Target}}}
	}
	return nil
}

// replacedTargetWithinFence reports whether live is a replaced target the
// DST-3 ruling may roll back over: read-only, holding nothing outside the
// fenced set F, and not the data directory the run was promoting. That is
// another server than the one the intent names (@@server_uuid is not U), or
// the intent's server on an older copy of its data: it lacks part of F,
// which it held when the run entered Promoting (the lag wait proved it), so
// its volume came back older under the same server_uuid. Either way,
// whatever a clear of the run let onto the promoted directory is not on the
// server that answers now.
//
// "Nothing outside F" tells both from the intent's server restarted on its
// own data (also under a new server_uuid, when auto.cnf was removed): that
// server keeps a transaction it accepted after the run's clear, in its GTID
// set outside F, and the hold stands.
func replacedTargetWithinFence(live promotionLive, F mysql.GTIDSet, U string) bool {
	return live.readOnly && live.gtid.Subtract(F).IsEmpty() && (!strings.EqualFold(live.uuid, U) || !live.gtid.Contains(F))
}

// replacedTargetRollbackSafe is the facade's half of the DST-3 ruling for
// a promotion attempt that finds the target replaced after a clear may have
// been sent (replacedTargetWithinFence), whether or not this process wrote
// the Promoting intent: the source still
// reads read-only under the run's attributable fence (the intent's
// @@server_uuid with super_read_only=ON) and holds all of F, and no other
// site reads writable. The engine adds the durable-record half.
func (tm *TopologyManager) replacedTargetRollbackSafe(ctx context.Context, p *runnerPlannedTopology, ref PlannedRunRef,
	pf *v1beta1.PlannedFailoverStatus, F mysql.GTIDSet) bool {
	src := tm.getSite(ref.Source)
	if src == nil {
		return false
	}
	id, err := readSourceIdentity(ctx, pooledIdentity{src.mysql})
	if err != nil || !id.readOnly || !id.superReadOnly || p.fenceAttribution(ref.RunID, pf.Fence, id.uuid) == FenceUnattributed {
		return false
	}
	have, err := mysql.ParseGTIDSet(id.gtid)
	if err != nil || !have.Contains(F) {
		return false
	}
	// The target was just read read-only on its pinned session. Every other
	// promotable peer must positively read read-only: an unreadable
	// primary-candidate or dr-only site may be the writable one (strict
	// evidence, as §4.1), so the conservative hold stands.
	peers := classifyPlannedPeers(tm.plannedProbeSites(ctx, ref.Source, ref.Target))
	return len(peers.writable) == 0 && len(peers.unreadable) == 0
}

func mergeWarnings(a, b []v1beta1.PlannedFailoverWarning) []v1beta1.PlannedFailoverWarning {
	out := slices.Clone(a)
	for _, w := range b {
		if !slices.Contains(out, w) {
			out = append(out, w)
		}
	}
	return out
}

// plannedPreWriteGate is §7.2, run on sess immediately before
// SET super_read_only=OFF. A refusal is a *plannedGateRefusal with the
// mapped outcome; nothing has been written to the target by this attempt.
// Any other error is retried by the next pass (Unconfirmed, inside the
// promotion deadline). On success it also returns the GTID set it read on
// sess, the set the clears are about to make writable.
func (tm *TopologyManager) plannedPreWriteGate(ctx context.Context, p *runnerPlannedTopology, ref PlannedRunRef,
	pf *v1beta1.PlannedFailoverStatus, sess mysql.Session, F mysql.GTIDSet, U string, wasWritable bool) ([]v1beta1.PlannedFailoverWarning, string, error) {
	// 1. Leader and claim.
	if err := tm.requireRunClaim(p.leader(), ref, false); err != nil {
		return nil, "", err
	}
	mayHaveWritten := wasWritable || !p.memoProvesNoWrite(ref.RunID)
	refuse := func(kind PromoteOutcomeKind, reason v1beta1.PlannedFailoverReason, terminal v1beta1.PlannedFailoverOutcome, sites []string) error {
		tm.logger.Warn("planned failover: pre-write gate refused", "runId", ref.RunID, "reason", string(reason), "sites", sites)
		return &plannedGateRefusal{out: PromoteOutcome{Kind: kind, Reason: reason, Terminal: terminal, TargetServerUUID: U,
			TargetReachable: true, MayHaveWritten: mayHaveWritten, Sites: slices.Clone(sites)}}
	}
	// The target's role, per the current manager's configuration, right
	// before the write (I001): nothing has been written by this attempt.
	if err := tm.checkPlannedPromotionManager(p, ref, U, mayHaveWritten); err != nil {
		var refusal *plannedGateRefusal
		if errors.As(err, &refusal) {
			return nil, "", refuse(PromoteAborted, v1beta1.PlannedFailoverReasonTargetNotPromotable, "", []string{ref.Target})
		}
		return nil, "", err
	}
	// 2. The target, on the session that will be written.
	live, err := readPromotionLive(ctx, sess)
	if err != nil {
		return nil, "", err
	}
	extra := live.gtid.Subtract(F)
	gtidOK := live.gtid.Contains(F) && extra.IsEmpty()
	if wasWritable {
		gtidOK = live.gtid.Contains(F) && ownExtras(extra, U)
	}
	if !live.readOnly || live.repl != nil || live.replay || !strings.EqualFold(live.uuid, U) || !gtidOK {
		if wasWritable {
			return nil, "", refuse(PromoteInconsistent, v1beta1.PlannedFailoverReasonExecuteFailed, "", []string{ref.Target})
		}
		return nil, "", refuse(PromoteAborted, v1beta1.PlannedFailoverReasonTargetChanged, "", []string{ref.Target})
	}
	// 3. The source (pooled: it is not the server being written).
	var warnings []v1beta1.PlannedFailoverWarning
	src := tm.getSite(ref.Source)
	if src == nil {
		return nil, "", errSiteNotFound
	}
	// A safety-net clear of the source's fence that an answer served
	// before the run's hold may have started can still land: the read
	// below proves the fence only once every such clear has landed
	// (Sol-2). Nothing is written by this attempt; the pass is retried.
	if settled := tm.forwardClearsSettledAt(ref.Source); tm.clock.Now().Before(settled) {
		return nil, "", fmt.Errorf("planned failover: a sidecar of the source %q may still clear its fence until %s",
			ref.Source, settled.UTC().Format(time.RFC3339))
	}
	id, err := readSourceIdentity(ctx, pooledIdentity{src.mysql})
	switch {
	case err != nil && wasWritable:
		// The target already holds the run's own committed writes, so a
		// lost source is no reason to name the source: like an unreadable
		// peer, the run ends PromotedUnconfirmed and names the target.
		return nil, "", refuse(PromoteAborted, v1beta1.PlannedFailoverReasonSourceLost, v1beta1.PlannedFailoverOutcomePromotedUnconfirmed, []string{ref.Source})
	case err != nil:
		// One failed read is no evidence of a lost source (§6.2): retry
		// within the loss window, then roll back with SourceLost, so §9
		// handles the target channel this promotion already removed.
		if !p.lossExpired(p.sourceLoss, ref.RunID, tm.clock.Now(), time.Time{}) {
			return nil, "", fmt.Errorf("planned failover: the source %q did not answer at the pre-write gate: %w", ref.Source, err)
		}
		return nil, "", refuse(PromoteAborted, v1beta1.PlannedFailoverReasonSourceLost, "", []string{ref.Source})
	}
	p.lossRecovered(p.sourceLoss, ref.RunID)
	switch {
	case wasWritable && !id.readOnly:
		return nil, "", refuse(PromoteInconsistent, v1beta1.PlannedFailoverReasonForeignWritable, "", []string{ref.Source})
	case wasWritable && sourceAdvancedPast(id, F, U):
		// Both the target (its own writes) and the source (transactions
		// committed after the fence was lifted and set again) hold history
		// the other lacks.
		return nil, "", refuse(PromoteInconsistent, v1beta1.PlannedFailoverReasonForeignWritable, "", []string{ref.Source})
	case wasWritable && (pf.Fence == nil || id.uuid != pf.Fence.SourceServerUUID):
		warnings = append(warnings, v1beta1.PlannedFailoverWarningSourceReplaced)
	case !wasWritable && (!id.superReadOnly || pf.Fence == nil || id.uuid != pf.Fence.SourceServerUUID):
		return nil, "", refuse(PromoteAborted, v1beta1.PlannedFailoverReasonSourceUnfenced, "", []string{ref.Source})
	case !wasWritable && sourceAdvancedPast(id, F, U):
		// The source's fence was lifted and set again after F: promoting a
		// target that holds only F would lose those transactions. Nothing
		// was written to the target; the rollback catches it up.
		return nil, "", refuse(PromoteAborted, v1beta1.PlannedFailoverReasonAuthorityChanged, "", []string{ref.Source})
	}
	// The source passed: it answered read-only with nothing past F. That
	// answer, and the peers' below, are what a later confirmation falls back
	// on for a site that no longer answers (§7.3).
	p.notePeerAnswer(ref.RunID, ref.Source, true)
	// 4. Every other site.
	probes := tm.plannedProbeSites(ctx, ref.Source, ref.Target)
	p.notePeerProbes(ref.RunID, probes)
	v := classifyPlannedPeers(probes)
	p.hooks.yield(YieldGateProbeForSim)
	switch {
	case len(v.writable) > 0 && wasWritable:
		return nil, "", refuse(PromoteInconsistent, v1beta1.PlannedFailoverReasonForeignWritable, "", v.writable)
	case len(v.writable) > 0:
		return nil, "", refuse(PromoteAborted, v1beta1.PlannedFailoverReasonForeignWritable, "", v.writable)
	case len(v.unreadable) > 0 && wasWritable:
		return nil, "", refuse(PromoteAborted, v1beta1.PlannedFailoverReasonPeerUnreadable, v1beta1.PlannedFailoverOutcomePromotedUnconfirmed, v.unreadable)
	case len(v.unreadable) > 0:
		return nil, "", refuse(PromoteAborted, v1beta1.PlannedFailoverReasonPeerUnreadable, "", v.unreadable)
	}
	if len(v.unreadableReaders) > 0 {
		warnings = append(warnings, v1beta1.PlannedFailoverWarningUnreachablePeers)
	}
	return warnings, live.gtidRaw, nil
}

// confirmPlannedPromotion is §7.3: every check live, on the session that
// was written and on the other sites.
//
// A site that answers writable (or a source that answers with transactions
// past F) is a second writer: Inconsistent. A read-only reader that does
// not answer is allowed, with the warning UnreachablePeers (§4.1). The
// source, or a primary-candidate or dr-only peer, that does not answer is
// judged by the last answer this process read from it for the run, at the
// pre-write gate or since (peerAnswers):
//   - read-only: the documented residual, "answered read-only at the gate
//     and not at the confirm". The promotion is confirmed with the warning
//     UnreachablePeers;
//   - writable: the run saw a second writer after its own write and now
//     cannot see it (the hold it decided then did not commit, say). It
//     counts as writable still: Inconsistent, a hold. This holds for a
//     reader too;
//   - none: this process never read it for the run. A process that did not
//     pass the gate itself (it found the target already writable, made so
//     by an earlier process's clears or by an external writer) has no
//     evidence that the site is not the writer. Unconfirmed: the run stays
//     Promoting and tries again, and ends PromotedUnconfirmed at the
//     promotion deadline.
func (tm *TopologyManager) confirmPlannedPromotion(ctx context.Context, p *runnerPlannedTopology, ref PlannedRunRef, pf *v1beta1.PlannedFailoverStatus,
	sess mysql.Session, F mysql.GTIDSet, U string) PromoteOutcome {
	out := PromoteOutcome{TargetServerUUID: U, TargetReachable: true, MayHaveWritten: true}
	live, err := readPromotionLive(ctx, sess)
	if err != nil {
		out.Kind, out.Reason, out.TargetReachable = PromoteUnconfirmed, v1beta1.PlannedFailoverReasonPromotionUnconfirmed, false
		return out
	}
	extra := live.gtid.Subtract(F)
	switch {
	case live.readOnly:
		// Re-fenced or restarted after the clear: re-classify next pass.
		out.Kind, out.Reason = PromoteUnconfirmed, v1beta1.PlannedFailoverReasonPromotionUnconfirmed
		return out
	case live.repl != nil || live.replay || !live.gtid.Contains(F) || !ownExtras(extra, U):
		out.Kind, out.Reason = PromoteInconsistent, v1beta1.PlannedFailoverReasonForeignWritable
		return out
	case !strings.EqualFold(live.uuid, U):
		out.Kind, out.Reason = PromoteInconsistent, v1beta1.PlannedFailoverReasonExecuteFailed
		return out
	}
	// lastWritable and neverRead are the promotable sites that did not
	// answer and are not the residual; residual marks one that is.
	var lastWritable, neverRead []string
	residual := false
	unreadable := func(site string) {
		readOnly, known := p.peerAnswerFor(ref.RunID, site)
		switch {
		case !known:
			neverRead = append(neverRead, site)
		case !readOnly:
			lastWritable = append(lastWritable, site)
		default:
			residual = true
		}
	}
	if src := tm.getSite(ref.Source); src != nil {
		id, err := readSourceIdentity(ctx, pooledIdentity{src.mysql})
		switch {
		case err != nil:
			unreadable(ref.Source)
		case !id.readOnly, sourceAdvancedPast(id, F, U):
			// A writable source, or one whose history moved past F after
			// the fence: two sites hold history the other lacks.
			p.notePeerAnswer(ref.RunID, ref.Source, false)
			out.Kind, out.Reason = PromoteInconsistent, v1beta1.PlannedFailoverReasonForeignWritable
			return out
		default:
			p.notePeerAnswer(ref.RunID, ref.Source, true)
			if pf.Fence == nil || id.uuid != pf.Fence.SourceServerUUID {
				out.Warnings = append(out.Warnings, v1beta1.PlannedFailoverWarningSourceReplaced)
			}
		}
	}
	probes := tm.plannedProbeSites(ctx, ref.Source, ref.Target)
	p.notePeerProbes(ref.RunID, probes)
	v := classifyPlannedPeers(probes)
	p.hooks.yield(YieldConfirmProbeForSim)
	if len(v.writable) > 0 {
		out.Kind, out.Reason = PromoteInconsistent, v1beta1.PlannedFailoverReasonForeignWritable
		return out
	}
	for _, site := range v.unreadable {
		unreadable(site)
	}
	for _, site := range v.unreadableReaders {
		// An unreadable reader is allowed (§4.1), but not one this process
		// last read writable: a writable reader blocks like any writer.
		if readOnly, known := p.peerAnswerFor(ref.RunID, site); known && !readOnly {
			lastWritable = append(lastWritable, site)
		}
	}
	switch {
	case len(lastWritable) > 0:
		tm.logger.Warn("planned failover: a site last seen writable did not answer at the confirmation",
			"runId", ref.RunID, "sites", lastWritable)
		out.Kind, out.Reason, out.Sites = PromoteInconsistent, v1beta1.PlannedFailoverReasonForeignWritable, lastWritable
		return out
	case len(neverRead) > 0:
		tm.logger.Warn("planned failover: promotion not confirmed; a site this process has not read did not answer",
			"runId", ref.RunID, "sites", neverRead)
		out.Kind, out.Reason, out.Sites = PromoteUnconfirmed, v1beta1.PlannedFailoverReasonPromotionUnconfirmed, neverRead
		return out
	}
	if residual || len(v.unreadableReaders) > 0 {
		out.Warnings = append(out.Warnings, v1beta1.PlannedFailoverWarningUnreachablePeers)
	}
	out.Kind, out.Reason = PromoteConfirmed, ""
	return out
}
