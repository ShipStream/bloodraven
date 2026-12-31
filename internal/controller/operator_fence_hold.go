package controller

import (
	"slices"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The operator's own fence holds (N5, V16).
//
// A maintenance handoff or a planned run fences its source itself, with
// super_read_only=ON on a pinned session, and holds that fence until a poll
// observes another site active or the fence is released. From the moment its
// fence succeeded (not before: told it is demoted, the source's sidecar
// must fence within its fence budget or kill mysqld, and the operator's
// own fence may wait longer than that behind a long transaction), the
// source is a member of the published demotion set under a token of its
// own: every /active-site answer lists it in Demotes. Its sidecars then
// behave as for any demotion (internal/sidecar):
//
//   - they renew their lease neither directly nor from a relay (a member
//     never renews), so a stray writable pod of the source site loses its
//     lease like the old primary of an emergency failover;
//   - neither safety net clears the fence (a member stays fenced), so a
//     restarted sidecar of the source cannot undo the operator's fence;
//   - the sidecar fences its MySQL as demoted, which the operator already
//     did.
//
// Until the promotion is recorded the answers still name the source active
// (it is), so nothing else changes for the other sites: a candidate is
// granted nothing by the hold, and records nothing it would not record
// otherwise. From the recorded promotion they name its target
// (effectiveActiveSiteLocked), while the source stays held.
//
// A hold is not an emergency failover. The emergency gate, its suspect set,
// its TTL and its withdrawal of a serving primary never read holds
// (fenceGate.intent holds only the emergency members). An emergency
// publication that adds a held site takes the hold's token and clock, so a
// proof the site's sidecar gave for the hold counts for it.
//
// A hold ends:
//
//   - when a poll observes another site active (settleHolds; the answers
//     settle it too, holdsLocked): the answers name that site, and the held
//     site's sidecars fence on the mismatch anyway. Not an attempt's hold
//     (holdOwnerAttempt): its sidecar may stand in a mismatch episode from
//     before the promotion session opened, which ends nothing again, so
//     only the demotion makes it end the session. A recorded promotion
//     alone does not end the hold of the source it fenced: until a poll has
//     read the sites again the trackers still show the source writable,
//     and the hold is what keeps a restarted sidecar of the source from
//     clearing its fence while the target is writable (fixed review 2,
//     finding 1). The promotion takes the hold over (holdOwnerPromotion), so
//     the operation that fenced the source no longer ends it when it
//     returns;
//   - when the promotion that took the hold over lapses unobserved: a poll
//     after the hold's own expiry, its record's time plus
//     pendingPromotionTTL (at least 30s, and at least two poll intervals
//     plus 10s, so a poll always comes before it), the time the pending
//     promotion stops naming its target. The hold carries that expiry
//     itself (fixed review 3, finding 1): the manager that polls may not
//     be the one that
//     recorded the promotion (a handoff on a retired manager, fenceHolder),
//     so its own pending promotion is no measure of this one.
//     In both cases a standing writable SQL read of the former source
//     keeps its demotion published for a site proof (driveProofs).
//     Polls retry until the read is covered or the source regains
//     authority;
//   - when a promotion of the held site itself is recorded
//     (recordPromotionHolds): it is the authority now;
//   - when the operator withdraws the site's demotion before giving it
//     writes: the handoff's and the planned run's release of their fence,
//     a primary re-assert, a refused emergency failover's release, the
//     emergency candidate (withdraw, then lift: the sidecar's watch takes
//     the withdrawal, and its recheck after a lift asks again);
//   - when its operation returns without a promotion, unless the
//     operation may have made its candidate writable (a handoff whose
//     read_only=OFF was sent and not confirmed): the source then stays a
//     member until the topology settles, which the other rules cover. A
//     handoff that promoted its candidate leaves the hold standing too: the
//     promotion is recorded after the handoff returns;
//   - a primary re-assert's hold of its target (holdOwnerReassert), taken
//     when the lift was deferred after super_read_only was cleared
//     (deferReassertLift), has no operation that ends it: the rules above
//     end it (another site observed active, the next re-assert's
//     withdrawal, a recorded promotion of the target, the emergency
//     candidate's withdrawal);
//   - an unresolved emergency attempt's hold of its candidate
//     (holdOwnerAttempt), taken when the attempt's session stayed listed
//     after the resolution's KILL past attemptSessionStuckBound, ends when
//     a resolution reads the candidate with the session gone, or the
//     attempt resolves or is forgotten (settleAttemptHolds), besides the
//     rules above;
//   - when a planned run's claim is released (not converted to an
//     automation hold: the hold keeps the source fenced until a human
//     acknowledges it) and the run's promotion was not recorded.
//
// A manager replaced inside the process hands its holds to its successor
// (inheritFenceGate), and an operation that still runs on the retired
// manager (an ordered update's handoff) reaches the successor through its
// heir (fenceHolder). A promotion that operation records is pending on the
// successor too (adoptRecordedPromotion), so the successor's answers name
// its target and its polls do not take the fenced source's stale Writable
// tracker as the active site.
//
// A promotion-owned hold and the source's replacement pod (fixed review 3,
// finding 2): right after a handoff the ordered update rolls the source's
// pod. When the replacement starts while the hold still stands (a
// pollInterval longer than the pod's replacement time, or a target the
// polls cannot read, up to the expiry above), its sidecar finds its site
// demoted without a proven fence and arms its watchdog. The booting mysqld
// refuses the fence write, and the sidecar does not kill a mysqld that
// refuses connections (spareRefusedMySQLD in internal/sidecar): it reports
// no proof and fences it once it answers. This hold was once accepted to
// cost one extra kill of the replacement's booting mysqld; that kill no
// longer happens. At the default poll interval the hold ends before the
// replacement starts.

// fenceHold is one held site.
type fenceHold struct {
	token string
	added time.Time
	// owner names the operation that holds it: holdOwnerHandoff,
	// holdOwnerPlanned plus the run's ID, or holdOwnerPromotion once the
	// promotion the operation made is recorded.
	owner string
	// Evidence can require the same token independently of an operation.
	// An empty owner means only evidence is keeping this hold published.
	evidence bool
	// running: the operation still runs. False once it returned and left
	// the site fenced on purpose (see above).
	running bool
	// promotionExpires is set when a recorded promotion takes the hold over
	// (holdOwnerPromotion): when that promotion's pending promotion lapses
	// (the record's time plus pendingPromotionTTL). A poll after
	// it settles the hold if no poll observed another site active before
	// (settleHolds).
	promotionExpires time.Time
}

const (
	holdOwnerHandoff = "handoff"
	holdOwnerPlanned = "planned:"
	// holdOwnerPromotion holds a source whose promotion was recorded
	// (recordPromotionHolds): no operation's end ends it.
	holdOwnerPromotion = "promotion"

	// holdOwnerReassert holds a primary re-assert's target whose lift was
	// deferred after it had cleared super_read_only (deferReassertLift).
	holdOwnerReassert = "reassert"
	// holdOwnerAttempt plus an attempt's id holds the candidate of an
	// unresolved emergency promotion attempt whose session a KILL left
	// listed past attemptSessionStuckBound (attempt_session_stuck.go):
	// no operation ends it; settleAttemptHolds does.
	holdOwnerAttempt = "attempt:"
)

// fenceHolder is the manager that holds this manager's fence gate now: tm,
// or the successor that inherited it (inheritFenceGate), followed to the
// newest one.
func (tm *TopologyManager) fenceHolder() *TopologyManager {
	h := tm
	for i := 0; i < 64; i++ {
		next := h.heir.Load()
		if next == nil || next == h {
			return h
		}
		h = next
	}
	return h
}

// lockFenceHolder is fenceHolder with its fence.mu held. A gate that moves on
// between the two is empty (takeFenceGate) and would say that nothing holds
// writes: the successor is asked then.
func (tm *TopologyManager) lockFenceHolder() *TopologyManager {
	for {
		h := tm.fenceHolder()
		h.fence.mu.Lock()
		if next := h.heir.Load(); next == nil || next == h {
			return h
		}
		h.fence.mu.Unlock()
	}
}

// beginOperatorFenceHold is the maintenance handoff's hook: it holds
// source's fence from the moment the handoff's fence of it succeeded.
func (tm *TopologyManager) beginOperatorFenceHold(source string) {
	tm.beginOperatorFenceHoldFor(source, holdOwnerHandoff)
}

// beginOperatorFenceHoldFor publishes source as a held member of the
// demotion set for owner, or marks a hold it already has as running again,
// and forgets a pod noted for a promotion that was never recorded.
func (tm *TopologyManager) beginOperatorFenceHoldFor(source, owner string) {
	h := tm.fenceHolder()
	h.mu.Lock()
	h.promotedPodNoted = ""
	h.mu.Unlock()
	h = tm.lockFenceHolder()
	now := h.clock.Now()
	defer h.fence.mu.Unlock()
	if h.fence.holds == nil {
		h.fence.holds = make(map[string]*fenceHold)
	}
	if cur := h.fence.holds[source]; cur != nil {
		cur.owner, cur.running = owner, true
		return
	}
	hold := &fenceHold{token: newDemoteToken(now), added: now, owner: owner, running: true}
	if m := h.fence.intent.member(source); m != nil {
		// The site is already demoted by an emergency publication: the
		// hold takes its token, so the sidecar sees one membership.
		hold.token, hold.added = m.token, m.added
	}
	h.fence.holds[source] = hold
	h.logger.Info("operator fence hold: the source is demoted while the operator holds its fence",
		"site", source, "owner", owner)
}

// endOperatorFenceHold is the handoff's hook for the end of its hold on
// source.
func (tm *TopologyManager) endOperatorFenceHold(source string) {
	tm.endOperatorFenceHoldFor(source, holdOwnerHandoff, "the handoff released its fence or ended")
}

// endOperatorFenceHoldFor ends owner's hold on source (any owner's when
// owner is "").
func (tm *TopologyManager) endOperatorFenceHoldFor(source, owner, why string) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	if cur := h.fence.holds[source]; cur != nil && (owner == "" || cur.owner == owner) {
		// This hook also runs immediately before the handoff restores
		// the source. An explicit withdrawal ends this generation.
		h.endHoldLocked(source, why)
	}
}

// leaveOperatorFenceHold marks owner's hold on source as left by an
// operation that returned with the source fenced on purpose: it stands
// until the topology settles.
func (tm *TopologyManager) leaveOperatorFenceHold(source, owner string) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	if cur := h.fence.holds[source]; cur != nil && cur.owner == owner {
		cur.running = false
	}
}

// endOwnerHolds ends every hold owner holds.
func (tm *TopologyManager) endOwnerHolds(owner, why string) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	for site, cur := range h.fence.holds {
		if cur.owner == owner {
			h.releaseHoldLocked(site, why)
		}
	}
}

// leaveOwnerHolds is leaveOperatorFenceHold for every hold owner holds.
func (tm *TopologyManager) leaveOwnerHolds(owner string) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	for _, cur := range h.fence.holds {
		if cur.owner == owner {
			cur.running = false
		}
	}
}

// recordPromotionHolds is a promotion of target that fenced fencedSource
// ("" for none), recorded at now: a hold of target's own fence ends, and
// the hold of fencedSource passes to the promotion, with the promotion's
// expiry, which keeps it until a poll observes another site active, a
// withdrawal before a lift, or a poll after the expiry (settleHolds).
func (tm *TopologyManager) recordPromotionHolds(now time.Time, target, fencedSource string) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	h.endHoldLocked(target, "a promotion of the site was recorded")
	if cur := h.fence.holds[fencedSource]; cur != nil && fencedSource != target {
		cur.owner, cur.running = holdOwnerPromotion, false
		// The longer of the two managers' bounds: the heir polls and
		// answers, and the pending promotion lasts as long on either.
		ttl := tm.pendingPromotionTTL()
		if h != tm && h.pendingPromotionTTL() > ttl {
			ttl = h.pendingPromotionTTL()
		}
		cur.promotionExpires = now.Add(ttl)
	}
}

// settleHolds registers evidence before applying a poll's observation
// to the operations. An active proof keeps the token. The expiry is the
// hold's, not this manager's pending promotion: the promotion may have
// been recorded by a retired manager (fixed review 3, finding 1).
//
// Only a poll lapses a hold, never an answer: with a pollInterval longer
// than the expiry, an answer between the expiry and the next poll would
// otherwise name the fenced source from its tracker (read before its
// fence) without demoting it, and a restarted sidecar of the source would
// clear its fence through its safety net. A poll reads the sites first:
// the first one after a handoff takes an unreadable source as read-only.
// The observation is read under tm.mu with fence.mu taken inside it, the
// lock order of the answers.
func (tm *TopologyManager) settleHolds() []writerProofWork {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.stopped.Load() {
		return nil
	}
	now := tm.clock.Now()
	jobs := tm.reconcileProofsLocked(now)
	tm.holdsLocked(tm.activeSiteLocked(), tm.effectiveActiveSiteLocked())
	for site, cur := range tm.fence.holds {
		if cur.owner == holdOwnerPromotion && now.After(cur.promotionExpires) {
			tm.releaseHoldLocked(site, "the promotion that held it lapsed before a poll observed it")
		}
	}
	return jobs
}

// endHoldLocked unconditionally ends the hold. Callers hold tm.fence.mu.
func (tm *TopologyManager) endHoldLocked(site, why string) {
	if tm.fence.holds[site] == nil {
		return
	}
	delete(tm.fence.holds, site)
	tm.logger.Info("operator fence hold ended", "site", site, "reason", why)
}

// An evidence-only demotion ends when the site is named, or a poll
// observes the writer while its unnamed grant still prevents publishing
// that identity. An operation's hold of a different
// site still needs the poll to observe the writer. An attempt's hold is
// not ended here: it stands for a session the resolution read alive, which
// another site's writes say nothing of, and settleAttemptHolds alone ends
// it. Callers hold tm.fence.mu.
func (tm *TopologyManager) holdsLocked(observed, protected string) []string {
	if len(tm.fence.holds) == 0 {
		return nil
	}
	sites := make([]string, 0, len(tm.fence.holds))
	for site, cur := range tm.fence.holds {
		if cur.owner != "" && observed != "" && observed != site && !strings.HasPrefix(cur.owner, holdOwnerAttempt) {
			tm.releaseHoldLocked(site, "another site is the active site")
		}
		// Releasing the operation may have left only its evidence.
		if cur.owner == "" && protected == site {
			tm.endHoldLocked(site, "the source is active again")
		}
		if tm.fence.holds[site] == nil {
			continue
		}
		sites = append(sites, site)
	}
	slices.Sort(sites)
	return sites
}

// heldSite reports whether the operator holds site's fence.
func (tm *TopologyManager) heldSite(site string) bool {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	_, ok := h.fence.holds[site]
	return ok
}

// safetyNetClearBound is how long after the operator answered a sidecar
// that had observed nothing of its MySQL yet (a startup request: its safety
// net clears the fence on an answer naming its own site and pod, and not
// demoting it) that clear may still land: the request's timeout (the
// sidecar abandons an answer later than that), the clear's own statement
// timeout, and the gate's slack.
func (tm *TopologyManager) safetyNetClearBound() time.Duration {
	rtt := tm.cfg.SidecarFence.RequestTimeout()
	if rtt < sidecar.StartupRequestTimeout {
		rtt = sidecar.StartupRequestTimeout
	}
	return rtt + sidecar.SafetyNetMySQLTimeout + fenceGateSlack
}

// safetyNetClears reports whether answer lets a sidecar of site, on pod,
// clear its fence through a safety net (internal/sidecar's rule): it names
// the site active and that pod (or none), and does not demote the site.
func safetyNetClears(a sidecar.ActiveSiteAnswer, site, pod string) bool {
	if a.ActiveSite == "" || a.ActiveSite != site {
		return false
	}
	if _, member := a.DemotionOf(site); member {
		return false
	}
	return sidecar.PodMatches(a.ActivePod, pod)
}

// deferredSafetyNetClearBound is safetyNetClearBound for an answer to a
// monitor's request with its deferred safety net armed
// (SidecarReport.SafetyNetPending): the sidecar's own bound on that clear
// (sidecar.DeferredSafetyNetClearBound) and the gate's slack.
func (tm *TopologyManager) deferredSafetyNetClearBound() time.Duration {
	return sidecar.DeferredSafetyNetClearBound + fenceGateSlack
}

// noteSafetyNetAnswerLocked records an answer that may let a sidecar of
// site clear its fence through a safety net: it named site and the
// requester's pod active without demoting the site, and the requester had
// observed nothing of its MySQL yet (a startup request) or had its
// deferred safety net armed. settled is when that clear has landed or been
// abandoned. Callers hold tm.fence.mu.
func (tm *TopologyManager) noteSafetyNetAnswerLocked(site string, settled time.Time) {
	if tm.fence.safetyNetAnswered == nil {
		tm.fence.safetyNetAnswered = make(map[string]time.Time)
	}
	if settled.After(tm.fence.safetyNetAnswered[site]) {
		tm.fence.safetyNetAnswered[site] = settled
	}
}

// sourceClearsSettledAt is when every safety-net clear an answer of this
// gate let a sidecar of site send has landed or been abandoned: a write
// grant also waits for the restart floor (forwardClearsSettledAt). Undo
// of a re-assert needs only actual answers, so it gets the zero time
// when no such answer was served. Answers served
// while site is held demote it, so they let nothing clear.
func (tm *TopologyManager) sourceClearsSettledAt(site string) time.Time {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	return h.fence.safetyNetAnswered[site]
}

func (tm *TopologyManager) maxSafetyNetClearBound() time.Duration {
	return max(tm.safetyNetClearBound(), tm.deferredSafetyNetClearBound())
}

// A new process has no record of the preceding leader's last answers.
// An in-process handover keeps both the coverage start and the answers.
func (tm *TopologyManager) clearFloorLocked() time.Time {
	return tm.fence.createdAt.Add(tm.maxSafetyNetClearBound())
}

func (tm *TopologyManager) safetyNetClearFloor() time.Time {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	return h.clearFloorLocked()
}

// A forward grant waits for startup and armed requests only. Charging
// ordinary monitor ticks here would extend every planned write pause.
func (tm *TopologyManager) forwardClearsSettledAt(site string) time.Time {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	return laterClearTime(h.clearFloorLocked(), h.fence.safetyNetAnswered[site])
}

func laterClearTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func (tm *TopologyManager) peerAnswerDeadlineLocked(site string) time.Time {
	return laterClearTime(tm.fence.peerClearsUntil[site], tm.fence.safetyNetAnswered[site])
}

func (tm *TopologyManager) peerClearsSettledAt(site string) time.Time {
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	answer := h.peerAnswerDeadlineLocked(site)
	if s := h.getSite(site); s != nil && !h.floorAppliesLocked(s, h.fence.releaseProofs[site]) {
		return answer
	}
	return laterClearTime(h.clearFloorLocked(), answer)
}

// A re-assert owns the naming barrier from before it checks the peers'
// deadlines through the lift. Its pointer identifies the owner across a
// handover. Reports and demotions continue while it stands.
type reassertBarrier struct {
	target   string
	approved bool // final peer proof and the name were published together
	// Non-nil when the last primary was selected because the named
	// failover target is an unrecorded grant to a replaced pod.
	replaced *grantSender
}

func (tm *TopologyManager) beginReassertBarrier(target string, replaced *grantSender) *reassertBarrier {
	if tm.predecessorMutating() {
		return nil
	}
	// Lease-only sidecars do not refresh the gate's view of attempts.
	if tm.legacyPossible() {
		tm.refreshAttemptCandidatePods()
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.stopped.Load() || tm.fence.reassertBarrier != nil {
		return nil
	}
	tm.reassertNamed = reassertNaming{}
	b := &reassertBarrier{target: target, replaced: replaced}
	tm.fence.reassertBarrier = b
	// An abandoned emergency can otherwise reserve a peer until the
	// publication TTL, or forever if no sidecar reads a legacy group's
	// answers. All primary candidates now read read-only. Preserve the
	// demotions, but allow the next poll to prove the old candidate and
	// members. Refreshing the emergency restores its reservation.
	if tm.fence.intent.candidate != "" && tm.legacyPossibleLocked() && tm.deploymentChanging == 0 &&
		!tm.promotionUnobservedLocked() && !tm.legacyAttemptOpenLocked() {
		tm.fence.intent.recovering = true
	}
	return b
}

func (tm *TopologyManager) endReassertBarrier(b *reassertBarrier) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	if h.fence.reassertBarrier == b {
		h.fence.reassertBarrier = nil
	}
}

// reassertNaming is a primary re-assert's naming of its target in the
// /active-site answers (TopologyManager.reassertNamed).
type reassertNaming struct {
	site, pod string
	until     time.Time
}

// maxReassertUndoRetries bounds the re-asserts that run inside the failover
// cooldown because a confirmed lift was undone.
const maxReassertUndoRetries = 2

// reassertNameTTL is how long a re-assert's naming of its target stands
// without a poll that observes it: a few polls, and at least the safety
// net's clear bound.
func (tm *TopologyManager) reassertNameTTL() time.Duration {
	ttl := 3*tm.cfg.PollIntervalDuration() + tm.cfg.SidecarFence.RequestTimeout()
	if b := tm.safetyNetClearBound(); ttl < b {
		ttl = b
	}
	return ttl
}

// nameReassertTarget sets up an earlier naming in tests. A live grant
// publishes the name under both locks in finishReassertProof.
func (tm *TopologyManager) nameReassertTarget(site, pod string) {
	now := tm.clock.Now()
	tm.mu.Lock()
	tm.reassertNamed = reassertNaming{site: site, pod: pod, until: now.Add(tm.reassertNameTTL())}
	tm.mu.Unlock()
}

// unnameReassertTarget withdraws the naming of site after its lift failed.
func (tm *TopologyManager) unnameReassertTarget(site string) {
	tm.mu.Lock()
	if tm.reassertNamed.site == site {
		tm.reassertNamed = reassertNaming{}
	}
	tm.mu.Unlock()
}

// reassertNamedLocked returns the re-assert's naming while it stands and no
// site is observed active. Callers hold tm.mu (read).
func (tm *TopologyManager) reassertNamedLocked(active string, now time.Time) (site, pod string) {
	n := tm.reassertNamed
	if active != "" || n.site == "" || !now.Before(n.until) {
		return "", ""
	}
	return n.site, n.pod
}
