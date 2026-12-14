package controller

import (
	"fmt"
	"sync"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// The emergency failover gate (issues #316 and #318).
//
// An emergency failover promotes a candidate while the old primary may
// still run: it lost the operator but not its clients (a partition between
// it and the control plane), or its mysqld hangs with statements queued in
// its sockets that run the moment it resumes. When the operator's own
// super_read_only write on the old primary is not confirmed, promoting is
// safe only once the old primary cannot take writes any more: its sidecar
// fenced it or killed its mysqld.
//
// The operator publishes the demotion first, before it promotes anything:
// every /active-site answer demotes the old primary (ActiveSiteAnswer.Demote)
// and every sidecar relays that to its peers. The old primary's sidecar
// fences when it learns it, and otherwise when its operator lease runs
// out. The gate then promotes when one of these holds:
//
//   - the old primary's sidecar reports, directly or through a peer, a fence
//     state that proves it (sidecar.FenceState.Proves) observed after the
//     demotion was published;
//   - the old primary's sidecar was served the demotion: it fences in that
//     tick, so the deadline is that answer plus the sidecar's FenceBudget;
//   - the old primary's lease must have run out: no answer served after the
//     demotion renewed it, so it ran out a lease after the publication (plus
//     the request timeout, the latest the sidecar can have observed an
//     answer). The old primary stays writable past its lease only while
//     every peer attests that the operator is down for it too; a peer that
//     was served the demotion attests no longer, and an attestation it made
//     before lasts AttestationTTL. The operator knows when a peer could last
//     have attested: each request says how long the sidecar's requests have
//     all been answered. Plus FenceBudget.
//
// A sidecar that reports its fence failed (it could neither write
// super_read_only nor kill mysqld) blocks the gate: promoting then would
// leave two writable primaries.
const (
	// fenceGateSlack covers scheduling delay and the clock rate difference
	// between the operator and a sidecar over a gate.
	fenceGateSlack = 3 * time.Second
	// demotionIntentMinTTL is the shortest time a published demotion stays
	// valid without the emergency path refreshing it. It exceeds the 30s
	// relay-log drain bound so a demotion does not lapse mid-drain.
	demotionIntentMinTTL = 45 * time.Second
)

// fenceObservation is a sidecar's fence state and when it was last
// confirmed, on the operator's clock: at is a lower bound (a proof must be
// newer than the demotion by it), seen an upper bound (a reported failure
// blocks the gate if it may be newer than the demotion).
type fenceObservation struct {
	state sidecar.FenceState
	at    time.Time
	seen  time.Time
}

// sidecarContact is what the operator knows of one site's sidecar from the
// /active-site requests it served.
type sidecarContact struct {
	protocol int
	// attestableUntil is the latest time the sidecar may have told its
	// peers it cannot reach the operator: the start of its current run of
	// answered requests (SidecarReport.ReachableForMs), plus the request
	// timeout.
	attestableUntil time.Time
	// intentSince is the publication of the demotion this sidecar was
	// first served at intentServedAt; intentAttestEnd is attestableUntil
	// at that answer. After it the sidecar relays the demotion and no
	// longer attests.
	intentSince     time.Time
	intentServedAt  time.Time
	intentAttestEnd time.Time
	fence           fenceObservation
}

// demotionIntent is a published demotion: an emergency failover from site is
// under way. since is its publication, refreshed its latest confirmation by
// the emergency path.
type demotionIntent struct {
	site      string
	since     time.Time
	refreshed time.Time
}

// fenceGate is the operator's side of the protocol. Its own mutex keeps the
// /active-site handler off the topology manager's lock.
type fenceGate struct {
	mu       sync.Mutex
	contacts map[string]*sidecarContact
	// relayed is the latest fence state peers relayed for each site.
	relayed map[string]fenceObservation
	intent  demotionIntent
	// legacyContactSince records the demotion publication (intent.since)
	// when a pre-protocol-2 /active-site request was served during that
	// demotion, so rolling upgrades fall back to the full lease deadline
	// instead of deadlocking.
	legacyContactSince time.Time
	// failedSince records the demotion publication (intent.since) when a
	// post-demotion FenceStateFailed report was observed for intent.site.
	// It stays sticky until a post-demotion Proves() report supersedes it.
	failedSince time.Time
	// waitLogged is the publication and reason of the last gate wait that
	// was logged, so a wait is logged once per change.
	waitLogged string
}

// fenceProof is the gate's verdict for one old primary.
type fenceProof struct {
	proven bool
	// blocked: the old primary's sidecar reports its fence failed.
	blocked bool
	// retryAt is when the verdict may change without a new report.
	retryAt time.Time
	reason  string
}

func (tm *TopologyManager) fenceGateEnabled() bool {
	return tm.cfg.SidecarFence.LeaseTimeout > 0
}

func (tm *TopologyManager) demotionTTL() time.Duration {
	ttl := 3 * tm.cfg.SidecarFence.CheckInterval
	if p := 3 * tm.cfg.PollIntervalDuration(); p > ttl {
		ttl = p
	}
	ttl += 10 * time.Second
	if ttl < demotionIntentMinTTL {
		ttl = demotionIntentMinTTL
	}
	return ttl
}

// currentDemotionLocked returns the published demotion, or "" when there is
// none: never published, withdrawn, not refreshed within its TTL, or
// overtaken by another active site. An expired demotion is dropped, so the
// next publication starts a new one. Callers hold tm.fence.mu.
func (tm *TopologyManager) currentDemotionLocked(now time.Time, active string) string {
	in := tm.fence.intent
	if in.site == "" {
		return ""
	}
	if now.Sub(in.refreshed) > tm.demotionTTL() || (active != "" && active != in.site) {
		tm.fence.intent = demotionIntent{}
		return ""
	}
	return in.site
}

// publishDemotion publishes, or refreshes, the demotion of site for an
// emergency failover to candidate.
func (tm *TopologyManager) publishDemotion(site, candidate string) {
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	tm.mu.RUnlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.currentDemotionLocked(now, active) == site {
		tm.fence.intent.refreshed = now
		return
	}
	tm.fence.intent = demotionIntent{site: site, since: now, refreshed: now}
	tm.fence.legacyContactSince = time.Time{}
	tm.fence.failedSince = time.Time{}
	tm.logger.Warn("emergency failover: demoting the old primary before promoting; its sidecar fences it",
		"oldPrimary", site, "candidate", candidate)
}

// clearDemotion silently clears a published demotion of site after the
// failover has succeeded (unlike withdrawDemotion, which logs a withdrawal
// without promotion).
func (tm *TopologyManager) clearDemotion(site string) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.fence.intent.site == "" || tm.fence.intent.site != site {
		return
	}
	tm.fence.intent = demotionIntent{}
	tm.fence.legacyContactSince = time.Time{}
	tm.fence.failedSince = time.Time{}
}

// withdrawDemotion ends a published demotion of site, before the operator
// gives that site its writes back or keeps it as the primary.
func (tm *TopologyManager) withdrawDemotion(site, why string) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.fence.intent.site == "" || tm.fence.intent.site != site {
		return
	}
	tm.fence.intent = demotionIntent{}
	tm.fence.legacyContactSince = time.Time{}
	tm.fence.failedSince = time.Time{}
	tm.logger.Info("emergency failover: demotion withdrawn", "site", site, "reason", why)
}

// demotionPending names the site a published demotion applies to.
func (tm *TopologyManager) demotionPending() string {
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	tm.mu.RUnlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	return tm.currentDemotionLocked(now, active)
}

// withdrawDemotionOfServingPrimary ends a demotion once the operator sees
// the demoted site as the group's only writable site again: the failover is
// no longer wanted, and the site keeps its writes. A demoted site its
// sidecar already fenced is not writable, and the failover goes on.
func (tm *TopologyManager) withdrawDemotionOfServingPrimary() {
	site := tm.demotionPending()
	if site == "" {
		return
	}
	tm.mu.RLock()
	writable, others := false, false
	for i := range tm.sites {
		if tm.sites[i].state != state.StateWritable {
			continue
		}
		if tm.sites[i].name == site {
			writable = true
		} else {
			others = true
		}
	}
	tm.mu.RUnlock()
	if writable && !others {
		tm.withdrawDemotion(site, "the site is the only writable site again")
	}
}

// SidecarActiveSite answers a sidecar's /active-site request and records the
// report it carries (nil from a sidecar that predates protocol 2).
func (tm *TopologyManager) SidecarActiveSite(report *sidecar.SidecarReport) sidecar.ActiveSiteAnswer {
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	known := report != nil && tm.getSite(report.Site) != nil
	var knownPeers map[string]bool
	if known && len(report.Peers) > 0 {
		knownPeers = make(map[string]bool, len(report.Peers))
		for _, p := range report.Peers {
			if tm.getSite(p.Site) != nil {
				knownPeers[p.Site] = true
			}
		}
	}
	tm.mu.RUnlock()

	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	demote := tm.currentDemotionLocked(now, active)
	if known {
		tm.recordSidecarReportLocked(now, report, demote, knownPeers)
		if demote != "" && report.Protocol < sidecar.FenceProtocolLease && !tm.fence.legacyContactSince.Equal(tm.fence.intent.since) {
			tm.fence.legacyContactSince = tm.fence.intent.since
		}
	} else if report == nil && demote != "" && !tm.fence.legacyContactSince.Equal(tm.fence.intent.since) {
		tm.fence.legacyContactSince = tm.fence.intent.since
	}
	return sidecar.ActiveSiteAnswer{
		Namespace:  tm.cfg.Namespace,
		Group:      tm.cfg.Name,
		ActiveSite: active,
		Demote:     demote,
		Protocol:   sidecar.FenceProtocol,
	}
}

func (tm *TopologyManager) recordSidecarReportLocked(now time.Time, r *sidecar.SidecarReport, demote string, knownPeers map[string]bool) {
	rtt := tm.cfg.SidecarFence.RequestTimeout()
	if tm.fence.contacts == nil {
		tm.fence.contacts = make(map[string]*sidecarContact)
		tm.fence.relayed = make(map[string]fenceObservation)
	}
	c := tm.fence.contacts[r.Site]
	if c == nil {
		c = &sidecarContact{}
		tm.fence.contacts[r.Site] = c
	}
	// The sidecar reported the operator down to its peers at most until
	// its current run of answered requests began: ReachableForMs before the
	// request was sent, which took at most the request timeout to arrive.
	// Before protocol 2 nothing is known.
	c.attestableUntil = now.Add(rtt)
	if r.Protocol >= sidecar.FenceProtocolLease {
		c.attestableUntil = now.Add(rtt - time.Duration(r.ReachableForMs)*time.Millisecond)
	}
	c.protocol = r.Protocol
	if demote != "" && !c.intentSince.Equal(tm.fence.intent.since) {
		c.intentSince = tm.fence.intent.since
		c.intentServedAt = now
		c.intentAttestEnd = c.attestableUntil
	}
	if r.Fence.State != sidecar.FenceStateUnknown {
		// The state was confirmed AgeMs before the request was sent, and
		// the request took at most the request timeout to arrive.
		age := time.Duration(r.Fence.AgeMs) * time.Millisecond
		if age < 0 {
			age = 0
		}
		seen := now.Add(-age)
		if seen.After(now) {
			seen = now
		}
		c.fence = fenceObservation{state: r.Fence.State, at: seen.Add(-rtt), seen: seen}
		if demote != "" && r.Site == demote && r.Fence.State == sidecar.FenceStateFailed && !seen.Before(tm.fence.intent.since) {
			tm.fence.failedSince = tm.fence.intent.since
		}
	}
	for _, p := range r.Peers {
		if p.Site == r.Site || !knownPeers[p.Site] || p.Fence.State == sidecar.FenceStateUnknown {
			continue
		}
		// Relayed: the peer's own request to this sidecar took at most a
		// request timeout as well.
		age := time.Duration(p.Fence.AgeMs) * time.Millisecond
		if age < 0 {
			age = 0
		}
		seen := now.Add(-age)
		if seen.After(now) {
			seen = now
		}
		obs := fenceObservation{state: p.Fence.State, at: seen.Add(-2 * rtt), seen: seen}
		if prev, ok := tm.fence.relayed[p.Site]; !ok || obs.seen.After(prev.seen) {
			tm.fence.relayed[p.Site] = obs
		}
		if demote != "" && p.Site == demote && p.Fence.State == sidecar.FenceStateFailed && !seen.Before(tm.fence.intent.since) {
			tm.fence.failedSince = tm.fence.intent.since
		}
	}
}

// oldPrimaryFenceProof is the gate's verdict for site, the old primary of
// the published demotion.
func (tm *TopologyManager) oldPrimaryFenceProof(site string) fenceProof {
	now := tm.clock.Now()
	timing := tm.cfg.SidecarFence
	// Decided again every poll: a sidecar's report can prove the fence at
	// any time.
	step := tm.cfg.PollIntervalDuration()
	if step <= 0 {
		step = timing.CheckInterval
	}
	retry := now.Add(step)

	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	in := tm.fence.intent
	if in.site != site {
		return fenceProof{retryAt: retry, reason: "the demotion is not published"}
	}
	since := in.since

	// The latest report of the old primary's fence, its own or relayed.
	var latest fenceObservation
	if c := tm.fence.contacts[site]; c != nil {
		latest = c.fence
	}
	if r, ok := tm.fence.relayed[site]; ok && r.seen.After(latest.seen) {
		latest = r
	}
	if latest.state.Proves() && !latest.at.Before(since) {
		return fenceProof{proven: true, reason: fmt.Sprintf("its sidecar reports it %s", latest.state)}
	}
	if (latest.state == sidecar.FenceStateFailed && !latest.seen.Before(since)) || tm.fence.failedSince.Equal(since) {
		return fenceProof{blocked: true, retryAt: retry,
			reason: "its sidecar reports that it could neither set super_read_only nor kill mysqld"}
	}

	rtt := timing.RequestTimeout()
	budget := timing.FenceBudget() + fenceGateSlack
	var deadline time.Time
	consider := func(t time.Time) {
		if deadline.IsZero() || t.Before(deadline) {
			deadline = t
		}
	}
	// Served the demotion itself: it fences in that tick, plus one check
	// interval so a live sidecar can report FenceStateFailed on its next
	// tick before the deadline fires.
	if c := tm.fence.contacts[site]; c != nil && c.intentSince.Equal(since) && c.protocol >= sidecar.FenceProtocolLease {
		consider(c.intentServedAt.Add(2*rtt + budget + timing.CheckInterval))
	}
	// Its lease ran out, and no peer can keep it writable by attesting.
	var attestEnd time.Time
	for name, c := range tm.fence.contacts {
		if name == site || c.protocol < sidecar.FenceProtocolLease || !c.intentSince.Equal(since) {
			continue
		}
		if attestEnd.IsZero() || c.intentAttestEnd.Before(attestEnd) {
			attestEnd = c.intentAttestEnd
		}
	}
	if !attestEnd.IsZero() {
		leaseEnd := since.Add(rtt + timing.LeaseTimeout)
		if a := attestEnd.Add(timing.AttestationTTL()); a.After(leaseEnd) {
			leaseEnd = a
		}
		consider(leaseEnd.Add(budget))
	}
	// Rolling upgrade fallback: when only pre-protocol-2 sidecars have
	// queried /active-site during this demotion, fall back to the full
	// lease deadline rather than deadlocking (legacy peers never send
	// operator-outage attestations).
	if deadline.IsZero() && tm.fence.legacyContactSince.Equal(since) {
		consider(since.Add(rtt + timing.LeaseTimeout + budget))
	}
	if deadline.IsZero() {
		return fenceProof{retryAt: retry, reason: "no sidecar has received the demotion yet"}
	}
	if !now.Before(deadline) {
		if latest.state == sidecar.FenceStateWritable && !latest.at.Before(deadline) {
			return fenceProof{blocked: true, retryAt: retry,
				reason: "its sidecar still reports it writable past the fence deadline"}
		}
		return fenceProof{proven: true, reason: "its lease has run out and its sidecar must have fenced it or killed mysqld"}
	}
	if deadline.Before(retry) {
		retry = deadline
	}
	return fenceProof{retryAt: retry, reason: fmt.Sprintf("waiting until %s for its sidecar to fence it", deadline.UTC().Format(time.RFC3339))}
}

// logFenceWait logs a gate wait once per publication and reason.
func (tm *TopologyManager) logFenceWait(oldPrimary, candidate string, p fenceProof) {
	tm.fence.mu.Lock()
	key := tm.fence.intent.since.String() + "|" + p.reason
	first := tm.fence.waitLogged != key
	tm.fence.waitLogged = key
	tm.fence.mu.Unlock()
	log := tm.logger.Debug
	if first {
		log = tm.logger.Warn
	}
	if p.blocked {
		log = tm.logger.Error
		if !first {
			log = tm.logger.Debug
		}
	}
	log("emergency failover waits for the old primary's fence",
		"oldPrimary", oldPrimary, "candidate", candidate, "blocked", p.blocked, "reason", p.reason, "retryAt", p.retryAt)
	if !first {
		return
	}
	tm.mu.Lock()
	seq := uint64(1)
	if tm.fenceWait != nil {
		seq = tm.fenceWait.Seq + 1
	}
	tm.fenceWait = &OldPrimaryFenceWait{Seq: seq, Candidate: candidate, OldPrimary: oldPrimary, Reason: p.reason, Blocked: p.blocked}
	tm.mu.Unlock()
	tm.RequestStatusRefresh()
}

// awaitOldPrimaryFence is the gate in the emergency path before anything is
// claimed, once an earlier attempt published the demotion of oldPrimary
// because its fence was not confirmed. While the old primary still does not
// answer, it holds the failover back until the fence is proven, without
// another fence write and claim per poll; it returns true when the failover
// must wait, with the cross-site retry armed for when the verdict may
// change. The first attempt, and any attempt while the old primary answers,
// goes on to the failover: its own fence write either confirms the fence or
// publishes the demotion and asks the same gate (fenceGateFor). An old
// primary that answers the fence is never demoted, so a flapping primary
// keeps the catch-up gate's behaviour.
func (tm *TopologyManager) awaitOldPrimaryFence(oldPrimary, candidate string) bool {
	if oldPrimary == "" || !tm.fenceGateEnabled() || tm.demotionPending() != oldPrimary {
		return false
	}
	tm.publishDemotion(oldPrimary, candidate)
	tm.mu.RLock()
	site := tm.getSite(oldPrimary)
	unreachable := site != nil && site.state == state.StateUnreachable
	tm.mu.RUnlock()
	if !unreachable {
		return false
	}
	p := tm.oldPrimaryFenceProof(oldPrimary)
	if p.proven {
		tm.logger.Info("emergency failover: the old primary's fence is proven", "oldPrimary", oldPrimary,
			"candidate", candidate, "proof", p.reason)
		return false
	}
	tm.logFenceWait(oldPrimary, candidate, p)
	tm.armCrossSiteRetryForAfter(CrossSiteRetryFenceGate, p.retryAt)
	return true
}

// fenceGateFor is FailoverOptions.OldPrimaryFenceGate for an emergency
// failover from oldPrimary, nil when the gate is disabled.
func (tm *TopologyManager) fenceGateFor(oldPrimary, candidate string) func() fenceProof {
	if oldPrimary == "" || !tm.fenceGateEnabled() {
		return nil
	}
	return func() fenceProof {
		tm.publishDemotion(oldPrimary, candidate)
		p := tm.oldPrimaryFenceProof(oldPrimary)
		if !p.proven {
			tm.logFenceWait(oldPrimary, candidate, p)
		}
		return p
	}
}
