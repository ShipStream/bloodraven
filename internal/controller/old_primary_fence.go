package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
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
//
// Fence protocol 3 binds that evidence to a pod (issue #389). The first
// rule above keys reports by site, so it cannot tell the old primary's pod
// from its replacement: a replacement's read-only mysqld proves nothing
// about a pod that may still run. Once protocol 3 pods of the old
// primary's site are known, the gate proves the fence from per-pod
// evidence instead (podFenceProofLocked): every pod of the site heard of
// in the window (fenceGateWindow before the demotion, up to now) either
// reported that its mysqld stopped during its termination, or confirmed a
// fence after it learned this very demotion (it echoes the demotion's
// token). A mysqld that starts later boots read-only and is not a writer
// until the operator makes it one. Anything else falls back to the
// deadlines.
const (
	// fenceGateSlack covers scheduling delay and the clock rate difference
	// between the operator and a sidecar over a gate.
	fenceGateSlack = 3 * time.Second
	// demotionIntentMinTTL is the shortest time a published demotion stays
	// valid without the emergency path refreshing it. It exceeds the 30s
	// relay-log drain bound so a demotion does not lapse mid-drain.
	demotionIntentMinTTL = 45 * time.Second
	// maxPodsPerSite bounds the pods the gate tracks per site. A site with
	// more pods heard of in the window counts as one whose pods cannot all
	// be told apart: the pod proof is off for it until they age out.
	maxPodsPerSite = 32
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
	// heard is when the sidecar's latest request arrived.
	heard time.Time
}

// podContact is what the operator knows of one pod's sidecar from the
// protocol 3 reports that named it, its own or relayed by a peer.
//
// Observations carry bounds on when the sidecar confirmed them (at, the
// earliest; seen, the latest). A proof is cleared only by a state that
// does not prove the fence and was confirmed after it for certain (its at
// after the proof's seen), so a request that was sent before the proof but
// arrived after it, or a peer's stale relay, leaves it standing; the
// sidecar repeats a state that really superseded the proof. A failure is
// lifted the same way: only by a proof confirmed after it for certain.
type podContact struct {
	// heard is the latest time the pod was heard of: when its own request
	// arrived, or when a relayed observation of it was confirmed.
	heard time.Time
	// fence is its latest fence observation, own or relayed.
	fence fenceObservation
	// nonProvingAt is the latest lower bound of a confirmed state that does
	// not prove a fence (writable, read-only, failed, or no state yet). A
	// proof confirmed before it for certain no longer holds.
	nonProvingAt time.Time
	// tokenProof is the demotion token the pod's own latest token-bound
	// report echoed with a proving state (tokenState), confirmed at the
	// latest at tokenSeen; empty when there is none. It proves the fence
	// only while it is the current publication's token.
	tokenProof string
	tokenState sidecar.FenceState
	tokenSeen  time.Time
	// terminatedSeen is the latest confirmation of the pod's own report
	// that it received SIGTERM and its mysqld is gone (absent or killed);
	// zero when it has not, or a non-proving state confirmed after it
	// cleared it (a container restart reuses the pod name).
	terminatedSeen time.Time
	// failedSeen and failedAt bound the confirmation of the pod's latest
	// FenceStateFailed (it could neither fence nor kill mysqld); zero when
	// none, or a proof confirmed after it for certain lifted it.
	failedSeen time.Time
	failedAt   time.Time
	// proofAt is the latest lower bound of a proving observation of the
	// pod: a failure confirmed no later than it is ignored.
	proofAt time.Time
	// runningAt is the latest lower bound of an observation whose state
	// says mysqld runs (anything but killed or absent): a proof that
	// mysqld stopped, confirmed before it for certain, no longer says so.
	runningAt time.Time
	// intentSince is the publication of the demotion this pod's sidecar
	// was first served, in its own request, at intentServedAt.
	intentSince    time.Time
	intentServedAt time.Time
	// directHeard is when the pod's own latest request arrived (zero when
	// it was only relayed).
	directHeard time.Time
	// attestableUntil is the latest time a sidecar process of this pod may
	// have told its peers that the operator is down (pod-level
	// sidecarContact.attestableUntil). A process whose every request was
	// answered since it started (SidecarReport.ReachableSinceStart) never
	// did: it adds nothing. sinceStart and processStart describe the
	// process of the latest request (processStart is the start of its run
	// of answered requests plus the request timeout), so the next request
	// can tell a new process of the same pod (a container restart).
	attestableUntil time.Time
	sinceStart      bool
	processStart    time.Time
}

// noteAttestation records the attestation window of the pod's own request
// at now: runStart is the start of the sidecar's run of answered requests
// plus the request timeout (sidecarContact.attestableUntil's formula).
func (p *podContact) noteAttestation(r *sidecar.SidecarReport, runStart time.Time, rtt time.Duration) {
	first := p.directHeard.IsZero()
	if !r.ReachableSinceStart {
		// The run began after a failed request: the process may have
		// reported the operator down until then.
		if runStart.After(p.attestableUntil) {
			p.attestableUntil = runStart
		}
		p.sinceStart, p.processStart = false, runStart
		return
	}
	// The startup request (the safety net's, sent before the monitor's
	// run is seeded) and the monitor's requests of one process differ in
	// run start by the safety net's own bounds: its fence write and its
	// request.
	sameProcess := p.sinceStart && !first && absDuration(runStart.Sub(p.processStart)) <= 2*rtt+sameProcessSlack
	if !first && !sameProcess && runStart.After(p.attestableUntil) {
		// A new process of a pod already heard of (a container restart):
		// the process before it may have reported the operator down at
		// any time up to this one's start.
		p.attestableUntil = runStart
	}
	p.sinceStart, p.processStart = true, runStart
}

// sameProcessSlack bounds the delay between a sidecar's startup request
// and the start of its monitor's run of answered requests: the startup
// safety net's fence write and request (sidecar.SafetyNetMySQLTimeout,
// plus its request timeout), with margin.
const sameProcessSlack = sidecar.SafetyNetMySQLTimeout + 2*time.Second

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

// observe records a fence observation of the pod.
func (p *podContact) observe(obs fenceObservation) {
	if obs.seen.After(p.heard) {
		p.heard = obs.seen
	}
	if !obs.seen.Before(p.fence.seen) {
		p.fence = obs
	}
	if !stopsMySQLD(obs.state) && obs.at.After(p.runningAt) {
		p.runningAt = obs.at
	}
	if obs.state.Proves() {
		if obs.at.After(p.proofAt) {
			p.proofAt = obs.at
		}
		if !p.failedSeen.IsZero() && obs.at.After(p.failedSeen) {
			p.failedSeen, p.failedAt = time.Time{}, time.Time{}
		}
		return
	}
	if obs.at.After(p.nonProvingAt) {
		p.nonProvingAt = obs.at
	}
	// A failure confirmed no later than a proof of the pod was certainly
	// confirmed (a peer's stale relay, a late request) is history the
	// proof superseded, not a new failure.
	if obs.state == sidecar.FenceStateFailed && obs.seen.After(p.failedSeen) && obs.seen.After(p.proofAt) {
		p.failedSeen, p.failedAt = obs.seen, obs.at
	}
	if !p.tokenSeen.IsZero() && obs.at.After(p.tokenSeen) {
		p.tokenProof, p.tokenState, p.tokenSeen = "", "", time.Time{}
	}
	if !p.terminatedSeen.IsZero() && obs.at.After(p.terminatedSeen) {
		p.terminatedSeen = time.Time{}
	}
}

// proofStands reports whether a proof confirmed at the latest at seen is
// not superseded for certain by a non-proving state of the pod.
func (p *podContact) proofStands(seen time.Time) bool {
	return !seen.IsZero() && !p.nonProvingAt.After(seen)
}

// failedAfter reports whether the pod's failure, not lifted, may have been
// confirmed at or after since.
func (p *podContact) failedAfter(since time.Time) bool {
	return !p.failedSeen.IsZero() && !p.failedSeen.Before(since)
}

// demotionIntent is a published demotion: an emergency failover from site is
// under way. since is its publication, refreshed its latest confirmation by
// the emergency path. token identifies the publication on the wire
// (ActiveSiteAnswer.DemoteToken); a new publication gets a new one.
type demotionIntent struct {
	site      string
	since     time.Time
	refreshed time.Time
	token     string
}

// demoteTokenNonce is this operator process's part of every demotion token,
// so a token is never reused by another process.
var demoteTokenNonce = sync.OnceValue(func() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
})

// demoteTokenSeq numbers the publications of this process, so two
// publications at the same instant (a fake clock) still differ.
var demoteTokenSeq atomic.Uint64

// newDemoteToken returns the token of a publication at at: the process
// nonce, a sequence number and the publication time.
func newDemoteToken(at time.Time) string {
	return fmt.Sprintf("%s.%d.%d", demoteTokenNonce(), demoteTokenSeq.Add(1), at.UnixNano())
}

// fenceGate is the operator's side of the protocol. Its own mutex keeps the
// /active-site handler off the topology manager's lock.
type fenceGate struct {
	mu       sync.Mutex
	contacts map[string]*sidecarContact
	// relayed is the latest fence state peers relayed for each site.
	relayed map[string]fenceObservation
	// pods holds each site's protocol 3 pods by name (podContact). Pods
	// not heard of within the gate's window are pruned on access.
	pods map[string]map[string]*podContact
	// legacyHeard is, per site, the latest time a report of that site that
	// names no pod was heard (a sidecar before protocol 3, its own or
	// relayed), or a pod beyond maxPodsPerSite. legacyAnyHeard is the
	// latest request without a report at all (before protocol 2), whose
	// site is unknown. Either in the window turns the pod proof off.
	legacyHeard    map[string]time.Time
	legacyAnyHeard time.Time
	// wake is set when a report may have proven the demoted site's fence;
	// SidecarActiveSite signals the topology manager's wake after it
	// releases mu.
	wake   bool
	intent demotionIntent
	// legacyContactSince records the demotion publication (intent.since)
	// when a pre-protocol-2 /active-site request was served during that
	// demotion, so rolling upgrades fall back to the full lease deadline
	// instead of deadlocking.
	legacyContactSince time.Time
	// failedSince records the demotion publication (intent.since) when a
	// post-demotion FenceStateFailed report that names no pod was observed
	// for intent.site (protocol < 3, or a relay without a pod). It stays
	// for the publication. A protocol 3 pod's failure is the pod's
	// (podContact.failedSeen), lifted by a later proof of that pod.
	failedSince time.Time
	// trackingStart is when this manager started tracking pods. A pod it
	// never heard of may have run before then: the pod proof applies only
	// to publications whose window starts after it.
	trackingStart time.Time
	// waitLogged is the publication and reason of the last gate wait that
	// was logged, so a wait is logged once per change.
	waitLogged string
	// provenLogged is the publication whose proof was last logged, so the
	// gate's two checks in one failover (before and after the relay-log
	// drain) and a later held attempt log it once.
	provenLogged time.Time
}

// fenceProof is the gate's verdict for one old primary.
type fenceProof struct {
	proven bool
	// blocked: the old primary's sidecar reports its fence failed.
	blocked bool
	// retryAt is when the verdict may change without a new report.
	retryAt time.Time
	reason  string
	// mysqldGone: proven by evidence that no mysqld of the old primary's
	// site runs (every pod terminated, killed or absent, per pod), so the
	// failover need not reach the old primary at all.
	mysqldGone bool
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
// emergency failover to candidate. It returns the publication (its since)
// and whether this call made it rather than refreshed an earlier one.
func (tm *TopologyManager) publishDemotion(site, candidate string) (since time.Time, made bool) {
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	tm.mu.RUnlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.currentDemotionLocked(now, active) == site {
		tm.fence.intent.refreshed = now
		return tm.fence.intent.since, false
	}
	tm.fence.intent = demotionIntent{site: site, since: now, refreshed: now, token: newDemoteToken(now)}
	tm.fence.legacyContactSince = time.Time{}
	tm.fence.failedSince = time.Time{}
	tm.resetTokenProofsLocked()
	tm.logger.Warn("emergency failover: demoting the old primary before promoting; its sidecar fences it",
		"oldPrimary", site, "candidate", candidate)
	return now, true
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
	tm.resetTokenProofsLocked()
}

// resetTokenProofsLocked forgets every pod's token-bound proof when a
// publication starts or ends. The token comparison already rejects a
// proof of another publication; this keeps none around. Termination
// reports stay: they are about the pod, not the publication. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) resetTokenProofsLocked() {
	for _, pods := range tm.fence.pods {
		for _, p := range pods {
			p.tokenProof, p.tokenSeen = "", time.Time{}
		}
	}
}

// withdrawDemotion ends a published demotion of site, before the operator
// gives that site its writes back or keeps it as the primary.
func (tm *TopologyManager) withdrawDemotion(site, why string) {
	tm.withdrawDemotionPublishedAt(site, time.Time{}, why)
}

// withdrawDemotionPublishedAt is withdrawDemotion limited to the
// publication made at since (any publication when since is zero).
func (tm *TopologyManager) withdrawDemotionPublishedAt(site string, since time.Time, why string) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.fence.intent.site == "" || tm.fence.intent.site != site {
		return
	}
	if !since.IsZero() && !tm.fence.intent.since.Equal(since) {
		return
	}
	tm.fence.intent = demotionIntent{}
	tm.fence.legacyContactSince = time.Time{}
	tm.fence.failedSince = time.Time{}
	tm.resetTokenProofsLocked()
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
	demote := tm.currentDemotionLocked(now, active)
	answer := sidecar.ActiveSiteAnswer{
		Namespace:  tm.cfg.Namespace,
		Group:      tm.cfg.Name,
		ActiveSite: active,
		Demote:     demote,
		Protocol:   sidecar.FenceProtocol,
	}
	if demote != "" {
		answer.DemoteToken = tm.fence.intent.token
	}
	if known {
		answer.AckTerminated = tm.recordSidecarReportLocked(now, report, demote, knownPeers)
		if demote != "" && report.Protocol < sidecar.FenceProtocolLease && !tm.fence.legacyContactSince.Equal(tm.fence.intent.since) {
			tm.fence.legacyContactSince = tm.fence.intent.since
		}
	} else if report == nil {
		tm.fence.legacyAnyHeard = now
		if demote != "" && !tm.fence.legacyContactSince.Equal(tm.fence.intent.since) {
			tm.fence.legacyContactSince = tm.fence.intent.since
		}
	}
	wake := tm.fence.wake
	tm.fence.wake = false
	tm.fence.mu.Unlock()
	// Signalled after fence.mu is released: the woken decision takes tm.mu
	// and then fence.mu, never the reverse.
	if wake {
		tm.signalFenceWake()
	}
	return answer
}

// recordSidecarReportLocked records one sidecar's report. It returns the
// report's pod when the report is a termination the gate recorded
// (ActiveSiteAnswer.AckTerminated), and sets tm.fence.wake when the report
// may prove the fence of the demoted site.
func (tm *TopologyManager) recordSidecarReportLocked(now time.Time, r *sidecar.SidecarReport, demote string, knownPeers map[string]bool) (ackTerminated string) {
	rtt := tm.cfg.SidecarFence.RequestTimeout()
	if tm.fence.contacts == nil {
		tm.fence.contacts = make(map[string]*sidecarContact)
		tm.fence.relayed = make(map[string]fenceObservation)
	}
	tm.prunePodsLocked(now)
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
	c.heard = now
	if demote != "" && !c.intentSince.Equal(tm.fence.intent.since) {
		c.intentSince = tm.fence.intent.since
		c.intentServedAt = now
		c.intentAttestEnd = c.attestableUntil
	}

	// The pod this request came from, when the sidecar names it.
	var pod *podContact
	if r.Protocol >= sidecar.FenceProtocolPodEvidence && r.Pod != "" {
		pod = tm.podLocked(r.Site, r.Pod, now)
	} else {
		tm.noteLegacyLocked(r.Site, now)
	}
	if pod != nil {
		if now.After(pod.heard) {
			pod.heard = now
		}
		pod.noteAttestation(r, c.attestableUntil, rtt)
		pod.directHeard = now
		if demote != "" && !pod.intentSince.Equal(tm.fence.intent.since) {
			pod.intentSince = tm.fence.intent.since
			pod.intentServedAt = now
		}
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
		obs := fenceObservation{state: r.Fence.State, at: seen.Add(-rtt), seen: seen}
		c.fence = obs
		if pod == nil && demote != "" && r.Site == demote && r.Fence.State == sidecar.FenceStateFailed && !seen.Before(tm.fence.intent.since) {
			tm.fence.failedSince = tm.fence.intent.since
		}
		if pod != nil {
			pod.observe(obs)
			if r.Fence.State.Proves() && pod.proofStands(seen) {
				// A fence the sidecar confirmed after it learned the
				// publication this token names: the token proves the
				// order, with no request-timeout margin.
				if r.DemoteToken != "" {
					pod.tokenProof, pod.tokenState, pod.tokenSeen = r.DemoteToken, r.Fence.State, seen
				}
				// SIGTERM received and mysqld gone: the pod will not run
				// mysqld again.
				if r.Terminating && (r.Fence.State == sidecar.FenceStateAbsent || r.Fence.State == sidecar.FenceStateKilled) {
					if pod.terminatedSeen.IsZero() {
						tm.logger.Info("emergency failover: a sidecar reported its pod's mysqld stopped during termination",
							"site", r.Site, "pod", r.Pod, "fenceState", string(r.Fence.State))
					}
					pod.terminatedSeen = seen
					// The sidecar may stop reporting once acknowledged, so
					// only a termination that also lifted the pod's failure
					// is: otherwise its next reports, confirmed later, do.
					if pod.failedSeen.IsZero() {
						ackTerminated = r.Pod
					}
				}
			}
		}
		if demote != "" && r.Site == demote && r.Fence.State.Proves() {
			tm.fence.wake = true
		}
	} else if pod != nil {
		// A sidecar with no observation of its MySQL yet (a restarted
		// container) proves nothing, and says the pod runs.
		pod.observe(fenceObservation{state: sidecar.FenceStateUnknown, at: now.Add(-rtt), seen: now})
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
		// A relayed observation names the pod. It carries no token and no
		// termination (only the pod's own request does), so it proves the
		// pod's fence by the timestamp rule alone (podFenceProofLocked). It
		// counts the pod as heard of; a state that does not prove the fence
		// clears the pod's proofs only when it was confirmed after them for
		// certain (podContact.observe), so a peer's stale view of a pod that
		// has since exited does not. A failure it relays is the pod's.
		named := r.Protocol >= sidecar.FenceProtocolPodEvidence && p.Pod != ""
		if named {
			if peer := tm.podLocked(p.Site, p.Pod, now); peer != nil {
				peer.observe(obs)
			} else {
				named = false
			}
		} else {
			tm.noteLegacyLocked(p.Site, seen)
		}
		if !named && demote != "" && p.Site == demote && p.Fence.State == sidecar.FenceStateFailed && !seen.Before(tm.fence.intent.since) {
			tm.fence.failedSince = tm.fence.intent.since
		}
		if demote != "" && p.Site == demote && p.Fence.State.Proves() {
			tm.fence.wake = true
		}
	}
	return ackTerminated
}

// fenceGateWindow is how long before a demotion's publication a pod heard
// of still counts as one that may run the old primary's mysqld. A pod not
// heard of since then has not renewed its operator lease within it, and
// no attestation it may have had outlasts it.
func (tm *TopologyManager) fenceGateWindow() time.Duration {
	timing := tm.cfg.SidecarFence
	return timing.LeaseTimeout + timing.AttestationTTL() + fenceGateSlack
}

// podLocked returns site's pod named pod, tracked from now on, or nil when
// the site already has maxPodsPerSite pods (the site then counts as having
// a pod that cannot be told apart). Callers hold tm.fence.mu.
func (tm *TopologyManager) podLocked(site, pod string, now time.Time) *podContact {
	if tm.fence.pods == nil {
		tm.fence.pods = make(map[string]map[string]*podContact)
	}
	pods := tm.fence.pods[site]
	if pods == nil {
		pods = make(map[string]*podContact)
		tm.fence.pods[site] = pods
	}
	p := pods[pod]
	if p == nil {
		if len(pods) >= maxPodsPerSite {
			tm.noteLegacyLocked(site, now)
			return nil
		}
		p = &podContact{}
		pods[pod] = p
	}
	return p
}

// noteLegacyLocked records that a report of site naming no pod was heard
// at t. Callers hold tm.fence.mu.
func (tm *TopologyManager) noteLegacyLocked(site string, t time.Time) {
	if tm.fence.legacyHeard == nil {
		tm.fence.legacyHeard = make(map[string]time.Time)
	}
	if t.After(tm.fence.legacyHeard[site]) {
		tm.fence.legacyHeard[site] = t
	}
}

// prunePodsLocked forgets the pods not heard of within the window: before
// the published demotion's window, or the window before now when none is
// published. Callers hold tm.fence.mu.
func (tm *TopologyManager) prunePodsLocked(now time.Time) {
	from := now
	if in := tm.fence.intent; in.site != "" && in.since.Before(from) {
		from = in.since
	}
	from = from.Add(-tm.fenceGateWindow())
	for site, pods := range tm.fence.pods {
		for name, p := range pods {
			if p.heard.Before(from) {
				delete(pods, name)
			}
		}
		if len(pods) == 0 {
			delete(tm.fence.pods, site)
		}
	}
}

// podVerdict is the gate's per-pod view of the old primary's site under
// one publication (podFenceProofLocked).
type podVerdict struct {
	// known: protocol 3 pods of the site were heard of in the window. The
	// site-keyed proof, failure and deadline are then not used: they
	// cannot tell the pods apart.
	known bool
	// legacy: a report of the site that names no pod was heard in the
	// window, so some pod of it cannot be told apart.
	legacy bool
	// incomplete: the pods heard of may not be all the pods that can run
	// the site's mysqld (podCensusIncompleteLocked).
	incomplete bool
	// failed: a pod in the window reported, after the publication, that
	// it could neither fence nor kill mysqld, and no later proof of the
	// same pod lifted it.
	failed bool
	// proven: known, not legacy, not incomplete, no pod failed, and every
	// pod proves the fence; reason says which pod proves it how. gone:
	// every pod's proof also says its mysqld is not running.
	proven bool
	gone   bool
	reason string
	// why says, when known but not proven, what keeps the pod proof from
	// holding: the census, a pod's failure, or which pod has not proven
	// its fence and how its evidence stands.
	why string
	// pods are the pods heard of in the window, in name order.
	pods []*podContact
}

// podUnprovenWhyLocked says why pod p's evidence does not prove its fence
// under publication in. The text names no time that moves with every
// report: a wait is logged and evented once per reason. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) podUnprovenWhyLocked(name string, p *podContact, in demotionIntent) string {
	switch {
	case !p.terminatedSeen.IsZero() || (p.tokenProof == in.token && in.token != "" && !p.tokenSeen.IsZero()):
		return fmt.Sprintf("pod %s's proof is superseded by a later state that does not prove the fence (latest: %s)", name, stateName(p.fence.state))
	case p.tokenProof != "" && p.tokenProof != in.token:
		return fmt.Sprintf("pod %s echoed the token of another demotion", name)
	case p.fence.state.Proves():
		return fmt.Sprintf("pod %s reports it %s, not confirmed after the demotion by the request timeouts yet", name, p.fence.state)
	default:
		return fmt.Sprintf("pod %s has not proven its fence (it reports %s)", name, stateName(p.fence.state))
	}
}

// stateName is a fence state for a gate reason.
func stateName(s sidecar.FenceState) string {
	if s == sidecar.FenceStateUnknown {
		return "no state"
	}
	return string(s)
}

// podCensusIncompleteLocked reports whether the pods heard of in the window
// starting at from may miss one that runs the site's mysqld at now, and if
// so why ("" when complete).
//
// An old pod the operator has not heard of since from has had no operator
// answer since then, so its lease ran out by lapse = from + request timeout
// + lease timeout. Past its lease its sidecar keeps it writable only while
// every peer reports the operator down for it too (the sidecar's
// attestedLocked), each report lasting AttestationTTL. So it is fenced, for
// good, FenceBudget after the first moment at or after lapse at which one
// peer site has not attested for an AttestationTTL. The census is complete
// when this manager tracked pods for the whole window (trackingStart <=
// from: a pod heard only by its predecessor is unknown to it) and some
// other site of the group proves such a moment before now
// (siteAttestationGapLocked).
//
// This is weaker than requiring every peer to be clear (the old primary
// needs all of them to stay writable), so one restarted or briefly cut-off
// peer no longer forces the lease when another site stayed in touch, and
// it is judged against now, not against from, so a recent attestation
// lapses during the publication instead of holding it to the lease.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) podCensusIncompleteLocked(site string, from, now time.Time) (bool, string) {
	if tm.fence.trackingStart.After(from) {
		return true, fmt.Sprintf("this operator process has tracked pods only since %s, after the window's start %s",
			fmtGateTime(tm.fence.trackingStart), fmtGateTime(from))
	}
	timing := tm.cfg.SidecarFence
	lapse := from.Add(timing.RequestTimeout() + timing.LeaseTimeout)
	var whys []string
	// The sites' names never change after the manager is built, so they
	// are read without tm.mu, which must not be taken under fence.mu.
	for i := range tm.sites {
		name := tm.sites[i].name
		if name == site {
			continue
		}
		why := tm.siteAttestationGapLocked(name, from, lapse, now)
		if why == "" {
			return false, ""
		}
		whys = append(whys, name+": "+why)
	}
	if len(whys) == 0 {
		return true, "no other site can show that it stopped vouching for an operator outage"
	}
	return true, "no other site shows that it stopped vouching for an operator outage (" + strings.Join(whys, "; ") + ")"
}

// siteAttestationGapLocked reports why site cannot show a moment t >= lapse,
// with t + FenceBudget + fenceGateSlack <= now, at which none of its
// sidecars had reported the operator down for an AttestationTTL, while every
// one of them that may still be asked was known to be in touch through t;
// "" when it can.
//
// Each protocol 3 pod of the site heard of in the window counts: one that
// reported its termination is no longer asked, and its last attestation
// window ends at its attestableUntil; a live one must have been heard in
// its own request at or after t. At least one pod must be live. A site
// with no protocol 3 pod in the window, or one that sent a report naming no
// pod in it (protocol < 3), is judged by its site-level contact the same
// way. Callers hold tm.fence.mu.
func (tm *TopologyManager) siteAttestationGapLocked(site string, from, lapse, now time.Time) string {
	timing := tm.cfg.SidecarFence
	ttl := timing.AttestationTTL()
	settle := timing.FenceBudget() + fenceGateSlack
	c := tm.fence.contacts[site]
	var names []string
	for name, p := range tm.fence.pods[site] {
		if !p.heard.Before(from) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	unnamed := !tm.fence.legacyHeard[site].Before(from) || (c != nil && c.protocol < sidecar.FenceProtocolPodEvidence)
	clear := lapse
	if len(names) == 0 || unnamed {
		switch {
		case c == nil:
			return "its sidecar was never heard"
		case c.protocol < sidecar.FenceProtocolLease:
			return fmt.Sprintf("its sidecar speaks fence protocol %d, which says nothing about operator outages", c.protocol)
		}
		if t := c.attestableUntil.Add(ttl); t.After(clear) {
			clear = t
		}
		if c.heard.Before(clear) {
			return fmt.Sprintf("its sidecar (a report naming no pod) may have reported the operator down until %s and was last heard at %s",
				fmtGateTime(c.attestableUntil), fmtGateTime(c.heard))
		}
	}
	live := false
	var lastLive time.Time
	for _, name := range names {
		p := tm.fence.pods[site][name]
		if t := p.attestableUntil.Add(ttl); t.After(clear) {
			clear = t
		}
		if p.proofStands(p.terminatedSeen) {
			continue
		}
		if p.directHeard.IsZero() {
			return fmt.Sprintf("pod %s was heard only through a peer", name)
		}
		if !live || p.directHeard.Before(lastLive) {
			lastLive = p.directHeard
		}
		live = true
	}
	if len(names) > 0 && !live {
		return "no pod of it is in touch (every pod heard of reported its termination)"
	}
	if clear.Add(settle).After(now) {
		for _, name := range names {
			p := tm.fence.pods[site][name]
			if p.attestableUntil.Add(ttl).Equal(clear) {
				return fmt.Sprintf("pod %s may have reported the operator down until %s; an old pod it kept writable is fenced by %s",
					name, fmtGateTime(p.attestableUntil), fmtGateTime(clear.Add(settle)))
			}
		}
		return fmt.Sprintf("an old pod it kept writable is fenced by %s", fmtGateTime(clear.Add(settle)))
	}
	if live && lastLive.Before(clear) {
		for _, name := range names {
			p := tm.fence.pods[site][name]
			if !p.proofStands(p.terminatedSeen) && p.directHeard.Equal(lastLive) {
				return fmt.Sprintf("pod %s was last heard at %s, before %s, and may vouch for an operator outage since", name, fmtGateTime(lastLive), fmtGateTime(clear))
			}
		}
	}
	return ""
}

// fmtGateTime formats a time for a gate reason.
func fmtGateTime(t time.Time) string {
	return t.UTC().Format("15:04:05.000Z")
}

// podFenceProofLocked is the pod proof for site under the publication in:
// every protocol 3 pod of the site heard of in the window (from
// fenceGateWindow before the publication up to now) either reported that
// its mysqld stopped during its termination, or confirmed a fence after it
// learned this publication (its token), or its latest state (own or
// relayed) proves the fence and was confirmed after the publication by the
// request-timeout margin (the site-keyed rule, per pod); none confirmed a
// state that does not prove the fence after its proof for certain, or a
// failure after the publication that no later proof lifted; and the pods
// heard of are all the pods (podCensusIncompleteLocked). Callers hold
// tm.fence.mu.
func (tm *TopologyManager) podFenceProofLocked(site string, in demotionIntent, now time.Time) podVerdict {
	tm.prunePodsLocked(now)
	from := in.since.Add(-tm.fenceGateWindow())
	names := make([]string, 0, len(tm.fence.pods[site]))
	for name, p := range tm.fence.pods[site] {
		if !p.heard.Before(from) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return podVerdict{}
	}
	sort.Strings(names)
	v := podVerdict{known: true, gone: true}
	v.legacy = !tm.fence.legacyHeard[site].Before(from) || !tm.fence.legacyAnyHeard.Before(from)
	var why []string
	if v.legacy {
		why = append(why, "a report of "+site+" naming no pod (a sidecar before fence protocol 3) was heard in the window")
	}
	var censusWhy string
	v.incomplete, censusWhy = tm.podCensusIncompleteLocked(site, from, now)
	if v.incomplete {
		why = append(why, "the pod census may be incomplete: "+censusWhy)
	}
	proven := !v.legacy && !v.incomplete
	var reasons []string
	for _, name := range names {
		p := tm.fence.pods[site][name]
		v.pods = append(v.pods, p)
		if p.failedAfter(in.since) {
			v.failed, proven = true, false
			why = append(why, fmt.Sprintf("pod %s reported a fence failure", name))
			continue
		}
		// Each proof also says whether mysqld is stopped: only when its
		// state is killed or absent and no state saying mysqld runs was
		// confirmed after it for certain (a mysqld that started again).
		switch {
		case p.proofStands(p.terminatedSeen):
			reasons = append(reasons, fmt.Sprintf("its pod %s reported mysqld stopped during its termination", name))
			v.gone = v.gone && !p.runningAt.After(p.terminatedSeen)
		case in.token != "" && p.tokenProof == in.token && p.proofStands(p.tokenSeen):
			reasons = append(reasons, fmt.Sprintf("its sidecar on %s fenced it after the demotion", name))
			v.gone = v.gone && stopsMySQLD(p.tokenState) && !p.runningAt.After(p.tokenSeen)
		case p.fence.state.Proves() && !p.fence.at.Before(in.since):
			// The earlier rule, bound to the pod: its latest state, own or
			// relayed, proves the fence and was confirmed after the
			// publication even at the earliest the request timeouts allow.
			reasons = append(reasons, fmt.Sprintf("its sidecar on %s reports it %s", name, p.fence.state))
			v.gone = v.gone && stopsMySQLD(p.fence.state) && !p.runningAt.After(p.fence.seen)
		default:
			proven = false
			why = append(why, tm.podUnprovenWhyLocked(name, p, in))
		}
	}
	if proven {
		v.proven, v.reason = true, strings.Join(reasons, "; ")
	} else {
		v.why = strings.Join(why, "; ")
	}
	v.gone = v.gone && v.proven
	return v
}

// stopsMySQLD reports whether a proving fence state says mysqld is not
// running: the sidecar killed it, or found none.
func stopsMySQLD(s sidecar.FenceState) bool {
	return s == sidecar.FenceStateKilled || s == sidecar.FenceStateAbsent
}

// servedAt is the "served the demotion itself" deadline's start per pod:
// the latest time a pod in v was served the publication since, when every
// one of them was and no pod of the site goes unnamed; false otherwise. A
// demotion served to a replacement pod says nothing about the pod it
// replaces.
func (v podVerdict) servedAt(since time.Time) (time.Time, bool) {
	if !v.known || v.legacy || v.incomplete {
		return time.Time{}, false
	}
	var last time.Time
	for _, p := range v.pods {
		if !p.intentSince.Equal(since) {
			return time.Time{}, false
		}
		if p.intentServedAt.After(last) {
			last = p.intentServedAt
		}
	}
	return last, true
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

	// Protocol 3: every pod of the site that may run its mysqld proves
	// the fence (podFenceProofLocked).
	pv := tm.podFenceProofLocked(site, in, now)
	if pv.proven {
		return fenceProof{proven: true, reason: pv.reason, mysqldGone: pv.gone}
	}

	// The latest report of the old primary's fence, its own or relayed.
	var latest fenceObservation
	if c := tm.fence.contacts[site]; c != nil {
		latest = c.fence
	}
	if r, ok := tm.fence.relayed[site]; ok && r.seen.After(latest.seen) {
		latest = r
	}
	// Keyed by site, a report cannot tell the old primary's pod from a
	// replacement: it proves the fence only while no protocol 3 pod of
	// the site is known.
	if !pv.known && latest.state.Proves() && !latest.at.Before(since) {
		return fenceProof{proven: true, reason: fmt.Sprintf("its sidecar reports it %s", latest.state)}
	}
	// A failure blocks: a pod's, until a later proof of the same pod lifts
	// it; one that names no pod, for the publication.
	failed := pv.failed || tm.fence.failedSince.Equal(since)
	if !pv.known && latest.state == sidecar.FenceStateFailed && !latest.seen.Before(since) {
		failed = true
	}
	if failed {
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
	// tick before the deadline fires. With protocol 3 pods known, every
	// one of them must have been served (podVerdict.servedAt).
	if pv.known {
		if served, ok := pv.servedAt(since); ok {
			consider(served.Add(2*rtt + budget + timing.CheckInterval))
		}
	} else if c := tm.fence.contacts[site]; c != nil && c.intentSince.Equal(since) && c.protocol >= sidecar.FenceProtocolLease {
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
		writable := latest.state == sidecar.FenceStateWritable && !latest.at.Before(deadline)
		for _, p := range pv.pods {
			if p.fence.state == sidecar.FenceStateWritable && !p.fence.at.Before(deadline) {
				writable = true
			}
		}
		if writable {
			return fenceProof{blocked: true, retryAt: retry,
				reason: "its sidecar still reports it writable past the fence deadline"}
		}
		return fenceProof{proven: true, reason: "its lease has run out and its sidecar must have fenced it or killed mysqld"}
	}
	if deadline.Before(retry) {
		retry = deadline
	}
	reason := fmt.Sprintf("waiting until %s for its sidecar to fence it", deadline.UTC().Format(time.RFC3339))
	if pv.known {
		reason += "; no pod proof: " + pv.why
	}
	return fenceProof{retryAt: retry, reason: reason}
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
//
// gone reports that the gate proved the fence with evidence that no mysqld
// of the old primary's site runs (fenceProof.mysqldGone): the failover
// then sends the old primary nothing (FailoverOptions.OldPrimaryGone), so
// a decision woken by that proof does not spend the old primary's probe
// and fence-write timeouts on a server that is gone or hung.
func (tm *TopologyManager) awaitOldPrimaryFence(oldPrimary, candidate string) (wait, gone bool) {
	if oldPrimary == "" || !tm.fenceGateEnabled() || tm.demotionPending() != oldPrimary {
		return false, false
	}
	tm.publishDemotion(oldPrimary, candidate)
	tm.mu.RLock()
	site := tm.getSite(oldPrimary)
	unreachable := site != nil && site.state == state.StateUnreachable
	tm.mu.RUnlock()
	if !unreachable {
		return false, false
	}
	p := tm.oldPrimaryFenceProof(oldPrimary)
	if p.proven {
		tm.logFenceProven(oldPrimary, candidate, p)
		return false, p.mysqldGone
	}
	tm.logFenceWait(oldPrimary, candidate, p)
	tm.armCrossSiteRetryForAfter(CrossSiteRetryFenceGate, p.retryAt)
	return true, false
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
		} else {
			tm.logFenceProven(oldPrimary, candidate, p)
		}
		return p
	}
}

// logFenceProven logs the gate's proof once per publication of the
// demotion, whichever check found it.
func (tm *TopologyManager) logFenceProven(oldPrimary, candidate string, p fenceProof) {
	tm.fence.mu.Lock()
	since := tm.fence.intent.since
	first := since.IsZero() || !tm.fence.provenLogged.Equal(since)
	tm.fence.provenLogged = since
	tm.fence.mu.Unlock()
	if !first {
		return
	}
	tm.logger.Info("emergency failover: the old primary's fence is proven", "oldPrimary", oldPrimary,
		"candidate", candidate, "proof", p.reason)
}

// signalFenceWake wakes Run for decideOnFenceWake. It never blocks, and
// signals that arrive before Run takes the last one coalesce into it.
func (tm *TopologyManager) signalFenceWake() {
	select {
	case tm.fenceWake <- struct{}{}:
	default:
	}
}

// decideOnFenceWake runs the emergency decision the fence gate holds back,
// as soon as a sidecar's report proves the old primary's fence, instead of
// at the next poll. It acts only when the cross-site retry was last armed
// by the gate, a demotion is published and the gate now proves it. It then
// polls at once, without the retry's time bound, which the proof
// supersedes, and without probing the old primary: it is Unreachable
// already, and probing it again can cost a full probe timeout on a hung
// server. Every other site is probed as in any poll, so the decision rests
// on a fresh observation (a claim also needs one after the held attempt),
// and every guard of the retry still applies. It reports whether it polled.
func (tm *TopologyManager) decideOnFenceWake(ctx context.Context) bool {
	site := tm.demotionPending()
	if site == "" {
		return false
	}
	tm.mu.RLock()
	armed := tm.crossSiteRetry && tm.crossSiteRetryReason == CrossSiteRetryFenceGate
	tm.mu.RUnlock()
	if !armed || !tm.oldPrimaryFenceProof(site).proven {
		return false
	}
	tm.logger.Info("emergency failover: a sidecar report proved the old primary's fence; deciding now",
		"oldPrimary", site)
	tm.pollWith(ctx, pollOptions{backoff: true, skipProbe: site, retryNow: true})
	return true
}

// ServeFenceWakeForSim takes a pending fence-gate wake, if any, and runs
// what Run runs for it (decideOnFenceWake). The deterministic simulation
// drives Poll itself instead of Run and calls this at a fixed point of
// each step. It reports whether the woken decision ran.
func (tm *TopologyManager) ServeFenceWakeForSim(ctx context.Context) bool {
	select {
	case <-tm.fenceWake:
		return tm.decideOnFenceWake(ctx)
	default:
		return false
	}
}

// earlyDemotion returns FailoverOptions.OnOldPrimaryProbeFailed and
// OnOldPrimaryFenced for one emergency failover attempt from oldPrimary,
// nil when the gate is disabled.
//
// The first publishes the demotion as soon as the fence's first probe
// fails, instead of after the fence write fails too, when the topology
// manager already tracks the old primary as Unreachable: its sidecar then
// starts fencing one fence write earlier (up to a probe timeout, issue
// #389). The second withdraws that publication when the operator's own
// fence holds after all, so the sidecar does not kill a mysqld the
// catch-up gate still reads from. It withdraws only the publication this
// attempt made: one an earlier attempt made stands, because the server
// this attempt fenced need not be the pod that publication waits for.
func (tm *TopologyManager) earlyDemotion(oldPrimary, candidate string) (onProbeFailed, onFenced func()) {
	if oldPrimary == "" || !tm.fenceGateEnabled() {
		return nil, nil
	}
	var made time.Time
	onProbeFailed = func() {
		tm.mu.RLock()
		site := tm.getSite(oldPrimary)
		unreachable := site != nil && site.state == state.StateUnreachable
		tm.mu.RUnlock()
		if !unreachable {
			return
		}
		if since, fresh := tm.publishDemotion(oldPrimary, candidate); fresh {
			made = since
		}
	}
	onFenced = func() {
		if !made.IsZero() {
			tm.withdrawDemotionPublishedAt(oldPrimary, made, "the operator fenced the old primary itself")
		}
	}
	return onProbeFailed, onFenced
}
