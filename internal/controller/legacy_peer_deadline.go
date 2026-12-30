package controller

import (
	"slices"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Both the emergency gate and recovery after a peer replacement must
// allow the last answer in flight, the longest lease and the fence itself.
func fenceLeaseDeadline(at time.Time, timing sidecar.FenceTiming) time.Time {
	return at.Add(timing.RequestTimeout() + timing.LeaseTimeout + timing.FenceBudget() + fenceGateSlack)
}

// A time bound never resolves a promotion attempt. Check the current
// records as well as the gate's view of a session that outlived KILL.
// Callers hold mu for reading and fence.mu throughout the decision.
func (tm *TopologyManager) legacyAttemptOpenLocked() bool {
	return tm.attempt.restoreErr != nil || tm.fence.attemptsUnread ||
		len(tm.possibleWriterAttemptsLocked()) != 0 || len(tm.fence.attemptCandidatePods) != 0
}

func (tm *TopologyManager) legacyPodDeadlineLocked(k podKey, h *fenceHold, after time.Time) time.Time {
	start := laterClearTime(h.added, tm.fence.unaddressedAt[k.site])
	if c := tm.fence.pods[k.site][k.pod]; c != nil {
		start = laterClearTime(start, c.grantedAt)
		start = laterClearTime(start, c.heard)
		start = laterClearTime(start, c.writableSeen)
	}
	r := tm.fence.releaseProofs[k.site].pods[k.pod]
	if r.writable {
		start = laterClearTime(start, r.probeStart)
	}
	// An addressed clear can land even after the answer was sent.
	start = laterClearTime(start, r.until)
	return fenceLeaseDeadline(laterClearTime(start, after), tm.maxTimingLocked())
}

// legacyPeerCoveredLocked is the per-obligation legacy exit. A caller
// granting writes must label the grant. Never turn this into a site proof, mark
// the pod stopped, or settle a floor on this basis. The next decision
// must check the publication, pod identity, deadline and failures anew.
func (tm *TopologyManager) legacyPeerCoveredLocked(e writerObligation) bool {
	if !tm.legacyPossibleLocked() || e.pod == "" || e.pod == "*" {
		return false
	}
	k := podKey{e.site, e.pod}
	v := tm.fence.podLookups[k]
	if e.kind == grantWait {
		g := tm.fence.unrecorded[e.site]
		// A plain SQL SET can outlive both its connection and the
		// operator. Neither a lease nor NotFound bounds a missing reply.
		if tm.fence.writer.foreign || !tm.writerDurable() || !g.writeAhead || g.taken || g.withdrawal != nil ||
			g.siteWide() || !g.clearsAcknowledged() || e.pod != g.pod || v.uid != g.sender.uid ||
			tm.clock.Since(v.gone) > tm.cfg.PollIntervalDuration() {
			return false
		}
	}
	h := tm.fence.holds[e.site]
	if h == nil || !h.evidence || v.uid == "" || v.listed || v.conflict || v.gone.IsZero() || v.token != h.token {
		return false
	}
	if m := tm.fence.intent.member(e.site); m != nil && m.token != h.token {
		return false
	}
	if failed, _ := tm.failedLocked(e.site); failed || tm.legacyAttemptOpenLocked() {
		return false
	}
	// Keep the emergency gate's veto even if this peer has a later
	// deadline. A fresh publication can start over on a subsequent poll.
	timing := tm.maxTimingLocked()
	if tm.writableSinceLocked(e.site, fenceLeaseDeadline(h.added, timing)) {
		return false
	}
	if end, ok := tm.attemptSessionsEndedByLocked(e.site, timing); !ok || v.gone.Before(end) {
		return false
	}
	return !v.gone.Before(tm.legacyPodDeadlineLocked(k, h, e.after))
}

// Only the specific, read-only replacement may use this exception.
// The gate checks the original pod's UID and all deadlines afresh.
func (tm *TopologyManager) legacyReplacementLocked(site, pod string) bool {
	g := tm.fence.unrecorded[site]
	s := tm.getSite(site)
	return g.clearsAcknowledged() && pod != "" && pod != g.pod && s != nil && s.polledPod == pod &&
		!s.probeFailed && !s.lastAnswerWritable && tm.legacyPeerCoveredLocked(tm.grantObligationLocked(site, g.pod, g))
}

func (tm *TopologyManager) admitLegacyCandidate(site, pod string) error {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	now := tm.clock.Now()
	if tm.stopped.Load() || !tm.legacyReplacementLocked(site, pod) ||
		!tm.candidatePodCheckLocked(site, pod, tm.lastPrimarySite, tm.lastPrimaryPod, now, false).legacyGrant {
		return &OldPrimaryFenceUnprovenError{Reason: "the candidate's earlier write grant is no longer covered", RetryAt: now.Add(tm.cfg.PollIntervalDuration())}
	}
	tm.withdrawDemotionLocked(site, "the site is being promoted")
	tm.endHoldLocked(site, "the site is being promoted")
	return nil
}

// An update can roll followers under a labelled-deadline proof. It
// cannot use that proof to hand off the primary. Called under mu.
func (tm *TopologyManager) updateGrantRestrictionLocked(active string) (followersOnly, blocked bool) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	for _, site := range tm.unrecordedGrantSitesLocked(tm.clock.Now()) {
		s := tm.getSite(site)
		if site == active || s == nil || !tm.legacyReplacementLocked(site, s.polledPod) {
			return false, true
		}
		followersOnly = true
	}
	return followersOnly, false
}

// Apply a conditional exception only to a grant that can report it.
// Anonymous observations, the active tracker, failures, attempts and
// fresh reports keep their ordinary force.
func (tm *TopologyManager) legacyReleaseLocked(entries []writerObligation, grant, skip string) ([]writerObligation, []string) {
	if !tm.legacyPossibleLocked() {
		return entries, nil
	}
	kept := entries[:0]
	var peers []string
	for _, e := range entries {
		switch e.kind {
		case floorWait, clearWait, sqlWriter, grantWait:
			// The current server of a granted site must still participate
			// in the pinned peer checks, even during a clone.
			if e.site != grant && (e.kind != grantWait || e.site != skip) && tm.legacyPeerCoveredLocked(e) {
				peers = append(peers, e.site+"/"+e.pod)
				continue
			}
		}
		kept = append(kept, e)
	}
	slices.Sort(peers)
	return kept, slices.Compact(peers)
}

// LegacyReassertion records the authorization itself. The actionable
// name can reach a sidecar even if the following SQL clear fails.
type LegacyReassertion struct {
	Seq                    uint64
	Site, Authority, Peers string
}

func (tm *TopologyManager) recordLegacyReassertion(site, authority string, peers []string) {
	names := strings.Join(peers, ", ")
	tm.mu.Lock()
	var seq uint64
	if prev := tm.legacyReassert; prev != nil {
		seq = prev.Seq
	}
	tm.legacyReassert = &LegacyReassertion{Seq: seq + 1, Site: site, Authority: authority, Peers: names}
	tm.statusRefreshRequested = true
	tm.mu.Unlock()
	tm.logger.Warn("primary re-assert authorized at the legacy deadline without a lease proof", "site", site, "authority", authority, "peers", names, "path", legacyPathDeadline)
}
