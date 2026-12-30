package controller

import (
	"slices"
	"time"

	"github.com/shipstream/bloodraven/internal/state"
)

// A projection for one decision, never a second copy of the writer set.
// after is the earliest start of a covering read. An empty pod is a
// site-wide obligation. Only the owner of a durable record can retire it.
type writerObligation struct {
	site, pod string
	after     time.Time
	kind      writerEvidence
	reason    string
}

type writerEvidence uint8

func (tm *TopologyManager) grantObligationLocked(site, pod string, g unrecordedGrant) writerObligation {
	after := tm.grantProofAfterLocked(grantCheck{site: site, grant: g}, pod)
	return writerObligation{site: site, pod: pod, after: after, kind: grantWait, reason: "write grant open"}
}

const (
	recordedWriter writerEvidence = iota
	admittedWriter
	grantWait
	grantStorageWait
	attemptWriter
	failedWriter
	sqlWriter
	trackerWriter
	reportedWriter
	tiedWriter
	flagsWriter
	clearWait
	floorWait
)

// possibleWritersLocked reads the same observations for release decisions
// and proof work. Callers hold mu for reading, then fence.mu. It neither
// latches a proof nor advances the restart floor.
func (tm *TopologyManager) possibleWritersLocked(now time.Time) []writerObligation {
	var out []writerObligation
	add := func(site, pod string, after time.Time, kind writerEvidence, reason string) {
		out = append(out, writerObligation{site: site, pod: pod, after: after, kind: kind, reason: reason})
	}
	w := &tm.fence.writer
	for _, pod := range w.pods {
		if w.site == "" || tm.endedLocked(w.site, pod) {
			continue
		}
		p := tm.fence.releaseProofs[w.site]
		var at time.Time
		if c := tm.fence.pods[w.site][pod]; c != nil {
			at = laterClearTime(c.grantedAt, c.writableSeen)
		}
		at = laterClearTime(at, tm.fence.unaddressedAt[w.site])
		r := p.pods[pod]
		siteProven := !p.provenAt.IsZero() && !p.provenAt.Before(at)
		podProven := pod != "" && !r.writable && !r.probeStart.IsZero() && !r.probeStart.Before(at)
		if siteProven || podProven {
			continue
		}
		add(w.site, pod, at, recordedWriter, "last primary")
	}
	for site, g := range tm.fence.unrecorded {
		if !g.writeAhead {
			// A seed or restore repair is already covered by the writer
			// set. Protect its admission without scheduling retirement.
			if !g.out && !g.taken && !tm.endedLocked(site, g.pod) {
				add(site, g.pod, g.at, admittedWriter, "promotion admitted")
			}
			continue
		}
		_, open := tm.unrecordedGrantLocked(site, now)
		if !open {
			// A permanent end or a fold still has to reach storage.
			// A witnessed lease exclusion is local and never erases a
			// grant from the record by itself.
			if tm.writerDurable() {
				for _, pod := range append(slices.Clone(g.previousPods()), g.pod) {
					if (g.taken || tm.stoppedLocked(site, pod)) && !tm.grantEndStoredLocked(site, pod) {
						add(site, pod, g.at, grantStorageWait, "grant removal not durable")
					}
				}
			}
			continue
		}
		if g.withdrawal != nil {
			add(site, g.pod, g.at, grantStorageWait, "grant withdrawal not durable")
			continue
		}
		// Only a live sender owns admission. A grant restored without
		// that operation is evidence to resolve, even in NoPrimary.
		if !tm.writerDurable() || tm.deploymentUpdateRunning || tm.predecessorUpdateInFlight ||
			tm.deploymentChanging != 0 || tm.plannedClaimHeldLocked() {
			add(site, g.pod, g.at, admittedWriter, "promotion admitted")
		}
		for _, pod := range g.previousPods() {
			out = append(out, tm.grantObligationLocked(site, pod, g))
		}
		out = append(out, tm.grantObligationLocked(site, g.pod, g))
	}
	for _, a := range tm.possibleWriterAttemptsLocked() {
		add(a.Candidate.Site, a.Candidate.DecisionPod, a.AttemptAt, attemptWriter, "promotion attempt unresolved")
	}
	from := now.Add(-tm.fenceGateWindowLocked())
	contact := func(site, pod string, c *podContact) {
		if tm.stoppedLocked(site, pod) {
			return
		}
		if !c.failedSeen.IsZero() {
			add(site, pod, c.failedSeen, failedWriter, "fence failed")
		}
		if c.writableSeen.IsZero() || c.writableSeen.Before(from) || c.writableSeen.Before(c.notWritableSeen) {
			return
		}
		kind := reportedWriter
		if c.writableSeen.Equal(c.notWritableSeen) {
			kind = tiedWriter
		}
		add(site, pod, c.writableSeen, kind, "writable observation")
	}
	for site, pods := range tm.fence.pods {
		for name, c := range pods {
			contact(site, name, c)
		}
	}
	for site, c := range tm.fence.noPod {
		contact(site, "", c)
	}
	for site, at := range tm.fence.flagsWritable {
		s := tm.getSite(site)
		if !at.Before(from) && (s == nil || !at.Before(s.lastSeen)) {
			add(site, "", at, flagsWriter, "flags writable")
		}
	}
	floor := tm.clearFloorLocked()
	for i := range tm.sites {
		s := &tm.sites[i]
		site := s.name
		if s.state == state.StateWritable && !tm.stoppedLocked(site, s.writablePod) {
			add(site, s.writablePod, s.lastSeen, trackerWriter, "writable tracker")
		}
		if s.lastAnswerWritable && !s.lastSeen.IsZero() && !s.lastSeen.Before(from) && !tm.stoppedLocked(site, s.polledPod) {
			add(site, s.polledPod, s.lastSeen, trackerWriter, "writable probe")
		}
		p := tm.fence.releaseProofs[site]
		if p.mysqldGone {
			continue
		}
		if !p.anonymousWritable.IsZero() {
			add(site, "", p.anonymousWritable, sqlWriter, "unidentified writer needs site proof")
		}
		needFloor := !p.floorDone && (p.reached || !tm.peerAnswerDeadlineLocked(site).IsZero()) && p.provenAt.Before(floor) && tm.floorAppliesLocked(s, p)
		if needFloor && !p.listed {
			add(site, "", floor, floorWait, "no pod listing")
		}
		if failed, _ := tm.failedLocked(site); failed {
			for k, e := range tm.fence.ended {
				if k.site == site && e.reason == endedLeaseExpired && p.provenAt.Before(e.clear.until) {
					add(site, k.pod, e.clear.until, clearWait, "fence failure invalidates lease expiry")
				}
			}
		}
		if !p.compactedUntil.IsZero() {
			add(site, "*", p.compactedUntil, clearWait, "site-wide proof required")
			if p.compactedWritable {
				add(site, "*", p.compactedUntil, sqlWriter, "site-wide proof required")
			}
		}
		for pod, r := range p.pods {
			if tm.stoppedLocked(site, pod) {
				continue
			}
			if r.writable {
				add(site, pod, r.probeStart, sqlWriter, "last read writable")
			}
			missing := !r.until.IsZero() && !tm.leaseCoversLocked(site, pod, r.until)
			missingFloor := needFloor && tm.missingFloorReadLocked(site, pod, r, floor)
			if !missing && !missingFloor {
				continue
			}
			reason := "no read since floor"
			switch {
			case r.writable:
				reason = "last read writable"
			case tm.fenceFailedLocked(podKey{site, pod}):
				reason = "fence failed"
			case missing && now.Before(r.until):
				reason = "answer deadline pending"
			case missing:
				reason = "no read-only proof since answer deadline"
			}
			if missing {
				add(site, pod, r.until, clearWait, reason)
			}
			if missingFloor {
				add(site, pod, floor, floorWait, reason)
			}
		}
	}
	return out
}

// A refusal that fenced a particular server supersedes its older
// tracker and tied observation only. Never suppress a positive read
// attributed to a different pod or an unidentified server.
func writableSites(entries []writerObligation, grant string, except ...string) []string {
	var sites []string
	for _, e := range entries {
		if e.site == grant || slices.Contains(except, e.site) {
			continue
		}
		switch e.kind {
		case trackerWriter, tiedWriter:
			if e.pod != "" && slices.Contains(except, e.site+"/"+e.pod) {
				continue
			}
		case sqlWriter, reportedWriter, flagsWriter:
		default:
			continue
		}
		sites = append(sites, e.site)
	}
	slices.Sort(sites)
	return slices.Compact(sites)
}
