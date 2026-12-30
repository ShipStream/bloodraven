package controller

import (
	"context"
	"slices"
	"time"

	"github.com/shipstream/bloodraven/internal/state"
)

// An operation and outstanding evidence can require the same publication.
// The operation may finish first. No proof depends on its owner surviving.
type writerProofWork struct {
	site  string
	token string
	after time.Time
	// A token learned before the deadline cannot attest that a later
	// safety-net clear failed to land.
	clearBound time.Time
	pin        bool
	publish    bool
	grant      bool // an open grant needs a verified pin and a durable write
	local      bool // verify the authority's siblings without demoting it
	siteProof  bool // independent evidence also needs a member verdict
}

// Both the recovery poll and checkPrimaryReassert select authority
// under mu and fence.mu. A group restored in NoPrimary may know only
// lastPrimary.
func (tm *TopologyManager) reassertAuthorityLocked() (target, authority string, named, restoreSeed bool) {
	switch {
	case tm.legacyGrantReplacedLocked():
		// An unconfirmed promotion can name the missing grant's site
		// without ever making it the recorded writer. Prove that peer
		// for a lift of the last primary. Never give its replacement
		// the original pod's authority.
		return tm.lastPrimarySite, "lastPrimary", false, false
	case tm.lastFailoverTarget != "":
		return tm.lastFailoverTarget, "lastFailoverTarget", true, false
	case tm.autoBootstrapSuppressed && tm.initRestoreSeed != "":
		return tm.initRestoreSeed, "initFromBackupRestoreSeed", true, true
	case tm.lastActiveSite != "":
		return tm.lastActiveSite, "lastActiveSite", tm.lastActiveSiteNamed, false
	default:
		return tm.lastPrimarySite, "lastPrimary", false, false
	}
}

// This selects a site to prove, never permission to lift. The original
// pod still needs an authoritative lookup under an evidence demotion,
// and the last primary must pass the ordinary pinned and GTID checks.
func (tm *TopologyManager) legacyGrantReplacedLocked() bool {
	site, primary := tm.lastFailoverTarget, tm.lastPrimarySite
	if site == "" || primary == "" || primary == site || tm.fence.writer.site != primary ||
		tm.fence.writer.foreign || !tm.writerDurable() || tm.autoBootstrapSuppressed || !tm.legacyPossibleLocked() ||
		(tm.lastActiveSite != "" && tm.lastActiveSite != primary) {
		return false
	}
	g := tm.fence.unrecorded[site]
	if !g.writeAhead || g.taken || g.withdrawal != nil || g.siteWide() || !g.clearsAcknowledged() {
		return false
	}
	s := tm.getSite(site)
	v := tm.fence.podLookups[podKey{site, g.pod}]
	return s != nil && s.state == state.StateReadOnly && !s.probeFailed && s.polledPod != "" && s.polledPod != g.pod &&
		!v.listed && !v.conflict && v.uid == g.sender.uid && !tm.stoppedLocked(site, g.pod)
}

func (tm *TopologyManager) proofAuthorityLocked() string {
	if active := tm.effectiveActiveSiteLocked(); active != "" {
		return active
	}
	if tm.awaitingPrimaryObservation {
		return ""
	}
	site, _, _, _ := tm.reassertAuthorityLocked()
	return site
}

// The writer, a newly observed writer still being classified, and any
// admitted target keep their authority. In particular, an attempt whose
// outcome is unknown has its own session-resolution protocol. Merely
// holding a record for that attempt is not permission to fence it.
func (tm *TopologyManager) proofWorkLocked(now time.Time) []writerProofWork {
	if !tm.fenceGateEnabled() {
		return nil
	}
	authority := tm.proofAuthorityLocked()
	protected := map[string]bool{
		authority:                true,
		tm.promotedSite:          true,
		tm.promotionAwaitingPoll: true,
	}
	recovering := tm.fence.intent.recovering && tm.legacyPossibleLocked()
	// Keep publishing the demotion of an old grant on the candidate
	// until the final pinned check. Live and unresolved senders below
	// retain their independent protection.
	candidate := tm.fence.intent.candidate
	if !recovering && !(tm.legacyPossibleLocked() && tm.fence.unrecorded[candidate].clearsAcknowledged()) {
		protected[tm.fence.intent.candidate] = true
	}
	if b := tm.fence.reassertBarrier; b != nil {
		protected[b.target] = true
	}
	if n := tm.reassertNamed; now.Before(n.until) {
		protected[n.site] = true
	}
	work := make(map[string]writerProofWork)
	for _, e := range tm.possibleWritersLocked(now) {
		switch e.kind {
		case grantWait:
			w := work[e.site]
			w.site, w.grant, w.publish = e.site, true, true
			work[e.site] = w
			continue
		case grantStorageWait:
			// The normal writer flush retries this patch every poll.
			continue
		case admittedWriter, attemptWriter:
			protected[e.site] = true
			continue
		case trackerWriter:
			// A poll is still classifying this answer. Split-brain repair
			// and the emergency gate decide which observed writer to fence.
			protected[e.site] = true
			continue
		case reportedWriter, tiedWriter, flagsWriter:
			if tm.fence.releaseProofs[e.site].provenAt.After(e.after) {
				continue
			}
		}
		w := work[e.site]
		w.site = e.site
		// The startup clock alone must not demote a read-only standby
		// (#425). Keep its full bound on any independently required
		// proof. A missing read or listing becomes actionable at the floor.
		w.publish = w.publish || e.kind != floorWait || !now.Before(e.after)
		w.siteProof = true
		w.after = laterClearTime(w.after, e.after)
		if e.kind == clearWait || e.kind == floorWait {
			w.clearBound = laterClearTime(w.clearBound, e.after)
		}
		// A read can also discover a new writer. Only a named pod
		// can be discharged by it.
		if e.kind != failedWriter {
			w.pin = true
		}
		work[e.site] = w
	}
	var jobs []writerProofWork
	// Iterate in configuration order, independent of Go map order.
	for i := range tm.sites {
		s := &tm.sites[i]
		w, ok := work[s.name]
		if !ok || !w.publish {
			continue
		}
		if protected[s.name] {
			if w.grant && s.name == authority {
				jobs = append(jobs, writerProofWork{site: s.name, grant: true, local: true})
			}
			continue
		}
		if authority == "" && tm.fence.holds[s.name] == nil {
			// The first poll has not classified a writer or established
			// re-assert authority. Never elect a writer by fencing a site.
			continue
		}
		if !recovering && tm.fence.intent.member(s.name) != nil {
			// Emergency demotions already drive their member verdicts.
			continue
		}
		// Only an identified poll can trigger a pin. Grant verification
		// applies the same rule in its worker and publishes the pinned
		// read as release evidence, so it needs no second pin here.
		w.pin = !w.grant && w.pin && s.state == state.StateReadOnly && !s.probeFailed && s.polledPod != "" && !now.Before(w.after)
		jobs = append(jobs, w)
	}
	return jobs
}

// An evidence-only publication has no operation to release it.
func (tm *TopologyManager) beginEvidenceHoldLocked(site string, now time.Time) *fenceHold {
	if tm.fence.holds == nil {
		tm.fence.holds = make(map[string]*fenceHold)
	}
	h := &fenceHold{token: newDemoteToken(now), added: now, evidence: true}
	tm.fence.holds[site] = h
	tm.logger.Info("operator fence hold: the source is demoted while the operator holds its fence", "site", site, "owner", "evidence")
	return h
}

// A continuous publication can use the original clock. A writable
// observation past its lease deadline disproves that bound. Only a new
// token and a complete proof starting now can cover this contradiction.
func (tm *TopologyManager) publishProofLocked(w writerProofWork, now time.Time) {
	h := tm.fence.holds[w.site]
	if h == nil {
		h = tm.beginEvidenceHoldLocked(w.site, now)
		if m := tm.fence.intent.member(w.site); m != nil {
			// The still-published emergency member and the evidence
			// hold are one continuous demotion. Start the recovery
			// clock here and keep serving the same token.
			h.token = m.token
		}
	} else {
		timing := tm.maxTimingLocked()
		deadline := fenceLeaseDeadline(h.added, timing)
		contradicted := !now.Before(deadline) && (tm.writableSinceLocked(w.site, deadline) || !tm.fence.releaseProofs[w.site].anonymousWritable.Before(deadline))
		if contradicted || h.added.Before(w.clearBound) && !now.Before(w.clearBound) {
			tm.resetTokenProofsLocked(w.site)
			h.token, h.added = newDemoteToken(now), now
		}
	}
	h.evidence = true
}

// Reconcile from the current projection each poll. The evidence flag is
// only a demand on the publication, never a cached proof or an exclusion.
func (tm *TopologyManager) reconcileProofsLocked(now time.Time) []writerProofWork {
	tm.currentDemotionLocked(now, tm.effectiveActiveSiteLocked())
	jobs := tm.proofWorkLocked(now)
	for _, h := range tm.fence.holds {
		h.evidence = false
	}
	for i, w := range jobs {
		if w.local {
			continue
		}
		tm.publishProofLocked(w, now)
		jobs[i].token = tm.fence.holds[w.site].token
	}
	for site, h := range tm.fence.holds {
		if h.owner == "" && !h.evidence {
			tm.endHoldLocked(site, "the evidence no longer requires demotion")
		}
	}
	return jobs
}

// driveProofs runs once per poll, including when all sites are read-only.
// Read each eligible peer on one connection outside both locks. A changed
// route cannot retire an older pod. Re-read the whole projection after I/O
// so a withdrawal, handover or admission can supersede this work.
func (tm *TopologyManager) driveProofs(ctx context.Context) {
	jobs := tm.settleHolds()
	if len(jobs) == 0 {
		return
	}
	tm.lookupGoneWitnessPods(ctx)
	for _, w := range jobs {
		if !w.pin || ctx.Err() != nil || tm.stopped.Load() {
			continue
		}
		s := tm.getSite(w.site)
		if s == nil {
			continue
		}
		_ = withMySQLSafetyTimeout(ctx, func(c context.Context) error {
			sess, err := s.mysql.PinSession(c)
			if err != nil {
				return err
			}
			defer func() { _ = sess.Close() }()
			start := tm.clock.Now()
			id, err := probeSessionIdentity(c, sess)
			if err != nil {
				return err
			}
			// Successful reads are evidence even when the earlier decision
			// has lapsed. Publish on the current holder, just as a poll does.
			tm.publishReleaseProbe(w.site, id.probe, id.identified, start)
			return nil
		})
	}
	tm.finishWriterProofs(jobs)
	tm.driveGrantProof(ctx, jobs)
}

func (tm *TopologyManager) finishWriterProofs(jobs []writerProofWork) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.stopped.Load() {
		return
	}
	now := tm.clock.Now()
	for _, w := range tm.reconcileProofsLocked(now) {
		if !w.siteProof || now.Before(w.after) || tm.legacyPossibleLocked() {
			continue
		}
		h := tm.fence.holds[w.site]
		if !slices.ContainsFunc(jobs, func(j writerProofWork) bool { return j.site == w.site && j.token == w.token }) {
			continue
		}
		// A new temporary member consumes only the still-published
		// generation. memberVerdictLocked checks failures, the complete
		// witness population and the heard and unheard pod bounds.
		m := &demotionMember{site: w.site, token: h.token, added: h.added}
		if p := tm.memberVerdictLocked(m, now); p.proven && p.path == "" && !w.grant {
			h.evidence = false
			if h.owner == "" {
				tm.endHoldLocked(w.site, "the gate proved the site fenced")
			}
		}
	}
}

// An operation releasing its own hold cannot withdraw a publication
// that the current evidence still needs. An explicit withdrawal before
// granting writes uses endHoldLocked instead.
func (tm *TopologyManager) releaseHoldLocked(site, why string) {
	h := tm.fence.holds[site]
	if h != nil && h.evidence {
		h.owner, h.running, h.promotionExpires = "", false, time.Time{}
		return
	}
	tm.endHoldLocked(site, why)
}
