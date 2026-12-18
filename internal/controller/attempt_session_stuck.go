package controller

import (
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// An attempt's session that outlives the resolution's KILL (fix round 4).
//
// The resolution of an unresolved emergency promotion attempt KILLs the
// attempt's promotion session and waits killWaitBound for it to leave the
// process list (killAttemptSession). A guarded clear the server evaluated
// before its deadline and then stalled on (a global lock, a long metadata
// lock wait) keeps the session listed after the KILL: MySQL installs every
// value it evaluated before it ends the thread. The attempt then stays
// unresolved, and its candidate a possible writer, for as long as the
// stall lasts. Nothing else ends it: the candidate's sidecar is in
// contact with the operator and not demoted, so it starts no fence
// episode. In a group of two sites no failover elsewhere can be made (the
// old primary is down, the candidate the only other site), so the group
// has no primary until the server finishes the stall on its own, which a
// wedged server may never do. With three sites or more a failover to
// another site can be decided once the cooldown passes: it demotes the
// candidate first (old_primary_set.go), and its fence gate proves the
// candidate fenced only by a pod proof while this state stands (the
// sessions ended by its sidecar under that demotion, or mysqld stopped;
// attemptSessionsEndedByLocked, fix round 5): every time bound (the
// lease, no pod heard, the legacy deadline) assumes a sidecar that ends
// the session, and the operator has just read the session alive. A
// candidate whose sidecar does not run (crash looping, cut off) therefore
// holds that failover until the sidecar runs again, the stall ends, or a
// restart of mysqld ends the session.
//
// So once the session has stayed listed after a KILL for longer than a
// sidecar would wait for it before killing mysqld (attemptSessionStuckBound),
// the operator demotes the candidate: it holds the candidate's fence under
// holdOwnerAttempt plus the attempt's id, and every /active-site answer
// lists the candidate in demotes. The candidate's sidecar learns the
// demotion, which starts a fence episode: it ends the promotion sessions
// (internal/sidecar/promotion_sessions.go), and one that outlives the end's
// bound gets mysqld killed (killForPromotionSessions). The restart ends
// the stalled clear unapplied. The next resolution reads a new boot, so the
// same-boot session check does not apply, and resolves the attempt from
// the flags and the GTID set as usual.
//
// Every hold the attempt already places on the group stays: the candidate
// remains a possible writer until the resolution proves an outcome. The
// demotion only adds the sidecar's episode. It ends (settleAttemptHolds)
// once a resolution reads the candidate with the session gone (a new boot,
// or the stall ended), or the attempt is no longer tracked or has ended;
// a resolution that cannot read the candidate (its restart) keeps it. A
// failover that promotes the candidate later withdraws it as any hold, and
// one elsewhere takes its token. Another site the polls observe as the
// unique writable primary does not end it (holdsLocked, fix round 5,
// codex F7): the observation says nothing of the session, and the
// candidate's sidecar may already stand in a mismatch episode from before
// the session opened, which ends nothing again; only a demotion it has not
// learned yet starts the episode that does.
//
// Cost: a mysqld restart of a candidate whose server is wedged on a lock,
// the case where waiting may never end. A session that clears its stall
// within the bound costs nothing.

// attemptSessionStuckBound is how long the attempt's session may stay
// listed after the resolution's KILL before the operator demotes the
// candidate: the fence budget of the group's sidecars, within which a
// sidecar that must fence ends the promotion sessions or kills mysqld
// (sidecar.FenceTiming.FenceBudget). The one definition of the bound.
func attemptSessionStuckBound(t sidecar.FenceTiming) time.Duration {
	return t.FenceBudget()
}

// attemptSessionStuckBound is the bound for this manager's sidecars.
func (tm *TopologyManager) attemptSessionStuckBound() time.Duration {
	tm.fence.mu.Lock()
	t := tm.maxTimingLocked()
	tm.fence.mu.Unlock()
	return attemptSessionStuckBound(t)
}

// attemptHoldOwner is the hold owner of attempt id's candidate demotion.
func attemptHoldOwner(id string) string { return holdOwnerAttempt + id }

// noteAttemptSessionListed records a resolution that found a's session
// still listed after its KILL. Once it has been so for longer than
// attemptSessionStuckBound the candidate is demoted (and demoted again
// on every later poll it is still so, should another rule have ended the
// hold).
func (tm *TopologyManager) noteAttemptSessionListed(t *trackedAttempt, a EmergencyAttempt) {
	now := tm.clock.Now()
	bound := tm.attemptSessionStuckBound()
	t.mu.Lock()
	if t.sessionListedSince.IsZero() {
		t.sessionListedSince = now
	}
	listedFor := now.Sub(t.sessionListedSince)
	due := listedFor >= bound
	first := due && !t.sessionStuckDemoted
	if due {
		t.sessionStuckDemoted = true
	}
	t.mu.Unlock()
	if !due {
		return
	}
	held := tm.beginAttemptHold(a.Candidate.Site, attemptHoldOwner(a.ID))
	if !first {
		return
	}
	tm.logger.Warn("emergency promotion attempt: demoting the candidate; its session outlived KILL",
		"attempt", a.ID, "candidate", a.Candidate.Site, "connectionID", a.Candidate.ConnID,
		"listedFor", listedFor.Round(time.Millisecond).String(), "bound", bound.String(), "held", held)
	if tm.attempt.recorder != nil && tm.attempt.object != nil {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventFailoverAttemptUnresolved,
			"emergency promotion attempt %s to %s is unresolved: its promotion session %d is still listed %s after KILL; "+
				"%s is demoted so its sidecar ends the session or restarts mysqld",
			a.ID, a.Candidate.Site, a.Candidate.ConnID, listedFor.Round(time.Second), a.Candidate.Site)
	}
}

// renewStuckSessionEvidence applies noteAttemptSessionListed's bound to
// an unresolved attempt whose session a resolution found listed after its
// KILL and none since proved ended, after a resolution that learned
// nothing new of it (the candidate unreachable, a listing that failed):
// the evidence stands, so it ages into the demotion as if read again (fix
// round 6, codex F2). Calling it after a resolution that noted the
// session listed changes nothing.
func (tm *TopologyManager) renewStuckSessionEvidence(t *trackedAttempt) {
	if !t.possibleWriter() {
		return
	}
	t.mu.Lock()
	a, listed := t.a, !t.sessionListedSince.IsZero()
	t.mu.Unlock()
	if listed {
		tm.noteAttemptSessionListed(t, a)
	}
}

// noteAttemptSessionGone records a resolution that proved a's session
// ended (a listing that succeeded without it, or a new boot): the
// demotion, if any, is no longer needed (settleAttemptHolds ends it). A
// resolution that could not reach the candidate or whose listing failed
// proves nothing and keeps the listed state (fix round 6, codex F2).
func (tm *TopologyManager) noteAttemptSessionGone(t *trackedAttempt) {
	t.mu.Lock()
	t.sessionListedSince = time.Time{}
	t.sessionStuckDemoted = false
	t.mu.Unlock()
}

// beginAttemptHold holds site's fence for owner unless another hold of
// site stands (it demotes the site already; this one is taken again on a
// later poll if that one ends first). It reports whether owner holds it.
func (tm *TopologyManager) beginAttemptHold(site, owner string) bool {
	h := tm.fenceHolder()
	now := h.clock.Now()
	h.fence.mu.Lock()
	defer h.fence.mu.Unlock()
	if cur := h.fence.holds[site]; cur != nil {
		return cur.owner == owner
	}
	if h.fence.holds == nil {
		h.fence.holds = make(map[string]*fenceHold)
	}
	hold := &fenceHold{token: newDemoteToken(now), added: now, owner: owner}
	if m := h.fence.intent.member(site); m != nil {
		// An emergency publication demotes the site already: one
		// membership, one token.
		hold.token, hold.added = m.token, m.added
	}
	h.fence.holds[site] = hold
	return true
}

// attemptHoldEndedReason is the reason an attempt hold ends with.
const attemptHoldEndedReason = "the attempt's promotion session is gone or the attempt resolved"

// settleAttemptHolds ends every attempt hold whose attempt is no longer
// tracked, has an outcome, or whose latest resolution that read the
// candidate found its session gone.
func (tm *TopologyManager) settleAttemptHolds() {
	keep := map[string]bool{}
	for _, t := range tm.trackedAttempts() {
		t.mu.Lock()
		if t.sessionStuckDemoted && !t.ended && !t.committed {
			keep[attemptHoldOwner(t.a.ID)] = true
		}
		t.mu.Unlock()
	}
	h := tm.fenceHolder()
	h.fence.mu.Lock()
	defer h.fence.mu.Unlock()
	for site, cur := range h.fence.holds {
		if strings.HasPrefix(cur.owner, holdOwnerAttempt) && !keep[cur.owner] {
			h.endHoldLocked(site, attemptHoldEndedReason)
		}
	}
}

// attemptSessionsListed returns, by candidate site, whether a resolution
// of an attempt whose outcome is unproven found the attempt's session
// still listed after its KILL (or listed, with a listing after the KILL
// failing), on the boot the attempt ran on, and no resolution since proved
// it ended (sessionListedSince), nil when none did. A resolution that
// cannot reach the candidate, or whose listing fails, keeps it.
// The fence gate proves such a candidate only by a pod proof
// (attemptSessionsEndedByLocked): the operator's own evidence says a
// clear the server evaluated in time may still install, whatever time
// has passed, and whether or not the candidate's sidecar runs to end it
// (fix round 5, opus F1). The state is this process's: a new leader
// learns it from its own first resolution that reaches the candidate.
func (tm *TopologyManager) attemptSessionsListed() map[string]bool {
	var out map[string]bool
	for _, t := range tm.trackedAttempts() {
		if !t.possibleWriter() {
			continue
		}
		t.mu.Lock()
		site, listed := t.a.Candidate.Site, !t.sessionListedSince.IsZero()
		t.mu.Unlock()
		if !listed {
			continue
		}
		if out == nil {
			out = make(map[string]bool)
		}
		out[site] = true
	}
	return out
}
