package controller

import "github.com/shipstream/bloodraven/internal/state"

// possibleOldPrimaries is the suspect set of an emergency failover to
// candidate (plans/final.md §4.1): every site that may still accept writes
// and must therefore be fenced, or proven fenced, before candidate is
// granted them. It is the deduplicated union, without the candidate, of:
//
//   - the last failover target;
//   - the last unique writable primary (status.fenceGate.lastPrimary),
//     which survives a restart with no failover history and NoPrimary;
//   - the last site this process saw as the unique writable primary;
//   - the candidate of every emergency promotion attempt whose outcome is
//     not proven (emergency_attempt.go): it may have taken the clears;
//   - every member of the published demotion: its failover is under way,
//     and a member stays a suspect until it is proven or withdrawn, even
//     once it reads read-only (a split-brain loser the policy fenced, V7);
//   - every site a planned failover or a maintenance handoff sent its clears
//     to without confirming the promotion (fenceGate.unrecorded);
//   - every site currently Writable;
//   - every promotable site whose state is Unreachable or Unknown: the
//     operator cannot tell it is not writable (a promotion it did not
//     record, a stale target).
//
// A site that was or is a writer is a suspect whatever its role now: a
// partitioned primary whose role a human changed mid-incident (to
// disaster-recovery only, or to a reader) may still accept writes (V12).
// Only the Unreachable or Unknown expansion is limited to promotable
// sites: a reader is never granted writes, so a reader the operator cannot
// reach is no suspect (scenario 58). The order is the catch-up precedence:
// the target, the last primary, the last active site, the attempt
// candidates, then the rest in declared order.
func (tm *TopologyManager) possibleOldPrimaries(candidate string) []string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.possibleOldPrimariesLocked(candidate)
}

// possibleOldPrimariesLocked is possibleOldPrimaries; callers hold tm.mu
// (fence.mu is taken after it).
func (tm *TopologyManager) possibleOldPrimariesLocked(candidate string) []string {
	var out []string
	seen := map[string]bool{candidate: true, "": true}
	add := func(name string, promotableOnly bool) {
		if seen[name] {
			return
		}
		s := tm.getSite(name)
		if s == nil || (promotableOnly && !s.isPromotable()) {
			return
		}
		seen[name] = true
		out = append(out, name)
	}
	add(tm.lastFailoverTarget, false)
	add(tm.lastPrimarySite, false)
	add(tm.lastActiveSite, false)
	// The candidate of an emergency promotion attempt whose outcome is not
	// proven may have taken the clears: it is fenced and proven like any
	// old primary before another site gets writes (emergency_attempt.go).
	for _, a := range tm.possibleWriterAttemptsLocked() {
		add(a.Candidate.Site, false)
	}
	tm.fence.mu.Lock()
	members := tm.currentDemotionLocked(tm.clock.Now(), tm.effectiveActiveSiteLocked())
	names := make([]string, len(members))
	for i, m := range members {
		names[i] = m.site
	}
	names = append(names, tm.unrecordedGrantSitesLocked(tm.clock.Now())...)
	tm.fence.mu.Unlock()
	for _, name := range names {
		add(name, false)
	}
	for i := range tm.sites {
		if tm.sites[i].state == state.StateWritable {
			add(tm.sites[i].name, false)
		}
	}
	for i := range tm.sites {
		switch tm.sites[i].state {
		case state.StateUnreachable, state.StateUnknown:
			add(tm.sites[i].name, true)
		}
	}
	return out
}

// unconfirmedWritableSite returns a site other than candidate that was
// classified ReadOnly and whose latest successful probe answered writable:
// a writer the recovery debounce has not confirmed yet. An emergency
// promotion waits for it to be classified. It is no old primary: a member
// the failover fenced is given its writes back when the catch-up refuses,
// next to an old primary the operator cannot reach. Unreachable sites are
// the fence gate's, and Unknown ones the cross-site matrix's
// (pendingWritable). Callers hold no lock.
func (tm *TopologyManager) unconfirmedWritableSite(candidate string) string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.name != candidate && s.state == state.StateReadOnly && s.lastAnswerWritable {
			return s.name
		}
	}
	return ""
}

// logUnconfirmedWritableDeferred logs an emergency promotion that waits for
// site, which answered writable, to be classified: at INFO once per
// candidate and site, at DEBUG after.
func (tm *TopologyManager) logUnconfirmedWritableDeferred(candidate, site string) {
	tm.fence.mu.Lock()
	if tm.fence.reassertLogged == nil {
		tm.fence.reassertLogged = make(map[string]string)
	}
	slot := "unconfirmedWritable|" + candidate
	first := tm.fence.reassertLogged[slot] != site
	tm.fence.reassertLogged[slot] = site
	tm.fence.mu.Unlock()
	msg := "emergency failover deferred: a site answered writable and is not classified yet"
	if first {
		tm.logger.Info(msg, "candidate", candidate, "site", site)
	} else {
		tm.logger.Debug(msg, "candidate", candidate, "site", site)
	}
}

// endUnconfirmedWritableDeferral forgets the logged deferral of candidate,
// so a later episode logs at INFO again.
func (tm *TopologyManager) endUnconfirmedWritableDeferral(candidate string) {
	tm.fence.mu.Lock()
	delete(tm.fence.reassertLogged, "unconfirmedWritable|"+candidate)
	tm.fence.mu.Unlock()
}
