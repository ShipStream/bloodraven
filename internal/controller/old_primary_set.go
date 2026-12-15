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
//   - every member of the published demotion: its failover is under way,
//     and a member stays a suspect until it is proven or withdrawn, even
//     once it reads read-only (a split-brain loser the policy fenced, V7);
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
// the target, the last primary, the last active site, then the rest in
// declared order.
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
	tm.fence.mu.Lock()
	members := tm.currentDemotionLocked(tm.clock.Now(), tm.effectiveActiveSiteLocked())
	names := make([]string, len(members))
	for i, m := range members {
		names[i] = m.site
	}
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
