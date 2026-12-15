package controller

import "github.com/shipstream/bloodraven/internal/state"

// possibleOldPrimaries is the suspect set of an emergency failover to
// candidate (plans/final.md §4.1): every site that may still accept writes
// and must therefore be fenced, or proven fenced, before candidate is
// granted them. It is the deduplicated union, without the candidate, of:
//
//   - the last failover target;
//   - every site currently Writable;
//   - the last unique writable primary (status.fenceGate.lastPrimary),
//     which survives a restart with no failover history and NoPrimary;
//   - the last site this process saw as the unique writable primary;
//   - every promotable site whose state is Unreachable or Unknown: the
//     operator cannot tell it is not writable (a promotion it did not
//     record, a stale target).
//
// Readers are never suspects: they are never granted writes, and a
// writable reader is fenced on sight by the non-promotable path. The order
// is the catch-up precedence: the target, the last primary, the last
// active site, then the rest in declared order.
func (tm *TopologyManager) possibleOldPrimaries(candidate string) []string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.possibleOldPrimariesLocked(candidate)
}

// possibleOldPrimariesLocked is possibleOldPrimaries; callers hold tm.mu.
func (tm *TopologyManager) possibleOldPrimariesLocked(candidate string) []string {
	var out []string
	seen := map[string]bool{candidate: true, "": true}
	add := func(name string) {
		if seen[name] {
			return
		}
		s := tm.getSite(name)
		if s == nil || !s.isPromotable() {
			return
		}
		seen[name] = true
		out = append(out, name)
	}
	add(tm.lastFailoverTarget)
	add(tm.lastPrimarySite)
	add(tm.lastActiveSite)
	for i := range tm.sites {
		if tm.sites[i].state == state.StateWritable {
			add(tm.sites[i].name)
		}
	}
	for i := range tm.sites {
		switch tm.sites[i].state {
		case state.StateUnreachable, state.StateUnknown:
			add(tm.sites[i].name)
		}
	}
	return out
}
