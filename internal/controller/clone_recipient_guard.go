package controller

import "sync"

// cloneRecipientGuard serializes a bootstrap's work on its recipient with
// the resolution of an emergency promotion attempt whose candidate is that
// site (review 4, codex F6). BootstrapReplica lowers the recipient's
// super_read_only before CLONE INSTANCE, which MySQL refuses under it; a
// resolution that read the recipient read-only with super_read_only OFF in
// that window would raise it again (the fence of a supersedable attempt's
// candidate) and fail the very clone that supersedes the attempt, the
// administrator's reclone of its candidate (attempt_reclone_exit.go).
//
// A bootstrap owns its recipient from before it touches the site until it
// returns (ownCloneRecipient); a resolution holds the guard while it
// resolves an attempt (resolutionHoldsCandidate), so the bootstrap's claim
// waits for a resolution in flight, raise included, and a resolution
// started after the claim leaves the attempt as it was. The guard has its
// own mutex and is never taken under tm.mu.
type cloneRecipientGuard struct {
	mu   sync.Mutex
	site string
}

// ownCloneRecipient makes site the bootstrap's recipient, once no
// resolution is in flight, and returns the release.
func (tm *TopologyManager) ownCloneRecipient(site string) func() {
	g := &tm.cloneRecipient
	g.mu.Lock()
	g.site = site
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		if g.site == site {
			g.site = ""
		}
		g.mu.Unlock()
	}
}

// resolutionHoldsCandidate takes the guard for the resolution of an
// attempt naming candidate. It reports false, holding nothing, while a
// bootstrap owns candidate; otherwise the caller holds the guard until it
// calls the release.
func (tm *TopologyManager) resolutionHoldsCandidate(candidate string) (func(), bool) {
	g := &tm.cloneRecipient
	g.mu.Lock()
	if candidate != "" && g.site == candidate {
		g.mu.Unlock()
		return nil, false
	}
	return g.mu.Unlock, true
}
