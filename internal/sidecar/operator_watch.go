package sidecar

import (
	"context"
	"time"
)

// operatorWatchInterval is how often the operator watch asks the operator
// for its view while it runs (operatorWatchWanted).
const operatorWatchInterval = time.Second

// RunOperatorWatch runs OperatorWatchCheck every operatorWatchInterval, and
// at once when the monitor has a new proof or a termination to report,
// until ctx is cancelled. Start it beside Run and RunWatchdog.
//
// The monitor's tick asks the operator every checkInterval (5s by default).
// While this site's MySQL may take writes the operator must stop (it was
// last seen writable, or its latest probe failed), while the operator
// demotes this site, and while the sidecar terminates, that is too slow
// in both directions: the sidecar learns a demotion up to a tick late, and
// its proof that it fenced reaches the operator up to a tick late. The
// watch closes both gaps to about a second.
func (f *FencingMonitor) RunOperatorWatch(ctx context.Context) {
	ticker := f.clock.NewTicker(operatorWatchInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
		case <-f.watchWake:
		}
		f.OperatorWatchCheck(ctx)
	}
}

// operatorWatchWanted reports whether the operator watch should ask now:
// MySQL was last seen writable, its latest probe failed, the operator
// demotes this site, or the sidecar is terminating.
func (f *FencingMonitor) operatorWatchWanted() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastSeenWritable || f.probeFailed || f.demoteKnown || f.term.active
}

// OperatorWatchCheck is one round of the operator watch: while it is wanted,
// one /active-site request carrying this sidecar's report. Exported for
// deterministic harnesses, which call it instead of RunOperatorWatch.
//
// It shares nothing with the tick but the cache and the report. It never
// writes the tick's own record of the operator's answer (operatorAnswered,
// operatorActiveSite, operatorDemote), the operator's reachability
// (operatorReachable, reachableSince) or the lease (lastBloodravenOK): those
// stay the tick's, once per checkInterval, as peers and the operator expect.
// Of its answers it applies only a demotion of this site the cache does not
// hold, through the same ordered path as the tick (applyOperatorAnswer).
func (f *FencingMonitor) OperatorWatchCheck(ctx context.Context) {
	if !f.operatorLease() {
		return
	}
	f.syncDemotionFromCache()
	if f.terminationStep() {
		return
	}
	if !f.operatorWatchWanted() {
		return
	}
	answer, sent, ok := f.queryOperator(ctx)
	f.noteTerminationReport(sent)
	if ok {
		f.applyOperatorAnswer(sent.seq, answer, f.clock.Now(), true)
		f.noteTerminationAnswer(answer)
	}
	f.terminationStep()
}

// nextViewSeq numbers an /active-site request at the moment it is sent.
func (f *FencingMonitor) nextViewSeq() uint64 {
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	f.viewSeq++
	return f.viewSeq
}

// applyOperatorAnswer writes an operator answer to the cache, unless an
// answer to a later request was already written. The tick writes every
// answer (watchOnly false); the operator watch writes only one that demotes
// this site with a publication the cache does not hold (watchOnly true), so
// it changes nothing else the tick decides on. Every write goes through
// viewMu, so neither can overwrite a newer answer of the other.
func (f *FencingMonitor) applyOperatorAnswer(seq uint64, answer ActiveSiteAnswer, now time.Time, watchOnly bool) bool {
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	if seq <= f.viewApplied {
		return false
	}
	view := TopologySnapshot{
		ActiveSite: answer.ActiveSite,
		Demote:     answer.Demote,
		Protocol:   answer.Protocol,
		ObservedAt: now,
	}
	if answer.Demote != "" {
		view.DemoteToken = answer.DemoteToken
	}
	if watchOnly {
		if answer.Demote == "" || answer.Demote != f.mySite {
			return false
		}
		cur := f.topology.Snapshot()
		if cur.Demote == f.mySite && cur.DemoteToken == view.DemoteToken {
			return false
		}
	}
	f.topology.SetView(view)
	f.viewApplied = seq
	f.syncDemotionLocked()
	return true
}

// adoptPeerView adopts a peer's relayed view when it is newer than the
// cache (TopologyCache.AdoptView), through viewMu.
func (f *FencingMonitor) adoptPeerView(view TopologySnapshot) bool {
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	if !f.topology.AdoptView(view) {
		return false
	}
	f.syncDemotionLocked()
	return true
}

// resetView drops the cached view for rearm. It keeps a demotion of this
// site that carries a token, whoever applied it (a tick, the operator watch
// or a peer, possibly between this tick's answer and now), and a demotion
// the operator gave on this very tick, so rearming on the first writable
// probe does not erase a demotion before evaluate and the watchdog act on
// it. A later operator answer that withdraws it replaces it as usual.
func (f *FencingMonitor) resetView(now time.Time) {
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	cur := f.topology.Snapshot()
	switch {
	case cur.Demote == f.mySite && cur.DemoteToken != "":
		f.topology.SetView(TopologySnapshot{
			Demote:      cur.Demote,
			DemoteToken: cur.DemoteToken,
			Protocol:    cur.Protocol,
			ObservedAt:  now,
		})
	case f.operatorAnswered && f.operatorDemote == f.mySite:
		v := TopologySnapshot{Demote: f.operatorDemote, Protocol: FenceProtocol, ObservedAt: now}
		if cur.Demote == f.mySite {
			v.DemoteToken = cur.DemoteToken
		}
		f.topology.SetView(v)
	default:
		f.topology.Set("", now)
	}
	f.syncDemotionLocked()
}

// syncDemotionFromCache updates the demotion state from the cache, for
// writes made outside the monitor (the startup safety net seeds it).
func (f *FencingMonitor) syncDemotionFromCache() {
	if !f.topologyEnabled() {
		return
	}
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	f.syncDemotionLocked()
}

// syncDemotionLocked records whether the cache demotes this site, and when
// the monitor learned each publication of that demotion (a new token, or a
// demotion where there was none). A new one wakes the watchdog. The caller
// holds viewMu, so the record follows the cache in the order of its writes.
func (f *FencingMonitor) syncDemotionLocked() {
	if !f.topologyEnabled() {
		return
	}
	snap := f.topology.Snapshot()
	now := f.clock.Now()
	f.mu.Lock()
	learned := false
	if snap.Demote != f.mySite {
		f.demoteKnown, f.demoteToken, f.demoteLearnedAt = false, "", time.Time{}
	} else if !f.demoteKnown || f.demoteToken != snap.DemoteToken {
		f.demoteKnown, f.demoteToken, f.demoteLearnedAt = true, snap.DemoteToken, now
		learned = true
	}
	f.mu.Unlock()
	if learned {
		f.logger.Info("fencing: learned a demotion of this site",
			"site", f.mySite, "demoteToken", snap.DemoteToken, "observedAt", snap.ObservedAt)
		wake(f.wdWake)
	}
}

// reconfirmProof re-checks a fence that already proves, once per demotion
// publication: a fence or kill from before the monitor learned the demotion
// does not answer its token until it is confirmed again. A fenced MySQL must
// still read super_read_only=ON; a killed or absent mysqld must still be
// gone (recheckGone). A check that fails changes nothing here: the
// monitor's tick handles a MySQL that does not answer.
func (f *FencingMonitor) reconfirmProof(ctx context.Context) {
	f.mu.Lock()
	need := f.demoteKnown && f.demoteToken != "" && f.fenceState.Proves() && f.proofAt.Before(f.demoteLearnedAt)
	state := f.fenceState
	f.mu.Unlock()
	if !need {
		return
	}
	if isGone(state) {
		f.recheckGone()
		return
	}
	// The monitor may be clearing or writing the fence: its outcome is
	// what the next tick confirms.
	if !f.writeMu.TryLock() {
		return
	}
	defer f.writeMu.Unlock()
	pctx, cancel := context.WithTimeout(ctx, watchdogFenceTimeout)
	superReadOnly, err := f.mysql.IsSuperReadOnly(pctx)
	cancel()
	if err != nil || !superReadOnly {
		return
	}
	f.mu.Lock()
	still := f.fenceState == FenceStateFenced
	f.mu.Unlock()
	if still {
		f.noteFenceState(FenceStateFenced)
	}
}
