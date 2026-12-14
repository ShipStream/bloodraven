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
// While this site's MySQL stopped answering (when the operator also loses
// it and fails over), while the operator demotes this site, and while the
// sidecar terminates, that is too slow in both directions: the sidecar
// learns a demotion up to a tick late, and its proof that it fenced reaches
// the operator up to a tick late. The watch closes both gaps to about a
// second. A healthy primary does not run it: the operator publishes a
// demotion only after its own probe of that primary failed.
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
// the operator's latest answer spoke protocol 3, and the latest MySQL probe
// failed, the operator demotes this site, or the sidecar is terminating. An
// operator before protocol 3 never gets the watch's requests: it would
// count them as this sidecar having been served its view, which starts its
// shorter served deadline; with it the sidecar asks at the tick's cadence
// only, as before.
func (f *FencingMonitor) operatorWatchWanted() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.operatorProtocol < FenceProtocolPodEvidence {
		return false
	}
	return f.probeFailed || f.demoteKnown || f.term.active
}

// noteOperatorProtocol records the protocol of the answer to request seq
// (0 for the startup safety net's, which precedes every monitor request),
// unless an answer to a later request already set it.
func (f *FencingMonitor) noteOperatorProtocol(seq uint64, p int) {
	f.mu.Lock()
	f.noteOperatorProtocolLocked(seq, p)
	f.mu.Unlock()
}

func (f *FencingMonitor) noteOperatorProtocolLocked(seq uint64, p int) {
	if seq < f.operatorProtocolSeq {
		return
	}
	f.operatorProtocol, f.operatorProtocolSeq = p, seq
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
// Of its answers it applies only one that carries a demotion (of any site)
// with a publication the cache does not hold, through the same ordered path
// as the tick (applyOperatorAnswer): the operator counts the demotion as
// served to this sidecar once it answered, so the sidecar must hold and
// relay it, or a peer it serves would go on attesting an operator outage.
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
		f.noteOperatorProtocol(sent.seq, answer.Protocol)
		f.applyOperatorAnswer(sent.seq, answer, f.clock.Now(), true)
		f.noteTerminationAnswer(sent, answer)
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

// applyOperatorAnswer writes an operator answer to the cache and reports
// whether it did. The tick offers every answer (watchOnly false); the
// operator watch offers only one that carries a demotion with a publication
// the cache does not hold (watchOnly true), so it changes nothing else the
// tick decides on. Every write goes through viewMu.
//
// Answers are ordered by when their requests were sent, which is only an
// approximation of when the operator served them: the tick and the watch
// use separate connections. Two rules keep that safe:
//
//   - an answer to a request sent before one whose answer was already
//     written is dropped;
//   - an answer that does not carry the cached tokened demotion (of any
//     site) never clears it unless its request was sent after the monitor
//     learned that demotion, so an answer the operator served before
//     publishing it cannot erase it, whichever request went out first. For
//     this site that keeps the fence; for another site it keeps the relay
//     that tells the demoted site's sidecar this peer no longer attests an
//     operator outage. An answer demoting another site is held back the
//     same way (it is as old); a new publication of the same site (another
//     token) is not.
//
// Neither rule holds back an answer that demotes this site with a
// publication the cache does not hold: the operator counts that answer as
// served (and may shorten its deadline on it), so this sidecar must fence
// on it whatever else arrived first. Learning a demotion of this site can
// only make it fence earlier.
func (f *FencingMonitor) applyOperatorAnswer(seq uint64, answer ActiveSiteAnswer, now time.Time, watchOnly bool) bool {
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	cur := f.topology.Snapshot()
	ownDemotion := answer.Demote != "" && answer.Demote == f.mySite &&
		(cur.Demote != answer.Demote || cur.DemoteToken != answer.DemoteToken) &&
		(answer.DemoteToken == "" || answer.DemoteToken != f.clearedOwnToken)
	if !ownDemotion {
		if seq <= f.viewApplied {
			return false
		}
		if cur.Demote != "" && cur.DemoteToken != "" && answer.Demote != cur.Demote && seq <= f.cachedDemoteSeq {
			return false
		}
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
		if answer.Demote == "" {
			return false
		}
		if cur.Demote == answer.Demote && cur.DemoteToken == view.DemoteToken {
			return false
		}
	}
	if cur.Demote == f.mySite && cur.DemoteToken != "" && (view.Demote != cur.Demote || view.DemoteToken != cur.DemoteToken) {
		f.clearedOwnToken = cur.DemoteToken
	}
	f.topology.SetView(view)
	if seq > f.viewApplied {
		f.viewApplied = seq
	}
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
	if snap.DemoteToken == "" {
		f.cachedDemote, f.cachedDemoteToken = "", ""
	} else if snap.Demote != f.cachedDemote || snap.DemoteToken != f.cachedDemoteToken {
		// Requests numbered after this were sent after the monitor knew.
		f.cachedDemote, f.cachedDemoteToken, f.cachedDemoteSeq = snap.Demote, snap.DemoteToken, f.viewSeq
	}
	f.mu.Lock()
	learned := false
	if snap.Demote != f.mySite {
		if f.demoteKnown {
			f.demoteKnown, f.demoteToken = false, ""
			f.demoteGen++
		}
	} else if !f.demoteKnown || f.demoteToken != snap.DemoteToken {
		f.demoteKnown, f.demoteToken = true, snap.DemoteToken
		f.demoteGen++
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
// may be stale (the operator may have promoted this site since), and does
// not answer the demotion's token until it is confirmed again. A fenced
// MySQL must still read super_read_only=ON; a killed or absent mysqld must
// still be gone (recheckGone). A fenced state that the read does not
// confirm (an error, or super_read_only=OFF) becomes unknown, so the
// watchdog arms and fences or kills; a read that ran out of time counts as
// a failed probe for the kill-at-once rule.
func (f *FencingMonitor) reconfirmProof(ctx context.Context) {
	f.mu.Lock()
	need := f.demoteKnown && f.fenceState.Proves() && f.proofGen != f.demoteGen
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
	st := f.proofStart()
	pctx, cancel := context.WithTimeout(ctx, watchdogFenceTimeout)
	superReadOnly, err := f.mysql.IsSuperReadOnly(pctx)
	cancel()
	if err == nil && superReadOnly {
		f.mu.Lock()
		still := f.fenceState == FenceStateFenced
		f.mu.Unlock()
		if still {
			f.noteFenceState(FenceStateFenced, st)
		}
		return
	}
	if err != nil {
		f.noteProbeFailed(err)
	}
	f.mu.Lock()
	cleared := f.fenceState == FenceStateFenced
	if cleared {
		f.fenceState, f.fenceStateAt = FenceStateUnknown, time.Time{}
	}
	f.mu.Unlock()
	if cleared {
		f.logger.Warn("fencing: the fence from before the demotion is not confirmed; fencing again",
			"site", f.mySite, "superReadOnly", superReadOnly, "error", err)
	}
}
