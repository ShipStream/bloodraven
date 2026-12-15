package sidecar

import (
	"context"
	"slices"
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
// operatorActiveSite, operatorDemotes), the operator's reachability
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
//   - an answer whose demotion set drops a cached tokened member (of any
//     site) never clears it unless its request was sent after the monitor
//     learned that membership, so an answer the operator served before
//     publishing it cannot erase it, whichever request went out first. For
//     this site that keeps the fence; for another site it keeps the relay
//     that tells the demoted site's sidecar this peer no longer attests an
//     operator outage. An answer demoting only other sites is held back the
//     same way (it is as old); a new publication of the same site (another
//     token) is not.
//
// Neither rule holds back an answer that demotes this site with a
// publication the cache does not hold: the operator counts that answer as
// served, so this sidecar must fence on it whatever else arrived first.
// Learning a demotion of this site can only make it fence earlier. Such an
// answer still does not shrink the known membership: a cached tokened
// member it leaves out, learned after its request was sent, is kept
// (keepLaterMembersLocked), so this sidecar goes on relaying that demotion
// and never attests an outage for that site on an older word.
func (f *FencingMonitor) applyOperatorAnswer(seq uint64, answer ActiveSiteAnswer, now time.Time, watchOnly bool) bool {
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	cur := f.topology.Snapshot()
	curTok, curMember := cur.DemotionOf(f.mySite)
	ansTok, ansMember := answer.DemotionOf(f.mySite)
	ownDemotion := ansMember && (!curMember || curTok != ansTok) &&
		(ansTok == "" || ansTok != f.clearedOwnToken)
	if !ownDemotion {
		if seq <= f.viewApplied {
			return false
		}
		if f.dropsCachedMemberLocked(cur, answer.Demotes, seq) {
			return false
		}
	}
	view := TopologySnapshot{
		ActiveSite: answer.ActiveSite,
		ActivePod:  answer.ActivePod,
		Demotes:    f.keepLaterMembersLocked(cur, answer.Demotes, seq),
		Protocol:   answer.Protocol,
		ObservedAt: now,
	}
	if watchOnly {
		if len(answer.Demotes) == 0 {
			return false
		}
		if holdsDemotions(cur.Demotes, answer.Demotes) {
			return false
		}
	}
	if viewTok, viewMember := view.DemotionOf(f.mySite); curMember && curTok != "" && (!viewMember || viewTok != curTok) {
		f.clearedOwnToken = curTok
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

// resetView drops the cached view for rearm: its active site and pod
// predate the write that made MySQL writable. It keeps the demotion set's
// members that carry a token, whoever applied them (a tick, the operator
// watch or a peer, possibly between this tick's answer and now), and a
// demotion of this site the operator gave on this very tick, so rearming
// on the first writable probe does not erase a demotion before evaluate
// and the watchdog act on it, nor stop relaying another site's demotion
// (that site's sidecar would read this one's outage report as an
// attestation again). A later operator answer that withdraws a member
// replaces the set as usual.
func (f *FencingMonitor) resetView(now time.Time) {
	f.viewMu.Lock()
	defer f.viewMu.Unlock()
	cur := f.topology.Snapshot()
	curTok, curMember := cur.DemotionOf(f.mySite)
	_, operatorDemoted := demotionOf(f.operatorDemotes, f.mySite)
	var keep []Demotion
	for _, d := range cur.Demotes {
		if d.Token != "" {
			keep = append(keep, d)
		}
	}
	protocol := cur.Protocol
	if f.operatorAnswered && operatorDemoted && !(curMember && curTok != "") {
		keep = append(keep, Demotion{Site: f.mySite, Token: curTok})
		protocol = FenceProtocol
	}
	if len(keep) == 0 {
		f.topology.Set("", now)
	} else {
		f.topology.SetView(TopologySnapshot{Demotes: keep, Protocol: protocol, ObservedAt: now})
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
	f.syncCachedDemotionsLocked(snap.Demotes)
	ownTok, member := snap.DemotionOf(f.mySite)
	f.mu.Lock()
	learned := false
	if !member {
		if f.demoteKnown {
			f.demoteKnown, f.demoteToken = false, ""
			f.demoteGen++
		}
	} else if !f.demoteKnown || f.demoteToken != ownTok {
		f.demoteKnown, f.demoteToken = true, ownTok
		f.demoteGen++
		learned = true
	}
	f.mu.Unlock()
	if learned {
		f.logger.Info("fencing: learned a demotion of this site",
			"site", f.mySite, "demoteToken", ownTok, "observedAt", snap.ObservedAt)
		wake(f.wdWake)
	}
}

// cachedDemotion is one tokened member of the cache's demotion set: its
// token, and viewSeq when the monitor first saw that membership.
type cachedDemotion struct {
	token string
	seq   uint64
}

// syncCachedDemotionsLocked records the tokened members of the cache's
// demotion set, each with viewSeq at the moment the monitor first saw that
// membership (its site and token) there: requests numbered after it were
// sent after the monitor knew of it. A member that keeps its token keeps
// its sequence. The caller holds viewMu.
func (f *FencingMonitor) syncCachedDemotionsLocked(demotes []Demotion) {
	next := make(map[string]cachedDemotion, len(demotes))
	for _, d := range demotes {
		if d.Token == "" {
			continue
		}
		if c, ok := f.cachedDemotes[d.Site]; ok && c.token == d.Token {
			next[d.Site] = c
			continue
		}
		next[d.Site] = cachedDemotion{token: d.Token, seq: f.viewSeq}
	}
	f.cachedDemotes = next
}

// dropsCachedMemberLocked reports whether an answer whose request was
// numbered seq would drop from the cache a tokened member the monitor
// learned before that request was sent: cur has the member, demotes does
// not name its site. The caller holds viewMu.
func (f *FencingMonitor) dropsCachedMemberLocked(cur TopologySnapshot, demotes []Demotion, seq uint64) bool {
	for _, d := range cur.Demotes {
		if d.Token == "" {
			continue
		}
		if _, kept := demotionOf(demotes, d.Site); kept {
			continue
		}
		if seq <= f.cachedDemotes[d.Site].seq {
			return true
		}
	}
	return false
}

// keepLaterMembersLocked is the demotion set to cache for an answer to
// request seq: the answer's, plus every tokened member of cur that the
// answer leaves out and that the monitor learned after the request was
// sent (seq at or before the member's). Only an answer that demotes this
// site is ever applied with such a member missing (applyOperatorAnswer);
// the operator's withdrawal of a member reaches the cache through a later
// answer. The caller holds viewMu.
func (f *FencingMonitor) keepLaterMembersLocked(cur TopologySnapshot, demotes []Demotion, seq uint64) []Demotion {
	out := demotes
	for _, d := range cur.Demotes {
		if d.Token == "" {
			continue
		}
		if _, kept := demotionOf(demotes, d.Site); kept {
			continue
		}
		if c, ok := f.cachedDemotes[d.Site]; !ok || c.token != d.Token || seq > c.seq {
			continue
		}
		if len(out) == len(demotes) {
			out = slices.Clone(demotes)
		}
		out = append(out, d)
	}
	return out
}

// holdsDemotions reports whether cur already holds every member of demotes
// with the same token.
func holdsDemotions(cur, demotes []Demotion) bool {
	for _, d := range demotes {
		if tok, ok := demotionOf(cur, d.Site); !ok || tok != d.Token {
			return false
		}
	}
	return true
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
