package controller

import (
	"slices"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

// The Events of an own-loss report (OwnTransactionsLost,
// OwnTransactionsLostResolved, OwnTransactionsLostSitePromoted) announce
// changes of the report, and a status write sees only the state at the
// end of what it writes. A report can be made and end between two writes:
// the operator's own reclone of the site runs on the bootstrap goroutine
// and can clear the report before the poll that made it builds its
// snapshot, and a write that fails is replaced by one built later. A
// comparison of the stored status with the snapshot then finds nothing to
// announce, and the record that the site lost transactions is gone (#351).
//
// So the manager keeps every change in order (ownLossTrail), each snapshot
// carries the changes not yet announced, and the status writer submits
// them to the Event recorder, oldest first, after a write that succeeded
// or after an uncached read found the status it would write already
// stored, then acknowledges them (ackOwnLossTrail).
//
// What that gives is ordered, at-least-once submission to a best-effort
// recorder, per operator process; it is not a durable incident record (the
// log lines are). Every change this process made is submitted once a
// status write succeeds after it, also across a manager replaced in the
// same process, also when the replacement first failed to start
// (TopologyManagerRunner.retiredOwnLoss). Every report that ends is closed
// by OwnTransactionsLostResolved, or by OwnTransactionsLostSitePromoted
// when the site was made the primary without a reclone. Not covered: a
// report restored from status at a start is not announced again (the
// process that stored it did); changes past ownLossTrailMax while no write
// succeeds; changes a process made and that no write announced before it
// stopped; and Events the recorder itself drops or that expire.

// ownLossTrailMax bounds the changes kept while no status write succeeds.
// Past it the oldest are dropped: their log lines remain, and the newest
// changes, which say what holds now, are the ones announced.
const ownLossTrailMax = 64

// OwnLossTransition is one change of a site's own-loss report: a report
// made or its set changed (LostGtid set), or a report that ended (LostGtid
// empty, with Cleared or Promoted).
type OwnLossTransition struct {
	// Seq orders the changes of one group; it only rises, also across a
	// manager replaced in the same process (carryOwnLossReports).
	Seq  uint64
	Site string
	// The report after the change, as SiteSnapshot carries it.
	LostGtid       string
	LostTxnCount   int64
	LostComparedTo string
	LostToWitness  bool
	// Blocked is true when the site also held transactions the primary
	// lacks (RecoveryBlocked) when the report was made.
	Blocked bool
	// Cleared says why the report ended.
	Cleared string
	// EndedGtid is the set of the report that ended ("" when it had none:
	// restored from a status that did not store it).
	EndedGtid string
	// Promoted is true when the report ended because the site was made
	// the primary without a reclone.
	Promoted bool
}

// siteView is the change as the site's snapshot would have shown it, for
// the rules of emitOwnLossEvents.
func (t OwnLossTransition) siteView() SiteSnapshot {
	s := SiteSnapshot{Name: t.Site, State: state.StateReadOnly, LostGtid: t.LostGtid, LostTxnCount: t.LostTxnCount,
		LostComparedTo: t.LostComparedTo, LostToWitness: t.LostToWitness, LostCleared: t.Cleared}
	if t.Promoted {
		s.State = state.StateWritable
	}
	if t.LostGtid != "" {
		s.RecoveryState = v1beta1.RecoveryStateRecloneRequired
		if t.Blocked {
			s.RecoveryState = v1beta1.RecoveryStateBlocked
		}
	}
	return s
}

// noteOwnLossReportLocked records that site's report was made or its set
// changed. Caller holds tm.mu.
func (tm *TopologyManager) noteOwnLossReportLocked(site string, rec *ownLossRecord) {
	r := tm.recovery[site]
	tm.noteOwnLossTransitionLocked(OwnLossTransition{Site: site, LostGtid: rec.lostGtid, LostTxnCount: rec.lostCount,
		LostComparedTo: rec.comparedTo, LostToWitness: rec.witness, Blocked: r != nil && r.state == v1beta1.RecoveryStateBlocked})
}

// noteOwnLossTransitionLocked appends t to the trail with the next Seq.
// Caller holds tm.mu.
func (tm *TopologyManager) noteOwnLossTransitionLocked(t OwnLossTransition) {
	tm.ownLossSeq++
	t.Seq = tm.ownLossSeq
	tm.ownLossTrail = append(tm.ownLossTrail, t)
	if n := len(tm.ownLossTrail) - ownLossTrailMax; n > 0 {
		tm.ownLossTrail = slices.Delete(tm.ownLossTrail, 0, n)
	}
}

// ownLossTrailLocked returns a copy of the changes not yet acknowledged
// and the Seq of the newest change made. Caller holds tm.mu.
func (tm *TopologyManager) ownLossTrailLocked() ([]OwnLossTransition, uint64) {
	return slices.Clone(tm.ownLossTrail), tm.ownLossSeq
}

// ackOwnLossTrail drops the changes up to seq: a status write announced
// them.
func (tm *TopologyManager) ackOwnLossTrail(seq uint64) {
	if tm == nil || seq == 0 {
		return
	}
	tm.mu.Lock()
	tm.ownLossTrail = slices.DeleteFunc(tm.ownLossTrail, func(t OwnLossTransition) bool { return t.Seq <= seq })
	tm.mu.Unlock()
}

// carryOwnLossTrailLocked takes over the changes the manager this one
// replaces has not had announced, and its Seq, before this one has made
// any. Caller holds tm.mu.
func (tm *TopologyManager) carryOwnLossTrailLocked(trail []OwnLossTransition, seq uint64) {
	tm.ownLossTrail = slices.Clone(trail)
	tm.ownLossSeq = max(tm.ownLossSeq, seq)
}
