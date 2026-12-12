package controller

import (
	"slices"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

// Topology Events (FailoverExecuted, DataLossDetected,
// DivergentReplicaDetected, DivergenceResolved, OldPrimaryRecovered,
// OwnTransactionsLost, OwnTransactionsLostResolved,
// OwnTransactionsLostSitePromoted) announce transitions of the group's
// state, and a status write sees only the state at the end of what it
// writes. A transition can start and end between two status writes — for
// example when a write fails and is replaced by one built later, when two
// promotions happen before a write lands, or when a goroutine like a clone
// or ordered-update handoff changes the state before the poll builds its
// snapshot. Comparing the stored status with the snapshot then misses the
// transition and emits no Event (#351, #368).
//
// So the manager keeps every transition in order (eventOutbox), each
// snapshot carries the transitions not yet announced, and the status writer
// submits them to the Event recorder, oldest first, after a write that
// succeeded or after an uncached read found the status it would write
// already stored, then acknowledges them (ackTopologyEventOutbox).
//
// What that gives is ordered, at-least-once submission to a best-effort
// recorder, per operator process; it is not a durable incident record (the
// log lines are). Every transition this process made is submitted once a
// status write succeeds after it, also across a manager replaced in the
// same process, also when the replacement first failed to start
// (TopologyManagerRunner.retiredTopologyState). Every own-loss report that
// ends is closed by OwnTransactionsLostResolved, or by
// OwnTransactionsLostSitePromoted when the site was made the primary
// without a reclone. Not covered: state restored from CR status at startup
// is not announced again (the process that stored it did); transitions past
// topologyEventOutboxMax while no write succeeds; transitions a process
// made and that no write announced before it stopped; and Events the
// recorder itself drops or that expire.

// topologyEventOutboxMax bounds the transitions kept while no status write
// succeeds. Past it the oldest are dropped: their log lines remain, and the
// newest transitions, which say what holds now, are the ones announced.
const topologyEventOutboxMax = 64

// TopologyEventKind identifies the kind of topology transition recorded in
// the manager's sequenced event outbox.
type TopologyEventKind int

const (
	// TopologyEventOwnLoss is a change of a site's own-loss report
	// (OwnTransactionsLost, OwnTransactionsLostResolved, or
	// OwnTransactionsLostSitePromoted).
	TopologyEventOwnLoss TopologyEventKind = iota + 1
	// TopologyEventFailoverExecuted is a completed promotion
	// (FailoverExecuted).
	TopologyEventFailoverExecuted
	// TopologyEventDivergenceDetected is a new or changed divergence report
	// (DivergentReplicaDetected when detected by the replica audit, or
	// DataLossDetected when detected by old-primary recovery).
	TopologyEventDivergenceDetected
	// TopologyEventDivergenceResolved is an audit-detected divergence block
	// cleared by a clean containment proof (DivergenceResolved).
	TopologyEventDivergenceResolved
	// TopologyEventOldPrimaryRecovered is an old-primary recovery marker
	// cleared once the site is replicating cleanly (OldPrimaryRecovered).
	TopologyEventOldPrimaryRecovered
)

// TopologyEventEntry is one sequenced topology transition waiting to be
// submitted to the Kubernetes Event recorder.
type TopologyEventEntry struct {
	// Seq orders all transitions of one group; it only rises, also across a
	// manager replaced in the same process (carryOwnLossReports).
	Seq  uint64
	Kind TopologyEventKind
	Site string

	// OwnLoss holds the own-loss transition when Kind == TopologyEventOwnLoss.
	OwnLoss *OwnLossTransition

	// Divergence report details when Kind == TopologyEventDivergenceDetected.
	DivergentGtid        string
	DivergentTxnCount    int64
	DivergenceDetectedBy v1beta1.DivergenceDetector
	DivergenceComparedTo string
}

// OwnLossTransition is one change of a site's own-loss report: a report
// made or its set changed (LostGtid set), or a report that ended (LostGtid
// empty, with Cleared or Promoted).
type OwnLossTransition struct {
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
// the rules of announceOwnLossChange.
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

// topologyEventOutbox holds unacknowledged topology transitions in Seq order.
type topologyEventOutbox struct {
	entries []TopologyEventEntry
	seq     uint64
}

func (o *topologyEventOutbox) append(e TopologyEventEntry) uint64 {
	o.seq++
	e.Seq = o.seq
	o.entries = append(o.entries, e)
	if n := len(o.entries) - topologyEventOutboxMax; n > 0 {
		o.entries = slices.Delete(o.entries, 0, n)
	}
	return e.Seq
}

func (o *topologyEventOutbox) snapshot() ([]TopologyEventEntry, uint64) {
	if len(o.entries) == 0 {
		return nil, o.seq
	}
	out := make([]TopologyEventEntry, len(o.entries))
	for i, e := range o.entries {
		if e.OwnLoss != nil {
			cp := *e.OwnLoss
			e.OwnLoss = &cp
		}
		out[i] = e
	}
	return out, o.seq
}

func (o *topologyEventOutbox) ack(seq uint64) {
	if seq == 0 {
		return
	}
	o.entries = slices.DeleteFunc(o.entries, func(e TopologyEventEntry) bool { return e.Seq <= seq })
}

func (o *topologyEventOutbox) carry(entries []TopologyEventEntry, seq uint64) {
	if len(entries) == 0 {
		o.entries = nil
	} else {
		o.entries = make([]TopologyEventEntry, len(entries))
		for i, e := range entries {
			if e.OwnLoss != nil {
				cp := *e.OwnLoss
				e.OwnLoss = &cp
			}
			o.entries[i] = e
		}
	}
	o.seq = max(o.seq, seq)
}

// noteTopologyEventLocked appends e to the outbox with the next Seq and
// requests a status refresh so an async transition is drained on the next
// poll even if the site state changes back first. Caller holds tm.mu.
func (tm *TopologyManager) noteTopologyEventLocked(e TopologyEventEntry) {
	tm.eventOutbox.append(e)
	tm.statusRefreshRequested = true
}

// noteFailoverExecutedLocked records that target was promoted as the new
// primary. Caller holds tm.mu.
func (tm *TopologyManager) noteFailoverExecutedLocked(target string) {
	if target == "" {
		return
	}
	tm.noteTopologyEventLocked(TopologyEventEntry{
		Kind: TopologyEventFailoverExecuted,
		Site: target,
	})
}

// noteDivergenceDetectedLocked records a new or changed divergence report
// for site. Caller holds tm.mu.
func (tm *TopologyManager) noteDivergenceDetectedLocked(site, gtid string, count int64, detectedBy v1beta1.DivergenceDetector, comparedTo string) {
	tm.noteTopologyEventLocked(TopologyEventEntry{
		Kind:                 TopologyEventDivergenceDetected,
		Site:                 site,
		DivergentGtid:        gtid,
		DivergentTxnCount:    count,
		DivergenceDetectedBy: detectedBy,
		DivergenceComparedTo: comparedTo,
	})
}

// noteDivergenceResolvedLocked records that an audit-detected divergence
// block on site was cleared by a clean containment proof. Caller holds tm.mu.
func (tm *TopologyManager) noteDivergenceResolvedLocked(site string) {
	tm.noteTopologyEventLocked(TopologyEventEntry{
		Kind: TopologyEventDivergenceResolved,
		Site: site,
	})
}

// noteOldPrimaryRecoveredLocked records that an old primary's recovery
// marker cleared once the site rejoined replication cleanly. Caller holds
// tm.mu.
func (tm *TopologyManager) noteOldPrimaryRecoveredLocked(site string) {
	tm.noteTopologyEventLocked(TopologyEventEntry{
		Kind: TopologyEventOldPrimaryRecovered,
		Site: site,
	})
}

// noteOwnLossReportLocked records that site's own-loss report was made or
// its set changed. Caller holds tm.mu.
func (tm *TopologyManager) noteOwnLossReportLocked(site string, rec *ownLossRecord) {
	r := tm.recovery[site]
	tm.noteOwnLossTransitionLocked(OwnLossTransition{Site: site, LostGtid: rec.lostGtid, LostTxnCount: rec.lostCount,
		LostComparedTo: rec.comparedTo, LostToWitness: rec.witness, Blocked: r != nil && r.state == v1beta1.RecoveryStateBlocked})
}

// noteOwnLossTransitionLocked appends an own-loss transition to the outbox.
// Caller holds tm.mu.
func (tm *TopologyManager) noteOwnLossTransitionLocked(t OwnLossTransition) {
	cp := t
	tm.noteTopologyEventLocked(TopologyEventEntry{
		Kind:    TopologyEventOwnLoss,
		Site:    t.Site,
		OwnLoss: &cp,
	})
}

// topologyEventOutboxLocked returns a copy of the transitions not yet
// acknowledged and the Seq of the newest transition made. Caller holds tm.mu.
func (tm *TopologyManager) topologyEventOutboxLocked() ([]TopologyEventEntry, uint64) {
	return tm.eventOutbox.snapshot()
}

// ackTopologyEventOutbox drops the transitions up to seq: a status write
// announced them.
func (tm *TopologyManager) ackTopologyEventOutbox(seq uint64) {
	if tm == nil || seq == 0 {
		return
	}
	tm.mu.Lock()
	tm.eventOutbox.ack(seq)
	tm.mu.Unlock()
}

// carryTopologyEventOutboxLocked takes over the transitions the manager
// this one replaces has not had announced, and its Seq, before this one has
// made any. Caller holds tm.mu.
func (tm *TopologyManager) carryTopologyEventOutboxLocked(entries []TopologyEventEntry, seq uint64) {
	tm.eventOutbox.carry(entries, seq)
	if len(entries) > 0 {
		tm.statusRefreshRequested = true
	}
}
