package controller

import (
	"context"
	"sort"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// status.fenceGate (plans/final.md §3). Each field has one writer:
//
//   - lastPrimary and unresolvedFenceFailures are the topology status
//     merge's (MergeTopologySnapshotStatus, from a TopologyManager's
//     snapshot);
//   - sidecarTiming is the group reconciler's (sidecar_timing_ceiling.go).
//
// The runner's full status write keeps the live sidecarTiming
// (keepFenceGateStatus), and the reconciler's write is a read-modify-write
// of the whole object conditioned on its resourceVersion, so neither undoes
// the other.

// maxPersistedFenceFailures is the schema's MaxItems for
// status.fenceGate.unresolvedFenceFailures. A write over it would be
// refused whole, the topology fields included.
const maxPersistedFenceFailures = 32

// mergeFenceGateStatus writes the merge-owned fields of status.fenceGate
// from a TopologyManager's snapshot: lastPrimary whenever the snapshot has
// a last primary, and the unresolved fence failures. A snapshot
// not built by a TopologyManager leaves the subtree alone.
func mergeFenceGateStatus(st *v1beta1.MysqlFailoverGroupStatus, snap TopologySnapshot) {
	if !snap.FenceGateKnown {
		return
	}
	var cur v1beta1.FenceGateStatus
	if st.FenceGate != nil {
		cur = *st.FenceGate.DeepCopy()
	}
	cur.LastPrimary = mergeLastPrimary(cur.LastPrimary, snap)
	cur.UnresolvedFenceFailures, _ = fenceFailureStatus(snap.FenceFailures)
	st.FenceGate = fenceGateOrNil(cur)
}

// mergeLastPrimary returns lastPrimary after snap: a new record when the
// snapshot's last primary (its unique writable primary, for a snapshot that
// names none) is another site, or the same site's pod is now known and
// differs, or it was promoted again since. The time changes only with the
// record, so an unchanged primary does not rewrite status every poll.
// NoPrimary (no active site) never clears it.
func mergeLastPrimary(cur *v1beta1.LastPrimaryPod, snap TopologySnapshot) *v1beta1.LastPrimaryPod {
	site, pod := snap.LastPrimarySite, snap.LastPrimaryPod
	if site == "" {
		site, pod = snap.ActiveSite, snap.ActivePod
	}
	if site == "" {
		return cur
	}
	// The site became the primary again: the same record, a later time
	// (repromotionAt). To the second, as status stores it.
	again := cur != nil && snap.LastPrimaryAt.Truncate(time.Second).After(cur.ObservedAt.Time)
	if cur != nil && cur.Site == site && (pod == "" || cur.Pod == pod) && !again {
		return cur
	}
	at := snap.ObservedAt
	if at.IsZero() {
		at = time.Now()
	}
	return &v1beta1.LastPrimaryPod{
		Site:       site,
		Pod:        pod,
		ObservedAt: metav1.NewTime(at.UTC().Truncate(time.Second)),
	}
}

// fenceFailureStatus is the snapshot's failures as stored: at most
// maxPersistedFenceFailures, the most recently reported kept. Losing the
// rest from status is the lesser harm: a refused write would lose every
// topology field, and the manager still holds every failure in memory.
// cappedOut are the entries the cap left out: the manager must not take
// their absence from status for an administrator's removal (V25).
func fenceFailureStatus(entries []FenceFailureEntry) (stored []v1beta1.PodFenceFailure, cappedOut []FenceFailureEntry) {
	if len(entries) == 0 {
		return nil, nil
	}
	sorted := append([]FenceFailureEntry(nil), entries...)
	if len(sorted) > maxPersistedFenceFailures {
		sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].ReportedAt.After(sorted[j].ReportedAt) })
		cappedOut = append(cappedOut, sorted[maxPersistedFenceFailures:]...)
		sorted = sorted[:maxPersistedFenceFailures]
	}
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Site != sorted[j].Site {
			return sorted[i].Site < sorted[j].Site
		}
		return sorted[i].Pod < sorted[j].Pod
	})
	out := make([]v1beta1.PodFenceFailure, 0, len(sorted))
	for _, e := range sorted {
		if e.Site == "" || e.Pod == "" {
			continue
		}
		out = append(out, v1beta1.PodFenceFailure{Site: e.Site, Pod: e.Pod, ReportedAt: metav1.NewTime(e.ReportedAt.UTC())})
	}
	if len(out) == 0 {
		return nil, cappedOut
	}
	return out, cappedOut
}

// fenceGateOrNil is nil for an empty record, so a group that has none
// does not gain an empty status.fenceGate.
func fenceGateOrNil(fg v1beta1.FenceGateStatus) *v1beta1.FenceGateStatus {
	if fg.LastPrimary == nil && fg.SidecarTiming == nil && len(fg.UnresolvedFenceFailures) == 0 {
		return nil
	}
	return &fg
}

// keepFenceGateStatus is status.fenceGate for the runner's full status
// write: merged (this write's lastPrimary and fence failures) over the live
// record, whose sidecarTiming the reconciler owns. A failure the manager
// had seen persisted but that the live record no longer holds was removed
// by an administrator (the doctor's procedure, once the pod's mysqld is
// confirmed gone): it is left out and returned, for the manager to forget
// once the write lands. cappedOut are the failures this write leaves out
// for the schema's limit (fenceFailureStatus), for the manager to keep
// (noteFenceGateStatus).
func keepFenceGateStatus(merged, live *v1beta1.FenceGateStatus, snap TopologySnapshot) (out *v1beta1.FenceGateStatus, forgotten, cappedOut []FenceFailureEntry) {
	var st v1beta1.FenceGateStatus
	if merged != nil {
		st = *merged.DeepCopy()
	}
	st.SidecarTiming = nil
	if live != nil && live.SidecarTiming != nil {
		st.SidecarTiming = live.SidecarTiming.DeepCopy()
	}
	if !snap.FenceGateKnown {
		// Nothing of the subtree is this write's: keep the live record.
		if live == nil {
			return nil, nil, nil
		}
		return live.DeepCopy(), nil, nil
	}
	liveFailures := map[[2]string]bool{}
	if live != nil {
		for _, f := range live.UnresolvedFenceFailures {
			liveFailures[[2]string{f.Site, f.Pod}] = true
		}
	}
	var keep []FenceFailureEntry
	for _, e := range snap.FenceFailures {
		if e.Persisted && !liveFailures[[2]string{e.Site, e.Pod}] {
			forgotten = append(forgotten, e)
			continue
		}
		keep = append(keep, e)
	}
	st.UnresolvedFenceFailures, cappedOut = fenceFailureStatus(keep)
	return fenceGateOrNil(st), forgotten, cappedOut
}

// roundUpToMinute rounds t up to the next whole minute (t itself when it
// is one).
func roundUpToMinute(t time.Time) time.Time {
	r := t.Truncate(time.Minute)
	if r.Before(t) {
		r = r.Add(time.Minute)
	}
	return r
}

// restoreFenceGateStatus takes up status.fenceGate when the manager starts:
// lastPrimary into lastPrimarySite and lastPrimaryPod, and every unresolved
// fence failure into its pod's contact, as a failure no proof has lifted
// (the manager's own memory of reports starts empty: plans/final.md D3).
// Called before Run.
//
// A failure is stored rounded up to the minute, so its reportedAt may lie
// ahead of the report by up to a minute; but it was persisted before this
// manager read status. It is restored at min(reportedAt, now + the gate's
// slack, which bounds the clock difference: R3), so a later proof of the
// same pod lifts it within that minute (V10).
func (tm *TopologyManager) restoreFenceGateStatus(st *v1beta1.FenceGateStatus) {
	if st == nil {
		return
	}
	if lp := st.LastPrimary; lp != nil && tm.getSite(lp.Site) != nil {
		tm.lastPrimarySite, tm.lastPrimaryPod = lp.Site, lp.Pod
		tm.lastPrimaryAt = lp.ObservedAt.Time
	}
	latest := tm.clock.Now().Add(fenceGateSlack)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	for _, f := range st.UnresolvedFenceFailures {
		if f.Pod == "" || tm.getSite(f.Site) == nil {
			continue
		}
		at := f.ReportedAt.Time
		if at.After(latest) {
			at = latest
		}
		p := tm.podLocked(f.Site, f.Pod, at)
		if p == nil {
			continue
		}
		if at.After(p.heard) {
			p.heard = at
		}
		if at.After(p.failedSeen) {
			p.failedSeen, p.failedAt = at, at
		}
		p.failedPersisted = true
	}
}

// fenceFailuresLocked is every pod failure no later proof lifted, for the
// snapshot. Callers hold tm.fence.mu.
func (tm *TopologyManager) fenceFailuresLocked() []FenceFailureEntry {
	var out []FenceFailureEntry
	for site, pods := range tm.fence.pods {
		for name, p := range pods {
			if p.failedSeen.IsZero() {
				continue
			}
			out = append(out, FenceFailureEntry{Site: site, Pod: name, ReportedAt: roundUpToMinute(p.failedSeen), Persisted: p.failedPersisted})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Site != out[j].Site {
			return out[i].Site < out[j].Site
		}
		return out[i].Pod < out[j].Pod
	})
	return out
}

// forgetFenceFailures lifts failures an administrator removed from status
// after this manager persisted them. A failure reported again since the
// snapshot the removal was found in stays: the pod's sidecar still says
// its fence failed.
func (tm *TopologyManager) forgetFenceFailures(entries []FenceFailureEntry) {
	if len(entries) == 0 {
		return
	}
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	for _, e := range entries {
		p := tm.fence.pods[e.Site][e.Pod]
		if p == nil || p.failedSeen.IsZero() || p.failedSeen.After(e.ReportedAt) {
			continue
		}
		tm.logger.Warn("fence gate: an unresolved fence failure was removed from status; it no longer blocks failover",
			"site", e.Site, "pod", e.Pod, "reportedAt", e.ReportedAt)
		p.failedSeen, p.failedAt, p.failedPersisted = time.Time{}, time.Time{}, false
	}
}

// noteFenceGateStatus records which fence failures status holds, read live
// or just written: those present are persisted, and a persisted one that
// is absent was removed by an administrator and is forgotten.
//
// cappedOut are failures the write left out for the schema's limit
// (fenceFailureStatus): status does not hold them, so they are not
// persisted any more, and their absence says nothing of an administrator
// (V25). They stay blocking in memory, and are persisted again once a
// write has room for them.
func (tm *TopologyManager) noteFenceGateStatus(st *v1beta1.FenceGateStatus, cappedOut ...FenceFailureEntry) {
	capped := map[[2]string]bool{}
	for _, e := range cappedOut {
		capped[[2]string{e.Site, e.Pod}] = true
	}
	stored := map[[2]string]bool{}
	if st != nil {
		for _, f := range st.UnresolvedFenceFailures {
			stored[[2]string{f.Site, f.Pod}] = true
		}
	}
	var removed []FenceFailureEntry
	tm.fence.mu.Lock()
	for site, pods := range tm.fence.pods {
		for name, p := range pods {
			if p.failedSeen.IsZero() {
				continue
			}
			switch {
			case stored[[2]string{site, name}]:
				p.failedPersisted = true
			case capped[[2]string{site, name}]:
				p.failedPersisted = false
			case p.failedPersisted:
				removed = append(removed, FenceFailureEntry{Site: site, Pod: name, ReportedAt: roundUpToMinute(p.failedSeen), Persisted: true})
			}
		}
	}
	tm.fence.mu.Unlock()
	tm.forgetFenceFailures(removed)
}

// persistedFenceFailuresMissing reports whether status st lacks a failure
// this manager saw persisted: an administrator may have removed it. The
// runner confirms that on an uncached read before the manager forgets it.
func (tm *TopologyManager) persistedFenceFailuresMissing(st *v1beta1.FenceGateStatus) bool {
	stored := map[[2]string]bool{}
	if st != nil {
		for _, f := range st.UnresolvedFenceFailures {
			stored[[2]string{f.Site, f.Pod}] = true
		}
	}
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	for site, pods := range tm.fence.pods {
		for name, p := range pods {
			if !p.failedSeen.IsZero() && p.failedPersisted && !stored[[2]string{site, name}] {
				return true
			}
		}
	}
	return false
}

// fenceGateSnapshotLocked fills the snapshot's status.fenceGate inputs.
// Callers hold tm.mu for writing (noteLastPrimaryLocked); it takes
// tm.fence.mu.
func (tm *TopologyManager) fenceGateSnapshotLocked(snap *TopologySnapshot) {
	snap.FenceGateKnown = true
	tm.noteLastPrimaryLocked()
	snap.LastPrimarySite, snap.LastPrimaryPod, snap.LastPrimaryAt = tm.lastPrimarySite, tm.lastPrimaryPod, tm.lastPrimaryAt
	if snap.ActiveSite != "" {
		if s := tm.getSite(snap.ActiveSite); s != nil {
			snap.ActivePod = s.writablePod
		}
	}
	tm.fence.mu.Lock()
	snap.FenceFailures = tm.fenceFailuresLocked()
	tm.fence.mu.Unlock()
}

// noteLastPrimaryLocked keeps lastPrimarySite and lastPrimaryPod at the
// unique writable primary the operator observes now; the status merge
// writes them to status.fenceGate.lastPrimary. A site no poll has read
// since a promotion this process recorded does not count: it is the source
// as it was before its fence (currentActiveSiteLocked), and would take the
// record back from the promotion (notePromotedPrimaryLocked). Callers hold
// tm.mu.
func (tm *TopologyManager) noteLastPrimaryLocked() {
	active := tm.currentActiveSiteLocked()
	if active == "" {
		return
	}
	pod := ""
	if s := tm.getSite(active); s != nil {
		pod = s.writablePod
	}
	if tm.fenceHolder() == tm {
		// A manager that was replaced observes for nobody: its successor
		// holds the set.
		event := tm.inMemoryFailoverRecordLocked()
		tm.fence.mu.Lock()
		tm.observeWriterLocked(active, pod, event, tm.clock.Now())
		tm.fence.mu.Unlock()
	}
	if active != tm.lastPrimarySite {
		tm.lastPrimarySite, tm.lastPrimaryPod = active, pod
		tm.lastPrimaryAt = tm.clock.Now()
		return
	}
	if pod != "" {
		tm.lastPrimaryPod = pod
		if tm.lastPrimaryAt.Before(tm.lastFailover) {
			// It is the primary again since that failover.
			tm.lastPrimaryAt = tm.clock.Now()
		}
	}
}

// notePromotedPrimaryLocked moves the last primary to the target of a
// promotion this process recorded, before a poll observes it: an operator
// that restarts in between must not take the fenced source for the last
// primary, which would hold back the re-assert or the promotion of the
// target until no pod of it could hold a lease (reassertPodCheckLocked,
// candidatePodCheckLocked). Only when the promotion's own confirmation
// named the pod: without one the record would pair the target with no pod,
// or with a stale one, and the next observation moves it instead. The writer
// set (last_writer.go) moves in both cases, with an unknown pod in the second;
// adopted says that another manager of this process recorded the promotion.
// Callers hold tm.mu.
func (tm *TopologyManager) notePromotedPrimaryLocked(p pendingPromotionRecord, adopted bool) {
	event, now, at := p.event, tm.clock.Now(), p.grantedAt
	if at.IsZero() {
		at = tm.clock.Now()
		if adopted {
			at = p.at
		}
	}
	tm.fence.mu.Lock()
	switch {
	case p.writerPod != "":
		tm.landedWriterLocked(p.target, p.writerPod, event, now)
	default:
		tm.grantWriterLocked(p.target, p.targetPod, event, at)
	}
	tm.fence.mu.Unlock()
	if p.targetPod == "" {
		return
	}
	tm.lastPrimarySite, tm.lastPrimaryPod, tm.lastPrimaryAt = p.target, p.targetPod, p.at
}

// repromotionAt is when an emergency failover may promote target before the
// failover cooldown of lastFailover has ended, and whether it may: the
// target is the site that failover promoted, it is the group's last
// primary, the pod it answers on is the only one that may hold writes, and
// no site is writable. It returns that pod.
// The cooldown keeps the primary from moving back and forth between sites;
// this moves nothing. It gives back the writes of a primary that turned
// read-only (its sidecar's lease ran out while the operator was away, or
// its mysqld restarted) while the re-assert cannot, because a peer it must
// compare with is down (checkPrimaryReassert). The failover it allows runs
// every check any other does, the old primary fence gate included.
//
// The pod is what makes it safe: granting writes again to the pod that had
// them adds no writer, and neither does granting them to its replacement
// once every pod that had them has ended or run out of its lease
// (last_writer.go, #423). Otherwise a replacement may stand beside a pod that
// is cut off and still writable, and waits. The promotion checks the pod
// again on its own connection (FailoverOptions.OnlyPod).
//
// At least failoverRetryBackoff after the last failover and at most
// maxReassertUndoRetries times in a row, as for a re-assert that was
// undone: a primary that keeps being fenced waits out the cooldown.
func (tm *TopologyManager) repromotionAt(target string, lastFailover time.Time) (at time.Time, pod string, ok bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	// lastFailover is another time when an unresolved attempt or a
	// restored anchor moved the cooldown's start: that is no failover to
	// target this process knows the outcome of.
	if target == "" || target != tm.lastFailoverTarget || !lastFailover.Equal(tm.lastFailover) || tm.repromotions >= maxReassertUndoRetries {
		return time.Time{}, "", false
	}
	if tm.lastActiveSite != "" && tm.lastActiveSite != target {
		return time.Time{}, "", false
	}
	for i := range tm.sites {
		if tm.sites[i].state == state.StateWritable {
			return time.Time{}, "", false
		}
	}
	s := tm.getSite(target)
	if s == nil || s.polledPod == "" {
		return time.Time{}, "", false
	}
	tm.fence.mu.Lock()
	ended := tm.writersEndedLocked(target, s.polledPod)
	tm.fence.mu.Unlock()
	if !ended {
		return time.Time{}, "", false
	}
	return lastFailover.Add(failoverRetryBackoff), s.polledPod, true
}

// failoverCooldownFrom is the event the anti-flap cooldown of an emergency
// failover runs from. An unresolved attempt counts as a failover at its
// attemptAt.
func (tm *TopologyManager) failoverCooldownFrom() time.Time {
	tm.mu.RLock()
	from := tm.lastFailover
	if tm.cooldownAnchor.After(from) {
		from = tm.cooldownAnchor
	}
	tm.mu.RUnlock()
	return tm.attemptCooldownStart(from)
}

// repromotionPreferred is the last failover's target while it is the only
// site the cooldown lets through (repromotionAt), "" otherwise. The picker
// takes it over a site that holds the same data and would only wait the
// cooldown out.
func (tm *TopologyManager) repromotionPreferred() string {
	from := tm.failoverCooldownFrom()
	if from.IsZero() || !tm.clock.Now().Before(from.Add(tm.failoverCooldown)) {
		return ""
	}
	tm.mu.RLock()
	target := tm.lastFailoverTarget
	tm.mu.RUnlock()
	if _, _, ok := tm.repromotionAt(target, from); !ok {
		return ""
	}
	return target
}

// syncFenceFailureRemovals lets an administrator's removal of an
// unresolved fence failure from status reach the running manager without
// waiting for its next topology status write. The cached object only
// hints at a removal: it can lag the manager's own writes, so the removal
// is confirmed on an uncached read before the manager forgets anything.
func (r *TopologyManagerRunner) syncFenceFailureRemovals(ctx context.Context, nn types.NamespacedName, fg *v1beta1.MysqlFailoverGroup, tm *TopologyManager) {
	if tm == nil {
		return
	}
	// After any status write in flight has recorded the failures it left
	// out for the cap: those are missing from status, and not removed by an
	// administrator (Sol-10).
	tm.fenceStatusMu.Lock()
	defer tm.fenceStatusMu.Unlock()
	if !tm.persistedFenceFailuresMissing(fg.Status.FenceGate) {
		return
	}
	reader := r.apiReader
	if reader == nil {
		reader = r.client
	}
	var live v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &live); err != nil {
		r.logger.Warn("fence gate: could not read the group to confirm a removed fence failure", "fg", nn, "error", err)
		return
	}
	if !sameIncarnation(live.UID, fg.UID) {
		return
	}
	tm.noteFenceGateStatus(live.Status.FenceGate)
	tm.RequestStatusRefresh()
}

// notePromotedPod records the confirmation read of a lift of site (a
// promotion or a re-assert): the pod it names becomes the site's
// writablePod (the ActivePod of later answers) and is SQL-heard.
func (tm *TopologyManager) notePromotedPod(site string, probe mysql.IdentityProbe, identified bool, start, end time.Time) {
	if !identified {
		return
	}
	pod := tm.observeSQL(site, probe, start, end)
	tm.mu.Lock()
	if s := tm.getSite(site); s != nil {
		s.writablePod = pod
	}
	tm.mu.Unlock()
}

// notePromotedPodName notes pod as the one the promotion of site that is
// recorded next made writable, when no confirmation read named it.
func (tm *TopologyManager) notePromotedPodName(site, pod string) {
	tm.mu.Lock()
	if s := tm.getSite(site); s != nil {
		s.writablePod = pod
	}
	tm.promotedPodNoted = site
	tm.mu.Unlock()
}

// notePromotionAcknowledged is notePromotionConfirmed for a promotion whose
// clears the server host acknowledged at ackAt while the read that confirms
// them failed: that server is writable, and its pod is the one the answers
// name and the writer set holds (#415).
func (tm *TopologyManager) notePromotionAcknowledged(site, host string, ackAt time.Time) {
	if host == "" {
		return
	}
	tm.notePromotionConfirmed(site, mysql.IdentityProbe{Hostname: host}, ackAt, ackAt)
}

// promotedPodUnknown reports whether the promotion of site that is pending
// names no pod although the site's server says which pod it runs in. The
// answers name no site then (AnswerActiveSite), so the demotion of the old
// primaries stands until a poll reads the target (settlePromotedPod).
func (tm *TopologyManager) promotedPodUnknown(site string) bool {
	tm.mu.RLock()
	s := tm.getSite(site)
	unknown := tm.promotedSite == site && s != nil && s.writablePod == ""
	tm.mu.RUnlock()
	if !unknown {
		return false
	}
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	return h.fence.sqlIdentified[site]
}

// notePromotionConfirmed is notePromotedPod for a promotion that is
// recorded next (recordPromotion): the record keeps the pod this read
// named (V8). The emergency failover, the maintenance handoff and the
// planned run call it with the read on their promotion's own connection.
func (tm *TopologyManager) notePromotionConfirmed(site string, probe mysql.IdentityProbe, start, end time.Time) {
	tm.notePromotedPod(site, probe, true, start, end)
	tm.mu.Lock()
	tm.promotedPodNoted = site
	pod := ""
	if s := tm.getSite(site); s != nil {
		pod = s.writablePod
	}
	tm.mu.Unlock()
	tm.nameUnrecordedGrant(site, pod)
}

// noteLegacyGrant labels a promotion the fence gate allowed on the legacy
// path (plans/final.md D5): a WARN line per member proven so, and for the
// promotion one count (on the deadline path when any member took it) and,
// through the snapshot, one Warning Event naming every such member (V26).
func (tm *TopologyManager) noteLegacyGrant(candidate string, grant fenceProof) {
	sites := make([]string, 0, len(grant.members))
	for site := range grant.members {
		sites = append(sites, site)
	}
	sort.Strings(sites)
	var members []LegacyFenceGrantMember
	path := legacyPathEarly
	for _, site := range sites {
		p := grant.members[site]
		if !p.proven || p.path == "" {
			continue
		}
		tm.logger.Warn("emergency failover: promoting past an old primary whose sidecar may predate the operator lease",
			"oldPrimary", site, "candidate", candidate, "path", p.path)
		members = append(members, LegacyFenceGrantMember{OldPrimary: site, Path: p.path})
		if p.path == legacyPathDeadline {
			path = legacyPathDeadline
		}
	}
	if len(members) == 0 {
		return
	}
	names := make([]string, len(members))
	for i, m := range members {
		names[i] = m.OldPrimary
	}
	metrics.FenceGateLegacyPromotionsTotal.WithLabelValues(tm.metricsGroup(), path).Inc()
	tm.mu.Lock()
	seq := uint64(1)
	if tm.legacyGrant != nil {
		seq = tm.legacyGrant.Seq + 1
	}
	tm.legacyGrant = &LegacyFenceGrant{Seq: seq, Candidate: candidate, OldPrimary: strings.Join(names, ", "), Path: path, Members: members}
	tm.mu.Unlock()
	tm.RequestStatusRefresh()
}
