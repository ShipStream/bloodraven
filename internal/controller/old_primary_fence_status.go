package controller

import (
	"context"
	"sort"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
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
// a unique writable primary, and the unresolved fence failures. A snapshot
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
	cur.UnresolvedFenceFailures = fenceFailureStatus(snap.FenceFailures)
	st.FenceGate = fenceGateOrNil(cur)
}

// mergeLastPrimary returns lastPrimary after snap: a new record when the
// snapshot's unique writable primary is another site, or the same site's
// pod is now known and differs. The time changes only with the record, so
// an unchanged primary does not rewrite status every poll. NoPrimary (no
// active site) never clears it.
func mergeLastPrimary(cur *v1beta1.LastPrimaryPod, snap TopologySnapshot) *v1beta1.LastPrimaryPod {
	if snap.ActiveSite == "" {
		return cur
	}
	if cur != nil && cur.Site == snap.ActiveSite && (snap.ActivePod == "" || cur.Pod == snap.ActivePod) {
		return cur
	}
	at := snap.ObservedAt
	if at.IsZero() {
		at = time.Now()
	}
	return &v1beta1.LastPrimaryPod{
		Site:       snap.ActiveSite,
		Pod:        snap.ActivePod,
		ObservedAt: metav1.NewTime(at.UTC().Truncate(time.Second)),
	}
}

// fenceFailureStatus is the snapshot's failures as stored: at most
// maxPersistedFenceFailures, the most recently reported kept. Losing the
// rest from status is the lesser harm: a refused write would lose every
// topology field, and the manager still holds every failure in memory.
func fenceFailureStatus(entries []FenceFailureEntry) []v1beta1.PodFenceFailure {
	if len(entries) == 0 {
		return nil
	}
	sorted := append([]FenceFailureEntry(nil), entries...)
	if len(sorted) > maxPersistedFenceFailures {
		sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].ReportedAt.After(sorted[j].ReportedAt) })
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
		return nil
	}
	return out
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
// once the write lands.
func keepFenceGateStatus(merged, live *v1beta1.FenceGateStatus, snap TopologySnapshot) (*v1beta1.FenceGateStatus, []FenceFailureEntry) {
	var out v1beta1.FenceGateStatus
	if merged != nil {
		out = *merged.DeepCopy()
	}
	out.SidecarTiming = nil
	if live != nil && live.SidecarTiming != nil {
		out.SidecarTiming = live.SidecarTiming.DeepCopy()
	}
	if !snap.FenceGateKnown {
		// Nothing of the subtree is this write's: keep the live record.
		if live == nil {
			return nil, nil
		}
		return live.DeepCopy(), nil
	}
	liveFailures := map[[2]string]bool{}
	if live != nil {
		for _, f := range live.UnresolvedFenceFailures {
			liveFailures[[2]string{f.Site, f.Pod}] = true
		}
	}
	var keep, forgotten []FenceFailureEntry
	for _, e := range snap.FenceFailures {
		if e.Persisted && !liveFailures[[2]string{e.Site, e.Pod}] {
			forgotten = append(forgotten, e)
			continue
		}
		keep = append(keep, e)
	}
	out.UnresolvedFenceFailures = fenceFailureStatus(keep)
	return fenceGateOrNil(out), forgotten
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
func (tm *TopologyManager) restoreFenceGateStatus(st *v1beta1.FenceGateStatus) {
	if st == nil {
		return
	}
	if lp := st.LastPrimary; lp != nil && tm.getSite(lp.Site) != nil {
		tm.lastPrimarySite, tm.lastPrimaryPod = lp.Site, lp.Pod
	}
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	for _, f := range st.UnresolvedFenceFailures {
		if f.Pod == "" || tm.getSite(f.Site) == nil {
			continue
		}
		at := f.ReportedAt.Time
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
func (tm *TopologyManager) noteFenceGateStatus(st *v1beta1.FenceGateStatus) {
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
// Callers hold tm.mu (read or write); it takes tm.fence.mu.
func (tm *TopologyManager) fenceGateSnapshotLocked(snap *TopologySnapshot) {
	snap.FenceGateKnown = true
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
// unique writable primary the operator observes now, as the status merge
// keeps status.fenceGate.lastPrimary. Callers hold tm.mu.
func (tm *TopologyManager) noteLastPrimaryLocked() {
	active := tm.activeSiteLocked()
	if active == "" {
		return
	}
	pod := ""
	if s := tm.getSite(active); s != nil {
		pod = s.writablePod
	}
	if active != tm.lastPrimarySite {
		tm.lastPrimarySite, tm.lastPrimaryPod = active, pod
		return
	}
	if pod != "" {
		tm.lastPrimaryPod = pod
	}
}

// syncFenceFailureRemovals lets an administrator's removal of an
// unresolved fence failure from status reach the running manager without
// waiting for its next topology status write. The cached object only
// hints at a removal: it can lag the manager's own writes, so the removal
// is confirmed on an uncached read before the manager forgets anything.
func (r *TopologyManagerRunner) syncFenceFailureRemovals(ctx context.Context, nn types.NamespacedName, fg *v1beta1.MysqlFailoverGroup, tm *TopologyManager) {
	if tm == nil || !tm.persistedFenceFailuresMissing(fg.Status.FenceGate) {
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

// notePromotedPod records the promotion's confirmation read of site: the
// pod it names becomes the site's writablePod (the ActivePod of later
// answers) and is SQL-heard.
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

// noteLegacyGrant labels a promotion the fence gate allowed on the legacy
// path (plans/final.md D5): for each member proven so, a counter, a WARN
// line and, through the snapshot, a Warning Event.
func (tm *TopologyManager) noteLegacyGrant(candidate string, grant fenceProof) {
	sites := make([]string, 0, len(grant.members))
	for site := range grant.members {
		sites = append(sites, site)
	}
	sort.Strings(sites)
	for _, site := range sites {
		p := grant.members[site]
		if !p.proven || p.path == "" {
			continue
		}
		metrics.FenceGateLegacyPromotionsTotal.WithLabelValues(tm.metricsGroup(), p.path).Inc()
		tm.logger.Warn("emergency failover: promoting past an old primary whose sidecar may predate the operator lease",
			"oldPrimary", site, "candidate", candidate, "path", p.path)
		tm.mu.Lock()
		seq := uint64(1)
		if tm.legacyGrant != nil {
			seq = tm.legacyGrant.Seq + 1
		}
		tm.legacyGrant = &LegacyFenceGrant{Seq: seq, Candidate: candidate, OldPrimary: site, Path: p.path}
		tm.mu.Unlock()
		tm.RequestStatusRefresh()
	}
}
