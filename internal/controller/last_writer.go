package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// When may another pod of the last primary's site get writes?
// (issues #415, #416, #417, #422 and #423)
//
// The writer set is the set of pods, all of one site, that may hold writes:
// the pod that was granted them last, and any earlier one that is not
// excluded yet. It normally holds one name; an entry "" is a pod the
// operator could not identify.
//
// Rule: a grant of writes to pod P of that site needs every other entry of
// the set excluded, and "" is never P. A read-only observation of a pod
// excludes nothing: a sidecar's safety net, or a grant the operator made
// while it was read, can make it writable right after. An entry is excluded
//
//   - when it has ended: its mysqld stopped and cannot start again
//     (podEnded), or
//   - when no pod of the site that this operator did not hear can hold a
//     lease (ghostFreeLocked) and the entry itself was not heard for the
//     gate's window. For "" that is every pod of the site but P. The poll
//     that finds this of a named entry records it (expireWritersLocked).
//
// Evidence of a legacy sidecar relaxes none of this. How a site is excluded
// before another site gets writes is the fence gate's and the re-assert's
// business (old_primary_fence.go); the set then starts anew on that site.
//
// The set lives with the fence gate (fenceGate.writer) and is read and moved
// through the manager that holds it (fenceHolder). Its durable copy is the
// LastWriterAnnotation, written in the same patch as the failover record a
// promotion makes. A grant without such a record (a re-assert, the seed of a
// new group, a restore repair) to a pod that is not the only entry writes
// the set first and is not made without it (writerAhead). A planned failover
// and a maintenance handoff first store the pod they will send their clears
// to (targetPodGate, fenceGate.unrecorded): when the promotion is never
// confirmed, that pod is excluded like an entry before another pod of its site
// gets writes, and before another site does.

// podKey names a pod of a site.
type podKey struct{ site, pod string }

// podEnded says a pod's mysqld stopped and cannot start again: the pod's own
// report of it and the Kubernetes API listing the pod as being deleted or
// terminal (the kubelet starts no container of such a pod again), or an
// administrator's confirmation. Pod names are never reused, so it stands
// until the pod is heard again.
//
// With reason endedLeaseExpired it says less: the pod's lease ran out, and
// nothing kept it writable. That excludes an entry of the writer set, and
// proves nothing to the fence gate (stoppedLocked). It is never stored: the
// pod can come back, and an older operator that gave it writes again after a
// rollback says so nowhere. A restarted operator finds it again.
type podEnded struct {
	reason string
	at     time.Time
	// Keep retired obligations with this bounded record so a later
	// contradiction or a failure invalidating a lease can reopen them.
	clear releasePod
}

// Reasons of podEnded, as stored.
const (
	endedTerminated   = "terminated"
	endedConfirmed    = "confirmed"
	endedLeaseExpired = "leaseExpired"
)

// maxEndedPods bounds fenceGate.ended, maxWriterPods the entries of the
// writer set (more collapse into ""), maxExcludedWriters the names the
// record keeps of pods it no longer holds, and maxConfirmedPods the other pods
// it holds an administrator's word about: more than the fence failures status
// keeps and the candidates of attempts together, which one statement may cover.
const (
	maxConfirmedPods   = 48
	maxEndedPods       = 256
	maxWriterPods      = 8
	maxExcludedWriters = 8
)

// lastWriter is the writer set with the state of its durable copy.
type lastWriter struct {
	site string
	pods []string
	// excluded are pods that left the set because they stopped
	// (stoppedLocked): status.fenceGate.lastPrimary may still name one after
	// a restart. A pod that left it because its lease ran out is not
	// recorded: an operator from before this record that ran in between may
	// have given it writes again, so a restarted one finds it out again.
	excluded []string
	// event is the group's failover record when the set last moved.
	event FailoverRecord
	// mustStore: the set moved ahead of a grant that nothing else records
	// (writerAhead), so status.fenceGate does not stand in for its durable
	// copy. aheadBy is how the pod it moved to was admitted (podCheck), until
	// a poll observes that pod as the primary.
	mustStore bool
	aheadBy   string
	// stored is the annotation's value as this process last read or wrote
	// it, and attempted the values of writes whose outcome is not known.
	// Another value was written by another process: this one's set is
	// older, and a write is refused (errLastWriterForeign).
	stored     string
	attempted  []writerAttempt
	generation int64
	// foreign: a write was refused so. The manager is started again from
	// the group, and its successor keeps what it read there.
	foreign bool
}

// writerAttempt is a write of the record: its value, what that says
// (writerContentKey), and the confirm-pod-gone request it serves.
type writerAttempt struct {
	value, content, request string
	// unknown: the outcome of a write of it is not known. Until then a
	// refusal of the API server says that it is stored nowhere.
	unknown bool
}

// lastWriterJSON is the stored form of the writer set. At is when this
// value was made: status.fenceGate.lastPrimary names a pod of Excluded that
// was seen as the primary again only when it is later.
type lastWriterJSON struct {
	V          int                     `json:"v"`
	GroupUID   string                  `json:"groupUID,omitempty"`
	Generation int64                   `json:"generation"`
	At         time.Time               `json:"at"`
	Writer     string                  `json:"writer,omitempty"`
	Failover   *lastWriterFailoverJSON `json:"failover,omitempty"`
	Site       string                  `json:"site"`
	Pods       []lastWriterPodJSON     `json:"pods"`
	Excluded   []string                `json:"excluded,omitempty"`
	// Confirmed are the other pods an administrator said have stopped: the
	// candidate of an attempt, or one that failed to fence.
	Confirmed []lastWriterConfirmedJSON `json:"confirmed,omitempty"`
	Grants    []lastWriterGrantJSON     `json:"grants,omitempty"`
}

// A grant may be on a different site from the last recorded writer. By
// identifies the operation for diagnostics only.
type lastWriterGrantJSON struct {
	Site string    `json:"site"`
	Pod  string    `json:"pod"`
	At   time.Time `json:"at"`
	By   string    `json:"by"`
	// The listed pod UID for which every dispatched clear returned
	// success. A retry must durably remove this before sending again.
	ClearsAcknowledgedForUID types.UID `json:"clearsAcknowledgedForUID,omitempty"`
	// A replacement's write-ahead must not erase a predecessor
	// excluded only by a local lease proof. After a crash both remain
	// possible until the site is proven. Usually absent.
	PreviousPods []string `json:"previousPods,omitempty"`
}

func (g lastWriterGrantJSON) covers(pod string) bool {
	return g.Pod == pod || slices.Contains(g.PreviousPods, pod)
}

func (j lastWriterJSON) hasGrant(site, pod string) bool {
	return slices.ContainsFunc(j.Grants, func(g lastWriterGrantJSON) bool { return g.Site == site && g.Pod == pod })
}

type lastWriterConfirmedJSON struct {
	Site string    `json:"site"`
	Pod  string    `json:"pod"`
	At   time.Time `json:"at"`
}

type lastWriterFailoverJSON struct {
	Sequence int64     `json:"sequence,omitempty"`
	Time     time.Time `json:"time"`
	Target   string    `json:"target"`
}

type lastWriterPodJSON struct {
	Pod   string                  `json:"pod"`
	Ended *lastWriterPodEndedJSON `json:"ended,omitempty"`
}

type lastWriterPodEndedJSON struct {
	Reason string    `json:"reason"`
	At     time.Time `json:"at"`
}

const lastWriterVersion = 1

func (j lastWriterJSON) event() FailoverRecord {
	if j.Failover == nil {
		return FailoverRecord{}
	}
	return FailoverRecord{LastFailover: j.Failover.Time, LastFailoverTarget: j.Failover.Target, Sequence: j.Failover.Sequence}
}

func (j lastWriterJSON) ended(site, pod string) bool {
	if j.confirmed(site, pod) {
		return true
	}
	if j.Site != site {
		return false
	}
	for _, p := range j.Pods {
		if p.Pod == pod {
			return p.Ended != nil
		}
	}
	return false
}

func (j lastWriterJSON) confirmed(site, pod string) bool {
	return slices.ContainsFunc(j.Confirmed, func(c lastWriterConfirmedJSON) bool { return c.Site == site && c.Pod == pod })
}

// setConfirmed keeps the latest maxConfirmedPods of ends in j, without the
// pods of the writer set, whose entries say it themselves. Excluded does not:
// it says only that a pod left the set.
func (j *lastWriterJSON) setConfirmed(ends []lastWriterConfirmedJSON) {
	ends = slices.DeleteFunc(slices.Clone(ends), func(c lastWriterConfirmedJSON) bool {
		return c.Site == j.Site && slices.ContainsFunc(j.Pods, func(p lastWriterPodJSON) bool { return p.Pod == c.Pod })
	})
	slices.SortFunc(ends, func(a, b lastWriterConfirmedJSON) int {
		return cmp.Or(a.At.Compare(b.At), strings.Compare(a.Site, b.Site), strings.Compare(a.Pod, b.Pod))
	})
	if n := len(ends) - maxConfirmedPods; n > 0 {
		ends = ends[n:]
	}
	j.Confirmed = append([]lastWriterConfirmedJSON(nil), ends...)
}

// decodeLastWriter reads a LastWriterAnnotation value.
func decodeLastWriter(raw string) (lastWriterJSON, error) {
	var j lastWriterJSON
	if err := json.Unmarshal([]byte(raw), &j); err != nil {
		return j, fmt.Errorf("%s annotation: %w", v1beta1.LastWriterAnnotation, err)
	}
	if j.V != lastWriterVersion || j.Site == "" || len(j.Pods) == 0 {
		return j, fmt.Errorf("%s annotation: version %d, site %q, %d pods is no record this operator writes",
			v1beta1.LastWriterAnnotation, j.V, j.Site, len(j.Pods))
	}
	return j, nil
}

// LastWriterWrite is one write of the last-writer record: Value replaces the
// stored value when that is one of Accept or absent.
// With Request set, the write serves that confirm-pod-gone request: it is made
// only while the group holds the request, and takes it off the group. Value ""
// leaves the record alone then.
type LastWriterWrite struct {
	Value   string
	Accept  []string
	Request string
}

// LastWriterRecorder is a FailoverStateRecorder that also stores the
// last-writer record. RecordLastWriter writes rec (the zero record: none) and
// w in one write. writerErr is the outcome for w and recErr the one for rec;
// a w that is refused (errLastWriterForeign) does not hold rec back.
type LastWriterRecorder interface {
	FailoverStateRecorder
	RecordLastWriter(ctx context.Context, rec FailoverRecord, w LastWriterWrite) (writerErr, recErr error)
}

// errLastWriterForeign says the stored last-writer record is another
// process's: writing this one's would put an older set back.
var errLastWriterForeign = errors.New("the stored last-writer record was written by another process")

// errTopologyManagerReplaced refuses a grant whose check read a gate that was
// handed to a new manager meanwhile.
var errTopologyManagerReplaced = errors.New("the topology manager is being replaced")

// accepts reports whether w may replace the stored value cur.
func (w LastWriterWrite) accepts(cur string, exists bool) bool {
	return !exists || slices.Contains(w.Accept, cur)
}

// AcceptsForSim is the production compare rule for a simulated store.
func (w LastWriterWrite) AcceptsForSim(cur string, exists bool) bool { return w.accepts(cur, exists) }

// foreignLastWriterError is errLastWriterForeign with the value that was
// found.
type foreignLastWriterError struct{ stored string }

func (e *foreignLastWriterError) Error() string { return errLastWriterForeign.Error() }
func (e *foreignLastWriterError) Unwrap() error { return errLastWriterForeign }

// ErrLastWriterForeignForSim is errLastWriterForeign for a simulated store.
func ErrLastWriterForeignForSim() error { return errLastWriterForeign }

// endedLocked reports whether pod of site is excluded for good: it ended, or
// its lease was found run out. Callers hold tm.fence.mu.
func (tm *TopologyManager) endedLocked(site, pod string) bool {
	e, ok := tm.fence.ended[podKey{site, pod}]
	if ok && e.reason == endedLeaseExpired {
		failed, _ := tm.failedLocked(site)
		return !failed
	}
	return ok
}

// stoppedLocked reports whether pod's mysqld stopped and cannot start again.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) stoppedLocked(site, pod string) bool {
	e, ok := tm.fence.ended[podKey{site, pod}]
	return ok && e.reason != endedLeaseExpired
}

// podOutLocked reports whether pod of site can hold no writes any more: it is
// excluded for good, or it was not heard for the gate's window and no unheard
// pod of the site can hold a lease. Callers hold tm.fence.mu.
func (tm *TopologyManager) podOutLocked(site, pod string, now time.Time) bool {
	if tm.endedLocked(site, pod) {
		return true
	}
	if failed, _ := tm.failedLocked(site); failed {
		return false
	}
	if !tm.podSilentLocked(site, pod, now) {
		return false
	}
	ok, _, _ := tm.ghostFreeLocked(site, now, now)
	return ok
}

// Check contact independently of cached lease exclusions. A later grant
// proof may have a deadline beyond the original expiry.
func (tm *TopologyManager) podSilentLocked(site, pod string, now time.Time) bool {
	from := now.Add(-tm.fenceGateWindowLocked())
	if c := tm.fence.pods[site][pod]; c != nil && !c.heard.IsZero() {
		return c.heard.Before(from)
	}
	// A sibling first discovered by listing needs a chance to report.
	// Repeating the list does not refresh its silence interval.
	p := tm.fence.releaseProofs[site]
	return !p.keepGrantPods || p.pods[pod].firstListed.Before(from)
}

// noteEndedLocked records that pod of site has ended. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) noteEndedLocked(site, pod, reason string, at time.Time) {
	k := podKey{site, pod}
	if e, ok := tm.fence.ended[k]; ok && (e.reason != endedLeaseExpired ||
		reason == endedLeaseExpired && !at.After(e.at)) {
		return
	}
	if reason == endedLeaseExpired {
		if failed, _ := tm.failedLocked(site); failed {
			return
		}
	}
	if tm.fence.ended == nil {
		tm.fence.ended = make(map[podKey]podEnded)
	}
	if _, exists := tm.fence.ended[k]; !exists && len(tm.fence.ended) >= maxEndedPods {
		var oldest podKey
		var oldestAt time.Time
		for e, v := range tm.fence.ended {
			if tm.endedNeededLocked(e) {
				continue
			}
			if oldestAt.IsZero() || v.at.Before(oldestAt) {
				oldest, oldestAt = e, v.at
			}
		}
		if oldestAt.IsZero() {
			return // every end is still needed, so retain the blockers
		}
		delete(tm.fence.ended, oldest)
	}
	end := podEnded{reason: reason, at: at}
	p := tm.fence.releaseProofs[site]
	r := p.pods[pod]
	if reason != endedLeaseExpired {
		end.clear = r
		delete(p.pods, pod)
	} else if !r.writable && !at.Before(r.until) && !at.Before(tm.clearFloorLocked()) {
		// A lease can cover a clear, never a standing writable read.
		end.clear = r
		if !p.floorDone && r.needsFloor(tm.clearFloorLocked()) {
			end.clear.until = laterClearTime(r.until, tm.clearFloorLocked())
		}
		delete(p.pods, pod)
	}
	tm.fence.ended[k] = end
	tm.fence.writerWake = true
	tm.fence.wake = true
	if reason == endedLeaseExpired {
		tm.logger.Info("last primary pod: the pod's lease has run out; it holds no writes", "site", site, "pod", pod)
		return
	}
	if p := tm.fence.pods[site][pod]; p != nil {
		// A fence that failed on a mysqld that is gone blocks nothing.
		p.failedSeen, p.failedAt, p.failedPersisted = time.Time{}, time.Time{}, false
	}
	tm.logger.Info("last primary pod: the pod has ended; its mysqld cannot start again",
		"site", site, "pod", pod, "reason", reason)
}

// endedNeededLocked reports whether a decision rests on k having ended: it
// is in the writer set, the candidate pod of an unresolved attempt, a pod a
// promotion that was never recorded sent its clears to, one heard after an
// administrator said that it has stopped, one that failed to fence, or
// one whose end settles an otherwise outstanding safety-net clear.
func (tm *TopologyManager) endedNeededLocked(k podKey) bool {
	g, noted := tm.fence.unrecorded[k.site]
	p := tm.fence.releaseProofs[k.site]
	r := p.pods[k.pod]
	blocking := !r.until.IsZero() || r.writable || (!p.floorDone && (p.reached || p.everWriter) && r.needsFloor(tm.clearFloorLocked()))
	if e, ok := tm.fence.ended[k]; ok && e.reason == endedLeaseExpired && p.provenAt.Before(e.clear.until) && !tm.endedLocked(k.site, k.pod) {
		blocking = true
	}
	granted := noted && !g.taken && (g.includes(k.pod) || (g.siteWide() && tm.grantPodListedLocked(k.site, k.pod)))
	return blocking || granted ||
		(tm.fence.writer.site == k.site && slices.Contains(tm.fence.writer.pods, k.pod)) ||
		slices.Contains(tm.fence.attemptCandidatePods[k.site], k.pod) ||
		slices.Contains(tm.heardSinceGoneLocked(k.site, ""), k.pod) || tm.fenceFailedLocked(k)
}

// voidEndedLocked forgets that pod of site has ended: it was heard again.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) voidEndedLocked(site, pod, why string) {
	k := podKey{site, pod}
	e, ok := tm.fence.ended[k]
	if !ok {
		return
	}
	delete(tm.fence.ended, k)
	if e.clear != (releasePod{}) {
		p := tm.fence.releaseProofs[site]
		r := e.clear
		if !p.provenAt.Before(r.until) {
			r.until = time.Time{}
		}
		if !p.provenAt.Before(r.probeStart) {
			r.writable = false
		}
		p.setPod(pod, r, tm.clock.Now())
		tm.putReleaseProofLocked(site, p)
	}
	tm.noteReleaseRunningLocked(site, tm.clock.Now(), false)
	if g, ok := tm.fence.unrecorded[site]; ok && g.includes(pod) {
		if !g.taken {
			g.out = false
			tm.fence.unrecorded[site] = g
		} else if w := &tm.fence.writer; w.site == site && !slices.Contains(w.pods, pod) {
			// A poll may have folded the note and pruned this name
			// while its lease exclusion still stood.
			w.pods = append(slices.Clone(w.pods), pod)
		}
	}
	tm.fence.writerWake = true
	tm.fence.wake = true
	tm.logger.Warn("last primary pod: a pod that had ended was heard again; it may hold writes",
		"site", site, "pod", pod, "reason", why)
}

// settleEndedLocked takes what an accepted report says of its own pod's end,
// before the report is answered. A termination with mysqld gone ends the pod
// when the listing of this very request shows it being deleted or terminal,
// and the scan the report rests on is later for certain than the pod's last
// request from before its termination and than its last grant: a report of
// an earlier sidecar of a pod whose containers restarted says nothing of the
// mysqld that runs now. Any other report of the pod voids an earlier end.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) settleEndedLocked(r *sidecar.SidecarReport, listed []ListedPod, now time.Time) {
	if r.Pod == "" || r.Protocol < sidecar.FenceProtocolPodEvidence {
		return
	}
	if r.Terminating && stopsMySQLD(r.Fence.State) {
		if !slices.ContainsFunc(listed, func(p ListedPod) bool { return p.Name == r.Pod && p.Site == r.Site && (p.Ending || p.Terminal) }) {
			return
		}
		seen := now.Add(-max(0, time.Duration(r.Fence.AgeMs)*time.Millisecond))
		at := seen.Add(-tm.cfg.SidecarFence.RequestTimeout())
		if tm.endStandsLocked(tm.fence.pods[r.Site][r.Pod], at, seen) {
			tm.noteEndedLocked(r.Site, r.Pod, endedTerminated, now)
		}
		return
	}
	if e, ok := tm.fence.ended[podKey{r.Site, r.Pod}]; ok && (e.reason != endedLeaseExpired || !r.Fence.State.Proves()) {
		tm.voidEndedLocked(r.Site, r.Pod, "its sidecar reported "+stateName(r.Fence.State))
	}
	if p := tm.podLocked(r.Site, r.Pod, now); p != nil && !r.Terminating {
		p.liveAt = now
	}
}

// endStandsLocked reports whether a termination confirmed between at and seen
// is later than everything that could have made a later mysqld of the pod
// writable or shown one running. Callers hold tm.fence.mu.
func (tm *TopologyManager) endStandsLocked(p *podContact, at, seen time.Time) bool {
	return p == nil || (at.After(p.liveAt) && at.After(p.grantedAt) && !p.runningAt.After(seen))
}

// settleTerminalPodsLocked ends the pods whose sidecar reported mysqld gone
// before the API listed them as anything but running, once it lists them
// terminal: a node shutdown or an eviction by the kubelet stops every
// container first and writes the phase after it. Callers hold tm.fence.mu.
func (tm *TopologyManager) settleTerminalPodsLocked(listed []ListedPod, now time.Time) {
	for _, lp := range listed {
		if !lp.Terminal || tm.stoppedLocked(lp.Site, lp.Name) {
			continue
		}
		p := tm.fence.pods[lp.Site][lp.Name]
		if p == nil || p.terminatedSeen.IsZero() || !p.proofStands(p.terminatedSeen) || !tm.endStandsLocked(p, p.terminatedAt, p.terminatedSeen) {
			continue
		}
		tm.noteEndedLocked(lp.Site, lp.Name, endedTerminated, now)
	}
}

// expireWritersLocked records the named entries of the writer set whose
// lease has run out for certain, so that a witness that goes silent later
// does not bring the wait back. Callers hold tm.fence.mu.
func (tm *TopologyManager) expireWritersLocked(now time.Time) {
	w := &tm.fence.writer
	if !tm.fenceGateEnabled() {
		return
	}
	for site, g := range tm.fence.unrecorded {
		if _, may := tm.unrecordedGrantLocked(site, now); may {
			if g.out {
				g.out = false
				tm.fence.unrecorded[site] = g
			}
		} else if !g.out {
			if g.pod != "" && !tm.endedLocked(site, g.pod) {
				tm.noteEndedLocked(site, g.pod, endedLeaseExpired, now)
			}
			g.out = true
			tm.fence.unrecorded[site] = g
		}
	}
	// A handoff can move the writer set before a pod named in an
	// answer disappears. Its clear still needs the same witnessed lease
	// bound. A read of the replacement cannot supply that evidence.
	// A pod listed at startup may never answer at all. The same
	// witness bound covers it, even when no answer named it here.
	floor := tm.clearFloorLocked()
	for site, proof := range tm.fence.releaseProofs {
		for pod, record := range proof.pods {
			needsFloor := !proof.floorDone && (proof.reached || proof.everWriter) && !now.Before(floor) && record.needsFloor(floor)
			needsAnswer := !record.until.IsZero() && !now.Before(record.until)
			if pod == "" || (!needsFloor && !needsAnswer) || tm.stoppedLocked(site, pod) {
				continue
			}
			after := record.until
			if needsFloor {
				after = laterClearTime(after, floor)
			}
			if now.Before(after) || tm.leaseCoversLocked(site, pod, after) {
				continue
			}
			// A latched expiry may predate this obligation. Recompute
			// from the live census and witness, without the ended shortcut
			// in podOutLocked. A failure still vetoes noteEndedLocked.
			if !tm.podSilentLocked(site, pod, now) {
				continue
			}
			if ok, _, _ := tm.ghostFreeLocked(site, now, now); ok {
				tm.noteEndedLocked(site, pod, endedLeaseExpired, now)
			}
		}
	}
	if w.site == "" {
		return
	}
	from := now.Add(-tm.fenceGateWindowLocked())
	var quiet []string
	for _, name := range w.pods {
		if c := tm.fence.pods[w.site][name]; name != "" && !tm.endedLocked(w.site, name) && (c == nil || c.heard.Before(from)) {
			quiet = append(quiet, name)
		}
	}
	if len(quiet) == 0 {
		return
	}
	if ok, _, _ := tm.ghostFreeLocked(w.site, now, now); !ok {
		return
	}
	for _, name := range quiet {
		tm.noteEndedLocked(w.site, name, endedLeaseExpired, now)
	}
}

// endAcknowledgedLocked reports whether the sidecar of an ending pod may stop
// repeating its report: its end is recorded, and durable where a decision
// after a restart needs it. Callers hold tm.fence.mu.
func (tm *TopologyManager) endAcknowledgedLocked(site, pod string) bool {
	if !tm.stoppedLocked(site, pod) {
		return false
	}
	w := &tm.fence.writer
	if w.site == site && slices.Contains(w.pods, pod) && !w.storedEnded(site, pod) && tm.writerDurable() {
		return false
	}
	if tm.fence.attemptsUnread {
		// Whether it is the candidate of an attempt is not known.
		return false
	}
	if !tm.grantEndStoredLocked(site, pod) {
		return false
	}
	return !slices.Contains(tm.fence.attemptCandidatePods[site], pod) || tm.fence.attemptEndedStored[podKey{site, pod}]
}

// A termination and an administrator's confirmation both wait for
// removal from every copy a successor could restore.
func (tm *TopologyManager) grantEndStoredLocked(site, pod string) bool {
	g, noted := tm.fence.unrecorded[site]
	current := noted && g.writeAhead && !g.taken && g.includes(pod)
	w := &tm.fence.writer
	if (current && !tm.writerDurable()) || (w.foreign && noted && g.includes(pod)) {
		return false
	}
	// An observation can fold or replace the note before any write
	// lands. Only the actual serialized copies can acknowledge removal.
	absent := func(raw string) bool {
		if raw == "" {
			return !current
		}
		j, err := decodeLastWriter(raw)
		if err != nil {
			return !current
		}
		return !slices.ContainsFunc(j.Grants, func(g lastWriterGrantJSON) bool { return g.Site == site && g.covers(pod) })
	}
	return absent(w.stored) && !slices.ContainsFunc(w.attempted, func(a writerAttempt) bool { return !absent(a.value) })
}

// writerDurable reports whether this manager can store the writer set.
func (tm *TopologyManager) writerDurable() bool {
	_, ok := tm.failoverState.(LastWriterRecorder)
	return ok
}

// storedEnded reports whether the durable copy is known to say that pod of
// site has ended.
func (w *lastWriter) storedEnded(site, pod string) bool {
	return len(w.attempted) == 0 && valueSaysEnded(w.stored, site, pod)
}

// mayBeStoredEnded reports whether the durable copy may say that pod of site
// has ended: a write whose outcome is not known counts.
func (w *lastWriter) mayBeStoredEnded(site, pod string) bool {
	return valueSaysEnded(w.stored, site, pod) ||
		slices.ContainsFunc(w.attempted, func(a writerAttempt) bool { return valueSaysEnded(a.value, site, pod) })
}

// mayBeStoredWithout reports whether a restarted operator may read a durable
// copy that does not hold pod of site as a possible writer: it says that the
// pod has ended, leaves it out, or speaks of another site. A copy from before
// the failover the set was last written with is not read (restoreLastWriter),
// and neither is one that does not parse, which counts as an unknown pod.
func (w *lastWriter) mayBeStoredWithout(site, pod string) bool {
	without := func(raw string) bool {
		if raw == "" {
			return false
		}
		j, err := decodeLastWriter(raw)
		if err != nil || compareFailoverRecords(j.event(), w.event) < 0 {
			return false
		}
		return j.Site != site || !slices.ContainsFunc(j.Pods, func(p lastWriterPodJSON) bool { return p.Pod == pod && p.Ended == nil })
	}
	return without(w.stored) || slices.ContainsFunc(w.attempted, func(a writerAttempt) bool { return without(a.value) })
}

// A sender needs an open dispatch in every copy a successor might read,
// including a patch still in flight. A completed dispatch still protects
// the pod but cannot cover a retry.
func (w *lastWriter) mayBeStoredWithoutGrant(site, pod string) bool {
	without := func(raw string) bool {
		j, err := decodeLastWriter(raw)
		return err != nil || !j.hasGrant(site, pod) || slices.ContainsFunc(j.Grants, func(g lastWriterGrantJSON) bool {
			return g.Site == site && g.ClearsAcknowledgedForUID != ""
		})
	}
	return without(w.stored) || slices.ContainsFunc(w.attempted, func(a writerAttempt) bool { return without(a.value) })
}

func valueSaysEnded(raw, site, pod string) bool {
	if raw == "" {
		return false
	}
	j, err := decodeLastWriter(raw)
	return err == nil && j.ended(site, pod)
}

// unrecordedGrant identifies a pod admitted for a planned promotion,
// handoff, initial seed or restore repair ("" when it could not be named).
// The seed and repair also write the last-writer set ahead of the grant.
// out marks an exclusion, which is local to this process for a lease
// expiry. taken means a poll folded the pod into the writer set.
type unrecordedGrant struct {
	pod, by    string
	at         time.Time
	out, taken bool
	writeAhead bool      // planned or handoff grant, distinct from a direct lift
	restoredAt time.Time // local start of the previous sender bound
	sender     *grantSender
	// An unsent grant still excludes while a successor could read it.
	withdrawal *grantWithdrawal
	previous   *grantHistory // immutable for comparisons across I/O
}

type grantHistory struct{ pods []string }

// Immutable. Each attempt gets a distinct identity, even when the same
// pin retries at the same clock tick. Missing or zero means unbounded.
type grantSender struct {
	uid            types.UID
	acknowledgedAt time.Time
}

func (g unrecordedGrant) clearsAcknowledged() bool {
	return g.sender != nil && g.sender.uid != "" && !g.sender.acknowledgedAt.IsZero()
}

type grantDispatch struct {
	withdraw     func() // neither clear entered MySQL
	acknowledged func() // every dispatched statement returned success
}

func (g unrecordedGrant) previousPods() []string {
	if g.previous == nil {
		return nil
	}
	return g.previous.pods
}

func (g unrecordedGrant) siteWide() bool {
	return g.writeAhead && (g.pod == "" || g.previous != nil)
}

func (g unrecordedGrant) includes(pod string) bool {
	return g.pod == pod || slices.Contains(g.previousPods(), pod)
}

type grantWithdrawal struct {
	prev unrecordedGrant
	had  bool
}

func (w grantWithdrawal) restoreLocked(tm *TopologyManager, site string) {
	if w.had {
		// The old note may have been hidden by the new one when
		// voidEndedLocked heard the old pod during the API write.
		if w.prev.out && !w.prev.taken {
			w.prev.out = tm.writerOutLocked(site, w.prev.pod, tm.clock.Now())
		}
		tm.fence.unrecorded[site] = w.prev
	} else {
		delete(tm.fence.unrecorded, site)
	}
}

// unrecordedGrantLocked returns the pod of site that a promotion sent its
// clears to and never recorded, and whether there is one that may still hold
// writes. Callers hold tm.fence.mu.
func (tm *TopologyManager) unrecordedGrantLocked(site string, now time.Time) (pod string, may bool) {
	g, ok := tm.fence.unrecorded[site]
	if g.withdrawal != nil {
		return g.pod, true
	}
	// A taken grant is in the writer set. A cached lease exclusion
	// can be voided by a returning pod or a failure anywhere on site.
	if !ok || g.taken {
		return "", false
	}
	if g.writeAhead && g.includes("") {
		return "", true // only the complete site proof can settle this one
	}
	for _, prior := range g.previousPods() {
		if !tm.writerOutLocked(site, prior, now) {
			return prior, true
		}
	}
	return g.pod, !tm.writerOutLocked(site, g.pod, now)
}

// writerOutLocked reports whether pod of site, "" for one nobody could name,
// holds no writes: it has ended, or its lease has run out. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) writerOutLocked(site, pod string, now time.Time) bool {
	if pod != "" {
		return tm.podOutLocked(site, pod, now)
	}
	if failed, _ := tm.failedLocked(site); failed {
		return false
	}
	if ok, _, _ := tm.ghostFreeLocked(site, now, now); !ok {
		return false
	}
	for other := range tm.fence.pods[site] {
		if !tm.podOutLocked(site, other, now) {
			return false
		}
	}
	return true
}

// siteMayWriteLocked reports whether a pod of site that was granted writes, or
// was observed with them, may still hold them. Callers hold tm.fence.mu.
func (tm *TopologyManager) siteMayWriteLocked(site string, now time.Time) bool {
	if _, may := tm.unrecordedGrantLocked(site, now); may {
		return true
	}
	w := &tm.fence.writer
	return w.site == site && slices.ContainsFunc(w.pods, func(pod string) bool { return !tm.writerOutLocked(site, pod, now) })
}

// unrecordedGrantSitesLocked are the sites with such a pod, in name order.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) unrecordedGrantSitesLocked(now time.Time) []string {
	var sites []string
	for site := range tm.fence.unrecorded {
		if _, may := tm.unrecordedGrantLocked(site, now); may {
			sites = append(sites, site)
		}
	}
	sort.Strings(sites)
	return sites
}

// unrecordedGrantOf supplies a fallback identity when recording a
// promotion. A planned run or handoff owns its grant even if the pod
// has since stopped. An emergency promotion may have passed an earlier
// acknowledged grant at the legacy deadline. Only its own readback can
// identify that writer. Never borrow the missing pod's name or timestamp.
func (tm *TopologyManager) unrecordedGrantOf(site string, own bool) (pod string, at time.Time) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	g := h.fence.unrecorded[site]
	if _, may := h.unrecordedGrantLocked(site, h.clock.Now()); !own && (!may || g.clearsAcknowledged()) {
		return "", time.Time{}
	}
	return g.pod, g.at
}

// noteUnrecordedGrantLocked protects a target while its lift is admitted.
// A direct seed or repair has its own writer record. Only a handoff or
// planned promotion also adds a separate grant to the annotation.
func (tm *TopologyManager) noteUnrecordedGrantLocked(site, pod string, now time.Time) unrecordedGrant {
	if tm.fence.unrecorded == nil {
		tm.fence.unrecorded = make(map[string]unrecordedGrant)
	}
	g := unrecordedGrant{pod: pod, at: now}
	tm.fence.unrecorded[site] = g
	tm.noteGrantContactLocked(site, pod, now)
	return g
}

func (tm *TopologyManager) noteWriteGrantLocked(site, pod, by string, now time.Time) unrecordedGrant {
	g := tm.noteUnrecordedGrantLocked(site, pod, now)
	g.by, g.writeAhead = by, true
	tm.fence.unrecorded[site] = g
	return g
}

// nameUnrecordedGrant takes the pod that the confirmation of site's promotion
// named, on the session its clears went to, for the grant that could not name
// it. The grant keeps its time: an end of the pod since then stands.
func (tm *TopologyManager) nameUnrecordedGrant(site, pod string) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	if g, ok := h.fence.unrecorded[site]; ok && g.pod == "" && pod != "" {
		g.pod = pod
		h.fence.unrecorded[site] = g
	}
}

// A new claim cannot rely on an unrelated run's proof. A resumed
// planned claim is admitted separately, by its slot.
func (tm *TopologyManager) pendingGrantSite(except string) string {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	return h.pendingGrantSiteLocked(except, h.clock.Now())
}

func (tm *TopologyManager) pendingGrantSiteLocked(except string, now time.Time) string {
	for _, site := range tm.unrecordedGrantSitesLocked(now) {
		if site != except {
			return site
		}
	}
	return ""
}

// forgetOtherUnrecordedGrants retires only the sites this grant proved.
// In particular rollback proves just its target and a re-assert may have
// skipped a reader that was cloning.
func (tm *TopologyManager) forgetOtherUnrecordedGrants(granted string, proven ...string) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	for _, site := range proven {
		if site != granted {
			h.dropGrantLocked(site)
		}
	}
}

// noteGrantContactLocked notes a grant of writes to pod of site at the time
// at: it may renew its lease from then, and an end from before it is no end of
// the pod. Callers hold tm.fence.mu.
func (tm *TopologyManager) noteGrantContactLocked(site, pod string, at time.Time) {
	tm.noteReleaseRunningLocked(site, at, true)
	if pod == "" {
		if tm.fence.unaddressedAt == nil {
			tm.fence.unaddressedAt = make(map[string]time.Time)
		}
		if at.After(tm.fence.unaddressedAt[site]) {
			tm.fence.unaddressedAt[site] = at
		}
		return
	}
	if e, ok := tm.fence.ended[podKey{site, pod}]; ok && !e.at.After(at) {
		tm.voidEndedLocked(site, pod, "it was granted writes")
	}
	if p := tm.podLocked(site, pod, at); p != nil {
		if at.After(p.grantedAt) {
			p.grantedAt = at
		}
		if at.After(p.heard) {
			p.heard = at
		}
	}
}

// targetPodGate records the target before either clear. Only the pod on
// this pinned session can use the grant. If the write took a round trip,
// the source fence and the rest of the gate must still hold afterwards.
func (tm *TopologyManager) targetPodGate(ctx context.Context, site, by string, sess mysql.Session, recheck func(context.Context) error) (*grantDispatch, error) {
	if !tm.fenceGateEnabled() {
		return nil, nil
	}
	start := tm.clock.Now()
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		return nil, err
	}
	durable := tm.writerDurable()
	now := tm.clock.Now()
	pod := ""
	if id.identified {
		pod = tm.observeSQL(site, id.probe, start, now)
	}
	held := func(err error) (*grantDispatch, error) {
		tm.logger.Error("write grant held before the clears", "fg", tm.cfg.Name, "site", site, "pod", pod, "by", by, "error", err)
		return nil, err
	}
	h := tm.lockGrantHolder()
	unlock := func() {
		h.fence.mu.Unlock()
		h.mu.RUnlock()
	}
	if err := h.checkGrantLocked(site, pod, now); err != nil {
		unlock()
		return held(err)
	}
	if durable && (h != tm || h.stopped.Load()) {
		unlock()
		return held(errTopologyManagerReplaced)
	}
	if durable && h.fence.writer.site == "" {
		unlock()
		return held(errors.New("no last writer to record the grant with"))
	}
	prev, had := h.fence.unrecorded[site]
	undo := grantWithdrawal{prev: prev, had: had}
	prevMustStore := h.fence.writer.mustStore
	prevUnaddressed := h.fence.unaddressedAt[site]
	var prevGranted time.Time
	if c := h.fence.pods[site][pod]; c != nil {
		prevGranted = c.grantedAt
	}
	// The durable exclusion of the prior pod must survive a crash in
	// the patch as well as a failed withdrawal. Keep the previous names
	// in this site's one entry until the promotion is recorded.
	var prior []string
	if had && !prev.taken {
		for _, name := range append(slices.Clone(prev.previousPods()), prev.pod) {
			if name != pod && !h.stoppedLocked(site, name) {
				prior = append(prior, name)
			}
		}
	}
	if len(prior) > maxWriterPods {
		unlock()
		return held(errors.New("too many prior grant pods awaiting proof"))
	}
	grant := h.noteWriteGrantLocked(site, pod, by, now)
	grant.sender = &grantSender{}
	if v := h.fence.podLookups[podKey{site, pod}]; pod != "" && v.listed && !v.conflict && len(prior) == 0 {
		grant.sender.uid = v.uid
	}
	h.endHoldLocked(site, "the target was admitted for promotion")
	if len(prior) > 0 {
		grant.previous = &grantHistory{pods: prior}
	}
	h.fence.unrecorded[site] = grant
	write := durable && (!had || prev.pod != pod || h.fence.writer.mayBeStoredWithoutGrant(site, pod))
	if write {
		h.fence.writer.mustStore = true
	}
	unlock()

	withdraw := func() {
		h := tm.lockGrantHolder()
		if g, ok := h.fence.unrecorded[site]; !ok || g != grant {
			h.fence.mu.Unlock()
			h.mu.RUnlock()
			return
		}
		w := &h.fence.writer
		j, _ := decodeLastWriter(w.stored)
		clean := len(w.attempted) == 0 && !j.hasGrant(site, pod)
		if clean || !durable || (had && !prev.taken && prev.pod == pod) {
			undo.restoreLocked(h, site)
			if clean && write {
				w.mustStore = prevMustStore
			}
			if c := h.fence.pods[site][pod]; c != nil && c.grantedAt.Equal(now) {
				c.grantedAt = prevGranted
			}
			if pod == "" && h.fence.unaddressedAt[site].Equal(now) {
				if prevUnaddressed.IsZero() {
					delete(h.fence.unaddressedAt, site)
				} else {
					h.fence.unaddressedAt[site] = prevUnaddressed
				}
			}
		} else {
			grant.withdrawal = &undo
			h.fence.unrecorded[site] = grant
		}
		// Intervening answers may have renewed a lease. Any remaining
		// proof starts a new publication, never reuses the old token.
		h.reconcileProofsLocked(h.clock.Now())
		h.fence.mu.Unlock()
		h.mu.RUnlock()
		tm.flushLastWriterSoon(ctx)
	}
	dispatch := &grantDispatch{withdraw: withdraw, acknowledged: func() {
		// A later successful attempt says nothing about a lost reply
		// from any prior sender. Leave the combined grant unbounded.
		if grant.sender.uid == "" || had && !prev.taken && (!prev.clearsAcknowledged() || prev.sender.uid != grant.sender.uid) {
			return
		}
		h := tm.lockFenceHolder()
		defer h.fence.mu.Unlock()
		if current := h.fence.unrecorded[site]; current == grant {
			current.sender = &grantSender{uid: grant.sender.uid, acknowledgedAt: h.clock.Now()}
			h.fence.unrecorded[site] = current
		}
	}}
	if !durable {
		return dispatch, nil
	}
	if write {
		err = tm.flushGrant(ctx)
		if err == nil && recheck != nil {
			err = recheck(ctx)
		}
	}
	if err == nil && !tm.leadershipValid(tm.clock.Now()).ok {
		err = errors.New("leadership is no longer valid for the clears")
	}
	if err == nil {
		tm.mu.RLock()
		tm.fence.mu.Lock()
		switch {
		case ctx.Err() != nil:
			err = ctx.Err()
		case tm.heir.Load() != nil || tm.stopped.Load():
			err = errTopologyManagerReplaced
		case tm.fence.unrecorded[site] != grant || tm.fence.writer.mayBeStoredWithoutGrant(site, pod):
			err = errors.New("the stored writer record no longer proves the grant")
		case tm.stoppedLocked(site, pod):
			err = errors.New("the target pod ended during the write")
		default:
			// Re-test the original exclusions with all intervening
			// evidence. Our own unnamed note must not block itself.
			undo.restoreLocked(tm, site)
			err = tm.checkGrantLocked(site, pod, tm.clock.Now())
			tm.fence.unrecorded[site] = grant
		}
		tm.fence.mu.Unlock()
		tm.mu.RUnlock()
	}
	if err != nil {
		withdraw()
		return held(err)
	}
	return dispatch, nil
}

// checkTargetClear is a local check on the two dispatch paths. The pin
// was granted on this manager, and the prior pods must still be excluded.
func (tm *TopologyManager) checkTargetClear(site string) error {
	if !tm.fenceGateEnabled() {
		return nil
	}
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	g, ok := h.fence.unrecorded[site]
	now := h.clock.Now()
	if tm.writerDurable() {
		if tm != h || h.stopped.Load() {
			return errTopologyManagerReplaced
		}
		if !ok || g.taken || h.fence.writer.mayBeStoredWithoutGrant(site, g.pod) || !tm.leadershipValid(now).ok {
			return errors.New("the write grant is no longer proven")
		}
	}
	if !ok {
		return nil
	}
	if h.stoppedLocked(site, g.pod) || g.withdrawal != nil || g.clearsAcknowledged() {
		return errors.New("the target grant ended before the clear")
	}
	for _, name := range g.previousPods() {
		if !h.writerOutLocked(site, name, now) {
			return fmt.Errorf("previously granted pod %q of %s may still hold writes", name, site)
		}
	}
	// As at the post-patch gate, don't ask an unnamed grant to
	// exclude itself. All other evidence remains visible.
	delete(h.fence.unrecorded, site)
	err := h.checkGrantLocked(site, g.pod, now)
	h.fence.unrecorded[site] = g
	return err
}

func (tm *TopologyManager) checkGrantLocked(site, pod string, now time.Time) error {
	if tm.fence.unrecorded[site].withdrawal != nil {
		return errors.New("previous grant withdrawal is not durable")
	}
	if tm.fence.writer.foreign {
		return errLastWriterForeign
	}
	for _, e := range tm.possibleWritersLocked(now) {
		switch {
		case (e.kind == grantWait || e.kind == grantStorageWait) && e.site != site:
			return fmt.Errorf("site %q still has an unrecorded write grant", e.site)
		case e.kind == sqlWriter && e.site == site && (e.pod == "" || e.pod != pod):
			return fmt.Errorf("site %q still has a writable read for another pod %q", site, e.pod)
		}
	}
	if quiet, siblings := tm.peerPodsNotWritableLocked(site, pod, now); !quiet {
		return fmt.Errorf("site %q has other writable pods %v", site, siblings)
	}
	if v := tm.writersExcludedLocked(site, pod, "", "", now); !v.ok {
		return fmt.Errorf("%q answers from pod %q, and %s, which may be writable, is not proven stopped or out of its lease",
			site, pod, strings.Join(writerOpenText(v.open), ", "))
	}
	return nil
}

// flushGrant bounds the entire foreground wait, including queueing behind
// a failover or a confirmation. A late answer still settles its attempt
// under the same serializer, even if the caller has withdrawn the grant.
func (tm *TopologyManager) flushGrant(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, attemptWriteBound)
	defer cancel()
	tm.endBackgroundFlush()
	if tm.inlineWriter() && tm.failoverStateWriteMu.TryLock() {
		defer tm.failoverStateWriteMu.Unlock()
		if err := tm.storeLastWriterLocked(ctx); err != nil {
			return err
		}
		return ctx.Err()
	}
	done := make(chan error, 1)
	tm.detachedWork.Add(1)
	go func() {
		defer tm.detachedWork.Done()
		done <- tm.storeLastWriter(ctx)
	}()
	select {
	case err := <-done:
		if err != nil {
			return err
		}
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// The seed and repair already passed their own peer, identity and
// writer checks. Use the same in-flight exclusion as a forward promotion
// until the polls observe the writer. Withdrawing a demotion alone leaves
// a window for the proof driver to publish it again during the clears.
func (tm *TopologyManager) admitDirectLift(site, pod, why string) (func(), error) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	if h != tm || h.stopped.Load() {
		return nil, errTopologyManagerReplaced
	}
	h.withdrawDemotionLocked(site, why)
	if !h.fenceGateEnabled() {
		h.endHoldLocked(site, why)
		return func() {}, nil
	}
	return h.admitTargetLocked(site, pod, h.clock.Now(), why), nil
}

// The hold withdrawal and the admission must be visible to the proof
// driver in the same snapshot. Callers hold the current gate's fence.mu.
func (tm *TopologyManager) admitTargetLocked(site, pod string, now time.Time, why string) func() {
	prev, had := tm.fence.unrecorded[site]
	admission := tm.noteUnrecordedGrantLocked(site, pod, now)
	tm.endHoldLocked(site, why)
	return func() {
		h := tm.lockGrantHolder()
		defer h.mu.RUnlock()
		defer h.fence.mu.Unlock()
		if g, ok := h.fence.unrecorded[site]; !ok || g != admission {
			return
		}
		if had {
			h.fence.unrecorded[site] = prev
		} else {
			delete(h.fence.unrecorded, site)
		}
		// The intervening answers could grant a lease. Start a new
		// publication for any outstanding evidence, never reuse the old one.
		h.reconcileProofsLocked(h.clock.Now())
	}
}

// targetGrantSettled reports, before a rolled-back planned failover gives the
// source its writes back, that no pod of the target its clears went to, or
// that a poll saw writable since, may still hold them: the target answers
// read-only from that pod, or the pod is excluded.
func (tm *TopologyManager) targetGrantSettled(ctx context.Context, tgt *siteTracker) error {
	h := tm.lockFenceHolder()
	may := h.siteMayWriteLocked(tgt.name, h.clock.Now())
	h.fence.mu.Unlock()
	if !may {
		return nil
	}
	var sess mysql.Session
	if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		sess, err = tgt.mysql.PinSession(c)
		return err
	}); err != nil {
		return err
	}
	defer func() { _ = sess.Close() }()
	start := tm.clock.Now()
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		return err
	}
	pod := tm.observeGrantProbe(tgt.name, id, start)
	if !id.probe.ReadOnly {
		return fmt.Errorf("site %s answers writable", tgt.name)
	}
	return tm.otherGrantOutstanding(tgt.name, pod)
}

// writerView is the writer set a decision reads: the gate's, or the last
// primary when the gate has none yet. Callers hold tm.fence.mu.
func (tm *TopologyManager) writerViewLocked(lastSite, lastPod string) (site string, pods []string) {
	if w := &tm.fence.writer; w.site != "" {
		return w.site, w.pods
	}
	if lastSite == "" {
		return "", nil
	}
	return lastSite, []string{lastPod}
}

// writerVerdict says whether a pod may get writes beside the writer set.
type writerVerdict struct {
	ok bool
	// podCheck says how: samePod, ended or ghostFree ("" when the set is
	// another site's).
	podCheck string
	// open are the entries that are not excluded; armedAt is when they may
	// be, zero when no witness bounds them.
	open    []string
	armedAt time.Time
}

// writersExcludedLocked applies the rule to a grant to pod p of site ("" when
// the pod cannot be named). Callers hold tm.fence.mu.
func (tm *TopologyManager) writersExcludedLocked(site, p string, lastSite, lastPod string, now time.Time) writerVerdict {
	return tm.checkWritersLocked(site, p, lastSite, lastPod, now, false)
}

// Only a labelled re-assert or emergency candidate check can pass a
// grant at its legacy deadline. Both hold mu and fence.mu. This never
// excludes an independent entry of the writer set or a returning pod.
func (tm *TopologyManager) checkWritersLocked(site, p, lastSite, lastPod string, now time.Time, allowLegacy bool) writerVerdict {
	wsite, pods := tm.writerViewLocked(lastSite, lastPod)
	if wsite != site {
		pods = nil
	}
	pods = slices.Clone(pods)
	if name, may := tm.unrecordedGrantLocked(site, now); may {
		g := tm.fence.unrecorded[site]
		for _, candidate := range append(slices.Clone(g.previousPods()), g.pod) {
			if allowLegacy && p != "" &&
				g.writeAhead && g.withdrawal == nil && tm.legacyPeerCoveredLocked(tm.grantObligationLocked(site, candidate, g)) {
				continue
			}
			if (candidate == name || !tm.writerOutLocked(site, candidate, now)) && !slices.Contains(pods, candidate) {
				pods = append(pods, candidate)
			}
		}
	}
	for _, name := range tm.heardSinceGoneLocked(site, p) {
		if !slices.Contains(pods, name) {
			pods = append(pods, name)
		}
	}
	if len(pods) == 0 {
		return writerVerdict{ok: true}
	}
	if wsite == site && tm.fence.writer.foreign {
		// Another process's record replaced this set: it decides nothing
		// until the manager is started again from the group.
		return writerVerdict{open: pods}
	}
	from := now.Add(-tm.fenceGateWindowLocked())
	named := p != ""
	if !named {
		// A server whose hostname names no pod: when a single pod of the
		// site was heard and no unheard one can hold a lease, it is that
		// one.
		var heard []string
		for _, name := range tm.heardPodsLocked(site, from) {
			if !tm.endedLocked(site, name) {
				heard = append(heard, name)
			}
		}
		if len(heard) == 1 {
			p = heard[0]
		}
	}
	v := writerVerdict{podCheck: podCheckEnded}
	for _, name := range pods {
		switch {
		case name != "" && name == p && named:
			// Never by the guess above: a replacement no listing has shown
			// yet cannot be named either.
			if v.podCheck == podCheckEnded {
				v.podCheck = podCheckSamePod
				if by := tm.fence.writer.aheadBy; by != "" && len(pods) == 1 {
					v.podCheck = by
				}
			}
		case tm.stoppedLocked(site, name):
		case tm.endedLocked(site, name):
			v.podCheck = podCheckGhostFree
		case name == "" && !tm.fence.sqlIdentified[site]:
			// The site's server never said which pod it runs in (a session
			// without identity reads): there is no pod to tell apart.
		default:
			v.open = append(v.open, name)
		}
	}
	if len(v.open) == 0 && (named || !tm.fence.sqlIdentified[site]) {
		v.ok = true
		return v
	}
	ghostFree, armedAt, _ := tm.ghostFreeLocked(site, now, now)
	v.armedAt = armedAt
	unheard := true
	wait := func(name string) {
		if c := tm.fence.pods[site][name]; c != nil && !c.heard.Before(from) {
			unheard = false
			if t := c.heard.Add(tm.fenceGateWindowLocked()); !v.armedAt.IsZero() && t.After(v.armedAt) {
				v.armedAt = t
			}
		}
	}
	for _, name := range v.open {
		if name != "" {
			wait(name)
			continue
		}
		for other := range tm.fence.pods[site] {
			// The guess above does not excuse the pod it names either.
			if (!named || other != p) && !tm.endedLocked(site, other) {
				wait(other)
			}
		}
	}
	if failed, _ := tm.failedLocked(site); !failed && ghostFree && unheard {
		v.ok, v.podCheck = true, podCheckGhostFree
	}
	return v
}

// writersEndedLocked reports whether pod p of site may get writes because
// every other entry of the writer set is excluded for good (endedLocked).
// Callers hold tm.fence.mu.
func (tm *TopologyManager) writersEndedLocked(site, p string) bool {
	w := &tm.fence.writer
	if w.site != site || p == "" || len(w.pods) == 0 || w.foreign {
		return false
	}
	for _, name := range w.pods {
		if (name == "" || name != p) && !tm.endedLocked(site, name) {
			return false
		}
	}
	if len(tm.heardSinceGoneLocked(site, p)) > 0 {
		return false
	}
	name, may := tm.unrecordedGrantLocked(site, tm.clock.Now())
	return !may || name == p
}

// writerOpenText names the open entries for a log line or an Event.
func writerOpenText(open []string) []string {
	out := make([]string, len(open))
	for i, name := range open {
		if name == "" {
			name = "(a pod the operator could not identify)"
		}
		out[i] = name
	}
	sort.Strings(out)
	return out
}

// grantWriterLocked makes pod of site the only entry of the writer set: it
// was granted writes at the time at, after every other entry was excluded. A
// grant is a contact: the pod may renew its lease from then. What was heard of
// the pod since stands, its end included. Callers hold tm.fence.mu.
func (tm *TopologyManager) grantWriterLocked(site, pod string, event FailoverRecord, at time.Time) {
	w := &tm.fence.writer
	if w.site == site {
		for _, name := range w.pods {
			if name != pod {
				tm.excludeWriterLocked(name)
			}
		}
	} else {
		w.excluded = nil
	}
	w.site, w.pods, w.aheadBy = site, []string{pod}, ""
	w.advanceEvent(event)
	// A labelled emergency lift of a replacement does not prove the
	// missing pod stopped. Keep its receipt separate from the new writer.
	if !tm.keptLegacyGrantLocked(site, pod) {
		tm.dropGrantLocked(site)
	}
	tm.noteGrantContactLocked(site, pod, at)
}

func (tm *TopologyManager) keptLegacyGrantLocked(site, pod string) bool {
	g := tm.fence.unrecorded[site]
	return g.pod != pod && !g.taken && g.clearsAcknowledged() && !tm.writerOutLocked(site, g.pod, tm.clock.Now())
}

// landedWriterLocked makes pod of site the only entry after a promotion that
// landed on it was found on another pod of the site: pod was excluded for
// that first (attemptCandidateExcluded), which stands. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) landedWriterLocked(site, pod string, event FailoverRecord, now time.Time) {
	e, ok := tm.fence.ended[podKey{site, pod}]
	if !ok {
		e = podEnded{reason: endedLeaseExpired, at: now}
	}
	w := &tm.fence.writer
	w.site, w.pods, w.excluded = site, []string{pod}, nil
	w.advanceEvent(event)
	if tm.fence.ended == nil {
		tm.fence.ended = make(map[podKey]podEnded)
	}
	tm.fence.ended[podKey{site, pod}] = e
}

// observeWriterLocked takes the unique writable primary a poll observed: a
// pod of the set's site joins it, and entries that are excluded leave. "" is
// a site whose pod could not be named. Callers hold tm.fence.mu.
func (tm *TopologyManager) observeWriterLocked(site, pod string, event FailoverRecord, now time.Time) {
	w := &tm.fence.writer
	w.aheadBy = ""
	w.advanceEvent(event)
	// Only a named pod can be folded into the set by observation. A
	// replacement answering writable does not identify an unnamed grant.
	var unrecorded []string
	if g, ok := tm.fence.unrecorded[site]; ok && !g.taken && (!g.writeAhead || !g.includes("")) && !tm.keptLegacyGrantLocked(site, pod) {
		unrecorded = append(slices.Clone(g.previousPods()), g.pod)
		// Its promotion may be recorded only now: an end of the pod since the
		// grant stands then.
		g.out, g.taken = true, true
		tm.fence.unrecorded[site] = g
	}
	tm.fence.podsGone = nil
	if w.site != site {
		w.site, w.pods, w.excluded = site, []string{pod}, nil
	}
	for _, name := range unrecorded {
		if !slices.Contains(w.pods, name) {
			w.pods = append(slices.Clone(w.pods), name)
		}
	}
	if pod == "" {
		return
	}
	if !slices.Contains(w.pods, pod) {
		// The pod the operator could not name is this one: nothing else was
		// granted writes, and no answer named another pod, since. A pod
		// that is in the set by name already does not stand for it.
		w.pods = slices.DeleteFunc(slices.Clone(w.pods), func(name string) bool { return name == "" })
		w.excluded = slices.DeleteFunc(slices.Clone(w.excluded), func(name string) bool { return name == pod })
		w.pods = append(w.pods, pod)
	}
	if len(w.pods) == 1 {
		return
	}
	ghostFree, _, _ := tm.ghostFreeLocked(site, now, now)
	failed, _ := tm.failedLocked(site)
	from := now.Add(-tm.fenceGateWindowLocked())
	quiet := func(name string) bool {
		c := tm.fence.pods[site][name]
		return !failed && ghostFree && (c == nil || c.heard.Before(from))
	}
	w.pods = slices.DeleteFunc(slices.Clone(w.pods), func(name string) bool {
		if name == pod {
			return false
		}
		out := tm.endedLocked(site, name) || quiet(name)
		if name == "" && !tm.endedLocked(site, name) {
			for other := range tm.fence.pods[site] {
				out = out && (other == pod || tm.endedLocked(site, other) || quiet(other))
			}
		}
		if out {
			tm.excludeWriterLocked(name)
		}
		return out
	})
	if len(w.pods) > maxWriterPods {
		w.pods = []string{"", pod}
	}
}

// excludeWriterLocked records that pod leaves the writer set, when it stopped
// (lastWriter.excluded). Callers hold tm.fence.mu.
func (tm *TopologyManager) excludeWriterLocked(pod string) {
	w := &tm.fence.writer
	if pod == "" || slices.Contains(w.excluded, pod) || !tm.stoppedLocked(w.site, pod) {
		return
	}
	w.excluded = appendExcluded(w.excluded, pod)
}

// appendExcluded adds pod to excluded, unless it is unknown or there already,
// and keeps the latest maxExcludedWriters.
func appendExcluded(excluded []string, pod string) []string {
	if pod == "" || slices.Contains(excluded, pod) {
		return excluded
	}
	excluded = append(slices.Clone(excluded), pod)
	if n := len(excluded) - maxExcludedWriters; n > 0 {
		excluded = append([]string(nil), excluded[n:]...)
	}
	return excluded
}

// advanceEvent moves the set to the failover event, and never back: a manager
// that has not yet heard of the failover a retired one recorded would have the
// set stored as from before it, which a restart discards.
func (w *lastWriter) advanceEvent(event FailoverRecord) {
	if compareFailoverRecords(event, w.event) >= 0 {
		w.event = eventOf(event)
	}
}

// eventOf is rec without what the last-writer record does not store.
func eventOf(rec FailoverRecord) FailoverRecord {
	return FailoverRecord{LastFailover: rec.LastFailover.UTC().Truncate(time.Second), LastFailoverTarget: rec.LastFailoverTarget, Sequence: rec.Sequence}
}

// writerContentLocked is the writer set as stored, without its generation.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) writerContentLocked(event FailoverRecord) lastWriterJSON {
	w := &tm.fence.writer
	j := lastWriterJSON{V: lastWriterVersion, GroupUID: string(tm.groupUID), Site: w.site, Excluded: slices.Clone(w.excluded)}
	if event = eventOf(event); !event.IsZero() {
		j.Failover = &lastWriterFailoverJSON{Sequence: event.Sequence, Time: event.LastFailover, Target: event.LastFailoverTarget}
	}
	for _, name := range w.pods {
		p := lastWriterPodJSON{Pod: name}
		if e, ok := tm.fence.ended[podKey{w.site, name}]; ok && e.reason != endedLeaseExpired {
			p.Ended = &lastWriterPodEndedJSON{Reason: e.reason, At: e.at.UTC().Truncate(time.Second)}
		}
		j.Pods = append(j.Pods, p)
	}
	j.setConfirmed(tm.confirmedEndsLocked())
	for _, site := range slices.Sorted(maps.Keys(tm.fence.unrecorded)) {
		g := tm.fence.unrecorded[site]
		if undo := g.withdrawal; undo != nil {
			if !undo.had {
				continue
			}
			g = undo.prev
		}
		// A lease exclusion (out) is local to this operator process.
		if g.taken || !g.writeAhead {
			continue
		}
		names := append(slices.Clone(g.previousPods()), g.pod)
		names = slices.DeleteFunc(names, func(name string) bool { return tm.stoppedLocked(site, name) })
		if n := len(names); n > 0 {
			entry := lastWriterGrantJSON{Site: site, Pod: names[n-1], At: g.at.UTC().Truncate(time.Second), By: g.by, PreviousPods: names[:n-1]}
			if g.clearsAcknowledged() && !g.siteWide() {
				entry.ClearsAcknowledgedForUID = g.sender.uid
			}
			j.Grants = append(j.Grants, entry)
		}
	}
	return j
}

// confirmedEndsLocked is every pod an administrator said has stopped. Callers
// hold tm.fence.mu.
func (tm *TopologyManager) confirmedEndsLocked() []lastWriterConfirmedJSON {
	var out []lastWriterConfirmedJSON
	for k, e := range tm.fence.ended {
		if e.reason == endedConfirmed {
			out = append(out, lastWriterConfirmedJSON{Site: k.site, Pod: k.pod, At: e.at.UTC().Truncate(time.Second)})
		}
	}
	return out
}

// writerContentKey is what j says, whoever wrote it and when.
func writerContentKey(j lastWriterJSON) string {
	j.Generation, j.Writer, j.At = 0, "", time.Time{}
	b, err := json.Marshal(j)
	if err != nil {
		return ""
	}
	return string(b)
}

// writerDirtyLocked reports whether the durable copy of the writer set must
// be written, as it must while the outcome of a write is not known. Without
// one, status.fenceGate.lastPrimary says as much as a single pod that has not
// ended needs. Callers hold tm.fence.mu.
func (tm *TopologyManager) writerDirtyLocked() bool {
	w := &tm.fence.writer
	if w.site == "" || w.foreign {
		return false
	}
	if w.mustStore || len(w.attempted) > 0 {
		return true
	}
	want := tm.writerContentLocked(w.event)
	if w.stored == "" {
		// An unknown-pod confirmation is tied to the record generation
		// even when only an anonymous release observation needs it.
		for site, p := range tm.fence.releaseProofs {
			// A writable poll of the serving primary is not a reason
			// to write an extra record. If it becomes the peer holding
			// up recovery, its evidence hold requests the generation.
			if p.unknownRelease() && (site != w.site || tm.fence.holds[site] != nil) {
				return true
			}
		}
		for _, g := range tm.fence.unrecorded {
			if g.pod == "" && !g.out {
				// A confirmation about it names the record's generation
				// (confirmPodGoneRequest).
				return true
			}
		}
		if len(want.Grants) > 0 || len(want.Pods) != 1 || want.Pods[0].Ended != nil || len(want.Confirmed) > 0 {
			return true
		}
		return want.Pods[0].Pod == "" && tm.fence.sqlIdentified[w.site]
	}
	have, err := decodeLastWriter(w.stored)
	if err != nil || have.GroupUID != want.GroupUID || have.Site != want.Site || !slices.Equal(have.Excluded, want.Excluded) ||
		!slices.EqualFunc(have.Confirmed, want.Confirmed, func(a, b lastWriterConfirmedJSON) bool { return a.Site == b.Site && a.Pod == b.Pod }) ||
		compareFailoverRecords(want.event(), have.event()) > 0 {
		return true
	}
	// Grant identity is the site and pod. A retry on the same pod does
	// not require a patch just to refresh its timestamp or operation.
	if len(have.Grants) != len(want.Grants) || slices.ContainsFunc(want.Grants, func(g lastWriterGrantJSON) bool {
		return !slices.ContainsFunc(have.Grants, func(h lastWriterGrantJSON) bool {
			return h.Site == g.Site && h.Pod == g.Pod && h.ClearsAcknowledgedForUID == g.ClearsAcknowledgedForUID && slices.Equal(h.PreviousPods, g.PreviousPods)
		})
	}) {
		return true
	}
	return !slices.EqualFunc(have.Pods, want.Pods, func(a, b lastWriterPodJSON) bool {
		return a.Pod == b.Pod && (a.Ended == nil) == (b.Ended == nil) && (a.Ended == nil || a.Ended.Reason == b.Ended.Reason)
	})
}

// beginWriterWriteLocked encodes the writer set for a write that also
// carries rec, or none (the zero record). A value that says the same and
// whose outcome is not known is sent again, so a store that stays away does
// not make the list grow. Callers hold tm.fence.mu.
func (tm *TopologyManager) beginWriterWriteLocked(rec FailoverRecord) (LastWriterWrite, bool) {
	w := &tm.fence.writer
	if w.site == "" || w.foreign {
		return LastWriterWrite{}, false
	}
	if !rec.IsZero() {
		w.advanceEvent(rec)
	}
	return tm.beginWriterContentLocked(tm.writerContentLocked(w.event), "")
}

// beginWriterContentLocked is beginWriterWriteLocked for what j says, and for
// the confirm-pod-gone request it serves ("" for none). Only a write for the
// same request is sent again under its value: that value on the group says
// that this very request was taken off it.
func (tm *TopologyManager) beginWriterContentLocked(j lastWriterJSON, request string) (LastWriterWrite, bool) {
	w := &tm.fence.writer
	if w.foreign {
		return LastWriterWrite{}, false
	}
	a := writerAttempt{content: writerContentKey(j), request: request}
	out := LastWriterWrite{Accept: []string{w.stored}, Request: request}
	kept := make([]writerAttempt, 0, len(w.attempted)+1)
	for _, old := range w.attempted {
		out.Accept = append(out.Accept, old.value)
		if old.content == a.content && old.request == a.request {
			a.value, a.unknown = old.value, old.unknown
			continue
		}
		kept = append(kept, old)
	}
	if a.value == "" {
		w.generation++
		j.Generation, j.Writer, j.At = w.generation, demoteTokenNonce(), tm.clock.Now().UTC().Truncate(time.Second)
		b, err := json.Marshal(j)
		if err != nil {
			return LastWriterWrite{}, false
		}
		a.value = string(b)
	}
	w.attempted = append(kept, a)
	out.Value = a.value
	return out, true
}

// endWriterWriteLocked takes the outcome of a write. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) endWriterWriteLocked(write LastWriterWrite, err error) {
	w := &tm.fence.writer
	at := slices.IndexFunc(w.attempted, func(a writerAttempt) bool { return a.value == write.Value })
	var found *foreignLastWriterError
	switch {
	case err == nil && at < 0:
		// A later write of this process landed over it and answered first.
	case err == nil:
		w.stored = write.Value
		if at == len(w.attempted)-1 {
			w.mustStore = false
		}
		// What was attempted before it is overwritten for good: a store
		// that still holds one of those refuses this value's successor no
		// more than it would this one.
		w.attempted = append([]writerAttempt(nil), w.attempted[at+1:]...)
		if len(w.attempted) == 0 {
			for site, g := range tm.fence.unrecorded {
				if g.withdrawal != nil && tm.grantEndStoredLocked(site, g.pod) {
					g.withdrawal.restoreLocked(tm, site)
				}
			}
		}
	case errors.Is(err, errLastWriterForeign) && at >= 0:
		w.attempted = slices.Delete(slices.Clone(w.attempted), at, at+1)
		// Refused for a value this process wrote later (a retired manager's
		// write that lost the race with its successor's): nothing foreign.
		w.foreign = !errors.As(err, &found) || (found.stored != w.stored &&
			!slices.ContainsFunc(w.attempted, func(a writerAttempt) bool { return a.value == found.stored }))
	case at >= 0 && lastWriterWriteRefused(err) && !w.attempted[at].unknown:
		w.attempted = slices.Delete(slices.Clone(w.attempted), at, at+1)
	case at >= 0:
		w.attempted[at].unknown = true
	}
}

// lastWriterWriteRefused reports whether the API server refused a write of the
// record outright, so that nothing of it is stored or can land later.
func lastWriterWriteRefused(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsNotFound(err) || apierrors.IsBadRequest(err) ||
		apierrors.IsConflict(err) || errors.Is(err, errFailoverGroupReplaced) || errors.Is(err, errConfirmPodGoneWithdrawn)
}

// flushLastWriter stores the writer set when its durable copy differs. nil
// says it is stored, or that this manager has no store for it.
func (tm *TopologyManager) flushLastWriter(ctx context.Context) error {
	tm.fenceHolder().endBackgroundFlush()
	return tm.storeLastWriter(context.WithoutCancel(ctx))
}

// endBackgroundFlush ends a write flushLastWriterSoon started, for a write
// that a grant or a failover's record waits for: it carries the set too.
func (tm *TopologyManager) endBackgroundFlush() {
	if cancel := tm.writerFlush.Load(); cancel != nil {
		(*cancel)()
	}
}

func (tm *TopologyManager) storeLastWriter(ctx context.Context) error {
	h := tm.fenceHolder()
	if !h.writerDurable() {
		return nil
	}
	h.failoverStateWriteMu.Lock()
	defer h.failoverStateWriteMu.Unlock()
	return h.storeLastWriterLocked(ctx)
}

func (h *TopologyManager) storeLastWriterLocked(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err // endBackgroundFlush: the write it made way for carries the set
	}
	h.fence.mu.Lock()
	if h.fence.writer.foreign {
		h.fence.mu.Unlock()
		return errLastWriterForeign
	}
	if !h.writerDirtyLocked() {
		h.fence.mu.Unlock()
		return nil
	}
	h.fence.mu.Unlock()
	wctx, cancel := context.WithTimeout(ctx, failoverStateWriteTimeout)
	defer cancel()
	werr, _ := h.writeLastWriter(wctx, FailoverRecord{})
	if werr != nil && ctx.Err() == nil {
		h.logger.Error("last-writer record write failed; retrying every poll", "error", werr)
	}
	return werr
}

func (tm *TopologyManager) inlineWriter() bool {
	s, ok := tm.failoverState.(interface{ SynchronousLastWriterWrites() bool })
	return ok && s.SynchronousLastWriterWrites()
}

// flushLastWriterSoon is flushLastWriter for a poll and a wake, which decide
// failovers and do not wait for the API server: the write runs beside them,
// one at a time. A change made meanwhile is written by the next call.
func (tm *TopologyManager) flushLastWriterSoon(ctx context.Context) {
	h := tm.fenceHolder()
	if !h.writerDurable() {
		return
	}
	h.fence.mu.Lock()
	dirty := h.writerDirtyLocked()
	h.fence.mu.Unlock()
	if !dirty {
		return
	}
	if h.inlineWriter() {
		// A withdrawal after a lock timeout must not queue on that
		// same lock again. The next poll retries a dirty record.
		if h.failoverStateWriteMu.TryLock() {
			defer h.failoverStateWriteMu.Unlock()
			_ = h.storeLastWriterLocked(context.WithoutCancel(ctx))
		}
		return
	}
	wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	if !h.writerFlush.CompareAndSwap(nil, &cancel) {
		cancel()
		return
	}
	tm.detachedWork.Add(1)
	go func() {
		defer tm.detachedWork.Done()
		defer h.writerFlush.Store(nil)
		defer cancel()
		_ = tm.storeLastWriter(wctx)
	}()
}

// writeLastWriter writes rec, when there is one, with the writer set the
// gate holds, in one write. The writer set's outcome is noted; recErr is the
// failover record's. Callers hold failoverStateWriteMu of fenceHolder.
func (tm *TopologyManager) writeLastWriter(ctx context.Context, rec FailoverRecord) (writerErr, recErr error) {
	recorder, ok := tm.failoverState.(LastWriterRecorder)
	h := tm.fenceHolder()
	var w LastWriterWrite
	if ok {
		h.fence.mu.Lock()
		w, ok = h.beginWriterWriteLocked(rec)
		h.fence.mu.Unlock()
	}
	if !ok {
		if rec.IsZero() {
			return nil, nil
		}
		return nil, tm.failoverState.RecordFailoverState(ctx, rec)
	}
	writerErr, recErr = recorder.RecordLastWriter(ctx, rec, w)
	h.noteWriterWrite(w, writerErr)
	return writerErr, recErr
}

// noteWriterWrite takes the outcome of a write of the record. Called on the
// manager that holds the gate.
func (tm *TopologyManager) noteWriterWrite(w LastWriterWrite, err error) {
	tm = tm.lockFenceHolder()
	tm.endWriterWriteLocked(w, err)
	foreign := tm.fence.writer.foreign
	tm.fence.mu.Unlock()
	if errors.Is(err, errLastWriterForeign) && foreign {
		tm.logger.Error("last-writer record refused: another process wrote it; the manager is started again from the group", "fg", tm.cfg.Name)
		tm.mu.Lock()
		if tm.rehydrationRequested == "" {
			tm.rehydrationRequested = "the stored last-writer record was written by another process"
		}
		tm.mu.Unlock()
	}
}

// writerAhead makes pod of site the only entry of the writer set, durably,
// before a grant of writes that makes no failover record. The caller has
// checked that every other entry is excluded, by podCheck. Refused, the set is
// as before and the grant must not be made. wrote reports that a write was
// waited for: what the caller read before it may be old.
func (tm *TopologyManager) writerAhead(ctx context.Context, site, pod, podCheck string) (wrote bool, err error) {
	h := tm.fenceHolder()
	h.mu.RLock()
	event := h.inMemoryFailoverRecordLocked()
	h.mu.RUnlock()
	now := h.clock.Now()
	h.fence.mu.Lock()
	if next := h.heir.Load(); next != nil && next != h {
		h.fence.mu.Unlock()
		return false, errTopologyManagerReplaced
	}
	prev := h.fence.writer
	prevGrant, hadGrant := h.fence.unrecorded[site]
	prevEnd, hadEnd := h.fence.ended[podKey{site, pod}]
	var prevGranted, prevHeard time.Time
	if c := h.fence.pods[site][pod]; c != nil {
		prevGranted, prevHeard = c.grantedAt, c.heard
	}
	if prev.foreign {
		h.fence.mu.Unlock()
		return false, fmt.Errorf("the last-writer record could not be stored: %w", errLastWriterForeign)
	}
	h.grantWriterLocked(site, pod, event, now)
	// A stored copy without the pod must go before it can hold writes again,
	// or a restart would let another pod in beside it.
	w := &h.fence.writer
	moved := prev.site != site || !slices.Equal(prev.pods, w.pods) || w.mayBeStoredWithout(site, pod)
	if !moved {
		// The only entry already, whichever copy a restart reads: nothing
		// rests on a write.
		w.aheadBy = prev.aheadBy
		h.fence.mu.Unlock()
		tm.flushLastWriterSoon(ctx)
		return false, nil
	}
	w.mustStore, w.aheadBy = h.writerDurable(), podCheck
	h.fence.mu.Unlock()
	if err = tm.flushLastWriter(ctx); err == nil {
		return h.writerDurable(), nil
	}
	h.fence.mu.Lock()
	if w := &h.fence.writer; w.site == site && slices.Equal(w.pods, []string{pod}) {
		w.site, w.pods, w.excluded, w.event = prev.site, prev.pods, prev.excluded, prev.event
		w.mustStore, w.aheadBy = prev.mustStore, prev.aheadBy
		if hadGrant {
			h.fence.unrecorded[site] = prevGrant
		}
		if c := h.fence.pods[site][pod]; c != nil && c.grantedAt.Equal(now) {
			// Nothing was granted, so the pod was not heard by it either.
			c.grantedAt = prevGranted
			if c.heard.Equal(now) {
				c.heard = prevHeard
			}
			if hadEnd {
				h.fence.ended[podKey{site, pod}] = prevEnd
			}
		}
	}
	h.fence.mu.Unlock()
	return true, fmt.Errorf("the last-writer record could not be stored: %w", err)
}

// writerAdmits is the rule and the write before a grant to pod of site that
// neither an emergency failover nor a re-assert makes: the seed of a new
// group, and a restore's repair.
func (tm *TopologyManager) writerAdmits(ctx context.Context, site, pod string) error {
	podCheck := ""
	if tm.fenceGateEnabled() {
		h := tm.fenceHolder()
		h.mu.RLock()
		lastSite, lastPod := h.lastPrimarySite, h.lastPrimaryPod
		h.mu.RUnlock()
		h.fence.mu.Lock()
		if next := h.heir.Load(); next != nil && next != h {
			h.fence.mu.Unlock()
			return errTopologyManagerReplaced
		}
		if other := h.pendingGrantSiteLocked(site, h.clock.Now()); other != "" {
			h.fence.mu.Unlock()
			return fmt.Errorf("site %q still has an unrecorded write grant", other)
		}
		v := h.writersExcludedLocked(site, pod, lastSite, lastPod, h.clock.Now())
		h.fence.mu.Unlock()
		if !v.ok {
			return fmt.Errorf("the last primary's pod is not proven stopped or out of its lease: %s", strings.Join(writerOpenText(v.open), ", "))
		}
		podCheck = v.podCheck
	}
	_, err := tm.writerAhead(ctx, site, pod, podCheck)
	return err
}

// storedEndCleared reports whether no stored record says pod of site has
// ended, after storing the set again when one does. A promotion of the pod is
// not made otherwise: a restart before its record is written would let another
// pod in beside it.
func (tm *TopologyManager) storedEndCleared(ctx context.Context, site, pod string) error {
	h := tm.lockFenceHolder()
	stored := h.fence.writer.mayBeStoredEnded(site, pod)
	if stored {
		h.voidEndedLocked(site, pod, "it is about to be granted writes")
	}
	h.fence.mu.Unlock()
	if !stored {
		return nil
	}
	return tm.flushLastWriter(ctx)
}

// serveWriterWake stores a change of the writer set a report made, and moves
// a failover that waits for the cooldown forward: a last primary that has
// ended may let another pod of its site in before (repromotionAt).
func (tm *TopologyManager) serveWriterWake(ctx context.Context) {
	tm.fence.mu.Lock()
	wake := tm.fence.writerWake
	tm.fence.writerWake = false
	tm.fence.mu.Unlock()
	if wake {
		tm.mu.Lock()
		if tm.crossSiteRetry && tm.crossSiteRetryReason == CrossSiteRetryCooldown {
			tm.crossSiteRetryNotBefore = time.Time{}
		}
		tm.mu.Unlock()
		// A pod that ended, or was heard again, may be the candidate of an
		// attempt whose outcome is unproven.
		for _, t := range tm.trackedAttempts() {
			tm.persistAttemptFlag(ctx, t)
		}
	}
	tm.flushLastWriterSoon(ctx)
}

// settleLastWriter is a poll's part: entries whose lease ran out are
// recorded, and the set is stored when its durable copy differs.
func (tm *TopologyManager) settleLastWriter(ctx context.Context) {
	tm.fence.mu.Lock()
	tm.expireWritersLocked(tm.clock.Now())
	tm.fence.mu.Unlock()
	tm.serveWriterWake(ctx)
	tm.noteUnprovenWriters()
}

func (tm *TopologyManager) foreignWriter() bool {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	return tm.fence.writer.foreign
}

// carryLastWriter is takeWriterLocked for a manager that starts after its
// predecessor's replacement failed to start. Keep independent copies of
// the writer and release evidence so another failed start cannot mutate
// them. The new manager keeps its own coverage start after the gap.
func (tm *TopologyManager) carryLastWriter(prev *TopologyManager) {
	tm.carryLastWriterFrom(prev, true)
}

func (tm *TopologyManager) carryLastWriterFrom(prev *TopologyManager, foreignRead bool) bool {
	if prev == nil || prev == tm {
		return true
	}
	prev.fence.mu.Lock()
	w := prev.fence.writer
	if w.foreign && !foreignRead {
		prev.fence.mu.Unlock()
		return false
	}
	w.pods, w.excluded, w.attempted = slices.Clone(w.pods), slices.Clone(w.excluded), slices.Clone(w.attempted)
	ended := maps.Clone(prev.fence.ended)
	answers := maps.Clone(prev.fence.safetyNetAnswered)
	deadlines := maps.Clone(prev.fence.peerClearsUntil)
	proofs := maps.Clone(prev.fence.releaseProofs)
	lookups := maps.Clone(prev.fence.podLookups)
	for k, l := range lookups {
		// Identity crosses the gap. Neither a lookup result nor a
		// publication token is valid for a new proof.
		lookups[k] = podLookupState{uid: l.uid, getUID: l.getUID, conflict: l.conflict, listed: l.listed, seen: l.seen}
	}
	var sources []string
	for site, hold := range prev.fence.holds {
		if hold.evidence || hold.owner == holdOwnerPromotion {
			sources = append(sources, site)
		}
	}
	for site, proof := range proofs {
		proof.pods = maps.Clone(proof.pods)
		proofs[site] = proof
	}
	identified, unrecorded := maps.Clone(prev.fence.sqlIdentified), maps.Clone(prev.fence.unrecorded)
	known := make(map[string]map[string]*podContact, len(prev.fence.pods))
	for site, pods := range prev.fence.pods {
		known[site] = make(map[string]*podContact, len(pods))
		for name, c := range pods {
			cp := *c
			known[site][name] = &cp
		}
	}
	for site, c := range prev.fence.noPod {
		if !c.failedSeen.IsZero() {
			if known[site] == nil {
				known[site] = make(map[string]*podContact)
			}
			cp := *c
			known[site][""] = &cp
		}
	}
	prev.fence.mu.Unlock()
	from := &TopologyManager{}
	from.fence.pods = known
	from.fence.writer, from.fence.ended, from.fence.sqlIdentified, from.fence.unrecorded = w, ended, identified, unrecorded
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.safetyNetAnswered, tm.fence.peerClearsUntil = answers, deadlines
	tm.fence.releaseProofs = proofs
	tm.fence.podLookups = lookups
	tm.takeWriterLocked(from) // a foreign grant invalidates inherited proofs
	// Resume outstanding source proofs, never the publication itself.
	// Answers stopped during the gap, so both token and clock start here.
	for _, site := range sources {
		if tm.getSite(site) == nil || !tm.fenceGateEnabled() || tm.fence.holds[site] != nil ||
			site == tm.proofAuthorityLocked() || site == tm.promotedSite || (w.foreign && site == tm.fence.writer.site) {
			continue
		}
		tm.beginEvidenceHoldLocked(site, tm.clock.Now())
	}
	// Preserve failures even if the retired manager could not publish
	// them. No witness observations cross the gap.
	for site, pods := range known {
		for name, old := range pods {
			if old.failedSeen.IsZero() {
				continue
			}
			var c *podContact
			if name != "" {
				c = tm.podLocked(site, name, tm.clock.Now())
			}
			if c == nil {
				c = tm.noPodLocked(site)
			}
			if old.failedSeen.After(c.failedSeen) {
				c.failedSeen, c.failedAt, c.failedPersisted = old.failedSeen, old.failedAt, old.failedPersisted
			}
		}
	}
	tm.reconcileProofsLocked(tm.clock.Now())
	return true
}

// takeWriterLocked is takeFenceGate's hand-over of the writer set. What the
// successor restored from the group stands when the predecessor's writes were
// refused as another process's; the predecessor's pods of that site join it.
// Otherwise an end the predecessor no longer held of a pod it saw running or
// granted writes, although the group still says so, is gone: the pod was heard
// again. Of any other pod (the candidate of an attempt it could not read, known
// to it by no more than a fence failure in status) the group's word stands. Callers hold both gates' mu, before the pods are handed over.
func (tm *TopologyManager) takeWriterLocked(prev *TopologyManager) {
	g, p := &tm.fence, &prev.fence
	if p.writer.site != "" && !p.writer.foreign {
		maps.DeleteFunc(g.ended, func(k podKey, _ podEnded) bool {
			return p.pods[k.site][k.pod].sawLive() || (k.site == p.writer.site && slices.Contains(p.writer.pods, k.pod))
		})
	}
	if p.writer.foreign {
		// The restored grants can be newer than any proof this process
		// has. Reset only those sites, before merging local notes.
		for site := range g.unrecorded {
			tm.resetForeignGrantProofLocked(site)
		}
		// The group's value is newer. Keep the predecessor's knowledge
		// of other sites, without replacing any grant just restored.
		for site, grant := range p.unrecorded {
			if grant.taken || (!grant.siteWide() && g.writer.site == site && slices.Contains(g.writer.pods, grant.pod)) {
				continue // the writer set already took this grant
			}
			if _, restored := g.unrecorded[site]; !restored && tm.getSite(site) != nil {
				if g.unrecorded == nil {
					g.unrecorded = make(map[string]unrecordedGrant)
				}
				// Keep the local exclusion, never its old permission.
				// An earlier withdrawal may also restore a previous note.
				grant.sender = nil
				if grant.withdrawal != nil {
					undo := *grant.withdrawal
					undo.prev.sender = nil
					grant.withdrawal = &undo
				}
				g.unrecorded[site] = grant
			}
		}
	} else {
		g.unrecorded = p.unrecorded
	}
	p.unrecorded = nil
	for k, e := range p.ended {
		if grant, ok := g.unrecorded[k.site]; p.writer.foreign && ok && (grant.pod == "" || grant.includes(k.pod)) {
			continue
		}
		if p.writer.foreign && k.site == g.writer.site && slices.Contains(g.writer.pods, k.pod) {
			continue // the group's record is later, and says itself what ended
		}
		if g.ended == nil {
			g.ended = make(map[podKey]podEnded)
		}
		g.ended[k] = e
	}
	if g.sqlIdentified == nil {
		g.sqlIdentified = make(map[string]bool)
	}
	for s := range p.sqlIdentified {
		g.sqlIdentified[s] = true
	}
	g.writerWake = g.writerWake || p.writerWake
	w := p.writer
	p.ended, p.writer = nil, lastWriter{}
	switch {
	case w.site == "" || tm.getSite(w.site) == nil:
	case !w.foreign:
		g.writer = w
	case g.writer.site == w.site:
		for _, name := range w.pods {
			if !slices.Contains(g.writer.pods, name) && !slices.Contains(g.writer.excluded, name) {
				g.writer.pods = append(g.writer.pods, name)
			}
		}
	}
}

// restoreLastWriter takes up the writer set when the manager starts, from
// the last-writer record, the failover record rec and
// status.fenceGate.lastPrimary. Called before Run.
//
//  1. A record of this group that is not older than rec is the set. A pod
//     of its site that status names and the record does not is added, never
//     put in its place: an older operator may have granted it writes. One
//     that stopped (Excluded) is added only when status saw it as the
//     primary later.
//  2. Otherwise (the first start of this version, or a promotion an older
//     operator recorded) status names the pod, unless rec is later: then
//     the promoted site's pod is unknown.
//  3. A record that does not parse, or is another group's, tells nothing,
//     and an entry "" stands for what it might have said.
func (tm *TopologyManager) restoreLastWriter(annotations map[string]string, uid types.UID, st *v1beta1.FenceGateStatus, rec FailoverRecord) {
	var statusSite, statusPod string
	var statusAt time.Time
	if st != nil && st.LastPrimary != nil && tm.getSite(st.LastPrimary.Site) != nil {
		statusSite, statusPod, statusAt = st.LastPrimary.Site, st.LastPrimary.Pod, st.LastPrimary.ObservedAt.Time
	}
	if tm.getSite(rec.LastFailoverTarget) == nil {
		rec = FailoverRecord{}
	}
	raw := annotations[v1beta1.LastWriterAnnotation]
	j, err := decodeLastWriter(raw)
	otherGroup := j.GroupUID != "" && uid != "" && j.GroupUID != string(uid)
	unreadable := raw != "" && (err != nil || otherGroup)
	now := tm.clock.Now()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.groupUID = uid
	w := &tm.fence.writer
	w.stored, w.event = raw, eventOf(rec)
	add := func(name string) {
		if !slices.Contains(w.pods, name) {
			w.pods = append(w.pods, name)
		}
	}
	if raw != "" && !unreadable {
		tm.restoreConfirmedLocked(slices.DeleteFunc(slices.Clone(j.Confirmed), func(c lastWriterConfirmedJSON) bool {
			// Seen as the primary after it: it was wrong.
			return c.Site == statusSite && c.Pod == statusPod && statusAt.After(c.At)
		}), now)
	}
	// A grant need not belong to the latest failover. Restore it even
	// when a newer event or status decides the writer set below.
	if raw != "" && !unreadable {
		for _, grant := range j.Grants {
			if tm.getSite(grant.Site) != nil {
				tm.restoreGrantLocked(grant, now)
			}
		}
	}
	if raw != "" && !unreadable && tm.getSite(j.Site) != nil {
		w.generation = j.Generation
		older := compareFailoverRecords(rec, j.event())
		if older < 0 || (older == 0 && (rec.IsZero() || rec.sameEvent(j.event()))) {
			w.site, w.excluded = j.Site, slices.Clone(j.Excluded)
			for _, p := range j.Pods {
				add(p.Pod)
				if p.Ended != nil && p.Ended.Reason != endedLeaseExpired {
					at := p.Ended.At
					if at.After(now) {
						// Another process's clock: a report heard from now
						// on is later than the end.
						at = now
					}
					if tm.fence.ended == nil {
						tm.fence.ended = make(map[podKey]podEnded)
					}
					tm.fence.ended[podKey{j.Site, p.Pod}] = podEnded{reason: p.Ended.Reason, at: at}
				}
			}
			if statusSite == j.Site && statusPod != "" && (!slices.Contains(w.excluded, statusPod) || statusAt.After(j.At)) {
				w.excluded = slices.DeleteFunc(w.excluded, func(name string) bool { return name == statusPod })
				add(statusPod)
			}
			tm.logger.Info("restored the last primary's pods", "site", w.site, "pods", writerOpenText(w.pods), "source", "annotation")
			return
		}
	}
	failoverAt := rec.LastFailover.Truncate(time.Second)
	statusAt = statusAt.Truncate(time.Second)
	switch {
	case rec.LastFailoverTarget != "" && (statusSite == "" || statusAt.Before(failoverAt) ||
		(statusSite != rec.LastFailoverTarget && !statusAt.After(failoverAt))):
		w.site = rec.LastFailoverTarget
		if statusSite == w.site && statusPod != "" {
			add(statusPod)
		}
		add("")
	case statusSite != "":
		w.site = statusSite
		add(statusPod)
	}
	if unreadable && !otherGroup {
		// Without a fallback every site could be hiding a grant.
		for i := range tm.sites {
			if site := tm.sites[i].name; site != w.site {
				tm.restoreGrantLocked(lastWriterGrantJSON{Site: site, At: now}, now)
			}
		}
	}
	if w.site == "" {
		if unreadable {
			tm.logger.Warn("the last-writer record cannot be read, and nothing else names the last primary", "error", err)
		}
		return
	}
	if unreadable {
		add("")
		tm.logger.Warn("the last-writer record cannot be used; the last primary's pod is taken as unknown", "site", w.site, "error", err)
	}
	tm.logger.Info("restored the last primary's pods", "site", w.site, "pods", writerOpenText(w.pods), "source", "status")
}

// Keep even an old grant in the heard set throughout the cold window,
// while preserving the grant time for comparing a pod's termination.
func (tm *TopologyManager) restoreGrantLocked(grant lastWriterGrantJSON, now time.Time) {
	at := grant.At
	if at.After(now) {
		at = now
	}
	g := tm.noteWriteGrantLocked(grant.Site, grant.Pod, grant.By, at)
	g.restoredAt = now
	if uid := grant.ClearsAcknowledgedForUID; uid != "" && grant.Pod != "" && len(grant.PreviousPods) == 0 {
		// The record was written after the last reply. Date that bound
		// on our own clock, never on the previous leader's clock.
		g.sender = &grantSender{uid: uid, acknowledgedAt: now}
		tm.restoreGrantLookupLocked(grant.Site, g)
	}
	// Bound silence from local restore, but compare ends with the
	// actual grant. A pod may have terminated between the two.
	coldContact := func(name string) {
		if name == "" {
			tm.noteGrantContactLocked(grant.Site, "", now)
		} else if c := tm.fence.pods[grant.Site][name]; c != nil && c.heard.Before(now) {
			c.heard = now
		}
	}
	coldContact(grant.Pod)
	if len(grant.PreviousPods) > 0 {
		g.previous = &grantHistory{pods: slices.Clone(grant.PreviousPods)}
		for _, name := range g.previousPods() {
			tm.noteGrantContactLocked(grant.Site, name, at)
			coldContact(name)
		}
	}
	tm.fence.unrecorded[grant.Site] = g
	tm.logger.Info("restored a pod an unrecorded promotion sent its clears to", "fg", tm.cfg.Name, "site", grant.Site, "pod", grant.Pod, "at", at, "by", grant.By)
}

// restoreConfirmedLocked takes up the other pods an administrator said have
// stopped, whichever failover the record is from: a pod's name is never used
// again. What status says of an earlier failure to fence is lifted with it.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) restoreConfirmedLocked(confirmed []lastWriterConfirmedJSON, now time.Time) {
	for _, c := range confirmed {
		if tm.getSite(c.Site) == nil {
			continue
		}
		if p := tm.fence.pods[c.Site][c.Pod]; p != nil && p.failedSeen.After(c.At) {
			continue // it was heard after that
		}
		at := c.At
		if at.After(now) {
			at = now
		}
		tm.noteEndedLocked(c.Site, c.Pod, endedConfirmed, at)
	}
}

// LastWriterForSim is the writer set: its site, its pods in name order, and
// which of them have ended.
func (tm *TopologyManager) LastWriterForSim() (site string, pods []string, ended map[string]bool) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	pods = slices.Clone(h.fence.writer.pods)
	sort.Strings(pods)
	ended = map[string]bool{}
	for _, name := range pods {
		if h.endedLocked(h.fence.writer.site, name) {
			ended[name] = true
		}
	}
	return h.fence.writer.site, pods, ended
}

// samePodHostname reports whether a server that answered hostname host may
// run in pod: its name, or that name as the kubelet truncates it.
func samePodHostname(host, pod string) bool {
	return host != "" && (host == pod || (len(host) == maxPodHostnameLen && strings.HasPrefix(pod, host)))
}
