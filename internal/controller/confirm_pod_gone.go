package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/tools/record"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/actionvalue"
)

// The administrator's way out of a wait that no evidence can end (issue
// #423): a pod that may hold the last primary's writes was lost without a
// report, and no peer's sidecar runs to bound its lease. ConfirmPodGoneAnnotation
// says that the pod's mysqld is stopped for good. The operator takes it as
// the pod's end (endedConfirmed, last_writer.go) after checking what it can:
// the Kubernetes API runs no such pod, and the pod stays unheard for the
// gate's window. The end is stored in the last-writer record by the write that
// takes the request off the group (LastWriterWrite.Request), and acted on only
// after it: a request that was withdrawn or replaced meanwhile does nothing,
// and an accepted one is not lost with the operator.

// confirmPodGoneRequest is a parsed ConfirmPodGoneAnnotation. Survivor and
// Record are set instead of Pod for a pod the operator could not identify:
// every pod of the site but Survivor is gone, and Record is the generation
// of the last-writer record the statement was made about. ID tells a request
// from an earlier one that says the same.
type confirmPodGoneRequest struct {
	Site, Pod, Survivor string
	Record              int64
	ID, Confirm, UID    string
}

var confirmPodGoneGrammar = actionvalue.Grammar{
	Keys:     []string{"pod", "survivor", "record", "id", actionvalue.ConfirmKey, actionvalue.UIDKey},
	Required: []string{"id", actionvalue.ConfirmKey, actionvalue.UIDKey},
}

func parseConfirmPodGone(raw string) (confirmPodGoneRequest, error) {
	v, err := actionvalue.Parse(raw, confirmPodGoneGrammar)
	if err != nil {
		return confirmPodGoneRequest{}, err
	}
	req := confirmPodGoneRequest{Site: v.Subject()}
	req.Pod, _ = v.Get("pod")
	req.Survivor, _ = v.Get("survivor")
	req.ID, _ = v.Get("id")
	req.Confirm, _ = v.Get(actionvalue.ConfirmKey)
	req.UID, _ = v.Get(actionvalue.UIDKey)
	record, hasRecord := v.Get("record")
	if req.Pod != "" {
		if req.Survivor != "" || hasRecord {
			return req, fmt.Errorf("%q: pod= excludes survivor= and record=", raw)
		}
		return req, nil
	}
	if req.Survivor == "" || !hasRecord {
		return req, fmt.Errorf("%q: needs pod=, or survivor= and record=", raw)
	}
	if req.Record, err = strconv.ParseInt(record, 10, 64); err != nil {
		return req, fmt.Errorf("%q: record= is not a number", raw)
	}
	return req, nil
}

// validateConfirmPodGone checks a request against the group alone.
func validateConfirmPodGone(fg *v1beta1.MysqlFailoverGroup, req confirmPodGoneRequest) error {
	switch {
	case req.Confirm != fg.Name || req.UID != string(fg.UID):
		return fmt.Errorf("confirm=%s:uid=%s does not name this group (%s, %s)", req.Confirm, req.UID, fg.Name, fg.UID)
	case !slices.ContainsFunc(fg.Spec.Sites, func(s v1beta1.SiteSpec) bool { return s.Name == req.Site }):
		return fmt.Errorf("site %q is not in spec.sites", req.Site)
	}
	return nil
}

// LastWriterPods is the last-writer record of fg as a tool shows it: the
// site, the pods that may still hold its writes ("" is one the operator could
// not identify), and the record's generation (0 when only
// status.fenceGate.lastPrimary names a pod).
func LastWriterPods(fg *v1beta1.MysqlFailoverGroup) (site string, open []string, generation int64) {
	if j, err := decodeLastWriter(fg.Annotations[v1beta1.LastWriterAnnotation]); err == nil && (j.GroupUID == "" || j.GroupUID == string(fg.UID)) {
		for _, p := range j.Pods {
			if p.Ended == nil {
				open = append(open, p.Pod)
			}
		}
		return j.Site, open, j.Generation
	}
	if g := fg.Status.FenceGate; g != nil && g.LastPrimary != nil {
		return g.LastPrimary.Site, []string{g.LastPrimary.Pod}, 0
	}
	return "", nil, 0
}

// LastWriterGrant describes a possible writer outside the recorded
// promotion. An empty pod means its session could not identify the pod.
type LastWriterGrant = lastWriterGrantJSON

// LastWriterGrants lists the write-ahead entries separately from the
// last primary's pods, including grants at other sites.
func LastWriterGrants(fg *v1beta1.MysqlFailoverGroup) []LastWriterGrant {
	j, err := decodeLastWriter(fg.Annotations[v1beta1.LastWriterAnnotation])
	if err != nil || (j.GroupUID != "" && j.GroupUID != string(fg.UID)) {
		return nil
	}
	return j.Grants
}

// ConfirmPodGoneValue is the ConfirmPodGoneAnnotation value for a named pod
// of site.
func ConfirmPodGoneValue(fg *v1beta1.MysqlFailoverGroup, site, pod string) (string, error) {
	return confirmPodGoneValue(fg, site, actionvalue.Pair{Key: "pod", Value: pod})
}

// ConfirmUnknownPodGoneValue is the ConfirmPodGoneAnnotation value for a pod
// of site the operator could not identify: every pod of it but survivor. Such a
// pod is in the last-writer record or known only from an unconfirmed
// promotion or a release observation. The operator decides.
func ConfirmUnknownPodGoneValue(fg *v1beta1.MysqlFailoverGroup, site, survivor string) (string, error) {
	_, _, generation := LastWriterPods(fg)
	if generation == 0 {
		return "", fmt.Errorf("the operator has not recorded the last primary's pods (annotation %s)", v1beta1.LastWriterAnnotation)
	}
	return confirmPodGoneValue(fg, site, actionvalue.Pair{Key: "survivor", Value: survivor},
		actionvalue.Pair{Key: "record", Value: strconv.FormatInt(generation, 10)})
}

func confirmPodGoneValue(fg *v1beta1.MysqlFailoverGroup, site string, pairs ...actionvalue.Pair) (string, error) {
	pairs = append(pairs, actionvalue.Pair{Key: "id", Value: string(uuid.NewUUID())})
	value := actionvalue.Format(site, append(pairs, actionvalue.ConfirmPairs(fg.Name, string(fg.UID))...)...)
	req, err := parseConfirmPodGone(value)
	if err != nil {
		return "", err
	}
	return value, validateConfirmPodGone(fg, req)
}

// SiteMySQLPodLabels selects the MySQL pods of a site, and none of its
// Dragonfly, backup and restore pods.
func SiteMySQLPodLabels(fg *v1beta1.MysqlFailoverGroup, site string) map[string]string {
	return mysqlDeploymentSelector(fg, site).MatchLabels
}

// podGoneState is where a request stands.
type podGoneState int

const (
	podGoneRefused podGoneState = iota
	podGoneWaiting
	// podGoneStands: nothing speaks against the request, and nothing is
	// left to wait for (decidePodGoneLocked).
	podGoneStands
	podGoneDone
	// podGoneWithdrawn: the group no longer holds the request.
	podGoneWithdrawn
)

// podGoneTrack is the request the gate has seen last, and since when: a pod
// heard later than that is not gone. unanswered says that a write that takes
// the request off the group ended without a known outcome.
type podGoneTrack struct {
	raw        string
	since      time.Time
	unanswered bool
}

// podsGone is an accepted statement that every pod of a site but survivor is
// stopped, and when it was accepted: a pod of the site that is heard later may
// hold the writes after all (heardSinceGoneLocked).
type podsGone struct {
	survivor string
	at       time.Time
}

// errConfirmPodGoneWithdrawn says that the group no longer holds the
// confirm-pod-gone request a write of the last-writer record serves.
var errConfirmPodGoneWithdrawn = errors.New("the confirm-pod-gone request is no longer on the group")

// forgetPodGoneOutcome says that what became of the request is known.
func (tm *TopologyManager) forgetPodGoneOutcome() {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	h.fence.podGone.unanswered = false
}

// notePodGoneRequest starts to watch the pods raw speaks of, before anything
// is checked. raw "" says that the group holds no request: lost reports that
// the last one left it by a write whose outcome this operator never learned.
func (tm *TopologyManager) notePodGoneRequest(raw string) (lost bool) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	if t := &h.fence.podGone; t.raw != raw {
		lost = raw == "" && t.unanswered
		*t = podGoneTrack{raw: raw, since: h.clock.Now()}
	}
	return lost
}

// podGoneView is what a decision on a request reads under tm.mu.
type podGoneView struct {
	active, polled string
	fenced         bool
	seen           time.Time
}

func (tm *TopologyManager) podGoneView(site string) podGoneView {
	tm.refreshAttemptCandidatePods()
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	v := podGoneView{active: tm.effectiveActiveSiteLocked()}
	if s := tm.getSite(site); s != nil {
		v.polled = s.polledPod
		v.fenced = !s.probeFailed && !s.lastAnswerWritable && s.superReadOnlyKnown && s.superReadOnly
		v.seen = s.lastSeen
		if v.active == site && (s.probeFailed || !s.lastAnswerWritable || s.polledPod != s.writablePod) {
			v.polled = "" // cannot identify a sibling of the serving pod
		}
	}
	return v
}

// confirmPodGone serves a request the API side of which was checked, and says
// what became of it. The end of a pod is durable before the request goes, and
// before it is acted on.
func (tm *TopologyManager) confirmPodGone(ctx context.Context, raw string, req confirmPodGoneRequest) (podGoneState, string) {
	h := tm.fenceHolder()
	h.endBackgroundFlush()
	h.failoverStateWriteMu.Lock()
	defer h.failoverStateWriteMu.Unlock()
	view := h.podGoneView(req.Site)
	h.fence.mu.Lock()
	state, msg := h.decidePodGoneLocked(raw, req, view, false)
	if state != podGoneStands {
		h.fence.mu.Unlock()
		return state, msg
	}
	recorder, durable := h.failoverState.(LastWriterRecorder)
	w := &h.fence.writer
	if !durable {
		h.podGoneLocked(req)
		h.fence.mu.Unlock()
		return h.settlePodGone(ctx, req, msg)
	}
	// A gate that knows of no last primary has no record: the write only takes
	// the request off the group, and the marker of the attempt holds the end.
	write, ok := LastWriterWrite{Request: raw}, true
	if w.site != "" {
		write, ok = h.beginWriterContentLocked(h.podGoneContentLocked(req), raw)
	}
	h.fence.mu.Unlock()
	if !ok {
		return podGoneWaiting, "its record cannot be stored yet"
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failoverStateWriteTimeout)
	defer cancel()
	err, _ := recorder.RecordLastWriter(wctx, FailoverRecord{}, write)
	h.noteWriterWrite(write, err)
	view = h.podGoneView(req.Site)
	h.fence.mu.Lock()
	switch {
	case errors.Is(err, errConfirmPodGoneWithdrawn):
		h.fence.mu.Unlock()
		return podGoneWithdrawn, "it was withdrawn or replaced"
	case err != nil:
		h.fence.podGone.unanswered = h.fence.podGone.unanswered || !lastWriterWriteRefused(err)
		h.fence.mu.Unlock()
		return podGoneWaiting, fmt.Sprintf("accepted; its record is not stored yet: %v", err)
	}
	h.fence.podGone.unanswered = false
	if state, msg = h.decidePodGoneLocked(raw, req, view, true); state != podGoneStands {
		// A pod that was heard while the write ran is not gone, and the
		// record must not say so to an operator that starts now.
		h.fence.mu.Unlock()
		_, _ = h.writeLastWriter(wctx, FailoverRecord{}) // a poll tries again
		return state, msg
	}
	h.podGoneLocked(req)
	h.fence.mu.Unlock()
	return h.settlePodGone(ctx, req, msg)
}

// settlePodGone is what follows podGoneLocked: the markers of attempts say the
// same, and the decisions that wait look again. Called on fenceHolder.
func (tm *TopologyManager) settlePodGone(ctx context.Context, req confirmPodGoneRequest, msg string) (podGoneState, string) {
	h := tm
	for _, t := range h.trackedAttempts() {
		h.persistAttemptFlag(ctx, t)
	}
	h.refreshAttemptCandidatePods()
	h.signalFenceWake()
	h.fence.mu.Lock()
	defer h.fence.mu.Unlock()
	if req.Pod != "" && !h.stoppedLocked(req.Site, req.Pod) {
		return podGoneRefused, fmt.Sprintf("pod %s of site %s was heard after the confirmation: it still runs", req.Pod, req.Site)
	}
	return podGoneDone, msg
}

// podGoneStoredLocked reports whether every durable copy a restart reads says
// that req's pod has ended. Callers hold tm.fence.mu.
func (tm *TopologyManager) podGoneStoredLocked(req confirmPodGoneRequest) bool {
	if tm.writerDurable() && !tm.grantEndStoredLocked(req.Site, req.Pod) {
		return false
	}
	w := &tm.fence.writer
	if w.storedEnded(req.Site, req.Pod) {
		return true
	}
	if w.site == req.Site && slices.Contains(w.pods, req.Pod) && tm.writerDurable() {
		return false
	}
	return !slices.Contains(tm.fence.attemptCandidatePods[req.Site], req.Pod) || tm.fence.attemptEndedStored[podKey{req.Site, req.Pod}]
}

// decidePodGoneLocked judges req against what the gate knows. stored says that
// the record holds its outcome already, so its generation says nothing any
// more. Callers hold tm.fence.mu.
func (tm *TopologyManager) decidePodGoneLocked(raw string, req confirmPodGoneRequest, view podGoneView, stored bool) (podGoneState, string) {
	now := tm.clock.Now()
	name := req.Pod
	if name == "" {
		name = "an unidentified pod"
	} else {
		name = "pod " + name
	}
	since := now
	if tm.fence.podGone.raw == raw {
		since = tm.fence.podGone.since
	}
	w := &tm.fence.writer
	unrecorded, noted := tm.fence.unrecorded[req.Site]
	proof := tm.fence.releaseProofs[req.Site]
	unnamedGrant := noted && unrecorded.writeAhead && !unrecorded.taken && unrecorded.withdrawal == nil && unrecorded.includes("")
	unknown := (w.site == req.Site && slices.Contains(w.pods, "")) || unnamedGrant ||
		(noted && !unrecorded.writeAhead && !unrecorded.out && unrecorded.pod == "") || proof.unknownRelease()
	sibling := req.Pod != "" && noted && !unrecorded.taken && unrecorded.siteWide() && view.polled != "" &&
		req.Pod != view.polled && tm.grantPodListedLocked(req.Site, req.Pod)
	// A named confirmation cannot account for unheard siblings. Only
	// accept the broader statement with the verified writer as survivor.
	serving := req.Pod == "" && unnamedGrant && !proof.unknownRelease() && w.site == req.Site && view.polled != "" &&
		view.polled == req.Survivor && slices.Contains(w.pods, req.Survivor)
	switch {
	case req.Pod != "" && tm.stoppedLocked(req.Site, req.Pod):
		if !tm.podGoneStoredLocked(req) {
			return podGoneWaiting, "accepted; its record is not stored yet"
		}
		return podGoneDone, fmt.Sprintf("%s of site %s is recorded as stopped", name, req.Site)
	case req.Pod != "" && w.site == req.Site && slices.Contains(w.excluded, req.Pod) && !tm.endedNeededLocked(podKey{req.Site, req.Pod}):
		return podGoneDone, fmt.Sprintf("%s of site %s is excluded already; nothing waits for it", name, req.Site)
	case view.active == req.Site && !sibling && !serving:
		return podGoneRefused, fmt.Sprintf("site %s is the active site; no decision waits for %s", req.Site, name)
	case (req.Pod != "" && !tm.endedNeededLocked(podKey{req.Site, req.Pod})) || (req.Pod == "" && !unknown):
		return podGoneRefused, fmt.Sprintf("%s of site %s is not one that may hold the last primary's writes (recorded: site %q, pods %s)",
			name, req.Site, w.site, strings.Join(writerOpenText(w.pods), ", "))
	}
	last := tm.fence.createdAt
	later := func(t time.Time) {
		if t.After(last) {
			last = t
		}
	}
	later(tm.fence.unaddressedAt[req.Site])
	pods := []string{req.Pod}
	if req.Pod == "" {
		if unrecorded.withdrawal != nil {
			return podGoneWaiting, "waiting for the pending write grant withdrawal to be stored"
		}
		if j, err := decodeLastWriter(w.stored); !stored && (err != nil || j.Generation != req.Record) {
			return podGoneRefused, fmt.Sprintf("the record of the last primary's pods changed since the confirmation (it names record %d); look again", req.Record)
		}
		if view.polled == "" {
			return podGoneWaiting, fmt.Sprintf("waiting to read which pod site %s answers from", req.Site)
		}
		if view.polled != req.Survivor {
			return podGoneRefused, fmt.Sprintf("site %s answers from pod %q, not from the survivor %q", req.Site, view.polled, req.Survivor)
		}
		if proof.unknownRelease() {
			// The survivor may itself have supplied the anonymous read.
			// The administrator vouches only for the other pods. Check
			// this one independently, also after the durable write.
			at := laterClearTime(proof.anonymousWritable, proof.compactedUntil)
			at = laterClearTime(at, tm.fence.identityUnavailable[req.Site])
			if c := tm.fence.noPod[req.Site]; c != nil {
				at = laterClearTime(at, c.heard)
			}
			if !at.Before(since) {
				return podGoneRefused, "unidentified evidence changed since the confirmation; check the site again"
			}
			later(at)
			r := proof.pods[req.Survivor]
			c := tm.fence.pods[req.Site][req.Survivor]
			if !view.fenced || !view.seen.After(at) || r.writable || !r.probeStart.After(at) ||
				c == nil || !c.fencedProbeStart.Equal(r.probeStart) ||
				tm.fenceFailedLocked(podKey{req.Site, req.Survivor}) || tm.writableSinceLocked(req.Site, view.seen) {
				return podGoneWaiting, fmt.Sprintf("waiting for a fresh read of survivor %s with both read-only flags on", req.Survivor)
			}
		}
		pods = nil
		for p := range tm.fence.pods[req.Site] {
			if p != req.Survivor && !tm.stoppedLocked(req.Site, p) {
				pods = append(pods, p)
			}
		}
		sort.Strings(pods)
	}
	for _, p := range pods {
		c := tm.fence.pods[req.Site][p]
		if c == nil {
			continue
		}
		if c.heard.After(since) {
			return podGoneRefused, fmt.Sprintf("pod %s of site %s was heard at %s, after the confirmation: it still runs",
				p, req.Site, c.heard.UTC().Format(time.RFC3339))
		}
		later(c.heard)
	}
	window := tm.fenceGateWindowLocked()
	until := last.Add(window)
	if minute := roundUpToMinute(since); window < time.Minute && minute.After(until) {
		// Status may still hold a failure to fence the pod reported before
		// the request, rounded up to the minute: the end must not read as
		// from before it to an operator that starts now. A longer window
		// covers that.
		until = minute
	}
	if now.Before(until) {
		return podGoneWaiting, fmt.Sprintf("waiting until %s to see that %s of site %s stays silent", until.UTC().Format(time.RFC3339), name, req.Site)
	}
	return podGoneStands, fmt.Sprintf("%s of site %s is taken as stopped for good", name, req.Site)
}

// podGoneNamesLocked is every pod req ends whose name a decision may rest on.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) podGoneNamesLocked(req confirmPodGoneRequest) []string {
	if req.Pod != "" {
		return []string{req.Pod}
	}
	g, noted := tm.fence.unrecorded[req.Site]
	names := append([]string{g.pod}, g.previousPods()...)
	names = append(names, tm.fence.attemptCandidatePods[req.Site]...)
	if noted && g.writeAhead && g.includes("") {
		for name, r := range tm.fence.releaseProofs[req.Site].pods {
			if r.listed {
				names = append(names, name)
			}
		}
	}
	if w := &tm.fence.writer; w.site == req.Site {
		names = append(names, w.pods...)
	}
	for p, c := range tm.fence.pods[req.Site] {
		if !c.failedSeen.IsZero() {
			names = append(names, p)
		}
	}
	slices.Sort(names)
	return slices.DeleteFunc(slices.Compact(names), func(p string) bool { return p == "" || p == req.Survivor })
}

// podGoneContentLocked is the writer set as podGoneLocked leaves it, for the
// write that comes before. Callers hold tm.fence.mu.
func (tm *TopologyManager) podGoneContentLocked(req confirmPodGoneRequest) lastWriterJSON {
	w := &tm.fence.writer
	j := tm.writerContentLocked(w.event)
	at := tm.clock.Now().UTC().Truncate(time.Second)
	switch {
	case w.site != req.Site:
	case req.Pod != "":
		for i := range j.Pods {
			if j.Pods[i].Pod == req.Pod {
				j.Pods[i].Ended = &lastWriterPodEndedJSON{Reason: endedConfirmed, At: at}
			}
		}
	default:
		for _, p := range j.Pods {
			if p.Pod != req.Survivor {
				j.Excluded = appendExcluded(j.Excluded, p.Pod)
			}
		}
		j.Pods = []lastWriterPodJSON{{Pod: req.Survivor}}
	}
	// A confirmation of all but the survivor transfers an unnamed
	// grant to it, unless the writer set above already names it.
	for i, g := range j.Grants {
		if g.Site != req.Site || (req.Pod != "" && !g.covers(req.Pod)) {
			continue
		}
		switch {
		case req.Pod == "" && !g.covers("") && g.covers(req.Survivor):
			// An anonymous release observation can coexist with an
			// independent grant to the survivor. Keep that grant intact.
			j.Grants[i].Pod = req.Survivor
			j.Grants[i].PreviousPods = nil
		case req.Pod == "" && g.covers("") && req.Site != w.site:
			j.Grants[i].Pod = req.Survivor
			j.Grants[i].PreviousPods = nil
			j.Grants[i].ClearsAcknowledgedForUID = ""
		case req.Pod != "" && g.Pod != req.Pod:
			j.Grants[i].PreviousPods = slices.DeleteFunc(g.PreviousPods, func(name string) bool { return name == req.Pod })
		case req.Pod != "" && len(g.PreviousPods) > 0:
			last := len(g.PreviousPods) - 1
			j.Grants[i].Pod, j.Grants[i].PreviousPods = g.PreviousPods[last], g.PreviousPods[:last]
		default:
			j.Grants = slices.Delete(j.Grants, i, i+1)
		}
		break
	}
	confirmed := tm.confirmedEndsLocked()
	for _, p := range tm.podGoneNamesLocked(req) {
		if !tm.stoppedLocked(req.Site, p) {
			confirmed = append(confirmed, lastWriterConfirmedJSON{Site: req.Site, Pod: p, At: at})
		}
	}
	j.setConfirmed(confirmed)
	return j
}

// podGoneLocked acts on an accepted request. Of a pod nobody could identify,
// every pod of the site but the survivor has stopped: the survivor takes its
// place, because it may be the one that has the writes. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) podGoneLocked(req confirmPodGoneRequest) {
	now := tm.clock.Now()
	for _, p := range tm.podGoneNamesLocked(req) {
		tm.noteEndedLocked(req.Site, p, endedConfirmed, now)
	}
	delete(tm.fence.grantRetry, req.Site)
	if req.Pod != "" {
		return
	}
	// Clearing anonymous release evidence required a fresh, fenced
	// survivor and a full quiet window. It supplies no site verdict,
	// permanent end for the survivor or new grant.
	if p := tm.fence.releaseProofs[req.Site]; p.unknownRelease() {
		p.clearAnonymous()
		p.compactedUntil, p.compactedWritable = time.Time{}, false
		tm.putReleaseProofLocked(req.Site, p)
	}
	w := &tm.fence.writer
	g, noted := tm.fence.unrecorded[req.Site]
	// What failed to fence in a pod that is gone blocks nothing.
	if c := tm.fence.noPod[req.Site]; c != nil {
		c.failedSeen, c.failedAt, c.failedPersisted = time.Time{}, time.Time{}, false
	}
	if w.site == req.Site {
		for _, p := range w.pods {
			if p != req.Survivor {
				tm.excludeWriterLocked(p)
			}
		}
		w.pods = []string{req.Survivor}
	}
	if noted && !g.taken && g.withdrawal == nil && g.includes("") {
		tm.dropGrantLocked(req.Site)
		if w.site != req.Site {
			// The attestation excludes every sibling, but says nothing
			// about clears on the survivor. Keep that possibility open.
			g.pod, g.previous, g.sender = req.Survivor, nil, nil
			tm.fence.unrecorded[req.Site] = g
		}
	}
	if tm.fence.podsGone == nil {
		tm.fence.podsGone = make(map[string]podsGone)
	}
	tm.fence.podsGone[req.Site] = podsGone{survivor: req.Survivor, at: now}
	tm.fence.writerWake, tm.fence.wake = true, true
}

// heardSinceGoneLocked returns the pods of site, other than p, that were heard
// since an administrator said that every pod of it but one is stopped, and
// that are not excluded: the statement was wrong of them. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) heardSinceGoneLocked(site, p string) []string {
	g, ok := tm.fence.podsGone[site]
	if !ok {
		return nil
	}
	var out []string
	for name, c := range tm.fence.pods[site] {
		if name != g.survivor && name != p && c.heard.After(g.at) && !tm.endedLocked(site, name) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// fenceFailedLocked reports whether k failed to fence, which holds every
// failover back until the pod is proven stopped. Callers hold tm.fence.mu.
func (tm *TopologyManager) fenceFailedLocked(k podKey) bool {
	c := tm.fence.pods[k.site][k.pod]
	return c != nil && !c.failedSeen.IsZero()
}

// podStillRunning says which pod the Kubernetes API still runs, or may start
// again, although the request says it is gone ("" when none): the kubelet
// starts no container of a pod that is being deleted or is terminal.
func podStillRunning(pods []corev1.Pod, req confirmPodGoneRequest) string {
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if p.Name == req.Pod || (req.Pod == "" && p.Name != req.Survivor && p.Labels[v1beta1.SiteLabel] == req.Site) {
			return p.Name
		}
	}
	return ""
}

// podGoneAPIState lists, uncached, the pods a request speaks of.
func (r *TopologyManagerRunner) podGoneAPIState(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, req confirmPodGoneRequest) ([]corev1.Pod, error) {
	reader := client.Reader(r.client)
	if r.apiReader != nil {
		reader = r.apiReader
	}
	if req.Pod != "" {
		var pod corev1.Pod
		err := reader.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: req.Pod}, &pod)
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return []corev1.Pod{pod}, err
	}
	var list corev1.PodList
	err := reader.List(ctx, &list, client.InNamespace(fg.Namespace), client.MatchingLabels(SiteMySQLPodLabels(fg, req.Site)))
	return list.Items, err
}

// handleConfirmPodGone serves ConfirmPodGoneAnnotation. A request that is
// refused or done is removed with an Event; one that waits stays.
func (r *TopologyManagerRunner) handleConfirmPodGone(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName, tm *TopologyManager) {
	raw := fg.GetAnnotations()[v1beta1.ConfirmPodGoneAnnotation]
	if lost := tm.notePodGoneRequest(raw); lost {
		const why = "the last confirmation left the group without a known outcome; when LastPrimaryPodUnproven still names the pod, run the command again"
		r.logger.Warn("confirm-pod-gone refused", "fg", nn, "value", "", "reason", why)
		if r.recorder != nil {
			r.recorder.Event(fg, corev1.EventTypeWarning, v1beta1.EventConfirmPodGoneRejected, why)
		}
	}
	if raw == "" || !r.confirmPodGoneCurrent(ctx, fg, nn, raw) {
		return
	}
	finish := func(eventType, reason, msg string) {
		if err := r.removeConfirmPodGone(ctx, fg, nn, raw); err != nil {
			r.logger.Error("could not remove the confirm-pod-gone annotation; retrying", "fg", nn, "error", err)
			return
		}
		tm.forgetPodGoneOutcome()
		if r.recorder != nil {
			r.recorder.Eventf(fg, eventType, reason, "%s", msg)
		}
	}
	refuse := func(why string) {
		r.logger.Warn("confirm-pod-gone refused", "fg", nn, "value", raw, "reason", why)
		finish(corev1.EventTypeWarning, v1beta1.EventConfirmPodGoneRejected, why)
	}
	req, err := parseConfirmPodGone(raw)
	if err == nil {
		err = validateConfirmPodGone(fg, req)
	}
	if err != nil {
		refuse(err.Error())
		return
	}
	pods, err := r.podGoneAPIState(ctx, fg, req)
	if err != nil {
		r.logger.Warn("confirm-pod-gone: could not read the pods; retrying", "fg", nn, "error", err)
		return
	}
	if p := podStillRunning(pods, req); p != "" {
		refuse(fmt.Sprintf("the Kubernetes API still runs pod %s of site %s: delete it first, so that no kubelet starts it again", p, req.Site))
		return
	}
	if req.Pod == "" && len(req.Survivor) == maxPodHostnameLen {
		// A legacy group may never supply an /active-site listing.
		// Only an unambiguous API name may identify the next SQL
		// probe. Never resolve a past read using the request itself.
		for i := range pods {
			pod := &pods[i]
			if podHostname(pod.Name) == req.Survivor && pod.Name != req.Survivor {
				refuse("the survivor's hostname also matches another pod")
				return
			}
		}
		for i := range pods {
			pod := &pods[i]
			if pod.Name != req.Survivor || pod.UID == "" {
				continue
			}
			h := tm.lockFenceHolder()
			if h.fence.listed == nil {
				h.fence.listed = make(map[string]listedPod)
			}
			if len(h.fence.listed) < maxModernPods {
				h.fence.listed[pod.Name] = listedPod{site: req.Site, at: h.clock.Now()}
			}
			h.fence.mu.Unlock()
		}
	}
	switch state, msg := tm.confirmPodGone(ctx, raw, req); state {
	case podGoneRefused:
		refuse(msg)
	case podGoneDone:
		r.logger.Info("confirm-pod-gone accepted", "fg", nn, "site", req.Site, "pod", req.Pod, "survivor", req.Survivor)
		finish(corev1.EventTypeNormal, v1beta1.EventPodConfirmedGone, msg)
	case podGoneWithdrawn:
		tm.forgetPodGoneOutcome()
		r.logger.Info("confirm-pod-gone withdrawn", "fg", nn, "value", raw)
	default:
		r.logger.Info("confirm-pod-gone waits", "fg", nn, "site", req.Site, "pod", req.Pod, "survivor", req.Survivor, "reason", msg)
	}
}

// confirmPodGoneCurrent reports whether an uncached read of the group finds
// the same incarnation with the same request.
func (r *TopologyManagerRunner) confirmPodGoneCurrent(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName, raw string) bool {
	reader := client.Reader(r.client)
	if r.apiReader != nil {
		reader = r.apiReader
	}
	var fresh v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &fresh); err != nil {
		r.logger.Warn("could not confirm the confirm-pod-gone annotation; deferring it to the next sync", "fg", nn, "error", err)
		return false
	}
	return fresh.UID == fg.UID && fresh.GetAnnotations()[v1beta1.ConfirmPodGoneAnnotation] == raw
}

// removeConfirmPodGone takes raw off the group. Nothing is left to do when
// the write that stored the pod's end did (confirmPodGone). It reads uncached:
// the cache may not have that write yet. After an error it reads again, since
// the write may have landed.
func (r *TopologyManagerRunner) removeConfirmPodGone(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName, raw string) error {
	reader := client.Reader(r.client)
	if r.apiReader != nil {
		reader = r.apiReader
	}
	return k8sretry.OnError(k8sretry.DefaultRetry, func(error) bool { return ctx.Err() == nil }, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := reader.Get(ctx, nn, &fresh); err != nil {
			return client.IgnoreNotFound(err)
		}
		annotations := fresh.GetAnnotations()
		if fresh.UID != fg.UID || annotations[v1beta1.ConfirmPodGoneAnnotation] != raw {
			return nil
		}
		base := fresh.DeepCopy()
		delete(annotations, v1beta1.ConfirmPodGoneAnnotation)
		fresh.SetAnnotations(annotations)
		return r.client.Patch(ctx, &fresh, metadataPatch(base))
	})
}

// confirmPodGoneCommand is the command that ends the wait for pod of site, as
// an Event or a log line names it.
func (tm *TopologyManager) confirmPodGoneCommand(site, pod string) string {
	which := "--pod " + pod
	if pod == "" {
		which = "--unknown-pod"
	}
	return fmt.Sprintf("kubectl bloodraven confirm-pod-gone %s -n %s --site %s %s", tm.cfg.Name, tm.cfg.Namespace, site, which)
}

// confirmPodGoneHint is the command in the reason of a wait for pod of site,
// when no witness bounds that wait: a bounded one ends by itself.
func (tm *TopologyManager) confirmPodGoneHint(site, pod string) string {
	h := tm.fenceHolder()
	now := h.clock.Now()
	h.fence.mu.Lock()
	defer h.fence.mu.Unlock()
	if _, armedAt, _ := h.ghostFreeLocked(site, now, now); h.boundComesLocked(armedAt) && !h.fence.attemptSessionListed[site] {
		return ""
	}
	return fmt.Sprintf(" (once its mysqld is stopped for good: %s)", tm.confirmPodGoneCommand(site, pod))
}

// boundComesLocked reports whether a wait with this armedAt (ghostFreeLocked)
// ends by itself: a witness vouches, and no legacy sidecar is possible.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) boundComesLocked(armedAt time.Time) bool {
	return !armedAt.IsZero() && !tm.legacyPossibleLocked()
}

// unprovenPodsLocked returns a site that answers on a pod that may not get
// writes because of other pods of it, which nothing will bound, and those pods.
// polled are the pods the sites answer from. Callers hold tm.fence.mu.
func (tm *TopologyManager) unprovenPodsLocked(polled map[string]string, now time.Time) (site string, open []string) {
	sites := []string{tm.fence.writer.site}
	also := append(tm.unrecordedGrantSitesLocked(now), slices.Sorted(maps.Keys(tm.fence.podsGone))...)
	for _, s := range also {
		if !slices.Contains(sites, s) {
			sites = append(sites, s)
		}
	}
	for _, s := range sites {
		if polled[s] == "" {
			// A lost target blocks the source even with no replacement
			// answering yet. Name the grant in the administrator's exit.
			if pod, may := tm.unrecordedGrantLocked(s, now); may {
				if _, armedAt, _ := tm.ghostFreeLocked(s, now, now); !tm.boundComesLocked(armedAt) {
					return s, []string{pod}
				}
			}
			continue
		}
		if v := tm.writersExcludedLocked(s, polled[s], "", "", now); !v.ok && len(v.open) > 0 && !tm.boundComesLocked(v.armedAt) {
			sort.Strings(v.open)
			return s, v.open
		}
	}
	return "", nil
}

// noteUnprovenWriters is a poll's part: no site is the primary, a site answers
// on a pod that may not get the writes another pod of it may hold, and no
// witness bounds the wait. Once that has lasted the gate's window, only the
// return of a peer's sidecar or an administrator can end it: it says so, at
// most once per attemptEventInterval for the same pods.
func (tm *TopologyManager) noteUnprovenWriters() {
	if !tm.fenceGateEnabled() {
		return
	}
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	polled := make(map[string]string, len(tm.sites))
	for i := range tm.sites {
		if s := &tm.sites[i]; active == "" && !s.probeFailed {
			polled[s.name] = s.polledPod
		}
	}
	tm.mu.RUnlock()
	tm.fence.mu.Lock()
	u := &tm.fence.unproven
	var site string
	var open []string
	if active == "" {
		site, open = tm.unprovenPodsLocked(polled, now)
	}
	if site == "" {
		u.since = time.Time{}
		tm.fence.mu.Unlock()
		return
	}
	if key := site + "|" + strings.Join(open, ","); u.key != key {
		*u = unprovenWait{key: key}
	}
	if u.since.IsZero() {
		u.since = now
	}
	emit := now.Sub(u.since) >= tm.fenceGateWindowLocked() && (u.emitted.IsZero() || now.Sub(u.emitted) >= attemptEventInterval)
	if emit {
		u.emitted = now
	}
	tm.fence.mu.Unlock()
	if !emit {
		return
	}
	// "" sorts first: --unknown-pod speaks of every other pod of the site.
	cmd, each := tm.confirmPodGoneCommand(site, open[0]), ""
	if open[0] != "" && len(open) > 1 {
		each = " (once for each of these pods)"
	}
	tm.logger.Warn("last primary pod unproven: the group stays read-only until the pod is proven stopped", "site", site,
		"pod", polled[site], "lastPrimaryPods", writerOpenText(open), "command", cmd)
	if tm.attempt.recorder != nil && tm.attempt.object != nil {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventLastPrimaryPodUnproven,
			"site %s stays read-only: %s may still be writable, and no other site's sidecar can rule it out. Bring one of those sidecars back, or, once mysqld of the pod is stopped for good, run%s: %s",
			site, strings.Join(writerOpenText(open), ", "), each, cmd)
	}
}

// unprovenWait is the wait noteUnprovenWriters follows: its site and pods,
// since when, and when it was last reported.
type unprovenWait struct {
	key            string
	since, emitted time.Time
}

// ServeConfirmPodGoneForSim is the part of a runner's sync that serves
// ConfirmPodGoneAnnotation, for a test that has no runner.
func ServeConfirmPodGoneForSim(ctx context.Context, c client.Client, rec record.EventRecorder, nn types.NamespacedName, tm *TopologyManager) error {
	var fg v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &fg); err != nil {
		return err
	}
	(&TopologyManagerRunner{client: c, recorder: rec, logger: tm.logger}).handleConfirmPodGone(ctx, &fg, nn, tm)
	return nil
}
