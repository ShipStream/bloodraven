package controller

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The behaviour is tested in test/component/confirm_pod_gone_test.go; these
// are the request, its checks against the group and the API, and an
// unidentified pod's end.

func TestParseConfirmPodGone(t *testing.T) {
	const end = ":id=n1:confirm=lion:uid=u"
	for raw, want := range map[string]*confirmPodGoneRequest{
		"dc2:pod=p-a" + end:                 {Site: "dc2", Pod: "p-a", ID: "n1", Confirm: "lion", UID: "u"},
		"dc2:survivor=p-b:record=7" + end:   {Site: "dc2", Survivor: "p-b", Record: 7, ID: "n1", Confirm: "lion", UID: "u"},
		"dc2":                               nil,
		"dc2:pod=p-a":                       nil,
		"dc2:pod=p-a:confirm=lion:uid=u":    nil,
		"dc2" + end:                         nil,
		"dc2:pod=" + end:                    nil,
		"dc2:survivor=p-b" + end:            nil,
		"dc2:record=7" + end:                nil,
		"dc2:survivor=p-b:record=x" + end:   nil,
		"dc2:pod=p-a:survivor=p-b" + end:    nil,
		"dc2:pod=p-a:record=7" + end:        nil,
		"dc2:pod=p-a:pod=p-b" + end:         nil,
		"dc2:pod=p-a" + end + ":force=true": nil,
		":pod=p-a" + end:                    nil,
	} {
		got, err := parseConfirmPodGone(raw)
		if (err == nil) != (want != nil) || (want != nil && got != *want) {
			t.Errorf("parse(%q) = %+v, %v; want %+v", raw, got, err, want)
		}
	}
}

func TestConfirmPodGoneValues(t *testing.T) {
	fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "lion", UID: "u"}}
	fg.Spec.Sites = []v1beta1.SiteSpec{{Name: "dc1"}, {Name: "dc2"}}
	record := func(uid string, pods ...string) {
		fg.Annotations = map[string]string{v1beta1.LastWriterAnnotation: writerJSON(t, uid, FailoverRecord{}, nil, "dc2", pods...)}
	}
	record("u", "", "a", "b!terminated")
	if site, open, gen := LastWriterPods(fg); site != "dc2" || !slices.Equal(open, []string{"", "a"}) || gen != 7 {
		t.Errorf("LastWriterPods = %s %q %d", site, open, gen)
	}
	for _, tc := range []struct {
		site, pod, survivor, want string
	}{
		{site: "dc2", pod: "a", want: "dc2:pod=a:id=*:confirm=lion:uid=u"},
		{site: "dc2", survivor: "c", want: "dc2:survivor=c:record=7:id=*:confirm=lion:uid=u"},
		{site: "dc3", pod: "a"},
		// Only the operator knows of a promotion of dc1 it did not record.
		{site: "dc1", survivor: "c", want: "dc1:survivor=c:record=7:id=*:confirm=lion:uid=u"},
	} {
		value := func() (string, error) { return ConfirmUnknownPodGoneValue(fg, tc.site, tc.survivor) }
		if tc.pod != "" {
			value = func() (string, error) { return ConfirmPodGoneValue(fg, tc.site, tc.pod) }
		}
		got, err := value()
		if again, _ := value(); err == nil && again == got {
			t.Errorf("%+v: two requests are the same: %q", tc, got)
		}
		got = regexp.MustCompile(":id=[^:]+").ReplaceAllString(got, ":id=*")
		if (err == nil) != (tc.want != "") || (err == nil && got != tc.want) {
			t.Errorf("%+v: %q, %v", tc, got, err)
		}
	}
	// The record of another incarnation of the group says nothing.
	record("other", "a")
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{Site: "dc1", Pod: "z"}}
	if site, open, gen := LastWriterPods(fg); site != "dc1" || !slices.Equal(open, []string{"z"}) || gen != 0 {
		t.Errorf("LastWriterPods without a record of the group = %s %q %d, want status.fenceGate.lastPrimary", site, open, gen)
	}
	// Without a record there is no generation to speak about.
	if _, err := ConfirmUnknownPodGoneValue(fg, "dc1", "c"); err == nil {
		t.Error("a value for an unidentified pod without a record")
	}
	req := confirmPodGoneRequest{Site: "dc2", Pod: "a", Confirm: "lion", UID: "old"}
	if validateConfirmPodGone(fg, req) == nil {
		t.Error("a request for an earlier group of the same name is valid")
	}
}

func TestPodStillRunning(t *testing.T) {
	pod := func(name string, edit func(*corev1.Pod)) corev1.Pod {
		p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{v1beta1.SiteLabel: "dc2"}}}
		p.Status.Phase = corev1.PodRunning
		if edit != nil {
			edit(&p)
		}
		return p
	}
	deleted := func(p *corev1.Pod) { p.DeletionTimestamp = &metav1.Time{Time: writerBase} }
	phase := func(ph corev1.PodPhase) func(*corev1.Pod) { return func(p *corev1.Pod) { p.Status.Phase = ph } }
	named, unknown := confirmPodGoneRequest{Site: "dc2", Pod: "a"}, confirmPodGoneRequest{Site: "dc2", Survivor: "b"}
	for name, tc := range map[string]struct {
		req  confirmPodGoneRequest
		pods []corev1.Pod
		want string
	}{
		"gone":                         {named, nil, ""},
		"running":                      {named, []corev1.Pod{pod("a", nil)}, "a"},
		"its node does not answer":     {named, []corev1.Pod{pod("a", phase(corev1.PodUnknown))}, "a"},
		"being deleted":                {named, []corev1.Pod{pod("a", deleted)}, ""},
		"failed":                       {named, []corev1.Pod{pod("a", phase(corev1.PodFailed))}, ""},
		"unknown, the survivor only":   {unknown, []corev1.Pod{pod("b", nil), pod("a", deleted)}, ""},
		"unknown, another one pending": {unknown, []corev1.Pod{pod("b", nil), pod("c", phase(corev1.PodPending))}, "c"},
	} {
		if got := podStillRunning(tc.pods, tc.req); got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}

// podGoneManager is a manager with no witness whose last primary's pods in dc1
// are pods, and dc1 answers from its pod gatePod("dc1").
func podGoneManager(t *testing.T, pods ...string) (*TopologyManager, *clock.FakeClock) {
	t.Helper()
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	clk.Advance(5 * time.Minute)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.writer = lastWriter{site: "dc1", pods: pods}
	return tm, clk
}

// The administrator says that every pod of dc1 but the one that answers has
// stopped. That one may have the writes: it takes the unidentified pod's
// place, in the record a restart reads too.
func TestConfirmUnknownPodGone_SurvivorMayHoldTheWrites(t *testing.T) {
	survivor := gatePod("dc1")
	req := confirmPodGoneRequest{Site: "dc1", Survivor: survivor}
	tm, _ := podGoneManager(t, "", "a")
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	stored := tm.podGoneContentLocked(req)
	tm.podGoneLocked(req)
	if got := tm.writerContentLocked(tm.fence.writer.event); writerContentKey(got) != writerContentKey(stored) {
		t.Errorf("stored %s, held %s", writerContentKey(stored), writerContentKey(got))
	}
	if len(stored.Pods) != 1 || stored.Pods[0].Pod != survivor || stored.Pods[0].Ended != nil || !slices.Contains(stored.Excluded, "a") {
		t.Errorf("stored %+v, want %s alone, not ended, and a excluded", stored, survivor)
	}
	now := tm.clock.Now()
	if v := tm.writersExcludedLocked("dc1", survivor, "", "", now); !v.ok {
		t.Errorf("the survivor gets no writes: %+v", v)
	}
	if v := tm.writersExcludedLocked("dc1", "next", "", "", now); v.ok {
		t.Error("the survivor's replacement gets writes although the survivor may hold them")
	}
}

// A pod that speaks after the administrator said that it has stopped may hold
// the writes: nothing else gets them, whatever its name.
func TestConfirmUnknownPodGone_PodHeardLaterBlocksAgain(t *testing.T) {
	survivor := gatePod("dc1")
	tm, clk := podGoneManager(t, "")
	tm.fence.mu.Lock()
	tm.podGoneLocked(confirmPodGoneRequest{Site: "dc1", Survivor: survivor})
	tm.fence.mu.Unlock()
	allowed := func() bool {
		tm.fence.mu.Lock()
		defer tm.fence.mu.Unlock()
		return tm.writersExcludedLocked("dc1", survivor, "", "", clk.Now()).ok
	}
	if !allowed() {
		t.Fatal("setup: the survivor gets no writes")
	}
	clk.Advance(time.Second)
	podReport{site: "dc1", pod: "mysql-dc1-x", state: sidecar.FenceStateFenced}.ask(tm)
	if allowed() {
		t.Error("the survivor gets writes beside a pod that still runs")
	}
	// However long it is silent then: nothing bounds its lease.
	clk.Advance(5 * time.Minute)
	tm.fence.mu.Lock()
	tm.prunePodsLocked(clk.Now())
	site, open := tm.unprovenPodsLocked(map[string]string{"dc1": survivor}, clk.Now())
	tm.fence.mu.Unlock()
	if allowed() {
		t.Error("the survivor gets writes because the other pod fell silent")
	}
	if site != "dc1" || !slices.Equal(open, []string{"mysql-dc1-x"}) {
		t.Errorf("the wait is reported for %s %q", site, open)
	}
	// Nor does another site's turn as the primary leave the contact behind.
	named := confirmPodGoneRequest{Site: "dc1", Pod: "mysql-dc1-x"}
	tm.fence.mu.Lock()
	state, msg := tm.decidePodGoneLocked("r", named, podGoneView{polled: survivor}, false)
	tm.observeWriterLocked("dc2", gatePod("dc2"), FailoverRecord{}, clk.Now())
	left := tm.heardSinceGoneLocked("dc1", survivor)
	tm.fence.mu.Unlock()
	if state != podGoneStands {
		t.Errorf("the pod the wait is for cannot be confirmed: %s", msg)
	}
	if len(left) != 0 {
		t.Errorf("%q still hold dc1 back after dc2 was the primary", left)
	}
}

// Right after a start nobody has read yet which pod the site answers from:
// the request waits, and is refused once another pod than the survivor does.
func TestConfirmUnknownPodGone_WaitsForTheFirstRead(t *testing.T) {
	tm, _ := podGoneManager(t, "")
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.writer.stored = `{"v":1,"generation":7,"site":"dc1","pods":[{"pod":""}]}`
	req := confirmPodGoneRequest{Site: "dc1", Survivor: gatePod("dc1"), Record: 7}
	for polled, want := range map[string]podGoneState{"": podGoneWaiting, "x": podGoneRefused, gatePod("dc1"): podGoneStands} {
		if state, msg := tm.decidePodGoneLocked("r", req, podGoneView{polled: polled}, false); state != want {
			t.Errorf("answered from %q: state %d (%s), want %d", polled, state, msg, want)
		}
	}
}

// The target of a promotion that was not recorded could not be named: the
// record exists although the last primary needs none, so that a confirmation
// can name its generation.
func TestWriterRecordExistsForAnUnnamedGrant(t *testing.T) {
	tm, clk := podGoneManager(t, "a")
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.writerDirtyLocked() {
		t.Fatal("setup: a record is due already")
	}
	tm.noteWriteGrantLocked("dc2", "", holdOwnerHandoff, clk.Now())
	if !tm.writerDirtyLocked() {
		t.Error("no record is written")
	}
}

// A pod that could not fence blocks every failover past its site. Its
// confirmed end lifts that.
func TestConfirmPodGone_OfAPodThatCouldNotFence(t *testing.T) {
	tm, clk := podGoneManager(t, "a")
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	c := tm.podLocked("dc2", "z", clk.Now())
	c.failedSeen, c.failedAt = clk.Now(), clk.Now()
	clk.Advance(5 * time.Minute)
	req := confirmPodGoneRequest{Site: "dc2", Pod: "z"}
	if state, msg := tm.decidePodGoneLocked("r", req, podGoneView{active: "dc1"}, false); state != podGoneStands {
		t.Fatalf("state %d: %s", state, msg)
	}
	tm.podGoneLocked(req)
	if failed, why := tm.failedLocked("dc2"); failed {
		t.Errorf("still blocked: %s", why)
	}
}

// The request the write serves was withdrawn or replaced meanwhile, or its
// outcome is unknown: the pod does not count as stopped.
func TestConfirmPodGone_IsActedOnOnlyOnceStored(t *testing.T) {
	const raw = "the request"
	req := confirmPodGoneRequest{Site: "dc2", Pod: "a"}
	for name, tc := range map[string]struct {
		err   error
		heard bool // while the write runs
		want  podGoneState
	}{
		"stored":                    {want: podGoneDone},
		"withdrawn":                 {err: errConfirmPodGoneWithdrawn, want: podGoneWithdrawn},
		"no answer":                 {err: context.DeadlineExceeded, want: podGoneWaiting},
		"written by another":        {err: errLastWriterForeign, want: podGoneWaiting},
		"heard while it was stored": {heard: true, want: podGoneRefused},
	} {
		// The pod is the last primary's, or the target of a promotion that was
		// not recorded.
		for _, inSet := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, last primary's %v", name, inSet), func(t *testing.T) {
				tm, clk := podGoneManager(t)
				tm.fence.mu.Lock()
				tm.fence.writer = lastWriter{site: "dc2", pods: []string{"a"}}
				if !inSet {
					tm.noteWriteGrantLocked("dc2", "a", holdOwnerHandoff, clk.Now())
					clk.Advance(5 * time.Minute)
					tm.fence.writer = lastWriter{site: "dc1", pods: []string{gatePod("dc1")}}
				}
				tm.fence.mu.Unlock()
				last := ""
				tm.SetFailoverStateRecorder(writerRecorderFunc(func(w LastWriterWrite) error {
					last = w.Value
					if w.Request == "" {
						return nil
					}
					if w.Request != raw || !strings.Contains(w.Value, `"confirmed"`) {
						t.Errorf("write %+v does not serve the request", w)
					}
					if tc.heard {
						clk.Advance(time.Second)
						podReport{site: "dc2", pod: "a", state: sidecar.FenceStateFenced}.ask(tm)
					}
					return tc.err
				}))
				tm.notePodGoneRequest(raw)
				view := tm.podGoneView("dc2")
				if view.active == "dc2" {
					t.Fatal("setup: dc2 is active")
				}
				if state, msg := tm.confirmPodGone(context.Background(), raw, req); state != tc.want {
					t.Errorf("state %d (%s), want %d", state, msg, tc.want)
				}
				tm.fence.mu.Lock()
				stopped := tm.stoppedLocked("dc2", "a")
				tm.fence.mu.Unlock()
				if stopped != (tc.want == podGoneDone) {
					t.Errorf("counts as stopped: %v", stopped)
				}
				if tc.heard && strings.Contains(last, `"confirmed"`) {
					t.Errorf("the record still says that the pod stopped: %s", last)
				}
			})
		}
	}
}

// The first write got no answer and had not landed, the second one stores the
// end: the request that is gone then left no open question.
func TestConfirmPodGone_OutcomeKnownAfterARetry(t *testing.T) {
	const raw = "the request"
	tm, _ := podGoneManager(t)
	tm.fence.mu.Lock()
	tm.fence.writer = lastWriter{site: "dc2", pods: []string{"a"}}
	tm.fence.mu.Unlock()
	answer := context.DeadlineExceeded
	tm.SetFailoverStateRecorder(writerRecorderFunc(func(LastWriterWrite) error { return answer }))
	tm.notePodGoneRequest(raw)
	serve := func() podGoneState {
		state, _ := tm.confirmPodGone(context.Background(), raw, confirmPodGoneRequest{Site: "dc2", Pod: "a"})
		return state
	}
	if state := serve(); state != podGoneWaiting {
		t.Fatalf("setup: state %d", state)
	}
	answer = nil
	if state := serve(); state != podGoneDone {
		t.Fatalf("state %d, want done", state)
	}
	if tm.notePodGoneRequest("") {
		t.Error("the request counts as gone without a known outcome")
	}
}

// A value on the group says that a request was taken off it only when it was
// written for that very request: not a flush that says the same, and not the
// write of an earlier request.
func TestConfirmPodGone_WriteIsItsOwn(t *testing.T) {
	tm, _ := podGoneManager(t)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.writer = lastWriter{site: "dc2", pods: []string{"a"}, stored: "s0"}
	content := tm.writerContentLocked(FailoverRecord{})
	seen := map[string]string{}
	for _, request := range []string{"", "one", "two", "", "one", "two"} {
		w, _ := tm.beginWriterContentLocked(content, request)
		tm.endWriterWriteLocked(w, context.DeadlineExceeded)
		if first, ok := seen[request]; ok && first != w.Value {
			t.Errorf("the retry for %q has another value", request)
		}
		for other, value := range seen {
			if other != request && value == w.Value {
				t.Errorf("%q and %q share a value", other, request)
			}
			if !w.accepts(value, true) {
				t.Errorf("the write for %q is refused over that for %q", request, other)
			}
		}
		seen[request] = w.Value
	}
}

// What was accepted holds in an operator that starts from the group, also of
// a pod that the last primary's record would not speak of: the candidate of an
// attempt whose marker was not written yet, and a pod that failed to fence and
// still stands in status.
func TestConfirmPodGone_SurvivesARestart(t *testing.T) {
	failed := func(at time.Time) *v1beta1.FenceGateStatus {
		return &v1beta1.FenceGateStatus{UnresolvedFenceFailures: []v1beta1.PodFenceFailure{
			{Site: "dc2", Pod: "z", ReportedAt: metav1.NewTime(roundUpToMinute(at))}}}
	}
	named := confirmPodGoneRequest{Site: "dc2", Pod: "z"}
	unnamed := confirmPodGoneRequest{Site: "dc2", Survivor: gatePod("dc2"), Record: 1}
	for name, tc := range map[string]struct {
		req   confirmPodGoneRequest
		inSet bool // z is one of the last primary's pods, beside an unnamed one
	}{
		"named":                   {named, false},
		"named, last primary's":   {named, true},
		"unnamed":                 {unnamed, false},
		"unnamed, last primary's": {unnamed, true},
	} {
		req := tc.req
		t.Run(name, func(t *testing.T) {
			tm, clk := podGoneManager(t, "a")
			tm.fence.mu.Lock()
			if tc.inSet {
				tm.fence.writer = lastWriter{site: "dc2", pods: []string{"z", ""}}
			}
			tm.fence.attemptCandidatePods = map[string][]string{"dc2": {"z"}}
			tm.noteWriteGrantLocked("dc2", "", holdOwnerHandoff, clk.Now())
			c := tm.podLocked("dc2", "z", clk.Now())
			c.failedSeen, c.failedAt = clk.Now(), clk.Now()
			at := clk.Now()
			tm.fence.mu.Unlock()
			clk.Advance(5 * time.Minute)
			stored := ""
			tm.SetFailoverStateRecorder(writerRecorderFunc(func(w LastWriterWrite) error { stored = w.Value; return nil }))
			if _, err := tm.writeLastWriter(context.Background(), FailoverRecord{}); err != nil {
				t.Fatal(err)
			}
			tm.mu.Lock()
			tm.getSite("dc2").polledPod = gatePod("dc2")
			tm.mu.Unlock()
			tm.notePodGoneRequest("r")
			if state, msg := tm.confirmPodGone(context.Background(), "r", req); state != podGoneDone {
				t.Fatalf("state %d: %s", state, msg)
			}
			next, _ := podGoneManager(t, "a")
			next.clock = clk
			next.fence.pods, next.fence.writer = nil, lastWriter{}
			next.restoreFenceGateStatus(failed(at))
			next.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: stored}, "", nil, FailoverRecord{})
			next.fence.mu.Lock()
			defer next.fence.mu.Unlock()
			if !next.stoppedLocked("dc2", "z") {
				t.Errorf("the restarted operator does not know that the pod stopped: %s", stored)
			}
			if held, why := next.failedLocked("dc2"); held {
				t.Errorf("the restarted operator is blocked again: %s", why)
			}
			if next.writerDirtyLocked() && !tc.inSet {
				t.Error("the restarted operator writes the record again")
			}
		})
	}
}

// A confirmed pod that status saw as the primary later was not gone.
func TestConfirmPodGone_SeenAsThePrimaryLater(t *testing.T) {
	tm, clk := podGoneManager(t, "a")
	tm.fence.writer = lastWriter{}
	raw := `{"v":1,"generation":7,"site":"dc1","pods":[{"pod":"a"}],"confirmed":[{"site":"dc2","pod":"z","at":"` +
		clk.Now().UTC().Format(time.RFC3339) + `"}]}`
	st := &v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{Site: "dc2", Pod: "z", ObservedAt: metav1.NewTime(clk.Now().Add(time.Minute))}}
	clk.Advance(5 * time.Minute)
	tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "", st, FailoverRecord{})
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.stoppedLocked("dc2", "z") {
		t.Error("the pod still counts as stopped")
	}
}

// Status holds a fence failure rounded up to the minute. A confirmation is not
// taken before that minute, or a restart would hold it to be older than the
// failure.
func TestConfirmPodGone_NotBeforeAFailureAsStatusHoldsIt(t *testing.T) {
	tm, clk := podGoneManager(t, "a")
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	clk.Advance(time.Minute - time.Duration(clk.Now().Second())*time.Second + time.Second)
	c := tm.podLocked("dc2", "z", clk.Now())
	c.heard = clk.Now() // its failure was lifted since
	tm.fence.attemptCandidatePods = map[string][]string{"dc2": {"z"}}
	tm.fence.createdAt = clk.Now().Add(-time.Hour)
	tm.cfg.SidecarFence = sidecar.FenceTiming{CheckInterval: time.Second, LeaseTimeout: 3 * time.Second}
	req := confirmPodGoneRequest{Site: "dc2", Pod: "z"}
	tm.fence.podGone = podGoneTrack{raw: "r", since: clk.Now()}
	clk.Advance(tm.fenceGateWindowLocked() + time.Second)
	tm.prunePodsLocked(clk.Now())
	if tm.fence.pods["dc2"]["z"] != nil {
		t.Fatal("setup: the pod is still tracked")
	}
	left := 58*time.Second - tm.fenceGateWindowLocked()
	if left < time.Second {
		t.Fatalf("setup: the window is %s", tm.fenceGateWindowLocked())
	}
	if state, msg := tm.decidePodGoneLocked("r", req, podGoneView{active: "dc1"}, false); state != podGoneWaiting {
		t.Errorf("state %d (%s), want it to wait for the minute", state, msg)
	}
	clk.Advance(left)
	if state, msg := tm.decidePodGoneLocked("r", req, podGoneView{active: "dc1"}, false); state != podGoneStands {
		t.Errorf("state %d (%s) once the minute is over", state, msg)
	}
}

// A gate that knows of no last primary has no record to write: the request is
// still taken off the group before it counts.
func TestConfirmPodGone_WithoutALastPrimary(t *testing.T) {
	for name, answer := range map[string]error{"taken off": nil, "withdrawn": errConfirmPodGoneWithdrawn} {
		t.Run(name, func(t *testing.T) {
			tm, _ := podGoneManager(t)
			tm.fence.mu.Lock()
			tm.fence.writer = lastWriter{}
			tm.podLocked("dc2", "z", time.Time{}).failedSeen = writerBase
			tm.fence.mu.Unlock()
			calls := 0
			tm.SetFailoverStateRecorder(writerRecorderFunc(func(w LastWriterWrite) error {
				if calls++; w.Request != "r" || w.Value != "" {
					t.Errorf("write %+v, want the request alone", w)
				}
				return answer
			}))
			state, msg := tm.confirmPodGone(context.Background(), "r", confirmPodGoneRequest{Site: "dc2", Pod: "z"})
			if calls != 1 || (state == podGoneDone) != (answer == nil) {
				t.Errorf("%d writes, state %d: %s", calls, state, msg)
			}
			tm.fence.mu.Lock()
			defer tm.fence.mu.Unlock()
			if got := tm.stoppedLocked("dc2", "z"); got != (answer == nil) {
				t.Errorf("counts as stopped: %v", got)
			}
		})
	}
}

// writerRecorderFunc is a recorder of the last-writer record alone.
type writerRecorderFunc func(LastWriterWrite) error

func (writerRecorderFunc) RecordFailoverState(context.Context, FailoverRecord) error { return nil }

func (f writerRecorderFunc) RecordLastWriter(_ context.Context, _ FailoverRecord, w LastWriterWrite) (error, error) {
	return f(w), nil
}

// A request, and what was confirmed, outlive a manager replaced in the same
// process: a pod heard since the request is still seen as running.
func TestConfirmPodGone_CarriedToTheReplacementManager(t *testing.T) {
	prev, clk := podGoneManager(t, "a")
	prev.notePodGoneRequest("r")
	since := clk.Now()
	prev.fence.mu.Lock()
	prev.fence.podsGone = map[string]podsGone{"dc1": {survivor: "b", at: since}}
	prev.fence.unproven = unprovenWait{key: "k", since: since}
	prev.fence.mu.Unlock()
	tm, _, _, _ := newGateTopologyManager(t)
	tm.inheritFenceGate(prev)
	tm.notePodGoneRequest("r")
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.fence.podGone.raw != "r" || !tm.fence.podGone.since.Equal(since) {
		t.Errorf("the request is watched since %s, want %s", tm.fence.podGone.since, since)
	}
	if tm.fence.podsGone["dc1"].survivor != "b" || tm.fence.unproven.key != "k" {
		t.Errorf("confirmed %+v, unproven %+v", tm.fence.podsGone, tm.fence.unproven)
	}
}

// A wait is reported when nothing bounds it: no witness, or a sidecar of an
// older release that no bound covers. It may also be the one for the target
// of a promotion that was not recorded.
func TestUnprovenPods(t *testing.T) {
	polled := map[string]string{"dc1": gatePod("dc1"), "dc2": gatePod("dc2")}
	for name, tc := range map[string]struct {
		witness, legacy bool
		grant           string
		want            string
	}{
		"no witness":                            {want: "dc1:a"},
		"a witness bounds it":                   {witness: true},
		"a witness, and an older sidecar":       {witness: true, legacy: true, want: "dc1:a"},
		"the target of an unrecorded promotion": {grant: "mysql-dc2-lost", want: "dc2:mysql-dc2-lost"},
	} {
		t.Run(name, func(t *testing.T) {
			tm, clk := podGoneManager(t, "a")
			if tc.witness {
				podReport{site: "dc2", pod: gatePod("dc2"), state: sidecar.FenceStateReadOnly}.ask(tm)
			}
			tm.NoteLegacyEvidence(LegacyEvidence{Evidence: tc.legacy})
			tm.fence.mu.Lock()
			defer tm.fence.mu.Unlock()
			if tc.grant != "" {
				tm.fence.writer.pods = []string{gatePod("dc1")}
				tm.noteWriteGrantLocked("dc2", tc.grant, holdOwnerHandoff, clk.Now())
			}
			site, open := tm.unprovenPodsLocked(polled, clk.Now())
			got := ""
			if site != "" {
				got = site + ":" + strings.Join(open, ",")
			}
			if got != tc.want {
				t.Errorf("%q, want %q", got, tc.want)
			}
		})
	}
}

// A confirmed end is stored and restored like a reported one, and its value
// says who vouched.
func TestConfirmedEndSurvivesARestart(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.writer = lastWriter{site: "dc2", pods: []string{"a"}}
	tm.noteEndedLocked("dc2", "a", endedConfirmed, clk.Now().Add(-time.Second))
	w, ok := tm.beginWriterWriteLocked(FailoverRecord{})
	if !ok || !strings.Contains(w.Value, `"reason":"confirmed"`) {
		t.Fatalf("record %q", w.Value)
	}
	if j, err := decodeLastWriter(w.Value); err != nil || !j.ended("dc2", "a") {
		t.Fatalf("the stored end is not read back: %v", err)
	}
}
