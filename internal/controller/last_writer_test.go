package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The behaviour is tested in test/component/last_writer_test.go; these are
// the record, its restore and its hand-over.

var writerBase = time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)

func writerRecord(seq int64, target string, at time.Time) FailoverRecord {
	return FailoverRecord{LastFailover: at, LastFailoverTarget: target, Sequence: seq}
}

// writerJSON is a stored record of site's pods; a pod "name!reason" ended.
func writerJSON(t *testing.T, uid string, rec FailoverRecord, excluded []string, site string, pods ...string) string {
	t.Helper()
	j := lastWriterJSON{V: lastWriterVersion, GroupUID: uid, Generation: 7, At: writerBase.Add(2 * time.Minute), Writer: "w", Site: site, Excluded: excluded}
	if !rec.IsZero() {
		j.Failover = &lastWriterFailoverJSON{Sequence: rec.Sequence, Time: rec.LastFailover, Target: rec.LastFailoverTarget}
	}
	for _, p := range pods {
		name, reason, ended := strings.Cut(p, "!")
		e := lastWriterPodJSON{Pod: name}
		if ended {
			e.Ended = &lastWriterPodEndedJSON{Reason: reason, At: writerBase}
		}
		j.Pods = append(j.Pods, e)
	}
	b, err := json.Marshal(j)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// writerSet is tm's writer set as site, pods and the pods that have ended.
func writerSet(tm *TopologyManager) string {
	site, pods, ended := tm.LastWriterForSim()
	for i, p := range pods {
		if ended[p] {
			pods[i] = p + "!"
		}
		if p == "" {
			pods[i] = "?"
		}
	}
	return site + ":" + strings.Join(pods, ",")
}

func TestRestoreLastWriter(t *testing.T) {
	r1, r2 := writerRecord(1, "dc1", writerBase), writerRecord(2, "dc2", writerBase.Add(time.Minute))
	status := func(site, pod string, at time.Time) *v1beta1.FenceGateStatus {
		return &v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{Site: site, Pod: pod, ObservedAt: metav1.NewTime(at)}}
	}
	for _, tc := range []struct {
		name       string
		annotation string
		status     *v1beta1.FenceGateStatus
		rec        FailoverRecord
		want       string
	}{
		{name: "nothing known", want: ":"},
		{name: "the record", annotation: writerJSON(t, "u", r2, nil, "dc2", "a", "b!terminated"), rec: r2, want: "dc2:a,b!"},
		{name: "the record, status names the same pod", annotation: writerJSON(t, "u", r2, nil, "dc2", "a"),
			status: status("dc2", "a", r2.LastFailover), rec: r2, want: "dc2:a"},
		{name: "the record, an older operator granted another pod", annotation: writerJSON(t, "u", r2, nil, "dc2", "a!terminated"),
			status: status("dc2", "b", r2.LastFailover), rec: r2, want: "dc2:a!,b"},
		{name: "the record, status lags behind an excluded pod", annotation: writerJSON(t, "u", r2, []string{"b"}, "dc2", "a"),
			status: status("dc2", "b", r2.LastFailover), rec: r2, want: "dc2:a"},
		{name: "an older operator gave an excluded pod writes again", annotation: writerJSON(t, "u", r2, []string{"b"}, "dc2", "a"),
			status: status("dc2", "b", writerBase.Add(time.Hour)), rec: r2, want: "dc2:a,b"},
		{name: "a lease that ran out is found again, not believed", annotation: writerJSON(t, "u", r2, nil, "dc2", "a!leaseExpired"), rec: r2, want: "dc2:a"},
		{name: "the record is newer than the failover record", annotation: writerJSON(t, "u", r2, nil, "dc2", "a"), rec: r1, want: "dc2:a"},
		{name: "an older operator failed over since, status written", annotation: writerJSON(t, "u", r1, nil, "dc1", "a"),
			status: status("dc2", "b", r2.LastFailover), rec: r2, want: "dc2:b"},
		{name: "an older operator failed over since, status not written", annotation: writerJSON(t, "u", r1, nil, "dc1", "a"),
			status: status("dc1", "a", r1.LastFailover), rec: r2, want: "dc2:?"},
		{name: "first start of this version", status: status("dc2", "b", r2.LastFailover.Add(time.Hour)), rec: r2, want: "dc2:b"},
		{name: "first start of this version, no failover yet", status: status("dc1", "a", writerBase), want: "dc1:a"},
		{name: "first start of this version, status from before the failover to the same site",
			status: status("dc2", "a", r1.LastFailover), rec: r2, want: "dc2:?,a"},
		{name: "unreadable", annotation: "{", status: status("dc2", "a", r2.LastFailover), rec: r2, want: "dc2:?,a"},
		{name: "a later version's record", annotation: strings.Replace(writerJSON(t, "u", r2, nil, "dc2", "a"), `"v":1`, `"v":2`, 1),
			rec: r2, want: "dc2:?"},
		{name: "another group's record", annotation: writerJSON(t, "other", r2, nil, "dc2", "z"),
			status: status("dc2", "a", r2.LastFailover), rec: r2, want: "dc2:?,a"},
		{name: "a site that was removed", annotation: writerJSON(t, "u", r2, nil, "dc9", "a"),
			status: status("dc1", "b", r2.LastFailover.Add(time.Hour)), want: "dc1:b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, _ := newGateTopologyManager(t)
			ann := map[string]string{}
			if tc.annotation != "" {
				ann[v1beta1.LastWriterAnnotation] = tc.annotation
			}
			tm.restoreLastWriter(ann, "u", tc.status, tc.rec)
			if got := writerSet(tm); got != tc.want {
				t.Errorf("restored %s, want %s", got, tc.want)
			}
		})
	}
}

// An end another process stored is never later than now, whatever that
// process's clock said: the pod heard from now on has not ended.
func TestRestoreLastWriter_EndIsNotInTheFuture(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	raw := strings.ReplaceAll(writerJSON(t, "u", FailoverRecord{}, nil, "dc1", gatePod("dc1")+"!terminated"),
		writerBase.Format(time.RFC3339), clk.Now().Add(time.Hour).Format(time.RFC3339))
	tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "u", nil, FailoverRecord{})
	if got := writerSet(tm); got != "dc1:"+gatePod("dc1")+"!" {
		t.Fatalf("setup: restored %s", got)
	}
	clk.Advance(2 * time.Second)
	pollN(tm, 1) // reads dc1 writable on that pod
	if got := writerSet(tm); got != "dc1:"+gatePod("dc1") {
		t.Errorf("after the pod answered: %s, want it not ended", got)
	}
}

// The record and the failover record go in one patch, and neither replaces
// what a later process stored.
func TestRecordLastWriter(t *testing.T) {
	ctx := context.Background()
	fg := failoverStateFG()
	c := fake.NewClientBuilder().WithScheme(failoverStateScheme(t)).WithObjects(fg).Build()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	rec := NewAnnotationFailoverStateRecorderWithClock(c, c, nn, clock.NewFakeClock(writerBase.Add(time.Hour))).(LastWriterRecorder)
	stored := func() (string, FailoverRecord) {
		t.Helper()
		var cur v1beta1.MysqlFailoverGroup
		if err := c.Get(ctx, nn, &cur); err != nil {
			t.Fatal(err)
		}
		r, err := FailoverRecordFromAnnotations(cur.Annotations)
		if err != nil {
			t.Fatal(err)
		}
		return cur.Annotations[v1beta1.LastWriterAnnotation], r
	}
	want := func(step, writer, target string) {
		t.Helper()
		if w, r := stored(); w != writer || r.LastFailoverTarget != target {
			t.Fatalf("%s: stored %q with target %q, want %q with %q", step, w, r.LastFailoverTarget, writer, target)
		}
	}
	r1, r2 := writerRecord(1, "dc1", writerBase), writerRecord(2, "dc2", writerBase.Add(time.Minute))

	if werr, rerr := rec.RecordLastWriter(ctx, r1, LastWriterWrite{Value: "w1"}); werr != nil || rerr != nil {
		t.Fatal(werr, rerr)
	}
	want("a promotion", "w1", "dc1")
	if werr, rerr := rec.RecordLastWriter(ctx, FailoverRecord{}, LastWriterWrite{Value: "w2", Accept: []string{"w1"}}); werr != nil || rerr != nil {
		t.Fatal(werr, rerr)
	}
	want("the set alone", "w2", "dc1")
	if werr, _ := rec.RecordLastWriter(ctx, FailoverRecord{}, LastWriterWrite{Value: "w3", Accept: []string{"w1"}}); !errors.Is(werr, errLastWriterForeign) {
		t.Fatalf("another process's set was replaced: %v", werr)
	}
	want("refused", "w2", "dc1")
	// The failover itself is recorded all the same.
	if werr, rerr := rec.RecordLastWriter(ctx, r2, LastWriterWrite{Value: "w3", Accept: []string{"w1"}}); !errors.Is(werr, errLastWriterForeign) || rerr != nil {
		t.Fatalf("writer %v, record %v", werr, rerr)
	}
	want("a promotion of a process whose set is stale", "w2", "dc2")
	// A set made against an older failover than the stored one stays out.
	if werr, rerr := rec.RecordLastWriter(ctx, r1, LastWriterWrite{Value: "w4", Accept: []string{"w2"}}); !errors.Is(werr, errLastWriterForeign) || rerr != nil {
		t.Fatalf("writer %v, record %v", werr, rerr)
	}
	want("an older failover", "w2", "dc2")

	// A write that serves a confirm-pod-gone request takes it off the group,
	// and is made only while the group holds it.
	request := func(v string) {
		t.Helper()
		var cur v1beta1.MysqlFailoverGroup
		if err := c.Get(ctx, nn, &cur); err != nil {
			t.Fatal(err)
		}
		cur.Annotations[v1beta1.ConfirmPodGoneAnnotation] = v
		if err := c.Update(ctx, &cur); err != nil {
			t.Fatal(err)
		}
	}
	held := func() string {
		t.Helper()
		var cur v1beta1.MysqlFailoverGroup
		if err := c.Get(ctx, nn, &cur); err != nil {
			t.Fatal(err)
		}
		return cur.Annotations[v1beta1.ConfirmPodGoneAnnotation]
	}
	request("q2")
	serve := LastWriterWrite{Value: "w5", Accept: []string{"w2"}, Request: "q1"}
	if werr, _ := rec.RecordLastWriter(ctx, FailoverRecord{}, serve); !errors.Is(werr, errConfirmPodGoneWithdrawn) {
		t.Fatalf("a replaced request was served: %v", werr)
	}
	want("a replaced request", "w2", "dc2")
	if werr, _ := rec.RecordLastWriter(ctx, FailoverRecord{}, LastWriterWrite{Request: "q1"}); !errors.Is(werr, errConfirmPodGoneWithdrawn) {
		t.Fatalf("a replaced request was served without a record: %v", werr)
	}
	if werr, _ := rec.RecordLastWriter(ctx, FailoverRecord{}, LastWriterWrite{Request: "q2"}); werr != nil || held() != "" {
		t.Fatalf("a request alone: %v, the group holds %q", werr, held())
	}
	want("a request alone", "w2", "dc2")
	request("q2")
	serve.Request = "q2"
	if werr, _ := rec.RecordLastWriter(ctx, FailoverRecord{}, serve); werr != nil || held() != "" {
		t.Fatalf("%v, request %q left", werr, held())
	}
	want("a request", "w5", "dc2")
	// Its answer was lost, and it is tried again.
	if werr, _ := rec.RecordLastWriter(ctx, FailoverRecord{}, serve); werr != nil {
		t.Fatalf("the write that landed is refused: %v", werr)
	}
	if err := rec.RecordFailoverState(ctx, FailoverRecord{}); err != nil {
		t.Fatal(err)
	}
	want("cleared", "", "")
}

// The write that only takes a request off the group landed late, after a
// conflict: that the request is gone is no sign that it was withdrawn.
func TestRecordLastWriter_RequestTakenOffByALateWrite(t *testing.T) {
	// Also when the try that got no answer is the last but one: no read
	// follows the conflict then.
	for _, unanswered := range []int{1, failoverStateConflictRetries - 1} {
		t.Run(fmt.Sprintf("try %d", unanswered), func(t *testing.T) { testLateWrite(t, unanswered) })
	}
}

func testLateWrite(t *testing.T, unanswered int) {
	ctx := context.Background()
	fg := failoverStateFG()
	fg.Annotations = map[string]string{v1beta1.ConfirmPodGoneAnnotation: "q"}
	base := fake.NewClientBuilder().WithScheme(failoverStateScheme(t)).WithObjects(fg).Build()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	patches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			conflict := apierrors.NewConflict(schema.GroupResource{}, fg.Name, errors.New("changed"))
			if patches++; patches < unanswered {
				return conflict
			} else if patches == unanswered {
				return context.DeadlineExceeded
			}
			// The one that got no answer lands now.
			if err := c.Patch(ctx, obj, patch, opts...); err != nil {
				return err
			}
			return conflict
		},
	})
	rec := NewAnnotationFailoverStateRecorderWithClock(c, c, nn, clock.NewFakeClock(writerBase)).(LastWriterRecorder)
	werr, _ := rec.RecordLastWriter(ctx, FailoverRecord{}, LastWriterWrite{Request: "q"})
	if werr == nil || lastWriterWriteRefused(werr) {
		t.Errorf("%v, want an outcome that is not known", werr)
	}
}

func TestObserveWriter(t *testing.T) {
	const site = "dc1"
	for _, tc := range []struct {
		name    string
		set     []string
		ended   []string
		observe string
		want    string
	}{
		{name: "the same pod", set: []string{"a"}, observe: "a", want: "dc1:a"},
		{name: "another pod joins", set: []string{"a"}, observe: "b", want: "dc1:a,b"},
		{name: "one that ended leaves", set: []string{"a"}, ended: []string{"a"}, observe: "b", want: "dc1:b"},
		{name: "the unknown pod is the one read", set: []string{""}, observe: "b", want: "dc1:b"},
		{name: "a pod in the set does not stand for the unknown one", set: []string{"", "b"}, observe: "b", want: "dc1:?,b"},
		{name: "a pod that cannot be named changes nothing", set: []string{"a"}, observe: "", want: "dc1:a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			tm.fence.mu.Lock()
			tm.fence.createdAt = clk.Now() // cold: no lease is bounded yet
			tm.fence.writer = lastWriter{site: site, pods: tc.set}
			for _, p := range tc.ended {
				tm.noteEndedLocked(site, p, endedTerminated, clk.Now())
			}
			tm.observeWriterLocked(site, tc.observe, FailoverRecord{}, clk.Now())
			tm.fence.mu.Unlock()
			if got := writerSet(tm); got != tc.want {
				t.Errorf("%s, want %s", got, tc.want)
			}
		})
	}
	t.Run("another site starts a new set", func(t *testing.T) {
		tm, _, _, clk := newGateTopologyManager(t)
		tm.fence.mu.Lock()
		tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a", ""}, excluded: []string{"z"}}
		tm.observeWriterLocked("dc2", "b", FailoverRecord{}, clk.Now())
		tm.fence.mu.Unlock()
		if got := writerSet(tm); got != "dc2:b" || len(tm.fence.writer.excluded) != 0 {
			t.Errorf("%s excluded %v, want dc2:b alone", got, tm.fence.writer.excluded)
		}
	})
}

// A node that shuts down, or a kubelet that evicts, stops a pod's containers
// before the API says anything of the pod: its sidecar's report is kept, and
// counts once the pod is listed terminal.
func TestLastWriter_TerminalPodEndsOnItsEarlierReport(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	pod := gatePod("dc1")
	clk.Advance(5 * time.Second)
	report := &sidecar.SidecarReport{Site: "dc1", Pod: pod, Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(),
		Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent}, Terminating: true}
	listed := func(terminal bool) []ListedPod { return []ListedPod{{Name: pod, Site: "dc1", Terminal: terminal}} }
	if a, _ := tm.AnswerActiveSiteFrom(report, AuxRequest{Accepted: true, Listed: listed(false)}); a.AckTerminated != "" {
		t.Fatal("a pod listed as running was acknowledged as ended")
	}
	if got := writerSet(tm); got != "dc1:"+pod {
		t.Fatalf("%s before the pod is terminal", got)
	}
	clk.Advance(2 * time.Second)
	tm.AnswerActiveSiteFrom(nil, AuxRequest{Listed: listed(true)})
	if got := writerSet(tm); got != "dc1:"+pod+"!" {
		t.Fatalf("%s once the pod is terminal, want it ended", got)
	}
}

// A manager that replaces another in the process has its pods, also when the
// first replacement failed to start and only the retired manager is left,
// which keeps its own for the next try.
func TestLastWriter_CarriedToTheReplacementManager(t *testing.T) {
	seed := func(t *testing.T, foreign bool) *TopologyManager {
		prev, _, _, clk := newGateTopologyManager(t)
		prev.fence.mu.Lock()
		prev.fence.writer = lastWriter{site: "dc1", pods: []string{"a", "b"}, excluded: []string{"x"}, foreign: foreign}
		prev.noteEndedLocked("dc1", "a", endedTerminated, clk.Now())
		prev.fence.mu.Unlock()
		return prev
	}
	next := func(t *testing.T, pods ...string) *TopologyManager {
		tm, _, _, _ := newGateTopologyManager(t)
		tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: writerJSON(t, "", FailoverRecord{}, []string{"b"}, "dc1", pods...)},
			"", nil, FailoverRecord{})
		return tm
	}
	t.Run("replaced", func(t *testing.T) {
		prev, tm := seed(t, false), next(t, "old")
		tm.inheritFenceGate(prev)
		if got := writerSet(tm); got != "dc1:a!,b" {
			t.Errorf("%s, want the predecessor's set", got)
		}
		if got := writerSet(prev); got != "dc1:a!,b" {
			t.Errorf("the replaced manager reads %s, not its successor's set", got)
		}
	})
	t.Run("replaced, then failed", func(t *testing.T) {
		prev := seed(t, false)
		for range 2 {
			tm := next(t, "old")
			tm.carryLastWriter(prev)
			if got := writerSet(tm); got != "dc1:a!,b" {
				t.Errorf("%s, want the retired manager's set", got)
			}
		}
	})
	t.Run("an end that was withdrawn does not come back from the store", func(t *testing.T) {
		prev, tm := seed(t, false), next(t, "a", "b!terminated")
		tm.inheritFenceGate(prev)
		if got := writerSet(tm); got != "dc1:a!,b" {
			t.Errorf("%s, want b not ended", got)
		}
	})
	t.Run("an end of a pod the predecessor did not know stands", func(t *testing.T) {
		// The candidate of an attempt whose marker it could not read.
		prev, tm := seed(t, false), next(t, "old")
		tm.fence.mu.Lock()
		tm.noteEndedLocked("dc2", "c", endedTerminated, tm.clock.Now())
		tm.fence.mu.Unlock()
		tm.inheritFenceGate(prev)
		tm.fence.mu.Lock()
		defer tm.fence.mu.Unlock()
		if !tm.stoppedLocked("dc2", "c") {
			t.Error("the end the group's record holds is gone")
		}
	})
	t.Run("another process heard the pod since", func(t *testing.T) {
		prev, tm := seed(t, true), next(t, "a")
		tm.inheritFenceGate(prev)
		if got := writerSet(tm); got != "dc1:a" {
			t.Errorf("%s, want a as the record has it, not ended", got)
		}
	})
	t.Run("another process wrote the record", func(t *testing.T) {
		prev, tm := seed(t, true), next(t, "c")
		tm.inheritFenceGate(prev)
		// What the record says stands; a joins it, b is excluded there.
		if got := writerSet(tm); got != "dc1:a!,c" {
			t.Errorf("%s, want the stored set with the predecessor's pods", got)
		}
	})
}

// A write whose outcome is unknown may have landed: the next one is accepted
// over it, and over nothing another process wrote.
func TestLastWriter_WriteOfUnknownOutcome(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}, stored: "s0"}
	first, _ := tm.beginWriterWriteLocked(FailoverRecord{})
	tm.endWriterWriteLocked(first, context.DeadlineExceeded)
	// The same again while the store is away: the same value.
	for range 3 {
		again, _ := tm.beginWriterWriteLocked(FailoverRecord{})
		tm.endWriterWriteLocked(again, context.DeadlineExceeded)
		if again.Value != first.Value || len(tm.fence.writer.attempted) != 1 {
			t.Fatalf("a retry is value %q, %d values attempted", again.Value, len(tm.fence.writer.attempted))
		}
	}
	tm.fence.writer.pods = []string{"b"}
	second, _ := tm.beginWriterWriteLocked(FailoverRecord{})
	for _, cur := range []string{"s0", first.Value} {
		if !second.accepts(cur, true) {
			t.Errorf("the second write is refused over %q", cur)
		}
	}
	if second.accepts("other", true) {
		t.Error("the second write is accepted over another process's record")
	}
	tm.endWriterWriteLocked(second, nil)
	third, _ := tm.beginWriterWriteLocked(FailoverRecord{})
	if slices.Contains(third.Accept, first.Value) || slices.Contains(third.Accept, "s0") || !third.accepts(second.Value, true) {
		t.Errorf("after the second write landed the third accepts %q", third.Accept)
	}
	tm.endWriterWriteLocked(third, errLastWriterForeign)
	if _, ok := tm.beginWriterWriteLocked(FailoverRecord{}); ok || tm.writerDirtyLocked() {
		t.Error("the set is written again after another process's record refused it")
	}
}

// A write that says a pod has ended lands, and its answer is lost. The pod is
// heard again, so the set reads as it did before that write: the store must be
// written all the same, and until then the pod is granted nothing, or a
// restart would find its end and let another pod in beside it.
func TestLastWriter_EndOfUnknownOutcomeIsWrittenOver(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	w := &tm.fence.writer
	*w = lastWriter{site: "dc1", pods: []string{"a"}}
	before, _ := tm.beginWriterWriteLocked(FailoverRecord{})
	tm.endWriterWriteLocked(before, nil)
	tm.noteEndedLocked("dc1", "a", endedTerminated, clk.Now())
	ended, _ := tm.beginWriterWriteLocked(FailoverRecord{})
	tm.endWriterWriteLocked(ended, context.DeadlineExceeded)
	if w.storedEnded("dc1", "a") {
		t.Error("an end whose write has no known outcome counts as stored")
	}
	tm.voidEndedLocked("dc1", "a", "test")
	if !w.mayBeStoredEnded("dc1", "a") || !tm.writerDirtyLocked() {
		t.Errorf("the stored end is forgotten (may be stored %v, dirty %v)", w.mayBeStoredEnded("dc1", "a"), tm.writerDirtyLocked())
	}
	over, _ := tm.beginWriterWriteLocked(FailoverRecord{})
	tm.endWriterWriteLocked(over, nil)
	if w.mayBeStoredEnded("dc1", "a") || tm.writerDirtyLocked() {
		t.Error("still in doubt after a later write landed")
	}
}

// Two managers of one process write the same set. The older one's refusal is
// not another process's doing, in whichever order the outcomes arrive.
func TestLastWriter_OwnLaterWriteIsNotForeign(t *testing.T) {
	for _, first := range []string{"the refusal", "the success"} {
		t.Run(first, func(t *testing.T) {
			tm, _, _, _ := newGateTopologyManager(t)
			tm.fence.mu.Lock()
			defer tm.fence.mu.Unlock()
			tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
			older, _ := tm.beginWriterWriteLocked(FailoverRecord{})
			tm.fence.writer.pods = []string{"b"}
			newer, _ := tm.beginWriterWriteLocked(FailoverRecord{})
			refused := &foreignLastWriterError{stored: newer.Value}
			if first == "the refusal" {
				tm.endWriterWriteLocked(older, refused)
				tm.endWriterWriteLocked(newer, nil)
			} else {
				tm.endWriterWriteLocked(newer, nil)
				tm.endWriterWriteLocked(older, refused)
			}
			if tm.fence.writer.foreign || tm.writerDirtyLocked() {
				t.Errorf("foreign %v, dirty %v", tm.fence.writer.foreign, tm.writerDirtyLocked())
			}
		})
	}
}

// The set's failover is the one it was last written with, also before a poll
// observes the promoted site: a later write of the set alone does not put an
// older one back, which a restart would discard with the pod's end.
func TestLastWriter_KeepsTheFailoverItWasWrittenWith(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.writer = lastWriter{site: "dc2", pods: []string{"a"}}
	rec := writerRecord(4, "dc2", writerBase)
	w, _ := tm.beginWriterWriteLocked(rec)
	tm.endWriterWriteLocked(w, nil)
	tm.fence.writer.pods = []string{"a", "b"}
	alone, _ := tm.beginWriterWriteLocked(FailoverRecord{})
	j, err := decodeLastWriter(alone.Value)
	if err != nil || !j.event().sameEvent(rec) || j.event().Sequence != 4 {
		t.Errorf("the set alone is written with failover %+v (%v), want %+v", j.event(), err, rec)
	}
}

// A promotion that is taken over from a retired manager is not made again: an
// end of its pod that is later than it stands, one that is older does not.
func TestLastWriter_AdoptedPromotionKeepsTheEnd(t *testing.T) {
	for name, tc := range map[string]struct {
		end  time.Duration
		want string
	}{"ended since": {time.Second, "dc2:a!"}, "ended before": {-time.Second, "dc2:a"}} {
		t.Run(name, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			at := clk.Now()
			tm.fence.mu.Lock()
			tm.fence.writer = lastWriter{site: "dc2", pods: []string{"a"}}
			tm.noteEndedLocked("dc2", "a", endedTerminated, at.Add(tc.end))
			tm.fence.mu.Unlock()
			clk.Advance(10 * time.Second)
			tm.adoptRecordedPromotion(pendingPromotionRecord{target: "dc2", targetPod: "a", at: at, event: writerRecord(4, "dc2", at)})
			if tm.fence.writer.event.Sequence != 4 {
				t.Errorf("the set is of failover %d, want the promotion's", tm.fence.writer.event.Sequence)
			}
			if got := writerSet(tm); got != tc.want {
				t.Errorf("%s, want %s", got, tc.want)
			}
		})
	}
}

// A manager whose record another process replaced grants nothing on its own
// set, not even to the pod it holds as the last writer.
func TestLastWriter_ReplacedRecordGrantsNothing(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}, foreign: true}
	v := tm.writersExcludedLocked("dc1", "a", "", "", clk.Now())
	tm.fence.mu.Unlock()
	if v.ok {
		t.Error("the rule admits a pod on a set another process replaced")
	}
	tm.failoverState = NewAnnotationFailoverStateRecorder(nil, nil, types.NamespacedName{})
	if _, err := tm.writerAhead(context.Background(), "dc1", "a", podCheckSamePod); !errors.Is(err, errLastWriterForeign) {
		t.Errorf("writerAhead = %v, want it refused", err)
	}
}

// A server that cannot be told by name is not taken for the only pod that was
// heard: it may be that pod's replacement.
func TestLastWriter_UnnamedServerIsNotTheHeardPod(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2) // dc1's pod is the primary, and heard
	refresh := podReport{site: "dc2", pod: gatePod("dc2"), state: sidecar.FenceStateReadOnly}
	refresh.ask(tm)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if v := tm.writersExcludedLocked("dc1", "", "", "", clk.Now()); v.ok {
		t.Error("an unnamed server gets the writes right after the last primary was heard")
	}
}

// A planned failover's, or a maintenance handoff's, clears went to a pod of
// the target and were not confirmed. A replacement that answers next gets no
// writes until that pod is proven stopped, by this run or by anything later;
// neither does one beside a pod the group observed as its primary since.
func TestTargetPodGate(t *testing.T) {
	ctx := context.Background()
	gate := func(tm *TopologyManager, db *mockMySQL) error {
		sess, err := db.PinSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_, err = tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, sess, nil)
		return err
	}
	setup := func(t *testing.T) (*TopologyManager, *mockMySQL) {
		tm, _, db, clk := newGateTopologyManager(t)
		pollN(tm, 2)
		clk.Advance(time.Second)
		return tm, db
	}
	answersFrom := func(db *mockMySQL, pod string) {
		db.mu.Lock()
		db.hostname = pod
		db.mu.Unlock()
	}
	ends := func(tm *TopologyManager) {
		tm.fence.mu.Lock()
		tm.noteEndedLocked("dc2", gatePod("dc2"), endedTerminated, tm.clock.Now())
		tm.fence.mu.Unlock()
	}
	t.Run("an earlier pass sent the clears", func(t *testing.T) {
		tm, db := setup(t)
		for range 2 { // the same pod may be cleared again
			if err := gate(tm, db); err != nil {
				t.Fatal(err)
			}
		}
		answersFrom(db, "mysql-dc2-1")
		if err := gate(tm, db); err == nil || !strings.Contains(err.Error(), gatePod("dc2")) {
			t.Fatalf("the replacement passes the gate: %v", err)
		}
		ends(tm)
		if err := gate(tm, db); err != nil {
			t.Fatalf("the first pod has ended: %v", err)
		}
	})
	t.Run("to a pod that could not be named", func(t *testing.T) {
		tm, db := setup(t)
		answersFrom(db, strings.Repeat("x", maxPodHostnameLen))
		if err := gate(tm, db); err != nil {
			t.Fatal(err)
		}
		for _, pod := range []string{strings.Repeat("y", maxPodHostnameLen), "mysql-dc2-1"} {
			answersFrom(db, pod)
			if err := gate(tm, db); err == nil {
				t.Fatalf("%q passes the gate beside a pod nobody can name", pod)
			}
		}
	})
	t.Run("the run ended without a record", func(t *testing.T) {
		tm, db := setup(t)
		if err := gate(tm, db); err != nil {
			t.Fatal(err)
		}
		topo := newRunnerPlannedTopology(&opsRegistry{current: tm, slot: &PlannedClaimSlot{}})
		topo.forgetRun("run-1")
		admitted := func() (reassert, failover bool) {
			// The unheard pods of dc2 are bounded: dc1's sidecar vouches.
			podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateReadOnly}.ask(tm)
			tm.fence.mu.Lock()
			defer tm.fence.mu.Unlock()
			now := tm.clock.Now()
			return tm.reassertPodCheckLocked("dc2", "mysql-dc2-1", "dc1", gatePod("dc1"), now).ok,
				tm.candidatePodCheckLocked("dc2", "mysql-dc2-1", "dc1", gatePod("dc1"), now, false).ok
		}
		podReport{site: "dc2", pod: gatePod("dc2"), state: sidecar.FenceStateFenced}.ask(tm)
		if reassert, failover := admitted(); reassert || failover {
			t.Fatalf("the replacement is admitted beside %s: re-assert %v, failover %v", gatePod("dc2"), reassert, failover)
		}
		ends(tm)
		if _, failover := admitted(); !failover {
			t.Fatal("the pod has ended, and the replacement is not admitted")
		}
	})
	t.Run("the next manager knows", func(t *testing.T) {
		tm, db := setup(t)
		if err := gate(tm, db); err != nil {
			t.Fatal(err)
		}
		next, _, _, _ := newGateTopologyManager(t)
		next.inheritFenceGate(tm)
		next.fence.mu.Lock()
		defer next.fence.mu.Unlock()
		if v := next.writersExcludedLocked("dc2", "mysql-dc2-1", "", "", tm.clock.Now()); v.ok {
			t.Fatal("the replacement is admitted")
		}
	})
	t.Run("a poll saw the target writable", func(t *testing.T) {
		tm, db := setup(t)
		tm.fence.mu.Lock()
		tm.observeWriterLocked("dc2", gatePod("dc2"), FailoverRecord{}, tm.clock.Now())
		tm.fence.mu.Unlock()
		answersFrom(db, "mysql-dc2-1")
		if err := gate(tm, db); err == nil {
			t.Fatal("the replacement passes the gate")
		}
		ends(tm)
		if err := gate(tm, db); err != nil {
			t.Fatalf("the primary's pod has ended: %v", err)
		}
	})
	t.Run("the promotion is recorded", func(t *testing.T) {
		tm, db := setup(t)
		if err := gate(tm, db); err != nil {
			t.Fatal(err)
		}
		tm.fence.mu.Lock()
		defer tm.fence.mu.Unlock()
		tm.grantWriterLocked("dc2", gatePod("dc2"), FailoverRecord{}, tm.clock.Now())
		if len(tm.fence.unrecorded) != 0 {
			t.Errorf("still noted as unrecorded: %v", tm.fence.unrecorded)
		}
	})
}

// Only a pod that stopped is recorded as excluded. One whose lease ran out may
// get writes from an older operator after a rollback, which leaves no trace in
// status when the pod was the last primary before, too: the next start adds
// it, and finds it out again.
func TestLastWriter_RecordsNoExpiredLeaseAsExcluded(t *testing.T) {
	for reason, want := range map[string]string{endedTerminated: "dc1:b", endedConfirmed: "dc1:b", endedLeaseExpired: "dc1:a,b"} {
		t.Run(reason, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			tm.fence.mu.Lock()
			tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
			tm.noteEndedLocked("dc1", "a", reason, clk.Now())
			tm.grantWriterLocked("dc1", "b", FailoverRecord{}, clk.Now())
			w, _ := tm.beginWriterWriteLocked(FailoverRecord{})
			tm.fence.mu.Unlock()
			next, _, _, _ := newGateTopologyManager(t)
			next.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: w.Value}, "",
				&v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{Site: "dc1", Pod: "a", ObservedAt: metav1.NewTime(clk.Now().Add(-time.Hour))}}, FailoverRecord{})
			if got := writerSet(next); got != want {
				t.Errorf("%s, want %s", got, want)
			}
		})
	}
}

// The failover the set was last written with never moves back: a successor that
// has not heard of the failover its retired predecessor recorded polls the
// target, and the pod's end is stored after that.
func TestLastWriter_FailoverNeverMovesBack(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	older, newer := writerRecord(3, "dc1", writerBase), writerRecord(4, "dc2", writerBase.Add(time.Minute))
	tm.fence.writer = lastWriter{site: "dc2", pods: []string{"a"}}
	w, _ := tm.beginWriterWriteLocked(newer)
	tm.endWriterWriteLocked(w, nil)
	tm.observeWriterLocked("dc2", "a", older, clk.Now())
	tm.noteEndedLocked("dc2", "a", endedTerminated, clk.Now())
	w, _ = tm.beginWriterWriteLocked(FailoverRecord{})
	if j, err := decodeLastWriter(w.Value); err != nil || j.event().Sequence != 4 {
		t.Errorf("the end is stored with failover %+v (%v), want number 4", j.event(), err)
	}
}

// A promotion moves the set with its own number already: the pod's end may be
// stored before the failover record is.
func TestLastWriter_PromotionMovesTheSetWithItsNumber(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	seq := tm.recordPromotion(context.Background(), clk.Now(), "dc2", "", "")
	if got := tm.lastRecordedPromotion.event.Sequence; seq == 0 || got != seq {
		t.Errorf("the set moved with failover %d, the record is number %d", got, seq)
	}
}

// The outcomes of two writes arrive in the wrong order: the later one stands.
func TestLastWriter_OutcomesOutOfOrder(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
	older, _ := tm.beginWriterWriteLocked(FailoverRecord{})
	tm.fence.writer.pods = []string{"b"}
	newer, _ := tm.beginWriterWriteLocked(FailoverRecord{})
	tm.endWriterWriteLocked(newer, nil)
	tm.endWriterWriteLocked(older, nil)
	if tm.fence.writer.stored != newer.Value || tm.writerDirtyLocked() {
		t.Errorf("the older write counts as the stored one (dirty %v)", tm.writerDirtyLocked())
	}
}

// A write the API server refuses is stored nowhere and not remembered, unless
// an earlier try of the same value may have landed.
func TestLastWriter_RefusedWritesAreNotKept(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	w := &tm.fence.writer
	*w = lastWriter{site: "dc1"}
	refused := apierrors.NewForbidden(schema.GroupResource{Resource: "mysqlfailovergroups"}, "g", errors.New("no"))
	for _, pod := range []string{"a", "b", "c"} {
		w.pods, w.mustStore = []string{pod}, true
		write, _ := tm.beginWriterWriteLocked(FailoverRecord{})
		tm.endWriterWriteLocked(write, refused)
	}
	if len(w.attempted) != 0 || !tm.writerDirtyLocked() {
		t.Fatalf("%d refused values kept, dirty %v", len(w.attempted), tm.writerDirtyLocked())
	}
	for _, err := range []error{context.DeadlineExceeded, refused} {
		write, _ := tm.beginWriterWriteLocked(FailoverRecord{})
		tm.endWriterWriteLocked(write, err)
		if len(w.attempted) != 1 {
			t.Fatalf("after %v: %d values kept, want the one that may be stored", err, len(w.attempted))
		}
	}
}

// The last primary's pod is unknown, and one pod of the site was heard: a
// server that cannot be named may be neither.
func TestLastWriter_UnnamedServerBesideAnUnknownPod(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	refresh := podReport{site: "dc2", pod: gatePod("dc2"), state: sidecar.FenceStateReadOnly}
	refresh.ask(tm)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.writer.pods = []string{""}
	if v := tm.writersExcludedLocked("dc1", "", "", "", clk.Now()); v.ok {
		t.Error("an unnamed server gets the writes right after a pod of its site was heard")
	}
}

// A marker's copy whose write had no known outcome may not say that the
// candidate's pod has ended: the end counts as stored only once it does.
func TestAttemptCandidateEnd_CopyOfUnknownOutcome(t *testing.T) {
	ctx := context.Background()
	_, store, _ := eatAPIStore(t)
	tm, _, _, clk := newGateTopologyManager(t)
	tm.SetAttemptStore(store, "leader")
	a := EmergencyAttempt{ID: "a1", Phase: AttemptPhasePrepared, AttemptAt: clk.Now(), Candidate: AttemptCandidate{Site: "dc2", Hostname: gatePod("dc2")}}
	for _, kind := range attemptStoreKinds {
		if err := store.WriteAttempt(ctx, kind, a); err != nil {
			t.Fatal(err)
		}
	}
	// The annotation's answer was lost.
	tr := &trackedAttempt{a: a, durable: map[AttemptStoreKind]AttemptPhase{AttemptStoreConfigMap: AttemptPhasePrepared},
		mayHold:    map[AttemptStoreKind]AttemptPhase{AttemptStoreAnnotation: AttemptPhasePrepared},
		flagStored: map[AttemptStoreKind]attemptFlags{AttemptStoreConfigMap: {candidateEnded: true}}}
	if tr.candidateEndStoredLocked() {
		t.Fatal("the end counts as stored although the annotation may not hold it")
	}
	tr.flagStored = map[AttemptStoreKind]attemptFlags{AttemptStoreConfigMap: {}}
	tm.fence.mu.Lock()
	tm.noteEndedLocked("dc2", gatePod("dc2"), endedTerminated, clk.Now())
	tm.fence.mu.Unlock()
	tm.persistAttemptFlag(ctx, tr)
	tr.writes.Wait()
	for _, kind := range attemptStoreKinds {
		got, err := store.ReadAttempts(ctx, kind)
		if err != nil || len(got) != 1 || !got[0].CandidateEnded {
			t.Errorf("%s holds %+v (%v), want the end", kind, got, err)
		}
	}
	if !tr.candidateEndStoredLocked() {
		t.Error("the end is not counted as stored")
	}
}

// While the attempts' markers cannot be read, nobody knows whether a pod that
// ended is a candidate whose end must be stored first.
func TestLastWriter_NoEndIsAcknowledgedWhileTheMarkersAreUnread(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	tm.noteEndedLocked("dc2", "b", endedTerminated, clk.Now())
	tm.fence.mu.Unlock()
	acked := func() bool {
		tm.refreshAttemptCandidatePods()
		tm.fence.mu.Lock()
		defer tm.fence.mu.Unlock()
		return tm.endAcknowledgedLocked("dc2", "b")
	}
	tm.noteAttemptsUnknown(errors.New("away"))
	if acked() {
		t.Error("the end is acknowledged while the markers are unread")
	}
	tm.mu.Lock()
	tm.attempt.restoreErr = nil
	tm.mu.Unlock()
	if !acked() {
		t.Error("the end is not acknowledged once they are read")
	}
}

// A view of the attempts' pods that was read earlier replaces no later one.
func TestRefreshAttemptCandidatePods_KeepsTheLatestView(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	tm.fence.attemptCandidatePods, tm.fence.attemptPodsSeq = map[string][]string{"dc2": {"b"}}, 5
	tm.fence.mu.Unlock()
	tm.attemptPodsReads.Store(3)
	tm.refreshAttemptCandidatePods()
	if got := tm.fence.attemptCandidatePods["dc2"]; !slices.Equal(got, []string{"b"}) {
		t.Fatalf("an older view replaced the later one: %q", got)
	}
	tm.attemptPodsReads.Store(5)
	tm.refreshAttemptCandidatePods()
	if len(tm.fence.attemptCandidatePods) != 0 {
		t.Fatal("a later view was not taken")
	}
}

// The mysqld of every pod an attempt's session ran in has stopped: no time
// bound for the session's end is left to wait for.
func TestAttemptSessionsEnded_WhenThePodsStopped(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	f := &tm.fence
	f.attemptCandidates, f.attemptCandidatePods = map[string]bool{"dc1": true}, map[string][]string{"dc1": {"a"}}
	f.attemptClearsDead, f.attemptSessionListed = map[string]time.Time{"dc1": clk.Now()}, map[string]bool{"dc1": true}
	if _, ok := tm.attemptSessionsEndedByLocked("dc1", tm.maxTimingLocked()); ok {
		t.Fatal("setup: a listed session is bounded")
	}
	tm.noteEndedLocked("dc1", "a", endedLeaseExpired, clk.Now())
	if _, ok := tm.attemptSessionsEndedByLocked("dc1", tm.maxTimingLocked()); ok {
		t.Error("a lease that ran out ends no session")
	}
	tm.noteEndedLocked("dc1", "a", endedTerminated, clk.Now())
	if end, ok := tm.attemptSessionsEndedByLocked("dc1", tm.maxTimingLocked()); !ok || !end.IsZero() {
		t.Errorf("the session's pod has stopped: end %s, bounded %v", end, ok)
	}
}

// A record another process wrote has the runner start the manager again from
// the group, and the new one can write over it.
func TestLastWriter_RunnerStartsAgainFromAnothersRecord(t *testing.T) {
	ctx := context.Background()
	r, c, fg, _ := lifecycleRunner(t)
	r.SetAPIReader(c)
	nn := FailoverGroupNamespacedName(fg)
	mustSync(t, r)
	first := registeredManager(r, nn)
	// The live runner can write status between GET and PATCH. Install
	// only the foreign annotation before making the local set dirty.
	stored := getFGByKey(t, c, nn)
	base := stored.DeepCopy()
	if stored.Annotations == nil {
		stored.Annotations = map[string]string{}
	}
	stored.Annotations[v1beta1.LastWriterAnnotation] = writerJSON(t, string(fg.UID), FailoverRecord{}, nil, "dc1", "z")
	if err := c.Patch(ctx, stored, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	first.tm.fence.mu.Lock()
	first.tm.fence.writer.site, first.tm.fence.writer.pods, first.tm.fence.writer.mustStore = "dc1", []string{"a"}, true
	first.tm.fence.mu.Unlock()
	if err := first.tm.flushLastWriter(ctx); !errors.Is(err, errLastWriterForeign) || first.tm.RehydrationRequested() == "" {
		t.Fatalf("flush = %v, rehydration %q", err, first.tm.RehydrationRequested())
	}
	mustSync(t, r)
	next := registeredManager(r, nn)
	if next == first || !managerStopped(first) || managerStopped(next) {
		t.Fatal("the manager was not started again")
	}
	if got := writerSet(next.tm); got != "dc1:a,z" {
		t.Fatalf("the new manager holds %s, want the stored pod with its predecessor's", got)
	}
	if err := next.tm.flushLastWriter(ctx); err != nil {
		t.Fatalf("the new manager cannot store the set: %v", err)
	}
}

// A handoff's clears went to a pod of dc2 whose answer was lost, and dc2 now
// answers read-only from another pod: the
// first one may be writable, so dc1 is not re-asserted, and dc2 is an old
// primary to any failover, until that pod is excluded.
func TestLastWriter_UnrecordedGrantHoldsOtherSitesBack(t *testing.T) {
	tm, site0, site1, _ := fencedPrimaryAfterOutage(t, "dc1")
	const lost = "mysql-dc2-lost"
	note := func() {
		tm.fence.mu.Lock()
		defer tm.fence.mu.Unlock()
		tm.noteWriteGrantLocked("dc2", lost, holdOwnerHandoff, tm.clock.Now())
	}
	note()
	for range 5 {
		pollN(tm, 1)
	}
	if got := tm.possibleOldPrimaries("dc1"); !slices.Contains(got, "dc2") {
		t.Errorf("old primaries %q leave out dc2, whose pod may be writable", got)
	}
	if mockWritable(site0) || mockWritable(site1) {
		t.Fatal("a site was made writable beside the pod the handoff's clears went to")
	}
	tm.fence.mu.Lock()
	tm.noteEndedLocked("dc2", lost, endedTerminated, tm.clock.Now())
	tm.fence.mu.Unlock()
	for i := 0; i < 5 && !mockWritable(site0); i++ {
		pollN(tm, 1)
	}
	if !mockWritable(site0) {
		t.Fatal("dc1 is not re-asserted although the pod has ended")
	}
	if len(tm.fence.unrecorded) != 0 {
		t.Errorf("still noted after dc1 got the writes: %+v", tm.fence.unrecorded)
	}
}

// The target of a rolled-back planned failover answers from a pod the clears
// did not go to: the source keeps its fence until the other pod is excluded.
func TestTargetGrantSettled(t *testing.T) {
	ctx := context.Background()
	tm, _, db, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	tgt := tm.getSite("dc2")
	note := func(pod string) {
		tm.fence.mu.Lock()
		defer tm.fence.mu.Unlock()
		tm.noteWriteGrantLocked("dc2", pod, holdOwnerHandoff, clk.Now())
	}
	if err := tm.targetGrantSettled(ctx, tgt); err != nil {
		t.Errorf("nothing was granted: %v", err)
	}
	note(gatePod("dc2"))
	if err := tm.targetGrantSettled(ctx, tgt); err != nil {
		t.Errorf("the pod itself answers read-only: %v", err)
	}
	note("mysql-dc2-lost")
	if err := tm.targetGrantSettled(ctx, tgt); err == nil {
		t.Error("settled although the pod the clears went to is not excluded")
	}
	// A poll saw the lost pod writable: the note is taken over by the writer
	// set, which says the same.
	tm.fence.mu.Lock()
	tm.observeWriterLocked("dc2", "mysql-dc2-lost", FailoverRecord{}, clk.Now())
	tm.fence.mu.Unlock()
	if err := tm.targetGrantSettled(ctx, tgt); err == nil {
		t.Error("settled although the pod that was seen writable is not excluded")
	}
	tm.fence.mu.Lock()
	tm.fence.writer = lastWriter{site: "dc1", pods: []string{gatePod("dc1")}}
	tm.fence.mu.Unlock()
	// Its pod could not be named: any other pod heard that may still run.
	note("")
	if err := tm.targetGrantSettled(ctx, tgt); err == nil {
		t.Error("settled beside another pod that may still run")
	}
	db.mu.Lock()
	db.readOnly = false
	db.mu.Unlock()
	if err := tm.targetGrantSettled(ctx, tgt); err == nil {
		t.Error("settled although the target answers writable")
	}
}

// The clears went to a pod that could not be named and that nobody heard: the
// pod that answers read-only now may be its replacement. No other site gets
// writes until no pod of the site can hold a lease from then.
func TestOtherGrantOutstanding_UnnamedPodNobodyHeard(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	clk.Advance(5 * time.Minute)
	replacement := gatePod("dc2")
	tm.fence.mu.Lock()
	tm.fence.pods["dc2"] = nil
	tm.noteWriteGrantLocked("dc2", "", holdOwnerHandoff, clk.Now())
	tm.fence.mu.Unlock()
	outstanding := func() error {
		podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFenced}.ask(tm)
		podReport{site: "dc2", pod: replacement, state: sidecar.FenceStateFenced}.ask(tm)
		return tm.otherGrantOutstanding("dc2", replacement)
	}
	clk.Advance(time.Second)
	if outstanding() == nil {
		t.Fatal("dc1 may get writes beside a pod whose lease still runs")
	}
	for range 60 {
		clk.Advance(2 * time.Second)
		if outstanding() == nil {
			return
		}
	}
	t.Errorf("still held back after two minutes: %v", outstanding())
}

// A poll sees the target writable before its promotion is recorded, and the
// target then stops cleanly: the record keeps that end, which was
// acknowledged.
func TestLastWriter_EndAfterThePollBeforeTheRecord(t *testing.T) {
	t.Run("named before the clears", func(t *testing.T) { testEndAfterThePoll(t, true) })
	t.Run("named by the confirmation", func(t *testing.T) { testEndAfterThePoll(t, false) })
}

func testEndAfterThePoll(t *testing.T, named bool) {
	tm, _, db, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	clk.Advance(time.Second)
	pod := gatePod("dc2")
	sess, err := db.PinSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tm.targetPodGate(context.Background(), "dc2", holdOwnerHandoff, sess, nil); err != nil {
		t.Fatal(err)
	}
	if !named {
		tm.fence.mu.Lock()
		tm.noteWriteGrantLocked("dc2", "", holdOwnerHandoff, clk.Now())
		tm.fence.mu.Unlock()
		tm.notePromotionConfirmed("dc2", mysql.IdentityProbe{Hostname: pod}, clk.Now(), clk.Now())
		tm.fence.mu.Lock()
		if g := tm.fence.unrecorded["dc2"]; g.pod != pod {
			t.Errorf("the grant is of %q after its confirmation named %q", g.pod, pod)
		}
		tm.fence.mu.Unlock()
	}
	clk.Advance(time.Second)
	tm.fence.mu.Lock()
	tm.observeWriterLocked("dc2", pod, FailoverRecord{}, clk.Now())
	tm.fence.mu.Unlock()
	clk.Advance(5 * time.Second)
	tm.fence.mu.Lock()
	tm.noteEndedLocked("dc2", pod, endedTerminated, clk.Now())
	tm.fence.mu.Unlock()
	clk.Advance(time.Second)
	tm.recordPromotion(context.Background(), clk.Now(), "dc2", "", "dc1")
	if got, want := writerSet(tm), "dc2:"+pod+"!"; got != want {
		t.Errorf("the last primary's pods are %s, want %s", got, want)
	}
}

// A check that waits for the gate while a spec edit hands it to a new manager
// reads the new one: the old gate is empty then, and would let another site in
// beside a pod that may still be writable.
func TestGateReadsFollowAHandover(t *testing.T) {
	for name, check := range map[string]func(*TopologyManager) error{
		"other pod of the target": func(tm *TopologyManager) error { return tm.otherGrantOutstanding("dc2", "b2") },
		"writable elsewhere": func(tm *TopologyManager) error {
			if out := tm.writableElsewhere("dc1"); len(out) > 0 {
				return fmt.Errorf("%q", out)
			}
			return nil
		},
		"grant of a re-assert": func(tm *TopologyManager) error {
			_, err := tm.writerAhead(context.Background(), "dc1", gatePod("dc1"), "")
			return err
		},
		"grant of a restore's repair": func(tm *TopologyManager) error {
			return tm.writerAdmits(context.Background(), "dc2", "b2")
		},
	} {
		t.Run(name, func(t *testing.T) {
			tm, _, _, _ := newGateTopologyManager(t)
			next, _, _, clk := newGateTopologyManager(t)
			next.fence.mu.Lock()
			next.fence.writer = lastWriter{site: "dc2", pods: []string{"b1"}}
			next.fence.flagsWritable = map[string]time.Time{"dc2": clk.Now()}
			next.fence.mu.Unlock()
			// takeFenceGate, held before its last step.
			tm.lastPrimarySite, tm.lastPrimaryPod = "dc2", "b2"
			tm.fence.mu.Lock()
			tm.fence.writer = lastWriter{}
			done := make(chan error, 1)
			go func() { done <- check(tm) }()
			time.Sleep(50 * time.Millisecond)
			tm.heir.Store(next)
			tm.fence.mu.Unlock()
			if err := <-done; err == nil {
				t.Error("the check answers from the gate that was handed over")
			}
		})
	}
}

// The successor is found only once the gate is there: until then its own says
// nothing of what the predecessor knew.
func TestTakeFenceGate_NothingReadsTheSuccessorEarly(t *testing.T) {
	prev, _, _, _ := newGateTopologyManager(t)
	next, _, _, _ := newGateTopologyManager(t)
	prev.fence.writer = lastWriter{site: "dc2", pods: []string{"b1"}}
	next.fence.mu.Lock()
	done := make(chan struct{})
	go func() { next.takeFenceGate(prev); close(done) }()
	time.Sleep(50 * time.Millisecond)
	if prev.fenceHolder() != prev {
		t.Error("the successor is named before it has the gate")
	}
	next.fence.mu.Unlock()
	<-done
	if err := prev.otherGrantOutstanding("dc2", "b2"); err == nil {
		t.Error("the predecessor's writer set did not go over")
	}
}

// A handoff's target stops cleanly between the clears and the promotion's
// record. Its end is not acknowledged before the record holds it, and the
// record does hold it, polls in between included.
func TestLastWriter_EndBetweenTheClearsAndTheRecord(t *testing.T) {
	tm, _, db, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	clk.Advance(time.Second)
	sess, err := db.PinSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tm.targetPodGate(context.Background(), "dc2", holdOwnerHandoff, sess, nil); err != nil {
		t.Fatal(err)
	}
	clk.Advance(5 * time.Second)
	tm.fence.mu.Lock()
	tm.noteEndedLocked("dc2", gatePod("dc2"), endedTerminated, clk.Now())
	acked := tm.endAcknowledgedLocked("dc2", gatePod("dc2"))
	tm.expireWritersLocked(clk.Now())
	acked = acked || tm.endAcknowledgedLocked("dc2", gatePod("dc2"))
	tm.fence.mu.Unlock()
	if acked {
		t.Error("the end is acknowledged although nothing durable holds it")
	}
	clk.Advance(time.Second)
	tm.recordPromotion(context.Background(), clk.Now(), "dc2", "", "dc1")
	if got, want := writerSet(tm), "dc2:"+gatePod("dc2")+"!"; got != want {
		t.Errorf("the last primary's pods are %s, want %s", got, want)
	}
}

// Restore the earlier note only when neither statement was dispatched.
func TestTargetPodGate_WithdrawnOnlyBeforeDispatch(t *testing.T) {
	refused := errors.New("the pass lost its claim")
	for name, tc := range map[string]struct {
		clearErr error
		refuseAt int // the statement before which the guard refuses
	}{
		"refused before either clear":                {refuseAt: 1},
		"the super_read_only clear failed":           {clearErr: errors.New("connection lost")},
		"refused before the read_only clear is sent": {refuseAt: 2},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			tm, _, db, clk := newGateTopologyManager(t)
			pollN(tm, 2)
			tm.fence.mu.Lock()
			tm.noteWriteGrantLocked("dc2", gatePod("dc2"), holdOwnerHandoff, clk.Now())
			tm.fence.mu.Unlock()
			before := tm.fence.unrecorded["dc2"]
			clk.Advance(time.Second)
			db.mu.Lock()
			db.superReadOnlyErr = tc.clearErr
			db.mu.Unlock()
			sess, err := db.PinSession(ctx)
			if err != nil {
				t.Fatal(err)
			}
			statements := 0
			if _, _, err := tm.failover.promoteVerifiedFrom(ctx, sess, nil, "dc2", nil, PromotionStageReplicaReset, promoteHooks{
				granting: func(ctx context.Context, s mysql.Session, recheck func(context.Context) error) (*grantDispatch, error) {
					return tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, s, recheck)
				},
				guard: func() error {
					if statements++; statements == tc.refuseAt {
						return refused
					}
					return nil
				},
			}); err == nil {
				t.Fatal("setup: the promotion did not fail")
			}
			got, want := tm.fence.unrecorded["dc2"], before
			if tc.refuseAt != 1 {
				want.at = clk.Now()
				// A new dispatch cannot acknowledge the earlier grant,
				// even if this attempt's first statement succeeded.
				if got.sender == nil || got.sender == before.sender || !got.sender.acknowledgedAt.IsZero() {
					t.Fatalf("expected a fresh, unacknowledged sender, got %+v", got.sender)
				}
				want.sender = got.sender
			}
			if got != want {
				t.Errorf("the note is %+v, want %+v", got, want)
			}
		})
	}
}

// A manager that carries the set over from one that still runs reads its
// contacts while that one writes them (the race detector's test).
func TestCarryLastWriter_SharesNoContact(t *testing.T) {
	prev, _, _, clk := newGateTopologyManager(t)
	pollN(prev, 2)
	prev.fence.mu.Lock()
	prev.fence.writer = lastWriter{site: "dc1", pods: []string{gatePod("dc1")}}
	contact := &podContact{}
	prev.fence.pods["dc1"][gatePod("dc1")] = contact
	prev.fence.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			prev.fence.mu.Lock()
			contact.grantedAt = clk.Now()
			prev.fence.mu.Unlock()
		}
	}()
	for range 200 {
		next, _, _, _ := newGateTopologyManager(t)
		next.fence.mu.Lock()
		next.noteEndedLocked("dc1", gatePod("dc1"), endedTerminated, clk.Now())
		next.fence.mu.Unlock()
		next.carryLastWriter(prev)
	}
	<-done
}

// A manager that restored a fence failure of a pod from status, and could not
// read the attempts' markers, never saw the pod run: its successor, which
// reads that the pod has ended, keeps that.
func TestLastWriter_FenceFailureInStatusIsNoSignOfLife(t *testing.T) {
	prev, _, _, clk := newGateTopologyManager(t)
	next, _, _, _ := newGateTopologyManager(t)
	st := &v1beta1.FenceGateStatus{UnresolvedFenceFailures: []v1beta1.PodFenceFailure{
		{Site: "dc2", Pod: "b", ReportedAt: metav1.NewTime(clk.Now())}}}
	prev.restoreFenceGateStatus(st)
	prev.fence.mu.Lock()
	prev.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
	prev.fence.mu.Unlock()
	next.fence.mu.Lock()
	next.noteEndedLocked("dc2", "b", endedTerminated, clk.Now())
	next.fence.mu.Unlock()
	next.inheritFenceGate(prev)
	next.fence.mu.Lock()
	defer next.fence.mu.Unlock()
	if !next.stoppedLocked("dc2", "b") {
		t.Error("the stored end is gone")
	}
}

// The stored record may leave the primary's pod out (a write that let another
// pod in, whose answer was lost): the pod is not named active, so it renews no
// lease and clears no fence, until the record holds it again.
func TestActiveSite_PodTheRecordMayLeaveOutIsNotNamed(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	named := func() string {
		clk.Advance(time.Second)
		return podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateWritable}.ask(tm).ActivePod
	}
	if got := named(); got != gatePod("dc1") {
		t.Fatalf("setup: the answer names %q", got)
	}
	tm.fence.mu.Lock()
	j := tm.writerContentLocked(tm.fence.writer.event)
	j.Pods = []lastWriterPodJSON{{Pod: "mysql-dc1-1"}}
	b, err := json.Marshal(j)
	if err != nil {
		t.Fatal(err)
	}
	tm.fence.writer.attempted = []writerAttempt{{value: string(b), unknown: true}}
	tm.fence.mu.Unlock()
	if got := named(); got != "" {
		t.Errorf("the answer names %q", got)
	}
}

// The prepared marker's write to one store has not answered, and the other
// store took it. It may land last, without the flag that the candidate's pod
// has ended, so the end does not count as stored, and no other write is sent
// beside it.
func TestAttemptCandidateEnd_WriteInFlight(t *testing.T) {
	ctx := context.Background()
	_, store, _ := eatAPIStore(t)
	tm, _, _, clk := newGateTopologyManager(t)
	tm.SetAttemptStore(store, "leader")
	a := EmergencyAttempt{ID: "a1", Phase: AttemptPhasePrepared, AttemptAt: clk.Now(), Candidate: AttemptCandidate{Site: "dc2", Hostname: gatePod("dc2")}}
	if err := store.WriteAttempt(ctx, AttemptStoreConfigMap, a); err != nil {
		t.Fatal(err)
	}
	tr := &trackedAttempt{a: a, durable: map[AttemptStoreKind]AttemptPhase{AttemptStoreConfigMap: AttemptPhasePrepared},
		flagStored: map[AttemptStoreKind]attemptFlags{AttemptStoreConfigMap: {}}}
	tr.beginPreparedWrite(AttemptStoreAnnotation, AttemptPhasePrepared)
	tm.fence.mu.Lock()
	tm.noteEndedLocked("dc2", gatePod("dc2"), endedTerminated, clk.Now())
	tm.fence.mu.Unlock()
	flush := func() bool {
		tm.persistAttemptFlag(ctx, tr)
		tr.writes.Wait()
		tr.mu.Lock()
		defer tr.mu.Unlock()
		return tr.candidateEndStoredLocked()
	}
	if flush() {
		t.Fatal("the end counts as stored while a copy without it may land")
	}
	// It lands.
	if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, a); err != nil {
		t.Fatal(err)
	}
	tm.noteAttemptDurable(tr, AttemptStoreAnnotation, a)
	tr.endPreparedWrite(AttemptStoreAnnotation, AttemptPhasePrepared)
	if !flush() {
		t.Fatal("the end is not stored once every write has answered")
	}
	// A later write of the flags fails with an outcome that is not known: what
	// that store holds is not known, so it is written again.
	tm.noteAttemptWriteUnknown(tr, AttemptStoreAnnotation, AttemptPhasePrepared, errors.New("timeout"))
	tr.mu.Lock()
	stored := tr.candidateEndStoredLocked()
	tr.mu.Unlock()
	if stored {
		t.Error("the end counts as stored after a write whose outcome is not known")
	}
	if !flush() {
		t.Error("the flags were not written again")
	}
}

// Once a retired write or a removal of the marker has started, its flags are
// not written any more: the write could put the marker back.
func TestAttemptCandidateEnd_NoWriteBesideARetiredOne(t *testing.T) {
	_, store, _ := eatAPIStore(t)
	tm, _, _, clk := newGateTopologyManager(t)
	tm.SetAttemptStore(store, "leader")
	tm.fence.mu.Lock()
	tm.noteEndedLocked("dc2", "b", endedTerminated, clk.Now())
	tm.fence.mu.Unlock()
	a := EmergencyAttempt{ID: "a1", Phase: AttemptPhasePrepared, AttemptAt: clk.Now(), Candidate: AttemptCandidate{Site: "dc2", Hostname: "b"}}
	for name, tr := range map[string]*trackedAttempt{
		"retiring": {a: a, retireW: &attemptWrite{done: make(chan struct{})}},
		"deleting": {a: a, deleting: true},
	} {
		tr.durable = map[AttemptStoreKind]AttemptPhase{AttemptStoreAnnotation: AttemptPhasePrepared}
		tm.persistAttemptFlag(context.Background(), tr)
		tr.writes.Wait()
		if got, err := store.ReadAttempts(context.Background(), AttemptStoreAnnotation); err != nil || len(got) != 0 {
			t.Errorf("%s: the store holds %+v (%v)", name, got, err)
		}
	}
}
