package controller

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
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
	if err := rec.RecordFailoverState(ctx, FailoverRecord{}); err != nil {
		t.Fatal(err)
	}
	want("cleared", "", "")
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
			tm.adoptRecordedPromotion(pendingPromotionRecord{target: "dc2", targetPod: "a", at: at})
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

// A planned failover's clears went to a pod of the target and were not
// confirmed. A replacement that answers the next pass gets none until that
// pod is proven stopped; neither does one beside a pod the group observed as
// its primary since.
func TestPlannedTargetPodGate(t *testing.T) {
	ref := PlannedRunRef{RunID: "run-1", Source: "dc1", Target: "dc2"}
	ctx := context.Background()
	gate := func(tm *TopologyManager, db *mockMySQL, topo *runnerPlannedTopology) error {
		sess, err := db.PinSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return tm.plannedTargetPodGate(ctx, topo, ref, sess)
	}
	setup := func(t *testing.T) (*TopologyManager, *mockMySQL, *runnerPlannedTopology) {
		tm, _, db, clk := newGateTopologyManager(t)
		pollN(tm, 2)
		clk.Advance(time.Second)
		return tm, db, newRunnerPlannedTopology(&opsRegistry{current: tm, slot: &PlannedClaimSlot{}})
	}
	replace := func(db *mockMySQL) {
		db.mu.Lock()
		db.hostname = "mysql-dc2-1"
		db.mu.Unlock()
	}
	ends := func(tm *TopologyManager) {
		tm.fence.mu.Lock()
		tm.noteEndedLocked("dc2", gatePod("dc2"), endedTerminated, tm.clock.Now())
		tm.fence.mu.Unlock()
	}
	t.Run("an earlier pass sent the clears", func(t *testing.T) {
		tm, db, topo := setup(t)
		for range 2 { // the same pod may be cleared again
			if err := gate(tm, db, topo); err != nil {
				t.Fatal(err)
			}
		}
		replace(db)
		if err := gate(tm, db, topo); err == nil || !strings.Contains(err.Error(), gatePod("dc2")) {
			t.Fatalf("the replacement passes the gate: %v", err)
		}
		ends(tm)
		if err := gate(tm, db, topo); err != nil {
			t.Fatalf("the first pod has ended: %v", err)
		}
	})
	t.Run("a poll saw the target writable", func(t *testing.T) {
		tm, db, topo := setup(t)
		tm.fence.mu.Lock()
		tm.observeWriterLocked("dc2", gatePod("dc2"), FailoverRecord{}, tm.clock.Now())
		tm.fence.mu.Unlock()
		replace(db)
		if err := gate(tm, db, topo); err == nil {
			t.Fatal("the replacement passes the gate")
		}
		ends(tm)
		if err := gate(tm, db, topo); err != nil {
			t.Fatalf("the primary's pod has ended: %v", err)
		}
	})
}

// A record another process wrote has the runner start the manager again from
// the group, and the new one can write over it.
func TestLastWriter_RunnerStartsAgainFromAnothersRecord(t *testing.T) {
	ctx := context.Background()
	r, c, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	mustSync(t, r)
	first := registeredManager(r, nn)
	first.tm.fence.mu.Lock()
	first.tm.fence.writer.site, first.tm.fence.writer.pods, first.tm.fence.writer.mustStore = "dc1", []string{"a"}, true
	first.tm.fence.mu.Unlock()
	stored := getFGByKey(t, c, nn)
	if stored.Annotations == nil {
		stored.Annotations = map[string]string{}
	}
	stored.Annotations[v1beta1.LastWriterAnnotation] = writerJSON(t, string(fg.UID), FailoverRecord{}, nil, "dc1", "z")
	if err := c.Update(ctx, stored); err != nil {
		t.Fatal(err)
	}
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
