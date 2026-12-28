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
	j := lastWriterJSON{V: lastWriterVersion, GroupUID: uid, Generation: 7, Writer: "w", Site: site, Excluded: excluded}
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
	if slices.Contains(third.Accept, first.Value) || !third.accepts(second.Value, true) {
		t.Errorf("after the second write landed the third accepts %q", third.Accept)
	}
	tm.endWriterWriteLocked(third, errLastWriterForeign)
	if _, ok := tm.beginWriterWriteLocked(FailoverRecord{}); ok || tm.writerDirtyLocked() {
		t.Error("the set is written again after another process's record refused it")
	}
}
