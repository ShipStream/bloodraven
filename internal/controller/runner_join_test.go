package controller

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// The leader Lease is released on a stop only after the runner's Start has
// returned (issue #352), so Start must not return while a goroutine its
// managers started can still write.

func requireBlocked(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
		t.Fatalf("%s returned while work it started was still running", what)
	case <-time.After(200 * time.Millisecond):
	}
}

func requireReturns(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return once the work ended", what)
	}
}

// TestRunnerStopAllJoinsManagerWork: stopAll returns only once the running
// manager's Run and its ordered-update worker have returned, and so has
// the bootstrap of a manager an earlier restart retired, although that
// manager already left retiring (its admission-relevant work had ended).
func TestRunnerStopAllJoinsManagerWork(t *testing.T) {
	r := NewTopologyManagerRunner(nil, nil, nil, record.NewFakeRecorder(16), testLogger())
	nn := types.NamespacedName{Namespace: "ns", Name: "fg"}

	retired, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	retiredDone := make(chan struct{})
	retired.detachedWork.Add(1) // its bootstrap outlives the restart
	old := &managedTopology{tm: retired, done: retiredDone, cancel: func() { close(retiredDone) }}
	r.managers[nn] = old
	r.mu.Lock()
	r.retireManagerLocked(nn, old)
	r.mu.Unlock()
	stopManagedTopology(old)
	waitFor(t, "the retired manager to leave retiring", func() bool {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return len(r.retiring[nn]) == 0
	})

	live, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	runDone := make(chan struct{})
	live.updateWorkers.Add(1) // an ordered update in flight when the stop came
	r.mu.Lock()
	r.managers[nn] = &managedTopology{tm: live, done: runDone, cancel: func() { close(runDone) }}
	r.mu.Unlock()

	stopped := make(chan struct{})
	go func() {
		r.stopAll()
		close(stopped)
	}()
	requireBlocked(t, stopped, "stopAll")
	live.updateWorkers.Done()
	requireBlocked(t, stopped, "stopAll")
	retired.detachedWork.Done()
	requireReturns(t, stopped, "stopAll")
	waitFor(t, "the joined managers to leave unjoined", func() bool {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return len(r.unjoined) == 0
	})
}

// TestRunnerStartReturnsAfterJoin: Start, cancelled, returns only after the
// join.
func TestRunnerStartReturnsAfterJoin(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(testScheme()).Build()
	r := NewTopologyManagerRunner(c, nil, nil, record.NewFakeRecorder(16), testLogger())
	nn := types.NamespacedName{Namespace: "ns", Name: "fg"}
	tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	done := make(chan struct{})
	close(done)
	tm.cloneHoldSweeps.Add(1)
	mt := &managedTopology{tm: tm, done: done}
	r.mu.Lock()
	r.retireManagerLocked(nn, mt)
	r.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan struct{})
	go func() {
		_ = r.Start(ctx)
		close(returned)
	}()
	cancel()
	requireBlocked(t, returned, "Start")
	tm.cloneHoldSweeps.Done()
	requireReturns(t, returned, "Start")
	if r.IsLeader() {
		t.Fatal("a stopped runner still admits deployment API writes")
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestJoinWorkWaitsForBootstrap: a bootstrap's goroutine (here held in
// CLONE INSTANCE) is part of the manager's work.
func TestJoinWorkWaitsForBootstrap(t *testing.T) {
	f := newLossFixture(t, lossPrimaryGTID, lossReturnGTID, true)
	gate := make(chan struct{})
	f.site.lmu.Lock()
	f.site.cloneGate = gate
	f.site.lmu.Unlock()
	for i := 0; i < 10; i++ {
		f.tm.Poll(context.Background())
		if _, _, clones, _ := f.site.counts(); clones > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, _, clones, _ := f.site.counts(); clones == 0 {
		close(gate)
		t.Fatal("no bootstrap started")
	}

	joined := make(chan struct{})
	go func() {
		f.tm.joinWork()
		close(joined)
	}()
	requireBlocked(t, joined, "joinWork")
	close(gate)
	requireReturns(t, joined, "joinWork")
	f.tm.mu.RLock()
	phase := f.tm.bootstrapPhase
	f.tm.mu.RUnlock()
	if !bootstrapIdlePhase(phase) {
		t.Fatalf("joinWork returned with the bootstrap in phase %s", phase)
	}
}

// blockingReader holds every Get until gate is closed.
type blockingReader struct {
	client.Reader
	entered chan struct{}
	once    sync.Once
	gate    chan struct{}
}

func (b *blockingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	b.once.Do(func() { close(b.entered) })
	<-b.gate
	return errors.New("group not found")
}

// TestDragonflyJoinWaitsForRun: Join returns only once Run, here held in
// its Tick's read of the group, has returned; a Join before Run starts
// returns at once, and Run then does nothing.
func TestDragonflyJoinWaitsForRun(t *testing.T) {
	nn := types.NamespacedName{Namespace: "ns", Name: "fg"}
	m := NewDragonflyManager(nil, nil, testLogger(), nn, time.Hour)
	reader := &blockingReader{entered: make(chan struct{}), gate: make(chan struct{})}
	m.SetAuthorityReader(reader)
	runDone := make(chan struct{})
	go func() {
		m.Run(context.Background())
		close(runDone)
	}()
	<-reader.entered
	joined := make(chan struct{})
	go func() {
		m.Join()
		close(joined)
	}()
	requireBlocked(t, joined, "Join")
	close(reader.gate)
	requireReturns(t, joined, "Join")
	requireReturns(t, runDone, "Run")

	early := NewDragonflyManager(nil, nil, testLogger(), nn, time.Hour)
	never := &blockingReader{entered: make(chan struct{}), gate: make(chan struct{})}
	early.SetAuthorityReader(never)
	early.Join()
	early.Run(context.Background())
	select {
	case <-never.entered:
		t.Fatal("Run after Join ticked")
	default:
	}
}

// TestStaleRecloneAnnotationIsNotQueued: right after a leader handover the
// cached group can still carry the reclone annotation the previous leader
// removed when its clone finished. A request not queued yet is confirmed
// with an uncached read, so a stale copy clones nothing.
func TestStaleRecloneAnnotationIsNotQueued(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	cached := fg.DeepCopy()
	cached.Annotations = map[string]string{v1beta1.RecloneAnnotation: "dc2:confirm=" + fg.Name + ":uid=" + string(fg.UID)}

	for _, tc := range []struct {
		name   string
		stored *v1beta1.MysqlFailoverGroup
		queued bool
	}{
		{"the annotation is gone", fg.DeepCopy(), false},
		{"the annotation is current", cached.DeepCopy(), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			apiReader := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(tc.stored).Build()
			rec := record.NewFakeRecorder(16)
			r := NewTopologyManagerRunner(apiReader, nil, nil, rec, testLogger())
			r.SetAPIReader(apiReader)
			tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
			r.handleRecloneAnnotation(ctx, cached.DeepCopy(), nn, tm)
			tm.mu.RLock()
			pending := tm.reclonePendingSite
			tm.mu.RUnlock()
			if got := pending == "dc2"; got != tc.queued {
				t.Fatalf("queued = %v (pending %q), want %v", got, pending, tc.queued)
			}
			if !tc.queued && len(rec.Events) != 0 {
				t.Fatalf("a stale annotation produced an Event: %s", <-rec.Events)
			}
		})
	}
}

// goroutineDump is every goroutine's stack and the goroutine that created
// it, by ID.
type goroutineDump map[string]struct{ stack, parent string }

func dumpGoroutines() goroutineDump {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	out := goroutineDump{}
	for _, g := range strings.Split(string(buf), "\n\n") {
		id, _, _ := strings.Cut(strings.TrimPrefix(g, "goroutine "), " ")
		parent := ""
		if i := strings.LastIndex(g, " in goroutine "); i >= 0 {
			parent, _, _ = strings.Cut(g[i+len(" in goroutine "):], "\n")
		}
		out[id] = struct{ stack, parent string }{g, parent}
	}
	return out
}

// newControllerGoroutines returns the stacks of the goroutines running code
// of this package that are not in before and do not descend from one that
// is (work another test left behind keeps starting goroutines of its own).
func newControllerGoroutines(before goroutineDump) []string {
	now := dumpGoroutines()
	old := map[string]bool{}
	for id := range before {
		old[id] = true
	}
	for changed := true; changed; {
		changed = false
		for id, g := range now {
			if !old[id] && old[g.parent] {
				old[id], changed = true, true
			}
		}
	}
	var out []string
	for id, g := range now {
		if !old[id] && strings.Contains(g.stack, "/internal/controller.") {
			out = append(out, g.stack)
		}
	}
	return out
}

// TestRunnerStopLeavesNoManagerGoroutines is the structural guard for the
// leader Lease release (issue #352): the runner drives real topology
// managers (MySQL checkers that dial nothing reachable, the PITR archiver,
// the Dragonfly manager, deployment lease housekeeping), and once its Start
// has returned no goroutine of this package that it started may be left.
// A goroutine a manager starts and nothing joins fails it.
func TestRunnerStopLeavesNoManagerGoroutines(t *testing.T) {
	fg := newTestFG()
	fg.Spec.Dragonfly = &v1beta1.DragonflySpec{Enabled: true, Image: "docker.dragonflydb.io/dragonflydb/dragonfly:v1.38.0"}
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg, newTestSecret()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).Build()
	r := NewTopologyManagerRunner(c, nil, platform.NewHub(testLogger()), record.NewFakeRecorder(1024), testLogger())
	r.SetAPIReader(c)
	r.SetDeploymentLeases(NewDeploymentLeaseManager(c, c, nil))

	before := dumpGoroutines()

	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan struct{})
	go func() {
		_ = r.Start(ctx)
		close(returned)
	}()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	waitFor(t, "the topology manager to start", func() bool {
		r.mu.RLock()
		defer r.mu.RUnlock()
		mt := r.managers[nn]
		return mt != nil && mt.dragonfly != nil
	})
	time.Sleep(500 * time.Millisecond) // a poll, an archiver round and a Dragonfly tick
	cancel()
	select {
	case <-returned:
	case <-time.After(60 * time.Second):
		t.Fatal("Start did not return")
	}

	// The runner's own retire bookkeeping finishes right after the join.
	var left []string
	deadline := time.Now().Add(5 * time.Second)
	for {
		left = newControllerGoroutines(before)
		if len(left) == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, g := range left {
		t.Errorf("goroutine left running after Start returned:\n%s", g)
	}
}

type closeRecorder struct {
	*mockMySQL
	closed atomic.Bool
}

func (c *closeRecorder) Close() error {
	c.closed.Store(true)
	return nil
}

// TestSiteConnectionsOutliveRunUntilItsWorkEnds: an ordered update still
// running after Run returned (its rollback, say) keeps the site
// connections open; they close once it has returned (#367).
func TestSiteConnectionsOutliveRunUntilItsWorkEnds(t *testing.T) {
	tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	conn := &closeRecorder{mockMySQL: &mockMySQL{}}
	done := make(chan struct{})
	tm.updateWorkers.Add(1)
	closed := make(chan struct{})
	go func() {
		closeSiteConnectionsAfterWork(done, tm, []mysql.Checker{conn})
		close(closed)
	}()
	close(done)
	requireBlocked(t, closed, "closeSiteConnectionsAfterWork")
	if conn.closed.Load() {
		t.Fatal("connections closed under a running ordered update")
	}
	tm.updateWorkers.Done()
	requireReturns(t, closed, "closeSiteConnectionsAfterWork")
	if !conn.closed.Load() {
		t.Fatal("connections not closed")
	}
}
