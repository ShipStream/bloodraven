package controller

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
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
// the bootstrap of a manager an earlier restart retired.
func TestRunnerStopAllJoinsManagerWork(t *testing.T) {
	r := NewTopologyManagerRunner(nil, nil, nil, record.NewFakeRecorder(16), testLogger())
	nn := types.NamespacedName{Namespace: "ns", Name: "fg"}

	live, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	runDone := make(chan struct{})
	live.updateWorkers.Add(1) // an ordered update in flight when the stop came
	r.managers[nn] = &managedTopology{tm: live, done: runDone, cancel: func() { close(runDone) }}

	retired, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	retiredDone := make(chan struct{})
	close(retiredDone)
	retired.detachedWork.Add(1) // its bootstrap outlived the restart
	r.retiring = map[types.NamespacedName][]*managedTopology{nn: {{tm: retired, done: retiredDone}}}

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
	r.retiring = map[types.NamespacedName][]*managedTopology{nn: {{tm: tm, done: done}}}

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
