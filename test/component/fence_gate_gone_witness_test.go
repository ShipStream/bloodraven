package component

import (
	"context"
	"sync"
	"testing"
	"time"
)

// V9: a witness site vouches only when every pod of it the operator heard
// since the member's window began vouches from its own reports. A pod of
// the witness site that disappeared without a termination report (its
// sidecar was cut off when it was deleted) kept its site from ever
// vouching: the window's start is fixed at the member's addition, so the
// pod never aged out, and the failover needed a human. The operator now
// looks such a pod up: one the API no longer has is gone (the kubelet
// confirmed its containers stopped before the object went), and no longer
// keeps its site from vouching.

// replaceWitnessPodSilently replaces dc2's pod: the old one stops without a
// termination report, the new one runs for 10s; it returns the new run's
// start.
func replaceWitnessPodSilently(t *testing.T, g *sidecarGate) time.Time {
	t.Helper()
	g.dc2 = g.newPodProcess(t, "dc2", "mysql-lion-dc2-b", true)
	g.dc2MySQL.mu.Lock()
	g.dc2MySQL.hostname = "mysql-lion-dc2-b"
	g.dc2MySQL.mu.Unlock()
	runStart := g.clock.Now()
	for i := 0; i < 2; i++ {
		g.checkAll()
		g.clock.Advance(5 * time.Second)
	}
	return runStart
}

// podLookup is the operator's pod lookup: the pods in gone are NotFound.
type podLookup struct {
	mu    sync.Mutex
	gone  map[string]bool
	calls map[string]int
}

func (l *podLookup) lookup(_ context.Context, pod string) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls[pod]++
	return l.gone[pod], nil
}

// partitionPrimary cuts dc1's pod off: its sidecar reaches nothing and the
// operator's probes of its MySQL fail; nothing reports its fence. It then
// runs the operator and dc2's sidecar for up to d and returns how long the
// failover took (0 when dc2 was not granted).
func partitionPrimary(g *sidecarGate, d time.Duration) time.Duration {
	g.dc1MySQL.setError(errDown)
	start := g.clock.Now()
	for i := 0; time.Duration(i)*time.Second < d && !g.dc2Granted(); i++ {
		ctx := context.Background()
		if i%5 == 4 {
			g.dc2.fm.Check(ctx)
		}
		g.dc2.fm.OperatorWatchCheck(ctx)
		g.dc2.fm.WatchdogCheck(ctx)
		g.tm.ServeFenceWakeForSim(ctx)
		g.clock.Advance(time.Second)
		if i%2 == 1 {
			g.tm.Poll(ctx)
		}
	}
	if !g.dc2Granted() {
		return 0
	}
	return g.clock.Now().Sub(start)
}

// The old dc2 pod is gone from the API: dc2 vouches from its new pod, and
// the partitioned primary is proven fenced by its lease bound.
func TestFenceGateSidecars_PeerPodReplacedWithoutTerminationReport(t *testing.T) {
	g := newSidecarGate(t)
	lookups := &podLookup{gone: map[string]bool{"mysql-lion-dc2-a": true}, calls: map[string]int{}}
	g.tm.SetPodGoneLookup(lookups.lookup)
	replaceWitnessPodSilently(t, g)
	took := partitionPrimary(g, 2*time.Minute)
	if took == 0 {
		t.Fatal("dc2 never granted: the vanished witness pod keeps dc2 from vouching")
	}
	if took < gateTiming.LeaseTimeout {
		t.Errorf("dc2 granted %s after the partition, before dc1's lease could have run out", took)
	}
	lookups.mu.Lock()
	n := lookups.calls["mysql-lion-dc2-a"]
	lookups.mu.Unlock()
	if n == 0 {
		t.Fatal("the vanished witness pod was never looked up")
	}
}

// Control: a witness pod that went silent but still exists (its node is
// partitioned: it may still tell dc1's pod the operator is down) keeps its
// site from vouching, and the failover keeps waiting.
func TestFenceGateSidecars_SilentPeerPodStillExistingKeepsWaiting(t *testing.T) {
	g := newSidecarGate(t)
	lookups := &podLookup{gone: map[string]bool{}, calls: map[string]int{}}
	g.tm.SetPodGoneLookup(lookups.lookup)
	replaceWitnessPodSilently(t, g)
	if took := partitionPrimary(g, 2*time.Minute); took != 0 {
		t.Fatalf("dc2 granted %s after the partition while a silent witness pod that still exists may vouch the old primary's lease", took)
	}
	lookups.mu.Lock()
	n := lookups.calls["mysql-lion-dc2-a"]
	lookups.mu.Unlock()
	if n == 0 {
		t.Fatal("the silent witness pod was never looked up")
	}
	if n > 60 {
		t.Errorf("the silent witness pod was looked up %d times in 60 polls, want at most once per poll", n)
	}
}
