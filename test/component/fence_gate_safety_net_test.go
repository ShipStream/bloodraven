package component

import (
	"context"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// ClearSuperReadOnly is the deferred safety net's clear
// (sidecar.SuperReadOnlyClearer).
func (m *fakeMySQLD) ClearSuperReadOnly(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.state(); err != nil {
		return err
	}
	m.readOnly, m.superReadOnly = false, false
	return nil
}

// Fixed review 2, finding 2, end to end: a sidecar whose monitor has its
// deferred safety net armed (re-armed after a MySQL outage) says so in its
// /active-site request; the operator's handler records the answer that lets
// that safety net clear the fence with the sidecar's bound on the clear, as
// it records a startup request's. A grant that rests on the operator's own
// fence of the site (a handoff, a planned run) waits that clear out.
func TestFenceGateSidecars_DeferredSafetyNetAnswerIsRecorded(t *testing.T) {
	g := newSidecarGate(t)
	// The sidecars' first requests (fence state not yet observed) were
	// recorded as startup requests; their bound has passed.
	g.clock.Advance(time.Minute)
	if settled := g.tm.SourceClearsSettledAtForSim("dc1"); settled.After(g.clock.Now()) {
		t.Fatalf("setup: a clear of dc1's fence may still land until %s", settled)
	}
	// dc1's MySQL came back from an outage with super_read_only=ON, and its
	// monitor re-armed the safety net.
	g.dc1.db.mu.Lock()
	g.dc1.db.readOnly, g.dc1.db.superReadOnly = true, true
	g.dc1.db.mu.Unlock()
	g.dc1.fm.WithSafetyNet(g.dc1.db).ArmSafetyNet()
	answeredAt := g.clock.Now()
	g.dc1.fm.Check(context.Background())

	g.dc1.db.mu.Lock()
	cleared := !g.dc1.db.superReadOnly
	g.dc1.db.mu.Unlock()
	if !cleared {
		t.Fatal("setup: the operator names dc1 active, and its safety net did not clear the fence")
	}
	settled := g.tm.SourceClearsSettledAtForSim("dc1")
	if want := answeredAt.Add(sidecar.DeferredSafetyNetClearBound); settled.Before(want) {
		t.Fatalf("the answer that let dc1's deferred safety net clear its fence is recorded as settled at %s, want no earlier than %s", settled, want)
	}
	// The safety net resolved: later requests record nothing new.
	g.clock.Advance(time.Minute)
	g.dc1.fm.Check(context.Background())
	if got := g.tm.SourceClearsSettledAtForSim("dc1"); !got.Equal(settled) {
		t.Fatalf("a request after the safety net resolved moved the settle time to %s (was %s)", got, settled)
	}
}

type blockedPeerClear struct {
	g                *sidecarGate
	started, release chan struct{}
}

// A restarted target's actual deferred safety net checks the operator
// between statements. A different writer then invalidates the final proof.
func TestFenceGateSidecars_NoClearBeforeReassertProof(t *testing.T) {
	g := newSidecarGate(t)
	g.clock.Advance(time.Minute)
	ctx := context.Background()
	g.tm.SetLastFailoverTarget("dc1")
	if err := g.dc1MySQL.SetSuperReadOnly(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := g.dc1.db.raiseSuperReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	if err := g.dc2MySQL.SetSuperReadOnly(ctx, true); err != nil {
		t.Fatal(err)
	}
	fired := false
	g.tm.SetSimYieldForSim(func(point string) {
		if fired || point != controller.YieldPromotionMidForSim+":dc1" {
			return
		}
		fired = true
		g.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: "mysql-dc2-other", Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		g.dc1.fm.WithSafetyNet(g.dc1.db).ArmSafetyNet()
		g.dc1.fm.Check(ctx)
		if ro, err := g.dc1.db.IsReadOnly(ctx); err != nil || !ro || !g.dc1MySQL.isReadOnly() {
			t.Fatalf("target cleared beside reporting peer: readOnly=%t err=%v", ro, err)
		}
	})
	for i := 0; i < 40 && !fired; i++ {
		g.tick()
	}
	if !fired || !g.dc1MySQL.isSuperReadOnly() || !g.dc1MySQL.isReadOnly() {
		t.Fatalf("expected final refusal and undo, fired=%t", fired)
	}
}

func (b *blockedPeerClear) ClearSuperReadOnly(ctx context.Context) error {
	close(b.started)
	<-b.release
	if err := b.g.dc1.db.ClearSuperReadOnly(ctx); err != nil {
		return err
	}
	return b.g.dc1MySQL.SetReadOnly(ctx, false)
}

// dc1 was observed writable even though the recorded promotion names dc2.
// A restart of dc1 arms a clear just before the polls find both fenced.
func TestFenceGateSidecars_ReassertWaitsForDelayedClear(t *testing.T) {
	g := newSidecarGate(t)
	g.clock.Advance(time.Minute)
	g.tm.SetLastFailoverTarget("dc2")
	ctx := context.Background()
	for _, m := range []*mockMySQL{g.dc1MySQL, g.dc2MySQL} {
		if err := m.SetSuperReadOnly(ctx, true); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.dc1.db.raiseSuperReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	b := &blockedPeerClear{g, make(chan struct{}), make(chan struct{})}
	g.dc1.fm.WithSafetyNet(b).ArmSafetyNet()
	done := make(chan struct{})
	go func() { defer close(done); g.dc1.fm.Check(ctx) }()
	defer func() {
		close(b.release)
		<-done
		if !g.dc1MySQL.isReadOnly() && g.dc2Granted() {
			t.Error("two writable sites after the delayed clear landed")
		}
	}()
	select {
	case <-b.started:
	case <-done:
		t.Fatal("setup: clear not started")
	case <-time.After(3 * time.Second):
		t.Fatal("clear did not start")
	}
	until := g.tm.SourceClearsSettledAtForSim("dc1")
	for range 4 {
		g.tick()
		if !g.clock.Now().Before(until) {
			t.Fatal("setup: clear no longer pending")
		}
		if g.dc2Granted() {
			t.Fatalf("dc2 granted while dc1's safety-net clear was blocked until %s", until)
		}
	}
}
