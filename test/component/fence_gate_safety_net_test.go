package component

import (
	"context"
	"testing"
	"time"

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
