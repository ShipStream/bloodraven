package controller

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The primary re-assert lifts a self-fenced primary. Its sidecar may hold a
// pending safety net (it restarted while the site was fenced): that net
// keeps MySQL fenced unless /active-site names its own site and pod, and
// fences a writable MySQL /active-site does not name. The answers must
// name the target only after the peer proof and before read_only=OFF.
// Otherwise the safety net can authorize, or undo, the lift
// (a DST finding, the failed-clone trial's seeds 1 and 9).

// liftHookMock runs onLift when super_read_only is cleared on it, before
// the statement applies.
type liftHookMock struct {
	*mockMySQL
	onLift func()
}

func (m *liftHookMock) SetSuperReadOnly(ctx context.Context, on bool) error {
	if !on && m.onLift != nil {
		m.onLift()
	}
	return m.mockMySQL.SetSuperReadOnly(ctx, on)
}

func (m *liftHookMock) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(m), nil
}

type reassertOrderSession struct {
	*liftHookMock
	onGrant func()
}

func (m *reassertOrderSession) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(m), nil
}

func (m *reassertOrderSession) SetReadOnly(ctx context.Context, on bool) error {
	if !on {
		m.onGrant()
	}
	return m.mockMySQL.SetReadOnly(ctx, on)
}

func TestPrimaryReassert_NamesTheTargetBeforeTheLift(t *testing.T) {
	tm, site0, _, logs := fencedPrimaryAfterOutage(t, "")
	var once sync.Once
	var during, grant sidecar.ActiveSiteAnswer
	hook := &reassertOrderSession{liftHookMock: &liftHookMock{mockMySQL: site0}, onGrant: func() {
		grant = startupAsk(tm, "dc1", gatePod("dc1"))
	}}
	hook.onLift = func() {
		once.Do(func() {
			// The target's restarted sidecar asks while the lift is sent.
			during = tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: gatePod("dc1"), Protocol: sidecar.FenceProtocol})
		})
	}
	tm.mu.Lock()
	tm.sites[0].mysql = hook
	tm.mu.Unlock()
	for i := 0; i < 5 && !mockWritable(site0); i++ {
		pollN(tm, 1)
	}
	if !mockWritable(site0) {
		t.Fatalf("setup: dc1 was not re-asserted\n%s", logs.String())
	}
	if !during.Accepted || during.ActiveSite != "" || !safetyNetClears(grant, "dc1", gatePod("dc1")) {
		t.Fatalf("want unnamed until proof and named on grant: during=%+v grant=%+v", during, grant)
	}
}

// A lift the re-assert confirmed writable and the target's own sidecar
// then undid (super_read_only set again, no other site writable) does not
// charge the failover cooldown: the re-assert runs again after the retry
// backoff, at most a couple of times per cooldown.
func TestPrimaryReassert_UndoneLiftIsRetriedBeforeTheCooldown(t *testing.T) {
	tm, site0, _, logs := fencedPrimaryAfterOutage(t, "")
	tm.failoverCooldown = 5 * time.Minute
	clk := tm.clock.(interface{ Advance(time.Duration) })
	for i := 0; i < 5 && !mockWritable(site0); i++ {
		pollN(tm, 1)
	}
	if !mockWritable(site0) {
		t.Fatalf("setup: dc1 was not re-asserted\n%s", logs.String())
	}
	// Its sidecar fences the lift again.
	site0.mu.Lock()
	site0.readOnly, site0.superReadOnly = true, true
	site0.mu.Unlock()
	for i := 0; i < 15 && !mockWritable(site0); i++ {
		clk.Advance(2 * time.Second)
		pollN(tm, 1)
	}
	if !mockWritable(site0) {
		t.Fatalf("dc1's undone lift waits for the %s cooldown: NO PRIMARY\n%s", tm.failoverCooldown, logs.String())
	}
	// Bounded: undone again and again, it falls back to the cooldown.
	for round := 0; round < 4; round++ {
		site0.mu.Lock()
		site0.readOnly, site0.superReadOnly = true, true
		site0.mu.Unlock()
		for i := 0; i < 15 && !mockWritable(site0); i++ {
			clk.Advance(2 * time.Second)
			pollN(tm, 1)
		}
	}
	if mockWritable(site0) {
		t.Fatal("a lift undone on every attempt is retried without bound inside the cooldown")
	}
}
