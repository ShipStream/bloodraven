package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

func TestPrimaryReassert_RestartedOperatorWaits(t *testing.T) {
	for _, inherited := range []bool{false, true} {
		t.Run(map[bool]string{true: "inherited", false: "cold"}[inherited], func(t *testing.T) {
			tm, src, _, logs := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			tm.fence.createdAt = clk.Now()
			if inherited {
				prev, _, _, _ := fencedPrimaryAfterOutage(t, "dc1")
				tm.InheritFenceGateForSim(prev)
			}
			until := tm.fence.createdAt.Add(max(tm.safetyNetClearBound(), tm.deferredSafetyNetClearBound()))
			for clk.Now().Before(until) {
				pollN(tm, 1)
				if mockWritable(src) {
					t.Fatalf("dc1 lifted %s before the restart floor", until.Sub(clk.Now()))
				}
				clk.Advance(time.Second)
			}
			pollN(tm, 3)
			if !mockWritable(src) {
				t.Fatalf("still fenced past the floor\n%s", logs)
			}
		})
	}
}

func answerReassertPeer(t *testing.T, tm *TopologyManager, kind string) {
	t.Helper()
	tm.nameReassertTarget("dc2", gatePod("dc2"))
	defer tm.unnameReassertTarget("dc2")
	var a sidecar.ActiveSiteAnswer
	switch kind {
	case "armed":
		a = tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: gatePod("dc2"), Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(), SafetyNetPending: true, Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}})
	case "startup":
		a = startupAsk(tm, "dc2", gatePod("dc2"))
	case "other requester":
		a = sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
	case "unaccepted":
		a = tm.SidecarActiveSite(nil)
	}
	if !safetyNetClears(a, "dc2", gatePod("dc2")) || a.Accepted != (kind != "unaccepted") {
		t.Fatalf("setup: unexpected answer %+v", a)
	}
}

func TestPrimaryReassert_WaitsForPeerSafetyNet(t *testing.T) {
	for _, tc := range []struct {
		kind  string
		lands bool
	}{
		{"armed", true}, {"armed", false}, {"startup", false}, {"other requester", false}, {"unaccepted", false},
	} {
		name := tc.kind
		if tc.lands {
			name += " lands"
		}
		t.Run(name, func(t *testing.T) {
			tm, src, peer, logs := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			peer.superReadOnly = true
			answerReassertPeer(t, tm, tc.kind)
			until := clk.Now().Add(tm.deferredSafetyNetClearBound())
			tm.sleep = func(time.Duration) { t.Fatal("poll slept waiting for a peer") }
			for clk.Now().Before(until) {
				pollN(tm, 1)
				if tm.reassertNamed.site == "dc1" || src.superReadOnlyCalls != 0 || mockWritable(src) || dnsCalls(tm.dns.(*mockDNS)) != 0 || !tm.lastReassert.IsZero() || tm.reassertUndoRetries != 0 {
					t.Fatalf("dc1 touched before peer settled: naming=%q SRO calls=%d DNS=%d lastReassert=%v", tm.reassertNamed.site, src.superReadOnlyCalls, dnsCalls(tm.dns.(*mockDNS)), tm.lastReassert)
				}
				if tc.lands && until.Sub(clk.Now()) == time.Second {
					peer.readOnly, peer.superReadOnly = false, false
				}
				clk.Advance(time.Second)
			}
			if !tm.crossSiteRetry || !tm.crossSiteRetryNotBefore.Equal(until) {
				t.Fatalf("cross-site retry armed=%t at %s, want %s", tm.crossSiteRetry, tm.crossSiteRetryNotBefore, until)
			}
			if n := strings.Count(logs.String(), "primary re-assert deferred: a safety-net clear of a peer's fence may still land"); n != 1 {
				t.Fatalf("got %d INFO deferrals, want 1\n%s", n, logs)
			}
			for range 3 {
				pollN(tm, 1)
				if mockWritable(src) && mockWritable(peer) {
					t.Fatal("two writable sites")
				}
			}
			if mockWritable(src) == tc.lands {
				t.Fatalf("dc1 writable=%t after settlement, peer clear landed=%t\n%s", mockWritable(src), tc.lands, logs)
			}
		})
	}
}

// A leftover re-assert name must not keep renewing the peer deadline,
// even when it and the answer history belong to different managers.
func TestPrimaryReassert_InheritsPeerDeadlineAndWithdrawsStaleName(t *testing.T) {
	prev, _, _, _ := fencedPrimaryAfterOutage(t, "dc1")
	answerReassertPeer(t, prev, "unaccepted")
	tm, src, peer, _ := fencedPrimaryAfterOutage(t, "dc1")
	peer.superReadOnly = true
	tm.InheritFenceGateForSim(prev)
	tm.nameReassertTarget("dc2", gatePod("dc2"))
	pollN(tm, 3)
	if a := tm.SidecarActiveSite(nil); a.ActiveSite != "" || mockWritable(src) {
		t.Fatalf("stale name or early lift after handover: %+v", a)
	}
	tm.clock.(*clock.FakeClock).Advance(tm.deferredSafetyNetClearBound())
	pollN(tm, 3)
	if !mockWritable(src) {
		t.Fatal("dc1 still fenced after the inherited deadline")
	}
}

type reassertLiftCounter struct {
	*liftHookMock
	clears int
}

func (m *reassertLiftCounter) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(m), nil
}
func (m *reassertLiftCounter) SetReadOnly(ctx context.Context, on bool) error {
	if !on {
		m.clears++
	}
	return m.mockMySQL.SetReadOnly(ctx, on)
}

func TestPrimaryReassert_ReprovesPeerBeforeLift(t *testing.T) {
	for _, change := range []string{"clear", "hostname", "server_uuid", "gtid", "answer"} {
		t.Run(change, func(t *testing.T) {
			tm, src, peer, logs := fencedPrimaryAfterOutage(t, "dc1")
			peer.superReadOnly = true
			server := &lossServer{mockMySQL: peer, uuid: lossUUIDOld}
			tm.sites[1].mysql = server
			fired := false
			hook := &reassertLiftCounter{liftHookMock: &liftHookMock{mockMySQL: src, onLift: func() {
				fired = true
				switch change {
				case "clear":
					peer.readOnly, peer.superReadOnly = false, false
				case "hostname":
					peer.hostname = "replacement"
				case "server_uuid":
					server.lmu.Lock()
					server.uuid = lossUUIDRe
					server.lmu.Unlock()
				case "gtid":
					peer.gtidExecuted = lossUUIDOld + ":1-1000"
				case "answer":
					tm.fence.mu.Lock()
					tm.noteSafetyNetAnswerLocked("dc2", tm.clock.Now().Add(tm.safetyNetClearBound()))
					tm.fence.mu.Unlock()
				}
			}}}
			tm.sites[0].mysql = hook
			for i := 0; i < 5 && !fired; i++ {
				pollN(tm, 1)
			}
			if !fired || hook.clears != 0 || !src.superReadOnly || !src.readOnly || !peer.superReadOnly {
				t.Fatalf("lift hook=%t, dc1 read_only clears=%d SRO=%t, dc2 SRO=%t", fired, hook.clears, src.superReadOnly, peer.superReadOnly)
			}
			if !strings.Contains(logs.String(), "primary re-assert deferred: a peer's fence is not proven right before the lift") {
				t.Fatalf("missing late deferral\n%s", logs)
			}
		})
	}
}

// Pause the lift after the SRO clear. A replacement manager that took the
// gate still sees dc2 as active. Its handler must process the report but
// must not name dc2 until the old proof is over.
func TestPrimaryReassert_HandlerDuringLift(t *testing.T) {
	tm, src, peer, _ := fencedPrimaryAfterOutage(t, "dc1")
	peer.superReadOnly = true
	next, _, _, _ := newGateTopologyManager(t)
	next.sites[1].state = state.StateWritable
	next.sites[1].writablePod = gatePod("dc2")
	var during sidecar.ActiveSiteAnswer
	tm.simYield = func(point string) {
		if point != YieldPromotionMidForSim+":dc1" {
			return
		}
		next.inheritFenceGate(tm)
		during = startupAsk(next, "dc2", gatePod("dc2"))
	}
	for i := 0; i < 5 && !during.Accepted; i++ {
		pollN(tm, 1)
	}
	if !during.Accepted || during.ActiveSite != "" || during.ActivePod != "" {
		t.Fatalf("handler during the final check answered %+v (dc1 writable=%t)", during, mockWritable(src))
	}
	if a := startupAsk(next, "dc2", gatePod("dc2")); a.ActiveSite != "dc2" {
		t.Fatalf("barrier outlived the proof: %+v", a)
	}
}

// The pending promotion's freshness check runs under tm.mu in the answer
// selector. Stall it after it has read the clock, before accounting.
type stalledSelectionClock struct {
	*clock.FakeClock
	selected, resume chan struct{}
}

func (c *stalledSelectionClock) Since(at time.Time) time.Duration {
	elapsed := c.FakeClock.Since(at)
	close(c.selected)
	<-c.resume
	return elapsed
}

func TestPrimaryReassert_HandlerAccountsAtGrant(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	c := &stalledSelectionClock{clk, make(chan struct{}), make(chan struct{})}
	tm.clock = c
	tm.promotedSite, tm.promotedAt = "dc2", clk.Now()
	tm.sites[1].writablePod = gatePod("dc2")
	done := make(chan sidecar.ActiveSiteAnswer, 1)
	go func() { done <- startupAsk(tm, "dc2", gatePod("dc2")) }()
	<-c.selected
	clk.Advance(3 * time.Second)
	close(c.resume)
	// A tracker change and the grant check contend with the handler.
	tm.mu.Lock()
	tm.promotedSite = ""
	tm.mu.Unlock()
	observed := tm.sourceClearsSettledAt("dc2")
	if a := <-done; !a.Accepted || a.ActiveSite != "dc2" || observed.Before(clk.Now().Add(tm.safetyNetClearBound())) {
		t.Fatalf("answer %+v, grant check saw deadline %s, want %s", a, observed, clk.Now().Add(tm.safetyNetClearBound()))
	}
}
