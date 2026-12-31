package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// writableElsewhere names a site whose latest observation within the
// fence gate's window is writable: its tracker, its latest probe answer,
// or a pod of it a report, a relay or a SQL read last saw writable. The
// grant's own site and the excepted ones are never named.
func TestWritableElsewhere_LatestObservation(t *testing.T) {
	report := func(tm *TopologyManager, site, pod string, st sidecar.FenceState, peers ...sidecar.PeerFenceReport) {
		tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(),
			Fence: sidecar.FenceReport{State: st}, Peers: peers, Pod: pod})
	}
	t.Run("nothing writable", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		if got := tm.writableElsewhere("dc1"); len(got) != 0 {
			t.Fatalf("writableElsewhere = %v, want none", got)
		}
	})
	t.Run("a tracker classified writable", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		tm.mu.Lock()
		tm.sites[1].state = state.StateWritable
		tm.mu.Unlock()
		if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
			t.Fatalf("writableElsewhere = %v, want [dc2]", got)
		}
		if got := tm.writableElsewhere("dc2"); len(got) != 0 {
			t.Fatalf("the grant's own site was named: %v", got)
		}
		if got := tm.writableElsewhere("dc1", "dc2"); len(got) != 0 {
			t.Fatalf("an excepted site was named: %v", got)
		}
	})
	t.Run("a latest probe answer, aged by the window", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		tm.mu.Lock()
		tm.sites[1].state, tm.sites[1].lastAnswerWritable, tm.sites[1].lastSeen = state.StateReadOnly, true, tm.clock.Now()
		tm.mu.Unlock()
		if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
			t.Fatalf("writableElsewhere = %v, want [dc2]", got)
		}
		tm.mu.Lock()
		tm.sites[1].lastSeen = tm.clock.Now().Add(-time.Hour)
		tm.mu.Unlock()
		if got := tm.writableElsewhere("dc1"); len(got) != 0 {
			t.Fatalf("an answer an hour old was named: %v", got)
		}
	})
	t.Run("a peer's relay, then a later read-only read", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		report(tm, "dc1", "mysql-dc1-a", sidecar.FenceStateFenced,
			sidecar.PeerFenceReport{Site: "dc2", Pod: "mysql-dc2-a", Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
			t.Fatalf("writableElsewhere after the relay = %v, want [dc2]", got)
		}
		later := tm.clock.Now().Add(time.Second)
		tm.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: "mysql-dc2-a"}, later, later)
		if got := tm.writableElsewhere("dc1"); len(got) != 0 {
			t.Fatalf("writableElsewhere after a later read-only read = %v, want none", got)
		}
	})
	t.Run("a relay of a pod the report does not name", func(t *testing.T) {
		// A peer entry naming no pod (a sidecar before pod evidence, or a
		// relay of one) lands in the site's no-pod evidence: it is as much
		// an observation as a named pod's.
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		report(tm, "dc1", "mysql-dc1-a", sidecar.FenceStateFenced,
			sidecar.PeerFenceReport{Site: "dc2", Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
			t.Fatalf("writableElsewhere after a pod-less relay = %v, want [dc2]", got)
		}
		report(tm, "dc1", "mysql-dc1-a", sidecar.FenceStateFenced,
			sidecar.PeerFenceReport{Site: "dc2", Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
		if got := tm.writableElsewhere("dc1"); len(got) != 0 {
			t.Fatalf("writableElsewhere after a later pod-less relay of a fenced dc2 = %v, want none", got)
		}
	})
	t.Run("a legacy sidecar's own report", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Protocol: sidecar.FenceProtocolLease,
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
			t.Fatalf("writableElsewhere after a legacy sidecar's writable report = %v, want [dc2]", got)
		}
	})
	t.Run("a pod beyond the per-site cap", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		for i := 0; i < maxPodsPerSite; i++ {
			report(tm, "dc2", fmt.Sprintf("mysql-dc2-%d", i), sidecar.FenceStateFenced)
		}
		report(tm, "dc2", "mysql-dc2-extra", sidecar.FenceStateWritable)
		if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
			t.Fatalf("writableElsewhere after a writable report past the cap = %v, want [dc2]", got)
		}
	})
	for _, kind := range []struct {
		name string
		hear func(tm *TopologyManager)
	}{
		{"a named pod's relay", func(tm *TopologyManager) {
			report(tm, "dc1", "mysql-dc1-a", sidecar.FenceStateFenced,
				sidecar.PeerFenceReport{Site: "dc2", Pod: "mysql-dc2-a", Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		}},
		{"a pod-less relay", func(tm *TopologyManager) {
			report(tm, "dc1", "mysql-dc1-a", sidecar.FenceStateFenced,
				sidecar.PeerFenceReport{Site: "dc2", Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		}},
		{"a legacy sidecar's own report", func(tm *TopologyManager) {
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Protocol: sidecar.FenceProtocolLease,
				ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		}},
	} {
		t.Run(kind.name+" ages out of the window", func(t *testing.T) {
			// Evidence is bounded in time: a site heard writable once and
			// never again holds no grant past the fence gate's window.
			clk := clock.NewFakeClock(time.Now())
			tm, _, _ := newTestTopologyManagerWithBootstrapClock(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true}, clk)
			kind.hear(tm)
			if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
				t.Fatalf("writableElsewhere = %v, want [dc2]", got)
			}
			tm.fence.mu.Lock()
			window := tm.fenceGateWindowLocked()
			tm.fence.mu.Unlock()
			clk.Advance(window - time.Millisecond)
			if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
				t.Fatalf("writableElsewhere inside the window = %v, want [dc2]", got)
			}
			clk.Advance(2 * time.Millisecond)
			if got := tm.writableElsewhere("dc1"); len(got) != 0 {
				t.Fatalf("writableElsewhere past the window = %v, want none: evidence must age out", got)
			}
		})
	}
	t.Run("the manager that holds the gate answers", func(t *testing.T) {
		// A retired manager's grant asks its heir, which hears the sites.
		old, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		heir, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		heir.inheritFenceGate(old)
		report(heir, "dc1", "mysql-dc1-a", sidecar.FenceStateFenced,
			sidecar.PeerFenceReport{Site: "dc2", Pod: "mysql-dc2-a", Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		if got := old.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
			t.Fatalf("the retired manager's writableElsewhere = %v, want [dc2] from its heir", got)
		}
	})
	t.Run("two reads in one instant tie: writable", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true}, &mockMySQL{readOnly: true})
		now := tm.clock.Now()
		tm.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: "mysql-dc2-a"}, now, now)
		tm.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: false, Hostname: "mysql-dc2-a"}, now, now)
		if got := tm.writableElsewhere("dc1"); !slices.Equal(got, []string{"dc2"}) {
			t.Fatalf("writableElsewhere = %v, want [dc2]: which read came last cannot be told, and a grant takes it writable", got)
		}
	})
}

// A refused emergency failover gives a member back its writes only while
// no other site answers writable: the release is a write grant. The
// members this failover fenced do not count (they are read-only by its
// own fence).
func TestReleaseMember_LeftFencedBesideAWritableSite(t *testing.T) {
	src := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc1-a"}
	var logs bytes.Buffer
	fc := NewFailoverController(slog.New(slog.NewTextHandler(&logs, nil)))
	m := &fencedOldPrimary{OldPrimary: OldPrimary{Site: "dc1", Checker: src}, wasWritable: true, fenced: true,
		id: sessionIdentity{probe: mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: "mysql-dc1-a"}, identified: true, sroKnown: true}}
	var asked []string
	withdrawn := false
	opts := FailoverOptions{
		BeforeOldPrimaryRelease: func(string) { withdrawn = true },
		ReleaseCheck: func(site string, _ time.Time, fenced ...string) ReleaseBlockers {
			asked = append([]string{site}, fenced...)
			return ReleaseBlockers{Writable: []string{"dc3"}}
		},
	}
	cause := errors.New("refused")
	err := fc.releaseMember(context.Background(), "dc2", m, mysql.GTIDSet{}, cause, opts, []string{"dc1", "dc4"})
	if err == cause || err == nil || !strings.Contains(err.Error(), "dc3 answers writable") {
		t.Fatalf("err = %v, want the member left fenced beside dc3", err)
	}
	if !slices.Equal(asked, []string{"dc1", "dc1", "dc4"}) {
		t.Fatalf("asked %v, want the member and the fenced members", asked)
	}
	if withdrawn || !src.superReadOnly || !src.readOnly {
		t.Fatalf("released beside a writable site (withdrawn %v, sro %v)", withdrawn, src.superReadOnly)
	}
	if !strings.Contains(logs.String(), "emergency failover: old primary left fenced: another site answers writable") ||
		!strings.Contains(logs.String(), "sites=dc3") || !strings.Contains(logs.String(), "oldPrimary=dc1") {
		t.Fatalf("log:\n%s", logs.String())
	}
	opts.ReleaseCheck = func(string, time.Time, ...string) ReleaseBlockers { return ReleaseBlockers{} }
	if err := fc.releaseMember(context.Background(), "dc2", m, mysql.GTIDSet{}, cause, opts, nil); err != cause {
		t.Fatalf("err = %v, want the cause (released)", err)
	}
	if !withdrawn || src.readOnly {
		t.Fatal("the member was not released with no other writer")
	}
}

// The planned facade refuses to name a run's fenced source over a primary
// the operator observed after the run started (a third site), as the
// restore does (TestPF_SourceLeftFencedNotNamedOverALaterObservedPrimary).
func TestPF_NameFencedSourceRefusedOverALaterObservedPrimary(t *testing.T) {
	f := newOpsFixture(t, state.SiteRolePrimaryCandidate)
	f.hold(false)
	start := f.clk.Now().Add(-time.Minute)
	f.tm.mu.Lock()
	f.tm.lastPrimarySite, f.tm.lastPrimaryPod, f.tm.lastPrimaryAt = "dc3", "mysql-dc3-0", f.clk.Now()
	f.tm.mu.Unlock()
	ref := f.ref
	ref.Start = start
	if err := f.topo.NameFencedSource(ref, opsUUIDA, ""); !errors.Is(err, errPlannedNamingSuperseded) {
		t.Fatalf("NameFencedSource = %v, want errPlannedNamingSuperseded", err)
	}
	f.tm.mu.RLock()
	named := f.tm.lastActiveSite == "dc1" && f.tm.lastActiveSiteNamed
	f.tm.mu.RUnlock()
	if named {
		t.Fatal("dc1 was named over dc3")
	}
	// Observed before the run: named.
	f.tm.mu.Lock()
	f.tm.lastPrimaryAt = start.Add(-time.Minute)
	f.tm.mu.Unlock()
	if err := f.topo.NameFencedSource(ref, opsUUIDA, ""); err != nil {
		t.Fatalf("NameFencedSource = %v, want the source named", err)
	}
}

// The re-assert's check right before read_only=OFF finds dc2 writable:
// dc2's sidecar reports it so between the super_read_only clear and the
// lift. A prior answer let dc1's restarted sidecar start a safety-net
// clear of dc1's fence. The deferral takes a hold on dc1,
// waits out the clear that may still land, proves super_read_only=1 on its
// pinned session again (setting it again: the clear landed), and is
// retried after the retry backoff, not the whole cooldown: nothing was
// lifted.
func TestPrimaryReassert_LateDeferralHoldsReprovesAndRetries(t *testing.T) {
	tm, site0, _, logs := fencedPrimaryAfterOutage(t, "dc1")
	clk := tm.clock.(interface{ Advance(time.Duration) })
	tm.failoverCooldown = 10 * time.Minute
	tm.nameReassertTarget("dc1", gatePod("dc1"))
	if !safetyNetClears(startupAsk(tm, "dc1", gatePod("dc1")), "dc1", gatePod("dc1")) {
		t.Fatal("setup: no earlier clear authorized")
	}
	tm.unnameReassertTarget("dc1")
	var startup sidecar.ActiveSiteAnswer
	deferred, waited := false, false
	var duringWait sidecar.ActiveSiteAnswer
	tm.simYield = func(point string) {
		if point != YieldPromotionMidForSim+":dc1" || deferred {
			return
		}
		deferred = true
		// No new clear may start during the peer proof.
		startup = sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{})
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
	}
	tm.sleep = func(d time.Duration) {
		if !deferred || waited {
			return
		}
		waited = true
		// The hold stands and the naming is gone: a sidecar of dc1 that
		// asks now is told dc1 is demoted. Then the clear lands.
		duringWait = sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{})
		site0.mu.Lock()
		site0.superReadOnly = false
		site0.mu.Unlock()
		clk.Advance(d)
	}
	for i := 0; i < 5 && !deferred; i++ {
		pollN(tm, 1)
	}
	if !deferred {
		t.Fatalf("setup: the re-assert never reached its lift\n%s", logs.String())
	}
	if safetyNetClears(startup, "dc1", gatePod("dc1")) {
		t.Fatalf("startup answer granted before the last proof: %+v", startup)
	}
	if mockWritable(site0) {
		t.Fatal("dc1 was lifted beside a writable dc2")
	}
	if !waited {
		t.Fatalf("the deferral did not wait out the safety-net clear an answer in the naming window let start\n%s", logs.String())
	}
	if _, demoted := duringWait.DemotionOf("dc1"); !demoted {
		t.Fatalf("an answer after the deferral does not demote dc1: %+v", duringWait)
	}
	site0.mu.Lock()
	sro := site0.superReadOnly
	site0.mu.Unlock()
	if !sro {
		t.Fatal("super_read_only was not proven again after a safety-net clear landed")
	}
	if !tm.heldSite("dc1") {
		t.Fatal("the deferral left dc1 without a hold")
	}
	// dc2's sidecar reports it fenced: nothing is writable but dc1's lift.
	// The deferral charged the retry backoff, not the cooldown.
	clk.Advance(failoverRetryBackoff + time.Second)
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
	for i := 0; i < 3 && !mockWritable(site0); i++ {
		pollN(tm, 1)
	}
	if !mockWritable(site0) {
		t.Fatalf("dc1 still fenced after the retry backoff: the deferral charged the whole cooldown\n%s", logs.String())
	}
	if tm.heldSite("dc1") {
		t.Fatal("the lift left dc1 held")
	}
}

// A site heard writable before the re-assert's lift defers it at the check
// after the peers are read: nothing is sent to the target (its
// super_read_only is not touched, no hold is taken) and no attempt is
// stamped.
func TestPrimaryReassert_EarlyDeferralSendsNothing(t *testing.T) {
	tm, site0, _, logs := fencedPrimaryAfterOutage(t, "dc1")
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
	for i := 0; i < 5; i++ {
		pollN(tm, 1)
	}
	site0.mu.Lock()
	calls, ro := site0.superReadOnlyCalls, site0.readOnly
	site0.mu.Unlock()
	if !ro || calls != 0 {
		t.Fatalf("dc1 read_only %v, SetSuperReadOnly calls %d: the re-assert touched dc1 beside a site heard writable", ro, calls)
	}
	if !strings.Contains(logs.String(), "primary re-assert deferred: another site answers writable") {
		t.Fatalf("no deferral logged:\n%s", logs.String())
	}
	tm.mu.RLock()
	stamped := !tm.lastReassert.IsZero()
	tm.mu.RUnlock()
	if stamped || tm.heldSite("dc1") {
		t.Fatalf("an early deferral stamped the attempt (%v) or held dc1 (%v)", stamped, tm.heldSite("dc1"))
	}
}
