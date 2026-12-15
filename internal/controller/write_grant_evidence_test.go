package controller

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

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
		WritableElsewhere: func(site string, fenced []string) string {
			asked = append([]string{site}, fenced...)
			return "dc3"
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
	opts.WritableElsewhere = func(string, []string) string { return "" }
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
