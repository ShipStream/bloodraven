package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// The reclone that ends a promotion attempt takes a read-only donor only
// while no site is writable (#418). dc1 is the writable primary, dc3 the
// last recorded failover target, dc2 the candidate being recloned. When
// dc1's confirming read fails, dc2 must not get dc3's data instead of dc1's.
func TestRecloneDonor_NoReadOnlyDonorBesideAWritableSite(t *testing.T) {
	t.Run("identified writer", func(t *testing.T) { checkRecloneWriterProof(t, gatePod("dc1")) })
	t.Run("unidentified writer", func(t *testing.T) { checkRecloneWriterProof(t, "") })
}

func checkRecloneWriterProof(t *testing.T, original string) {
	t.Helper()
	ctx := context.Background()
	cfg := testTopologyConfig()
	if original == "" {
		cfg.SidecarFence = gateTiming
	}
	third := cfg.Sites[1]
	third.Name, third.Host = "dc3", "mysql-dc3"
	cfg.Sites = append(cfg.Sites, third)
	cfg.Sites[0].Host, cfg.Sites[1].Host = "mysql-dc1", "mysql-dc2"
	dc1, dc2, dc3 := &mockMySQL{hostname: original}, &mockMySQL{readOnly: true, superReadOnly: true}, &mockMySQL{readOnly: true, superReadOnly: true}
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	tm := NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2, dc3}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), clk)
	pollN(tm, 3)
	tm.mu.Lock()
	if tm.sites[0].state != state.StateWritable {
		t.Fatalf("dc1 is %s, want it observed writable", tm.sites[0].state)
	}
	tm.lastFailoverTarget = "dc3"
	tm.mu.Unlock()

	donor, err := tm.recloneDonor(ctx, "dc2", true)
	if err != nil || donor.name != "dc1" {
		t.Fatalf("donor %v (%v), want the writable dc1", donor, err)
	}

	dc1.mu.Lock()
	dc1.err = errors.New("read timed out")
	dc1.mu.Unlock()
	if donor, err := tm.recloneDonor(ctx, "dc2", true); err == nil {
		t.Fatalf("dc2 would be cloned from the read-only %s while dc1 is writable", donor.name)
	}
	if tm.readOnlyDonorObjection("dc2", "dc3") == "" {
		t.Fatal("the last check before the clone accepts a read-only donor while dc1 is writable")
	}

	// A read-only flag with no identity cannot establish which server
	// was fenced, even if the original SQL answer was also anonymous.
	clk.Advance(time.Second)
	dc1.mu.Lock()
	dc1.hostname = ""
	dc1.err, dc1.readOnly, dc1.superReadOnly = nil, true, true
	dc1.mu.Unlock()
	tm.mu.Lock()
	tm.failoverCooldown, tm.lastReassert = time.Hour, clk.Now() // no re-assert in these polls
	tm.mu.Unlock()
	pollN(tm, 3)
	if donor, err := tm.recloneDonor(ctx, "dc2", true); err == nil || donor != nil || tm.readOnlyDonorObjection("dc2", "dc3") == "" {
		t.Fatal("anonymous read-only probe retired the writable donor objection")
	}
	clk.Advance(time.Second)
	dc1.mu.Lock()
	dc1.hostname = gatePod("dc1")
	dc1.mu.Unlock()
	pollN(tm, 3)
	if original == "" {
		if tm.readOnlyDonorObjection("dc2", "dc3") == "" {
			t.Fatal("a named read retired an anonymous writer")
		}
		// Only a non-legacy site proof covers an unidentified writer.
		for range 90 {
			clk.Advance(time.Second)
			sidecarAsks(tm, "dc3", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
			sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
			pollN(tm, 1)
			if tm.readOnlyDonorObjection("dc2", "dc3") == "" {
				break
			}
		}
	}
	donor, err = tm.recloneDonor(ctx, "dc2", true)
	if err != nil || donor.name != "dc3" {
		t.Fatalf("donor %v (%v) with no writable site, want dc3", donor, err)
	}
	if ro, _ := dc3.CheckReadOnly(ctx); !ro {
		t.Fatal("dc3 is writable; the test no longer exercises the read-only donor")
	}
	if why := tm.readOnlyDonorObjection("dc2", "dc3"); why != "" {
		t.Fatalf("the last check before the clone refuses the read-only donor although no site is writable: %s", why)
	}
}

// Two writable sites, one of them the recorded authority: the reclone that
// ends the attempt copies from the authority. Refusing it would leave both
// writers standing, because the attempt holds every other way to end them.
func TestRecloneDonor_WritableAuthorityBesideASecondWriter(t *testing.T) {
	cfg := testTopologyConfig()
	third := cfg.Sites[1]
	third.Name, third.Host = "dc3", "mysql-dc3"
	cfg.Sites = append(cfg.Sites, third)
	cfg.Sites[0].Host, cfg.Sites[1].Host = "mysql-dc1", "mysql-dc2"
	dc1, dc2, dc3 := &mockMySQL{}, &mockMySQL{readOnly: true, superReadOnly: true}, &mockMySQL{}
	tm := NewTopologyManager(cfg, []mysql.Checker{dc1, dc2, dc3}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger())
	for i := range tm.sites {
		tm.sites[i].state = state.StateReadOnly
	}
	tm.sites[0].state, tm.sites[2].state = state.StateWritable, state.StateWritable
	tm.lastFailoverTarget = "dc1"
	donor, err := tm.recloneDonor(context.Background(), "dc2", true)
	if err != nil || donor.name != "dc1" {
		t.Fatalf("donor %v (%v), want the writable authority dc1", donor, err)
	}
}

// The clone itself asks once more, after its donor answered read-only: a site
// seen writable since the reclone was admitted stops it before CLONE INSTANCE.
func TestAttemptRecloneExit_NoCloneOnceASiteIsSeenWritable(t *testing.T) {
	f, _ := rxFixture(t)
	f.tm.SetRecloneRunnerForSim(nil) // the production clone
	ctx := context.Background()
	f.tm.resolveEmergencyAttempts(ctx)
	if !f.tm.SetRecloneSiteFor("dc2", "") {
		t.Fatal("the request was not queued")
	}
	f.tm.mu.Lock()
	f.tm.getSite("dc1").state = state.StateWritable
	f.tm.mu.Unlock()
	if !f.tm.checkReclone(ctx) {
		t.Fatal("the reclone did not start")
	}
	f.tm.detachedWork.Wait()
	f.dc2.mu.Lock()
	clones := f.dc2.cloneCalls
	f.dc2.mu.Unlock()
	if clones != 0 || f.tm.bootstrapErr == nil {
		t.Fatalf("CLONE INSTANCE ran %d times (bootstrap error: %v) while a site was last seen writable", clones, f.tm.bootstrapErr)
	}
}

// Not having seen a site writable is no evidence that it is not. After an
// operator start the primary may fail its first probe, and a primary that has
// become unreachable may still serve: neither lets the clone take a read-only
// donor. A site without either claim that is gone does not block it.
func TestRecloneDonor_SilentSites(t *testing.T) {
	for _, tc := range []struct {
		name        string
		state       state.SiteState
		lastPrimary string
		want        bool
	}{
		{name: "not classified since the operator started", state: state.StateUnknown},
		{name: "the last primary, unreachable", state: state.StateUnreachable, lastPrimary: "dc1"},
		{name: "another site, unreachable", state: state.StateUnreachable, lastPrimary: "dc3", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testTopologyConfig()
			third := cfg.Sites[1]
			third.Name, third.Host = "dc3", "mysql-dc3"
			cfg.Sites = append(cfg.Sites, third)
			cfg.Sites[0].Host, cfg.Sites[1].Host = "mysql-dc1", "mysql-dc2"
			fenced := func() *mockMySQL { return &mockMySQL{readOnly: true, superReadOnly: true} }
			dc1 := &mockMySQL{}
			dc1.setError(errors.New("read timed out"))
			tm := NewTopologyManager(cfg, []mysql.Checker{dc1, fenced(), fenced()}, NewFailoverController(testLogger()), nil, nil,
				BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger())
			tm.sites[0].state, tm.sites[1].state, tm.sites[2].state = tc.state, state.StateReadOnly, state.StateReadOnly
			tm.lastFailoverTarget, tm.lastPrimarySite = "dc3", tc.lastPrimary
			donor, err := tm.recloneDonor(context.Background(), "dc2", true)
			if (err == nil) != tc.want {
				t.Fatalf("donor %v (%v), want one: %v", donor, err, tc.want)
			}
		})
	}
}
