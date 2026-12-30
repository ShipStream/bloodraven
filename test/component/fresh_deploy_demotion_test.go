package component

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/controller"
)

const (
	dc1SetupGTID = "11111111-1111-1111-1111-111111111111:1-3"
	dc2SetupGTID = "22222222-2222-2222-2222-222222222222:1-3"
)

// freshServer is a server of a new group: its own first-boot setup
// transactions, no user schemas, fenced by its sidecar until the operator
// names an active site.
func freshServer(setupGTID string) *mockMySQL {
	none := false
	return &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: setupGTID, hasUserSchemas: &none}
}

// demotes reports whether /active-site tells site's sidecar to fence.
func demotes(tm *controller.TopologyManager, site string) bool {
	answer := tm.SidecarActiveSite(nil)
	_, ok := answer.DemotionOf(site)
	return ok
}

// TestFreshDeploy_SeedIsNotLeftDemoted is #425. The standby of a new group
// answers well before the first site, so the operator takes the first site
// for a lost primary and publishes its demotion. When the first site comes
// up, every site is empty and the operator seeds it. A demotion still
// published then makes the seed's sidecar fence it within a second.
func TestFreshDeploy_SeedIsNotLeftDemoted(t *testing.T) {
	dc1, dc2 := freshServer(dc1SetupGTID), freshServer(dc2SetupGTID)
	dc1.setError(errors.New("connect: connection refused"))
	h := newBootstrapHarnessTiming(t, dc1, dc2, gateTiming)

	h.pollN(6)
	if !demotes(h.tm, "dc1") {
		t.Fatal("dc1's demotion was not published; the test no longer exercises the wrong failover")
	}

	dc1.setError(nil)
	for range 6 {
		h.pollN(1)
		if !dc1.isReadOnly() && !dc2.isReadOnly() {
			t.Fatal("both sites became writable during seeding")
		}
		if h.tm.Status().ActiveSite == "dc1" {
			if demotes(h.tm, "dc1") {
				t.Fatal("the seed dc1 is named active while /active-site still demotes it")
			}
			if demotes(h.tm, "dc2") {
				t.Fatal("the read-only peer was demoted solely for the unelapsed restart interval")
			}
		}
	}
	waitForPhase(t, h.tm, controller.BootstrapPhaseDone, 2*time.Second)
	if seedFenced(dc1) {
		t.Error("the seed dc1 is not writable")
	}
	for _, site := range []string{"dc1", "dc2"} {
		if demotes(h.tm, site) {
			t.Errorf("%s is still demoted after the group was seeded", site)
		}
	}
}

// TestFreshDeploy_FencedSeedIsRestoredBesideFreshPeers: a fence that lands
// on the seed before the other site was cloned is lifted again. The other
// site's setup transactions are its own, and no clone can run without a
// writable donor, so holding them against the seed left the group without a
// primary for good (#425).
func TestFreshDeploy_FencedSeedIsRestoredBesideFreshPeers(t *testing.T) {
	restored := func(t *testing.T, change func(dc2 *mockMySQL)) bool {
		t.Helper()
		dc1, dc2 := freshServer(dc1SetupGTID), freshServer(dc2SetupGTID)
		dc2.cloneInstanceErr = errors.New("clone refused")
		h := newListedBootstrapHarness(t, dc1, dc2, "dc2")
		h.pollN(1)
		waitForPhase(t, h.tm, controller.BootstrapPhaseFailed, 2*time.Second)
		if seedFenced(dc1) {
			t.Fatal("the seed dc1 was not made writable")
		}
		// The application's schema is on the seed: no fresh deploy any more.
		loaded := true
		dc1.mu.Lock()
		dc1.hasUserSchemas = &loaded
		dc1.mu.Unlock()
		_ = dc1.SetSuperReadOnly(context.Background(), true)
		if change != nil {
			dc2.mu.Lock()
			change(dc2)
			dc2.mu.Unlock()
		}
		h.pollN(3)
		expirePendingPromotion(h)
		h.pollN(3)
		if !dc2.isReadOnly() {
			t.Fatal("dc2 was made writable")
		}
		return !seedFenced(dc1)
	}

	if !restored(t, nil) {
		t.Error("the seed stayed read-only: its fresh peer's setup transactions were held against it")
	}
	yes := true
	for name, change := range map[string]func(*mockMySQL){
		"the peer holds user schemas":            func(m *mockMySQL) { m.hasUserSchemas = &yes },
		"the peer shares history the seed lacks": func(m *mockMySQL) { m.gtidExecuted = "11111111-1111-1111-1111-111111111111:1-9" },
	} {
		if restored(t, change) {
			t.Errorf("the seed was made writable although %s", name)
		}
	}
}
