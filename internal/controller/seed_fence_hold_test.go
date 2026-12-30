package controller

import (
	"context"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/state"
)

func TestProofDriver_SeedAndReassertAdmission(t *testing.T) {
	for _, kind := range []string{"seed", "reassert"} {
		t.Run(kind, func(t *testing.T) {
			tm, src, peer, _ := fencedPrimaryAfterOutage(t, "dc1")
			tm.sites[0].host = "mysql-dc1"
			tm.sites[0].state, tm.sites[1].state = state.StateReadOnly, state.StateReadOnly
			peer.superReadOnly = true
			if kind == "seed" {
				// Before the first primary is published a poll may still
				// have a different view of authority.
				tm.lastFailoverTarget = ""
				tm.lastActiveSite = "dc2"
			}
			tm.fence.mu.Lock()
			tm.noteClearPodLocked("dc1", src.hostname, tm.clock.Now().Add(time.Minute))
			tm.beginEvidenceHoldLocked("dc1", tm.clock.Now())
			tm.fence.mu.Unlock()
			checked := false
			tm.sites[0].mysql = &liftHookMock{mockMySQL: src, onLift: func() {
				checked = true
				if tm.heldSite("dc1") {
					t.Fatal("admitted writer still demoted before the first clear")
				}
				tm.settleHolds()
				if _, ok := tm.SidecarActiveSite(nil).DemotionOf("dc1"); ok {
					t.Fatal("driver demoted an admitted writer during the lift")
				}
			}}
			if kind == "seed" {
				if got := tm.seedFreshDeploy(context.Background()); got != "dc1" {
					t.Fatalf("seed=%q", got)
				}
			} else {
				tm.checkPrimaryReassert(context.Background())
			}
			if !checked || !mockWritable(src) || mockWritable(peer) {
				t.Fatal("expected only the admitted dc1 to be writable")
			}
		})
	}
}

// Seeding a new group ends a hold of the seed's fence as well as a published
// demotion: /active-site lists both, and the seed's sidecar would fence it
// again (#425).
func TestSeedFreshDeploy_EndsAHoldOfTheSeed(t *testing.T) {
	seed := &mockMySQL{readOnly: true, superReadOnly: true}
	tm, _, _ := newTestTopologyManager(seed, &mockMySQL{readOnly: true, superReadOnly: true})
	for i := range tm.sites {
		tm.sites[i].host = "mysql-" + tm.sites[i].name
	}
	tm.beginOperatorFenceHoldFor("dc1", holdOwnerReassert)
	if got := tm.seedFreshDeploy(context.Background()); got != "dc1" {
		t.Fatalf("seeded %q, want dc1", got)
	}
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if _, held := tm.fence.holds["dc1"]; held {
		t.Fatal("the seed is writable and still listed as demoted")
	}
}

// A failed lift of the seed leaves the other sites demoted: nothing else tells
// a pod of theirs that the operator cannot reach to stay fenced. And the seed
// is remembered as the last primary at once, so an operator that restarts
// before a poll observed it still knows which site to lift from a fence.
func TestSeedFreshDeploy_OrderOfTheGrant(t *testing.T) {
	seed := &stuckReadOnlyMySQL{&mockMySQL{readOnly: true, superReadOnly: true}}
	peer := &mockMySQL{readOnly: true, superReadOnly: true}
	tm, _, _ := newTestTopologyManager(seed.mockMySQL, peer)
	for i := range tm.sites {
		tm.sites[i].host = "mysql-" + tm.sites[i].name
	}
	tm.sites[0].mysql = seed
	tm.publishDemotion([]string{"dc1", "dc2"}, "")
	if got := tm.seedFreshDeploy(context.Background()); got != "" {
		t.Fatalf("seeded %q although it stayed read-only", got)
	}
	if got := tm.demotionPendingSites(); len(got) != 1 || got[0] != "dc2" {
		t.Fatalf("demoted after the failed lift: %v, want dc2 alone", got)
	}
	tm.sites[0].mysql = seed.mockMySQL
	if got := tm.seedFreshDeploy(context.Background()); got != "dc1" {
		t.Fatalf("seeded %q, want dc1", got)
	}
	if got := tm.demotionPendingSites(); len(got) != 0 {
		t.Fatalf("still demoted after the seed was named: %v", got)
	}
	if tm.lastPrimarySite != "dc1" {
		t.Fatalf("last primary %q, want the seed dc1", tm.lastPrimarySite)
	}
}
