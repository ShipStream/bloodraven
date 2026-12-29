package controller

import (
	"context"
	"testing"
)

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
