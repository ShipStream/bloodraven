package controller

import (
	"testing"
	"time"
)

// With a spec.pollInterval longer than the fixed 30s, a pending promotion
// that lapsed after 30s left the window to the next poll answered from the
// trackers, which still show the fenced source writable and the target
// read-only: the answers named the source active, and the new primary's
// sidecar fenced it on the mismatch until that poll (fix round 4, left
// open). The pending promotion now lasts at least until a poll is due
// after it (pendingPromotionTTL), and the promotion-owned hold with it.
func TestHandoff_LongPollIntervalKeepsTheTargetNamedUntilTheNextPoll(t *testing.T) {
	tm, uc, site0, site1 := handoffTM(t)
	tm.cfg.PollInterval = int64(60 * time.Second)
	pollN(tm, 3) // dc1 is the active site
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, tm, uc, src, candidate.Checker())
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}

	// No poll for 40s: longer than the fixed 30s, shorter than the next
	// poll is due (60s) plus its run.
	agePromotion(tm, 40*time.Second)
	requireSourceDemotedTargetNamed(t, tm, "40s after the handoff, with a 60s pollInterval and no poll since")
	if got := tm.SidecarActiveSite(nil).ActiveSite; got != "dc2" {
		t.Fatalf("40s after the handoff with no poll since, the operator names %q active, want dc2", got)
	}

	// The target cannot be read: the promotion stays pending, and the
	// hold on the fenced source stands, until the scaled expiry.
	settleHandoffMocks(site0, site1)
	failSite(site1)
	pollN(tm, 1)
	if !tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 ended 40s after the handoff, before the scaled expiry, with dc2 unobserved")
	}
	ttl := tm.pendingPromotionTTL()
	if want := 2*time.Minute + 10*time.Second; ttl != want {
		t.Fatalf("pendingPromotionTTL with a 60s pollInterval = %s, want %s", ttl, want)
	}
	agePromotion(tm, ttl-40*time.Second+time.Second)
	pollN(tm, 1)
	if tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 outlived the scaled expiry of the promotion that held it")
	}
}

func TestPendingPromotionTTL_CoversTheNextPoll(t *testing.T) {
	for _, tc := range []struct {
		poll, want time.Duration
	}{
		{0, pendingPromotionActiveSiteTTL},
		{50 * time.Millisecond, pendingPromotionActiveSiteTTL},
		{2 * time.Second, pendingPromotionActiveSiteTTL},
		{10 * time.Second, pendingPromotionActiveSiteTTL},
		{11 * time.Second, 32 * time.Second},
		{time.Minute, 130 * time.Second},
		{5 * time.Minute, 610 * time.Second},
	} {
		if got := pendingPromotionTTLFor(tc.poll); got != tc.want {
			t.Errorf("pendingPromotionTTLFor(%s) = %s, want %s", tc.poll, got, tc.want)
		}
	}
}

// Defence in depth: a poll that stalls past even the scaled bound leaves
// the trackers as they were before the promotion. The answers then name
// no site rather than the fenced source from its unread tracker: the new
// primary's sidecar is not fenced on a mismatch, and the source stays
// demoted by its hold, which only a poll lapses.
func TestHandoff_LapsedPromotionDoesNotNameTheUnreadSource(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	pollN(tm, 3) // dc1 is the active site
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, tm, uc, src, candidate.Checker())
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
	agePromotion(tm, tm.pendingPromotionTTL()+time.Second)

	if got := tm.SidecarActiveSite(nil).ActiveSite; got != "" {
		t.Fatalf("with the promotion lapsed and no poll since, the operator names %q active, want none", got)
	}
	b := askAs(tm, "dc2", "mysql-dc2-new")
	if b.ActiveSite == "dc1" {
		t.Fatalf("the new primary's sidecar is told the fenced source is active: %+v", b)
	}
	a := startupAsk(tm, "dc1", "mysql-dc1-old")
	if safetyNetClears(a, "dc1", "mysql-dc1-old") {
		t.Fatalf("with the promotion lapsed and no poll since, dc1's startup request is answered %+v", a)
	}
	tm.mu.RLock()
	dns := tm.desiredDNSSiteLocked()
	tm.mu.RUnlock()
	if dns == "dc1" {
		t.Fatal("DNS would be steered back at the fenced source from its unread tracker")
	}
}
