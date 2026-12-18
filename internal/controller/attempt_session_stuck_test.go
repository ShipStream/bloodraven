package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// demotesSite reports whether tm's /active-site answer lists site in
// demotes.
func demotesSite(tm *TopologyManager, site string) bool {
	ans, _ := tm.AnswerActiveSite(nil)
	_, member := ans.DemotionOf(site)
	return member
}

// Fix round 4: the attempt's session stays listed after the resolution's
// KILL (a clear the server evaluated, stalled on a lock). Within the
// sidecars' fence budget nothing more happens; past it the candidate is
// demoted (held under the attempt's owner, listed in every answer's
// demotes, one WARN line and one Event), while the attempt stays
// unresolved. A restart (its sidecar killed mysqld) gives a new boot: the
// next resolution resolves the attempt and the demotion ends.
func TestEmergencyAttemptResolve_StuckSessionDemotesTheCandidate(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.listed[eatConnID], f.dc2.stuck = true, true
	f.restore(t, f.prepared())
	f.tm.killWaitSleep = func(_ context.Context, d time.Duration) error {
		f.clk.Advance(d)
		return nil
	}
	ctx := context.Background()
	bound := attemptSessionStuckBound(f.tm.cfg.SidecarFence)
	if bound <= 0 {
		t.Fatalf("bound %s", bound)
	}

	f.tm.resolveEmergencyAttempts(ctx)
	if demotesSite(f.tm, "dc2") || f.tm.heldSite("dc2") {
		t.Fatal("dc2 was demoted on the first resolution that found the session listed")
	}
	if !f.tm.unresolvedAttemptCandidate("dc2") {
		t.Fatal("the attempt is not unresolved")
	}
	f.events()

	f.clk.Advance(bound)
	f.tm.resolveEmergencyAttempts(ctx)
	if !demotesSite(f.tm, "dc2") {
		t.Fatalf("dc2 is not in demotes although the session stayed listed after KILL past %s", bound)
	}
	if !f.tm.unresolvedAttemptCandidate("dc2") {
		t.Fatal("the demotion resolved the attempt")
	}
	demotedEvents := func(evs []string) int {
		n := 0
		for _, e := range evs {
			if strings.Contains(e, " FailoverAttemptUnresolved ") && strings.Contains(e, "is demoted so its sidecar ends the session or restarts mysqld") {
				n++
			}
		}
		return n
	}
	if n := demotedEvents(f.events()); n != 1 {
		t.Fatalf("%d demotion Events, want 1", n)
	}
	// Later polls keep it, without another Event.
	f.clk.Advance(time.Second)
	f.tm.resolveEmergencyAttempts(ctx)
	if !demotesSite(f.tm, "dc2") {
		t.Fatal("a later resolution dropped the demotion while the session is still listed")
	}
	if n := demotedEvents(f.events()); n != 0 {
		t.Fatalf("%d more demotion Events, want none", n)
	}

	// The candidate restarted: a new boot, the connection id reused.
	f.dc2.mu.Lock()
	f.dc2.identity.BootTime = eatBoot + 3600
	f.dc2.mu.Unlock()
	f.clk.Advance(time.Second)
	f.tm.resolveEmergencyAttempts(ctx)
	if f.tm.unresolvedAttemptCandidate("dc2") {
		t.Fatal("the attempt is still unresolved after the restart")
	}
	if demotesSite(f.tm, "dc2") || f.tm.heldSite("dc2") {
		t.Fatal("dc2 is still demoted after the attempt resolved")
	}
}

// A resolution that cannot read the candidate (its restart in progress)
// keeps the demotion; one that reads it with the session gone ends it,
// before the attempt's outcome.
func TestEmergencyAttemptResolve_StuckSessionDemotionEndsWhenTheSessionIsGone(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.listed[eatConnID], f.dc2.stuck = true, true
	f.restore(t, f.prepared())
	f.tm.killWaitSleep = func(_ context.Context, d time.Duration) error {
		f.clk.Advance(d)
		return nil
	}
	ctx := context.Background()
	f.tm.resolveEmergencyAttempts(ctx)
	f.clk.Advance(attemptSessionStuckBound(f.tm.cfg.SidecarFence))
	f.tm.resolveEmergencyAttempts(ctx)
	if !demotesSite(f.tm, "dc2") {
		t.Fatal("setup: dc2 is not demoted")
	}

	f.dc2.mu.Lock()
	f.dc2.pinErr = errors.New("connection refused")
	f.dc2.mu.Unlock()
	f.tm.resolveEmergencyAttempts(ctx)
	if !demotesSite(f.tm, "dc2") {
		t.Fatal("a resolution that could not reach dc2 ended its demotion")
	}

	// The stall ended on its own: the session is gone. The candidate's
	// set diverged from the watermark, so the attempt stays unresolved
	// (only its data leaves it open), but no session is left for a
	// sidecar episode to end: the demotion ends.
	f.dc2.mu.Lock()
	f.dc2.pinErr = nil
	delete(f.dc2.listed, eatConnID)
	f.dc2.mu.Unlock()
	f.dc2.mockMySQL.mu.Lock()
	f.dc2.mockMySQL.gtidExecuted = "99999999-9999-9999-9999-999999999999:1-3"
	f.dc2.mockMySQL.mu.Unlock()
	f.tm.resolveEmergencyAttempts(ctx)
	if !f.tm.unresolvedAttemptCandidate("dc2") {
		t.Fatal("setup: the diverged attempt resolved")
	}
	if demotesSite(f.tm, "dc2") || f.tm.heldSite("dc2") {
		t.Fatal("dc2 is still demoted after its session was found gone")
	}
}

// Another operation's hold of the candidate is neither taken over nor
// ended by the attempt's.
func TestBeginAttemptHoldLeavesAnotherOwnersHold(t *testing.T) {
	f := newEatFixture(t)
	f.tm.beginOperatorFenceHoldFor("dc2", holdOwnerHandoff)
	if f.tm.beginAttemptHold("dc2", attemptHoldOwner("attempt-1")) {
		t.Fatal("the attempt took over the handoff's hold")
	}
	f.tm.settleAttemptHolds()
	if !f.tm.heldSite("dc2") {
		t.Fatal("settleAttemptHolds ended the handoff's hold")
	}
	f.tm.endOperatorFenceHold("dc2")
	if !f.tm.beginAttemptHold("dc2", attemptHoldOwner("attempt-1")) {
		t.Fatal("the attempt could not hold dc2 once the handoff's hold ended")
	}
	// No tracked attempt holds it: the next settle ends it.
	f.tm.settleAttemptHolds()
	if f.tm.heldSite("dc2") {
		t.Fatal("an attempt hold without its attempt survived settleAttemptHolds")
	}
}

// demotionToken is the token tm's answer demotes site with ("" when none).
func demotionToken(tm *TopologyManager, site string) string {
	ans, _ := tm.AnswerActiveSite(nil)
	tok, _ := ans.DemotionOf(site)
	return tok
}

// Fix round 5, codex F7: the attempt's hold of its candidate stands while
// another site is the unique writable one. The polls observe dc1 writable
// and active; before the fix the publisher ended dc2's attempt hold on
// every answer and poll (holdsLocked), and each poll took it again under a
// new token, so a candidate sidecar that already stood in a mismatch
// episode never saw a demotion it could act on. The hold now keeps one
// token across polls and answers until settleAttemptHolds ends it.
func TestAttemptHold_StandsWhileAnotherSiteIsActive(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.listed[eatConnID], f.dc2.stuck = true, true
	f.restore(t, f.prepared())
	f.tm.killWaitSleep = func(_ context.Context, d time.Duration) error {
		f.clk.Advance(d)
		return nil
	}
	ctx := context.Background()
	f.tm.resolveEmergencyAttempts(ctx)
	f.clk.Advance(attemptSessionStuckBound(f.tm.cfg.SidecarFence))
	f.tm.resolveEmergencyAttempts(ctx)
	if !f.tm.heldSite("dc2") {
		t.Fatal("setup: dc2 is not held")
	}

	// dc1 is writable again, and the polls observe it as the only
	// writable site.
	f.dc1.mockMySQL.mu.Lock()
	f.dc1.mockMySQL.readOnly, f.dc1.mockMySQL.superReadOnly = false, false
	f.dc1.mockMySQL.mu.Unlock()
	var token string
	for i := 0; i < 4; i++ {
		f.clk.Advance(time.Second)
		f.tm.Poll(ctx)
		f.tm.mu.RLock()
		active := f.tm.activeSiteLocked()
		f.tm.mu.RUnlock()
		if active != "dc1" {
			continue
		}
		got := demotionToken(f.tm, "dc2")
		if got == "" {
			t.Fatalf("poll %d: dc1 is observed active and dc2's attempt hold is gone from the answer, its session still listed", i)
		}
		if token != "" && got != token {
			t.Fatalf("poll %d: dc2 is demoted under a new token %q (was %q): its sidecar would see a new demotion every poll", i, got, token)
		}
		token = got
		// An answer between polls keeps it too.
		if demotionToken(f.tm, "dc2") != token {
			t.Fatal("an answer ended the attempt's hold")
		}
	}
	if token == "" {
		t.Fatal("setup: the polls never observed dc1 as the active site")
	}
	if !f.tm.unresolvedAttemptCandidate("dc2") {
		t.Fatal("setup: the attempt resolved")
	}

	// The session ends (a restart of dc2): settleAttemptHolds ends the hold.
	f.dc2.mu.Lock()
	delete(f.dc2.listed, eatConnID)
	f.dc2.identity.BootTime = eatBoot + 3600
	f.dc2.mu.Unlock()
	f.clk.Advance(time.Second)
	f.tm.resolveEmergencyAttempts(ctx)
	if f.tm.heldSite("dc2") {
		t.Fatal("dc2 is still held after a resolution read its session gone")
	}
}
