package sidecar

import (
	"context"
	"testing"
	"time"
)

// noActiveAnswer is an accepted answer naming no active site: what the
// candidate of an emergency promotion attempt hears while the attempt is
// unresolved (the operator names neither it nor its pod).
func noActiveAnswer() *ActiveSiteAnswer {
	return &ActiveSiteAnswer{Protocol: FenceProtocol, Accepted: true}
}

// Fix round 5, codex F1: the candidate of an emergency promotion attempt
// hears answers that name no active site, which renew its lease. Its
// super_read_only clear installed and its read_only clear was evaluated in
// time and stalls; right after, the site is cut off from the operator and
// its peers, so its sidecar never learns the demotion the operator
// publishes when it fails over elsewhere. The clear installs shortly before
// the lease of the last answer runs out, before the sidecar has a fence
// reason, so no episode ends the session. Before the fix the writable read
// rearmed a full lease from the install: the server stayed writable a lease
// past the operator's bound (its demotion plus the lease), while the
// operator promoted another site on that bound. The writable read is no
// operator grant: the sidecar fences it once the lease of its last answer
// runs out, within a tick and its fence budget.
func TestPromotionSessions_LateInstallRenewsNoLease(t *testing.T) {
	pm := &promoMysql{}
	rig := newPromoRig(t, pm)
	rig.setOperator(noActiveAnswer())
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.tick()
	rig.tick()
	// The attempt: its super_read_only clear installed, its read_only
	// clear evaluated and stalled; the operator's answer of this tick is
	// the last one.
	pm.sessions = 1
	rig.db.superReadOnly = false
	rig.tick()
	if pm.ends != 0 {
		t.Fatalf("setup: the sidecar ended the promotion sessions (%d) of a promotion in the operator's contact", pm.ends)
	}
	lastAnswer := rig.clk.Now()
	rig.setOperator(nil)
	rig.setPeer(nil)
	lease := rig.fm.leaseTimeout
	budget := rig.fm.timing.FenceBudget()
	step := func() {
		rig.clk.Advance(time.Second)
		rig.fm.WatchdogCheck(context.Background())
		if rig.clk.Now().Sub(lastAnswer)%(5*time.Second) == 0 {
			rig.fm.Check(context.Background())
		}
	}
	for rig.clk.Now().Sub(lastAnswer) < lease-3*time.Second {
		step()
	}
	if pm.ends != 0 || !rig.db.readOnly {
		t.Fatalf("setup: the session was ended (%d) or the clear installed before the release", pm.ends)
	}
	// The stall ends: the evaluated clear installs, and its session ends.
	pm.release()
	pm.sessions = 0
	installed := rig.clk.Now()
	bound := lastAnswer.Add(lease + rig.fm.checkInterval + budget)
	var fencedAt time.Time
	for fencedAt.IsZero() && rig.clk.Now().Before(installed.Add(lease+time.Minute)) {
		step()
		if rig.db.readOnly && rig.db.superReadOnly {
			fencedAt = rig.clk.Now()
		}
	}
	switch {
	case fencedAt.IsZero():
		t.Fatalf("the server stayed writable a lease after the late install (%s)", installed)
	case fencedAt.After(bound):
		t.Fatalf("the server was fenced at +%s after the last answer, past its lease, a tick and the fence budget (+%s): the late install renewed the lease",
			fencedAt.Sub(lastAnswer), bound.Sub(lastAnswer))
	}
}

// rearm runs the operator lease from the latest operator answer that
// renewed it or anchors it, never from the lift: an answer naming no
// active site or this pod renews and anchors; an accepted answer naming
// another site anchors (a planned target is lifted while the answers name
// the source); one that demotes this site, names another pod of it, or
// whose report the operator did not accept anchors nothing.
func TestRearm_RunsTheLeaseFromTheOperatorsWord(t *testing.T) {
	for _, tc := range []struct {
		name    string
		answer  *ActiveSiteAnswer
		anchors bool
	}{
		{"no active site", noActiveAnswer(), true},
		{"this site and pod", activePodIs("iad", testPod), true},
		{"another site", activeIs("pdx"), true},
		{"another site, demoting this one", &ActiveSiteAnswer{ActiveSite: "pdx", Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, Accepted: true}, false},
		{"another pod of this site", activePodIs("iad", "mysql-iad-other"), false},
		{"another site, report not accepted", &ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocol}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newPodRig(t)
			rig.setPeer(nil)
			rig.db.readOnly, rig.db.superReadOnly = true, true
			// The startup grace (the monitor's own) stands; then one answer.
			rig.clk.Advance(5 * time.Second)
			rig.setOperator(tc.answer)
			rig.fm.Check(context.Background())
			answeredAt := rig.clk.Now()
			rig.setOperator(nil)
			rig.clk.Advance(10 * time.Second)
			// A lift: the operator's, a human's or a late clear's.
			rig.db.readOnly, rig.db.superReadOnly = false, false
			rig.fm.Check(context.Background())
			got := rig.leaseRenewedAt()
			want := answeredAt
			if !tc.anchors {
				// Only the startup grace, which rearm takes back: no
				// operator answer anchors the lease.
				want = time.Time{}
			}
			if !got.Equal(want) {
				t.Fatalf("lease runs from %s after the lift, want %s (the answer at %s)", got, want, answeredAt)
			}
		})
	}
}
