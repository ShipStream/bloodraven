package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

// promotedGate is a gate fixture whose dc1 was the observed primary and
// whose dc2 was just promoted, its confirmation having named pod ("" for
// a confirmation that named none). No poll has run since.
func promotedGate(t *testing.T, pod string) *TopologyManager {
	t.Helper()
	tm, _, site1, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	if tm.lastPrimarySite != "dc1" || tm.lastPrimaryPod != gatePod("dc1") {
		t.Fatalf("setup: last primary %q on %q, want dc1", tm.lastPrimarySite, tm.lastPrimaryPod)
	}
	site1.setReadOnly(false)
	tm.mu.Lock()
	tm.getSite("dc2").writablePod = pod
	if pod != "" {
		tm.promotedPodNoted = "dc2"
	}
	tm.mu.Unlock()
	clk.Advance(time.Second)
	tm.recordFailover(context.Background(), clk.Now(), "dc2", "")
	return tm
}

func snapshotLastPrimary(t *testing.T, tm *TopologyManager) v1beta1.LastPrimaryPod {
	t.Helper()
	st := &v1beta1.MysqlFailoverGroupStatus{FenceGate: &v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{Site: "dc1", Pod: gatePod("dc1")}}}
	if !MergeTopologySnapshotStatus(st, tm.buildSnapshot(nil)) {
		t.Fatal("merge refused")
	}
	return *st.FenceGate.LastPrimary
}

// A recorded promotion moves the last primary, in memory and in status, as
// one site and pod pair, and the fenced source's tracker, which no poll has
// read since, does not take it back.
func TestLastPrimary_MovesWithARecordedPromotion(t *testing.T) {
	tm := promotedGate(t, gatePod("dc2"))
	if tm.lastPrimarySite != "dc2" || tm.lastPrimaryPod != gatePod("dc2") {
		t.Fatalf("last primary %q on %q right after the promotion, want dc2", tm.lastPrimarySite, tm.lastPrimaryPod)
	}
	if lp := snapshotLastPrimary(t, tm); lp.Site != "dc2" || lp.Pod != gatePod("dc2") {
		t.Fatalf("status.fenceGate.lastPrimary = %+v before a poll observed dc2, want dc2 with its pod", lp)
	}
	if tm.lastPrimarySite != "dc2" {
		t.Fatalf("the snapshot moved the last primary back to %q", tm.lastPrimarySite)
	}
}

// A promotion whose confirmation named no pod leaves the last primary to
// the next observation: never the target without a pod, nor with the
// source's.
func TestLastPrimary_WaitsForAnObservationWithoutThePod(t *testing.T) {
	tm := promotedGate(t, "")
	if lp := snapshotLastPrimary(t, tm); lp.Site != "dc1" || lp.Pod != gatePod("dc1") {
		t.Fatalf("status.fenceGate.lastPrimary = %+v, want dc1 until dc2 is observed", lp)
	}
	tm.mu.Lock()
	tm.sites[0].state, tm.sites[0].unreadSincePromotion = state.StateReadOnly, false
	tm.sites[1].state, tm.sites[1].unreadSincePromotion, tm.sites[1].writablePod = state.StateWritable, false, gatePod("dc2")
	tm.mu.Unlock()
	if lp := snapshotLastPrimary(t, tm); lp.Site != "dc2" || lp.Pod != gatePod("dc2") {
		t.Fatalf("status.fenceGate.lastPrimary = %+v once dc2 was observed, want dc2 with its pod", lp)
	}
}

// A manager that takes over a promotion its retired predecessor recorded
// takes the last primary with it.
func TestLastPrimary_AdoptedWithARetiredManagersPromotion(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.adoptRecordedPromotion(pendingPromotionRecord{target: "dc2", at: clk.Now(), fencedSource: "dc1", targetPod: gatePod("dc2")})
	if lp := snapshotLastPrimary(t, tm); lp.Site != "dc2" || lp.Pod != gatePod("dc2") {
		t.Fatalf("status.fenceGate.lastPrimary = %+v after the adoption, want dc2 with its pod", lp)
	}
}

// The retry of a rejected status write carries the current last primary, not
// the active site of now with the pod of then.
func TestLastPrimary_StatusRetryWritesAPair(t *testing.T) {
	tm := promotedGate(t, gatePod("dc2"))
	tm.mu.Lock()
	tm.promotedSite, tm.promotionAwaitingPoll, tm.topologyGeneration = "", "", 7
	tm.deploymentActiveSite = "dc2"
	tm.sites[0].state, tm.sites[1].state = state.StateReadOnly, state.StateWritable
	rejected := TopologySnapshot{TopologyGeneration: 6, ActiveSite: "dc1", ActivePod: gatePod("dc1"),
		LastPrimarySite: "dc1", LastPrimaryPod: gatePod("dc1"), FenceGateKnown: true}
	tm.statusRetrySnapshot = &rejected
	tm.statusWriteFailed = true
	tm.mu.Unlock()
	var got []TopologySnapshot
	tm.StatusCallback = func(s TopologySnapshot) { got = append(got, s) }
	tm.sites[0].mysql.(*mockMySQL).setReadOnly(true)
	pollN(tm, 1)
	if len(got) == 0 {
		t.Fatal("the rejected snapshot was not retried")
	}
	s := got[0]
	if s.LastPrimarySite != "dc2" || s.LastPrimaryPod != gatePod("dc2") || (s.ActiveSite == "dc2" && s.ActivePod == gatePod("dc1")) {
		t.Fatalf("retried snapshot: active %q on %q, last primary %q on %q; want dc2 with its own pod",
			s.ActiveSite, s.ActivePod, s.LastPrimarySite, s.LastPrimaryPod)
	}
}

// Inside the cooldown only the last failover's target may be promoted
// again, and only while nothing says another site was primary since or is
// writable now.
func TestRepromotionAt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*TopologyManager)
		target string
		want   bool
	}{
		{"the last failover's target", nil, "dc2", true},
		{"another site", nil, "dc1", false},
		{"another site was active since", func(tm *TopologyManager) { tm.lastActiveSite = "dc1" }, "dc2", false},
		{"another last primary", func(tm *TopologyManager) { tm.fence.writer.site = "dc1" }, "dc2", false},
		{"no active site recorded", func(tm *TopologyManager) { tm.lastActiveSite = "" }, "dc2", true},
		{"no last primary", func(tm *TopologyManager) { tm.fence.writer = lastWriter{} }, "dc2", false},
		{"last primary without its pod", func(tm *TopologyManager) { tm.fence.writer.pods = []string{""} }, "dc2", false},
		{"another pod of the site answers", func(tm *TopologyManager) { tm.sites[1].polledPod = "mysql-dc2-b" }, "dc2", false},
		{"another pod answers, and the last primary's has ended", func(tm *TopologyManager) {
			tm.sites[1].polledPod = "mysql-dc2-b"
			tm.noteEndedLocked("dc2", gatePod("dc2"), endedTerminated, tm.clock.Now())
		}, "dc2", true},
		{"another pod answers, and the last primary's lease ran out", func(tm *TopologyManager) {
			tm.sites[1].polledPod = "mysql-dc2-b"
			tm.noteEndedLocked("dc2", gatePod("dc2"), endedLeaseExpired, tm.clock.Now())
		}, "dc2", true},
		{"the pod that answers is not known", func(tm *TopologyManager) { tm.sites[1].polledPod = "" }, "dc2", false},
		{"an earlier pod is not excluded", func(tm *TopologyManager) { tm.fence.writer.pods = []string{"mysql-dc2-old", gatePod("dc2")} }, "dc2", false},
		{"a site is writable", func(tm *TopologyManager) { tm.sites[0].state = state.StateWritable }, "dc2", false},
		{"twice already", func(tm *TopologyManager) { tm.repromotions = maxReassertUndoRetries }, "dc2", false},
		{"the cooldown runs from another event", func(tm *TopologyManager) { tm.lastFailover = tm.lastFailover.Add(-time.Second) }, "dc2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			at := clk.Now()
			tm.lastFailover, tm.lastFailoverTarget = at, "dc2"
			tm.lastActiveSite, tm.lastPrimarySite = "dc2", "dc2"
			tm.lastPrimaryPod, tm.lastPrimaryAt = gatePod("dc2"), at
			tm.fence.writer = lastWriter{site: "dc2", pods: []string{gatePod("dc2")}}
			tm.sites[1].polledPod = gatePod("dc2")
			tm.sites[0].state, tm.sites[1].state = state.StateUnreachable, state.StateReadOnly
			if tc.mutate != nil {
				tc.mutate(tm)
			}
			when, pod, ok := tm.repromotionAt(tc.target, at)
			if ok != tc.want {
				t.Fatalf("may promote %s again: %v, want %v", tc.target, ok, tc.want)
			}
			if ok && !when.Equal(at.Add(failoverRetryBackoff)) {
				t.Errorf("from %s, want %s", when, at.Add(failoverRetryBackoff))
			}
			if ok && pod != tm.sites[1].polledPod {
				t.Errorf("on pod %q, want %q", pod, tm.sites[1].polledPod)
			}
		})
	}
}

// A promotion that could not identify the pod it made writable may have left
// a writer the operator cannot name. The site is not promoted again
// inside the cooldown, on that pod or another, until a poll has read it
// writable.
func TestRepromotionAt_UnconfirmedPromotionWaitsOutTheCooldown(t *testing.T) {
	tm := promotedGate(t, gatePod("dc2"))
	clk := tm.clock.(interface{ Advance(time.Duration) })
	mayAgain := func() bool {
		tm.mu.Lock()
		tm.sites[0].state, tm.sites[1].state = state.StateUnreachable, state.StateReadOnly
		at := tm.lastFailover
		tm.mu.Unlock()
		_, _, ok := tm.repromotionAt("dc2", at)
		return ok
	}
	if !mayAgain() {
		t.Fatal("setup: a confirmed promotion's target may not be promoted again")
	}
	// dc2 is promoted again, and this time nothing confirms it.
	clk.Advance(20 * time.Second)
	tm.recordFailover(context.Background(), tm.clock.Now(), "dc2", "")
	if tm.lastPrimarySite != "dc2" || tm.lastPrimaryPod != gatePod("dc2") {
		t.Fatalf("setup: last primary %q on %q", tm.lastPrimarySite, tm.lastPrimaryPod)
	}
	if mayAgain() {
		t.Fatal("dc2 may be promoted again although nobody knows which pod its last promotion made writable")
	}
	// A poll reads it writable, on a named pod: known again.
	clk.Advance(2 * time.Second)
	tm.mu.Lock()
	tm.sites[1].state, tm.sites[1].unreadSincePromotion, tm.sites[1].writablePod = state.StateWritable, false, gatePod("dc2")
	tm.noteLastPrimaryLocked()
	tm.mu.Unlock()
	if !mayAgain() {
		t.Fatal("dc2 was read writable since its promotion and may still not be promoted again")
	}
}

// Between two candidates with the same data the picker takes the earlier
// one. Inside the cooldown it takes the last failover's target instead: any
// other would only wait the cooldown out. A site that holds anything the
// target lacks keeps its place.
func TestPickFreshestCandidate_PrefersTheRepromotedTarget(t *testing.T) {
	const a, b = "3e11fa47-71ca-11e1-9e33-c80aa9429562", "7d2c1a3e-0000-11e1-9e33-c80aa9429562"
	for _, tc := range []struct {
		name, first, target string
		repromotions        int
		after               time.Duration
		divergent           bool
		want                string
	}{
		{name: "equal sets", first: a + ":1-100", target: a + ":1-100", want: "dc2"},
		{name: "equal sets, promoted again too often", first: a + ":1-100", target: a + ":1-100", repromotions: maxReassertUndoRetries, want: "dc1"},
		{name: "equal sets, after the cooldown", first: a + ":1-100", target: a + ":1-100", after: 5 * time.Minute, want: "dc1"},
		{name: "equal sets, target divergent", first: a + ":1-100", target: a + ":1-100", divergent: true, want: "dc1"},
		{name: "the other site is ahead", first: a + ":1-101", target: a + ":1-100", want: "dc1"},
		{name: "the target is ahead", first: a + ":1-100", target: a + ":1-101", want: "dc2"},
		{name: "incomparable sets", first: a + ":1-100," + b + ":1", target: a + ":1-101", want: "dc1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm := promotedGate(t, gatePod("dc2"))
			tm.sites[0].mysql.(*mockMySQL).gtidExecuted = tc.first
			tm.sites[1].mysql.(*mockMySQL).gtidExecuted = tc.target
			tm.mu.Lock()
			tm.failoverCooldown, tm.repromotions = 5*time.Minute, tc.repromotions
			tm.sites[0].state, tm.sites[1].state = state.StateReadOnly, state.StateReadOnly
			tm.mu.Unlock()
			if tc.divergent {
				blockSite(tm, "dc2", b+":1", 1)
			}
			tm.clock.(interface{ Advance(time.Duration) }).Advance(tc.after)
			if got := tm.pickFreshestCandidate(context.Background(), []string{"dc1", "dc2"}); got != tc.want {
				t.Errorf("picked %q, want %q", got, tc.want)
			}
		})
	}
}

// A replacement manager in the same process (a spec edit) goes on with the
// count of promotions in a row, whether it restored the record from status
// already or takes it from its predecessor.
func TestRepromotions_CarriedToTheReplacementManager(t *testing.T) {
	old := promotedGate(t, gatePod("dc2"))
	old.repromotions = maxReassertUndoRetries
	for _, restored := range []bool{false, true} {
		tm, _, _, _ := newGateTopologyManager(t)
		if restored {
			tm.lastFailover, tm.lastFailoverTarget, tm.lastFailoverSequence = old.lastFailover, old.lastFailoverTarget, old.lastFailoverSequence
		}
		CarryRetiredFailoverRecord(tm, old)
		if tm.lastFailoverTarget != "dc2" || tm.repromotions != maxReassertUndoRetries {
			t.Errorf("restored=%v: target %q with %d promotions in a row, want dc2 with %d", restored, tm.lastFailoverTarget, tm.repromotions, maxReassertUndoRetries)
		}
	}
}

// A promotion of the site that is the last primary already moves the
// record's time in status, once: the next operator tells by it that the
// site was the primary after the latest failover.
func TestLastPrimary_StatusTimeFollowsAPromotionOfTheSameSite(t *testing.T) {
	tm := promotedGate(t, gatePod("dc2"))
	clk := tm.clock.(interface{ Advance(time.Duration) })
	st := &v1beta1.MysqlFailoverGroupStatus{}
	merge := func() v1beta1.LastPrimaryPod {
		t.Helper()
		if !MergeTopologySnapshotStatus(st, tm.buildSnapshot(nil)) {
			t.Fatal("merge refused")
		}
		return *st.FenceGate.LastPrimary
	}
	first := merge()
	clk.Advance(30 * time.Second)
	if got := merge(); got != first {
		t.Fatalf("an unchanged last primary was rewritten: %+v, was %+v", got, first)
	}
	tm.mu.Lock()
	tm.getSite("dc2").writablePod, tm.promotedPodNoted = gatePod("dc2"), "dc2"
	tm.mu.Unlock()
	tm.recordFailover(context.Background(), tm.clock.Now(), "dc2", "")
	again := merge()
	if again.Pod != gatePod("dc2") || again.ObservedAt.Time.Before(tm.lastFailover.Truncate(time.Second)) {
		t.Fatalf("lastPrimary = %+v after dc2 was promoted again at %s", again, tm.lastFailover)
	}
	clk.Advance(30 * time.Second)
	if got := merge(); got != again {
		t.Fatalf("an unchanged last primary was rewritten: %+v, was %+v", got, again)
	}
}

// A promotion bound to one pod sends nothing to another that answers in its
// place.
func TestPromote_OnlyPodRefusesAnotherPod(t *testing.T) {
	db := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc2-b"}
	f := NewFailoverController(testLogger())
	if _, err := f.promote(context.Background(), db, "dc2", promoteOptions{onlyPod: "mysql-dc2-a"}); err == nil || !strings.Contains(err.Error(), "mysql-dc2-b") {
		t.Fatalf("err = %v, want a refusal that names the pod reached", err)
	}
	db.mu.Lock()
	if !db.readOnly || !db.superReadOnly {
		t.Error("the other pod was made writable")
	}
	db.hostname = "mysql-dc2-a"
	db.mu.Unlock()
	if _, err := f.promote(context.Background(), db, "dc2", promoteOptions{onlyPod: "mysql-dc2-a"}); err != nil {
		t.Fatalf("the bound pod was refused: %v", err)
	}
}
