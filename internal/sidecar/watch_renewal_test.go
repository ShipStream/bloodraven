package sidecar

import (
	"context"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
)

func (r *fenceRig) anchoredAt() time.Time {
	r.fm.mu.Lock()
	defer r.fm.mu.Unlock()
	return r.fm.leaseAnchor
}

// A peer that could not attest an operator outage makes this site's lease
// the only thing that keeps its MySQL writable without the operator, so the
// watch runs while there is one.
func TestOperatorWatch_RunsWhileAPeerCannotAttest(t *testing.T) {
	modern := &PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true}
	rig := newPodRig(t)
	asked := func() bool {
		before := rig.queries()
		rig.watch()
		return rig.queries() > before
	}
	rig.fm.noteOperatorProtocol(0, FenceProtocol)
	if asked() {
		t.Error("the watch ran before the first ping of the peer")
	}
	for _, step := range []struct {
		name string
		peer *PeerPing
		want bool
	}{
		{"peer answers", modern, false},
		{"peer unreachable", nil, true},
		{"peer back", modern, false},
		{"peer before protocol 2", &PeerPing{}, true},
		{"peer upgraded", modern, false},
		{"peer's MySQL is down", &PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true, MySQLDown: true}, true},
		{"peer's MySQL is back", modern, false},
	} {
		rig.setPeer(step.peer)
		rig.tick()
		if got := asked(); got != step.want {
			t.Errorf("%s: watch asked the operator: %v, want %v", step.name, got, step.want)
		}
	}
	// An older operator would count the requests as its served deadline.
	rig.setPeer(nil)
	rig.tick()
	rig.fm.noteOperatorProtocol(rig.fm.nextViewSeq(), FenceProtocolLease)
	if asked() {
		t.Error("the watch asked an operator before protocol 3")
	}
}

// With its peer down, a primary that loses the operator holds a lease
// counted from about a second before the loss, not up to a tick before it.
func TestOperatorWatch_KeepsTheLeaseFreshWhileAPeerIsDown(t *testing.T) {
	rig := newPodRig(t)
	rig.setOperator(activePodIs("iad", testPod))
	rig.setPeer(nil)
	rig.tick()
	for range 4 {
		rig.watch()
	}
	lost := rig.clk.Now() // the operator goes away right before the next tick
	rig.setOperator(nil)
	for rig.clk.Now().Sub(lost) < rig.fm.leaseTimeout {
		rig.watch()
		rig.fm.WatchdogCheck(context.Background())
		if rig.clk.Now().Sub(lost)%(5*time.Second) == time.Second {
			rig.fm.Check(context.Background())
		}
		if rig.db.superReadOnly && rig.clk.Now().Sub(lost) < rig.fm.leaseTimeout-time.Second {
			t.Fatalf("fenced %s after the last answer; the lease is %s", rig.clk.Now().Sub(lost), rig.fm.leaseTimeout)
		}
	}
	// The lease is not longer than before.
	for range 6 {
		rig.watch()
		rig.fm.Check(context.Background())
	}
	if !rig.db.superReadOnly {
		t.Fatal("still writable without the operator and without a peer, past the lease")
	}
}

// An answer to the watch renews the lease or moves its anchor by the rules
// of the tick's answers, and writes nothing else: not the view, not the
// order of the tick's answers, not the operator's reachability.
func TestOperatorWatch_AnswerRenewsOrAnchorsOnly(t *testing.T) {
	demotesPdx := func(site, pod string) *ActiveSiteAnswer {
		a := activePodIs(site, pod)
		a.Demotes = []Demotion{{Site: "pdx", Token: "t1"}}
		return a
	}
	for _, tc := range []struct {
		name            string
		cached          []Demotion
		answer          *ActiveSiteAnswer
		renews, anchors bool
		applied         bool // the watch writes the view, as before
	}{
		{name: "this site and pod", answer: activePodIs("iad", testPod), renews: true, anchors: true},
		{name: "this site, no pod", answer: activeIs("iad"), renews: true, anchors: true},
		{name: "no active site", answer: noActiveAnswer(), renews: true, anchors: true},
		{name: "another site", answer: activeIs("pdx"), anchors: true},
		{name: "another pod of this site", answer: activePodIs("iad", "mysql-iad-other")},
		{name: "not accepted, this pod", answer: &ActiveSiteAnswer{ActiveSite: "iad", ActivePod: testPod, Protocol: FenceProtocol}, renews: true, anchors: true},
		{name: "not accepted, no pod", answer: &ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocol}},
		{name: "not accepted, another site", answer: &ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocol}},
		{name: "another site's demotion, cached", cached: []Demotion{{Site: "pdx", Token: "t1"}}, answer: demotesPdx("iad", testPod), renews: true, anchors: true},
		{name: "another site's demotion, new", answer: demotesPdx("iad", testPod), renews: true, anchors: true, applied: true},
		{name: "this site demoted, cached and answered", cached: []Demotion{{Site: "iad", Token: "t1"}}, answer: demoteIad("t1")},
		{name: "this site demoted, new", answer: demoteIad("t2"), applied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newPodRig(t)
			rig.setPeer(nil)
			rig.tick()
			if tc.cached != nil {
				rig.setOperator(&ActiveSiteAnswer{Demotes: tc.cached, Protocol: FenceProtocol, Accepted: true})
				rig.db.readOnly, rig.db.superReadOnly = true, true
				rig.tick()
			}
			rig.fm.mu.Lock()
			reachable, since := rig.fm.operatorReachable, rig.fm.reachableSince
			rig.fm.mu.Unlock()
			view, viewApplied := rig.fm.topology.Snapshot(), rig.fm.viewApplied
			lease, anchor := rig.leaseRenewedAt(), rig.anchoredAt()

			rig.setOperator(tc.answer)
			before := rig.queries()
			rig.watch()
			if rig.queries() == before {
				t.Fatal("the watch did not ask")
			}
			if got := rig.leaseRenewedAt().Equal(rig.clk.Now()); got != tc.renews {
				t.Errorf("renewed the lease: %v (from %s to %s), want %v", got, lease, rig.leaseRenewedAt(), tc.renews)
			}
			if !tc.renews && !rig.leaseRenewedAt().Equal(lease) {
				t.Errorf("the lease moved from %s to %s", lease, rig.leaseRenewedAt())
			}
			if got := rig.anchoredAt().After(anchor); got != tc.anchors {
				t.Errorf("moved the anchor: %v, want %v", got, tc.anchors)
			}
			if !tc.applied {
				if got := rig.fm.topology.Snapshot(); !reflect.DeepEqual(got, view) || rig.fm.viewApplied != viewApplied {
					t.Errorf("the watch wrote the view: %+v (order %d), was %+v (%d)", got, rig.fm.viewApplied, view, viewApplied)
				}
			}
			rig.fm.mu.Lock()
			defer rig.fm.mu.Unlock()
			if rig.fm.operatorReachable != reachable || !rig.fm.reachableSince.Equal(since) {
				t.Error("the watch wrote the operator's reachability")
			}
		})
	}
}

// The lease is dated from when the watch's request was sent, never moves
// back, and an answer the tick would drop as older than the cache renews
// nothing.
func TestOperatorWatch_LateAnswerRenewsNothing(t *testing.T) {
	at := func(rig *fenceRig, d time.Duration, seq uint64) sentReport {
		return sentReport{seq: seq, at: rig.clk.Now().Add(d), sent: true}
	}
	setup := func(t *testing.T) *fenceRig {
		rig := newPodRig(t)
		rig.setPeer(nil)
		rig.tick()
		rig.tick()
		return rig
	}
	t.Run("older than the tick's answer", func(t *testing.T) {
		rig := setup(t)
		lease, anchor := rig.leaseRenewedAt(), rig.anchoredAt()
		rig.fm.renewFromWatch(at(rig, time.Second, rig.fm.viewApplied-1), *activeIs("iad"))
		if !rig.leaseRenewedAt().Equal(lease) || !rig.anchoredAt().Equal(anchor) {
			t.Error("an answer older than the cached view renewed the lease")
		}
	})
	t.Run("never back in time", func(t *testing.T) {
		rig := setup(t)
		lease, anchor := rig.leaseRenewedAt(), rig.anchoredAt()
		rig.fm.renewFromWatch(at(rig, -time.Second, rig.fm.nextViewSeq()), *activeIs("iad"))
		if !rig.leaseRenewedAt().Equal(lease) || !rig.anchoredAt().Equal(anchor) {
			t.Error("the lease moved back")
		}
	})
	t.Run("sent before another site's demotion was learned", func(t *testing.T) {
		rig := setup(t)
		seq := rig.fm.nextViewSeq()
		rig.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Demotes: []Demotion{{Site: "pdx", Token: "t1"}}, Protocol: FenceProtocol, Accepted: true})
		rig.watch()
		lease := rig.leaseRenewedAt()
		rig.fm.renewFromWatch(at(rig, time.Second, seq), *activeIs("iad"))
		if !rig.leaseRenewedAt().Equal(lease) {
			t.Error("an answer that drops a demotion learned after its request renewed the lease")
		}
	})
}

// A slow answer renews the lease from its request, not from its arrival.
func TestOperatorWatch_DatesTheLeaseFromTheRequest(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	const delay = 2 * time.Second
	fm := newTopologyFencingMonitor(&netMysql{}, clk, &TopologyCache{}, []routingRoute{
		{"/active-site", func(r *http.Request) (*http.Response, error) {
			clk.Advance(delay)
			return jsonResponse(http.StatusOK, *activeIs("iad"))(r)
		}},
	})
	fm.SeedStartupGrace(clk.Now())
	fm.noteOperatorProtocol(0, FenceProtocol)
	fm.noteProbeFailed(context.DeadlineExceeded)
	clk.Advance(time.Second)
	sent := clk.Now()
	fm.OperatorWatchCheck(context.Background())
	fm.mu.Lock()
	defer fm.mu.Unlock()
	if !fm.lastBloodravenOK.Equal(sent) || !fm.leaseAnchor.Equal(sent) {
		t.Errorf("lease from %s, anchor %s; want both from the request's send %s", fm.lastBloodravenOK, fm.leaseAnchor, sent)
	}
}
