package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// promoteDirect runs the emergency promotion of candidate (site dc2) on
// its own, without an attempt marker.
func promoteDirect(t *testing.T, candidate mysql.Checker) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := NewFailoverController(testutil.TestLogger()).promote(ctx, candidate, "dc2", promoteOptions{})
	return err
}

// A candidate whose server keeps no connection attributes for the
// promotion's session (performance_schema off) is not promoted: the
// promotion is refused right after it identified the candidate, before the
// intent marker's wait and STOP REPLICA, so the candidate keeps
// replicating and stays read-only. Once the server keeps the tag the same
// promotion runs.
func TestPromoteRefusesASessionItsSidecarCannotFind(t *testing.T) {
	cand := catchUpCandidate("uuid1:1-10")
	cand.Mutate(func(s *testutil.FakeReplicaState) { s.PerformanceSchemaOff = true })

	err := promoteDirect(t, cand.Checker())
	var held *PromotionSessionUndiscoverableError
	if !errors.As(err, &held) {
		t.Fatalf("promote = %v, want a PromotionSessionUndiscoverableError", err)
	}
	if held.Transient() || held.Reason != mysql.PromotionUndiscoverablePerformanceSchemaOff || held.Site != "dc2" {
		t.Fatalf("refusal %+v, want a definite performanceSchemaOff refusal of dc2", held)
	}
	assertCandidateUntouched(t, cand)
	if st := cand.State(); !st.IORunning || !st.SQLRunning || !st.Configured {
		t.Fatalf("the refused candidate stopped replicating: %+v", st)
	}

	cand.Mutate(func(s *testutil.FakeReplicaState) { s.PerformanceSchemaOff = false })
	if err := promoteDirect(t, cand.Checker()); err != nil {
		t.Fatalf("promote once the server keeps the tag: %v", err)
	}
	if st := cand.State(); st.ReadOnly || st.SuperReadOnly {
		t.Fatalf("the candidate is still read-only: %+v", st)
	}
}

// A promotion pinned from the pool (a checker without the promotion's own
// connector) carries the operator's tag, not the promotion's: refused.
func TestPromoteRefusesAPoolSession(t *testing.T) {
	cand := catchUpCandidate("uuid1:1-10")
	pool := pinFromPool{Checker: cand.Checker()}
	err := promoteDirect(t, pool)
	var held *PromotionSessionUndiscoverableError
	if !errors.As(err, &held) || held.Reason != mysql.PromotionUndiscoverableTagMismatch || held.ProgramName != mysql.ProgramNameOperator {
		t.Fatalf("promote = %v, want a tagMismatch refusal naming the operator's tag", err)
	}
	assertCandidateUntouched(t, cand)
}

// pinFromPool hides the checker's PinPromotionSession, so the promotion
// pins from the pool.
type pinFromPool struct{ mysql.Checker }

// A check whose read fails (the connection broke after the
// identification) holds the promotion too, and says it is transient.
func TestPromoteHoldsWhenTheTagCannotBeRead(t *testing.T) {
	cand := catchUpCandidate("uuid1:1-10")
	ep := testutil.NewFakeEndpoint(cand)
	ep.OnStatement(func(q string) {
		if q == "SELECT @@global.read_only, @@global.super_read_only, @@hostname" {
			ep.Break()
		}
	})
	err := promoteDirect(t, ep.Checker())
	var held *PromotionSessionUndiscoverableError
	if !errors.As(err, &held) || !held.Transient() || held.reasonLabel() != promotionSessionReadFailed {
		t.Fatalf("promote = %v, want a transient refusal", err)
	}
	assertCandidateUntouched(t, cand)
}

// The topology's handling: a held promotion is retried the next poll,
// with a WARN and a rate-limited Warning Event saying which kind of
// refusal it was.
func TestRefusePromotionSessionUndiscoverableArmsTheRetry(t *testing.T) {
	f := newEatFixture(t)
	f.tm.refusePromotionSessionUndiscoverable(nil, &PromotionSessionUndiscoverableError{Site: "dc2", Reason: mysql.PromotionUndiscoverablePerformanceSchemaOff})
	f.tm.mu.RLock()
	reason, notBefore := f.tm.crossSiteRetryReason, f.tm.crossSiteRetryNotBefore
	f.tm.mu.RUnlock()
	if reason != CrossSiteRetryPromotionSession || notBefore.After(f.clk.Now()) {
		t.Fatalf("retry %q not before %s, want %q now", reason, notBefore, CrossSiteRetryPromotionSession)
	}
	events := f.events()
	if !eatHasEvent(events, v1beta1.EventFailoverPromotionSessionUndiscoverable) || !strings.Contains(strings.Join(events, "\n"), "performanceSchemaOff") {
		t.Fatalf("events %q, want a FailoverPromotionSessionUndiscoverable Warning naming performanceSchemaOff", events)
	}
	// Rate-limited: the next refusal within the interval raises none.
	f.tm.refusePromotionSessionUndiscoverable(nil, &PromotionSessionUndiscoverableError{Site: "dc2", Err: errors.New("invalid connection")})
	if events := f.events(); len(events) != 0 {
		t.Fatalf("a second Event within the interval: %q", events)
	}
	f.clk.Advance(attemptEventInterval)
	f.tm.refusePromotionSessionUndiscoverable(nil, &PromotionSessionUndiscoverableError{Site: "dc2", Err: errors.New("invalid connection")})
	if events := f.events(); len(events) != 1 || !strings.Contains(events[0], "could not read") {
		t.Fatalf("events %q, want one transient FailoverPromotionSessionUndiscoverable", events)
	}
}

// The poll's probe sets bloodraven_promotion_session_discoverable per
// primary-candidate site, at most every promotionSessionProbeInterval, and
// raises PromotionSessionUndiscoverable when a site turns undiscoverable.
func TestPromotionSessionProbeGauge(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	dc1 := testutil.NewFakeReplica(testutil.FakeReplicaState{ReadOnly: false})
	dc2 := catchUpCandidate("uuid1:1-10")
	cfg := testTopologyConfig()
	cfg.Namespace = "probe-ns"
	tm := NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1.Checker(), dc2.Checker()}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), clk)
	rec := record.NewFakeRecorder(20)
	tm.SetAttemptEvents(rec, &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "probe-ns"}})
	t.Cleanup(func() {
		metrics.DeleteSiteGauges("probe-ns", "lion", "dc1")
		metrics.DeleteSiteGauges("probe-ns", "lion", "dc2")
	})
	gauge := func(site string) float64 {
		return promtestutil.ToFloat64(metrics.PromotionSessionDiscoverable.WithLabelValues("probe-ns", "lion", site))
	}
	probe := func() {
		tm.startPromotionSessionProbes(context.Background())
		tm.detachedWork.Wait()
	}
	drain := func() []string {
		var out []string
		for {
			select {
			case e := <-rec.Events:
				out = append(out, e)
			default:
				return out
			}
		}
	}

	probe()
	if gauge("dc1") != 1 || gauge("dc2") != 1 {
		t.Fatalf("gauges dc1=%v dc2=%v, want 1", gauge("dc1"), gauge("dc2"))
	}
	if e := drain(); len(e) != 0 {
		t.Fatalf("events for discoverable sites: %q", e)
	}

	// The server turns undiscoverable: not read again within the interval.
	dc2.Mutate(func(s *testutil.FakeReplicaState) { s.PerformanceSchemaOff = true })
	before := len(dc2.Statements())
	probe()
	if got := len(dc2.Statements()); got != before {
		t.Fatalf("probed again within the interval: %q", dc2.Statements()[before:])
	}
	clk.Advance(promotionSessionProbeInterval)
	probe()
	if gauge("dc2") != 0 || gauge("dc1") != 1 {
		t.Fatalf("gauges dc1=%v dc2=%v, want 1 and 0", gauge("dc1"), gauge("dc2"))
	}
	if e := drain(); len(e) != 1 || !strings.Contains(e[0], v1beta1.EventPromotionSessionUndiscoverable) || !strings.Contains(e[0], "performanceSchemaOff") {
		t.Fatalf("events %q, want one PromotionSessionUndiscoverable naming performanceSchemaOff", e)
	}
	// Unchanged: no second Event.
	clk.Advance(promotionSessionProbeInterval)
	probe()
	if e := drain(); len(e) != 0 {
		t.Fatalf("an unchanged answer raised %q", e)
	}
	// A site whose poll probe failed is not read.
	dc2.Mutate(func(s *testutil.FakeReplicaState) { s.PerformanceSchemaOff = false })
	tm.mu.Lock()
	tm.sites[1].probeFailed = true
	tm.mu.Unlock()
	clk.Advance(promotionSessionProbeInterval)
	probe()
	if gauge("dc2") != 0 {
		t.Fatal("a site whose liveness probe failed was probed")
	}
	tm.mu.Lock()
	tm.sites[1].probeFailed = false
	tm.mu.Unlock()
	probe()
	if gauge("dc2") != 1 {
		t.Fatalf("gauge dc2=%v after the fix, want 1", gauge("dc2"))
	}
	if e := drain(); len(e) != 0 {
		t.Fatalf("turning discoverable raised %q", e)
	}
	// A halted manager writes no series; DeleteSiteGauges drops them.
	metrics.DeleteSiteGauges("probe-ns", "lion", "dc2")
	tm.HaltSiteMetrics()
	clk.Advance(promotionSessionProbeInterval)
	probe()
	if metrics.PromotionSessionDiscoverable.DeleteLabelValues("probe-ns", "lion", "dc2") {
		t.Fatal("a halted manager wrote the gauge")
	}
}

// fix round 6, codex F4: a definite refusal makes the picker pass the site
// over for an eligible candidate whose set contains its own, never for a
// candidate that lacks one of its transactions, a divergent one (the
// refused candidate being clean) or another refused one; a failed read of
// the tag changes no selection; a probe that answers discoverable ends it.
func TestPickFreshestCandidate_PassesOverAnUndiscoverableRefusal(t *testing.T) {
	const set = pickerUUID + ":1-100"
	for _, tc := range []struct {
		name       string
		other      string // follower-b's set
		divergent  bool   // follower-b carries a divergence report
		transient  bool   // follower-a's refusal was a failed read
		bothRefuse bool   // follower-b was refused too
		want       string
	}{
		{"equal set", set, false, false, false, "follower-b"},
		{"superset", pickerUUID + ":1-101", false, false, false, "follower-b"},
		{"lacks a transaction", pickerUUID + ":1-99", false, false, false, "follower-a"},
		{"divergent alternative", set, true, false, false, "follower-a"},
		{"failed read", set, false, true, false, "follower-a"},
		{"both refused", set, false, false, true, "follower-a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := &mockMySQL{readOnly: true, gtidExecuted: set}
			a := &mockMySQL{readOnly: true, gtidExecuted: set}
			b := &mockMySQL{readOnly: true, gtidExecuted: tc.other}
			tm := newConvergenceManager(t, threeCandidates(), primary, a, b)
			if tc.divergent {
				blockSite(tm, "follower-b", pickerErr+":1-5", 5)
			}
			refusal := &PromotionSessionUndiscoverableError{Site: "follower-a", Reason: mysql.PromotionUndiscoverablePerformanceSchemaOff}
			if tc.transient {
				refusal = &PromotionSessionUndiscoverableError{Site: "follower-a", Err: errors.New("invalid connection")}
			}
			tm.refusePromotionSessionUndiscoverable(nil, refusal)
			if tc.bothRefuse {
				tm.refusePromotionSessionUndiscoverable(nil, &PromotionSessionUndiscoverableError{Site: "follower-b", Reason: mysql.PromotionUndiscoverableTagMissing})
			}
			if got := tm.pickFreshestCandidate(context.Background(), []string{"follower-a", "follower-b"}); got != tc.want {
				t.Fatalf("winner %q, want %q", got, tc.want)
			}
			// The probe finds the site discoverable again (mysqld restarted
			// without the override): the refusal no longer counts.
			tm.recordPromotionSessionProbe(1, mysql.PromotionDiscoverability{Discoverable: true}, nil)
			if tc.name == "equal set" {
				if got := tm.pickFreshestCandidate(context.Background(), []string{"follower-a", "follower-b"}); got != "follower-a" {
					t.Fatalf("winner %q after follower-a turned discoverable, want follower-a", got)
				}
			}
		})
	}
}
