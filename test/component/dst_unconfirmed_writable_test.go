package component

import (
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

// newUnconfirmedWritableTM is a three-site group: dc1 the primary, dc2 the
// freshest replica, dc3 a replica one transaction behind.
func newUnconfirmedWritableTM(t *testing.T) (*controller.TopologyManager, *mockMySQL, *mockMySQL, *mockMySQL) {
	t.Helper()
	dc1 := &mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-11"}
	dc2 := &mockMySQL{readOnly: true, gtidExecuted: "uuid1:1-11"}
	dc3 := &mockMySQL{readOnly: true, gtidExecuted: "uuid1:1-10"}
	logger := newQuietLogger()
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	sites := defaultTwoSiteConfig()
	sites = append(sites, controller.SiteTopologyConfig{
		Name: "dc3", Zone: "lion-dc3", LoadBalancerIP: "3.3.3.3", Role: state.SiteRolePrimaryCandidate,
		TaintSelector: taintSelector("dc3"), Host: "mysql-lion-dc3.default.svc.cluster.local",
	})
	cfg := controller.TopologyConfig{
		Name: "lion", Sites: sites, PollInterval: int64(50 * time.Millisecond),
		FailureThreshold: 3, RecoveryThreshold: 2, FailoverCooldown: 0,
	}
	tm := controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2, dc3}, controller.NewFailoverController(logger),
		nil, nil, controller.BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)
	return tm, dc1, dc2, dc3
}

// DST finding (fix round 1 campaign, GenerateTrial seed 355565,
// TwoWritersAtGrant; it predates the round): a site classified read-only
// whose latest probe answered writable, which the recovery debounce had not
// confirmed yet, did not hold an emergency failover back. A human lifted a
// replica's fence in the poll that decided a failover, and the candidate was
// granted writes beside it: two writable sites, the second never fenced.
//
// No site is promoted over a site that answered writable until it is
// classified, as at an operator start (pendingWritable). Making it an old
// primary instead was rejected: the failover fences it, the catch-up refuses
// (the candidate lacks what it took), and the refusal gives it its writes
// back next to an old primary the operator cannot reach (the next campaign's
// seed 82483).
func TestDSTRegression_PromotionWaitsForASiteThatAnsweredWritable(t *testing.T) {
	tm, dc1, dc2, dc3 := newUnconfirmedWritableTM(t)
	poll := func() { tm.Poll(t.Context()) }
	for i := 0; i < 3; i++ {
		poll() // dc1 is the primary
	}
	dc1.setError(errDown)
	poll()
	poll()
	// A human lifts dc3's fence just before the poll in which dc1 is
	// declared unreachable and the failover to dc2 is decided: that poll
	// reads dc3 writable once, which the debounce does not confirm yet.
	dc3.mu.Lock()
	dc3.readOnly, dc3.superReadOnly = false, false
	dc3.mu.Unlock()
	for i := 0; i < 10; i++ {
		poll()
		if !dc2.isReadOnly() && !dc3.isReadOnly() {
			t.Fatalf("poll %d: dc2 was granted writes while dc3, which answered writable, still was: two writable sites", i)
		}
	}
	if !dc2.isReadOnly() {
		t.Fatal("dc2 was promoted over dc3, which a human made writable and the operator then saw as the serving primary")
	}

	// Control: without the human's lift the same failure promotes dc2, so
	// the assertions above are not vacuous.
	tm2, dc1b, dc2b, _ := newUnconfirmedWritableTM(t)
	for i := 0; i < 3; i++ {
		tm2.Poll(t.Context())
	}
	dc1b.setError(errDown)
	for i := 0; i < 12 && dc2b.isReadOnly(); i++ {
		tm2.Poll(t.Context())
	}
	if dc2b.isReadOnly() {
		t.Fatal("control: dc2 was not promoted after dc1 was lost")
	}
}
