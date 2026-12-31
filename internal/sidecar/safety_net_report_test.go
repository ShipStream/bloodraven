package sidecar

import (
	"context"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
)

// Fixed review 2, finding 2: a monitor whose deferred safety net is armed
// says so in its /active-site report, and clears its fence only on an
// answer young enough that the operator can bound when the clear lands
// (DeferredSafetyNetClearBound).

func TestSidecarReport_SafetyNetPendingRoundTrips(t *testing.T) {
	for _, pending := range []bool{true, false} {
		q := ActiveSiteQuery("ns", "grp", &SidecarReport{Site: "dc1", Protocol: FenceProtocol,
			Fence: FenceReport{State: FenceStateReadOnly}, SafetyNetPending: pending})
		if got := q.Has(querySafetyNet); got != pending {
			t.Fatalf("pending=%v: the query carries %s: %v", pending, querySafetyNet, got)
		}
		r, ok := ParseSidecarReport(q)
		if !ok {
			t.Fatalf("pending=%v: the report was rejected", pending)
		}
		if r.SafetyNetPending != pending {
			t.Fatalf("parsed SafetyNetPending=%v, want %v", r.SafetyNetPending, pending)
		}
	}
	q := ActiveSiteQuery("ns", "grp", &SidecarReport{Site: "dc1", Protocol: FenceProtocol, Fence: FenceReport{State: FenceStateReadOnly}})
	q.Set(querySafetyNet, "yes")
	if _, ok := ParseSidecarReport(q); ok {
		t.Fatal("a malformed safetyNet value was accepted")
	}
}

// activeSiteCapture answers /active-site naming activeSite and records the
// query of each request.
type activeSiteCapture struct {
	mu      sync.Mutex
	queries []url.Values
}

func (c *activeSiteCapture) route(activeSite string) routingRoute {
	return routingRoute{"/active-site", func(r *http.Request) (*http.Response, error) {
		c.mu.Lock()
		c.queries = append(c.queries, r.URL.Query())
		c.mu.Unlock()
		return jsonResponse(http.StatusOK, ActiveSiteAnswer{ActiveSite: activeSite, Protocol: FenceProtocol, Accepted: true})(r)
	}}
}

func (c *activeSiteCapture) last(t *testing.T) url.Values {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.queries) == 0 {
		t.Fatal("no /active-site request was sent")
	}
	return c.queries[len(c.queries)-1]
}

func TestFencingMonitor_ReportsArmedSafetyNet(t *testing.T) {
	m := &netMysql{readOnly: true, superReadOnly: true}
	clk := clock.NewFakeClock(time.Date(2026, 10, 15, 16, 0, 0, 0, time.UTC))
	var c activeSiteCapture
	routes := append([]routingRoute{c.route("iad")}, safetyNetRoutes(site("iad"))[1:]...)
	fm := newTopologyFencingMonitor(m, clk, &TopologyCache{}, routes).WithSafetyNet(m)
	fm.SeedStartupGrace(clk.Now())
	fm.ArmSafetyNet()
	if !fm.Report().SafetyNetPending {
		t.Fatal("the report of a monitor with its safety net armed does not say so")
	}
	fm.Check(context.Background())
	if q := c.last(t); q.Get(querySafetyNet) != "1" {
		t.Fatalf("the request that resolves the armed safety net carries %s=%q, want 1", querySafetyNet, q.Get(querySafetyNet))
	}
	if fm.SafetyNetPending() {
		t.Fatal("setup: the safety net did not resolve")
	}
	clk.Advance(5 * time.Second)
	fm.Check(context.Background())
	if q := c.last(t); q.Has(querySafetyNet) {
		t.Fatalf("the request after the safety net resolved still carries %s", querySafetyNet)
	}
}

// slowSuperReadOnly is a MySQL whose super_read_only read takes delay of
// the fake clock once (a slow tick between the operator's answer and the
// safety net's clear).
type slowSuperReadOnly struct {
	*netMysql
	clk   *clock.FakeClock
	delay time.Duration
}

func (s *slowSuperReadOnly) IsSuperReadOnly(ctx context.Context) (bool, error) {
	if s.delay > 0 {
		s.clk.Advance(s.delay)
		s.delay = 0
	}
	return s.netMysql.IsSuperReadOnly(ctx)
}

// The deferred safety net does not clear the fence on an operator answer
// older than deferredSafetyNetAnswerMaxAge: the operator granted writes
// elsewhere once DeferredSafetyNetClearBound had passed since it served
// that answer. It stays fenced and asks again on the next tick.
func TestSafetyNet_DeferredClearRefusesAnOldAnswer(t *testing.T) {
	m := &netMysql{readOnly: true, superReadOnly: true}
	clk := clock.NewFakeClock(time.Date(2026, 10, 15, 16, 0, 0, 0, time.UTC))
	slow := &slowSuperReadOnly{netMysql: m, clk: clk, delay: deferredSafetyNetAnswerMaxAge + time.Second}
	fm := newTopologyFencingMonitor(slow, clk, &TopologyCache{}, safetyNetRoutes(site("iad"))).WithSafetyNet(slow)
	fm.SeedStartupGrace(clk.Now())
	fm.ArmSafetyNet()

	fm.Check(context.Background())
	if m.clears != 0 || !m.superReadOnly {
		t.Fatalf("the safety net cleared the fence on an answer %s old (clears=%d)", deferredSafetyNetAnswerMaxAge+time.Second, m.clears)
	}
	if !fm.SafetyNetPending() {
		t.Fatal("the safety net settled on an answer too old to clear on; the active site would stay fenced")
	}

	clk.Advance(5 * time.Second)
	fm.Check(context.Background())
	if m.clears != 1 || m.superReadOnly || fm.SafetyNetPending() {
		t.Fatalf("on a fresh answer the safety net did not clear the active site's fence (clears=%d pending=%v)", m.clears, fm.SafetyNetPending())
	}
}

// The recovery probe can arm the net after this tick's request was sent.
func TestSafetyNet_RecoveryWaitsForMarkedRequest(t *testing.T) {
	m := &netMysql{}
	fm, clk := newSafetyNetMonitor(m, site("iad"))
	var c activeSiteCapture
	fm.httpClient.Transport.(*routingTransport).routes[0] = c.route("iad")
	fm.Check(context.Background())
	m.down = true
	fm.Check(context.Background())
	clk.Advance(safetyNetOutageRearm)
	m.down, m.readOnly, m.superReadOnly = false, true, true
	fm.Check(context.Background())
	if q := c.last(t); q.Has(querySafetyNet) || m.clears != 0 || !m.superReadOnly || !fm.SafetyNetPending() {
		t.Fatalf("unmarked recovery: query=%v clears=%d fenced=%t pending=%t", q, m.clears, m.superReadOnly, fm.SafetyNetPending())
	}
	clk.Advance(5 * time.Second)
	fm.Check(context.Background())
	if q := c.last(t); q.Get(querySafetyNet) != "1" || m.clears != 1 || m.superReadOnly || fm.SafetyNetPending() {
		t.Fatalf("marked retry: query=%v clears=%d fenced=%t pending=%t", q, m.clears, m.superReadOnly, fm.SafetyNetPending())
	}
}
