package component

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/leaderlease"
)

// The operator dies without releasing its leader lease while the old
// primary's site is down (chaos scenario 23), so no peer attests the
// outage and the new primary's MySQL stays writable for its sidecar's
// operator lease only.

// operatorTakeover is how long a group is without an operator after its
// leader was killed: the leader lease, a retry period with its jitter, and
// 5 seconds for the next leader to start its topology managers and to be
// listed by its Service.
const operatorTakeover = leaderlease.LeaseDuration + leaderlease.RetryPeriod*22/10 + 5*time.Second

func (g *sidecarGate) setAway(away bool) {
	g.mu.Lock()
	g.away = away
	g.mu.Unlock()
}

// second is one second of the new primary's sidecar (its 1s loops, and its
// tick when tick is set) and, while it is there, of the operator.
func (g *sidecarGate) second(n int, tick bool) {
	ctx := context.Background()
	g.clock.Advance(time.Second)
	if tick {
		g.dc2.fm.Check(ctx)
	}
	g.dc2.fm.OperatorWatchCheck(ctx)
	g.dc2.fm.WatchdogCheck(ctx)
	if !g.away && n%2 == 1 {
		g.tm.Poll(ctx)
	}
}

func (g *sidecarGate) dc2Fenced() bool {
	g.dc2.db.mu.Lock()
	defer g.dc2.db.mu.Unlock()
	return g.dc2.db.readOnly || g.dc2.db.superReadOnly
}

// failedOverWithPeerDown is a sidecarGate whose dc1 pod is gone and whose
// dc2, with dc1's sidecar as its only peer, was promoted.
func failedOverWithPeerDown(t *testing.T) *sidecarGate {
	t.Helper()
	g := newSidecarGate(t)
	g.dc2 = g.newPodProcess(t, "dc2", g.dc2.pod, true, "127.0.0.1:1")
	g.dc2.fm.SetRunningSinceForSim(g.clock.Now().Add(-time.Hour))
	g.deletePrimaryPod(t)
	g.dc2.db.mu.Lock()
	g.dc2.db.readOnly, g.dc2.db.superReadOnly = false, false
	g.dc2.db.mu.Unlock()
	return g
}

// Whenever the operator dies between two ticks of the new primary's
// sidecar, a takeover ends before the sidecar's lease does.
func TestOperatorOutage_NewPrimaryStaysWritableThroughATakeover(t *testing.T) {
	for phase := range int(gateTiming.CheckInterval / time.Second) {
		t.Run(fmt.Sprintf("killed %ds after a tick", phase), func(t *testing.T) {
			g := failedOverWithPeerDown(t)
			n := 0
			step := func() {
				n++
				g.second(n, n%int(gateTiming.CheckInterval/time.Second) == 0)
			}
			for n < 20+phase {
				step()
			}
			if g.dc2Fenced() {
				t.Fatal("setup: the new primary fenced itself while the operator was there")
			}
			g.setAway(true)
			killed := g.clock.Now()
			for g.clock.Now().Sub(killed) < operatorTakeover {
				step()
				if g.dc2Fenced() {
					t.Fatalf("the new primary fenced itself %s after the operator was killed; a takeover takes %s", g.clock.Now().Sub(killed), operatorTakeover)
				}
			}
			g.setAway(false)
			for range 20 {
				step()
			}
			if g.dc2Fenced() {
				t.Fatal("the new primary fenced itself after the next operator took over")
			}
		})
	}
}

// The operator dies the moment it has promoted dc2, and dc1's sidecar goes
// away with it: dc2's sidecar has not found that peer gone yet. It has
// asked the operator every second since the peer said that its MySQL went
// away, so its lease outlasts the takeover here too, whatever the phase of
// its tick.
func TestOperatorOutage_KilledRightAfterThePromotion(t *testing.T) {
	for phase := range int(gateTiming.CheckInterval / time.Second) {
		t.Run(fmt.Sprintf("tick phase %d", phase), func(t *testing.T) {
			g := newSidecarGate(t)
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(g.dc1.fm.PeerPing())
			}))
			defer peer.Close()
			g.dc2 = g.newPodProcess(t, "dc2", g.dc2.pod, true, strings.TrimPrefix(peer.URL, "http://"))
			g.dc2.fm.SetRunningSinceForSim(g.clock.Now().Add(-time.Hour))
			n := 0
			step := func() {
				n++
				g.second(n, (n+phase)%int(gateTiming.CheckInterval/time.Second) == 0)
			}
			for n < 10 {
				g.dc1.fm.OperatorWatchCheck(context.Background())
				step()
			}
			g.dc1.fm.BeginTermination()
			g.dc1.procs.exit()
			g.dc1.db.mu.Lock()
			g.dc1.db.down = true
			g.dc1.db.mu.Unlock()
			g.dc1MySQL.setError(errDown)
			for i := 0; !g.dc2Granted(); i++ {
				if i > 30 {
					t.Fatal("setup: dc2 was not promoted")
				}
				g.dc1.fm.OperatorWatchCheck(context.Background())
				g.tm.ServeFenceWakeForSim(context.Background())
				if g.dc2Granted() {
					break
				}
				step()
			}
			g.dc2.db.mu.Lock()
			g.dc2.db.readOnly, g.dc2.db.superReadOnly = false, false
			g.dc2.db.mu.Unlock()
			peer.Close()
			g.setAway(true)
			killed := g.clock.Now()
			for g.clock.Now().Sub(killed) < operatorTakeover {
				step()
				if g.dc2Fenced() {
					t.Fatalf("the new primary fenced itself %s after the operator was killed; a takeover takes %s", g.clock.Now().Sub(killed), operatorTakeover)
				}
			}
		})
	}
}

// The lease is no longer than it was: with the operator gone for good and
// no peer to attest it, the new primary fences itself once the lease of
// its last answer has run out.
func TestOperatorOutage_LongOutageStillFences(t *testing.T) {
	g := failedOverWithPeerDown(t)
	n := 0
	step := func() {
		n++
		g.second(n, n%int(gateTiming.CheckInterval/time.Second) == 0)
	}
	for n < 20 {
		step()
	}
	g.setAway(true)
	killed := g.clock.Now()
	bound := gateTiming.LeaseTimeout + gateTiming.FenceBudget()
	for !g.dc2Fenced() {
		step()
		if g.clock.Now().Sub(killed) > bound {
			t.Fatalf("still writable %s after the operator was lost", g.clock.Now().Sub(killed))
		}
	}
}

// killedAfterPromotion runs a first operator that fails over from dc1 to
// dc2 and is killed right after the poll that promoted it, and returns the
// status it left. dc1 stays down.
func killedAfterPromotion(t *testing.T, cooldown time.Duration) (clk *clock.FakeClock, dc1, dc2 *mockMySQL, fg *v1beta1.MysqlFailoverGroup, mu *sync.Mutex) {
	t.Helper()
	mu = &sync.Mutex{}
	fg = durableTestGroup(nil)
	clk = clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	dc1 = &mockMySQL{readOnly: false, hostname: "mysql-dc1-a", gtidExecuted: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"}
	dc2 = &mockMySQL{readOnly: true, hostname: "mysql-dc2-a", gtidExecuted: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"}
	p1 := gateProcess(t, dc1, dc2, clk, fg, mu, true, cooldown)
	p1.pollN(3)
	dc1.setError(errDown)
	if !tickWithWitness(p1, 40) {
		t.Fatal("setup: dc2 was not promoted")
	}
	p1.tm.Stop()
	return clk, dc1, dc2, fg, mu
}

func (m *mockMySQL) selfFence() {
	m.mu.Lock()
	m.readOnly, m.superReadOnly = true, true
	m.mu.Unlock()
}

// The status a failover leaves names its target as the last primary, with
// the pod its confirmation read, before any later poll has observed it.
func TestOperatorOutage_LastPrimaryMovesWithThePromotion(t *testing.T) {
	_, _, _, fg, _ := killedAfterPromotion(t, 5*time.Minute)
	if fg.Status.LastFailover == nil || fg.Status.LastFailover.Target != "dc2" {
		t.Fatalf("setup: lastFailover = %+v, want dc2", fg.Status.LastFailover)
	}
	lp := fg.Status.FenceGate
	if lp == nil || lp.LastPrimary == nil || lp.LastPrimary.Site != "dc2" || lp.LastPrimary.Pod != "mysql-dc2-a" {
		t.Fatalf("status.fenceGate.lastPrimary = %+v, want dc2 on mysql-dc2-a", lp)
	}
}

// The operator was away longer than the new primary's lease, which fenced
// itself, and dc1 is still down: the next operator cannot re-assert dc2
// (a peer it must compare with is down) and promotes it again as soon as
// its fence gate proves dc1 fenced, not after the failover cooldown. A
// primary that keeps being fenced is promoted again a bounded number of
// times per cooldown.
func TestOperatorOutage_FencedNewPrimaryIsPromotedAgainInsideTheCooldown(t *testing.T) {
	const cooldown = 5 * time.Minute
	clk, dc1, dc2, fg, mu := killedAfterPromotion(t, cooldown)
	clk.Advance(gateTiming.LeaseTimeout)
	dc2.selfFence()
	start := clk.Now()
	p2 := gateProcess(t, dc1, dc2, clk, fg, mu, false, cooldown)
	if !tickWithWitness(p2, 60) {
		t.Fatalf("dc2 still read-only %s after the operator started", clk.Now().Sub(start))
	}
	if took := clk.Now().Sub(start); took > 70*time.Second {
		t.Errorf("dc2 writable again %s after the operator started, want within the cold gate's window", took)
	} else if clk.Now().Before(leaseBoundAfter(start).Add(-2 * time.Second)) {
		t.Errorf("dc2 promoted again %s after the operator started, before dc1 could be proven fenced", took)
	}
	mu.Lock()
	again := fg.Status.LastFailover.Time.Time
	mu.Unlock()
	if !again.After(start) {
		t.Errorf("the promotion was not recorded as a failover (lastFailover %s)", again)
	}

	// Fenced again and again, each time after a poll saw it writable:
	// promoted once more, then held until the cooldown ends.
	var gaps []time.Duration
	last := again
	for len(gaps) < 2 && clk.Now().Sub(last) < 2*cooldown {
		if !dc2.isReadOnly() {
			p2.tick()
			dc2.selfFence()
		}
		p2.demoted()
		p2.tm.ServeFenceWakeForSim(context.Background())
		p2.tick()
		mu.Lock()
		if at := fg.Status.LastFailover.Time.Time; at.After(last) {
			gaps = append(gaps, at.Sub(last))
			last = at
		}
		mu.Unlock()
	}
	if len(gaps) != 2 || gaps[0] > time.Minute || gaps[1] < cooldown || gaps[1] > cooldown+time.Minute {
		t.Errorf("dc2 was promoted again after %v, want once inside the cooldown and then after it", gaps)
	}
}

// The cooldown holds for every other site: dc1 comes back, dc2 is lost, and
// dc1 waits it out.
func TestOperatorOutage_CooldownStillHoldsForAnotherSite(t *testing.T) {
	const cooldown = 5 * time.Minute
	clk, dc1, dc2, fg, mu := killedAfterPromotion(t, cooldown)
	promoted := fg.Status.LastFailover.Time.Time
	p2 := gateProcess(t, dc1, dc2, clk, fg, mu, true, cooldown)
	p2.pollN(3)
	dc1.mu.Lock()
	dc1.err, dc1.readOnly, dc1.superReadOnly = nil, true, true
	dc1.mu.Unlock()
	p2.tick()
	p2.tick()
	dc2.setError(errDown)
	for clk.Now().Sub(promoted) < cooldown-4*time.Second {
		p2.ask("dc1", "mysql-dc1-a", "readOnly", "", false)
		p2.tm.ServeFenceWakeForSim(context.Background())
		p2.tick()
		if !dc1.isReadOnly() {
			t.Fatalf("dc1 was promoted %s after dc2, inside the cooldown", clk.Now().Sub(promoted))
		}
	}
}
