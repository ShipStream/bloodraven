package sidecar

import (
	"context"
	"fmt"
	"testing"
	"time"

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// promoMysql is a netMysql with operator promotion sessions. A session
// that evaluated its clear before the deadline installs it when it ends
// (installs); one that outlives the KILL stays listed (stuck).
type promoMysql struct {
	*netMysql
	sessions int
	installs bool
	stuck    bool
	ends     int
	// order records the end and every fence write, in order.
	order []string
}

func (m *promoMysql) EndPromotionSessions(context.Context) (internalmysql.PromotionSessionsEnded, error) {
	m.ends++
	m.order = append(m.order, "end")
	if m.sessions == 0 {
		return internalmysql.PromotionSessionsEnded{}, nil
	}
	ids := []uint64{77}
	if m.stuck {
		return internalmysql.PromotionSessionsEnded{IDs: ids}, fmt.Errorf("%w: [77]", internalmysql.ErrPromotionSessionsListed)
	}
	if m.installs {
		// The KILL found the statement installing its value: it lands
		// before the session is gone.
		m.netMysql.readOnly, m.netMysql.superReadOnly = false, false
	}
	m.sessions = 0
	return internalmysql.PromotionSessionsEnded{IDs: ids}, nil
}

func (m *promoMysql) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	m.order = append(m.order, "fence")
	return m.netMysql.FenceSuperReadOnly(ctx, mode)
}

func newPromoRig(t *testing.T, pm *promoMysql) *fenceRig {
	t.Helper()
	rig := newPodRig(t)
	pm.netMysql = rig.db
	rig.fm.mysql = pm
	return rig
}

// verify F1: a demoted, fenced site whose server still runs a promotion
// session that evaluated its clear in time proves its fence only after the
// session ended and the fence was written after it, so the operator never
// reads a fence a late clear could undo.
func TestPromotionSessions_DemotedFenceProvenOnlyAfterTheSessionsEnded(t *testing.T) {
	pm := &promoMysql{sessions: 1, installs: true}
	rig := newPromoRig(t, pm)
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.tick()
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Demotes: []Demotion{{Site: "iad", Token: "ti"}}, Protocol: FenceProtocol, Accepted: true})
	rig.tick()
	if r := rig.fm.Report(); r.DemoteToken != "" || r.Fence.State == FenceStateFenced {
		t.Fatalf("the fence is reported proven (%+v) while a promotion session runs", r)
	}
	rig.fm.WatchdogCheck(context.Background())
	if pm.ends == 0 || pm.sessions != 0 {
		t.Fatalf("the watchdog did not end the promotion session (ends=%d)", pm.ends)
	}
	if !rig.db.superReadOnly || !rig.db.readOnly {
		t.Fatal("the clear the session installed was not fenced again")
	}
	r := rig.fm.Report()
	if r.DemoteToken != "ti" || !r.PromotionSessionsEnded || r.Fence.State != FenceStateFenced {
		t.Fatalf("report %+v, want the token echoed with the promotion sessions ended", r)
	}
	last := -1
	for i, op := range pm.order {
		if op == "end" {
			last = i
		}
	}
	if last < 0 || last == len(pm.order)-1 || pm.order[len(pm.order)-1] != "fence" {
		t.Fatalf("operations %v: the proving fence write did not follow the end", pm.order)
	}
}

// A promotion session that outlives its KILL leaves the fence unconfirmed:
// the watchdog kills mysqld, which ends every session.
func TestPromotionSessions_StuckSessionKillsMySQLD(t *testing.T) {
	pm := &promoMysql{sessions: 1, stuck: true}
	rig := newPromoRig(t, pm)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.tick()
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Demotes: []Demotion{{Site: "iad", Token: "ti"}}, Protocol: FenceProtocol, Accepted: true})
	rig.tick()
	rig.fm.WatchdogCheck(context.Background())
	if killer.calls != 1 {
		t.Fatalf("kills=%d, want 1: a stuck promotion session must end with mysqld", killer.calls)
	}
	r := rig.fm.Report()
	if r.Fence.State != FenceStateKilled || r.DemoteToken != "ti" || !r.PromotionSessionsEnded {
		t.Fatalf("report %+v, want killed with the token and the sessions ended", r)
	}
}

// The main loop's self-fence of a writable server (topology mismatch) ends
// the promotion sessions before its write; one that outlives the KILL
// leaves the fence unconfirmed and mysqld is killed.
func TestPromotionSessions_SelfFenceEndsThemFirst(t *testing.T) {
	for _, stuck := range []bool{false, true} {
		t.Run(fmt.Sprintf("stuck=%v", stuck), func(t *testing.T) {
			pm := &promoMysql{sessions: 1, stuck: stuck}
			rig := newPromoRig(t, pm)
			killer := &recordingKiller{n: 1}
			rig.fm.WithKiller(killer)
			rig.tick() // writable, active
			rig.setOperator(activeIs("pdx"))
			rig.tick()
			if len(pm.order) == 0 || pm.order[0] != "end" {
				t.Fatalf("operations %v: the self-fence did not end the promotion sessions first", pm.order)
			}
			if stuck {
				if killer.calls == 0 || rig.db.sets != 0 {
					t.Fatalf("kills=%d sets=%d: a stuck session must leave the fence unwritten and kill mysqld", killer.calls, rig.db.sets)
				}
				return
			}
			if !rig.db.superReadOnly || killer.calls != 0 {
				t.Fatalf("superReadOnly=%v kills=%d, want fenced without a kill", rig.db.superReadOnly, killer.calls)
			}
		})
	}
}

// The flag travels on the /active-site request and is parsed back; a value
// other than "1" is a malformed report.
func TestPromotionSessionsEndedOnTheWire(t *testing.T) {
	r := SidecarReport{Site: "iad", Protocol: FenceProtocol, Fence: FenceReport{State: FenceStateFenced}, Pod: testPod, DemoteToken: "ti", PromotionSessionsEnded: true}
	q := ActiveSiteQuery("ns", "g", &r)
	if q.Get("promoEnded") != "1" {
		t.Fatalf("query %v lacks promoEnded=1", q)
	}
	got, ok := ParseSidecarReport(q)
	if !ok || !got.PromotionSessionsEnded {
		t.Fatalf("parsed %+v (ok=%v)", got, ok)
	}
	q.Set("promoEnded", "yes")
	if _, ok := ParseSidecarReport(q); ok {
		t.Fatal("a malformed promoEnded was accepted")
	}
	q.Del("promoEnded")
	if got, ok := ParseSidecarReport(q); !ok || got.PromotionSessionsEnded {
		t.Fatalf("an absent flag parsed as %+v (ok=%v)", got, ok)
	}
}

// pendingClear is a promoMysql whose promotion session runs a read_only
// clear the server evaluated in time and has not installed: release
// installs it unless the session was ended first.
func (m *promoMysql) release() {
	if m.sessions > 0 {
		m.netMysql.readOnly, m.netMysql.superReadOnly = false, false
	}
}

// watchdogFor runs the watchdog once a second for d, as RunWatchdog does.
func (r *fenceRig) watchdogFor(d time.Duration) {
	for elapsed := time.Duration(0); elapsed < d; elapsed += time.Second {
		r.clk.Advance(time.Second)
		r.fm.WatchdogCheck(context.Background())
	}
}

// Fix round 3, verify F1: an emergency promotion of a replica cleared
// super_read_only, and its read_only clear was evaluated before its
// deadline and stalled. The replica is then cut off from the operator and
// its peers, so its sidecar never learns a demotion, and it reads its
// server read-only, so it writes no fence. The operator promotes another
// site on the lease bound, which assumes only that this sidecar runs.
// Before fix round 3 nothing ended the stalled session, and its clear made
// the replica writable beside the new primary. Now the sidecar ends the
// promotion sessions when its contact with the operator runs out, within
// the fence budget of the lease, and the clear never installs.
func TestPromotionSessions_PartitionedReadOnlyReplicaEndsThem(t *testing.T) {
	pm := &promoMysql{}
	rig := newPromoRig(t, pm)
	rig.setOperator(activeIs("pdx"))
	rig.db.readOnly, rig.db.superReadOnly = true, true
	// A healthy replica: one end for the episode its reason starts, none
	// per tick after it.
	for range 4 {
		rig.tick()
		rig.watchdogFor(0)
	}
	if pm.ends != 1 {
		t.Fatalf("a healthy replica ended the promotion sessions %d times over four ticks; want once for the episode", pm.ends)
	}

	// The attempt: its super_read_only clear installed, its read_only
	// clear stalls; then the partition.
	pm.sessions = 1
	rig.db.superReadOnly = false
	rig.setOperator(nil)
	rig.setPeer(nil)
	lastAnswer := rig.clk.Now()
	budget := (FenceTiming{}).FenceBudget()
	for rig.clk.Now().Sub(lastAnswer) < 20*time.Second+budget {
		rig.clk.Advance(time.Second)
		rig.fm.WatchdogCheck(context.Background())
		if rig.clk.Now().Sub(lastAnswer)%(5*time.Second) == 0 {
			rig.fm.Check(context.Background())
		}
	}
	if pm.sessions != 0 {
		t.Fatalf("the partitioned replica's sidecar has not ended the stalled promotion session within the lease and the fence budget (ends=%d)", pm.ends)
	}
	pm.release()
	if !rig.db.readOnly {
		t.Fatal("the stalled clear installed after the lease bound")
	}
}

// Out of the operator's contact a read that finds super_read_only OFF
// (a promotion's first clear installed) ends the promotion sessions at
// once; a session that outlives the end kills mysqld.
func TestPromotionSessions_FenceDownOutOfContactEndsThem(t *testing.T) {
	pm := &promoMysql{}
	rig := newPromoRig(t, pm)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.setOperator(activeIs("pdx"))
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.tick()
	rig.setOperator(nil)
	rig.setPeer(nil)
	for range 6 {
		rig.tick()
	}
	ends := pm.ends
	if ends < 2 {
		t.Fatalf("ends=%d: the loss of the operator's contact started no episode", ends)
	}
	for range 3 {
		rig.tick()
	}
	if pm.ends != ends {
		t.Fatalf("ends %d -> %d: a partitioned replica must pay one end per episode, not one per tick", ends, pm.ends)
	}
	// An attempt that reached the server anyway: its first clear
	// installed, its second is stuck behind the server's lock.
	pm.sessions, pm.stuck = 1, true
	rig.db.superReadOnly = false
	rig.tick()
	if pm.ends != ends+1 || killer.calls != 1 {
		t.Fatalf("ends=%d kills=%d: the fence read down out of contact must end the sessions and kill mysqld when one is stuck", pm.ends-ends, killer.calls)
	}
}

// In the operator's contact a replica's read of super_read_only OFF (a
// promotion of it between its two clears, or a follower's master key
// rotation) ends nothing: the operator is promoting it, and would learn
// of any failover past it through a demotion first.
func TestPromotionSessions_InContactFenceDownEndsNothing(t *testing.T) {
	pm := &promoMysql{}
	rig := newPromoRig(t, pm)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.setOperator(activeIs("pdx"))
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.tick()
	ends := pm.ends
	pm.sessions = 1
	rig.db.superReadOnly = false
	for range 3 {
		rig.tick()
		rig.watchdogFor(time.Second)
	}
	if pm.ends != ends || pm.sessions != 1 || killer.calls != 0 {
		t.Fatalf("ends %d -> %d, sessions=%d, kills=%d: a replica in the operator's contact ended a promotion of it", ends, pm.ends, pm.sessions, killer.calls)
	}
}
