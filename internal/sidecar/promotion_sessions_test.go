package sidecar

import (
	"context"
	"fmt"
	"testing"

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
