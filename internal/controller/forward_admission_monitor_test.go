package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// Read the just-promoted server via the same checker the promoting
// operation used. A fence sent by the monitor reaches that server too.
type admissionMonitorDB struct{ mysql.Checker }

func (db admissionMonitorDB) IsReadOnly(ctx context.Context) (bool, error) {
	return db.CheckReadOnly(ctx)
}
func (db admissionMonitorDB) IsSuperReadOnly(ctx context.Context) (bool, error) {
	s, err := db.PinSession(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = s.Close() }()
	return s.CheckSuperReadOnly(ctx)
}
func (db admissionMonitorDB) KillConnections(ctx context.Context) (int, error) {
	return db.KillAppConnections(ctx)
}
func (db admissionMonitorDB) FenceSuperReadOnly(ctx context.Context, _ mysql.FenceMode) (mysql.FenceOutcome, error) {
	return mysql.FenceOutcome{Kind: mysql.FenceRaised}, db.SetSuperReadOnly(ctx, true)
}

func checkAdmissionMonitor(t *testing.T, tm *TopologyManager, checker mysql.Checker) {
	t.Helper()
	// The fenced source has been observed, the target has not been
	// recorded or observed yet. No primary is named in this interval.
	tm.mu.Lock()
	tm.getSite("dc1").state = state.StateReadOnly
	tm.mu.Unlock()
	var asked, demoted atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/active-site" {
			w.WriteHeader(http.StatusOK)
			return
		}
		q := r.URL.Query()
		rep, ok := sidecar.ParseSidecarReport(q)
		if !ok {
			http.Error(w, "bad report", http.StatusBadRequest)
			return
		}
		answer := tm.SidecarActiveSite(&rep)
		answer.Namespace, answer.Group = q.Get("namespace"), q.Get("group")
		asked.Store(true)
		if _, ok := answer.DemotionOf("dc2"); ok {
			demoted.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(answer)
	}))
	defer srv.Close()
	fm := sidecar.NewFencingMonitorFull(admissionMonitorDB{checker}, strings.TrimPrefix(srv.URL, "http://"), nil, gateTiming.CheckInterval, gateTiming.LeaseTimeout, testLogger(), tm.clock, srv.Client()).
		WithTopology("dc2", "default", "lion", &sidecar.TopologyCache{}).WithPod("mysql-dc2-new")
	fm.SeedStartupGrace(tm.clock.Now())
	fm.Check(context.Background())
	ro, err := checker.CheckReadOnly(context.Background())
	if !asked.Load() || demoted.Load() || err != nil || ro {
		t.Fatalf("monitor at confirmation: asked=%t demoted=%t readOnly=%t err=%v", asked.Load(), demoted.Load(), ro, err)
	}
}

func TestCouncil5ForwardAdmission(t *testing.T) {
	ctx := context.Background()
	hold := func(tm *TopologyManager) {
		old := tm.clock.Now().Add(-time.Second)
		// Distinct from both the polled replica and the admitted pod.
		tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-former"}, old, old)
		tm.beginOperatorFenceHold("dc2")
		tm.recordPromotionHolds(tm.clock.Now(), "dc1", "dc2")
		tm.settleHolds()
		if _, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2"); !ok {
			t.Fatal("setup: no standing demotion")
		}
	}
	t.Run("planned", func(t *testing.T) {
		f := newOpsFixture(t, "")
		f.tm.cfg.SidecarFence = gateTiming
		target := &opsIdentified{opsMySQL: f.tgt, host: "mysql-dc2-new"}
		f.tm.sites[1].mysql = target
		hold(f.tm)
		f.hold(false)
		f.fenced()
		if _, err := f.topo.ReadTargetServerUUID(ctx, f.ref); err != nil {
			t.Fatal(err)
		}
		out, err := f.topo.Promote(ctx, f.ref, opsRun(v1beta1.PlannedFailoverPhasePromoting))
		if err != nil || out.Kind != PromoteConfirmed {
			t.Fatalf("promotion=%+v err=%v", out, err)
		}
		checkAdmissionMonitor(t, f.tm, target)
	})
	t.Run("handoff", func(t *testing.T) {
		tm, uc, _, _ := handoffTM(t)
		pollN(tm, 3)
		hold(tm)
		source, candidate := handoffServers()
		uc.handoff.SourceSite = "dc1"
		checked := false
		_, err := uc.ExecuteTargets(ctx, UpdateTarget{Name: "dc1", Host: "primary-internal", Checker: source, Drifted: true},
			[]UpdateTarget{{Name: "dc2", Host: "standby-internal", Checker: candidate.Checker(), Promotable: true, ExpectedSource: "primary-internal"}},
			func(context.Context, string) error { return nil },
			func(target, gtid string) {
				checked = true
				checkAdmissionMonitor(t, tm, candidate.Checker())
				tm.recordHandoffPromotion(ctx, "dc1", target, gtid)
			})
		if !checked || err != nil && !strings.Contains(err.Error(), "old active") {
			t.Fatalf("handoff checked=%t err=%v", checked, err)
		}
	})
}
