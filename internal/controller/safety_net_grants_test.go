package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

func TestSafetyNet_NewClaimsWaitWithSourceWritable(t *testing.T) {
	t.Run("ordered update", func(t *testing.T) {
		tm, src, _, clk := newGateTopologyManager(t)
		tm.fence.createdAt = clk.Now()
		pollN(tm, 3)
		claim := func(want bool) {
			ok, err := tm.claimOrderedUpdate(context.Background(), tm.authorityEpoch, "dc1")
			if err != nil || ok != want || !mockWritable(src) {
				t.Fatalf("ordered update claimed=%t err=%v, want %t with source writable", ok, err, want)
			}
		}
		claim(false)
		clk.Advance(tm.deferredSafetyNetClearBound())
		claim(true)
	})
	t.Run("planned", func(t *testing.T) {
		f := newOpsFixture(t, "")
		f.tm.fence.createdAt = f.clk.Now()
		req := claimRequest(f.tm, f.ref.RunID)
		d, err := f.topo.ClaimPlannedFailover(context.Background(), f.nn, req)
		if err != nil || d.Kind != ClaimWait || f.reg.slot.Held() || f.src.ro {
			t.Fatalf("claim=%+v err=%v, want Wait with source writable", d, err)
		}
		f.clk.Advance(f.tm.deferredSafetyNetClearBound())
		if d, err = f.topo.ClaimPlannedFailover(context.Background(), f.nn, req); err != nil || d.Kind != ClaimGranted {
			t.Fatalf("after floor claim=%+v err=%v", d, err)
		}
	})
}

func TestSafetyNet_PlannedResume(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		cold, armed, wasWritable bool
	}{
		{"fenced at restart", true, false, false},
		{"WasWritable at restart", true, false, true},
		{"WasWritable armed", false, true, true},
		{"ordinary writable tick", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newOpsFixture(t, "")
			f.tm.fence.createdAt = f.clk.Now().Add(-time.Hour)
			if tc.cold {
				f.tm.fence.createdAt = f.clk.Now()
			} else {
				f.tm.sites[0].writablePod = gatePod("dc1")
				a := f.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: gatePod("dc1"), Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}, SafetyNetPending: tc.armed})
				if !a.Accepted || a.ActiveSite != "dc1" {
					t.Fatalf("setup: %+v", a)
				}
			}
			f.hold(false)
			f.fenced()
			f.tgt.repl = nil
			if tc.wasWritable {
				f.tgt.gtid = opsF + "," + opsUUIDB + ":1"
				f.tgt.sro = false
			}
			pf := opsRun(v1beta1.PlannedFailoverPhasePromoting)
			if tc.cold || tc.armed {
				out, err := f.topo.Promote(context.Background(), f.ref, pf)
				if err != nil || out.Kind != PromoteUnconfirmed || !f.tgt.ro || len(f.tgt.statements()) != 0 {
					t.Fatalf("promoted before source settled: %+v err=%v statements=%v", out, err, f.tgt.statements())
				}
				f.clk.Advance(f.tm.deferredSafetyNetClearBound())
			}
			if out, err := f.topo.Promote(context.Background(), f.ref, pf); err != nil || out.Kind != PromoteConfirmed {
				t.Fatalf("after settlement: %+v err=%v", out, err)
			}
		})
	}
}

func TestReleaseGrantsWaitForPendingSafetyNetClears(t *testing.T) {
	for _, phase := range []string{"pending", "no later probe", "settled", "unheard reader"} {
		prepare := func(t *testing.T, tm *TopologyManager, clk *clock.FakeClock) bool {
			t.Helper()
			tm.fence.createdAt = clk.Now().Add(-time.Hour)
			// The source is fenced and there is no current active site.
			tm.sites[0].state = state.StateReadOnly
			if phase == "unheard reader" {
				tm.sites[1].state = state.StateUnreachable
				return true
			}
			answerReassertPeer(t, tm, "armed")
			tm.sites[1].lastSeen = clk.Now()
			if phase != "pending" {
				clk.Advance(tm.deferredSafetyNetClearBound())
			}
			if phase == "settled" {
				tm.sites[1].lastSeen = clk.Now()
				tm.fence.mu.Lock()
				tm.noteReleaseProbeLocked("dc2", gatePod("dc2"), clk.Now(), false)
				tm.fence.mu.Unlock()
			}
			return phase == "settled"
		}
		t.Run("rollback/"+phase, func(t *testing.T) {
			f := newOpsFixture(t, state.SiteRoleReadOnly)
			f.hold(false)
			f.fenced()
			f.tgt.repl = nil
			f.third.down = true
			want := prepare(t, f.tm, f.clk)
			pf := opsRun(v1beta1.PlannedFailoverPhaseRollingBack)
			pf.Rollback = &v1beta1.PlannedFailoverRollbackRecord{Reason: v1beta1.PlannedFailoverReasonLagTimeout, IntentTime: metav1.NewTime(f.clk.Now())}
			res, err := f.topo.Rollback(context.Background(), f.ref, pf)
			if err != nil || res.Unfenced != want || f.src.ro == want || !want && res.Outcome != "" {
				t.Fatalf("rollback=%+v err=%v want unfenced=%t (retry while pending)", res, err, want)
			}
		})
		t.Run("handoff/"+phase, func(t *testing.T) {
			tm, uc, _, _ := handoffTM(t)
			clk := clock.NewFakeClock(time.Now())
			tm.clock = clk
			want := prepare(t, tm, clk)
			uc.handoff.CatchUp = 10 * time.Millisecond
			src, candidate := handoffServers()
			src.afterFence = handoffUUID + ":1-101"
			err := runTMHandoffExpectingError(t, tm, uc, src, candidate.Checker())
			if src.IsReadOnlyVal() == want || tm.heldSite("dc1") == want {
				t.Fatalf("handoff source read-only=%t hold=%t want released=%t: %v", src.IsReadOnlyVal(), tm.heldSite("dc1"), want, err)
			}
		})
		t.Run("emergency/"+phase, func(t *testing.T) {
			tm, src, _, clk := newGateTopologyManager(t)
			want := prepare(t, tm, clk)
			src.readOnly, src.superReadOnly = true, true
			m := &fencedOldPrimary{OldPrimary: OldPrimary{Site: "dc1", Checker: src}, wasWritable: true, fenced: true, id: sessionIdentity{probe: mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: src.hostname}, identified: true, sroKnown: true}}
			opts := FailoverOptions{ReleaseCheck: tm.releaseCheck}
			cause := errors.New("refused")
			err := tm.failover.releaseMember(context.Background(), "dc3", m, mysql.GTIDSet{}, cause, opts, []string{"dc1", "dc2"})
			if mockWritable(src) != want || (err == cause) != want {
				t.Fatalf("emergency release=%t want %t: %v", mockWritable(src), want, err)
			}
		})
	}
}
