package controller

import (
	"context"
	"errors"
	"slices"
	"testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

func TestGrantClearPrecheck(t *testing.T) {
	for _, stage := range []promoteMemoStage{promoteMemoSROClearSent, promoteMemoROClearSent} {
		t.Run(stage.statement(), func(t *testing.T) {
			refused := errors.New("grant lost")
			h := promoteHooks{
				checkClear: func() error { return refused },
				before:     func(promoteMemoStage) { t.Error("entered a refused statement") },
				after:      func() { t.Error("unpaired after hook") },
			}
			err := h.send(t.Context(), stage, func(context.Context) error {
				t.Error("dispatched a refused clear")
				return nil
			})
			if !errors.Is(err, refused) {
				t.Fatalf("clear returned %v, want %v", err, refused)
			}
		})
	}
}

// Inject a writable sibling after admission. At the before-statement yield
// the grant has passed the first check, but no bytes have gone to MySQL.
func TestGrantClearRefusalMemo(t *testing.T) {
	for _, tc := range []struct {
		name, point string
		lostReply   bool
		wantMemo    promoteMemoStage
	}{
		{"first at dispatch", YieldBeforeStmtForSim + ":dc2:super_read_only=OFF", false, promoteMemoResetSent},
		{"second before statement", YieldAfterStmtForSim + ":dc2:super_read_only=OFF", false, promoteMemoSROClearSent},
		{"second at dispatch", YieldBeforeStmtForSim + ":dc2:read_only=OFF", false, promoteMemoSROClearSent},
		{"retry after lost reply", YieldBeforeStmtForSim + ":dc2:super_read_only=OFF", true, promoteMemoSROClearSent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newOpsFixture(t, "")
			f.tm.cfg.SidecarFence = gateTiming
			f.tm.sites[1].mysql = &opsIdentified{opsMySQL: f.tgt, host: "mysql-dc2-new"}
			f.tm.fence.writer = lastWriter{site: "dc1", pods: []string{"mysql-dc1"}}
			store := &grantRecoveryStore{}
			f.tm.SetFailoverStateRecorder(store)
			f.hold(false)
			f.fenced()
			if _, err := f.topo.ReadTargetServerUUID(t.Context(), f.ref); err != nil {
				t.Fatal(err)
			}
			promote := func() PromoteOutcome {
				t.Helper()
				out, err := f.topo.Promote(t.Context(), f.ref, opsRun(v1beta1.PlannedFailoverPhasePromoting))
				if err != nil || out.Kind != PromoteUnconfirmed {
					t.Fatalf("promotion=%+v err=%v", out, err)
				}
				return out
			}
			if tc.lostReply {
				f.tgt.failStmt = map[string]error{"sro=OFF": errors.New("lost reply")}
				if !promote().MayHaveWritten {
					t.Fatal("lost reply treated as a refusal")
				}
				f.tgt.failStmt = nil
			}
			injected := false
			f.topo.hooks.Yield = func(point string) {
				if point == tc.point {
					injected = true
					f.tm.publishReleaseProbe("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-other"}, true, f.clk.Now())
				}
			}
			out := promote()
			want := []string{"stop", "reset"}
			mayWrite := tc.wantMemo == promoteMemoSROClearSent
			if mayWrite {
				want = append(want, "sro=OFF")
			}
			if got := f.tgt.statements(); !injected || !slices.Equal(got, want) {
				t.Fatalf("injected=%t sent=%v, want %v", injected, got, want)
			}
			if memo, ok := f.topo.promoteMemoFor(f.ref.RunID); !ok || memo != tc.wantMemo || out.MayHaveWritten != mayWrite {
				t.Errorf("memo=%v known=%t mayHaveWritten=%t, want %v and %t", memo, ok, out.MayHaveWritten, tc.wantMemo, mayWrite)
			}
			j, err := decodeLastWriter(store.raw)
			if err != nil || j.Site != "dc1" || j.hasGrant("dc2", "mysql-dc2-new") != mayWrite {
				t.Errorf("wrong grant after refusal: %s (%v)", store.raw, err)
			}
		})
	}
}
