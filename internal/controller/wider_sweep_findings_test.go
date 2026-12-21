package controller

import (
	"context"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// Findings of the wider planned DST sweep of the #394/#391 work (planned
// seeds 301-6300; internal/dst/README.md, Open findings). The component
// pins are in test/component/dst_write_grant_test.go.

// A manager its successor replaced (a spec edit) still finishes the poll it
// was in, and an ordered update that outlived it still reads the sites.
// What such a read finds is fence gate evidence, and the gate is the
// successor's: it used to land on the replaced manager's emptied gate,
// where no grant of the successor saw it (the sweep's planned seed 5497:
// the retiring manager's poll read dc2 writable while its successor lifted
// dc1 beside it).
func TestObserveSQL_RetiredManagerReachesTheHeir(t *testing.T) {
	old, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	heir, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	heir.inheritFenceGate(old)
	now := heir.clock.Now()
	old.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: false, Hostname: "mysql-dc2-a"}, now, now)
	heir.fence.mu.Lock()
	p := heir.fence.pods["dc2"]["mysql-dc2-a"]
	heir.fence.mu.Unlock()
	if p == nil || p.writableSeen.IsZero() {
		t.Fatalf("the replaced manager's writable read of dc2 did not reach its heir's gate (pod %+v)", p)
	}
}

// A planned run left its source dc1 fenced and names it for the re-assert
// at its end, and again at every manager start from its terminal record.
// After the run started, the operator observed another site, dc3, as the
// group's unique primary (an external write opened it beside the run: the
// run ended ForeignWritable) and repointed dc1 to it. Named, dc1 would take
// the authority back: once dc3 was lost and came back fenced, the re-assert
// targeted dc1, which lacked dc3's writes, and refused it for good (the
// sweep's WedgedNoPrimary(noHistory), planned seeds 929, 3714 and 4394).
// The run's own target, or a primary observed before the run, still lets
// the source be named.
func TestPF_SourceLeftFencedNotNamedOverALaterObservedPrimary(t *testing.T) {
	start := time.Date(2026, 11, 4, 11, 59, 0, 0, time.UTC) // opsRun's start
	cases := []struct {
		name    string
		primary string
		at      time.Time
		named   bool
	}{
		{"a third site observed after the run started", "dc3", start.Add(time.Minute), false},
		{"a third site observed before the run started", "dc3", start.Add(-time.Minute), true},
		{"the run's target observed after the run started", "dc2", start.Add(time.Minute), true},
		{"the source itself", "dc1", start.Add(time.Minute), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newOpsFixture(t, state.SiteRolePrimaryCandidate)
			pf := opsRun(v1beta1.PlannedFailoverPhaseFailed)
			pf.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSourceLeftFenced,
				Reason: v1beta1.PlannedFailoverReasonForeignWritable, CompletionTime: metav1.Now()}
			fg := opsGroup(pf)
			fg.Status.FenceGate = &v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{
				Site: tc.primary, Pod: "mysql-" + tc.primary + "-0", ObservedAt: metav1.NewTime(tc.at)}}
			f.tm.restoreFenceGateStatus(fg.Status.FenceGate)
			r := &TopologyManagerRunner{logger: testLogger()}
			r.restorePlannedFailoverState(f.tm, fg, types.NamespacedName{Namespace: "ns", Name: "lion"})
			f.tm.mu.RLock()
			named := f.tm.lastActiveSite == "dc1" && f.tm.lastActiveSiteNamed
			f.tm.mu.RUnlock()
			if named != tc.named {
				t.Fatalf("dc1 named for the re-assert = %v, want %v (last primary %s observed %s, the run started %s)",
					named, tc.named, tc.primary, tc.at, start)
			}
		})
	}
}

// The planned rollback's peer probe reads dc3 read-only; before the
// source's unfence, dc3's sidecar reports it writable (an external
// read_only=0). The rollback unfenced dc1 beside it (the sweep's planned
// seed 1262, where the report arrived at the unfence's own yield). The
// source stays fenced now: SourceLeftFenced, as when the probe itself
// finds a writable peer.
func TestPF_RollbackLeavesTheSourceFencedBesideAReportedWriter(t *testing.T) {
	f := newOpsFixture(t, state.SiteRolePrimaryCandidate)
	f.hold(false)
	f.tgt.repl = nil
	f.fenced()
	f.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc3", Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(),
		Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}, Pod: "mysql-dc3-0"})
	pf := opsRun(v1beta1.PlannedFailoverPhaseRollingBack)
	pf.Rollback = &v1beta1.PlannedFailoverRollbackRecord{Reason: v1beta1.PlannedFailoverReasonLagTimeout, IntentTime: metav1.NewTime(f.clk.Now())}
	res, err := f.topo.Rollback(context.Background(), f.ref, pf)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(f.src.statements(), "sro=OFF") || res.Unfenced {
		t.Fatalf("the rollback unfenced dc1 while dc3's sidecar reported it writable: %+v, statements %v", res, f.src.statements())
	}
	if res.Outcome != v1beta1.PlannedFailoverOutcomeSourceLeftFenced {
		t.Fatalf("outcome = %q, want SourceLeftFenced", res.Outcome)
	}
}
