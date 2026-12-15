package controller

import (
	"strings"
	"testing"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	"github.com/shipstream/bloodraven/internal/metrics"
)

// V26: one emergency promotion past two old primaries proven on the legacy
// path is one labelled promotion: the counter moves once (on the deadline
// path when any member took it), one record and one Event name every
// member, and each member keeps its WARN line.
func TestNoteLegacyGrant_TwoMembersOneEventOneCount(t *testing.T) {
	tm, _, _ := newGateTopologyManagerN(t, 3)
	deadline := metrics.FenceGateLegacyPromotionsTotal.WithLabelValues(tm.metricsGroup(), legacyPathDeadline)
	early := metrics.FenceGateLegacyPromotionsTotal.WithLabelValues(tm.metricsGroup(), legacyPathEarly)
	d0, e0 := promtestutil.ToFloat64(deadline), promtestutil.ToFloat64(early)

	tm.noteLegacyGrant("dc2", fenceProof{proven: true, members: map[string]fenceProof{
		"dc1": {proven: true, path: legacyPathDeadline},
		"dc3": {proven: true, path: legacyPathEarly},
	}})

	if got := promtestutil.ToFloat64(deadline) - d0; got != 1 {
		t.Errorf("deadline counter moved by %v, want 1 (one promotion, a member on the deadline path)", got)
	}
	if got := promtestutil.ToFloat64(early) - e0; got != 0 {
		t.Errorf("early counter moved by %v, want 0: the promotion counts once", got)
	}
	snap := tm.buildSnapshot(nil)
	if g := snap.LegacyFenceGrant; g == nil || g.Seq != 1 {
		t.Fatalf("legacy grant record %+v, want one record (Seq 1) for the promotion", g)
	}
	fg := newTestFG()
	recorder := record.NewFakeRecorder(10)
	runner := &TopologyManagerRunner{logger: testLogger(), recorder: recorder, managers: make(map[types.NamespacedName]*managedTopology)}
	runner.SetManagerForTest(types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}, tm)
	runner.emitKeyringPromotionEvents(fg, snap)
	events := legacyEvents(drainEvents(recorder))
	if len(events) != 1 {
		t.Fatalf("events = %q, want exactly one", events)
	}
	for _, want := range []string{"dc1", "dc3", "deadline", "early"} {
		if !strings.Contains(events[0], want) {
			t.Errorf("event %q does not name %q", events[0], want)
		}
	}
}
