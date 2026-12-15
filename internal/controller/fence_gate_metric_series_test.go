package controller

import (
	"testing"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/metrics"
)

// V27: the fence gate's series of a group go with it. A manager replaced
// in the process drops the gauges (the replacement sets them on its first
// poll) and keeps the counter; deleting the group drops the counter too.
func TestRunner_GroupDeletionDropsFenceGateSeries(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	fg := tm.metricsGroup()
	tm.updatePodProofArmed()
	metrics.FenceGateLegacyPromotionsTotal.WithLabelValues(fg, legacyPathEarly).Inc()

	// A replacement clears the gauges, not the counter.
	clearManagedSiteGauges(tm)
	if metrics.FenceGatePodProofArmed.DeleteLabelValues(fg) || metrics.FenceGateLegacyPrimary.DeleteLabelValues(fg) {
		t.Fatal("a replaced manager's fence gate gauges were left behind")
	}
	tm.updatePodProofArmed()

	// Deleting the group drops every series.
	r := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
	nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
	r.SetManagerForTest(nn, tm)
	r.StopManager(nn)
	if metrics.FenceGatePodProofArmed.DeleteLabelValues(fg) {
		t.Error("bloodraven_fence_gate_pod_proof_armed outlived its group")
	}
	if metrics.FenceGateLegacyPrimary.DeleteLabelValues(fg) {
		t.Error("bloodraven_fence_gate_legacy_primary outlived its group")
	}
	if metrics.FenceGateLegacyPromotionsTotal.DeleteLabelValues(fg, legacyPathEarly) {
		t.Error("bloodraven_fence_gate_legacy_promotions_total outlived its group")
	}
}
