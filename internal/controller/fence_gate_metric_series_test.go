package controller

import (
	"context"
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

// Sol-11: the counter also goes when the group's deletion is found by sync
// (the manager is retired there), and when the finalizer's StopManager
// finds no manager left (one retired earlier).
func TestRunner_GroupDeletionDropsFenceGateCounterOnEveryPath(t *testing.T) {
	t.Run("deletion found by sync", func(t *testing.T) {
		r, c, fg, _ := lifecycleRunner(t)
		mustSync(t, r)
		nn := FailoverGroupNamespacedName(fg)
		label := nn.Namespace + "/" + nn.Name
		metrics.FenceGateLegacyPromotionsTotal.WithLabelValues(label, legacyPathDeadline).Inc()
		if err := c.Delete(context.Background(), fg); err != nil {
			t.Fatal(err)
		}
		mustSync(t, r)
		if registeredManager(r, nn) != nil {
			t.Fatal("setup: the deleted group's manager is still registered")
		}
		if metrics.FenceGateLegacyPromotionsTotal.DeleteLabelValues(label, legacyPathDeadline) {
			t.Error("bloodraven_fence_gate_legacy_promotions_total outlived a group whose deletion sync found")
		}
	})
	t.Run("StopManager without a manager", func(t *testing.T) {
		r := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
		nn := types.NamespacedName{Namespace: "shared-gone", Name: "gone"}
		label := nn.Namespace + "/" + nn.Name
		metrics.FenceGateLegacyPromotionsTotal.WithLabelValues(label, legacyPathDeadline).Inc()
		r.StopManager(nn)
		if metrics.FenceGateLegacyPromotionsTotal.DeleteLabelValues(label, legacyPathDeadline) {
			t.Error("bloodraven_fence_gate_legacy_promotions_total outlived a group whose manager was retired before its finalizer ran")
		}
	})
}
