package metrics

import "fmt"

// The fence gate's readiness metrics (plans/final.md §4.3c, §4.4).
const (
	// FenceGatePodProofArmedMetric is 1 while an emergency failover could
	// prove the active site's fence from its pods' evidence at detection
	// time: a witness sidecar bounds the pods the operator never heard
	// (GhostFree). It is 0 for about a minute after the operator starts
	// (the cold window) and while a legacy sidecar is possible.
	FenceGatePodProofArmedMetric = "bloodraven_fence_gate_pod_proof_armed"
	// FenceGateLegacyPrimaryMetric is 1 while a pod of the group may still
	// run a sidecar without the operator lease (v1.10.0 or older).
	FenceGateLegacyPrimaryMetric = "bloodraven_fence_gate_legacy_primary"
)

// FenceGateGroupLabel is the fg label of the fence gate metrics: the
// group's namespace/name.
func FenceGateGroupLabel(namespace, name string) string { return namespace + "/" + name }

// FenceGateReadiness is what the fence gate metrics say of one group.
type FenceGateReadiness struct {
	// Armed: the pod proof is armed (FenceGatePodProofArmedMetric is 1).
	Armed bool
	// Legacy: a legacy sidecar is possible (FenceGateLegacyPrimaryMetric
	// is 1), which keeps the pod proof off.
	Legacy bool
	// Reported: the operator exports the armed gauge for the group. An
	// operator that predates the gate, or a manager whose first poll has
	// not run, exports none.
	Reported bool
}

// FenceGateReadiness reads the fence gate metrics of the group fg
// (FenceGateGroupLabel).
func (s *Snapshot) FenceGateReadiness(fg string) FenceGateReadiness {
	armed, ok := s.Gauge(FenceGatePodProofArmedMetric, map[string]string{"fg": fg})
	legacy, _ := s.Gauge(FenceGateLegacyPrimaryMetric, map[string]string{"fg": fg})
	return FenceGateReadiness{Armed: ok && armed == 1, Legacy: legacy == 1, Reported: ok}
}

// String describes r for a wait's progress line.
func (r FenceGateReadiness) String() string {
	if !r.Reported {
		return FenceGatePodProofArmedMetric + " not exported for the group"
	}
	return fmt.Sprintf("%s=%d %s=%d", FenceGatePodProofArmedMetric, boolGauge(r.Armed), FenceGateLegacyPrimaryMetric, boolGauge(r.Legacy))
}

func boolGauge(b bool) int {
	if b {
		return 1
	}
	return 0
}
