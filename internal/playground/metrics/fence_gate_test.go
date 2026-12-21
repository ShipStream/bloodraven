package metrics

import "testing"

func TestFenceGateReadiness(t *testing.T) {
	const fg = "bloodraven-playground/mysql"
	for _, tc := range []struct {
		name string
		body string
		want FenceGateReadiness
	}{
		{"armed", `
# TYPE bloodraven_fence_gate_pod_proof_armed gauge
bloodraven_fence_gate_pod_proof_armed{fg="bloodraven-playground/mysql"} 1
bloodraven_fence_gate_pod_proof_armed{fg="other/group"} 0
# TYPE bloodraven_fence_gate_legacy_primary gauge
bloodraven_fence_gate_legacy_primary{fg="bloodraven-playground/mysql"} 0
`, FenceGateReadiness{Armed: true, Reported: true}},
		{"cold", `
# TYPE bloodraven_fence_gate_pod_proof_armed gauge
bloodraven_fence_gate_pod_proof_armed{fg="bloodraven-playground/mysql"} 0
`, FenceGateReadiness{Reported: true}},
		{"legacy", `
# TYPE bloodraven_fence_gate_pod_proof_armed gauge
bloodraven_fence_gate_pod_proof_armed{fg="bloodraven-playground/mysql"} 0
# TYPE bloodraven_fence_gate_legacy_primary gauge
bloodraven_fence_gate_legacy_primary{fg="bloodraven-playground/mysql"} 1
`, FenceGateReadiness{Legacy: true, Reported: true}},
		{"another group only", `
# TYPE bloodraven_fence_gate_pod_proof_armed gauge
bloodraven_fence_gate_pod_proof_armed{fg="other/group"} 1
`, FenceGateReadiness{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap, err := ParseSnapshot([]byte(tc.body))
			if err != nil {
				t.Fatalf("ParseSnapshot: %v", err)
			}
			if got := snap.FenceGateReadiness(fg); got != tc.want {
				t.Fatalf("FenceGateReadiness = %+v (%s), want %+v", got, got, tc.want)
			}
		})
	}
	if got := FenceGateGroupLabel("bloodraven-playground", "mysql"); got != fg {
		t.Fatalf("FenceGateGroupLabel = %q, want %q", got, fg)
	}
}
