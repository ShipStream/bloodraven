package scenarios

import (
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	pgmetrics "github.com/shipstream/bloodraven/internal/playground/metrics"
)

// integ F14: scenario 74 passes only once every upgraded group has
// settled on authenticated sidecar reports.
func TestS74AuthSettled(t *testing.T) {
	settledRec := &v1beta1.SidecarFenceTimingRecord{SettledSpecHash: "h1"}
	group := func(rec *v1beta1.SidecarFenceTimingRecord) *v1beta1.MysqlFailoverGroup {
		fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Namespace: "bloodraven-playground", Name: "paced-a"}}
		if rec != nil {
			fg.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: rec}
		}
		return fg
	}
	metricsText := func(armed, legacy, unauth, ready string) *pgmetrics.Snapshot {
		t.Helper()
		body := "# TYPE bloodraven_fence_gate_pod_proof_armed gauge\n" +
			`bloodraven_fence_gate_pod_proof_armed{fg="bloodraven-playground/paced-a"} ` + armed + "\n" +
			"# TYPE bloodraven_fence_gate_legacy_primary gauge\n" +
			`bloodraven_fence_gate_legacy_primary{fg="bloodraven-playground/paced-a"} ` + legacy + "\n" +
			"# TYPE bloodraven_fence_gate_unauthenticated_pods gauge\n" +
			`bloodraven_fence_gate_unauthenticated_pods{namespace="bloodraven-playground",name="paced-a"} ` + unauth + "\n" +
			"# TYPE bloodraven_aux_auth_ready gauge\n" +
			"bloodraven_aux_auth_ready " + ready + "\n"
		snap, err := pgmetrics.ParseSnapshot([]byte(body))
		if err != nil {
			t.Fatal(err)
		}
		return snap
	}
	cases := []struct {
		name string
		fg   *v1beta1.MysqlFailoverGroup
		snap *pgmetrics.Snapshot
		why  string
	}{
		{name: "settled", fg: group(settledRec), snap: metricsText("1", "0", "0", "1")},
		{name: "no record", fg: group(nil), snap: metricsText("1", "0", "0", "1"), why: "no status.fenceGate.sidecarTiming"},
		{name: "legacy possible", fg: group(&v1beta1.SidecarFenceTimingRecord{LegacyPossible: true}), snap: metricsText("1", "0", "0", "1"), why: "legacyPossible is true"},
		{name: "not settled", fg: group(&v1beta1.SidecarFenceTimingRecord{}), snap: metricsText("1", "0", "0", "1"), why: "has not settled"},
		{name: "gate not armed", fg: group(settledRec), snap: metricsText("0", "0", "0", "1"), why: "pod_proof_armed=0"},
		{name: "gate on the legacy path", fg: group(settledRec), snap: metricsText("1", "1", "0", "1"), why: "legacy_primary=1"},
		{name: "an unauthenticated pod", fg: group(settledRec), snap: metricsText("1", "0", "1", "1"), why: "unauthenticated_pods=1"},
		{name: "authentication unavailable", fg: group(settledRec), snap: metricsText("1", "0", "0", "0"), why: "aux_auth_ready is not 1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, why := s74AuthSettled(tc.fg, tc.snap)
			if ok != (tc.why == "") || !strings.Contains(why, tc.why) {
				t.Fatalf("settled=%v (%q), want settled=%v containing %q", ok, why, tc.why == "", tc.why)
			}
		})
	}
}
