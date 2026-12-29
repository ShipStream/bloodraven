package scenarios

import (
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	pgmetrics "github.com/shipstream/bloodraven/internal/playground/metrics"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestColdFailoverBound(t *testing.T) {
	twoSites := &v1beta1.MysqlFailoverGroup{Spec: v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{{Name: "iad"}, {Name: "pdx"}}}}
	// plans/final.md §7: rtt 2s + TTL 38s + I 5s + C 6s + B 5s + s 3s, then the
	// 30s drain and 10s of slack.
	if got := coldFailoverBound(fenceGateTiming(twoSites)); got != 99*time.Second {
		t.Fatalf("cold bound with the defaults and two sites = %s, want 99s", got)
	}

	// A third site adds a peer to every sidecar's request phase, which
	// lengthens the attestation TTL by two request timeouts.
	threeSites := twoSites.DeepCopy()
	threeSites.Spec.Sites = append(threeSites.Spec.Sites, v1beta1.SiteSpec{Name: "ord"})
	if got := coldFailoverBound(fenceGateTiming(threeSites)); got != 103*time.Second {
		t.Fatalf("cold bound with the defaults and three sites = %s, want 103s", got)
	}

	// The durable ceiling raises it: a sidecar may still run a longer lease
	// than the spec's.
	raised := twoSites.DeepCopy()
	raised.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: &v1beta1.SidecarFenceTimingRecord{
		LeaseTimeout:      metav1.Duration{Duration: 2 * time.Minute},
		PeerCheckInterval: metav1.Duration{Duration: 5 * time.Second},
		Peers:             1,
	}}
	if got := coldFailoverBound(fenceGateTiming(raised)); got != 2*time.Minute+50*time.Second {
		t.Fatalf("cold bound under a 2m lease ceiling = %s, want 2m50s", got)
	}
}

func TestOperatorPredatesFenceGate(t *testing.T) {
	ungated := &v1beta1.MysqlFailoverGroup{}
	gated := &v1beta1.MysqlFailoverGroup{Status: v1beta1.MysqlFailoverGroupStatus{FenceGate: &v1beta1.FenceGateStatus{}}}
	for _, tc := range []struct {
		name string
		mfg  *v1beta1.MysqlFailoverGroup
		r    pgmetrics.FenceGateReadiness
		want bool
	}{
		// v1.10.x: neither the status nor the gauge.
		{"no status, no gauge", ungated, pgmetrics.FenceGateReadiness{}, true},
		// A gated operator restarted before its first poll exported the
		// gauge: the status it wrote before is still there.
		{"status, no gauge yet", gated, pgmetrics.FenceGateReadiness{}, false},
		{"gauge without status", ungated, pgmetrics.FenceGateReadiness{Reported: true}, false},
		{"armed", gated, pgmetrics.FenceGateReadiness{Reported: true, Armed: true}, false},
	} {
		if got := operatorPredatesFenceGate(tc.mfg, tc.r); got != tc.want {
			t.Errorf("%s: operatorPredatesFenceGate = %v, want %v", tc.name, got, tc.want)
		}
	}
}
