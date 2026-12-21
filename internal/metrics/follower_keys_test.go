package metrics

import (
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// The follower key metrics are the operator's: labelled by namespace and
// group, registered by Register, and deleted with a site's keyring series.
func TestFollowerKeyMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	Register(reg)
	for _, tc := range []struct {
		family string
		vec    *prometheus.CounterVec
		label  string
	}{
		{"bloodraven_keyring_follower_rotations_total", KeyringFollowerRotationsTotal, "success"},
		{"bloodraven_follower_fence_repairs_total", FollowerFenceRepairsTotal, "fenced"},
	} {
		t.Run(tc.family, func(t *testing.T) {
			tc.vec.WithLabelValues("ns-a", "g", "iad", tc.label).Inc()
			tc.vec.WithLabelValues("ns-b", "g", "iad", tc.label).Inc()
			tc.vec.WithLabelValues("ns-a", "g", "pdx", tc.label).Inc()
			t.Cleanup(func() { tc.vec.Reset() })
			family := gatherOne(t, reg, tc.family)
			if got := len(family.GetMetric()); got != 3 {
				t.Fatalf("%s series = %d, want 3 (same-named groups in two namespaces stay apart)", tc.family, got)
			}
			var names []string
			for _, l := range family.GetMetric()[0].GetLabel() {
				names = append(names, l.GetName())
			}
			slices.Sort(names)
			if want := []string{"group", "namespace", "outcome", "site"}; !slices.Equal(names, want) {
				t.Fatalf("%s labels = %v, want %v", tc.family, names, want)
			}
			DeleteKeyringSiteMetrics("ns-a", "g", "iad")
			if got := testutil.CollectAndCount(tc.vec); got != 2 {
				t.Fatalf("%s series after deleting ns-a/g/iad = %d, want 2", tc.family, got)
			}
		})
	}
}
