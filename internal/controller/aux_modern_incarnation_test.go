package controller

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// During a cold TokenReview outage the primary's sidecar sends unaccepted
// protocol 3 reports from its own IP (unverifiedModern), then its node is
// lost while the API still lists the pod Running. The operator heard the
// pod over SQL after its last report, so the pod is still heard in the
// window when that report ages out of it. Its modern capability was
// established for this pod incarnation: silence must not turn it into
// evidence of a legacy sidecar, which would put a modern group on the
// unproven legacy path in the very fault unverifiedModern exists to tell
// apart from a legacy sidecar. A pod of another incarnation under the name
// gets nothing from it.
func TestSidecarTimingCeiling_SilentModernPodStaysModern(t *testing.T) {
	for _, tc := range []struct {
		name string
		// reportUID is the pod UID the handler knew for the report.
		reportUID types.UID
		legacy    bool
	}{
		{name: "the same incarnation", reportUID: "uid-dc1-a"},
		{name: "another incarnation", reportUID: "uid-dc1-gone", legacy: true},
		{name: "no UID known", reportUID: "", legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
			clk := f.tm.clock.(*clock.FakeClock)
			for _, p := range []struct{ site, name, uid string }{
				{"dc1", "mysql-lion-dc1-a", "uid-dc1-a"}, {"dc2", "mysql-lion-dc2-a", "uid-dc2-a"},
			} {
				pod := groupPod(f.fg, p.site, p.name, f.hash(p.site), 20*time.Second, 5*time.Second, time.Now().Add(-time.Hour))
				pod.UID = types.UID(p.uid)
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: sidecarContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
				if err := f.c.Create(context.Background(), pod); err != nil {
					t.Fatal(err)
				}
			}
			// dc2's sidecar was authenticated before the outage.
			f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
			// The cold outage: dc1's reports come unaccepted from its own IP.
			unaccepted := &sidecar.SidecarReport{Site: "dc1", Pod: "mysql-lion-dc1-a", Protocol: sidecar.FenceProtocol,
				Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}}
			f.tm.AnswerActiveSiteFrom(unaccepted, AuxRequest{Remote: "10.244.1.5", RemotePod: "mysql-lion-dc1-a",
				RemotePodUID: tc.reportUID, Reason: sidecar.RejectUnverifiable})
			// Its node is lost: no report from here on. The operator's SQL
			// probe hears the pod once more, just before the report ages
			// out of the window.
			f.tm.fence.mu.Lock()
			window := f.tm.fenceGateWindowLocked()
			f.tm.fence.mu.Unlock()
			clk.Advance(window - time.Second)
			now := clk.Now()
			f.tm.observeSQL("dc1", mysql.IdentityProbe{Hostname: "mysql-lion-dc1-a"}, now, now)
			clk.Advance(2 * time.Second)

			gate := f.tm.FenceGateView()
			gp, heard := gate.Pods["mysql-lion-dc1-a"]
			if !heard || gp.UnverifiedModern || gp.Authenticated {
				t.Fatalf("setup: dc1's pod %+v (heard %v), want heard over SQL with its report out of the window", gp, heard)
			}
			f.maintain()
			if got := f.record().LegacyPossible; got != tc.legacy {
				t.Fatalf("legacyPossible = %v, want %v", got, tc.legacy)
			}
			if got := f.tm.legacyPossible(); got != tc.legacy {
				t.Fatalf("the gate's legacy path = %v, want %v", got, tc.legacy)
			}
		})
	}
}
