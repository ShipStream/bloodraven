package controller

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// V3, V4, V5, V28: the timing ceiling is lowered only once every site's
// template and pod run the spec, terminal and silent pods neither block
// the settle nor set legacyPossible, a settled record is not rewritten,
// and a pass that changes nothing reads only the cache.

// settleFixture is a two-site group whose record and Deployments are in
// place, with a running topology manager whose gate the reconciler reads.
type settleFixture struct {
	t    *testing.T
	fg   *v1beta1.MysqlFailoverGroup
	r    *MysqlFailoverGroupReconciler
	c    client.Client
	log  *writeLog
	logs *bytes.Buffer
	tm   *TopologyManager
	rec  *record.FakeRecorder
}

func newSettleFixture(t *testing.T, lease time.Duration, rec *v1beta1.SidecarFenceTimingRecord) *settleFixture {
	t.Helper()
	return newSettleFixtureStatus(t, lease, rec, false)
}

// newSettleFixtureStatus is newSettleFixture whose status writes are
// refused when failStatus is set (scenario 32: the operator lost its
// status permission).
func newSettleFixtureStatus(t *testing.T, lease time.Duration, rec *v1beta1.SidecarFenceTimingRecord, failStatus bool) *settleFixture {
	t.Helper()
	fg := newTestFG()
	fg.Spec.Sidecar.LeaseTimeout = &metav1.Duration{Duration: lease}
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: rec}
	r, c, log, events := ceilingReconciler(t, failStatus, fg)
	f := &settleFixture{t: t, fg: fg, r: r, c: c, log: log, logs: &bytes.Buffer{}, rec: events}
	r.Logger = slog.New(slog.NewTextHandler(f.logs, nil))
	for _, s := range []string{"dc1", "dc2"} {
		if err := renderSite(t, r, fg, s); err != nil {
			t.Fatal(err)
		}
	}
	tm, _, _, _ := newGateTopologyManager(t)
	runner := NewTopologyManagerRunner(c, nil, nil, nil, testLogger())
	runner.SetManagerForTest(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, tm)
	r.Runner = runner
	f.tm = tm
	return f
}

// hash is site's live Deployment spec hash.
func (f *settleFixture) hash(site string) string {
	f.t.Helper()
	var d appsv1.Deployment
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.fg.Namespace, Name: resourceName(f.fg.Name, site)}, &d); err != nil {
		f.t.Fatal(err)
	}
	return d.Annotations[v1beta1.SpecHashAnnotation]
}

// pod creates a running pod of site with its sidecar running, on hash and
// lease, started an hour ago; phase overrides Running when set.
func (f *settleFixture) pod(site, name, hash string, lease time.Duration, phase corev1.PodPhase) *corev1.Pod {
	f.t.Helper()
	p := groupPod(f.fg, site, name, hash, lease, 5*time.Second, time.Now().Add(-time.Hour))
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: sidecarContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
	if phase != "" {
		p.Status.Phase = phase
		if phase == corev1.PodFailed {
			p.Status.Reason = "Evicted"
			p.Status.ContainerStatuses = nil
		}
	}
	if err := f.c.Create(context.Background(), p); err != nil {
		f.t.Fatal(err)
	}
	return p
}

// report is one /active-site request of pod's sidecar with its timing.
func (f *settleFixture) report(site, pod string, lease time.Duration) {
	f.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
		LeaseTimeoutMs: lease.Milliseconds(), CheckIntervalMs: (5 * time.Second).Milliseconds(), PeerCount: 1})
}

func (f *settleFixture) maintain() {
	f.r.maintainSidecarTiming(context.Background(), getGroup(f.t, f.c, f.fg))
}

func (f *settleFixture) record() *v1beta1.SidecarFenceTimingRecord {
	return getGroup(f.t, f.c, f.fg).Status.FenceGate.SidecarTiming
}

// lowerSpec lowers the group's lease in its spec (the template is not
// written).
func (f *settleFixture) lowerSpec(lease time.Duration) *v1beta1.MysqlFailoverGroup {
	f.t.Helper()
	live := getGroup(f.t, f.c, f.fg)
	live.Spec.Sidecar.LeaseTimeout = &metav1.Duration{Duration: lease}
	if err := f.c.Update(context.Background(), live); err != nil {
		f.t.Fatal(err)
	}
	return getGroup(f.t, f.c, f.fg)
}

// V3: the spec's lease is lowered while the ordered update holds the
// template write: every pod still runs the old, longer lease, and matches
// the live (old) Deployment. The record keeps the longer lease.
func TestSidecarTimingCeiling_NotLoweredBeforeTheTemplateIsWritten(t *testing.T) {
	f := newSettleFixture(t, time.Minute, ceilingRecord(time.Minute, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), time.Minute, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), time.Minute, "")
	f.lowerSpec(20 * time.Second)
	f.report("dc1", "mysql-lion-dc1-a", time.Minute)
	f.report("dc2", "mysql-lion-dc2-a", time.Minute)
	f.maintain()
	if rec := f.record(); rec.LeaseTimeout.Duration != time.Minute {
		t.Fatalf("record lowered to %s before any pod runs the lowered lease", rec.LeaseTimeout.Duration)
	}
}

// V3: mid-rollout, dc1 runs the lowered lease and dc2's template is still
// the old one, its pod with the longer lease: the record keeps it.
func TestSidecarTimingCeiling_NotLoweredWhilePodsRunTheOldTemplate(t *testing.T) {
	f := newSettleFixture(t, time.Minute, ceilingRecord(time.Minute, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), time.Minute, "")
	live := f.lowerSpec(20 * time.Second)
	if err := renderSite(t, f.r, live, "dc1"); err != nil {
		t.Fatal(err)
	}
	f.pod("dc1", "mysql-lion-dc1-b", f.hash("dc1"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-b", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", time.Minute)
	f.maintain()
	if rec := f.record(); rec.LeaseTimeout.Duration != time.Minute {
		t.Fatalf("record lowered to %s while dc2's pod runs the old one-minute lease", rec.LeaseTimeout.Duration)
	}
}

// V3: a site added to the group is no witness until every site's template
// and pod ping it, although every pod runs its live Deployment.
func TestSidecarTimingCeiling_AddedSiteNotAWitnessUntilEveryPodPingsIt(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	live := getGroup(t, f.c, f.fg)
	dc3 := live.Spec.Sites[1]
	dc3.Name, dc3.ServerID = "dc3", 3
	live.Spec.Sites = append(live.Spec.Sites, dc3)
	if err := f.c.Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	live = getGroup(t, f.c, f.fg)
	if err := renderSite(t, f.r, live, "dc3"); err != nil {
		t.Fatal(err)
	}
	f.fg = live
	// The topology manager of the three-site group.
	tm3, _, _ := newGateTopologyManagerN(t, 3)
	f.tm = tm3
	f.r.Runner.SetManagerForTest(types.NamespacedName{Namespace: live.Namespace, Name: live.Name}, tm3)
	f.pod("dc3", "mysql-lion-dc3-a", f.hash("dc3"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	f.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc3", Pod: "mysql-lion-dc3-a", Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
		LeaseTimeoutMs: (20 * time.Second).Milliseconds(), CheckIntervalMs: (5 * time.Second).Milliseconds(), PeerCount: 2})
	f.maintain()
	for _, w := range f.record().WitnessSites {
		if w == "dc3" {
			t.Fatalf("witnesses %v include dc3, which dc1's and dc2's running templates do not ping", f.record().WitnessSites)
		}
	}
}

// V4: an evicted pod (Failed, kept until pod garbage collection) runs
// nothing, and the gate never hears it: it does not set legacyPossible.
func TestSidecarTimingCeiling_EvictedPodDoesNotSetLegacy(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc1", "mysql-lion-dc1-evicted", f.hash("dc1"), 20*time.Second, corev1.PodFailed)
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	f.maintain()
	if f.record().LegacyPossible {
		t.Fatal("an evicted pod set legacyPossible")
	}
}

// V4: a running pod the gate has not heard at all (its node is lost) is no
// evidence of a legacy sidecar: silence alone does not set legacyPossible.
func TestSidecarTimingCeiling_SilentPodDoesNotSetLegacy(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.maintain()
	if f.record().LegacyPossible {
		t.Fatal("a pod the gate never heard set legacyPossible")
	}
}

// V4, positive evidence (legacyEvidence): (c) a running pod whose sidecar
// runs, that the gate heard over SQL but that never sent an accepted
// protocol 3 report itself; (b) requests without a report at a sidecar's
// cadence from a listed pod's own IP; (a) a pod whose sidecar lacks the
// aux token projection, at once.
func TestSidecarTimingCeiling_HeardPodWithoutReportSetsLegacy(t *testing.T) {
	t.Run("SQL-heard pod", func(t *testing.T) {
		f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
		f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
		f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
		f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
		now := f.tm.clock.Now()
		f.tm.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: "mysql-lion-dc2-a"}, now, now)
		f.maintain()
		if !f.record().LegacyPossible {
			t.Fatal("a pod heard over SQL without a protocol 3 report of its own did not set legacyPossible")
		}
	})
	t.Run("requests without a report at a sidecar's cadence from a listed pod's own IP", func(t *testing.T) {
		f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
		f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
		f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
		f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
		poll := AuxRequest{Remote: "10.244.1.7", RemotePod: "mysql-lion-dc2-a", Reason: sidecar.RejectNoReport}
		f.tm.AnswerActiveSiteFrom(nil, poll)
		f.tm.clock.(interface{ Advance(time.Duration) }).Advance(5 * time.Second)
		f.tm.AnswerActiveSiteFrom(nil, poll)
		f.maintain()
		if !f.record().LegacyPossible {
			t.Fatal("a listed pod asking without a report every check interval (a v1.10.0 sidecar) did not set legacyPossible")
		}
	})
	t.Run("a pod whose sidecar lacks the aux token projection", func(t *testing.T) {
		f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
		f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
		p := withoutAuxToken(groupPod(f.fg, "dc2", "mysql-lion-dc2-old", f.hash("dc2"), 20*time.Second, 5*time.Second, time.Now()))
		if err := f.c.Create(context.Background(), p); err != nil {
			t.Fatal(err)
		}
		f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
		f.maintain()
		if !f.record().LegacyPossible {
			t.Fatal("a pod of a template without the aux token did not set legacyPossible")
		}
		if !f.tm.legacyPossible() {
			t.Fatal("the gate did not take the legacy path from the reconciler's evidence")
		}
	})
	t.Run("an unaccepted protocol 3 report from another address hides nothing", func(t *testing.T) {
		f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
		f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
		f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
		f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
		now := f.tm.clock.Now()
		f.tm.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: "mysql-lion-dc2-a"}, now, now)
		forged := &sidecar.SidecarReport{Site: "dc2", Pod: "mysql-lion-dc2-a", Protocol: sidecar.FenceProtocol,
			Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}}
		f.tm.AnswerActiveSiteFrom(forged, AuxRequest{Remote: "10.0.9.9", Reason: sidecar.RejectInvalid})
		f.maintain()
		if !f.record().LegacyPossible {
			t.Fatal("a forged protocol 3 report from an address outside the group hid a legacy sidecar")
		}
	})
}

// D1-B: an unaccepted protocol 3 report from the IP of the pod it names
// says the pod runs a current sidecar (unverifiedModern): it is no legacy
// evidence, although the report proves nothing.
func TestSidecarTimingCeiling_UnverifiedModernIsNoLegacyEvidence(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	now := f.tm.clock.Now()
	f.tm.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: "mysql-lion-dc2-a"}, now, now)
	r := &sidecar.SidecarReport{Site: "dc2", Pod: "mysql-lion-dc2-a", Protocol: sidecar.FenceProtocol,
		Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}}
	answer, _ := f.tm.AnswerActiveSiteFrom(r, AuxRequest{Remote: "10.244.1.7", RemotePod: "mysql-lion-dc2-a", Reason: sidecar.RejectUnverifiable})
	if answer.Accepted || answer.RejectReason != sidecar.RejectUnverifiable {
		t.Fatalf("answer accepted=%v reason=%q, want unaccepted for %q", answer.Accepted, answer.RejectReason, sidecar.RejectUnverifiable)
	}
	f.maintain()
	if f.record().LegacyPossible {
		t.Fatal("a pod whose protocol 3 report came unaccepted from its own IP set legacyPossible")
	}
	gate := f.tm.FenceGateView()
	if gp := gate.Pods["mysql-lion-dc2-a"]; gp.Authenticated || !gp.UnverifiedModern {
		t.Fatalf("pod %+v, want unverifiedModern and not authenticated", gp)
	}
	if rj := gate.Rejected["mysql-lion-dc2-a"]; rj.Reason != sidecar.RejectUnverifiable {
		t.Fatalf("rejection %+v, want %q", rj, sidecar.RejectUnverifiable)
	}
}

// N3: an /active-site request by hand (a runbook's curl) carries no weight:
// one request, requests at a sidecar's cadence from a client that is not a
// pod of the group, or two within a check interval set neither the durable
// legacyPossible nor the gate's in-memory legacy path.
func TestSidecarTimingCeiling_StrayReportlessRequestDoesNotSetLegacy(t *testing.T) {
	setup := func(t *testing.T) *settleFixture {
		f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
		f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
		f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
		f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
		f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
		return f
	}
	check := func(t *testing.T, f *settleFixture, what string) {
		t.Helper()
		f.maintain()
		if f.record().LegacyPossible {
			t.Fatalf("%s set legacyPossible", what)
		}
		if f.tm.legacyPossible() {
			t.Fatalf("%s put the gate on the legacy path", what)
		}
	}
	t.Run("one request", func(t *testing.T) {
		f := setup(t)
		f.tm.AnswerActiveSiteFrom(nil, AuxRequest{Remote: "10.0.9.9", Reason: sidecar.RejectNoReport})
		check(t, f, "one request without a report")
	})
	t.Run("a cadence from a client outside the group", func(t *testing.T) {
		f := setup(t)
		for i := 0; i < 4; i++ {
			f.tm.AnswerActiveSiteFrom(nil, AuxRequest{Remote: "10.0.9.9", Reason: sidecar.RejectNoReport})
			f.tm.clock.(interface{ Advance(time.Duration) }).Advance(5 * time.Second)
		}
		if pods := f.tm.FenceGateView().LegacyCadencePods; len(pods) != 0 {
			t.Fatalf("legacy cadence %v from a client that is no pod of the group", pods)
		}
		check(t, f, "requests from a client that is no pod of the group")
	})
	t.Run("two requests within a check interval", func(t *testing.T) {
		f := setup(t)
		poll := AuxRequest{Remote: "10.244.1.7", RemotePod: "mysql-lion-dc2-a", Reason: sidecar.RejectNoReport}
		f.tm.AnswerActiveSiteFrom(nil, poll)
		f.tm.clock.(interface{ Advance(time.Duration) }).Advance(time.Second)
		f.tm.AnswerActiveSiteFrom(nil, poll)
		check(t, f, "two requests a second apart")
	})
}

// V4: an evicted pod beside the site's running pod does not keep the
// record from settling.
func TestSidecarTimingCeiling_SettlesBesideAnEvictedPod(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(time.Minute, 5*time.Second, 1, true, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc1", "mysql-lion-dc1-evicted", "an-older-hash", time.Minute, corev1.PodFailed)
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	f.maintain()
	rec := f.record()
	if rec.LeaseTimeout.Duration != 20*time.Second || rec.LegacyPossible || rec.SettledSpecHash == "" {
		t.Fatalf("record %+v, want settled on the spec beside the evicted pod", rec)
	}
}

// V5: once the record is lowered and settled, later passes write nothing
// and log nothing, although pods that ran the longer lease once reported
// it to this gate (they left its window since).
func TestSidecarTimingCeiling_SettledLoweredRecordIsNotRewritten(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, nil)
	settled := ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2")
	settled.SettledSpecHash = groupSpecHash(map[string]string{"dc1": f.hash("dc1"), "dc2": f.hash("dc2")})
	live := getGroup(t, f.c, f.fg)
	live.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: settled}
	if err := f.c.Status().Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	// The pods before the decrease reported a minute's lease, and left.
	f.report("dc1", "mysql-lion-dc1-old", time.Minute)
	f.report("dc2", "mysql-lion-dc2-old", time.Minute)
	f.tm.clock.(interface{ Advance(time.Duration) }).Advance(10 * time.Minute)
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	f.log.mu.Lock()
	f.log.writes = nil
	f.log.mu.Unlock()
	for i := 0; i < 3; i++ {
		f.maintain()
	}
	f.log.mu.Lock()
	writes := len(f.log.writes)
	f.log.mu.Unlock()
	if writes != 0 {
		t.Errorf("%d status writes over three passes of a settled record, want 0", writes)
	}
	if n := strings.Count(f.logs.String(), "fence gate timing ceiling lowered"); n != 0 {
		t.Errorf("%d \"lowered\" lines over three passes of a settled record, want 0:\n%s", n, f.logs.String())
	}
}

// V5: a longer timing a pod reported counts only while the gate tracks the
// pod: once the pod is gone from the window, the gate's window is the
// spec's again.
func TestFenceGate_ReportedTimingAgesOutWithThePod(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	spec := tm.fenceGateWindow()
	tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: "mysql-dc1-old", Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable},
		LeaseTimeoutMs: time.Minute.Milliseconds(), CheckIntervalMs: (5 * time.Second).Milliseconds(), PeerCount: 1})
	long := tm.fenceGateWindow()
	if long <= spec {
		t.Fatalf("window %s after a one-minute lease was reported, want longer than the spec's %s", long, spec)
	}
	clk.Advance(long + time.Minute)
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	if got := tm.fenceGateWindow(); got != spec {
		t.Fatalf("window %s after the pod that reported the longer lease left the window, want the spec's %s", got, spec)
	}
}

// countingReader counts the calls made through an uncached reader.
type countingReader struct {
	client.Reader
	calls atomic.Int32
}

func (c *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.calls.Add(1)
	return c.Reader.Get(ctx, key, obj, opts...)
}

func (c *countingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	c.calls.Add(1)
	return c.Reader.List(ctx, list, opts...)
}

// V28: a pass that changes nothing reads only the cache: no uncached pod
// LIST and no uncached status GET on every reconcile.
func TestSidecarTimingCeiling_NoChangePassReadsOnlyTheCache(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, nil)
	settled := ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2")
	settled.SettledSpecHash = groupSpecHash(map[string]string{"dc1": f.hash("dc1"), "dc2": f.hash("dc2")})
	live := getGroup(t, f.c, f.fg)
	live.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: settled}
	if err := f.c.Status().Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	reader := &countingReader{Reader: f.c}
	f.r.APIReader = reader
	f.maintain()
	if n := reader.calls.Load(); n != 0 {
		t.Fatalf("%d uncached reads on a pass that changed nothing, want 0", n)
	}
}
