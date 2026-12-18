package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// plans/final.md item 1, §1.6 and §1.9: the reconciler's authentication
// signals (the unauthenticated-pods gauge and Warning, the pod-IP signal),
// the SNAT fallback to the labelled legacy path, scenario 32's in-memory
// evidence, and the settle that needs accepted reports.

// recordedEvents drains a fixture's recorder.
func (f *settleFixture) recordedEvents() []string {
	var out []string
	for {
		select {
		case e := <-f.rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// hasEvent reports whether events hold a Warning with reason.
func hasEvent(events []string, reason string) bool {
	for _, e := range events {
		if strings.HasPrefix(e, "Warning "+reason+" ") {
			return true
		}
	}
	return false
}

// natReport is an accepted report of pod that arrived from an address that
// is no pod's (SNAT, a mesh, a proxy).
func (f *settleFixture) natReport(site, pod string) {
	f.tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
		LeaseTimeoutMs: (20 * time.Second).Milliseconds(), CheckIntervalMs: (5 * time.Second).Milliseconds(), PeerCount: 1},
		AuxRequest{Remote: "100.64.0.1", Accepted: true})
}

// A running pod whose sidecar mounts the token but has sent no accepted
// report for longer than the grace raises SidecarReportsUnauthenticated
// with the latest rejection, and counts in the gauge; an accepted report
// clears both.
func TestAuxSignals_UnauthenticatedPod(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	r := &sidecar.SidecarReport{Site: "dc2", Pod: "mysql-lion-dc2-a", Protocol: sidecar.FenceProtocol,
		Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}}
	f.tm.AnswerActiveSiteFrom(r, AuxRequest{Remote: "10.244.2.5", RemotePod: "mysql-lion-dc2-a", Reason: sidecar.RejectWrongAudience})
	f.maintain()
	gauge := metrics.FenceGateUnauthenticatedPods.WithLabelValues(f.fg.Namespace, f.fg.Name)
	if got := testutil.ToFloat64(gauge); got != 1 {
		t.Fatalf("unauthenticated pods gauge %v, want 1", got)
	}
	events := f.recordedEvents()
	if !hasEvent(events, v1beta1.EventSidecarReportsUnauthenticated) {
		t.Fatalf("events %q, want %s", events, v1beta1.EventSidecarReportsUnauthenticated)
	}
	for _, e := range events {
		if strings.Contains(e, v1beta1.EventSidecarReportsUnauthenticated) && (!strings.Contains(e, "mysql-lion-dc2-a") || !strings.Contains(e, sidecar.RejectWrongAudience)) {
			t.Fatalf("event %q does not name the pod and its rejection", e)
		}
	}
	// Rate-limited: the next pass raises nothing new.
	f.maintain()
	if events := f.recordedEvents(); hasEvent(events, v1beta1.EventSidecarReportsUnauthenticated) {
		t.Fatalf("the Warning was raised again within the hour: %q", events)
	}
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	f.maintain()
	if got := testutil.ToFloat64(gauge); got != 0 {
		t.Fatalf("unauthenticated pods gauge %v after an accepted report, want 0", got)
	}
}

// D1-a3: when nearly every accepted report arrives from an address that is
// not its pod's IP, the pod-IP signal is unavailable: the gauge reads 0 and
// SidecarPodIPSignalUnavailable is raised. A pod with no accepted report
// whose rejected reports come through the same address is then legacy
// evidence, and the gate takes the labelled legacy path.
func TestAuxSignals_PodIPSignalUnavailable(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-b", f.hash("dc2"), 20*time.Second, "")
	for i := 0; i < remoteMatchMinSamples; i++ {
		f.natReport("dc1", "mysql-lion-dc1-a")
	}
	if f.tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("the pod-IP signal stayed available")
	}
	// An authentication fault: dc2's new pod, heard over SQL, has no
	// accepted report, and its rejected ones come through the NAT.
	now := f.tm.clock.Now()
	f.tm.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: "mysql-lion-dc2-b"}, now, now)
	f.tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: "dc2", Pod: "mysql-lion-dc2-b", Protocol: sidecar.FenceProtocol,
		Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}}, AuxRequest{Remote: "100.64.0.1", Reason: sidecar.RejectUnverifiable})
	f.maintain()
	if got := testutil.ToFloat64(metrics.AuxPodIPSignalAvailable.WithLabelValues(f.fg.Namespace, f.fg.Name)); got != 0 {
		t.Fatalf("pod-IP signal gauge %v, want 0", got)
	}
	if events := f.recordedEvents(); !hasEvent(events, v1beta1.EventSidecarPodIPSignalUnavailable) {
		t.Fatalf("events %q, want %s", events, v1beta1.EventSidecarPodIPSignalUnavailable)
	}
	if !f.tm.legacyPossible() {
		t.Fatal("a pod without the pod-IP signal and no accepted report did not put the gate on the legacy path")
	}
}

// Scenario 32's condition: with status writes refused, a pod without the
// aux token projection appears; the durable record cannot change, but the
// reconciler's in-memory evidence puts the next failover on the labelled
// legacy path.
func TestSidecarTimingCeiling_StatusDeniedLegacyPodTakesTheLabelledPath(t *testing.T) {
	f := newSettleFixtureStatus(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"), true)
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	old := withoutAuxToken(groupPod(f.fg, "dc1", "mysql-lion-dc1-old", f.hash("dc1"), 20*time.Second, 5*time.Second, time.Now()))
	if err := f.c.Create(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	pollN(f.tm, 2)
	f.maintain()
	if f.record().LegacyPossible {
		t.Fatal("the record changed although status writes are refused")
	}
	if !f.tm.legacyPossible() {
		t.Fatal("the in-memory evidence did not reach the gate")
	}
	f.tm.publishDemotion([]string{"dc1"}, "dc2")
	token := currentToken(t, f.tm)
	for _, pod := range []string{oldPod, "mysql-lion-dc1-a"} {
		podReport{site: "dc1", pod: pod, state: sidecar.FenceStateAbsent, terminating: true, token: token}.ask(f.tm)
	}
	if p := f.tm.oldPrimaryFenceProof("dc1"); !p.proven || p.path != legacyPathEarly {
		t.Fatalf("proof %+v, want the labelled early legacy path", p)
	}
}

// settleOf needs every live pod's own accepted report: unaccepted reports,
// even from the pods' own IPs, keep legacyPossible standing.
func TestSidecarTimingCeiling_UnacceptedReportsDoNotSettle(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, true, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	for _, p := range []struct{ site, pod, ip string }{{"dc1", "mysql-lion-dc1-a", "10.244.1.5"}, {"dc2", "mysql-lion-dc2-a", "10.244.2.5"}} {
		f.tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: p.site, Pod: p.pod, Protocol: sidecar.FenceProtocol,
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
			LeaseTimeoutMs: (20 * time.Second).Milliseconds(), CheckIntervalMs: (5 * time.Second).Milliseconds(), PeerCount: 1},
			AuxRequest{Remote: p.ip, RemotePod: p.pod, Reason: sidecar.RejectUnverifiable})
	}
	f.maintain()
	if rec := f.record(); !rec.LegacyPossible || rec.SettledSpecHash != "" {
		t.Fatalf("record %+v settled on unaccepted reports", rec)
	}
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	f.maintain()
	if rec := f.record(); rec.LegacyPossible {
		t.Fatalf("record %+v did not settle on accepted reports", rec)
	}
}

// gpt-auth F8: clause (a) of legacyEvidence counts every listed pod that is
// not terminal and lacks the aux token projection, terminating ones
// included: a pod with a deletion timestamp may still run its containers,
// or run them on a node the API cannot reach. A terminal pod runs nothing.
func TestLegacyEvidence_TerminatingPodWithoutTheProjection(t *testing.T) {
	fg := newTestFG()
	now := time.Now()
	deleted := metav1.NewTime(now.Add(-time.Minute))
	cases := []struct {
		name   string
		mutate func(*corev1.Pod)
		want   bool
	}{
		{name: "running", want: true},
		{name: "terminating with its containers running", want: true, mutate: func(p *corev1.Pod) {
			p.DeletionTimestamp = &deleted
		}},
		{name: "terminating on an unreachable node", want: true, mutate: func(p *corev1.Pod) {
			p.DeletionTimestamp = &deleted
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionUnknown, Reason: "NodeLost"}}
		}},
		{name: "evicted (terminal)", want: false, mutate: func(p *corev1.Pod) {
			p.Status.Phase, p.Status.Reason = corev1.PodFailed, "Evicted"
		}},
		{name: "terminating, terminal", want: false, mutate: func(p *corev1.Pod) {
			p.DeletionTimestamp = &deleted
			p.Status.Phase = corev1.PodSucceeded
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			old := withoutAuxToken(groupPod(fg, "dc1", "mysql-lion-dc1-old", "h", 20*time.Second, 5*time.Second, now.Add(-time.Hour)))
			if tc.mutate != nil {
				tc.mutate(old)
			}
			obs := ceilingObservation{pods: []corev1.Pod{*old}, running: true}
			if got := legacyEvidence(obs, time.Minute, now); got != tc.want {
				t.Fatalf("legacyEvidence = %v, want %v", got, tc.want)
			}
		})
	}
}

// gpt-auth F8 with status writes denied (scenario 32's condition): a
// terminating pod without the projection still reaches the gate in memory.
func TestSidecarTimingCeiling_StatusDeniedTerminatingLegacyPod(t *testing.T) {
	f := newSettleFixtureStatus(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"), true)
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	old := withoutAuxToken(groupPod(f.fg, "dc1", "mysql-lion-dc1-old", f.hash("dc1"), 20*time.Second, 5*time.Second, time.Now()))
	old.Finalizers = []string{"test.bloodraven/keep"}
	if err := f.c.Create(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Delete(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	pollN(f.tm, 2)
	f.maintain()
	if f.record().LegacyPossible {
		t.Fatal("the record changed although status writes are refused")
	}
	if !f.tm.legacyPossible() {
		t.Fatal("a terminating pod without the aux token projection did not reach the gate as legacy evidence")
	}
}

// gpt-auth F3: a settled, quiet group is reconciled only when something it
// watches changes, and nothing does when a sidecar's token stops being
// accepted. The leader's sweeper evaluates the group between reconciles:
// the gauge and the per-pod Warning follow without any reconcile after
// the fault, and a timing record that needs a write enqueues the group.
func TestAuxSignalSweeper_QuietGroupGetsItsSignals(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2"))
	f.pod("dc1", "mysql-lion-dc1-a", f.hash("dc1"), 20*time.Second, "")
	f.pod("dc2", "mysql-lion-dc2-a", f.hash("dc2"), 20*time.Second, "")
	f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
	f.report("dc2", "mysql-lion-dc2-a", 20*time.Second)
	f.maintain()
	f.recordedEvents()
	gauge := metrics.FenceGateUnauthenticatedPods.WithLabelValues(f.fg.Namespace, f.fg.Name)
	if got := testutil.ToFloat64(gauge); got != 0 {
		t.Fatalf("setup: unauthenticated pods gauge %v, want 0", got)
	}

	// dc2's token stops being accepted; dc1 keeps reporting. No reconcile
	// runs from here on.
	enqueued := make(chan event.GenericEvent, 4)
	sw := &auxSignalSweeper{r: f.r, enqueue: enqueued}
	for i := 0; i < 24; i++ {
		f.tm.clock.(*clock.FakeClock).Advance(5 * time.Second)
		f.report("dc1", "mysql-lion-dc1-a", 20*time.Second)
		f.tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: "dc2", Pod: "mysql-lion-dc2-a", Protocol: sidecar.FenceProtocol,
			Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}},
			AuxRequest{Remote: "10.244.2.5", RemotePod: "mysql-lion-dc2-a", Reason: sidecar.RejectInvalid})
	}
	sw.sweep(context.Background())
	if got := testutil.ToFloat64(gauge); got != 1 {
		t.Fatalf("unauthenticated pods gauge %v after a sweep, want 1", got)
	}
	if events := f.recordedEvents(); !hasEvent(events, v1beta1.EventSidecarReportsUnauthenticated) {
		t.Fatalf("events %q after a sweep, want %s", events, v1beta1.EventSidecarReportsUnauthenticated)
	}
	select {
	case <-enqueued:
		t.Fatal("enqueued a group whose record needs no write")
	default:
	}

	// A pod of a template without the aux token appears (clause a): the
	// gate gets the evidence in memory and the group is enqueued for the
	// record's write.
	old := withoutAuxToken(groupPod(f.fg, "dc1", "mysql-lion-dc1-old", f.hash("dc1"), 20*time.Second, 5*time.Second, time.Now()))
	if err := f.c.Create(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	sw.sweep(context.Background())
	if !f.tm.legacyPossible() {
		t.Fatal("the sweep did not hand the gate the legacy evidence")
	}
	select {
	case ev := <-enqueued:
		if ev.Object.GetName() != f.fg.Name {
			t.Fatalf("enqueued %s, want %s", ev.Object.GetName(), f.fg.Name)
		}
	default:
		t.Fatal("the group whose record needs legacyPossible was not enqueued")
	}
}
