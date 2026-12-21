package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// ceilingRecord is a sidecarTiming record.
func ceilingRecord(lease, interval time.Duration, peers int32, legacy bool, witnesses ...string) *v1beta1.SidecarFenceTimingRecord {
	return &v1beta1.SidecarFenceTimingRecord{
		LeaseTimeout:      metav1.Duration{Duration: lease},
		PeerCheckInterval: metav1.Duration{Duration: interval},
		Peers:             peers,
		WitnessSites:      witnesses,
		LegacyPossible:    legacy,
		UpdatedAt:         metav1.NewTime(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)),
	}
}

// writeLog records the order of status and Deployment writes.
type writeLog struct {
	mu     sync.Mutex
	writes []string
}

func (l *writeLog) add(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.writes = append(l.writes, s)
}

// ceilingReconciler is newReconciler with an interceptor that logs writes
// and can fail status writes.
func ceilingReconciler(t *testing.T, failStatus bool, objs ...client.Object) (*MysqlFailoverGroupReconciler, client.Client, *writeLog, *record.FakeRecorder) {
	t.Helper()
	log := &writeLog{}
	scheme := testScheme()
	allObjs := withTestPassphraseSecrets(append([]client.Object{newTestSecret()}, objs...))
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(allObjs...).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if failStatus {
					return errors.New("status write refused")
				}
				log.add("status")
				return c.Status().Update(ctx, obj, opts...)
			},
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*appsv1.Deployment); ok {
					log.add("deployment")
				}
				return c.Update(ctx, obj, opts...)
			},
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*appsv1.Deployment); ok {
					log.add("deployment")
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
	rec := record.NewFakeRecorder(16)
	r := &MysqlFailoverGroupReconciler{Client: c, Scheme: scheme, Recorder: rec}
	return r, c, log, rec
}

// renderSite renders site's Deployment for fg.
func renderSite(t *testing.T, r *MysqlFailoverGroupReconciler, fg *v1beta1.MysqlFailoverGroup, site string) error {
	t.Helper()
	for _, s := range fg.Spec.Sites {
		if s.Name != site {
			continue
		}
		id, err := s.MySQLServerID()
		if err != nil {
			t.Fatal(err)
		}
		return r.reconcileDeployment(context.Background(), fg, s, id, fg.Spec.Image, testGroupPITRRender(fg))
	}
	t.Fatalf("no site %s", site)
	return nil
}

func getGroup(t *testing.T, c client.Client, fg *v1beta1.MysqlFailoverGroup) *v1beta1.MysqlFailoverGroup {
	t.Helper()
	var got v1beta1.MysqlFailoverGroup
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, &got); err != nil {
		t.Fatal(err)
	}
	return &got
}

func sidecarEnv(t *testing.T, c client.Client, fg *v1beta1.MysqlFailoverGroup, site, name string) string {
	t.Helper()
	var d appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, site)}, &d); err != nil {
		t.Fatal(err)
	}
	for _, ct := range d.Spec.Template.Spec.Containers {
		if ct.Name != sidecarContainerName {
			continue
		}
		for _, e := range ct.Env {
			if e.Name == name {
				return e.Value
			}
		}
	}
	return ""
}

// W4: a template that changes the sidecar's lease is written only after
// the ceiling covers it.
func TestSidecarTimingCeiling_RaisedBeforeTemplateWrite(t *testing.T) {
	fg := newTestFG()
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2")}
	r, c, log, _ := ceilingReconciler(t, false, fg)
	if err := renderSite(t, r, fg, "dc1"); err != nil {
		t.Fatal(err)
	}
	live := getGroup(t, c, fg)
	live.Spec.Sidecar.LeaseTimeout = &metav1.Duration{Duration: time.Minute}
	if err := c.Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	log.mu.Lock()
	log.writes = nil
	log.mu.Unlock()
	if err := renderSite(t, r, live, "dc1"); err != nil {
		t.Fatal(err)
	}
	if got := sidecarEnv(t, c, fg, "dc1", "LEASE_TIMEOUT"); got != "1m0s" {
		t.Fatalf("LEASE_TIMEOUT %q, want the new 1m0s", got)
	}
	rec := getGroup(t, c, fg).Status.FenceGate.SidecarTiming
	if rec.LeaseTimeout.Duration != time.Minute {
		t.Fatalf("ceiling lease %s, want 1m", rec.LeaseTimeout.Duration)
	}
	if !slices.Equal(log.writes, []string{"status", "deployment"}) {
		t.Fatalf("writes %v, want the status raise before the Deployment", log.writes)
	}
}

// W4: a ceiling that cannot be recorded holds the template write, with a
// WARN line and a Warning Event.
func TestSidecarTimingCeiling_FailedStatusWriteHoldsTemplate(t *testing.T) {
	fg := newTestFG()
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2")}
	ok, c, _, _ := ceilingReconciler(t, false, fg)
	if err := renderSite(t, ok, fg, "dc1"); err != nil {
		t.Fatal(err)
	}
	var d appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, "dc1")}, &d); err != nil {
		t.Fatal(err)
	}
	live := getGroup(t, c, fg)
	live.Spec.Sidecar.LeaseTimeout = &metav1.Duration{Duration: time.Minute}
	r, c2, _, events := ceilingReconciler(t, true, live, d.DeepCopy())
	err := renderSite(t, r, live, "dc1")
	if !errors.Is(err, errSidecarTimingRecordFailed) {
		t.Fatalf("err %v, want errSidecarTimingRecordFailed", err)
	}
	if got := sidecarEnv(t, c2, fg, "dc1", "LEASE_TIMEOUT"); got != "20s" {
		t.Fatalf("LEASE_TIMEOUT %q: the template was written without the ceiling", got)
	}
	select {
	case e := <-events.Events:
		if !strings.Contains(e, v1beta1.EventSidecarFenceTimingRecordFailed) || !strings.HasPrefix(e, corev1.EventTypeWarning) {
			t.Errorf("event %q", e)
		}
	default:
		t.Error("no SidecarFenceTimingRecordFailed Event")
	}
}

// groupPod is a live pod of site running sidecar timing lease/interval and
// the given spec hash.
func groupPod(fg *v1beta1.MysqlFailoverGroup, site, name, hash string, lease, interval time.Duration, started time.Time) *corev1.Pod {
	labels := commonLabels(fg.Name, site)
	var peers []string
	for _, s := range fg.Spec.Sites {
		if s.Name != site {
			peers = append(peers, fmt.Sprintf("%s:%d", internalSiteServiceHost(fg.Name, s.Name, fg.Namespace), sidecarPort))
		}
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fg.Namespace, Labels: labels,
			Annotations:       map[string]string{v1beta1.SpecHashAnnotation: hash},
			CreationTimestamp: metav1.NewTime(started)},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: sidecarContainerName, Env: []corev1.EnvVar{
			{Name: "LEASE_TIMEOUT", Value: lease.String()},
			{Name: "PEER_CHECK_INTERVAL", Value: interval.String()},
			{Name: "PEER_ADDRESSES", Value: strings.Join(peers, ",")},
		}, VolumeMounts: []corev1.VolumeMount{{Name: sidecar.AuxTokenVolumeName, MountPath: sidecar.AuxTokenMountPath, ReadOnly: true}}}},
			Volumes: []corev1.Volume{auxTokenVolume()}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &metav1.Time{Time: started}},
	}
}

// withoutAuxToken strips the aux token projection from p: a pod of a
// template from before authenticated reports.
func withoutAuxToken(p *corev1.Pod) *corev1.Pod {
	p.Spec.Volumes = nil
	for i := range p.Spec.Containers {
		p.Spec.Containers[i].VolumeMounts = nil
	}
	return p
}

// W4: a group with no record (upgraded from a release before it) gets one
// from the spec and every live pod, with legacyPossible.
func TestSidecarTimingCeiling_InitializedFromLivePodsWithLegacyPossible(t *testing.T) {
	fg := newTestFG()
	pod := groupPod(fg, "dc1", "mysql-lion-dc1-a", "h1", 45*time.Second, 5*time.Second, time.Now().Add(-time.Hour))
	r, c, _, _ := ceilingReconciler(t, false, fg, pod)
	r.maintainSidecarTiming(context.Background(), fg)
	rec := getGroup(t, c, fg).Status.FenceGate.SidecarTiming
	if rec == nil || rec.LeaseTimeout.Duration != 45*time.Second || !rec.LegacyPossible {
		t.Fatalf("record %+v, want the live pod's 45s lease and legacyPossible", rec)
	}
	if !slices.Equal(rec.WitnessSites, []string{"dc1", "dc2"}) {
		t.Errorf("witnesses %v", rec.WitnessSites)
	}
	_, _, legacy := fenceCeilingFromStatus(getGroup(t, c, fg))
	if !legacy {
		t.Error("the gate does not see legacyPossible")
	}
}

// W4/D5: the record is lowered to the spec, and legacyPossible cleared,
// only once every pod runs the current template and reported protocol 3
// itself.
func TestSidecarTimingCeiling_LoweredOnlyAfterEveryPodReportsProtocol3(t *testing.T) {
	fg := newTestFG()
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: ceilingRecord(time.Minute, 5*time.Second, 1, true, "dc1", "dc2")}
	r, c, _, _ := ceilingReconciler(t, false, fg)
	for _, s := range []string{"dc1", "dc2"} {
		if err := renderSite(t, r, fg, s); err != nil {
			t.Fatal(err)
		}
	}
	hash := func(site string) string {
		var d appsv1.Deployment
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, site)}, &d); err != nil {
			t.Fatal(err)
		}
		return d.Annotations[v1beta1.SpecHashAnnotation]
	}
	started := time.Now().Add(-time.Hour)
	for _, p := range []*corev1.Pod{
		groupPod(fg, "dc1", "mysql-lion-dc1-a", hash("dc1"), 20*time.Second, 5*time.Second, started),
		groupPod(fg, "dc2", "mysql-lion-dc2-a", hash("dc2"), 20*time.Second, 5*time.Second, started),
	} {
		if err := c.Create(context.Background(), p); err != nil {
			t.Fatal(err)
		}
	}
	tm, _, _, _ := newGateTopologyManager(t)
	runner := NewTopologyManagerRunner(c, nil, nil, nil, testLogger())
	runner.SetManagerForTest(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, tm)
	r.Runner = runner
	report := func(site, pod string) {
		tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol,
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
			LeaseTimeoutMs: (20 * time.Second).Milliseconds(), CheckIntervalMs: (5 * time.Second).Milliseconds(), PeerCount: 1})
	}
	report("dc1", "mysql-lion-dc1-a")
	r.maintainSidecarTiming(context.Background(), getGroup(t, c, fg))
	if rec := getGroup(t, c, fg).Status.FenceGate.SidecarTiming; rec.LeaseTimeout.Duration != time.Minute || !rec.LegacyPossible {
		t.Fatalf("record %+v lowered while dc2's pod has not reported protocol 3", rec)
	}
	report("dc2", "mysql-lion-dc2-a")
	r.maintainSidecarTiming(context.Background(), getGroup(t, c, fg))
	rec := getGroup(t, c, fg).Status.FenceGate.SidecarTiming
	if rec.LeaseTimeout.Duration != 20*time.Second || rec.LegacyPossible || rec.SettledSpecHash == "" {
		t.Fatalf("record %+v, want lowered to the spec with legacyPossible cleared", rec)
	}
}

// W4: a site added to the group is no witness while a template that does
// not ping it may run.
func TestSidecarTimingCeiling_AddedSiteIsNoWitnessForOldTemplate(t *testing.T) {
	fg := newTestFG()
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: ceilingRecord(20*time.Second, 5*time.Second, 1, false, "dc1", "dc2")}
	r, c, _, _ := ceilingReconciler(t, false, fg)
	if err := renderSite(t, r, fg, "dc1"); err != nil {
		t.Fatal(err)
	}
	live := getGroup(t, c, fg)
	dc3 := live.Spec.Sites[1]
	dc3.Name, dc3.ServerID = "dc3", 3
	live.Spec.Sites = append(live.Spec.Sites, dc3)
	if err := c.Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	if err := renderSite(t, r, live, "dc1"); err != nil {
		t.Fatal(err)
	}
	rec := getGroup(t, c, fg).Status.FenceGate.SidecarTiming
	if slices.Contains(rec.WitnessSites, "dc3") {
		t.Fatalf("witnesses %v include dc3, which dc2's running template does not ping", rec.WitnessSites)
	}
	if rec.Peers < 2 {
		t.Errorf("peers %d, want the new template's 2", rec.Peers)
	}
	_, witnesses, _ := fenceCeilingFromStatus(getGroup(t, c, fg))
	if slices.Contains(witnesses, "dc3") {
		t.Fatalf("the gate takes dc3 as a witness: %v", witnesses)
	}
}

// W4: the ceiling survives an operator restart: a new process waits the
// recorded lease although no pod has reported it to it.
func TestFenceGate_CeilingSurvivesRestart(t *testing.T) {
	fg := newTestFG()
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{SidecarTiming: ceilingRecord(time.Minute, 5*time.Second, 1, false, "dc1", "dc2")}
	cfg, err := CRConfigToTopologyConfig(fg)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SidecarFenceCeiling.LeaseTimeout != time.Minute || cfg.LegacyPossible {
		t.Fatalf("config ceiling %+v legacy %v", cfg.SidecarFenceCeiling, cfg.LegacyPossible)
	}
	tm, site0, _, clk := newGateTopologyManager(t)
	tm.cfg.SidecarFenceCeiling, tm.cfg.WitnessSites = cfg.SidecarFenceCeiling, cfg.WitnessSites
	loseOldPrimary(t, tm, site0, clk)
	added := memberAdded(tm, "dc1")
	bound := added.Add(gateRtt + time.Minute + gateB + fenceGateSlack)
	for clk.Now().Before(bound.Add(-time.Second)) {
		witnessFor(tm, clk, time.Second)
		if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
			t.Fatalf("proven %s after the demotion, before the recorded lease's bound", clk.Now().Sub(added))
		}
	}
	witnessFor(tm, clk, 3*time.Second)
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("not proven past the recorded lease's bound: %+v", p)
	}
}
