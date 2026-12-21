package controller

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

const (
	rollOrderDisabledBody = `{"enabled":false}`
	rollOrderCleanBody    = `{"enabled":true,"storeReady":true,"consecutiveFailedScans":0,"archive":{"destination":"s3://archive","encryptionMode":"None","state":"Verified","archiveID":"ar1-aaaaaaaaaaaaaaaaaaaaaaaaaa"}}`
)

// rollOrderSidecars serves one /archiver/status body per site, switchable.
type rollOrderSidecars struct {
	mu     sync.Mutex
	bodies map[string]string
}

func (s *rollOrderSidecars) set(site, body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bodies[site] = body
}

func (s *rollOrderSidecars) clients(t *testing.T, sites []string) []*internalmysql.SidecarClient {
	t.Helper()
	out := make([]*internalmysql.SidecarClient, len(sites))
	for i, site := range sites {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			s.mu.Lock()
			body := s.bodies[site]
			s.mu.Unlock()
			fmt.Fprint(w, body)
		}))
		t.Cleanup(srv.Close)
		out[i] = internalmysql.NewSidecarClient(srv.URL)
	}
	return out
}

// TestPITRArchiveEnableRolloutOrderIsAwaitingRollout is #292: PITR is
// enabled on a three-site group whose Deployments all carry the disabled
// render. The ordered update reaches pdx, then the reader, then hands the
// primary over and rolls the old primary iad last. Every site whose roll is
// pending is AwaitingRollout, including iad while it is still the active
// site whose Deployment the group hold reads; nothing is ArchiverDisabled
// and no PITRArchiveNotReady Warning fires. It holds whether the topology
// manager's pending list follows the update or lags behind it (empty).
func TestPITRArchiveEnableRolloutOrderIsAwaitingRollout(t *testing.T) {
	for _, driftLags := range []bool{false, true} {
		t.Run(fmt.Sprintf("drift list lags=%v", driftLags), func(t *testing.T) {
			sites := []string{"iad", "pdx", "reader"}
			fg := pitrArchiveFG(nil)
			fg.UID = "uid-292"
			fg.Spec.Sites = []v1beta1.SiteSpec{{Name: "iad", ServerID: 101}, {Name: "pdx", ServerID: 102}, {Name: "reader", ServerID: 103}}
			fg.Status.ActiveSite = "iad"
			nn := FailoverGroupNamespacedName(fg)

			objs := []client.Object{fg}
			for _, site := range sites {
				d := rollOrderDeployment(fg, site, pitrRenderDisabled())
				objs = append(objs, &d)
			}
			c := fake.NewClientBuilder().WithScheme(testScheme()).
				WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(objs...).Build()
			rec := record.NewFakeRecorder(100)
			r := &TopologyManagerRunner{client: c, recorder: rec, logger: slog.New(slog.DiscardHandler),
				managers: make(map[types.NamespacedName]*managedTopology)}

			// The render the ordered update delivers: the plaintext
			// candidate, read the way the reconciler resolves it.
			var deploys appsv1.DeploymentList
			if err := c.List(context.Background(), &deploys); err != nil {
				t.Fatal(err)
			}
			desired, _ := resolvePITRRender(fg, deploys.Items)
			if !desired.Enabled {
				t.Fatalf("desired render %+v, want an enabled archiver", desired)
			}

			sidecars := &rollOrderSidecars{bodies: map[string]string{}}
			for _, site := range sites {
				sidecars.set(site, rollOrderDisabledBody)
			}
			p := r.newPITRArchiverPoller(context.Background(), fg, nn, sidecars.clients(t, sites), nil)
			r.managers[nn] = &managedTopology{archiver: p}
			var mu sync.Mutex
			pending := slices.Clone(sites)
			p.awaitingRollout = func() []string {
				mu.Lock()
				defer mu.Unlock()
				if driftLags {
					return nil
				}
				return slices.Clone(pending)
			}

			roll := func(site string) {
				t.Helper()
				var d appsv1.Deployment
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, site)}, &d); err != nil {
					t.Fatal(err)
				}
				d.Annotations[v1beta1.PITRRenderAnnotation] = desired.Canonical()
				if err := c.Update(context.Background(), &d); err != nil {
					t.Fatal(err)
				}
				mu.Lock()
				pending = slices.DeleteFunc(pending, func(s string) bool { return s == site })
				mu.Unlock()
				sidecars.set(site, rollOrderCleanBody)
			}
			handOff := func(to string) {
				t.Helper()
				var cur v1beta1.MysqlFailoverGroup
				if err := c.Get(context.Background(), nn, &cur); err != nil {
					t.Fatal(err)
				}
				cur.Status.ActiveSite = to
				if err := c.Status().Update(context.Background(), &cur); err != nil {
					t.Fatal(err)
				}
			}

			t0 := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
			round := 0
			poll := func(wantAwaiting ...string) {
				t.Helper()
				at := t0.Add(time.Duration(round) * 30 * time.Second)
				round++
				p.now = func() time.Time { return at }
				p.round(context.Background())
				cond, _ := pitrCondition(t, c, nn)
				if cond == nil {
					t.Fatalf("round %d: no PITRArchiveReady condition", round)
				}
				if cond.Reason == v1beta1.ReasonArchiverDisabled || strings.Contains(cond.Message, "profileName") {
					t.Fatalf("round %d: %s/%s %q, want no ArchiverDisabled during the ordered update", round, cond.Status, cond.Reason, cond.Message)
				}
				if len(wantAwaiting) == 0 {
					if cond.Status != cTrue {
						t.Fatalf("round %d: %s/%s %q, want True once every site rolled", round, cond.Status, cond.Reason, cond.Message)
					}
					return
				}
				if cond.Status != cUnknown || cond.Reason != v1beta1.ReasonAwaitingRollout {
					t.Fatalf("round %d: %s/%s %q, want Unknown/%s", round, cond.Status, cond.Reason, cond.Message, v1beta1.ReasonAwaitingRollout)
				}
				var named []string
				for _, site := range sites {
					if strings.Contains(cond.Message, site+": "+pitrArchiveAwaitingRolloutText) {
						named = append(named, site)
					}
				}
				if !slices.Equal(named, wantAwaiting) {
					t.Fatalf("round %d: message %q names %v, want %v", round, cond.Message, named, wantAwaiting)
				}
			}

			poll("iad", "pdx", "reader")
			poll("iad", "pdx", "reader")
			roll("pdx")
			poll("iad", "reader")
			poll("iad", "reader")
			roll("reader")
			// The bug window: iad is still the active site, so the group
			// hold reads its disabled render.
			for i := 0; i < 4; i++ {
				poll("iad")
			}
			handOff("pdx")
			poll("iad")
			poll("iad")
			roll("iad")
			poll()

			if w, _ := countPITREvents(drainEventsPITR(rec)); w != 0 {
				t.Fatalf("%d PITRArchiveNotReady Warnings during an ordinary PITR enable, want none", w)
			}
		})
	}
}

// rollOrderDeployment is fg's site Deployment carrying render (as
// siteDeploy takes it), with its
// pods on the current template.
func rollOrderDeployment(fg *v1beta1.MysqlFailoverGroup, site string, render any) appsv1.Deployment {
	d := siteDeploy(fg, site, render)
	d.Generation = 1
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1, ReadyReplicas: 1}
	return d
}

// The detail of a disabled archiver outside a pending rollout names only a
// cause the operator saw: the profile (and only then profileName), the
// group's render, or the site's own Deployment; never a pod state it did
// not observe.
func TestPITRArchiveDisabledDetail(t *testing.T) {
	encrypted := func(fg *v1beta1.MysqlFailoverGroup) {
		fg.Spec.Backup.Profiles[0].Encryption = &v1beta1.BackupEncryptionSpec{PassphraseSecretKeyRef: v1beta1.PassphraseSecretKeyRef{Name: "pass"}}
	}
	base := pitrArchiveFG(nil)
	base.UID = "uid-detail"
	desired, _ := resolvePITRRender(base, nil)
	rolled := func(fg *v1beta1.MysqlFailoverGroup, site string) appsv1.Deployment {
		d := rollOrderDeployment(fg, site, desired)
		d.ResourceVersion = "1"
		d.Spec.Selector = mysqlDeploymentSelector(fg, site)
		return d
	}
	cases := []struct {
		name    string
		mutate  func(fg *v1beta1.MysqlFailoverGroup)
		deploys func(fg *v1beta1.MysqlFailoverGroup) []appsv1.Deployment
		listed  bool
		want    string
	}{
		{name: "profileName names no profile", mutate: func(fg *v1beta1.MysqlFailoverGroup) { fg.Spec.Backup.PITR.ProfileName = "does-not-exist" }, listed: true,
			want: pitrArchiveDisabledPrefix + `spec.backup.pitr.profileName "does-not-exist" names no entry in spec.backup.profiles; set it to an existing S3, PVC, GCS or Azure Blob profile`},
		{name: "profileName empty", mutate: func(fg *v1beta1.MysqlFailoverGroup) { fg.Spec.Backup.PITR.ProfileName = "" }, listed: true,
			want: pitrArchiveDisabledPrefix + "spec.backup.pitr.profileName is empty; set it to an existing S3, PVC, GCS or Azure Blob profile"},
		{name: "an existing profile with an invalid destination", mutate: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Backup.Profiles[0].Storage.S3.EndpointURL = "https://archive.example:notaport"
		}, listed: true, want: "profile \"nightly\" (spec.backup.pitr.profileName) has no valid archive destination"},
		{name: "encrypted profile without a key snapshot yet", mutate: encrypted, listed: true, want: pitrArchiveDisabledRenderText},
		{name: "Deployments not read", listed: false, want: pitrArchiveDisabledEnabledText},
		{name: "no Deployment for the site", listed: true, want: pitrArchiveDisabledNoDeploymentText},
		{name: "the Deployment carries the render and finished rolling", listed: true, deploys: func(fg *v1beta1.MysqlFailoverGroup) []appsv1.Deployment {
			return []appsv1.Deployment{rolled(fg, "pdx")}
		}, want: pitrArchiveDisabledRolledText},
		{name: "the Deployment carries the render and its pod is being replaced", listed: true, deploys: func(fg *v1beta1.MysqlFailoverGroup) []appsv1.Deployment {
			d := rolled(fg, "pdx")
			d.Generation = 2
			return []appsv1.Deployment{d}
		}, want: pitrArchiveDisabledReplacingText},
		{name: "the Deployment does not carry the render yet", listed: true, deploys: func(fg *v1beta1.MysqlFailoverGroup) []appsv1.Deployment {
			d := rolled(fg, "pdx")
			d.Annotations[v1beta1.PITRRenderAnnotation] = pitrRenderDisabled().Canonical()
			return []appsv1.Deployment{d}
		}, want: pitrArchiveDisabledNotWrittenText},
		{name: "the Deployment's selector is refused", listed: true, deploys: func(fg *v1beta1.MysqlFailoverGroup) []appsv1.Deployment {
			d := rolled(fg, "pdx")
			d.Annotations[v1beta1.PITRRenderAnnotation] = pitrRenderDisabled().Canonical()
			d.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "other"}}
			return []appsv1.Deployment{d}
		}, want: pitrArchiveDisabledRefusedText},
		{name: "renders deferred by an unreadable Deployment", listed: true, deploys: func(fg *v1beta1.MysqlFailoverGroup) []appsv1.Deployment {
			d := rolled(fg, "pdx")
			d.Annotations[v1beta1.PITRRenderAnnotation] = pitrRenderDisabled().Canonical()
			iad := rolled(fg, "iad")
			iad.Annotations[v1beta1.PITRRenderAnnotation] = "{not json"
			return []appsv1.Deployment{iad, d}
		}, want: fmt.Sprintf(pitrArchiveDisabledDeferredTempl, resourceName("orders", "iad"))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fg := base.DeepCopy()
			if tc.mutate != nil {
				tc.mutate(fg)
			}
			var deploys []appsv1.Deployment
			if tc.deploys != nil {
				deploys = tc.deploys(fg)
			}
			got := pitrArchiveRenderViewOf(fg, deploys, tc.listed).detailFor("pdx")
			if !strings.Contains(got, tc.want) {
				t.Fatalf("detail = %q, want %q", got, tc.want)
			}
			if strings.Contains(got, "profileName") != strings.Contains(tc.want, "profileName") {
				t.Fatalf("only a profile cause may name profileName: %q", got)
			}
		})
	}
}

func TestPITRUnrolledSites(t *testing.T) {
	fg := pitrArchiveFG(nil)
	fg.UID = "uid-unrolled"
	fg.Spec.Sites = []v1beta1.SiteSpec{{Name: "iad", ServerID: 101}, {Name: "pdx", ServerID: 102}, {Name: "reader", ServerID: 103}}
	desired, _ := resolvePITRRender(fg, nil)
	if !desired.Enabled {
		t.Fatalf("desired render %+v, want an enabled archiver", desired)
	}
	rolled := func(site string) appsv1.Deployment {
		d := rollOrderDeployment(fg, site, desired)
		d.ResourceVersion = "1"
		d.Spec.Selector = mysqlDeploymentSelector(fg, site)
		return d
	}
	disabled := func(site string) appsv1.Deployment {
		d := rolled(site)
		d.Annotations[v1beta1.PITRRenderAnnotation] = pitrRenderDisabled().Canonical()
		return d
	}
	cases := []struct {
		name    string
		action  pitrRenderAction
		deploys func() []appsv1.Deployment
		want    []string
	}{
		{"every site rolled", pitrRenderApply, func() []appsv1.Deployment {
			return []appsv1.Deployment{rolled("iad"), rolled("pdx"), rolled("reader")}
		}, nil},
		{"a site still on the disabled render", pitrRenderApply, func() []appsv1.Deployment {
			return []appsv1.Deployment{disabled("iad"), rolled("pdx"), rolled("reader")}
		}, []string{"iad"}},
		{"a written Deployment whose controller has not observed it", pitrRenderApply, func() []appsv1.Deployment {
			d := rolled("pdx")
			d.Generation = 2
			return []appsv1.Deployment{rolled("iad"), d, rolled("reader")}
		}, []string{"pdx"}},
		{"a pod of the older template still counted", pitrRenderApply, func() []appsv1.Deployment {
			d := rolled("reader")
			d.Status.Replicas, d.Status.UpdatedReplicas = 2, 1
			return []appsv1.Deployment{rolled("iad"), rolled("pdx"), d}
		}, []string{"reader"}},
		{"an unreadable annotation the reconciler rewrites", pitrRenderApply, func() []appsv1.Deployment {
			d := rolled("iad")
			d.Annotations[v1beta1.PITRRenderAnnotation] = "{not json"
			return []appsv1.Deployment{d, rolled("pdx"), rolled("reader")}
		}, []string{"iad"}},
		{"renders deferred: no existing Deployment is written", pitrRenderDefer, func() []appsv1.Deployment {
			d := rolled("iad")
			d.Annotations[v1beta1.PITRRenderAnnotation] = "{not json"
			return []appsv1.Deployment{d, disabled("pdx"), rolled("reader")}
		}, nil},
		{"renders deferred: a pod being replaced onto the render still counts", pitrRenderDefer, func() []appsv1.Deployment {
			d := rolled("reader")
			d.Generation = 2
			return []appsv1.Deployment{disabled("iad"), rolled("pdx"), d}
		}, []string{"reader"}},
		{"a refused selector is never written", pitrRenderApply, func() []appsv1.Deployment {
			d := disabled("pdx")
			d.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"app": "other"}}
			return []appsv1.Deployment{rolled("iad"), d, rolled("reader")}
		}, nil},
		{"a removed site is not polled", pitrRenderApply, func() []appsv1.Deployment {
			return []appsv1.Deployment{rolled("iad"), rolled("pdx"), rolled("reader"), rollOrderDeployment(fg, "dfw", pitrRenderDisabled())}
		}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := pitrUnrolledSites(fg, tc.deploys(), desired, tc.action); !slices.Equal(got, tc.want) {
				t.Fatalf("unrolled = %v, want %v", got, tc.want)
			}
		})
	}
}

// Under renders deferred by an unreadable Deployment, a site whose
// Deployment carries the disabled render gets no rollout: it is
// ArchiverDisabled after two polls with the deferral named, not
// AwaitingRollout for 30 minutes.
func TestPITRArchiveDeferredRenderIsNotAwaitingRollout(t *testing.T) {
	fg := pitrArchiveFG(nil)
	fg.UID = "uid-deferred"
	nn := FailoverGroupNamespacedName(fg)
	iad := rollOrderDeployment(fg, "iad", "{not json")
	pdx := rollOrderDeployment(fg, "pdx", pitrRenderDisabled())
	if _, action := resolvePITRRender(fg, []appsv1.Deployment{iad, pdx}); action != pitrRenderDefer {
		t.Fatalf("action = %v, want Defer", action)
	}
	c := fake.NewClientBuilder().WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg, &iad, &pdx).Build()
	rec := record.NewFakeRecorder(100)
	r := &TopologyManagerRunner{client: c, recorder: rec, logger: slog.New(slog.DiscardHandler),
		managers: make(map[types.NamespacedName]*managedTopology)}
	sidecars := &rollOrderSidecars{bodies: map[string]string{"iad": rollOrderCleanBody, "pdx": rollOrderDisabledBody}}
	p := r.newPITRArchiverPoller(context.Background(), fg, nn, sidecars.clients(t, []string{"iad", "pdx"}), nil)
	r.managers[nn] = &managedTopology{archiver: p}
	p.awaitingRollout = func() []string { return nil }
	t0 := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		at := t0.Add(time.Duration(i) * 30 * time.Second)
		p.now = func() time.Time { return at }
		p.round(context.Background())
	}
	cond, _ := pitrCondition(t, c, nn)
	want := "pdx: " + fmt.Sprintf(pitrArchiveDisabledDeferredTempl, iad.Name)
	if cond == nil || cond.Reason != v1beta1.ReasonArchiverDisabled || cond.Message != want {
		t.Fatalf("condition = %+v, want ArchiverDisabled %q", cond, want)
	}
}

// The ArchiverDisabled Warning of a sidecar that is not awaiting a roll
// carries the site's cause: here its Deployment carries the PITR render and
// has finished rolling, so the sidecar disagrees with its own Deployment.
func TestPITRArchiveDisabledWarningNamesCause(t *testing.T) {
	fg := pitrArchiveFG(nil)
	fg.UID = "uid-warning"
	nn := FailoverGroupNamespacedName(fg)
	desired, _ := resolvePITRRender(fg, nil)
	iad := rollOrderDeployment(fg, "iad", desired)
	pdx := rollOrderDeployment(fg, "pdx", desired)
	c := fake.NewClientBuilder().WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg, &iad, &pdx).Build()
	rec := record.NewFakeRecorder(100)
	r := &TopologyManagerRunner{client: c, recorder: rec, logger: slog.New(slog.DiscardHandler),
		managers: make(map[types.NamespacedName]*managedTopology)}
	sidecars := &rollOrderSidecars{bodies: map[string]string{"iad": rollOrderCleanBody, "pdx": rollOrderDisabledBody}}
	p := r.newPITRArchiverPoller(context.Background(), fg, nn, sidecars.clients(t, []string{"iad", "pdx"}), nil)
	r.managers[nn] = &managedTopology{archiver: p}
	p.awaitingRollout = func() []string { return nil }
	t0 := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		at := t0.Add(time.Duration(i) * 30 * time.Second)
		p.now = func() time.Time { return at }
		p.round(context.Background())
	}
	cond, _ := pitrCondition(t, c, nn)
	if cond == nil || cond.Reason != v1beta1.ReasonArchiverDisabled || cond.Message != "pdx: "+pitrArchiveDisabledRolledText {
		t.Fatalf("condition = %+v, want ArchiverDisabled with the rolled-Deployment detail", cond)
	}
	events := drainEventsPITR(rec)
	if w, _ := countPITREvents(events); w != 1 || !strings.Contains(events[0], pitrArchiveDisabledRolledText) || strings.Contains(events[0], "profileName") {
		t.Fatalf("events = %v, want one Warning with the rolled-Deployment detail", events)
	}
}

// While PITR is being disabled, the active site's Deployment already
// carries the disabled render, so the group's writers run no archiver; a
// site whose Deployment still carries the enabled render, or still runs a
// pod of an older template, may still archive, and its reclone probes the
// sidecar instead of skipping the tail wait.
func TestPITRArchiveTailNeedFollowsTheRecipient(t *testing.T) {
	fg := pitrArchiveFG(nil)
	fg.UID = "uid-tail"
	fg.Spec.Sites = []v1beta1.SiteSpec{{Name: "iad", ServerID: 101}, {Name: "pdx", ServerID: 102}, {Name: "reader", ServerID: 103}}
	fg.Status.ActiveSite = "iad"
	enabled, _ := resolvePITRRender(fg, nil)
	fg.Spec.Backup.PITR.Enabled = false
	reader := rollOrderDeployment(fg, "reader", pitrRenderDisabled())
	reader.Generation = 2
	deploys := []appsv1.Deployment{
		rollOrderDeployment(fg, "iad", pitrRenderDisabled()),
		rollOrderDeployment(fg, "pdx", enabled),
		reader,
	}
	p := newArchiverPoller("default", "orders", []string{"iad", "pdx", "reader"}, make([]*internalmysql.SidecarClient, 3), nil, slog.New(slog.DiscardHandler))
	p.setRenderView(pitrArchiveRenderViewOf(fg, deploys, true))
	for site, want := range map[string]ArchiveTailNeed{"iad": ArchiveTailNone, "pdx": ArchiveTailProbe, "reader": ArchiveTailProbe} {
		if got := p.ArchiveTailNeed(site); got != want {
			t.Errorf("ArchiveTailNeed(%s) = %v, want %v", site, got, want)
		}
	}
	// A failed list keeps what the Deployments said.
	p.setRenderView(pitrArchiveRenderViewOf(fg, nil, false))
	if got := p.ArchiveTailNeed("pdx"); got != ArchiveTailProbe {
		t.Errorf("after a failed list ArchiveTailNeed(pdx) = %v, want %v", got, ArchiveTailProbe)
	}
}

// A failure elsewhere keeps its reason, and the sites awaiting their
// rollout stay listed in the message (scenario 77 with archive storage
// failing).
func TestPITRArchiveFalseListsRolloutSites(t *testing.T) {
	tr := newPITRArchiveTracker(nil)
	t0 := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	tr.observe(t0, []archiverPollResult{
		{site: "iad", status: pitrDisabled().status, awaitingRollout: true},
		{site: "pdx", status: pitrInitFailed("no credentials").status},
	})
	v := tr.current()
	want := "iad: " + pitrArchiveAwaitingRolloutText + "; pdx: archive store init: no credentials"
	if v.Status != cFalse || v.Reason != v1beta1.ReasonArchiveStoreInitFailed || v.Message != want {
		t.Fatalf("verdict = %+v, want False/%s %q", v, v1beta1.ReasonArchiveStoreInitFailed, want)
	}
}

// An ArchiverDisabled verdict, inherited (persisted before #292 was fixed)
// or the tracker's own (a rollout an earlier round could not see yet),
// stays False, so its Warning is still followed by PITRArchiveRecovered,
// but its message is rewritten to the rollout once every non-clean site
// awaits it. It is kept while a site is inconclusive; other reasons keep
// their message.
func TestPITRArchiveDisabledMessageFollowsRollout(t *testing.T) {
	t0 := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	staleText := "iad: sidecar reports PITR archiving disabled although spec.backup.pitr.enabled is true; check that spec.backup.pitr.profileName names an existing profile"
	stale := &metav1.Condition{Type: v1beta1.ConditionPITRArchiveReady, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonArchiverDisabled, Message: staleText}
	awaiting := []archiverPollResult{
		{site: "iad", status: pitrDisabled().status, awaitingRollout: true},
		{site: "pdx", status: pitrClean().status},
	}
	rolloutText := "iad: " + pitrArchiveAwaitingRolloutText

	tr := newPITRArchiveTracker(stale)
	tr.observe(t0, awaiting)
	if v := tr.current(); v.Status != cFalse || v.Reason != v1beta1.ReasonArchiverDisabled || v.Message != rolloutText {
		t.Fatalf("seeded ArchiverDisabled: verdict = %+v, want False/%s %q", v, v1beta1.ReasonArchiverDisabled, rolloutText)
	}
	clean := []archiverPollResult{{site: "iad", status: pitrClean().status}, {site: "pdx", status: pitrClean().status}}
	tr.observe(t0.Add(30*time.Second), clean)
	tr.observe(t0.Add(time.Minute), clean)
	if v := tr.current(); v.Status != cTrue {
		t.Fatalf("after the roll: verdict = %+v, want True", v)
	}

	own := newPITRArchiveTracker(nil)
	disabled := []archiverPollResult{{site: "iad", status: pitrDisabled().status}, {site: "pdx", status: pitrClean().status}}
	own.observe(t0, disabled)
	own.observe(t0.Add(30*time.Second), disabled)
	if v := own.current(); v.Reason != v1beta1.ReasonArchiverDisabled {
		t.Fatalf("two disabled polls: verdict = %+v, want ArchiverDisabled", v)
	}
	own.observe(t0.Add(time.Minute), awaiting)
	if v := own.current(); v.Status != cFalse || v.Message != rolloutText {
		t.Fatalf("own ArchiverDisabled then a rollout: verdict = %+v, want False with %q", v, rolloutText)
	}

	inconclusive := newPITRArchiveTracker(stale)
	inconclusive.observe(t0, []archiverPollResult{
		{site: "iad", status: pitrDisabled().status, awaitingRollout: true},
		{site: "pdx", err: pitrMiss().err},
	})
	if v := inconclusive.current(); v.Message != staleText {
		t.Fatalf("a site inconclusive: verdict = %+v, want the message kept", v)
	}

	otherReason := newPITRArchiveTracker(&metav1.Condition{Type: v1beta1.ConditionPITRArchiveReady, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonArchiverError, Message: "iad: boom"})
	otherReason.observe(t0, awaiting)
	if v := otherReason.current(); v.Reason != v1beta1.ReasonArchiverError || v.Message != "iad: boom" {
		t.Fatalf("seeded ArchiverError: verdict = %+v, want it kept", v)
	}
}
