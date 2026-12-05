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

// rollOrderDeployment is fg's site Deployment carrying render, with its
// pods on the current template.
func rollOrderDeployment(fg *v1beta1.MysqlFailoverGroup, site string, render pitrRenderInputs) appsv1.Deployment {
	d := siteDeploy(fg, site, render)
	d.Generation = 1
	d.Status = appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1, ReadyReplicas: 1}
	return d
}

// The detail of a disabled archiver outside a pending rollout names the
// cause the group's spec and render show; only a profile PITR cannot
// archive to names profileName.
func TestPITRArchiveDisabledDetail(t *testing.T) {
	encrypted := func(fg *v1beta1.MysqlFailoverGroup) {
		fg.Spec.Backup.Profiles[0].Encryption = &v1beta1.BackupEncryptionSpec{PassphraseSecretKeyRef: v1beta1.PassphraseSecretKeyRef{Name: "pass"}}
	}
	cases := []struct {
		name   string
		mutate func(fg *v1beta1.MysqlFailoverGroup)
		want   string
	}{
		{"profile renders an archiver", func(*v1beta1.MysqlFailoverGroup) {}, pitrArchiveDisabledPodText},
		{"profileName names no profile", func(fg *v1beta1.MysqlFailoverGroup) { fg.Spec.Backup.PITR.ProfileName = "does-not-exist" }, pitrArchiveDisabledProfileText},
		{"profileName empty", func(fg *v1beta1.MysqlFailoverGroup) { fg.Spec.Backup.PITR.ProfileName = "" }, pitrArchiveDisabledProfileText},
		{"encrypted profile without a key snapshot yet", encrypted, pitrArchiveDisabledRenderText},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fg := pitrArchiveFG(nil)
			fg.UID = "uid-detail"
			tc.mutate(fg)
			desired, _ := resolvePITRRender(fg, nil)
			if got := pitrArchiveDisabledDetail(fg, desired); got != tc.want {
				t.Fatalf("detail = %q, want %q", got, tc.want)
			}
			if strings.Contains(tc.want, "profileName") != (tc.want == pitrArchiveDisabledProfileText) {
				t.Fatalf("only the profile text may name profileName: %q", tc.want)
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
	rolled := func(site string) appsv1.Deployment { return rollOrderDeployment(fg, site, desired) }
	cases := []struct {
		name    string
		deploys func() []appsv1.Deployment
		want    []string
	}{
		{"every site rolled", func() []appsv1.Deployment {
			return []appsv1.Deployment{rolled("iad"), rolled("pdx"), rolled("reader")}
		}, nil},
		{"a site still on the disabled render", func() []appsv1.Deployment {
			return []appsv1.Deployment{rollOrderDeployment(fg, "iad", pitrRenderDisabled()), rolled("pdx"), rolled("reader")}
		}, []string{"iad"}},
		{"a written Deployment whose controller has not observed it", func() []appsv1.Deployment {
			d := rolled("pdx")
			d.Generation = 2
			return []appsv1.Deployment{rolled("iad"), d, rolled("reader")}
		}, []string{"pdx"}},
		{"a pod of the older template still counted", func() []appsv1.Deployment {
			d := rolled("reader")
			d.Status.Replicas, d.Status.UpdatedReplicas = 2, 1
			return []appsv1.Deployment{rolled("iad"), rolled("pdx"), d}
		}, []string{"reader"}},
		{"an undecodable annotation is left to the drift check", func() []appsv1.Deployment {
			d := rolled("iad")
			d.Annotations[v1beta1.PITRRenderAnnotation] = "{not json"
			return []appsv1.Deployment{d, rolled("pdx"), rolled("reader")}
		}, nil},
		{"a removed site is not polled", func() []appsv1.Deployment {
			return []appsv1.Deployment{rolled("iad"), rolled("pdx"), rolled("reader"), rollOrderDeployment(fg, "dfw", pitrRenderDisabled())}
		}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := pitrUnrolledSites(fg, tc.deploys(), desired); !slices.Equal(got, tc.want) {
				t.Fatalf("unrolled = %v, want %v", got, tc.want)
			}
		})
	}
}

// The ArchiverDisabled Warning of a sidecar that is not awaiting a roll
// carries the cause-specific detail.
func TestPITRArchiveDisabledWarningNamesCause(t *testing.T) {
	fg := pitrArchiveFG(nil)
	fg.UID = "uid-warning"
	nn := FailoverGroupNamespacedName(fg)
	_, c, rec, p := pitrArchiveRunner(t, fg, pitrRolloutServers(t))
	t0 := time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		at := t0.Add(time.Duration(i) * 30 * time.Second)
		p.now = func() time.Time { return at }
		p.round(context.Background())
	}
	cond, _ := pitrCondition(t, c, nn)
	if cond == nil || cond.Reason != v1beta1.ReasonArchiverDisabled || cond.Message != "pdx: "+pitrArchiveDisabledPodText {
		t.Fatalf("condition = %+v, want ArchiverDisabled with the pod detail", cond)
	}
	events := drainEventsPITR(rec)
	if w, _ := countPITREvents(events); w != 1 || !strings.Contains(events[0], pitrArchiveDisabledPodText) || strings.Contains(events[0], "profileName") {
		t.Fatalf("events = %v, want one Warning with the pod detail", events)
	}
}
