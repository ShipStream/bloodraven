package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	authv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// astReviewer answers SelfSubjectAccessReviews: a permission listed in
// denied is not allowed, a namespace listed in failing returns an error,
// everything else is allowed.
type astReviewer struct {
	mu      sync.Mutex
	denied  map[string]bool // "<ns>|<group>|<resource>|<verb>"
	failing map[string]bool // namespace
	calls   int
}

func astPermission(ns, group, resource, verb string) string {
	return ns + "|" + group + "|" + resource + "|" + verb
}

func (r *astReviewer) Create(_ context.Context, review *authv1.SelfSubjectAccessReview, _ metav1.CreateOptions) (*authv1.SelfSubjectAccessReview, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	a := review.Spec.ResourceAttributes
	if a == nil {
		return nil, errors.New("no resource attributes")
	}
	if r.failing[a.Namespace] {
		return nil, errors.New("the API server is unavailable")
	}
	out := review.DeepCopy()
	out.Status.Allowed = !r.denied[astPermission(a.Namespace, a.Group, a.Resource, a.Verb)]
	return out, nil
}

func astProbeGroup(ns, name string) *v1beta1.MysqlFailoverGroup {
	fg := newTestFG()
	fg.Namespace, fg.Name, fg.UID = ns, name, types.UID("uid-"+ns+"-"+name)
	return fg
}

// astProbe returns a probe over groups g1, g2 in nsA and g3 in nsB, its
// client, reviewer and recorder, and a settable clock.
func astProbe(t *testing.T, nsA, nsB string) (*AttemptStoreProbe, client.Client, *astReviewer, *record.FakeRecorder, *time.Time) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(testScheme()).
		WithObjects(astProbeGroup(nsA, "g1"), astProbeGroup(nsA, "g2"), astProbeGroup(nsB, "g3")).Build()
	reviewer := &astReviewer{denied: map[string]bool{}, failing: map[string]bool{}}
	recorder := record.NewFakeRecorder(100)
	p := NewAttemptStoreProbe(c, reviewer, recorder, slog.New(slog.NewTextHandler(io.Discard, nil)))
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	p.now = func() time.Time { return now }
	t.Cleanup(func() {
		for _, ns := range []string{nsA, nsB} {
			for _, kind := range attemptStoreKinds {
				metrics.FailoverAttemptStoreReady.DeleteLabelValues(ns, string(kind))
			}
			metrics.FailoverAttemptRestoreReady.DeleteLabelValues(ns)
		}
	})
	return p, c, reviewer, recorder, &now
}

func astReady(ns string, kind AttemptStoreKind) float64 {
	return testutil.ToFloat64(metrics.FailoverAttemptStoreReady.WithLabelValues(ns, string(kind)))
}

// astSeries counts the gauge's series for namespace ns without creating
// any.
func astSeries(t *testing.T, ns string) int {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(metrics.FailoverAttemptStoreReady); err != nil {
		t.Fatalf("register: %v", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	n := 0
	for _, mf := range families {
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "namespace" && l.GetValue() == ns {
					n++
				}
			}
		}
	}
	return n
}

// astEvents drains the recorder.
func astEvents(r *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-r.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func astWantProbeEvents(t *testing.T, events []string, n int, contains ...string) {
	t.Helper()
	if len(events) != n {
		t.Fatalf("events = %d %q, want %d", len(events), events, n)
	}
	for _, e := range events {
		if !strings.HasPrefix(e, "Warning "+v1beta1.EventFailoverAttemptStoreUnavailable+" ") {
			t.Errorf("event %q is not a Warning %s", e, v1beta1.EventFailoverAttemptStoreUnavailable)
		}
		for _, s := range contains {
			if !strings.Contains(e, s) {
				t.Errorf("event %q does not say %q", e, s)
			}
		}
	}
}

func TestAttemptProbeAllAllowed(t *testing.T) {
	nsA, nsB := "ast-probe-allowed-a", "ast-probe-allowed-b"
	p, _, reviewer, recorder, _ := astProbe(t, nsA, nsB)
	p.ProbeOnce(context.Background())
	for _, ns := range []string{nsA, nsB} {
		for _, kind := range attemptStoreKinds {
			if got := astReady(ns, kind); got != 1 {
				t.Errorf("ready{%s,%s} = %v, want 1", ns, kind, got)
			}
		}
	}
	// Two namespaces: each store's permissions and the restore's.
	if reviewer.calls != 2*(len(attemptStoreVerbs[AttemptStoreAnnotation])+len(attemptStoreVerbs[AttemptStoreConfigMap])+len(attemptRestoreVerbs)) {
		t.Errorf("access reviews = %d", reviewer.calls)
	}
	for _, ns := range []string{nsA, nsB} {
		if got := astRestoreReady(ns); got != 1 {
			t.Errorf("restore ready{%s} = %v, want 1", ns, got)
		}
	}
	astWantProbeEvents(t, astEvents(recorder), 0)
}

func TestAttemptProbeDeniedConfigMapUpdate(t *testing.T) {
	nsA, nsB := "ast-probe-denied-a", "ast-probe-denied-b"
	p, _, reviewer, recorder, now := astProbe(t, nsA, nsB)
	reviewer.denied[astPermission(nsA, "", "configmaps", "update")] = true
	ctx := context.Background()

	p.ProbeOnce(ctx)
	if got := astReady(nsA, AttemptStoreConfigMap); got != 0 {
		t.Errorf("configMap ready in %s = %v, want 0", nsA, got)
	}
	if got := astReady(nsA, AttemptStoreAnnotation); got != 1 {
		t.Errorf("annotation ready in %s = %v, want 1", nsA, got)
	}
	for _, kind := range attemptStoreKinds {
		if got := astReady(nsB, kind); got != 1 {
			t.Errorf("ready{%s,%s} = %v, want 1", nsB, kind, got)
		}
	}
	// One Event per group of the namespace (g1, g2), none for g3.
	astWantProbeEvents(t, astEvents(recorder), 2, "annotation: available", "update configmaps", "the other store still records attempts")

	// Within the hour: no new Event, the gauge stays.
	*now = now.Add(attemptStoreEventInterval - time.Minute)
	p.ProbeOnce(ctx)
	astWantProbeEvents(t, astEvents(recorder), 0)
	if got := astReady(nsA, AttemptStoreConfigMap); got != 0 {
		t.Errorf("configMap ready in %s = %v, want 0", nsA, got)
	}

	// Past the interval: the Event again.
	*now = now.Add(2 * time.Minute)
	p.ProbeOnce(ctx)
	astWantProbeEvents(t, astEvents(recorder), 2)

	// Granted again: the gauge recovers and no Event is sent.
	delete(reviewer.denied, astPermission(nsA, "", "configmaps", "update"))
	*now = now.Add(2 * attemptStoreEventInterval)
	p.ProbeOnce(ctx)
	if got := astReady(nsA, AttemptStoreConfigMap); got != 1 {
		t.Errorf("configMap ready in %s after the grant = %v, want 1", nsA, got)
	}
	astWantProbeEvents(t, astEvents(recorder), 0)
}

func TestAttemptProbeBothDenied(t *testing.T) {
	nsA, nsB := "ast-probe-both-a", "ast-probe-both-b"
	p, _, reviewer, recorder, _ := astProbe(t, nsA, nsB)
	reviewer.denied[astPermission(nsB, v1beta1.GroupVersion.Group, "mysqlfailovergroups", "patch")] = true
	reviewer.denied[astPermission(nsB, "", "configmaps", "create")] = true
	p.ProbeOnce(context.Background())
	for _, kind := range attemptStoreKinds {
		if got := astReady(nsB, kind); got != 0 {
			t.Errorf("ready{%s,%s} = %v, want 0", nsB, kind, got)
		}
		if got := astReady(nsA, kind); got != 1 {
			t.Errorf("ready{%s,%s} = %v, want 1", nsA, kind, got)
		}
	}
	astWantProbeEvents(t, astEvents(recorder), 1, "patch mysqlfailovergroups", "create configmaps", "no emergency failover can run")
}

func TestAttemptProbeReviewerErrorIsUnavailable(t *testing.T) {
	nsA, nsB := "ast-probe-error-a", "ast-probe-error-b"
	p, _, reviewer, recorder, _ := astProbe(t, nsA, nsB)
	reviewer.failing[nsA] = true
	p.ProbeOnce(context.Background())
	for _, kind := range attemptStoreKinds {
		if got := astReady(nsA, kind); got != 0 {
			t.Errorf("ready{%s,%s} = %v, want 0", nsA, kind, got)
		}
		if got := astReady(nsB, kind); got != 1 {
			t.Errorf("ready{%s,%s} = %v, want 1", nsB, kind, got)
		}
	}
	astWantProbeEvents(t, astEvents(recorder), 2, "the access review failed")
}

func TestAttemptProbeForgetsGoneNamespaces(t *testing.T) {
	nsA, nsB := "ast-probe-gone-a", "ast-probe-gone-b"
	p, c, reviewer, recorder, now := astProbe(t, nsA, nsB)
	reviewer.denied[astPermission(nsB, "", "configmaps", "delete")] = true
	ctx := context.Background()

	p.ProbeOnce(ctx)
	if got := astSeries(t, nsB); got != 2 {
		t.Fatalf("series of %s = %d, want 2", nsB, got)
	}
	astWantProbeEvents(t, astEvents(recorder), 1)

	if err := c.Delete(ctx, astProbeGroup(nsB, "g3")); err != nil {
		t.Fatalf("delete g3: %v", err)
	}
	p.ProbeOnce(ctx)
	if got := astSeries(t, nsB); got != 0 {
		t.Fatalf("series of %s after its groups went = %d, want 0", nsB, got)
	}
	if got := astSeries(t, nsA); got != 2 {
		t.Fatalf("series of %s = %d, want 2", nsA, got)
	}

	// The rate limit of the gone group is forgotten too: a group created
	// again under its name is told at once.
	if err := c.Create(ctx, astProbeGroup(nsB, "g3")); err != nil {
		t.Fatalf("create g3 again: %v", err)
	}
	*now = now.Add(time.Minute)
	p.ProbeOnce(ctx)
	astWantProbeEvents(t, astEvents(recorder), 1)
	if got := astReady(nsB, AttemptStoreConfigMap); got != 0 {
		t.Errorf("configMap ready in %s = %v, want 0", nsB, got)
	}
}

func astRestoreReady(ns string) float64 {
	return testutil.ToFloat64(metrics.FailoverAttemptRestoreReady.WithLabelValues(ns))
}

// integration F8: each read denial on its own. Without get on the group
// neither store can be written (the ConfigMap store reads the group
// first) nor restored; without get on ConfigMaps the annotation store is
// still written, but a restarted operator cannot restore and holds.
func TestAttemptProbeReadDenials(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		group, resource       string
		annotation, configMap float64
		restore               float64
		says                  []string
	}{
		{"group get", v1beta1.GroupVersion.Group, "mysqlfailovergroups", 0, 0, 0,
			[]string{"get mysqlfailovergroups", "no emergency failover can run", "a restarted operator or a new leader cannot read the markers"}},
		{"configmaps get", "", "configmaps", 1, 0, 0,
			[]string{"annotation: available", "the other store still records attempts", "a restarted operator or a new leader cannot read the markers"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nsA, nsB := "ast-probe-read-a-"+strings.ReplaceAll(tc.name, " ", "-"), "ast-probe-read-b-"+strings.ReplaceAll(tc.name, " ", "-")
			p, _, reviewer, recorder, _ := astProbe(t, nsA, nsB)
			reviewer.denied[astPermission(nsB, tc.group, tc.resource, "get")] = true
			p.ProbeOnce(context.Background())
			if got := astReady(nsB, AttemptStoreAnnotation); got != tc.annotation {
				t.Errorf("annotation ready = %v, want %v", got, tc.annotation)
			}
			if got := astReady(nsB, AttemptStoreConfigMap); got != tc.configMap {
				t.Errorf("configMap ready = %v, want %v", got, tc.configMap)
			}
			if got := astRestoreReady(nsB); got != tc.restore {
				t.Errorf("restore ready = %v, want %v", got, tc.restore)
			}
			if got := astRestoreReady(nsA); got != 1 {
				t.Errorf("restore ready of the other namespace = %v, want 1", got)
			}
			astWantProbeEvents(t, astEvents(recorder), 1, tc.says...)
		})
	}
}
