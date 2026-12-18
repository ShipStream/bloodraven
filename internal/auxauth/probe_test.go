package auxauth

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	authv1 "k8s.io/api/authentication/v1"
	authzv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// probeAPI is a fake API for the capability probe: the SSAR's answer and
// the canary review's.
type probeAPI struct {
	allowed   bool
	ssarErr   error
	reviewErr error
	status    authv1.TokenReviewStatus
	// reviewDelay: the review answers after this long.
	reviewDelay time.Duration
}

func (a *probeAPI) clientset() *k8sfake.Clientset {
	cs := k8sfake.NewSimpleClientset()
	cs.PrependReactor("create", "selfsubjectaccessreviews", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if a.ssarErr != nil {
			return true, nil, a.ssarErr
		}
		r := act.(k8stesting.CreateAction).GetObject().(*authzv1.SelfSubjectAccessReview).DeepCopy()
		ra := r.Spec.ResourceAttributes
		ok := ra != nil && ra.Group == "authentication.k8s.io" && ra.Resource == "tokenreviews" && ra.Verb == "create"
		r.Status.Allowed = a.allowed && ok
		if !r.Status.Allowed {
			r.Status.Reason = "RBAC: no rule"
		}
		return true, r, nil
	})
	cs.PrependReactor("create", "tokenreviews", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if a.reviewErr != nil {
			return true, nil, a.reviewErr
		}
		time.Sleep(a.reviewDelay)
		r := act.(k8stesting.CreateAction).GetObject().(*authv1.TokenReview).DeepCopy()
		r.Status = a.status
		return true, r, nil
	})
	return cs
}

func healthyCanary() authv1.TokenReviewStatus {
	return authv1.TokenReviewStatus{Authenticated: true, Audiences: []string{sidecar.AuxAudience},
		User: authv1.UserInfo{Username: "system:serviceaccount:bloodraven-system:bloodraven",
			Extra: map[string]authv1.ExtraValue{extraPodName: {"bloodraven-7f9"}, extraPodUID: {"op-uid"}}}}
}

// [D1-a1] Each failure sets bloodraven_aux_auth_ready to 0 and logs the
// check and reason; the next passing round sets it to 1 and logs the
// recovery.
func TestProbe_FailuresAndRecovery(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	// The canary's own claims carry no pod, so a review without extras
	// has no identity.
	if err := os.WriteFile(tokenFile, []byte(mintToken(tokenSpec{ns: "bloodraven-system", sa: "bloodraven"})+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		mutate func(*probeAPI)
		file   string
		check  string
		reason string
	}{
		{name: "access review denied", mutate: func(a *probeAPI) { a.allowed = false }, check: "permission", reason: "not allowed"},
		{name: "access review fails", mutate: func(a *probeAPI) { a.ssarErr = errors.New("connection refused") }, check: "permission", reason: "connection refused"},
		{name: "canary not authenticated", mutate: func(a *probeAPI) {
			a.status = authv1.TokenReviewStatus{Authenticated: false, Error: "token audiences not supported"}
		}, check: "canary", reason: "not authenticated"},
		{name: "wrong audience", mutate: func(a *probeAPI) { a.status.Audiences = []string{"https://kubernetes.default.svc"} }, check: "canary", reason: "audience"},
		{name: "no pod identity", mutate: func(a *probeAPI) { a.status.User.Extra = nil }, check: "canary", reason: "no pod identity"},
		{name: "API timeout", mutate: func(a *probeAPI) { a.reviewErr = context.DeadlineExceeded }, check: "canary", reason: "token review failed"},
		{name: "no token file", file: filepath.Join(dir, "missing"), check: "canary", reason: "read the probe token"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			api := &probeAPI{allowed: true, status: healthyCanary()}
			cs := api.clientset()
			logs := &bytes.Buffer{}
			file := tokenFile
			if tc.file != "" {
				file = tc.file
			}
			p := &Probe{SSAR: cs.AuthorizationV1().SelfSubjectAccessReviews(), Reviews: cs.AuthenticationV1().TokenReviews(),
				TokenFile: tokenFile, Logger: slog.New(slog.NewTextHandler(logs, nil))}
			if check, _ := p.Round(context.Background()); check != "" {
				t.Fatalf("healthy round failed the %s check", check)
			}
			if testutil.ToFloat64(metrics.AuxAuthReady.WithLabelValues()) != 1 {
				t.Fatal("ready is not 1 after a passing round")
			}
			if tc.mutate != nil {
				tc.mutate(api)
			}
			p.TokenFile = file
			check, reason := p.Round(context.Background())
			if check != tc.check || !strings.Contains(reason, tc.reason) {
				t.Fatalf("round failed %q: %q, want %q containing %q", check, reason, tc.check, tc.reason)
			}
			if testutil.ToFloat64(metrics.AuxAuthReady.WithLabelValues()) != 0 {
				t.Fatal("ready is not 0 after a failing round")
			}
			if !strings.Contains(logs.String(), `level=ERROR msg="aux authentication unavailable" check=`+tc.check) {
				t.Fatalf("no ERROR line for the failure:\n%s", logs.String())
			}
			// Recovery.
			*api = probeAPI{allowed: true, status: healthyCanary()}
			p.TokenFile = tokenFile
			if check, _ := p.Round(context.Background()); check != "" {
				t.Fatalf("recovered round failed the %s check", check)
			}
			if testutil.ToFloat64(metrics.AuxAuthReady.WithLabelValues()) != 1 {
				t.Fatal("ready is not 1 after recovery")
			}
			if n := strings.Count(logs.String(), `msg="aux authentication available"`); n != 2 {
				t.Fatalf("%d INFO lines, want one at the first pass and one at recovery:\n%s", n, logs.String())
			}
		})
	}
}

// The Warning Event goes on every managed group, at most once an hour per
// group while the failure lasts, and again after a recovery.
func TestProbe_EventsOnEveryGroupHourly(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)
	groups := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "lion"}},
		&v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Namespace: "b", Name: "tiger"}},
	).Build()
	api := &probeAPI{allowed: false}
	cs := api.clientset()
	rec := record.NewFakeRecorder(100)
	clk := &fakeClock{t: testNow}
	p := &Probe{SSAR: cs.AuthorizationV1().SelfSubjectAccessReviews(), Reviews: cs.AuthenticationV1().TokenReviews(),
		Groups: groups, Recorder: rec, Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), Now: clk.Now}
	p.Round(context.Background())
	p.Round(context.Background())
	if n := len(rec.Events); n != 2 {
		t.Fatalf("%d events after two failing rounds, want one per group", n)
	}
	ev := <-rec.Events
	if !strings.Contains(ev, "Warning "+v1beta1.EventAuxAuthenticationUnavailable) || !strings.Contains(ev, "permission check") {
		t.Fatalf("event %q", ev)
	}
	<-rec.Events
	clk.Advance(time.Hour)
	p.Round(context.Background())
	if n := len(rec.Events); n != 2 {
		t.Fatalf("%d events an hour later, want one per group", n)
	}
}

// A busy reserved lane leaves the round inconclusive: the state stands.
func TestProbe_BusyLaneIsInconclusive(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	_ = os.WriteFile(tokenFile, []byte(mintToken(tokenSpec{ns: "x", sa: "y"})), 0o600)
	api := &probeAPI{allowed: true, status: healthyCanary()}
	cs := api.clientset()
	v := NewVerifier(Config{Now: func() time.Time { return testNow }})
	for v.TakeReserved() {
	}
	metrics.AuxAuthReady.WithLabelValues().Set(1)
	p := &Probe{SSAR: cs.AuthorizationV1().SelfSubjectAccessReviews(), Reviews: cs.AuthenticationV1().TokenReviews(),
		TokenFile: tokenFile, Verifier: v, Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}
	if check, reason := p.Round(context.Background()); check != "" || reason == "" {
		t.Fatalf("round %q %q, want inconclusive", check, reason)
	}
	if testutil.ToFloat64(metrics.AuxAuthReady.WithLabelValues()) != 1 {
		t.Fatal("an inconclusive round changed the gauge")
	}
}

// gpt-auth F1, opus-verify F2: a TokenReview API that answers
// successfully, but after the deadline a sidecar report's review has, would
// fail every fresh review of a sidecar's token. One such canary is a blip
// (a busy API server): it sets the slow gauge and logs a WARN, and nothing
// else. A second in a row reports authentication unavailable (check slow):
// ready 0, the ERROR and the Warning Events. The permission check keeps
// its own bound.
func TestProbe_SlowCanaryNeedsTwoRounds(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(mintToken(tokenSpec{ns: "bloodraven-system", sa: "bloodraven"})), 0o600); err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	_ = v1beta1.AddToScheme(scheme)
	groups := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "lion"}}).Build()
	rec := record.NewFakeRecorder(100)
	api := &probeAPI{allowed: true, status: healthyCanary()}
	cs := api.clientset()
	v := NewVerifier(Config{Timeout: 100 * time.Millisecond})
	logs := &bytes.Buffer{}
	p := &Probe{SSAR: cs.AuthorizationV1().SelfSubjectAccessReviews(), Reviews: cs.AuthenticationV1().TokenReviews(),
		TokenFile: tokenFile, Verifier: v, Groups: groups, Recorder: rec, Logger: slog.New(slog.NewTextHandler(logs, nil))}
	ready := func() float64 { return testutil.ToFloat64(metrics.AuxAuthReady.WithLabelValues()) }
	slow := func() float64 { return testutil.ToFloat64(metrics.AuxAuthCanarySlow.WithLabelValues()) }
	if check, reason := p.Round(context.Background()); check != "" {
		t.Fatalf("healthy round failed the %s check: %s", check, reason)
	}
	api.reviewDelay = 250 * time.Millisecond // well inside probeCallTimeout

	// One slow round: a blip.
	check, reason := p.Round(context.Background())
	if check != checkSlow || !strings.Contains(reason, "more than the 100ms") {
		t.Fatalf("slow canary: round %q: %q, want the slow check over the review deadline", check, reason)
	}
	if ready() != 1 || slow() != 1 {
		t.Fatalf("after one slow round: ready %v, slow %v; want 1 and 1", ready(), slow())
	}
	if strings.Contains(logs.String(), "level=ERROR") || len(rec.Events) != 0 {
		t.Fatalf("one slow canary raised an ERROR or an Event:\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), `level=WARN msg="aux authentication canary slow"`) {
		t.Fatalf("no WARN for the slow canary:\n%s", logs.String())
	}
	// A fast round between two slow ones resets the count.
	api.reviewDelay = 0
	p.Round(context.Background())
	if slow() != 0 {
		t.Fatal("the slow gauge stayed 1 after a fast canary")
	}
	api.reviewDelay = 250 * time.Millisecond
	p.Round(context.Background())
	if ready() != 1 || len(rec.Events) != 0 {
		t.Fatal("two slow canaries that were not consecutive reported authentication unavailable")
	}

	// The second consecutive slow round reports it.
	p.Round(context.Background())
	if ready() != 0 || slow() != 1 {
		t.Fatalf("after two slow rounds: ready %v, slow %v; want 0 and 1", ready(), slow())
	}
	if !strings.Contains(logs.String(), `level=ERROR msg="aux authentication unavailable" check=slow`) {
		t.Fatalf("no ERROR with check=slow:\n%s", logs.String())
	}
	if len(rec.Events) != 1 {
		t.Fatalf("%d events, want one for the group", len(rec.Events))
	}
	// It stays unavailable while slow, and recovers on a fast canary.
	p.Round(context.Background())
	if ready() != 0 {
		t.Fatal("ready is not 0 while the canary stays slow")
	}
	api.reviewDelay = 0
	if check, reason := p.Round(context.Background()); check != "" {
		t.Fatalf("recovered round failed the %s check: %s", check, reason)
	}
	if ready() != 1 || slow() != 0 {
		t.Fatalf("after recovery: ready %v, slow %v; want 1 and 0", ready(), slow())
	}
}

// A hard failure still reports at once, slow streak or not.
func TestProbe_HardFailureReportsAtOnce(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(mintToken(tokenSpec{ns: "bloodraven-system", sa: "bloodraven"})), 0o600); err != nil {
		t.Fatal(err)
	}
	api := &probeAPI{allowed: true, status: healthyCanary()}
	cs := api.clientset()
	p := &Probe{SSAR: cs.AuthorizationV1().SelfSubjectAccessReviews(), Reviews: cs.AuthenticationV1().TokenReviews(),
		TokenFile: tokenFile, Verifier: NewVerifier(Config{Timeout: 100 * time.Millisecond}), Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}
	p.Round(context.Background())
	api.reviewDelay = 250 * time.Millisecond
	p.Round(context.Background())
	api.reviewDelay = 0
	api.allowed = false
	if check, _ := p.Round(context.Background()); check != checkPermission {
		t.Fatalf("round failed %q, want the permission check", check)
	}
	if testutil.ToFloat64(metrics.AuxAuthReady.WithLabelValues()) != 0 {
		t.Fatal("a denied permission did not report at once")
	}
}
