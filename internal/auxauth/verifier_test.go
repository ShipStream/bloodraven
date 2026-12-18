package auxauth

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/auxreason"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

const (
	testNS    = "shop"
	testGroup = "lion"
	// testGroupUID is the incarnation of testGroup the requests are
	// answered for, which its pods carry in v1beta1.FailoverGroupUIDLabel.
	testGroupUID types.UID = "mfg-1"
)

var testNow = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

// fakeClock is a settable clock.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

var tokenSeq atomic.Int64

// claimsFor are the claims of a pod-bound projected token.
type tokenSpec struct {
	ns, sa, pod, uid string
	aud              []string
	exp              time.Time
	iss              string
}

// mintToken builds an unsigned three-segment JWT with the claims of spec
// (the fake TokenReview decides whether it is valid).
func mintToken(s tokenSpec) string {
	if s.aud == nil {
		s.aud = []string{sidecar.AuxAudience}
	}
	if s.exp.IsZero() {
		s.exp = testNow.Add(time.Hour)
	}
	if s.iss == "" {
		s.iss = "https://kubernetes.default.svc"
	}
	payload := map[string]any{
		"iss": s.iss, "aud": s.aud, "exp": s.exp.Unix(), "jti": tokenSeq.Add(1),
		"kubernetes.io": map[string]any{
			"namespace":      s.ns,
			"pod":            map[string]string{"name": s.pod, "uid": s.uid},
			"serviceaccount": map[string]string{"name": s.sa},
		},
	}
	b, _ := json.Marshal(payload)
	enc := base64.RawURLEncoding
	return enc.EncodeToString([]byte(`{"alg":"RS256"}`)) + "." + enc.EncodeToString(b) + ".c2ln"
}

// reviewer is a fake TokenReview API: the tokens it knows, how it answers
// them, and the calls it got.
type reviewer struct {
	mu     sync.Mutex
	valid  map[string]tokenSpec
	extras bool
	err    error
	block  chan struct{}
	calls  atomic.Int32
	delay  time.Duration
	// statusErr: every review answers authenticated=false with this
	// status.error (an authenticator error).
	statusErr string
}

func newReviewer() *reviewer { return &reviewer{valid: map[string]tokenSpec{}, extras: true} }

func (r *reviewer) add(s tokenSpec) string {
	if s.aud == nil {
		s.aud = []string{sidecar.AuxAudience}
	}
	t := mintToken(s)
	r.mu.Lock()
	r.valid[t] = s
	r.mu.Unlock()
	return t
}

func (r *reviewer) revoke(t string) {
	r.mu.Lock()
	delete(r.valid, t)
	r.mu.Unlock()
}

func (r *reviewer) clientset() *k8sfake.Clientset {
	cs := k8sfake.NewSimpleClientset()
	cs.PrependReactor("create", "tokenreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		r.calls.Add(1)
		if r.block != nil {
			<-r.block
		}
		if r.delay > 0 {
			time.Sleep(r.delay)
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.err != nil {
			return true, nil, r.err
		}
		tr := a.(k8stesting.CreateAction).GetObject().(*authv1.TokenReview).DeepCopy()
		if r.statusErr != "" {
			tr.Status = authv1.TokenReviewStatus{Authenticated: false, Error: r.statusErr}
			return true, tr, nil
		}
		s, ok := r.valid[tr.Spec.Token]
		if !ok {
			// No authenticator recognised the token: no error text.
			tr.Status = authv1.TokenReviewStatus{Authenticated: false}
			return true, tr, nil
		}
		tr.Status = authv1.TokenReviewStatus{Authenticated: true, Audiences: s.aud,
			User: authv1.UserInfo{Username: "system:serviceaccount:" + s.ns + ":" + s.sa}}
		if r.extras {
			tr.Status.User.Extra = map[string]authv1.ExtraValue{extraPodName: {s.pod}, extraPodUID: {s.uid}}
		}
		return true, tr, nil
	})
	return cs
}

// groupPod is a pod of the group as the operator renders it.
func groupPod(name, uid, site, ip string) *corev1.Pod {
	ctrl := true
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNS, UID: types.UID(uid),
			Labels: map[string]string{v1beta1.FailoverGroupLabel: testGroup, v1beta1.SiteLabel: site, "app.kubernetes.io/name": SitePodAppName,
				v1beta1.FailoverGroupUIDLabel: string(testGroupUID)},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet",
				Name: SiteDeploymentName(testGroup, site) + "-6d4f", UID: "rs", Controller: &ctrl}}},
		Spec: corev1.PodSpec{
			ServiceAccountName: "",
			Containers: []corev1.Container{{Name: "mysql"}, {Name: SidecarContainerName,
				VolumeMounts: []corev1.VolumeMount{{Name: sidecar.AuxTokenVolumeName, MountPath: sidecar.AuxTokenMountPath, ReadOnly: true}}}},
			Volumes: []corev1.Volume{{Name: sidecar.AuxTokenVolumeName, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Audience: sidecar.AuxAudience, Path: "token"}}}}}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip, PodIPs: []corev1.PodIP{{IP: ip}}},
	}
	return p
}

type rig struct {
	t      *testing.T
	rev    *reviewer
	pods   client.Client
	clk    *fakeClock
	v      *Verifier
	logs   *bytes.Buffer
	tokens map[string]string
}

// newRig is a group of two sites, a pod each, and their sidecars' tokens.
func newRig(t *testing.T, objs ...client.Object) *rig {
	t.Helper()
	r := &rig{t: t, rev: newReviewer(), clk: &fakeClock{t: testNow}, logs: &bytes.Buffer{}, tokens: map[string]string{}}
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	if len(objs) == 0 {
		objs = []client.Object{groupPod("mysql-lion-dc1-a", "uid-1", "dc1", "10.244.1.5"), groupPod("mysql-lion-dc2-a", "uid-2", "dc2", "10.244.2.5")}
	}
	r.pods = fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	for _, o := range objs {
		p := o.(*corev1.Pod)
		r.tokens[p.Name] = r.rev.add(tokenSpec{ns: p.Namespace, sa: "default", pod: p.Name, uid: string(p.UID)})
	}
	r.v = NewVerifier(Config{Reviews: r.rev.clientset().AuthenticationV1().TokenReviews(), Pods: r.pods,
		Logger: slog.New(slog.NewTextHandler(r.logs, nil)), Now: r.clk.Now, Timeout: 200 * time.Millisecond})
	return r
}

func report(site, pod string) *sidecar.SidecarReport {
	return &sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}}
}

func (r *rig) verify(rep *sidecar.SidecarReport, token, remote string) Result {
	auth := ""
	if token != "" {
		auth = "Bearer " + token
	}
	return r.v.Verify(context.Background(), Request{Namespace: testNS, Group: testGroup, GroupUID: testGroupUID, Report: rep,
		Authorization: auth, Remote: remote, Arrival: r.clk.Now()})
}

func wantResult(t *testing.T, got Result, accepted bool, reason string) {
	t.Helper()
	if got.Accepted != accepted || got.Reason != reason {
		t.Fatalf("accepted=%v reason=%q, want accepted=%v reason=%q", got.Accepted, got.Reason, accepted, reason)
	}
}

func TestPrecheck(t *testing.T) {
	cases := []struct {
		name   string
		token  string
		reason string
	}{
		{name: "a projected aux token", token: mintToken(tokenSpec{ns: testNS, pod: "p", uid: "u", sa: "default"})},
		{name: "two segments", token: "a.b", reason: sidecar.RejectMalformed},
		{name: "four segments", token: "a.b.c.d", reason: sidecar.RejectMalformed},
		{name: "undecodable payload", token: "eyJ9.!!!.c2ln", reason: sidecar.RejectMalformed},
		{name: "expired", token: mintToken(tokenSpec{exp: testNow.Add(-time.Second)}), reason: sidecar.RejectMalformed},
		{name: "no issuer", token: func() string {
			enc := base64.RawURLEncoding
			b, _ := json.Marshal(map[string]any{"aud": []string{sidecar.AuxAudience}, "exp": testNow.Add(time.Hour).Unix()})
			return "eyJ9." + enc.EncodeToString(b) + ".c2ln"
		}(), reason: sidecar.RejectMalformed},
		{name: "another audience", token: mintToken(tokenSpec{aud: []string{"https://kubernetes.default.svc"}}), reason: sidecar.RejectWrongAudience},
		{name: "audience as a string", token: func() string {
			enc := base64.RawURLEncoding
			b, _ := json.Marshal(map[string]any{"iss": "k8s", "aud": sidecar.AuxAudience, "exp": testNow.Add(time.Hour).Unix()})
			return "eyJ9." + enc.EncodeToString(b) + ".c2ln"
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, got := precheck(tc.token, testNow); got != tc.reason {
				t.Fatalf("precheck = %q, want %q", got, tc.reason)
			}
		})
	}
}

// A request the precheck rejects, or one without a report or a token,
// costs no TokenReview.
func TestVerify_NoReviewBeforeThePrecheck(t *testing.T) {
	r := newRig(t)
	wantResult(t, r.verify(nil, r.tokens["mysql-lion-dc1-a"], "10.244.1.5"), false, sidecar.RejectNoReport)
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), "", "10.244.1.5"), false, sidecar.RejectNoToken)
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), "not-a-jwt", "10.244.1.5"), false, sidecar.RejectMalformed)
	res := r.v.Verify(context.Background(), Request{Namespace: testNS, Group: testGroup, GroupUID: testGroupUID, Report: report("dc1", "mysql-lion-dc1-a"),
		Authorization: "Basic " + r.tokens["mysql-lion-dc1-a"], Arrival: r.clk.Now()})
	wantResult(t, res, false, sidecar.RejectMalformed)
	res = r.v.Verify(context.Background(), Request{Namespace: testNS, Group: testGroup, GroupUID: testGroupUID, Report: report("dc1", "mysql-lion-dc1-a"),
		Authorization: "Bearer " + strings.Repeat("a", sidecar.MaxAuxTokenBytes+1), Arrival: r.clk.Now()})
	wantResult(t, res, false, sidecar.RejectMalformed)
	if n := r.rev.calls.Load(); n != 0 {
		t.Fatalf("%d TokenReviews, want 0", n)
	}
}

// The listing and the remote pod come with every result, accepted or not.
func TestVerify_ListsTheGroupAndTheRemotePod(t *testing.T) {
	r := newRig(t)
	res := r.verify(nil, "", "10.244.2.5")
	if res.RemotePod != "mysql-lion-dc2-a" || len(res.Listed) != 2 {
		t.Fatalf("result %+v, want remote pod mysql-lion-dc2-a and two listed pods", res)
	}
	if res := r.verify(nil, "", "10.0.9.9"); res.RemotePod != "" {
		t.Fatalf("remote pod %q for an address outside the group", res.RemotePod)
	}
}

// The positive cache holds a reviewed identity until the token's exp (at
// most an hour), so a repeat costs no review.
func TestVerify_PositiveCacheLivesToExp(t *testing.T) {
	r := newRig(t)
	short := r.rev.add(tokenSpec{ns: testNS, sa: "default", pod: "mysql-lion-dc1-a", uid: "uid-1", exp: testNow.Add(10 * time.Minute)})
	for i := 0; i < 3; i++ {
		wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), short, "10.244.1.5"), true, "")
	}
	if n := r.rev.calls.Load(); n != 1 {
		t.Fatalf("%d reviews for three requests, want 1", n)
	}
	r.clk.Advance(10*time.Minute + time.Second)
	// The token has expired: the precheck rejects it with no review.
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), short, "10.244.1.5"), false, sidecar.RejectMalformed)

	long := r.tokens["mysql-lion-dc2-a"]
	wantResult(t, r.verify(report("dc2", "mysql-lion-dc2-a"), long, "10.244.2.5"), true, "")
	r.clk.Advance(40 * time.Minute)
	before := r.rev.calls.Load()
	wantResult(t, r.verify(report("dc2", "mysql-lion-dc2-a"), long, "10.244.2.5"), true, "")
	if r.rev.calls.Load() != before {
		t.Fatal("reviewed again within the entry's hour")
	}
}

// Definitive failures are cached for 10s; transient ones never are.
func TestVerify_NegativeCacheOnlyForDefinitiveFailures(t *testing.T) {
	r := newRig(t)
	bogus := mintToken(tokenSpec{ns: testNS, sa: "default", pod: "mysql-lion-dc1-a", uid: "uid-1"})
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), bogus, "10.0.9.9"), false, sidecar.RejectInvalid)
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), bogus, "10.0.9.9"), false, sidecar.RejectInvalid)
	if n := r.rev.calls.Load(); n != 1 {
		t.Fatalf("%d reviews of an invalid token within 10s, want 1", n)
	}
	r.clk.Advance(negativeTTL)
	r.verify(report("dc1", "mysql-lion-dc1-a"), bogus, "10.0.9.9")
	if n := r.rev.calls.Load(); n != 2 {
		t.Fatalf("%d reviews after the negative entry expired, want 2", n)
	}

	r2 := newRig(t)
	r2.rev.err = errors.New("apiserver: 503")
	tok := r2.tokens["mysql-lion-dc1-a"]
	wantResult(t, r2.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5"), false, sidecar.RejectUnverifiable)
	wantResult(t, r2.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5"), false, sidecar.RejectUnverifiable)
	if n := r2.rev.calls.Load(); n != 2 {
		t.Fatalf("%d reviews during an outage, want one per request (never cached)", n)
	}
	r2.rev.err = nil
	wantResult(t, r2.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5"), true, "")
}

// One review per token at a time, shared by every request that waits on
// it.
func TestVerify_Singleflight(t *testing.T) {
	r := newRig(t)
	r.v.timeout = 5 * time.Second
	r.rev.block = make(chan struct{})
	tok := r.tokens["mysql-lion-dc1-a"]
	var wg sync.WaitGroup
	results := make([]Result, 10)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5")
		}()
	}
	deadline := time.Now().Add(2 * time.Second)
	for r.rev.calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	close(r.rev.block)
	wg.Wait()
	if n := r.rev.calls.Load(); n != 1 {
		t.Fatalf("%d reviews for ten concurrent requests with one token, want 1", n)
	}
	for _, res := range results {
		wantResult(t, res, true, "")
	}
}

// [D1-a2] A flood of bogus tokens from outside the group exhausts the
// shared lane only: a miss from a listed pod IP of the group still gets
// its review.
func TestVerify_FloodNeverStarvesTheReservedLane(t *testing.T) {
	r := newRig(t)
	limited := 0
	for i := 0; i < 500; i++ {
		bogus := mintToken(tokenSpec{ns: testNS, sa: "default", pod: "x", uid: "y"})
		if res := r.verify(report("dc1", "mysql-lion-dc1-a"), bogus, "10.0.9.9"); res.Reason == sidecar.RejectRateLimited {
			limited++
		}
	}
	if limited == 0 {
		t.Fatal("500 bogus tokens at once were never rate-limited")
	}
	if n := r.rev.calls.Load(); n > sharedBurst+1 {
		t.Fatalf("%d reviews for the flood, want at most the shared burst %d", n, sharedBurst)
	}
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), r.tokens["mysql-lion-dc1-a"], "10.244.1.5"), true, "")
	// A rate-limited token is not cached: once the bucket refills, it is
	// reviewed.
	r.clk.Advance(5 * time.Second)
	wantResult(t, r.verify(report("dc2", "mysql-lion-dc2-a"), r.tokens["mysql-lion-dc2-a"], "10.0.9.9"), true, "")
}

// M6: every binding rule.
func TestVerify_Binding(t *testing.T) {
	type tc struct {
		name   string
		pod    func(*corev1.Pod)
		report *sidecar.SidecarReport
		ns     string
		reason string
	}
	cases := []tc{
		{name: "bound", report: report("dc1", "mysql-lion-dc1-a")},
		{name: "claims another pod", report: report("dc1", "mysql-lion-dc2-a"), reason: sidecar.RejectPodMismatch},
		{name: "claims another site", report: report("dc2", "mysql-lion-dc1-a"), reason: sidecar.RejectSiteMismatch},
		{name: "names no pod", report: report("dc1", ""), reason: sidecar.RejectPodMismatch},
		{name: "another namespace in the query", report: report("dc1", "mysql-lion-dc1-a"), ns: "other", reason: sidecar.RejectPodMismatch},
		{name: "another ServiceAccount", report: report("dc1", "mysql-lion-dc1-a"), reason: sidecar.RejectPodMismatch,
			pod: func(p *corev1.Pod) { p.Spec.ServiceAccountName = "mysql" }},
		{name: "no controller", report: report("dc1", "mysql-lion-dc1-a"), reason: sidecar.RejectPodMismatch,
			pod: func(p *corev1.Pod) { p.OwnerReferences = nil }},
		{name: "a ReplicaSet of another Deployment", report: report("dc1", "mysql-lion-dc1-a"), reason: sidecar.RejectPodMismatch,
			pod: func(p *corev1.Pod) { p.OwnerReferences[0].Name = "intruder-6d4f" }},
		{name: "owned by a StatefulSet", report: report("dc1", "mysql-lion-dc1-a"), reason: sidecar.RejectPodMismatch,
			pod: func(p *corev1.Pod) { p.OwnerReferences[0].Kind = "StatefulSet" }},
		{name: "the sidecar does not mount the aux token", report: report("dc1", "mysql-lion-dc1-a"), reason: sidecar.RejectPodMismatch,
			pod: func(p *corev1.Pod) { p.Spec.Containers[1].VolumeMounts = nil }},
		{name: "another site's label", report: report("dc1", "mysql-lion-dc1-a"), reason: sidecar.RejectSiteMismatch,
			pod: func(p *corev1.Pod) { p.Labels[v1beta1.SiteLabel] = "dc2" }},
		{name: "a pod of another group", report: report("dc1", "mysql-lion-dc1-a"), reason: sidecar.RejectPodMismatch,
			pod: func(p *corev1.Pod) { p.Labels[v1beta1.FailoverGroupLabel] = "tiger" }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := groupPod("mysql-lion-dc1-a", "uid-1", "dc1", "10.244.1.5")
			if c.pod != nil {
				c.pod(p)
			}
			r := newRig(t, p, groupPod("mysql-lion-dc2-a", "uid-2", "dc2", "10.244.2.5"))
			if p.Spec.ServiceAccountName == "mysql" {
				r.tokens[p.Name] = r.rev.add(tokenSpec{ns: testNS, sa: "default", pod: p.Name, uid: "uid-1"})
			}
			ns := testNS
			if c.ns != "" {
				ns = c.ns
			}
			res := r.v.Verify(context.Background(), Request{Namespace: ns, Group: testGroup, GroupUID: testGroupUID, Report: c.report,
				Authorization: "Bearer " + r.tokens["mysql-lion-dc1-a"], Remote: "10.244.1.5", Arrival: r.clk.Now()})
			wantResult(t, res, c.reason == "", c.reason)
		})
	}
	t.Run("a replay of one pod's token proves only for that pod", func(t *testing.T) {
		r := newRig(t)
		tok := r.tokens["mysql-lion-dc1-a"]
		wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.0.9.9"), true, "")
		wantResult(t, r.verify(report("dc2", "mysql-lion-dc2-a"), tok, "10.0.9.9"), false, sidecar.RejectPodMismatch)
		// The binding failure is not cached: the token's own sidecar still
		// gets through.
		wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5"), true, "")
	})
}

// When the review's extras lack the pod, the token's own claims name it
// (safe: the review authenticated the token).
func TestVerify_ExtrasFallBackToClaims(t *testing.T) {
	r := newRig(t)
	r.rev.extras = false
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), r.tokens["mysql-lion-dc1-a"], "10.244.1.5"), true, "")

	r2 := newRig(t)
	r2.rev.extras = false
	// Claims of another ServiceAccount than the review's user: refused.
	odd := r2.rev.add(tokenSpec{ns: testNS, sa: "default", pod: "mysql-lion-dc1-a", uid: "uid-1"})
	r2.rev.mu.Lock()
	s := r2.rev.valid[odd]
	s.sa = "other"
	r2.rev.valid[odd] = s
	r2.rev.mu.Unlock()
	wantResult(t, r2.verify(report("dc1", "mysql-lion-dc1-a"), odd, "10.244.1.5"), false, sidecar.RejectInvalid)

	r3 := newRig(t)
	r3.rev.extras = false
	unbound := r3.rev.add(tokenSpec{ns: testNS, sa: "default"})
	wantResult(t, r3.verify(report("dc1", "mysql-lion-dc1-a"), unbound, "10.244.1.5"), false, sidecar.RejectPodMismatch)
}

// A pod of the same name with another UID evicts the entry; the token of
// the deleted pod is reviewed again, and refused.
func TestVerify_UIDChangeEvicts(t *testing.T) {
	r := newRig(t)
	tok := r.tokens["mysql-lion-dc1-a"]
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5"), true, "")
	old := &corev1.Pod{}
	if err := r.pods.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "mysql-lion-dc1-a"}, old); err != nil {
		t.Fatal(err)
	}
	if err := r.pods.Delete(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	if err := r.pods.Create(context.Background(), groupPod("mysql-lion-dc1-a", "uid-1b", "dc1", "10.244.1.6")); err != nil {
		t.Fatal(err)
	}
	r.rev.revoke(tok)
	before := r.rev.calls.Load()
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5"), false, sidecar.RejectInvalid)
	if r.rev.calls.Load() != before+1 {
		t.Fatal("the entry of the replaced pod was not evicted")
	}
}

// M5: a force-deleted pod's reports still count from a validated entry,
// writable ones included; a token never bound while its pod was listed is
// not accepted once the pod is gone.
func TestVerify_DeletedPodAcceptedFromAValidatedEntry(t *testing.T) {
	r := newRig(t)
	tok := r.tokens["mysql-lion-dc1-a"]
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5"), true, "")
	p := &corev1.Pod{}
	_ = r.pods.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "mysql-lion-dc1-a"}, p)
	if err := r.pods.Delete(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	r.rev.revoke(tok) // a fresh review would refuse it now
	writable := report("dc1", "mysql-lion-dc1-a")
	writable.Fence.State = sidecar.FenceStateWritable
	wantResult(t, r.verify(writable, tok, "10.244.1.5"), true, "")
	wantResult(t, r.verify(report("dc2", "mysql-lion-dc1-a"), tok, "10.244.1.5"), false, sidecar.RejectSiteMismatch)

	r2 := newRig(t)
	tok2 := r2.tokens["mysql-lion-dc1-a"]
	p2 := &corev1.Pod{}
	_ = r2.pods.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: "mysql-lion-dc1-a"}, p2)
	_ = r2.pods.Delete(context.Background(), p2)
	wantResult(t, r2.verify(report("dc1", "mysql-lion-dc1-a"), tok2, "10.244.1.5"), false, sidecar.RejectUnverifiable)
}

// A review slower than the bound answers unverifiable, from the arrival.
func TestVerify_BoundedFromArrival(t *testing.T) {
	r := newRig(t)
	r.rev.delay = 2 * time.Second
	start := time.Now()
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), r.tokens["mysql-lion-dc1-a"], "10.244.1.5"), false, sidecar.RejectUnverifiable)
	if took := time.Since(start); took > time.Second {
		t.Fatalf("took %s, want about the %s bound", took, r.v.timeout)
	}
	res := r.v.Verify(context.Background(), Request{Namespace: testNS, Group: testGroup, GroupUID: testGroupUID, Report: report("dc2", "mysql-lion-dc2-a"),
		Authorization: "Bearer " + r.tokens["mysql-lion-dc2-a"], Remote: "10.244.2.5", Arrival: r.clk.Now().Add(-time.Second)})
	wantResult(t, res, false, sidecar.RejectUnverifiable)
}

// Accepted requests from another address than the token's pod are
// counted as remote-mismatch, never rejected; rejected requests are logged
// once per pod and reason.
func TestVerify_MetricsAndRejectionLog(t *testing.T) {
	r := newRig(t)
	ok := testutil.ToFloat64(metrics.AuxAuthTotal.WithLabelValues(resultAccepted, string(auxreason.OK)))
	mis := testutil.ToFloat64(metrics.AuxAuthTotal.WithLabelValues(resultAccepted, string(auxreason.RemoteMismatch)))
	rej := testutil.ToFloat64(metrics.AuxAuthTotal.WithLabelValues(resultRejected, sidecar.RejectPodMismatch))
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), r.tokens["mysql-lion-dc1-a"], "10.244.1.5"), true, "")
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), r.tokens["mysql-lion-dc1-a"], "100.64.0.1"), true, "")
	for i := 0; i < 3; i++ {
		r.verify(report("dc2", "mysql-lion-dc2-a"), r.tokens["mysql-lion-dc1-a"], "10.0.9.9")
	}
	if got := testutil.ToFloat64(metrics.AuxAuthTotal.WithLabelValues(resultAccepted, string(auxreason.OK))) - ok; got != 1 {
		t.Errorf("accepted/ok +%v, want +1", got)
	}
	if got := testutil.ToFloat64(metrics.AuxAuthTotal.WithLabelValues(resultAccepted, string(auxreason.RemoteMismatch))) - mis; got != 1 {
		t.Errorf("accepted/remote-mismatch +%v, want +1", got)
	}
	if got := testutil.ToFloat64(metrics.AuxAuthTotal.WithLabelValues(resultRejected, sidecar.RejectPodMismatch)) - rej; got != 3 {
		t.Errorf("rejected/pod-mismatch +%v, want +3", got)
	}
	if n := strings.Count(r.logs.String(), `msg="aux report rejected"`); n != 1 {
		t.Fatalf("%d rejection lines for three rejections of one pod and reason, want 1:\n%s", n, r.logs.String())
	}
	for _, field := range []string{"namespace=shop", "group=lion", "site=dc2", "pod=mysql-lion-dc2-a", "reason=pod-mismatch"} {
		if !strings.Contains(r.logs.String(), field) {
			t.Errorf("rejection line lacks %s:\n%s", field, r.logs.String())
		}
	}
	r.verify(nil, "", "10.0.9.9")
	if n := strings.Count(r.logs.String(), `msg="aux report rejected"`); n != 1 {
		t.Fatal("a request without a report was logged as a rejection")
	}
}

// A review whose status carries an authenticator error is not cached: the
// API server reports a check it could not complete there as well as a
// definitive rejection, so the next request is reviewed again and is
// accepted as soon as the authenticator answers. The error text reaches
// the rejection log.
func TestVerify_StatusErrorIsNotCached(t *testing.T) {
	r := newRig(t)
	tok := r.tokens["mysql-lion-dc1-a"]
	r.rev.statusErr = "webhook authenticator: Post \"https://authn.example\": context deadline exceeded"
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5"), false, sidecar.RejectInvalid)
	if !strings.Contains(r.logs.String(), `reviewError="webhook authenticator`) {
		t.Errorf("the rejection line lacks the review's error:\n%s", r.logs.String())
	}
	r.rev.statusErr = ""
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.244.1.5"), true, "")
	if n := r.rev.calls.Load(); n != 2 {
		t.Fatalf("%d reviews, want 2: the failure with an error was cached", n)
	}
}

// opus-auth F2: a cache entry validated for one group's pod accepts that
// token in no other group of the namespace, a group with a site of the
// same name included, also once the pod is no longer listed.
func TestVerify_ValidatedEntryIsBoundToItsGroup(t *testing.T) {
	other := groupPod("mysql-tiger-dc1-a", "uid-t1", "dc1", "10.244.3.5")
	other.Labels[v1beta1.FailoverGroupLabel] = "tiger"
	other.Labels[v1beta1.FailoverGroupUIDLabel] = "mfg-tiger"
	other.OwnerReferences[0].Name = SiteDeploymentName("tiger", "dc1") + "-7c9a"
	r := newRig(t, groupPod("mysql-lion-dc1-a", "uid-1", "dc1", "10.244.1.5"), other)
	tok := r.tokens["mysql-tiger-dc1-a"]
	uids := map[string]types.UID{"tiger": "mfg-tiger", testGroup: testGroupUID}
	verifyAs := func(group string) Result {
		return r.v.Verify(context.Background(), Request{Namespace: testNS, Group: group, GroupUID: uids[group], Report: report("dc1", "mysql-tiger-dc1-a"),
			Authorization: "Bearer " + tok, Remote: "10.244.3.5", Arrival: r.clk.Now()})
	}
	wantResult(t, verifyAs("tiger"), true, "")
	wantResult(t, verifyAs(testGroup), false, sidecar.RejectPodMismatch)

	// The pod is deleted: its validated entry still proves for its own
	// group (M5), never for the other one.
	if err := r.pods.Delete(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	wantResult(t, verifyAs("tiger"), true, "")
	wantResult(t, verifyAs(testGroup), false, sidecar.RejectPodMismatch)
}

// opus-auth F4: the listing holds the group's MySQL site pods only, and
// the remote pod is never a terminal pod or a Job pod that kept its IP; of
// several pods with the address, the one the report names wins.
func TestVerify_RemotePodIsALiveSitePod(t *testing.T) {
	job := groupPod("lion-backup-29xk", "uid-job", "dc1", "10.244.1.5")
	job.Labels["app.kubernetes.io/name"] = "mysql-backup"
	job.Status.Phase = corev1.PodSucceeded
	evicted := groupPod("mysql-lion-dc1-0ld", "uid-old", "dc1", "10.244.1.5")
	evicted.Status.Phase = corev1.PodFailed
	live := groupPod("mysql-lion-dc1-a", "uid-1", "dc1", "10.244.1.5")
	r := newRig(t, job, evicted, live, groupPod("mysql-lion-dc2-a", "uid-2", "dc2", "10.244.2.5"))
	res := r.verify(report("dc1", "mysql-lion-dc1-a"), r.tokens["mysql-lion-dc1-a"], "10.244.1.5")
	wantResult(t, res, true, "")
	if res.RemotePod != "mysql-lion-dc1-a" {
		t.Fatalf("remote pod %q, want the live pod mysql-lion-dc1-a", res.RemotePod)
	}
	// A request without a report (the legacy cadence) from the address
	// names the live pod, not the evicted one listed before it.
	if res := r.verify(nil, "", "10.244.1.5"); res.RemotePod != "mysql-lion-dc1-a" {
		t.Fatalf("remote pod %q of a report-less request, want the live pod mysql-lion-dc1-a", res.RemotePod)
	}
	names := map[string]bool{}
	for _, p := range res.Listed {
		names[p.Name] = true
	}
	if names["lion-backup-29xk"] || !names["mysql-lion-dc1-0ld"] || len(names) != 3 {
		t.Fatalf("listed %v, want the three site pods and no Job pod", names)
	}

	twin := groupPod("mysql-lion-dc1-b", "uid-1b", "dc1", "10.244.1.5")
	r2 := newRig(t, groupPod("mysql-lion-dc1-a", "uid-1", "dc1", "10.244.1.5"), twin)
	if res := r2.verify(report("dc1", "mysql-lion-dc1-b"), r2.tokens["mysql-lion-dc1-b"], "10.244.1.5"); res.RemotePod != "mysql-lion-dc1-b" {
		t.Fatalf("remote pod %q, want the reporting pod mysql-lion-dc1-b", res.RemotePod)
	}
}

// opus-auth F3: the sidecars of a group behind SNAT never send from their
// pods' IPs, so their misses share the shared lane with any flood. Their
// tokens' claims name their listed pods by UID, which gives each pod its
// own allowance: a flood of bogus tokens from the same address, naming
// the group's pods without their UIDs, still leaves every pod its review.
func TestVerify_PodLaneSurvivesAFloodBehindSNAT(t *testing.T) {
	r := newRig(t)
	const snat = "100.64.0.1"
	limited := 0
	for i := 0; i < 500; i++ {
		pod := []string{"mysql-lion-dc1-a", "mysql-lion-dc2-a"}[i%2]
		bogus := mintToken(tokenSpec{ns: testNS, sa: "default", pod: pod, uid: "guessed"})
		if res := r.verify(report("dc1", pod), bogus, snat); res.Reason == sidecar.RejectRateLimited {
			limited++
		}
	}
	if limited == 0 {
		t.Fatal("the flood was never rate-limited")
	}
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), r.tokens["mysql-lion-dc1-a"], snat), true, "")
	wantResult(t, r.verify(report("dc2", "mysql-lion-dc2-a"), r.tokens["mysql-lion-dc2-a"], snat), true, "")

	// Forgeries that do carry a pod's UID spend that pod's allowance only.
	r2 := newRig(t)
	for i := 0; i < 50; i++ {
		r2.verify(report("dc1", "mysql-lion-dc1-a"), mintToken(tokenSpec{ns: testNS, sa: "default", pod: "mysql-lion-dc1-a", uid: "uid-1"}), snat)
	}
	wantResult(t, r2.verify(report("dc2", "mysql-lion-dc2-a"), r2.tokens["mysql-lion-dc2-a"], snat), true, "")
	// A claim of a pod the report does not name gets no allowance.
	if got := len(r2.v.lanes(Request{Namespace: testNS, Report: report("dc2", "mysql-lion-dc2-a")},
		claimsOf(t, r2.tokens["mysql-lion-dc1-a"]), listPods(t, r2), "")); got != 1 {
		t.Fatalf("%d lanes for a token of another pod than the report's, want the shared lane only", got)
	}
}

// opus-auth F5: after an operator restart every pod of every group misses
// the cache at once; each pod's own allowance reviews it, so warm-up does
// not grow with the size of the fleet.
func TestVerify_WarmUpDoesNotQueueBehindOtherPods(t *testing.T) {
	var objs []client.Object
	for i := 0; i < 300; i++ {
		objs = append(objs, groupPod(fmt.Sprintf("mysql-lion-dc1-%03d", i), fmt.Sprintf("uid-%03d", i), "dc1", fmt.Sprintf("10.244.%d.%d", 10+i/200, i%200+1)))
	}
	r := newRig(t, objs...)
	for _, o := range objs {
		p := o.(*corev1.Pod)
		wantResult(t, r.verify(report("dc1", p.Name), r.tokens[p.Name], p.Status.PodIP), true, "")
	}
}

// opus-auth F6: reports naming pods the group does not list share one log
// limiter key per group and reason, so made-up names cannot crowd a
// listed pod's rejection out of the log.
func TestVerify_RejectionLogKeysMadeUpNamesPerGroup(t *testing.T) {
	r := newRig(t)
	for i := 0; i < maxRejectLog+10; i++ {
		r.verify(report("dc1", fmt.Sprintf("ghost-%d", i)), "", "10.0.9.9")
	}
	if n := strings.Count(r.logs.String(), `msg="aux report rejected"`); n != 1 {
		t.Fatalf("%d rejection lines for made-up pods, want 1", n)
	}
	r.verify(report("dc1", "mysql-lion-dc1-a"), "", "10.244.1.5")
	if !strings.Contains(r.logs.String(), "pod=mysql-lion-dc1-a") {
		t.Fatalf("the listed pod's rejection was not logged:\n%s", r.logs.String())
	}
}

func claimsOf(t *testing.T, token string) tokenClaims {
	t.Helper()
	c, ok := decodeClaims(token)
	if !ok {
		t.Fatal("undecodable token")
	}
	return c
}

func listPods(t *testing.T, r *rig) []corev1.Pod {
	t.Helper()
	pods, err := r.v.groupPods(context.Background(), testNS, testGroup)
	if err != nil {
		t.Fatal(err)
	}
	return pods
}

// opus-integ F1: valid pod-bound aux tokens of pods outside every managed
// group (another namespace's workload minting its own) never take a slot
// of the bound cache. After 4096 of them, a group pod's new token is still
// cached, and accepted through a TokenReview outage.
func TestVerify_ForeignTokensCannotFillTheBoundCache(t *testing.T) {
	r := newRig(t)
	for i := 0; i < maxPositive; i++ {
		if i > 0 && i%sharedBurst == 0 {
			// Stay within the shared lane's rate.
			r.clk.Advance(2 * time.Second)
		}
		tok := r.rev.add(tokenSpec{ns: "attacker", sa: "default", pod: fmt.Sprintf("minter-%d", i), uid: fmt.Sprintf("uid-m%d", i)})
		res := r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.99.0.7")
		wantResult(t, res, false, sidecar.RejectPodMismatch)
	}
	if got := testutil.ToFloat64(metrics.AuxTokenCacheEntries.WithLabelValues("bound")); got != 0 {
		t.Fatalf("bound cache gauge %v after foreign tokens only, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.AuxTokenCacheEntries.WithLabelValues("unbound")); got != maxUnbound {
		t.Fatalf("unbound cache gauge %v, want it full at %d (the oldest evicted)", got, maxUnbound)
	}

	// The kubelet refreshes dc1's token: the new one is reviewed, bound,
	// and cached.
	fresh := r.rev.add(tokenSpec{ns: testNS, sa: "default", pod: "mysql-lion-dc1-a", uid: "uid-1"})
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), fresh, "10.244.1.5"), true, "")
	if got := testutil.ToFloat64(metrics.AuxTokenCacheEntries.WithLabelValues("bound")); got != 1 {
		t.Fatalf("bound cache gauge %v, want 1", got)
	}
	// More foreign tokens churn the unbound cache only.
	for i := 0; i < 2*maxUnbound; i++ {
		if i%sharedBurst == 0 {
			r.clk.Advance(2 * time.Second)
		}
		tok := r.rev.add(tokenSpec{ns: "attacker", sa: "default", pod: fmt.Sprintf("late-%d", i), uid: fmt.Sprintf("uid-l%d", i)})
		r.verify(report("dc1", "mysql-lion-dc1-a"), tok, "10.99.0.7")
	}
	// TokenReviews fail from now on: the bound token needs none.
	r.rev.mu.Lock()
	r.rev.err = errors.New("the API server is unavailable")
	r.rev.mu.Unlock()
	before := r.rev.calls.Load()
	wantResult(t, r.verify(report("dc1", "mysql-lion-dc1-a"), fresh, "10.244.1.5"), true, "")
	if r.rev.calls.Load() != before {
		t.Fatal("the group pod's token was reviewed again: it was not cached")
	}
}

// The unbound cache evicts its oldest entry, never a newer one.
func TestVerify_UnboundCacheEvictsTheOldest(t *testing.T) {
	v := NewVerifier(Config{Now: func() time.Time { return testNow }})
	id := identity{namespace: "attacker", podName: "p", podUID: "u", expires: testNow.Add(time.Hour)}
	key := func(i int) [32]byte { return [32]byte{byte(i & 0xff), byte(i >> 8)} }
	v.mu.Lock()
	for i := 0; i <= maxUnbound; i++ {
		v.putUnboundLocked(key(i), id, testNow)
	}
	_, first := v.unbound[key(0)]
	_, second := v.unbound[key(1)]
	_, last := v.unbound[key(maxUnbound)]
	n := len(v.unbound)
	v.mu.Unlock()
	if first || !second || !last || n != maxUnbound {
		t.Fatalf("after %d inserts: oldest kept %v, second kept %v, newest kept %v, size %d", maxUnbound+1, first, second, last, n)
	}
}

// verify F9: a cache entry validated for one incarnation of a group proves
// nothing for a group recreated under the same name and site names: a
// force-deleted pod's token is accepted for its own incarnation (M5) only.
func TestVerify_ValidatedEntryIsBoundToItsIncarnation(t *testing.T) {
	r := newRig(t)
	tok := r.tokens["mysql-lion-dc1-a"]
	verifyFor := func(uid types.UID) Result {
		return r.v.Verify(context.Background(), Request{Namespace: testNS, Group: testGroup, GroupUID: uid,
			Report: report("dc1", "mysql-lion-dc1-a"), Authorization: "Bearer " + tok, Remote: "10.244.1.5", Arrival: r.clk.Now()})
	}
	wantResult(t, verifyFor("mfg-1"), true, "")
	// The group is deleted with its pods, and recreated under its name.
	for _, name := range []string{"mysql-lion-dc1-a", "mysql-lion-dc2-a"} {
		p := &corev1.Pod{}
		_ = r.pods.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: name}, p)
		if err := r.pods.Delete(context.Background(), p); err != nil {
			t.Fatal(err)
		}
	}
	r.rev.revoke(tok)
	wantResult(t, verifyFor("mfg-1"), true, "")
	wantResult(t, verifyFor("mfg-2"), false, sidecar.RejectPodMismatch)
}

// review3 F7: a group deleted and recreated under the same name while an
// old pod is still listed (it terminates, or the informer lags). The old
// pod carries the group's and site's labels and an owner of the site's
// ReplicaSet name, so only its incarnation label tells it apart. Its
// token proves nothing for the new incarnation, while it is listed and
// after it is gone, whether its identity was cached for the old one or
// is first seen under the new one; the new incarnation's pod is accepted.
func TestVerify_RecreatedGroupRejectsTheStillListedOldPod(t *testing.T) {
	const newUID types.UID = "mfg-2"
	for _, cached := range []bool{true, false} {
		t.Run(fmt.Sprintf("cached for the old incarnation %v", cached), func(t *testing.T) {
			r := newRig(t)
			old := "mysql-lion-dc1-a"
			tok := r.tokens[old]
			verifyFor := func(pod, token string, uid types.UID) Result {
				return r.v.Verify(context.Background(), Request{Namespace: testNS, Group: testGroup, GroupUID: uid,
					Report: report("dc1", pod), Authorization: "Bearer " + token, Remote: "10.244.1.5", Arrival: r.clk.Now()})
			}
			if cached {
				wantResult(t, verifyFor(old, tok, testGroupUID), true, "")
			}
			// The group is recreated: its new pod for dc1 runs beside the
			// old one, which is still listed.
			fresh := groupPod("mysql-lion-dc1-b", "uid-1b", "dc1", "10.244.1.9")
			fresh.Labels[v1beta1.FailoverGroupUIDLabel] = string(newUID)
			if err := r.pods.Create(context.Background(), fresh); err != nil {
				t.Fatal(err)
			}
			freshTok := r.rev.add(tokenSpec{ns: testNS, sa: "default", pod: fresh.Name, uid: string(fresh.UID)})

			wantResult(t, verifyFor(old, tok, newUID), false, sidecar.RejectPodMismatch)
			wantResult(t, verifyFor(fresh.Name, freshTok, newUID), true, "")
			// Refused twice: a refusal rebinds nothing.
			wantResult(t, verifyFor(old, tok, newUID), false, sidecar.RejectPodMismatch)

			// The old pod is gone.
			p := &corev1.Pod{}
			if err := r.pods.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: old}, p); err != nil {
				t.Fatal(err)
			}
			if err := r.pods.Delete(context.Background(), p); err != nil {
				t.Fatal(err)
			}
			r.rev.revoke(tok)
			if cached {
				// Validated for the old incarnation only.
				wantResult(t, verifyFor(old, tok, newUID), false, sidecar.RejectPodMismatch)
				wantResult(t, verifyFor(old, tok, testGroupUID), true, "")
			} else {
				// Never bound, and its token is no longer valid.
				res := verifyFor(old, tok, newUID)
				if res.Accepted {
					t.Fatalf("the old pod's token was accepted for the new incarnation once gone: %+v", res)
				}
			}
			wantResult(t, verifyFor(fresh.Name, freshTok, newUID), true, "")
		})
	}
}

// review3 F7: an identity validated for one incarnation never binds to
// another, also when its listed pod's labels name the other one (a label
// rewritten in place): the cached binding is refused before the pod is
// looked at.
func TestVerify_ValidatedIdentityNeverMovesIncarnation(t *testing.T) {
	r := newRig(t)
	old := "mysql-lion-dc1-a"
	tok := r.tokens[old]
	verifyFor := func(uid types.UID) Result {
		return r.v.Verify(context.Background(), Request{Namespace: testNS, Group: testGroup, GroupUID: uid,
			Report: report("dc1", old), Authorization: "Bearer " + tok, Remote: "10.244.1.5", Arrival: r.clk.Now()})
	}
	wantResult(t, verifyFor(testGroupUID), true, "")
	p := &corev1.Pod{}
	if err := r.pods.Get(context.Background(), types.NamespacedName{Namespace: testNS, Name: old}, p); err != nil {
		t.Fatal(err)
	}
	p.Labels[v1beta1.FailoverGroupUIDLabel] = "mfg-2"
	if err := r.pods.Update(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	wantResult(t, verifyFor("mfg-2"), false, sidecar.RejectPodMismatch)
}

// review3 F7: the incarnation label is required. A pod without it (a
// template from before the label, which also has no token mount in any
// release) or with another value is not a pod of the incarnation, and a
// request answered for no known incarnation binds nothing.
func TestVerify_PodMustCarryTheIncarnationLabel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(labels map[string]string)
		uid    types.UID
		reason string
	}{
		{name: "labelled", uid: testGroupUID},
		{name: "no label", mutate: func(l map[string]string) { delete(l, v1beta1.FailoverGroupUIDLabel) },
			uid: testGroupUID, reason: sidecar.RejectPodMismatch},
		{name: "another incarnation", mutate: func(l map[string]string) { l[v1beta1.FailoverGroupUIDLabel] = "mfg-0" },
			uid: testGroupUID, reason: sidecar.RejectPodMismatch},
		{name: "no incarnation known", uid: "", reason: sidecar.RejectUnverifiable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := groupPod("mysql-lion-dc1-a", "uid-1", "dc1", "10.244.1.5")
			if tc.mutate != nil {
				tc.mutate(p.Labels)
			}
			r := newRig(t, p, groupPod("mysql-lion-dc2-a", "uid-2", "dc2", "10.244.2.5"))
			res := r.v.Verify(context.Background(), Request{Namespace: testNS, Group: testGroup, GroupUID: tc.uid,
				Report: report("dc1", p.Name), Authorization: "Bearer " + r.tokens[p.Name], Remote: "10.244.1.5", Arrival: r.clk.Now()})
			wantResult(t, res, tc.reason == "", tc.reason)
		})
	}
}

// verify F10: past maxPodLanes retained allowances, a pod's misses spend a
// persistent overflow allowance, so repeated misses stay rate-limited.
func TestVerify_PodLaneOverflowStaysRateLimited(t *testing.T) {
	v := NewVerifier(Config{Now: func() time.Time { return testNow }})
	for i := 0; i < maxPodLanes; i++ {
		b := v.podLane(types.UID(fmt.Sprintf("uid-%d", i)))
		if !b.take(testNow) {
			t.Fatalf("lane %d had no token", i)
		}
	}
	extra := types.UID("uid-extra")
	taken := 0
	for i := 0; i < 50; i++ {
		if v.podLane(extra).take(testNow) {
			taken++
		}
	}
	if taken != podLaneBurst {
		t.Fatalf("an overflowing pod got %d reviews at one instant, want its allowance's burst %d", taken, podLaneBurst)
	}
	first, again := v.podLane(extra), v.podLane(extra)
	if first != again {
		t.Fatal("an overflowing pod's allowance is not persistent")
	}
	v.mu.Lock()
	n := len(v.podLanes)
	v.mu.Unlock()
	if n != maxPodLanes {
		t.Fatalf("%d retained lanes, want the bound %d", n, maxPodLanes)
	}
}
