package component

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	"github.com/shipstream/bloodraven/internal/auxauth"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Authenticated /active-site reports: the fence gate counts only reports
// whose projected ServiceAccount token the operator reviewed and bound to
// the pod the report names. These tests put the real auxauth.Verifier, with
// a fake TokenReview API and a fake pod informer, in front of the real
// TopologyManager, the way the operator's /active-site handler
// (cmd/bloodraven/active_site.go) does.

const (
	authNS = "shop"
	// authGroupUID is the incarnation of group lion the harness answers
	// for, which its pods carry in v1beta1.FailoverGroupUIDLabel.
	authGroupUID = "mfg-lion"
	authDC1      = "mysql-lion-dc1-a"
	authDC2      = "mysql-lion-dc2-a"
	authAttacker = "10.66.0.9"
)

// authPodIPs are the pod IPs of the group's pods.
var authPodIPs = map[string]string{
	authDC1:              "10.244.1.5",
	authDC2:              "10.244.2.5",
	"mysql-lion-dc1-b":   "10.244.1.6",
	"mysql-lion-dc1-new": "10.244.1.7",
}

// authRig is a fence-gate harness behind the report verifier.
type authRig struct {
	t    *testing.T
	h    *testHarness
	v    *auxauth.Verifier
	pods client.Client

	mu     sync.Mutex
	valid  map[string]string // token -> pod
	uids   map[string]string // pod -> UID
	down   bool
	calls  atomic.Int32
	tokens map[string]string // pod -> its sidecar's token
}

// newAuthRig is newFenceGateHarnessPods(authDC1, authDC2, warm) whose
// sidecar requests go through the verifier; pods are the group's pods the
// informer lists (authDC1 and authDC2 when none are named).
func newAuthRig(t *testing.T, warm bool, pods ...string) *authRig {
	t.Helper()
	r := &authRig{t: t, h: newFenceGateHarnessPods(t, authDC1, authDC2, warm),
		valid: map[string]string{}, uids: map[string]string{}, tokens: map[string]string{}}
	if len(pods) == 0 {
		pods = []string{authDC1, authDC2}
	}
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	var objs []client.Object
	for _, name := range pods {
		objs = append(objs, r.pod(name))
		r.tokens[name] = r.mint(name, []string{sidecar.AuxAudience}, true)
	}
	r.pods = fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()

	cs := k8sfake.NewSimpleClientset()
	cs.PrependReactor("create", "tokenreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		r.calls.Add(1)
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.down {
			return true, nil, errors.New("connect: connection refused")
		}
		tr := a.(k8stesting.CreateAction).GetObject().(*authv1.TokenReview).DeepCopy()
		pod, ok := r.valid[tr.Spec.Token]
		if !ok {
			tr.Status = authv1.TokenReviewStatus{Error: "invalid bearer token"}
			return true, tr, nil
		}
		tr.Status = authv1.TokenReviewStatus{Authenticated: true, Audiences: []string{sidecar.AuxAudience},
			User: authv1.UserInfo{Username: "system:serviceaccount:" + authNS + ":default", Extra: map[string]authv1.ExtraValue{
				"authentication.kubernetes.io/pod-name": {pod},
				"authentication.kubernetes.io/pod-uid":  {r.uids[pod]},
			}}}
		return true, tr, nil
	})
	r.v = auxauth.NewVerifier(auxauth.Config{Reviews: cs.AuthenticationV1().TokenReviews(), Pods: r.pods,
		Logger: r.h.logger, Now: r.h.clock.Now, Timeout: 200 * time.Millisecond})
	return r
}

// pod is name as the operator renders it: labelled for its site, owned by
// its site's ReplicaSet, its sidecar mounting the aux token.
func (r *authRig) pod(name string) *corev1.Pod {
	site := "dc1"
	if strings.Contains(name, "-dc2-") {
		site = "dc2"
	}
	uid := "uid-" + name
	r.uids[name] = uid
	ctrl := true
	ip := authPodIPs[name]
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: authNS, UID: types.UID(uid),
			Labels: map[string]string{v1beta1.FailoverGroupLabel: "lion", v1beta1.SiteLabel: site, "app.kubernetes.io/name": auxauth.SitePodAppName,
				v1beta1.FailoverGroupUIDLabel: authGroupUID},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet",
				Name: auxauth.SiteDeploymentName("lion", site) + "-6d4f", UID: "rs-" + types.UID(site), Controller: &ctrl}}},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "mysql"}, {Name: auxauth.SidecarContainerName,
				VolumeMounts: []corev1.VolumeMount{{Name: sidecar.AuxTokenVolumeName, MountPath: sidecar.AuxTokenMountPath, ReadOnly: true}}}},
			Volumes: []corev1.Volume{{Name: sidecar.AuxTokenVolumeName, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Audience: sidecar.AuxAudience, Path: "token"}}}}}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip, PodIPs: []corev1.PodIP{{IP: ip}}},
	}
}

var authTokenSeq atomic.Int64

// deleting sets pod's deletion timestamp, as the API server does before the
// kubelet sends its containers SIGTERM; the object stays until they stopped.
func (r *authRig) deleting(name string) {
	r.t.Helper()
	ctx := context.Background()
	var p corev1.Pod
	if err := r.pods.Get(ctx, client.ObjectKey{Namespace: authNS, Name: name}, &p); err != nil {
		r.t.Fatal(err)
	}
	p.Finalizers = []string{"test/kubelet"}
	if err := r.pods.Update(ctx, &p); err != nil {
		r.t.Fatal(err)
	}
	if err := r.pods.Delete(ctx, &p); err != nil {
		r.t.Fatal(err)
	}
}

// mint is a projected token of pod, valid for an hour; valid: the
// TokenReview API knows it.
func (r *authRig) mint(pod string, aud []string, valid bool) string {
	claims := map[string]any{
		"iss": "https://kubernetes.default.svc", "aud": aud, "exp": r.h.clock.Now().Add(time.Hour).Unix(), "jti": authTokenSeq.Add(1),
		"kubernetes.io": map[string]any{"namespace": authNS, "pod": map[string]string{"name": pod, "uid": "uid-" + pod},
			"serviceaccount": map[string]string{"name": "default"}},
	}
	b, _ := json.Marshal(claims)
	enc := base64.RawURLEncoding
	tok := enc.EncodeToString([]byte(`{"alg":"RS256"}`)) + "." + enc.EncodeToString(b) + ".c2ln"
	if valid {
		r.mu.Lock()
		r.valid[tok] = pod
		r.mu.Unlock()
	}
	return tok
}

// mintFor is a token the API server never issued whose claims name pod
// with uid.
func (r *authRig) mintFor(pod, uid string) string {
	claims := map[string]any{
		"iss": "https://kubernetes.default.svc", "aud": []string{sidecar.AuxAudience}, "exp": r.h.clock.Now().Add(time.Hour).Unix(), "jti": authTokenSeq.Add(1),
		"kubernetes.io": map[string]any{"namespace": authNS, "pod": map[string]string{"name": pod, "uid": uid},
			"serviceaccount": map[string]string{"name": "default"}},
	}
	b, _ := json.Marshal(claims)
	enc := base64.RawURLEncoding
	return enc.EncodeToString([]byte(`{"alg":"RS256"}`)) + "." + enc.EncodeToString(b) + ".c2ln"
}

// setDown starts or ends a TokenReview outage.
func (r *authRig) setDown(down bool) {
	r.mu.Lock()
	r.down = down
	r.mu.Unlock()
}

// send is one /active-site request with the bearer token from remote,
// verified and answered as the operator's handler does it.
func (r *authRig) send(rep *sidecar.SidecarReport, token, remote string) sidecar.ActiveSiteAnswer {
	r.t.Helper()
	arrival := r.h.clock.Now()
	auth := ""
	if token != "" {
		auth = "Bearer " + token
	}
	res := r.v.Verify(context.Background(), auxauth.Request{Namespace: authNS, Group: "lion", GroupUID: authGroupUID, Report: rep,
		Authorization: auth, Remote: remote, Arrival: arrival})
	req := controller.AuxRequest{Remote: remote, Arrival: arrival, Accepted: res.Accepted, Reason: res.Reason, RemotePod: res.RemotePod}
	if res.Listed != nil {
		req.Listed = make([]controller.ListedPod, len(res.Listed))
		for i, p := range res.Listed {
			req.Listed[i] = controller.ListedPod{Name: p.Name, Site: p.Site, Ending: p.Ending, Terminal: p.Terminal}
		}
	}
	a, ok := r.h.tm.AnswerActiveSiteFrom(rep, req)
	if !ok {
		r.t.Fatal("the manager did not answer")
	}
	if a.Accepted != res.Accepted || (!a.Accepted && a.RejectReason != res.Reason) {
		r.t.Fatalf("answer accepted=%v reason=%q, the verifier said accepted=%v reason=%q", a.Accepted, a.RejectReason, res.Accepted, res.Reason)
	}
	return a
}

// authReport is a protocol 3 report of pod at site.
func authReport(site, pod string, state sidecar.FenceState, demoteToken string, terminating bool, peers ...sidecar.PeerFenceReport) *sidecar.SidecarReport {
	return &sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(),
		Fence: sidecar.FenceReport{State: state}, Peers: peers, DemoteToken: demoteToken, Terminating: terminating}
}

// ask is pod's own sidecar reporting, with its token, from its IP.
func (r *authRig) ask(site, pod string, state sidecar.FenceState, demoteToken string, terminating bool, peers ...sidecar.PeerFenceReport) sidecar.ActiveSiteAnswer {
	r.t.Helper()
	return r.send(authReport(site, pod, state, demoteToken, terminating, peers...), r.tokens[pod], authPodIPs[pod])
}

// witness is dc2's sidecar reporting; it returns the demotion's token, ""
// while none is published.
func (r *authRig) witness() string {
	r.t.Helper()
	_, token := soleDemotion(r.t, r.ask("dc2", authDC2, sidecar.FenceStateReadOnly, "", false))
	return token
}

// forge sends what an attacker outside the group can: the old primary's
// termination, a token echo, its fence, a witness relay, a writable report,
// with no token or a token the API server never issued, from an address
// that is no pod's. None may be accepted, acknowledged or wake the gate.
func (r *authRig) forge(token string) {
	r.t.Helper()
	bogus := r.mint(authDC1, []string{sidecar.AuxAudience}, false)
	for i, rep := range []*sidecar.SidecarReport{
		authReport("dc1", authDC1, sidecar.FenceStateAbsent, token, true),
		authReport("dc1", authDC1, sidecar.FenceStateKilled, token, false),
		authReport("dc1", authDC1, sidecar.FenceStateFenced, token, false),
		authReport("dc1", authDC1, sidecar.FenceStateWritable, "", false),
		authReport("dc2", authDC2, sidecar.FenceStateReadOnly, "", false,
			sidecar.PeerFenceReport{Site: "dc1", Pod: authDC1, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}}),
		authReport("dc2", authDC2, sidecar.FenceStateWritable, "", false),
	} {
		tok := ""
		if i%2 == 1 {
			tok = bogus
		}
		a := r.send(rep, tok, authAttacker)
		if a.Accepted || a.AckTerminated != "" {
			r.t.Fatalf("forged report %d answered %+v", i, a)
		}
	}
	if r.h.tm.ServeFenceWakeForSim(context.Background()) {
		r.t.Fatal("a forged report woke the fence gate")
	}
}

// fenceWait captures the gate's latest wait.
func fenceWait(h *testHarness) func() *controller.OldPrimaryFenceWait {
	var mu sync.Mutex
	var wait *controller.OldPrimaryFenceWait
	h.tm.StatusCallback = func(s controller.TopologySnapshot) {
		mu.Lock()
		defer mu.Unlock()
		if s.OldPrimaryFenceWait != nil {
			wait = s.OldPrimaryFenceWait
		}
	}
	return func() *controller.OldPrimaryFenceWait {
		mu.Lock()
		defer mu.Unlock()
		return wait
	}
}

// leaseFailover is a failover whose old primary is cut off and silent: dc1
// lost, its sidecar never heard again, dc2's sidecar the witness. It
// returns how long after the demotion dc2 was promoted, forging between
// ticks when forge is set.
func leaseFailover(t *testing.T, forge bool) time.Duration {
	r := newAuthRig(t, true)
	r.witness()
	r.ask("dc1", authDC1, sidecar.FenceStateWritable, "", false)
	r.h.dc1MySQL.setError(errDown)
	var token string
	for i := 0; i < 8 && token == ""; i++ {
		r.h.tick()
		token = r.witness()
	}
	if token == "" {
		t.Fatal("no demotion published after dc1 was lost")
	}
	published := r.h.clock.Now()
	for i := 0; i < 40 && !r.h.dc2Granted(); i++ {
		if forge {
			r.forge(token)
		}
		r.witness()
		r.h.tm.ServeFenceWakeForSim(context.Background())
		r.h.tick()
	}
	if !r.h.dc2Granted() {
		t.Fatal("dc2 not promoted past the lease bound")
	}
	return r.h.clock.Now().Sub(published)
}

// Forged reports change no verdict: a failover whose old primary is silent
// promotes at the same time with an attacker forging its termination,
// token echo and fence, a witness relay and writable reports, as without
// (the lease bound, not before).
func TestFenceGateAuth_ForgedReportsChangeNoVerdict(t *testing.T) {
	quiet := leaseFailover(t, false)
	forged := leaseFailover(t, true)
	if forged != quiet {
		t.Fatalf("with forged reports dc2 was promoted %s after the demotion, without %s", forged, quiet)
	}
	if bound := leaseBoundAfter(time.Time{}).Sub(time.Time{}); quiet < bound-2*time.Second {
		t.Fatalf("dc2 promoted %s after the demotion, before the lease bound %s", quiet, bound)
	}
}

// An s01-shaped failover (the old primary's pod deleted) keeps its RTO with
// an attacker forging writable reports of the old pod and relays of it:
// its sidecar's authenticated termination report promotes at detection.
func TestFenceGateAuth_ForgedReportsKeepThePodGoneRTO(t *testing.T) {
	r := newAuthRig(t, true)
	r.witness()
	r.ask("dc1", authDC1, sidecar.FenceStateWritable, "", false)
	r.h.dc1MySQL.setError(errDown)
	r.deleting(authDC1)
	start := r.h.clock.Now()
	acked := false
	for i := 0; i < 8 && !r.h.dc2Granted(); i++ {
		r.h.tick()
		token := r.witness()
		r.forge(token)
		r.send(authReport("dc2", authDC2, sidecar.FenceStateReadOnly, "", false,
			sidecar.PeerFenceReport{Site: "dc1", Pod: authDC1, Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}}), "", authAttacker)
		if !acked {
			acked = r.ask("dc1", authDC1, sidecar.FenceStateAbsent, "", true).AckTerminated == authDC1
		}
		r.h.tm.ServeFenceWakeForSim(context.Background())
	}
	if !acked {
		t.Fatal("the authenticated termination report was not acknowledged")
	}
	if !r.h.dc2Granted() {
		t.Fatal("dc2 not promoted within the failure threshold")
	}
	if took := r.h.clock.Now().Sub(start); took > 4*2*time.Second {
		t.Errorf("the failover took %s, more than detection", took)
	}
}

// A valid token proves only for its own pod: pod dc1-b's token claiming
// pod dc1-a, or dc1-a's token claiming site dc2, is rejected; dc1-a's token
// replayed from another address proves dc1-a's fence and nothing of
// dc1-b, which the operator heard over SQL.
func TestFenceGateAuth_TokenProvesOnlyItsOwnPod(t *testing.T) {
	r := newAuthRig(t, true, authDC1, "mysql-lion-dc1-b", authDC2)
	if a := r.send(authReport("dc1", authDC1, sidecar.FenceStateFenced, "", false), r.tokens["mysql-lion-dc1-b"], authPodIPs["mysql-lion-dc1-b"]); a.Accepted || a.RejectReason != sidecar.RejectPodMismatch {
		t.Fatalf("pod B's token claiming pod A: accepted=%v reason=%q, want %q", a.Accepted, a.RejectReason, sidecar.RejectPodMismatch)
	}
	if a := r.send(authReport("dc2", authDC1, sidecar.FenceStateReadOnly, "", false), r.tokens[authDC1], authPodIPs[authDC1]); a.Accepted || a.RejectReason != sidecar.RejectSiteMismatch {
		t.Fatalf("pod A's token claiming site dc2: accepted=%v reason=%q, want %q", a.Accepted, a.RejectReason, sidecar.RejectSiteMismatch)
	}

	// dc1-b is heard over SQL once (a pod the gate must hear from).
	r.h.dc1MySQL.mu.Lock()
	r.h.dc1MySQL.hostname = "mysql-lion-dc1-b"
	r.h.dc1MySQL.mu.Unlock()
	r.h.tick()
	r.h.dc1MySQL.mu.Lock()
	r.h.dc1MySQL.hostname = authDC1
	r.h.dc1MySQL.mu.Unlock()
	r.witness()
	r.h.dc1MySQL.setError(errDown)
	var token string
	for i := 0; i < 8 && token == ""; i++ {
		r.h.tick()
		token = r.witness()
	}
	if token == "" {
		t.Fatal("no demotion published after dc1 was lost")
	}
	published := r.h.clock.Now()
	stolen := r.tokens[authDC1]
	r.deleting(authDC1)
	if a := r.send(authReport("dc1", "mysql-lion-dc1-b", sidecar.FenceStateAbsent, token, true), stolen, authAttacker); a.Accepted || a.AckTerminated != "" {
		t.Fatalf("pod A's token replayed for pod B answered %+v", a)
	}
	if a := r.send(authReport("dc1", authDC1, sidecar.FenceStateAbsent, token, true), stolen, authAttacker); !a.Accepted || a.AckTerminated != authDC1 {
		t.Fatalf("pod A's token replayed for pod A answered %+v, want accepted and acknowledged (an observation, not a rejection)", a)
	}
	gate := r.h.tm.FenceGateView()
	if !gate.Pods[authDC1].Authenticated || gate.Pods["mysql-lion-dc1-b"].Authenticated {
		t.Fatalf("gate pods %+v, want only %s authenticated", gate.Pods, authDC1)
	}
	for r.h.clock.Now().Before(leaseBoundAfter(published).Add(-2 * time.Second)) {
		r.witness()
		r.h.tm.ServeFenceWakeForSim(context.Background())
		r.h.tick()
		if r.h.dc2Granted() {
			t.Fatalf("dc2 promoted %s after the demotion with dc1-b unproven", r.h.clock.Now().Sub(published))
		}
	}
}

// A force-deleted pod's termination report proves its fence from the
// warm cache: the token was reviewed and bound while the pod was listed.
// A token first seen after its pod is gone cannot be bound.
func TestFenceGateAuth_ForceDeletedPodProvesFromAWarmCache(t *testing.T) {
	r := newAuthRig(t, true)
	r.witness()
	r.ask("dc1", authDC1, sidecar.FenceStateWritable, "", false)
	// A second token of the pod's, never sent while it was listed.
	unseen := r.mint(authDC1, []string{sidecar.AuxAudience}, true)
	if err := r.pods.Delete(context.Background(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: authDC1, Namespace: authNS}}); err != nil {
		t.Fatal(err)
	}
	r.h.dc1MySQL.setError(errDown)
	start := r.h.clock.Now()
	acked := false
	for i := 0; i < 8 && !r.h.dc2Granted(); i++ {
		r.h.tick()
		r.witness()
		rep := authReport("dc1", authDC1, sidecar.FenceStateAbsent, "", true)
		if a := r.send(rep, unseen, authPodIPs[authDC1]); a.Accepted || a.RejectReason != sidecar.RejectUnverifiable {
			t.Fatalf("a token first seen after its pod was deleted: accepted=%v reason=%q, want %q", a.Accepted, a.RejectReason, sidecar.RejectUnverifiable)
		}
		if !acked {
			acked = r.ask("dc1", authDC1, sidecar.FenceStateAbsent, "", true).AckTerminated == authDC1
		}
		r.h.tm.ServeFenceWakeForSim(context.Background())
	}
	if !acked || !r.h.dc2Granted() {
		t.Fatalf("acknowledged=%v promoted=%v, want the deleted pod's termination to prove from the cache", acked, r.h.dc2Granted())
	}
	if took := r.h.clock.Now().Sub(start); took > 4*2*time.Second {
		t.Errorf("the failover took %s, more than detection", took)
	}
}

// A TokenReview outage with warm caches keeps the fast paths: the
// pod-gone failover promotes at detection and a hung primary's sidecar
// kill wakes the gate, with no review sent during the outage.
func TestFenceGateAuth_OutageWithAWarmCacheKeepsTheFastPath(t *testing.T) {
	t.Run("pod gone", func(t *testing.T) {
		r := newAuthRig(t, true)
		r.witness()
		r.ask("dc1", authDC1, sidecar.FenceStateWritable, "", false)
		r.setDown(true)
		calls := r.calls.Load()
		r.h.dc1MySQL.setError(errDown)
		start := r.h.clock.Now()
		for i := 0; i < 8 && !r.h.dc2Granted(); i++ {
			r.h.tick()
			r.witness()
			r.ask("dc1", authDC1, sidecar.FenceStateAbsent, "", true)
			r.h.tm.ServeFenceWakeForSim(context.Background())
		}
		if !r.h.dc2Granted() {
			t.Fatal("dc2 not promoted during the outage with warm caches")
		}
		if took := r.h.clock.Now().Sub(start); took > 4*2*time.Second {
			t.Errorf("the failover took %s, more than detection", took)
		}
		if got := r.calls.Load(); got != calls {
			t.Errorf("%d TokenReviews sent during the outage, want none (cache hits)", got-calls)
		}
	})
	t.Run("hung primary", func(t *testing.T) {
		r := newAuthRig(t, true)
		r.witness()
		r.ask("dc1", authDC1, sidecar.FenceStateWritable, "", false)
		r.setDown(true)
		r.h.dc1MySQL.setError(errDown)
		var token string
		for i := 0; i < 8 && token == ""; i++ {
			r.h.tick()
			token = r.witness()
		}
		if token == "" {
			t.Fatal("no demotion published")
		}
		if a := r.ask("dc1", authDC1, sidecar.FenceStateKilled, token, false); !a.Accepted {
			t.Fatalf("the kill report answered %+v during the outage, want accepted from the cache", a)
		}
		if !r.h.tm.ServeFenceWakeForSim(context.Background()) || !r.h.dc2Granted() {
			t.Fatal("the kill report did not wake the failover")
		}
	})
}

// A group-wide TokenReview fault with cold caches: the gate has no accepted
// report, so every emergency failover waits, with a reason naming the
// missing accepted report, and never takes the legacy path (the rejected
// reports come from their pods' own IPs: unverifiedModern). Once reviews
// succeed again the next report proves and the failover promotes within a
// poll.
//
// The operator's own SQL fence never skips the gate, and the lease bound
// needs an accepted witness report, so the hung-primary shape (scenario 57)
// waits as well.
func TestFenceGateAuth_ColdOutageWaitsForAuthentication(t *testing.T) {
	for _, tc := range []struct {
		name string
		// report is the old pod's sidecar report after the demotion.
		report func(r *authRig, token string) sidecar.ActiveSiteAnswer
	}{
		{"pod deleted (s01)", func(r *authRig, token string) sidecar.ActiveSiteAnswer {
			return r.ask("dc1", authDC1, sidecar.FenceStateAbsent, token, true)
		}},
		{"hung primary, operator SQL fence (s57)", func(r *authRig, token string) sidecar.ActiveSiteAnswer {
			return r.ask("dc1", authDC1, sidecar.FenceStateKilled, token, false)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newAuthRig(t, true)
			wait := fenceWait(r.h)
			r.setDown(true)
			r.witness()
			r.ask("dc1", authDC1, sidecar.FenceStateWritable, "", false)
			if strings.Contains(tc.name, "s57") {
				// The operator's probes fail; its fence statements, on
				// pinned sessions, reach the server.
				r.h.dc1MySQL.failNextCalls("CheckReadOnly", 1<<20)
			} else {
				r.h.dc1MySQL.setError(errDown)
			}
			var token string
			for i := 0; i < 8 && token == ""; i++ {
				r.h.tick()
				token = r.witness()
			}
			if token == "" {
				t.Fatal("no demotion published")
			}
			published := r.h.clock.Now()
			for r.h.clock.Now().Before(published.Add(2 * time.Minute)) {
				r.witness()
				if a := tc.report(r, token); a.Accepted || a.RejectReason != sidecar.RejectUnverifiable {
					t.Fatalf("the old pod's report answered accepted=%v reason=%q during the outage, want %q", a.Accepted, a.RejectReason, sidecar.RejectUnverifiable)
				}
				r.h.tm.ServeFenceWakeForSim(context.Background())
				r.h.tick()
				if r.h.dc2Granted() {
					t.Fatalf("dc2 promoted %s after the demotion with no accepted report", r.h.clock.Now().Sub(published))
				}
			}
			w := wait()
			if w == nil || !strings.Contains(w.Reason, "no accepted report") {
				t.Fatalf("fence wait %+v, want a reason naming the missing accepted report", w)
			}
			if strings.Contains(w.Reason, "legacy") {
				t.Fatalf("fence wait %q took the legacy path", w.Reason)
			}
			gate := r.h.tm.FenceGateView()
			for _, p := range []string{authDC1, authDC2} {
				if gp := gate.Pods[p]; gp.Authenticated || !gp.UnverifiedModern {
					t.Fatalf("gate pod %s %+v, want unverifiedModern (no legacy evidence) and not authenticated", p, gp)
				}
			}
			if len(gate.LegacyCadencePods) != 0 {
				t.Fatalf("legacy cadence pods %v during the outage", gate.LegacyCadencePods)
			}

			r.setDown(false)
			r.witness()
			if a := tc.report(r, token); !a.Accepted {
				t.Fatalf("the old pod's report answered %+v once reviews succeed", a)
			}
			r.h.tm.ServeFenceWakeForSim(context.Background())
			if !r.h.dc2Granted() {
				r.h.tick()
			}
			if !r.h.dc2Granted() {
				t.Fatal("dc2 not promoted within a poll once reviews succeed")
			}
		})
	}
}

// A group whose accepted reports arrive from addresses that are not their
// pods' IPs (SNAT, a mesh, a proxy) loses the pod-IP signal, and its
// rejected reports during an outage are not unverifiedModern: the
// reconciler's legacy evidence (c) applies to them, the labelled legacy
// path (internal/controller TestAuxSignals_PodIPSignalUnavailable).
func TestFenceGateAuth_NonPodAddressLosesThePodIPSignal(t *testing.T) {
	r := newAuthRig(t, true)
	const nat = "100.64.0.1"
	for i := 0; i < 12; i++ {
		for _, p := range []struct{ site, pod string }{{"dc1", authDC1}, {"dc2", authDC2}} {
			if a := r.send(authReport(p.site, p.pod, sidecar.FenceStateReadOnly, "", false), r.tokens[p.pod], nat); !a.Accepted {
				t.Fatalf("a report through SNAT answered %+v, want accepted (the address is observed, never required)", a)
			}
		}
		r.h.clock.Advance(5 * time.Second)
	}
	if r.h.tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("the pod-IP signal stayed available with every accepted report from another address")
	}
	r2 := newAuthRig(t, true)
	r2.setDown(true)
	r2.send(authReport("dc2", authDC2, sidecar.FenceStateReadOnly, "", false), r2.tokens[authDC2], nat)
	if gp := r2.h.tm.FenceGateView().Pods[authDC2]; gp.UnverifiedModern || gp.Authenticated {
		t.Fatalf("gate pod %+v: a rejected report from a non-pod address must not count as unverifiedModern", gp)
	}
}

// A group behind SNAT, after an operator restart (a cold gate and cold
// caches), under a sustained flood of made-up tokens from the same address.
// The sidecars' requests never come from their pods' IPs, so they share the
// shared review lane with the flood; their tokens' claims name their listed
// pods by UID, which gives each pod its own allowance. Every pod's report
// is accepted, so the gate knows every pod runs a current sidecar, and
// clause (c) of the legacy evidence (a pod heard with no accepted report)
// cannot fire: the flood alone cannot put the group on the legacy path.
func TestFenceGateAuth_FloodBehindSNATCannotMakeTheGroupLegacy(t *testing.T) {
	r := newAuthRig(t, false)
	const nat = "100.64.0.1"
	limited := 0
	for sec := 0; sec < 30; sec++ {
		for i := 0; i < 200; i++ {
			pod := []string{authDC1, authDC2}[i%2]
			site := map[string]string{authDC1: "dc1", authDC2: "dc2"}[pod]
			a := r.send(authReport(site, pod, sidecar.FenceStateReadOnly, "", false), r.mintFor(pod, "guessed-uid"), nat)
			if a.RejectReason == sidecar.RejectRateLimited {
				limited++
			}
		}
		for _, p := range []struct{ site, pod string }{{"dc1", authDC1}, {"dc2", authDC2}} {
			r.send(authReport(p.site, p.pod, sidecar.FenceStateReadOnly, "", false), r.tokens[p.pod], nat)
		}
		r.h.clock.Advance(time.Second)
	}
	if limited == 0 {
		t.Fatal("the flood was never rate-limited")
	}
	view := r.h.tm.FenceGateView()
	for _, pod := range []string{authDC1, authDC2} {
		if gp := view.Pods[pod]; !gp.Authenticated {
			t.Fatalf("gate pod %s %+v: its sidecar's reports were starved by the flood", pod, gp)
		}
	}
}
