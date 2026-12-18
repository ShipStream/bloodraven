//go:build envtest

package envtest

import (
	"context"
	"strings"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/auxauth"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// plans/final.md item 1, §1.9: the projected token the sidecar sends is
// what the real API server issues and reviews. A TokenRequest bound to a
// pod with the bloodraven-aux audience reviews with the pod's extras; a
// token of another audience is rejected; once the pod is deleted a fresh
// review rejects the token while the verifier's cached, bound entry still
// accepts the pod's termination report.
// auxGroupUID is the incarnation of group lion the verifier answers for,
// which the pod carries in v1beta1.FailoverGroupUIDLabel.
const auxGroupUID = "00000000-0000-4000-8000-0000000a0001"

func TestAuxTokenReview(t *testing.T) {
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ns := createAuxNamespace(t)
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "lion-sidecar", Namespace: ns}}
	if err := k8sClient.Create(ctx, sa); err != nil {
		t.Fatal(err)
	}
	ctrl, noAutomount, hourSeconds := true, false, int64(3600)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "mysql-lion-dc1-6d4f-abcde", Namespace: ns,
			Labels: map[string]string{v1beta1.FailoverGroupLabel: "lion", v1beta1.SiteLabel: "dc1", "app.kubernetes.io/name": auxauth.SitePodAppName,
				v1beta1.FailoverGroupUIDLabel: auxGroupUID},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet",
				Name: auxauth.SiteDeploymentName("lion", "dc1") + "-6d4f", UID: "00000000-0000-0000-0000-00000000aaaa", Controller: &ctrl}}},
		Spec: corev1.PodSpec{
			ServiceAccountName:           sa.Name,
			AutomountServiceAccountToken: &noAutomount,
			Containers: []corev1.Container{{Name: "mysql", Image: "mysql:9.7"}, {Name: auxauth.SidecarContainerName, Image: "bloodraven-sidecar:envtest",
				VolumeMounts: []corev1.VolumeMount{{Name: sidecar.AuxTokenVolumeName, MountPath: sidecar.AuxTokenMountPath, ReadOnly: true}}}},
			Volumes: []corev1.Volume{{Name: sidecar.AuxTokenVolumeName, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
					Audience: sidecar.AuxAudience, ExpirationSeconds: &hourSeconds, Path: "token"}}}}}}},
		},
	}
	if err := k8sClient.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	tokenFor := func(aud string) string {
		t.Helper()
		tr, err := cs.CoreV1().ServiceAccounts(ns).CreateToken(ctx, sa.Name, &authv1.TokenRequest{Spec: authv1.TokenRequestSpec{
			Audiences: []string{aud}, ExpirationSeconds: &hourSeconds,
			BoundObjectRef: &authv1.BoundObjectReference{Kind: "Pod", APIVersion: "v1", Name: pod.Name, UID: pod.UID},
		}}, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("TokenRequest: %v", err)
		}
		return tr.Status.Token
	}
	review := func(token string) *authv1.TokenReview {
		t.Helper()
		r, err := cs.AuthenticationV1().TokenReviews().Create(ctx, &authv1.TokenReview{Spec: authv1.TokenReviewSpec{
			Token: token, Audiences: []string{sidecar.AuxAudience}}}, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("TokenReview: %v", err)
		}
		return r
	}
	token := tokenFor(sidecar.AuxAudience)

	t.Run("the review carries the pod's extras", func(t *testing.T) {
		r := review(token)
		if !r.Status.Authenticated {
			t.Fatalf("review %+v, want authenticated", r.Status)
		}
		if got := r.Status.User.Username; got != "system:serviceaccount:"+ns+":"+sa.Name {
			t.Fatalf("username %q", got)
		}
		extra := r.Status.User.Extra
		if got := extra["authentication.kubernetes.io/pod-name"]; len(got) != 1 || got[0] != pod.Name {
			t.Fatalf("pod-name extra %v, want [%s]", got, pod.Name)
		}
		if got := extra["authentication.kubernetes.io/pod-uid"]; len(got) != 1 || got[0] != string(pod.UID) {
			t.Fatalf("pod-uid extra %v, want [%s]", got, pod.UID)
		}
		if p, reason := auxauth.IdentityFromReview(r, token); p != pod.Name || reason != "" {
			t.Fatalf("IdentityFromReview = %q, %q; want the pod and no reason", p, reason)
		}
	})

	v := auxauth.NewVerifier(auxauth.Config{Reviews: cs.AuthenticationV1().TokenReviews(), Pods: k8sClient, Timeout: 5 * time.Second})
	verify := func(v *auxauth.Verifier, token string) auxauth.Result {
		return v.Verify(ctx, auxauth.Request{Namespace: ns, Group: "lion", GroupUID: auxGroupUID, Authorization: "Bearer " + token, Arrival: time.Now(),
			Report: &sidecar.SidecarReport{Site: "dc1", Pod: pod.Name, Protocol: sidecar.FenceProtocol,
				Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent}, Terminating: true}})
	}

	t.Run("the verifier accepts and binds the pod's token", func(t *testing.T) {
		if res := verify(v, token); !res.Accepted {
			t.Fatalf("verify %+v, want accepted", res)
		}
	})

	t.Run("a token of another audience is rejected", func(t *testing.T) {
		other := tokenFor("https://kubernetes.default.svc")
		if r := review(other); r.Status.Authenticated {
			t.Fatalf("review of a token for another audience %+v, want unauthenticated", r.Status)
		}
		if res := verify(v, other); res.Accepted || res.Reason != sidecar.RejectWrongAudience {
			t.Fatalf("verify %+v, want %q", res, sidecar.RejectWrongAudience)
		}
	})

	// review3 F7: the group recreated under its name while the pod is
	// still listed (it carries the old incarnation's UID label): neither
	// the verifier that bound the token nor a cold one accepts it for the
	// new incarnation.
	recreated := func(v *auxauth.Verifier) auxauth.Result {
		return v.Verify(ctx, auxauth.Request{Namespace: ns, Group: "lion", GroupUID: "00000000-0000-4000-8000-0000000a0002",
			Authorization: "Bearer " + token, Arrival: time.Now(),
			Report: &sidecar.SidecarReport{Site: "dc1", Pod: pod.Name, Protocol: sidecar.FenceProtocol}})
	}
	t.Run("a recreated group rejects the old incarnation's listed pod", func(t *testing.T) {
		if res := recreated(v); res.Accepted || res.Reason != sidecar.RejectPodMismatch {
			t.Fatalf("the bound verifier: %+v, want %q", res, sidecar.RejectPodMismatch)
		}
		cold := auxauth.NewVerifier(auxauth.Config{Reviews: cs.AuthenticationV1().TokenReviews(), Pods: k8sClient, Timeout: 5 * time.Second})
		if res := recreated(cold); res.Accepted || res.Reason != sidecar.RejectPodMismatch {
			t.Fatalf("a cold verifier: %+v, want %q", res, sidecar.RejectPodMismatch)
		}
	})

	t.Run("after the pod is deleted a fresh review rejects, the cache accepts", func(t *testing.T) {
		if err := k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(30 * time.Second)
		for {
			var got corev1.Pod
			err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: pod.Name}, &got)
			if apierrors.IsNotFound(err) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("pod still present: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		// The API server caches a successful token authentication for
		// about 10s, so a fresh review rejects once that entry expires.
		for r := review(token); r.Status.Authenticated; r = review(token) {
			if time.Now().After(deadline) {
				t.Fatalf("review after the pod's deletion %+v, want unauthenticated", r.Status)
			}
			time.Sleep(100 * time.Millisecond)
		}
		if res := verify(v, token); !res.Accepted {
			t.Fatalf("verify %+v from the bound cache entry, want accepted", res)
		}
		if res := recreated(v); res.Accepted || res.Reason != sidecar.RejectPodMismatch {
			t.Fatalf("the bound cache entry for a recreated group: %+v, want %q", res, sidecar.RejectPodMismatch)
		}
		cold := auxauth.NewVerifier(auxauth.Config{Reviews: cs.AuthenticationV1().TokenReviews(), Pods: k8sClient, Timeout: 5 * time.Second})
		if res := cold.Verify(ctx, auxauth.Request{Namespace: ns, Group: "lion", GroupUID: auxGroupUID, Authorization: "Bearer " + token, Arrival: time.Now(),
			Report: &sidecar.SidecarReport{Site: "dc1", Pod: pod.Name, Protocol: sidecar.FenceProtocol}}); res.Accepted || res.Reason != sidecar.RejectInvalid {
			t.Fatalf("a cold verifier: %+v, want %q", res, sidecar.RejectInvalid)
		}
	})
}

// createAuxNamespace creates a namespace for one test.
func createAuxNamespace(t *testing.T) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "aux-auth-"}}
	if err := k8sClient.Create(context.Background(), ns); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), ns) })
	if !strings.HasPrefix(ns.Name, "aux-auth-") {
		t.Fatalf("namespace %q", ns.Name)
	}
	return ns.Name
}
