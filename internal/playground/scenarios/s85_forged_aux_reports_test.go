package scenarios

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/shipstream/bloodraven/internal/auxauth"
	"github.com/shipstream/bloodraven/internal/playground/runner"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The flood's bogus tokens must pass the verifier's local checks, so each
// costs a TokenReview (or the rate limit), and come back invalid: a token
// the precheck rejects would test nothing of the review path.
func TestS85BogusTokenNeedsAReview(t *testing.T) {
	var reviews atomic.Int32
	cs := k8sfake.NewSimpleClientset()
	cs.PrependReactor("create", "tokenreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		reviews.Add(1)
		tr := a.(k8stesting.CreateAction).GetObject().(*authv1.TokenReview).DeepCopy()
		tr.Status = authv1.TokenReviewStatus{Error: "invalid bearer token"}
		return true, tr, nil
	})
	v := auxauth.NewVerifier(auxauth.Config{Reviews: cs.AuthenticationV1().TokenReviews(), Timeout: time.Second})
	res := v.Verify(context.Background(), auxauth.Request{Namespace: "ns", Group: "lion",
		Report:        s85Report("dc1", "mysql-lion-dc1-a", sidecar.FenceStateAbsent, true),
		Authorization: "Bearer " + s85BogusToken("mysql-lion-dc1-a", 1), Arrival: time.Now()})
	if res.Accepted || res.Reason != sidecar.RejectInvalid || reviews.Load() != 1 {
		t.Fatalf("verify %+v after %d reviews, want one review and %q", res, reviews.Load(), sidecar.RejectInvalid)
	}
}

// Every forged report the scenario sends parses back as a report: a
// request the operator saw as report-less would prove nothing about the
// gate's handling of forged evidence.
func TestS85ForgedReportsParse(t *testing.T) {
	r := s85Report("dc1", "mysql-lion-dc1-a", sidecar.FenceStateKilled, false)
	r.DemoteToken = "forged-token"
	r.Peers = []sidecar.PeerFenceReport{{Site: "dc2", Pod: "p", Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}}}
	got, ok := sidecar.ParseSidecarReport(sidecar.ActiveSiteQuery("ns", "lion", r))
	if !ok || got.Pod != r.Pod || got.Site != r.Site || got.DemoteToken != r.DemoteToken || got.Protocol != sidecar.FenceProtocol {
		t.Fatalf("parsed %+v ok=%v, want the forged report", got, ok)
	}
}

func TestS85Registered(t *testing.T) {
	s, ok := runner.DefaultRegistry.Get(s85ID)
	if !ok {
		t.Fatalf("%s not registered", s85ID)
	}
	if s.Timeout <= 0 || s.Cleanup == nil {
		t.Fatalf("scenario %s lacks a timeout or a cleanup", s85ID)
	}
}
