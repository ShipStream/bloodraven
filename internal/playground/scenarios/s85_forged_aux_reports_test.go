package scenarios

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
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

// The bound tells the fast path from the lease deadline: with the defaults
// the gate's lease deadline is 30s after the demotion, and the demotion
// comes after detection, so a failover that waited for it acknowledges its
// first write later than 30s after the fault. A raised lease raises it.
func TestS85FastPathBound(t *testing.T) {
	twoSites := &v1beta1.MysqlFailoverGroup{Spec: v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{{Name: "iad"}, {Name: "pdx"}}}}
	if got := s85FastPathBound(fenceGateTiming(twoSites)); got != 30*time.Second {
		t.Fatalf("fast-path bound with the defaults = %s, want 30s (rtt 2s + lease 20s + fence budget 5s + slack 3s)", got)
	}
	raised := twoSites.DeepCopy()
	raised.Spec.Sidecar.LeaseTimeout = &metav1.Duration{Duration: 45 * time.Second}
	if got := s85FastPathBound(fenceGateTiming(raised)); got != 55*time.Second {
		t.Fatalf("fast-path bound with a 45s lease = %s, want 55s", got)
	}
}

func TestS85Coverage(t *testing.T) {
	t0 := time.Unix(1000, 0)
	at := func(ms ...int) []time.Time {
		var out []time.Time
		for _, m := range ms {
			out = append(out, t0.Add(time.Duration(m)*time.Millisecond))
		}
		return out
	}
	for _, c := range []struct {
		name    string
		at      []time.Time
		to      int
		wantN   int
		wantGap time.Duration
	}{
		{"nothing answered is one gap of the whole window", nil, 8000, 0, 8 * time.Second},
		{"steady traffic", at(500, 1000, 1500, 2000, 2500, 3000), 3200, 6, 500 * time.Millisecond},
		{"a stall in the middle", at(500, 1000, 4500, 5000), 5200, 4, 3500 * time.Millisecond},
		{"traffic that stopped before the end", at(200, 400, 600), 6000, 3, 5400 * time.Millisecond},
		{"traffic that started late", at(3000, 3100), 3200, 2, 3 * time.Second},
		{"answers outside the window do not count, and out of order ones are sorted", at(-500, 900, 300, 600, 9000), 1000, 3, 300 * time.Millisecond},
	} {
		n, gap := s85Coverage(c.at, t0, t0.Add(time.Duration(c.to)*time.Millisecond))
		if n != c.wantN || gap != c.wantGap {
			t.Errorf("%s: n=%d gap=%s, want n=%d gap=%s", c.name, n, gap, c.wantN, c.wantGap)
		}
	}
}

func TestS85FailoverCheck(t *testing.T) {
	ok := s85Failover{RTO: 9 * time.Second, Bound: 30 * time.Second, Forged: 200, ForgedMaxGap: 300 * time.Millisecond,
		Flood: 5000, FloodMaxGap: 40 * time.Millisecond, RateLimitedBefore: 100, RateLimit: 900}
	if err := ok.check(); err != nil {
		t.Fatalf("a fast failover under sustained traffic: %v", err)
	}
	for name, mut := range map[string]func(*s85Failover){
		"lease path":          func(f *s85Failover) { f.RTO = 37 * time.Second },
		"at the bound":        func(f *s85Failover) { f.RTO = f.Bound },
		"forger silent":       func(f *s85Failover) { f.Forged = 0 },
		"forger stalled":      func(f *s85Failover) { f.ForgedMaxGap = 5 * time.Second },
		"flood silent":        func(f *s85Failover) { f.Flood = 0 },
		"flood stalled":       func(f *s85Failover) { f.FloodMaxGap = 4*time.Second + time.Millisecond },
		"flood never limited": func(f *s85Failover) { f.RateLimit = f.RateLimitedBefore },
	} {
		f := ok
		mut(&f)
		if err := f.check(); err == nil {
			t.Errorf("%s: check passed %+v", name, f)
		}
	}
}
