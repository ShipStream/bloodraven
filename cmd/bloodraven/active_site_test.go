package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/auxauth"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// fakeVerifier records the requests it is asked to verify and answers
// with result.
type fakeVerifier struct {
	mu     sync.Mutex
	calls  []auxauth.Request
	result auxauth.Result
	delay  time.Duration
	// during runs while the request is being verified.
	during func()
}

func (f *fakeVerifier) Verify(_ context.Context, req auxauth.Request) auxauth.Result {
	f.mu.Lock()
	f.calls = append(f.calls, req)
	f.mu.Unlock()
	time.Sleep(f.delay)
	if f.during != nil {
		f.during()
	}
	return f.result
}

func (f *fakeVerifier) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func activeSiteRunner(t *testing.T, group string) (*controller.TopologyManagerRunner, *controller.TopologyManager) {
	t.Helper()
	hub := platform.NewHub(slog.Default())
	runner := controller.NewTopologyManagerRunner(nil, nil, hub, nil, slog.Default())
	if group == "" {
		return runner, nil
	}
	cfg := controller.TopologyConfig{Namespace: "default", Name: group, Sites: []controller.SiteTopologyConfig{{Name: "iad"}, {Name: "pdx"}}}
	tm := controller.NewTopologyManager(cfg, []mysql.Checker{nil, nil}, controller.NewFailoverController(slog.Default()), nil, nil,
		controller.BootstrapConfig{}, nil, hub, nil, slog.Default())
	runner.SetManagerForTest(types.NamespacedName{Namespace: "default", Name: group}, tm)
	return runner, tm
}

func activeSiteRequest(report *sidecar.SidecarReport) *http.Request {
	q := sidecar.ActiveSiteQuery("default", "orders", report)
	req := httptest.NewRequest(http.MethodGet, "/active-site?"+q.Encode(), nil)
	req.RemoteAddr = "10.244.1.5:41234"
	req.Header.Set("Authorization", "Bearer the-token")
	return req
}

func reportOf(site, pod string) *sidecar.SidecarReport {
	return &sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, ReachableForMs: 1000,
		Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}}
}

// M14: a request that no running manager answers (503 on a replica that
// runs no group, 404 for a group it does not run) costs no TokenReview.
func TestActiveSite_NoReviewWithoutAManager(t *testing.T) {
	for _, tc := range []struct {
		name  string
		group string
		code  int
	}{
		{name: "no managers", code: http.StatusServiceUnavailable},
		{name: "another group", group: "other", code: http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runner, _ := activeSiteRunner(t, tc.group)
			v := &fakeVerifier{result: auxauth.Result{Accepted: true}}
			rec := httptest.NewRecorder()
			newActiveSiteHandler(runner, v).ServeHTTP(rec, activeSiteRequest(reportOf("iad", "mysql-orders-iad-a")))
			if rec.Code != tc.code {
				t.Fatalf("status %d, want %d", rec.Code, tc.code)
			}
			if tc.code == http.StatusServiceUnavailable && rec.Header().Get("Connection") != "close" {
				t.Error("503 without Connection: close")
			}
			if n := v.count(); n != 0 {
				t.Fatalf("%d verifications, want none", n)
			}
		})
	}
}

// The answer carries accepted and rejectReason; every caller gets the
// same active site. The verifier sees the request's namespace, group,
// report, Authorization header, client IP and arrival.
func TestActiveSite_AnswerCarriesTheVerdict(t *testing.T) {
	cases := []struct {
		name     string
		result   auxauth.Result
		report   *sidecar.SidecarReport
		accepted bool
		reason   string
	}{
		{name: "accepted", result: auxauth.Result{Accepted: true}, report: reportOf("iad", "mysql-orders-iad-a"), accepted: true},
		{name: "rejected", result: auxauth.Result{Reason: sidecar.RejectPodMismatch}, report: reportOf("iad", "mysql-orders-iad-a"), reason: sidecar.RejectPodMismatch},
		{name: "no report", result: auxauth.Result{Reason: sidecar.RejectNoReport}, reason: sidecar.RejectNoReport},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runner, _ := activeSiteRunner(t, "orders")
			v := &fakeVerifier{result: tc.result}
			before := time.Now()
			rec := httptest.NewRecorder()
			newActiveSiteHandler(runner, v).ServeHTTP(rec, activeSiteRequest(tc.report))
			if rec.Code != http.StatusOK {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
			var a sidecar.ActiveSiteAnswer
			if err := json.NewDecoder(rec.Body).Decode(&a); err != nil {
				t.Fatal(err)
			}
			if a.Accepted != tc.accepted || a.RejectReason != tc.reason {
				t.Fatalf("accepted=%v rejectReason=%q, want %v %q", a.Accepted, a.RejectReason, tc.accepted, tc.reason)
			}
			if a.Namespace != "default" || a.Group != "orders" || a.Protocol != sidecar.FenceProtocol {
				t.Fatalf("answer %+v", a)
			}
			if v.count() != 1 {
				t.Fatalf("%d verifications, want 1", v.count())
			}
			got := v.calls[0]
			if got.Namespace != "default" || got.Group != "orders" || got.Authorization != "Bearer the-token" || got.Remote != "10.244.1.5" {
				t.Fatalf("verifier saw %+v", got)
			}
			if (got.Report == nil) != (tc.report == nil) || (got.Report != nil && got.Report.Pod != tc.report.Pod) {
				t.Fatalf("verifier saw report %+v, want %+v", got.Report, tc.report)
			}
			if got.Arrival.Before(before) || got.Arrival.After(time.Now()) {
				t.Fatalf("arrival %s outside the request", got.Arrival)
			}
		})
	}
}

// M5: the gate stamps an accepted report with the request's arrival, not
// the time the verification returned.
func TestActiveSite_ArrivalReachesTheGate(t *testing.T) {
	runner, tm := activeSiteRunner(t, "orders")
	v := &fakeVerifier{result: auxauth.Result{Accepted: true}, delay: 300 * time.Millisecond}
	rec := httptest.NewRecorder()
	newActiveSiteHandler(runner, v).ServeHTTP(rec, activeSiteRequest(reportOf("iad", "mysql-orders-iad-a")))
	ago := tm.FenceGateView().AcceptedAgo["mysql-orders-iad-a"]
	if ago < 300*time.Millisecond {
		t.Fatalf("accepted %s ago, want at least the 300ms the verification took (stamped at arrival)", ago)
	}
}

// Without a verifier no report is accepted (fail closed); the caller
// still gets its answer.
func TestActiveSite_NoVerifierAcceptsNothing(t *testing.T) {
	runner, _ := activeSiteRunner(t, "orders")
	rec := httptest.NewRecorder()
	newActiveSiteHandler(runner, nil).ServeHTTP(rec, activeSiteRequest(reportOf("iad", "mysql-orders-iad-a")))
	var a sidecar.ActiveSiteAnswer
	if err := json.NewDecoder(rec.Body).Decode(&a); err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusOK || a.Accepted || a.RejectReason != sidecar.RejectUnverifiable {
		t.Fatalf("status %d answer %+v, want 200, unaccepted, unverifiable", rec.Code, a)
	}
}

// verify F9: the verifier authenticates a request against the group
// incarnation the answering manager runs, and a request authenticated for
// one incarnation is not answered by the manager of a group recreated
// under the same name meanwhile: its report never reaches the new gate.
func TestActiveSite_AuthenticatedForTheManagersIncarnation(t *testing.T) {
	runner, tm := activeSiteRunner(t, "orders")
	nn := types.NamespacedName{Namespace: "default", Name: "orders"}
	runner.SetManagerIncarnationForTest(nn, tm, "mfg-1")
	v := &fakeVerifier{result: auxauth.Result{Accepted: true}}
	rec := httptest.NewRecorder()
	newActiveSiteHandler(runner, v).ServeHTTP(rec, activeSiteRequest(reportOf("iad", "mysql-orders-iad-a")))
	if rec.Code != http.StatusOK || v.calls[0].GroupUID != "mfg-1" {
		t.Fatalf("status %d, verified for incarnation %q, want 200 for mfg-1", rec.Code, v.calls[0].GroupUID)
	}

	_, recreated := activeSiteRunner(t, "orders")
	v.during = func() { runner.SetManagerIncarnationForTest(nn, recreated, "mfg-2") }
	rec = httptest.NewRecorder()
	newActiveSiteHandler(runner, v).ServeHTTP(rec, activeSiteRequest(reportOf("iad", "mysql-orders-iad-a")))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d for a request authenticated for the deleted incarnation, want 503", rec.Code)
	}
	if _, heard := recreated.FenceGateView().AcceptedAgo["mysql-orders-iad-a"]; heard {
		t.Fatal("the recreated group's gate recorded a report authenticated for the deleted incarnation")
	}
}
