package sidecar

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
)

// authRig is a monitor whose requests record their Authorization header
// by path, with its aux token in a file.
type authRig struct {
	fm        *FencingMonitor
	clk       *clock.FakeClock
	db        *netMysql
	tokenFile string
	mu        sync.Mutex
	headers   map[string][]string
	answer    ActiveSiteAnswer
}

func newAuthRig(t *testing.T) *authRig {
	t.Helper()
	r := &authRig{clk: clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)), db: &netMysql{readOnly: true, superReadOnly: true},
		tokenFile: filepath.Join(t.TempDir(), "token"), headers: map[string][]string{}, answer: *activeIs("iad")}
	record := func(path string, h func(*http.Request) (*http.Response, error)) func(*http.Request) (*http.Response, error) {
		return func(req *http.Request) (*http.Response, error) {
			r.mu.Lock()
			r.headers[path] = append(r.headers[path], req.Header.Get("Authorization"))
			r.mu.Unlock()
			return h(req)
		}
	}
	r.fm = newTopologyFencingMonitor(r.db, r.clk, &TopologyCache{}, []routingRoute{
		{"/active-site", record("/active-site", func(req *http.Request) (*http.Response, error) {
			r.mu.Lock()
			a := r.answer
			r.mu.Unlock()
			return jsonResponse(http.StatusOK, a)(req)
		})},
		{"/peer/ping", record("/peer/ping", jsonResponse(http.StatusOK, PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true}))},
		{"/peer/active-site", record("/peer/active-site", jsonResponse(http.StatusNoContent, nil))},
	}).WithAuxTokenFile(r.tokenFile).WithPod(testPod)
	r.fm.SeedStartupGrace(r.clk.Now())
	return r
}

func (r *authRig) tick() {
	r.clk.Advance(5 * time.Second)
	r.fm.Check(context.Background())
}

// last is the Authorization header of path's latest request.
func (r *authRig) last(t *testing.T, path string) string {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.headers[path]
	if len(h) == 0 {
		t.Fatalf("no request to %s", path)
	}
	return h[len(h)-1]
}

// §1.6 (M11): the aux token goes to the operator only, read from the file
// on every request; a missing or oversized file sends none.
func TestOperatorClient_TokenOnlyToTheOperator(t *testing.T) {
	r := newAuthRig(t)
	if err := os.WriteFile(r.tokenFile, []byte("token-one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r.tick()
	if got := r.last(t, "/active-site"); got != "Bearer token-one" {
		t.Fatalf("operator request Authorization %q, want the token", got)
	}
	r.mu.Lock()
	for path, hs := range r.headers {
		if path == "/active-site" {
			continue
		}
		for _, h := range hs {
			if h != "" {
				t.Errorf("a request to %s carried Authorization %q", path, h)
			}
		}
	}
	r.mu.Unlock()

	// A kubelet rotation is picked up on the next request.
	if err := os.WriteFile(r.tokenFile, []byte("token-two"), 0o600); err != nil {
		t.Fatal(err)
	}
	r.tick()
	if got := r.last(t, "/active-site"); got != "Bearer token-two" {
		t.Fatalf("after the file changed: %q, want the new token", got)
	}

	if err := os.WriteFile(r.tokenFile, []byte(strings.Repeat("x", MaxAuxTokenBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	r.tick()
	if got := r.last(t, "/active-site"); got != "" {
		t.Fatal("an oversized token file was sent")
	}

	if err := os.Remove(r.tokenFile); err != nil {
		t.Fatal(err)
	}
	r.tick()
	if got := r.last(t, "/active-site"); got != "" {
		t.Fatalf("with no token file: %q, want no header", got)
	}
}

// The operator client never follows a redirect: the token would go to the
// redirect's target.
func TestOperatorClient_NoRedirects(t *testing.T) {
	var elsewhere sync.Mutex
	hits := 0
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		elsewhere.Lock()
		hits++
		elsewhere.Unlock()
	}))
	defer other.Close()
	op := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/steal", http.StatusTemporaryRedirect)
	}))
	defer op.Close()
	file := filepath.Join(t.TempDir(), "token")
	_ = os.WriteFile(file, []byte("secret-token"), 0o600)
	c := newOperatorClient(nil, file, testLogger(), nil)
	req, _ := http.NewRequest(http.MethodGet, op.URL+"/active-site", nil)
	resp, err := c.do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("status %d, want the redirect itself", resp.StatusCode)
	}
	elsewhere.Lock()
	defer elsewhere.Unlock()
	if hits != 0 {
		t.Fatal("the client followed the redirect")
	}
}

// M1: an unaccepted answer renews the lease only when it names this site
// and this pod; an older operator's answer (protocol 2, no acceptance
// field) keeps the old rules.
func TestLease_UnacceptedAnswerRenewsOnlyWhenItNamesThisPod(t *testing.T) {
	unaccepted := func(site, pod string) *ActiveSiteAnswer {
		return &ActiveSiteAnswer{ActiveSite: site, ActivePod: pod, Protocol: FenceProtocol, RejectReason: RejectUnverifiable}
	}
	for _, tc := range []struct {
		name   string
		answer *ActiveSiteAnswer
		renews bool
	}{
		{"accepted, this site, no pod", activeIs("iad"), true},
		{"unaccepted, this site and this pod", unaccepted("iad", testPod), true},
		{"unaccepted, this site, no pod", unaccepted("iad", ""), false},
		{"unaccepted, no active site", unaccepted("", ""), false},
		{"unaccepted, another pod of this site", unaccepted("iad", otherIadPod), false},
		{"protocol 2 operator, this site", &ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocolLease}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newPodRig(t)
			rig.db.readOnly, rig.db.superReadOnly = true, true
			before := rig.leaseRenewedAt()
			rig.setOperator(tc.answer)
			rig.tick()
			if renewed := rig.leaseRenewedAt().After(before); renewed != tc.renews {
				t.Fatalf("lease renewed = %v, want %v", renewed, tc.renews)
			}
		})
	}
}

// A peer's relay of an answer the operator did not accept for it
// (TopologySnapshot.Unaccounted) renews this pod only when it names this
// pod: the operator did not count the relayed answer for the site.
func TestLease_UnaccountedRelayRenewsOnlyTheNamedPod(t *testing.T) {
	relay := func(pod string, unaccounted bool) *PeerPing {
		age := int64(200)
		return &PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true, View: &TopologySnapshot{
			ActiveSite: "iad", ActivePod: pod, Protocol: FenceProtocol, ObservedAt: time.Unix(0, 0), AgeMs: &age, Unaccounted: unaccounted,
		}}
	}
	for _, tc := range []struct {
		name   string
		ping   *PeerPing
		renews bool
	}{
		{"accounted, no pod", relay("", false), true},
		{"unaccounted, no pod", relay("", true), false},
		{"unaccounted, this pod", relay(testPod, true), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newPodRig(t)
			rig.db.readOnly, rig.db.superReadOnly = true, true
			rig.setOperator(nil)
			before := rig.leaseRenewedAt()
			rig.setPeer(tc.ping)
			rig.tick()
			if renewed := rig.leaseRenewedAt().After(before); renewed != tc.renews {
				t.Fatalf("lease renewed through the relay = %v, want %v", renewed, tc.renews)
			}
		})
	}
}

// M1: neither safety net clears a fence on an unaccepted answer, even one
// that names this site and this pod.
func TestSafetyNet_DoesNotClearOnAnUnacceptedAnswer(t *testing.T) {
	answer := ActiveSiteAnswer{ActiveSite: "iad", ActivePod: testPod, Protocol: FenceProtocol, RejectReason: RejectNoToken}
	t.Run("startup", func(t *testing.T) {
		cleared, logs := runStartupSafetyNet(t, answer, testPod)
		if cleared {
			t.Fatal("the startup safety net cleared on an unaccepted answer")
		}
		lines := logs.lines(t, "safety net: the operator did not accept this sidecar's report; staying fenced")
		if len(lines) != 1 || lines[0]["reason"] != RejectNoToken {
			t.Fatalf("lines %+v", lines)
		}
	})
	t.Run("monitor", func(t *testing.T) {
		a := answer
		if cleared, _ := runDeferredSafetyNet(t, &a); cleared {
			t.Fatal("the deferred safety net cleared on an unaccepted answer")
		}
	})
}

// /status reports operatorReport, and the WARN line is logged once per
// reason change.
func TestStatus_OperatorReport(t *testing.T) {
	rig := newPodRig(t)
	logs := captureMonitorLogs(rig)
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocol, RejectReason: RejectPodMismatch})
	rig.tick()
	rig.tick()
	srv := NewServer(&mockMysqlQuerier{connectable: true}, ":0", testLogger())
	srv.SetFencing(rig.fm)
	rec := httptest.NewRecorder()
	srv.handleStatus(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	var body struct {
		OperatorReport *OperatorReportStatus `json:"operatorReport"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.OperatorReport == nil || body.OperatorReport.Accepted || body.OperatorReport.RejectReason != RejectPodMismatch || body.OperatorReport.Since.IsZero() {
		t.Fatalf("operatorReport %+v, want rejected with pod-mismatch", body.OperatorReport)
	}
	if n := len(logs.lines(t, "operator did not accept this sidecar's report")); n != 1 {
		t.Fatalf("%d WARN lines for two rejections with one reason, want 1", n)
	}
	rig.setOperator(activeIs("iad"))
	rig.tick()
	if r := rig.fm.OperatorReport(); r == nil || !r.Accepted || r.RejectReason != "" {
		t.Fatalf("after an accepted answer: %+v", r)
	}
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocol, RejectReason: RejectPodMismatch})
	rig.tick()
	if n := len(logs.lines(t, "operator did not accept this sidecar's report")); n != 2 {
		t.Fatalf("%d WARN lines after the reason changed back, want 2", n)
	}
}
