package controller

import (
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The gate's side of authenticated /active-site reports: only an accepted
// report is evidence; of an unaccepted request the gate keeps capability
// signals a request cannot fake from outside the group.

func auxReport(site, pod string, protocol int, state sidecar.FenceState) *sidecar.SidecarReport {
	return &sidecar.SidecarReport{Site: site, Pod: pod, Protocol: protocol, ReachableForMs: time.Hour.Milliseconds(),
		Fence: sidecar.FenceReport{State: state}}
}

// Every caller gets the same answer, marked with whether its report was
// accepted and why not.
func TestAuxGate_AnswerCarriesAcceptance(t *testing.T) {
	cases := []struct {
		name     string
		report   *sidecar.SidecarReport
		req      AuxRequest
		accepted bool
		reason   string
	}{
		{name: "accepted", report: auxReport("dc2", "mysql-dc2-0", sidecar.FenceProtocol, sidecar.FenceStateReadOnly),
			req: AuxRequest{Accepted: true}, accepted: true},
		{name: "authenticated for a site this group does not run", report: auxReport("dc9", "mysql-dc9-0", sidecar.FenceProtocol, sidecar.FenceStateReadOnly),
			req: AuxRequest{Accepted: true}, reason: sidecar.RejectSiteMismatch},
		{name: "the handler's reason", report: auxReport("dc2", "mysql-dc2-0", sidecar.FenceProtocol, sidecar.FenceStateReadOnly),
			req: AuxRequest{Reason: sidecar.RejectPodMismatch}, reason: sidecar.RejectPodMismatch},
		{name: "no report", req: AuxRequest{}, reason: sidecar.RejectNoReport},
		{name: "unaccepted without a reason", report: auxReport("dc2", "mysql-dc2-0", sidecar.FenceProtocol, sidecar.FenceStateReadOnly),
			req: AuxRequest{}, reason: sidecar.RejectInvalid},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, _ := newGateTopologyManager(t)
			pollN(tm, 2)
			a, ok := tm.AnswerActiveSiteFrom(tc.report, tc.req)
			if !ok {
				t.Fatal("the manager did not answer")
			}
			if a.Accepted != tc.accepted || a.RejectReason != tc.reason {
				t.Fatalf("accepted=%v reason=%q, want accepted=%v reason=%q", a.Accepted, a.RejectReason, tc.accepted, tc.reason)
			}
			if a.ActiveSite != "dc1" || a.Protocol != sidecar.FenceProtocol {
				t.Fatalf("answer %+v, want the same active site and protocol for every caller", a)
			}
		})
	}
}

// An unaccepted report is no evidence: its pod is not heard, not counted
// as authenticated, and an answer that names no pod does not move the
// unheard-pod bound (a relay of it renews nothing:
// TopologySnapshot.Unaccounted). An accepted one does all three.
func TestAuxGate_UnacceptedReportRecordsNothing(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.mu.Lock()
	tm.getSite("dc1").writablePod = ""
	tm.mu.Unlock()
	tm.fence.mu.Lock()
	delete(tm.fence.sqlIdentified, "dc1") // reads that name no pod keep the site named
	tm.fence.mu.Unlock()
	forged := auxReport("dc2", "mysql-dc2-forged", sidecar.FenceProtocol, sidecar.FenceStateReadOnly)
	a, _ := tm.AnswerActiveSiteFrom(forged, AuxRequest{Remote: "10.0.9.9", Reason: sidecar.RejectInvalid})
	if a.ActivePod != "" {
		t.Fatalf("answer names pod %q; the fixture needs an answer that names none", a.ActivePod)
	}
	v := tm.FenceGateView()
	if _, ok := v.Pods["mysql-dc2-forged"]; ok {
		t.Fatal("an unaccepted report put its pod into the gate's view")
	}
	if _, ok := v.AcceptedAgo["mysql-dc2-forged"]; ok {
		t.Fatal("an unaccepted report counted as an accepted protocol 3 report")
	}
	tm.fence.mu.Lock()
	_, unaddressed := tm.fence.unaddressedAt["dc1"]
	tm.fence.mu.Unlock()
	if unaddressed {
		t.Fatal("an unaccepted request moved the unheard-pod bound")
	}

	tm.AnswerActiveSiteFrom(auxReport("dc2", "mysql-dc2-0", sidecar.FenceProtocol, sidecar.FenceStateReadOnly), AuxRequest{Accepted: true})
	v = tm.FenceGateView()
	if !v.Pods["mysql-dc2-0"].Authenticated {
		t.Fatal("an accepted protocol 3 report did not mark its pod authenticated")
	}
	tm.fence.mu.Lock()
	_, unaddressed = tm.fence.unaddressedAt["dc1"]
	tm.fence.mu.Unlock()
	if !unaddressed {
		t.Fatal("an accepted request did not move the unheard-pod bound")
	}
}

// Evidence is stamped with the request's arrival, so a slow TokenReview
// never makes it look fresher; an arrival in the future is now.
func TestAuxGate_ArrivalStampsEvidence(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	r := auxReport("dc2", "mysql-dc2-0", sidecar.FenceProtocol, sidecar.FenceStateReadOnly)
	tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true, Arrival: clk.Now().Add(-900 * time.Millisecond)})
	if got := tm.FenceGateView().AcceptedAgo["mysql-dc2-0"]; got != 900*time.Millisecond {
		t.Fatalf("accepted %s ago, want the arrival's 900ms", got)
	}
	tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true, Arrival: clk.Now().Add(time.Minute)})
	if got := tm.FenceGateView().AcceptedAgo["mysql-dc2-0"]; got != 0 {
		t.Fatalf("accepted %s ago after an arrival in the future, want now", got)
	}
}

// An unaccepted protocol 3 report marks its pod unverifiedModern only when
// it came from an IP of the pod it names; from any other address it is
// recorded nowhere. Its rejection is kept for the signals.
func TestAuxGate_UnverifiedModernOnlyFromTheClaimedPodsIP(t *testing.T) {
	cases := []struct {
		name      string
		remotePod string
		protocol  int
		modern    bool
		rejected  bool
	}{
		{name: "from its own IP", remotePod: "mysql-dc2-0", protocol: sidecar.FenceProtocol, modern: true, rejected: true},
		{name: "from another pod's IP", remotePod: "mysql-dc1-old", protocol: sidecar.FenceProtocol},
		{name: "from outside the group", protocol: sidecar.FenceProtocol},
		{name: "protocol 2 from its own IP", remotePod: "mysql-dc2-0", protocol: sidecar.FenceProtocolLease, rejected: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, _ := newGateTopologyManager(t)
			pollN(tm, 2)
			tm.AnswerActiveSiteFrom(auxReport("dc2", "mysql-dc2-0", tc.protocol, sidecar.FenceStateReadOnly),
				AuxRequest{Remote: "10.244.2.3", RemotePod: tc.remotePod, Reason: sidecar.RejectUnverifiable})
			v := tm.FenceGateView()
			if got := v.Pods["mysql-dc2-0"].UnverifiedModern; got != tc.modern {
				t.Errorf("unverifiedModern = %v, want %v", got, tc.modern)
			}
			if v.Pods["mysql-dc2-0"].Authenticated {
				t.Error("an unaccepted report marked its pod authenticated")
			}
			if _, got := v.Rejected["mysql-dc2-0"]; got != tc.rejected {
				t.Errorf("rejection recorded = %v, want %v", got, tc.rejected)
			}
		})
	}
	t.Run("an accepted report clears the rejection", func(t *testing.T) {
		tm, _, _, _ := newGateTopologyManager(t)
		pollN(tm, 2)
		r := auxReport("dc2", "mysql-dc2-0", sidecar.FenceProtocol, sidecar.FenceStateReadOnly)
		tm.AnswerActiveSiteFrom(r, AuxRequest{Remote: "10.244.2.3", RemotePod: "mysql-dc2-0", Reason: sidecar.RejectUnverifiable})
		tm.AnswerActiveSiteFrom(r, AuxRequest{Remote: "10.244.2.3", RemotePod: "mysql-dc2-0", Accepted: true})
		if _, ok := tm.FenceGateView().Rejected["mysql-dc2-0"]; ok {
			t.Fatal("the rejection outlived an accepted report")
		}
	})
}

// Legacy cadence (clause b): requests without a report from a pod's own IP,
// at least a check interval apart. A request from no pod's IP is recorded
// nowhere.
func TestAuxGate_LegacyCadence(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	poll := AuxRequest{Remote: "10.244.2.3", RemotePod: "mysql-dc2-0", Reason: sidecar.RejectNoReport}
	tm.AnswerActiveSiteFrom(nil, poll)
	tm.AnswerActiveSiteFrom(nil, AuxRequest{Remote: "10.0.9.9", Reason: sidecar.RejectNoReport})
	if got := tm.FenceGateView().LegacyCadencePods; len(got) != 0 {
		t.Fatalf("legacy cadence %v after one request", got)
	}
	clk.Advance(gateTiming.CheckInterval)
	tm.AnswerActiveSiteFrom(nil, poll)
	tm.AnswerActiveSiteFrom(nil, AuxRequest{Remote: "10.0.9.9", Reason: sidecar.RejectNoReport})
	got := tm.FenceGateView().LegacyCadencePods
	if len(got) != 1 || got[0] != "mysql-dc2-0" {
		t.Fatalf("legacy cadence %v, want [mysql-dc2-0]", got)
	}
	clk.Advance(tm.fenceGateWindow() + time.Minute)
	if got := tm.FenceGateView().LegacyCadencePods; len(got) != 0 {
		t.Fatalf("legacy cadence %v after the window", got)
	}
}

// When nearly every accepted request comes from an address that is not an
// IP of its token's pod (SNAT, a mesh), the pod-IP signal is unavailable;
// in-process answers, which have no address, do not count.
func TestAuxGate_RemoteMatchWindow(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	r := auxReport("dc2", "mysql-dc2-0", sidecar.FenceProtocol, sidecar.FenceStateReadOnly)
	for i := 0; i < 20; i++ {
		tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true})
	}
	if !tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("in-process answers made the pod-IP signal unavailable")
	}
	for i := 0; i < remoteMatchMinSamples-1; i++ {
		tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true, Remote: "10.0.0.1"})
	}
	if !tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("unavailable on fewer than the minimum samples")
	}
	tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true, Remote: "10.0.0.1"})
	if tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("available although every accepted request came from another address")
	}
	// Matched requests bring the mismatched share under 90%.
	for i := 0; i < 2; i++ {
		tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true, Remote: "10.244.2.3", RemotePod: "mysql-dc2-0"})
	}
	if !tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("unavailable with 10 of 12 requests mismatched (under 90%)")
	}
	tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true, Remote: "10.0.0.1"})
	for i := 0; i < 20; i++ {
		tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true, Remote: "10.0.0.1"})
	}
	if tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("available with 31 of 33 requests mismatched")
	}
	// An authentication fault stops accepted requests; the samples age out
	// but the network path has not changed, so the established posture
	// stands.
	clk.Advance(remoteMatchBuckets*remoteMatchBucket + time.Minute)
	if tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("available again once the samples aged out, with no accepted request since")
	}
	for i := 0; i < remoteMatchMinSamples-1; i++ {
		tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true, Remote: "10.244.2.3", RemotePod: "mysql-dc2-0"})
	}
	if tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("available again on fewer than the minimum fresh samples")
	}
	// Enough fresh matched requests show the recovery.
	tm.AnswerActiveSiteFrom(r, AuxRequest{Accepted: true, Remote: "10.244.2.3", RemotePod: "mysql-dc2-0"})
	if !tm.FenceGateView().PodIPSignalAvailable {
		t.Fatal("still unavailable after enough fresh requests from the pod's own IP")
	}
}

// The reconciler's legacy evidence holds the gate on the legacy path in
// memory until the group settles, although no status write lands; the
// legacy path still takes a full pod proof early, labelled.
func TestAuxGate_LegacyEvidenceLatchesUntilSettled(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.NoteLegacyEvidence(LegacyEvidence{Evidence: true})
	if !tm.legacyPossible() {
		t.Fatal("legacy evidence did not put the gate on the legacy path")
	}
	tm.NoteLegacyEvidence(LegacyEvidence{})
	if !tm.legacyPossible() {
		t.Fatal("a pass without evidence, before the group settled, cleared the legacy path")
	}

	tm.publishDemotion([]string{"dc1"}, "dc2")
	token := currentToken(t, tm)
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true, token: token}.ask(tm)
	p := tm.oldPrimaryFenceProof("dc1")
	if !p.proven || p.path != legacyPathEarly {
		t.Fatalf("proof %+v, want proven on the labelled early legacy path", p)
	}

	tm.NoteLegacyEvidence(LegacyEvidence{Settled: true})
	if tm.legacyPossible() {
		t.Fatal("the legacy path outlived the group's settle")
	}
}
