package sidecar

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// The pod the operator last observed writable at iad when it is not this
// sidecar's (testPod): the old pod of a replaced primary, or its
// replacement.
const otherIadPod = "orders-iad-5c6d-zyxwv"

// lockedLogBuffer collects a monitor's JSON log lines for assertions.
type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// lines returns every logged record whose msg is msg.
func (b *lockedLogBuffer) lines(t *testing.T, msg string) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if rec["msg"] == msg {
			out = append(out, rec)
		}
	}
	return out
}

// captureMonitorLogs sends the rig's monitor's log to a buffer, through a
// logger that carries the pod as cmd/sidecar's does.
func captureMonitorLogs(r *fenceRig) *lockedLogBuffer {
	b := &lockedLogBuffer{}
	r.fm.logger = productionSidecarLogger(b, r.fm.pod)
	r.fm.opClient.logger = r.fm.logger
	return b
}

// newPodRig is a fence rig whose sidecar knows its pod (testPod), with the
// operator naming iad active and the peer reachable.
func newPodRig(t *testing.T) *fenceRig {
	t.Helper()
	rig := newFenceRig(t)
	rig.fm.WithPod(testPod)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	return rig
}

func activePodIs(site, pod string) *ActiveSiteAnswer {
	return &ActiveSiteAnswer{ActiveSite: site, ActivePod: pod, Protocol: FenceProtocol, Accepted: true}
}

func (r *fenceRig) leaseRenewedAt() time.Time {
	r.fm.mu.Lock()
	defer r.fm.mu.Unlock()
	return r.fm.lastBloodravenOK
}

// A direct answer renews the operator lease only for a sidecar that is not
// a member of the demotion set, and only when it names no active site or
// this site with no pod or this pod.
func TestLease_NonMemberRenewsMemberDoesNot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer *ActiveSiteAnswer
		renews bool
	}{
		{"this site, no pod named", activeIs("iad"), true},
		{"this site and this pod", activePodIs("iad", testPod), true},
		{"no active site", &ActiveSiteAnswer{Protocol: FenceProtocol, Accepted: true}, true},
		{"another site demoted", &ActiveSiteAnswer{ActiveSite: "iad", Demotes: []Demotion{{Site: "pdx", Token: "t1"}}, Protocol: FenceProtocol, Accepted: true}, true},
		{"sole member", &ActiveSiteAnswer{ActiveSite: "iad", Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, Accepted: true}, false},
		{"second member of a set", &ActiveSiteAnswer{Demotes: []Demotion{{Site: "pdx", Token: "t1"}, {Site: "iad", Token: "t2"}}, Protocol: FenceProtocol, Accepted: true}, false},
		{"this site, another pod", activePodIs("iad", otherIadPod), false},
		{"another site", activeIs("pdx"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newPodRig(t)
			rig.db.readOnly, rig.db.superReadOnly = true, true // nothing to fence
			before := rig.leaseRenewedAt()
			rig.setOperator(tc.answer)
			rig.tick()
			renewed := rig.leaseRenewedAt().After(before)
			if renewed != tc.renews {
				t.Fatalf("lease renewed = %v, want %v (answer %+v)", renewed, tc.renews, tc.answer)
			}
		})
	}
}

// #394 item 6: a ghost pod (the old pod of a replaced primary, still
// running) renews its lease through a peer's relayed view, which names its
// site active. The view names the pod the operator observed writable; only
// that pod's lease is renewed.
func TestLease_RelayRenewsOnlyTheActivePod(t *testing.T) {
	relay := func(pod string, demotes []Demotion) *PeerPing {
		age := int64(200)
		return &PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true, View: &TopologySnapshot{
			ActiveSite: "iad", ActivePod: pod, Demotes: demotes, Protocol: FenceProtocol, ObservedAt: time.Unix(0, 0), AgeMs: &age,
		}}
	}
	for _, tc := range []struct {
		name   string
		ping   *PeerPing
		renews bool
	}{
		{"names this pod", relay(testPod, nil), true},
		{"names no pod", relay("", nil), true},
		{"names another pod of this site", relay(otherIadPod, nil), false},
		{"names this pod but demotes this site in a set", relay(testPod, []Demotion{{Site: "dfw", Token: "t1"}, {Site: "iad", Token: "t2"}}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newPodRig(t)
			rig.db.readOnly, rig.db.superReadOnly = true, true // nothing to fence
			rig.setOperator(nil)
			before := rig.leaseRenewedAt()
			rig.setPeer(tc.ping)
			rig.tick()
			renewed := rig.leaseRenewedAt().After(before)
			if renewed != tc.renews {
				t.Fatalf("lease renewed through the relay = %v, want %v", renewed, tc.renews)
			}
		})
	}

	// End to end: a writable ghost that hears its site named active only
	// through a peer that names the other pod fences.
	rig := newPodRig(t)
	rig.tick()
	rig.setOperator(nil)
	rig.setPeer(relay(otherIadPod, nil))
	rig.tick()
	if !rig.db.superReadOnly {
		t.Fatal("a pod the relayed view does not name stayed writable")
	}
}

// A view naming this site active and another pod of it fences this pod at
// once: the operator has seen that pod writable, so this one is a ghost or
// a replacement the operator has not promoted.
func TestFenceReason_ActivePodMismatchFences(t *testing.T) {
	rig := newPodRig(t)
	logs := captureMonitorLogs(rig)
	rig.tick()
	if rig.db.superReadOnly {
		t.Fatal("fenced while the operator names this site with no pod")
	}
	rig.setOperator(activePodIs("iad", testPod))
	rig.tick()
	if rig.db.superReadOnly {
		t.Fatal("fenced while the operator names this pod")
	}

	rig.setOperator(activePodIs("iad", otherIadPod))
	rig.tick()
	if !rig.db.superReadOnly || !rig.fm.IsFenced() {
		t.Fatal("a pod the operator does not name stayed writable")
	}
	got := logs.lines(t, "SELF-FENCING: the operator names another pod of this site active, setting super_read_only=ON")
	if len(got) != 1 {
		t.Fatalf("%d activePodMismatch self-fence lines, want 1", len(got))
	}
	rec := got[0]
	if rec["level"] != "ERROR" || rec["site"] != "iad" || rec["activePod"] != otherIadPod || rec["pod"] != testPod || rec["observedAt"] == nil {
		t.Errorf("self-fence line %+v", rec)
	}

	// The watchdog fences on the same reason between ticks.
	wd := newPodRig(t)
	wdLogs := captureMonitorLogs(wd)
	wd.tick()
	wd.fm.topology.SetView(TopologySnapshot{ActiveSite: "iad", ActivePod: otherIadPod, Protocol: FenceProtocol, ObservedAt: wd.clk.Now()})
	if got := wd.fm.fenceReason(wd.clk.Now()); got != fenceReasonActivePodMismatch {
		t.Fatalf("fenceReason %q, want %q", got, fenceReasonActivePodMismatch)
	}
	wd.fm.WatchdogCheck(context.Background())
	if !wd.db.superReadOnly {
		t.Fatal("the watchdog did not fence a pod the operator does not name")
	}
	lines := wdLogs.lines(t, "SELF-FENCING: watchdog setting super_read_only=ON")
	if len(lines) != 1 || lines[0]["reason"] != "activePodMismatch" {
		t.Fatalf("watchdog lines %+v, want one with reason activePodMismatch", lines)
	}

	// A sidecar that does not know its pod cannot be the one named.
	anon := newFenceRig(t)
	anon.setOperator(activePodIs("iad", otherIadPod))
	anon.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	anon.tick()
	if !anon.db.superReadOnly {
		t.Fatal("a sidecar without a pod name stayed writable under an answer naming a pod")
	}
}

// Membership anywhere in the set demotes this site, whatever else the view
// says.
func TestFenceReason_AnyMembershipDemotes(t *testing.T) {
	for _, demotes := range [][]Demotion{
		{{Site: "iad", Token: "t1"}},
		{{Site: "pdx", Token: "t1"}, {Site: "iad", Token: "t2"}},
		{{Site: "dfw", Token: "t1"}, {Site: "iad", Token: "t2"}, {Site: "pdx", Token: "t3"}},
	} {
		rig := newPodRig(t)
		rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "iad", ActivePod: testPod, Demotes: demotes, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
		if got := rig.fm.fenceReason(rig.clk.Now()); got != fenceReasonDemoted {
			t.Errorf("set %+v: fenceReason %q, want %q", demotes, got, fenceReasonDemoted)
		}
	}
	rig := newPodRig(t)
	rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "iad", ActivePod: testPod, Demotes: []Demotion{{Site: "pdx", Token: "t1"}, {Site: "dfw", Token: "t2"}}, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
	if got := rig.fm.fenceReason(rig.clk.Now()); got != "" {
		t.Errorf("a set without this site: fenceReason %q, want none", got)
	}
}

// A peer whose relayed view lists this site anywhere in the demotion set
// does not attest an operator outage for it.
func TestAttestation_NotGivenWhenPingerIsAMember(t *testing.T) {
	outage := func(demotes []Demotion) *PeerPing {
		age := int64(100)
		return &PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: false, View: &TopologySnapshot{
			Demotes: demotes, Protocol: FenceProtocol, ObservedAt: time.Unix(0, 0), AgeMs: &age,
		}}
	}
	for _, tc := range []struct {
		name     string
		demotes  []Demotion
		attested bool
	}{
		{"no demotion", nil, true},
		{"another site only", []Demotion{{Site: "dfw", Token: "t1"}}, true},
		{"sole member", []Demotion{{Site: "iad", Token: "t1"}}, false},
		{"second member", []Demotion{{Site: "dfw", Token: "t1"}, {Site: "iad", Token: "t2"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newPodRig(t)
			rig.db.readOnly, rig.db.superReadOnly = true, true
			rig.tick()
			rig.setOperator(nil)
			if tc.demotes == nil {
				rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: false})
			} else {
				rig.setPeer(outage(tc.demotes))
			}
			rig.tick()
			rig.fm.mu.Lock()
			attested := !rig.fm.peers[testPeerAddr].attestedAt.IsZero()
			rig.fm.mu.Unlock()
			if attested != tc.attested {
				t.Fatalf("attested = %v, want %v", attested, tc.attested)
			}
		})
	}
}

// startupOperator answers every /active-site request with answer and keeps
// the queries.
type startupOperator struct {
	srv     *httptest.Server
	mu      sync.Mutex
	queries []url.Values
}

func newStartupOperator(t *testing.T, answer ActiveSiteAnswer) *startupOperator {
	t.Helper()
	op := &startupOperator{}
	op.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		op.mu.Lock()
		op.queries = append(op.queries, r.URL.Query())
		op.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(op.srv.Close)
	return op
}

func (op *startupOperator) addr() string { return op.srv.Listener.Addr().String() }

func startupConfig(op *startupOperator, pod string) *Config {
	cfg := safetyNetConfig(op.addr(), "iad")
	cfg.PodName = pod
	return cfg
}

// runStartupSafetyNet runs the startup safety net against answer and
// reports whether it cleared super_read_only, with the server's log.
func runStartupSafetyNet(t *testing.T, answer ActiveSiteAnswer, pod string) (cleared bool, logs *lockedLogBuffer) {
	t.Helper()
	op := newStartupOperator(t, answer)
	logs = &lockedLogBuffer{}
	mock := &mockMysqlQuerier{connectable: true}
	srv := NewServer(mock, ":0", productionSidecarLogger(logs, pod))
	srv.SetTopology(&TopologyCache{})
	if !srv.RunSafetyNet(context.Background(), startupConfig(op, pod)) {
		t.Fatal("the startup safety net did not settle")
	}
	if !mock.setReadOnlyCalled {
		t.Fatal("the startup safety net did not fence first")
	}
	return mock.clearReadOnlyCalled, logs
}

// The deferred safety net on a monitor whose MySQL is super-fenced, with
// answer as the operator's word; reports whether it cleared.
func runDeferredSafetyNet(t *testing.T, answer *ActiveSiteAnswer) (cleared bool, logs *lockedLogBuffer) {
	t.Helper()
	rig := newPodRig(t)
	logs = captureMonitorLogs(rig)
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.fm.WithSafetyNet(rig.db).ArmSafetyNet()
	rig.setOperator(answer)
	rig.tick()
	return rig.db.clears > 0, logs
}

const stayFencedForOtherPod = "safety net: the operator names another pod of this site active, staying fenced"

// The safety net clears super_read_only only for the pod the operator
// names (or any pod of the site when it names none). A replacement pod of
// the active site whose operator names the old pod stays fenced, at
// startup and in the monitor's deferred safety net.
func TestSafetyNet_DoesNotClearForAnotherActivePod(t *testing.T) {
	t.Run("startup", func(t *testing.T) {
		cleared, logs := runStartupSafetyNet(t, *activePodIs("iad", otherIadPod), testPod)
		if cleared {
			t.Fatal("the startup safety net cleared super_read_only for a pod the operator does not name")
		}
		lines := logs.lines(t, stayFencedForOtherPod)
		if len(lines) != 1 || lines[0]["level"] != "INFO" || lines[0]["site"] != "iad" || lines[0]["activePod"] != otherIadPod || lines[0]["pod"] != testPod {
			t.Fatalf("startup lines %+v", lines)
		}
		if cleared, _ := runStartupSafetyNet(t, *activePodIs("iad", otherIadPod), ""); cleared {
			t.Fatal("a sidecar without a pod name cleared under an answer naming a pod")
		}
		if cleared, _ := runStartupSafetyNet(t, *activePodIs("iad", testPod), testPod); !cleared {
			t.Fatal("the startup safety net did not clear for the pod the operator names")
		}
		if cleared, _ := runStartupSafetyNet(t, *activeIs("iad"), testPod); !cleared {
			t.Fatal("the startup safety net did not clear under a site-scoped answer")
		}
	})
	t.Run("monitor", func(t *testing.T) {
		cleared, logs := runDeferredSafetyNet(t, activePodIs("iad", otherIadPod))
		if cleared {
			t.Fatal("the deferred safety net cleared super_read_only for a pod the operator does not name")
		}
		lines := logs.lines(t, stayFencedForOtherPod)
		if len(lines) != 1 || lines[0]["level"] != "INFO" || lines[0]["activePod"] != otherIadPod || lines[0]["pod"] != testPod {
			t.Fatalf("monitor lines %+v", lines)
		}
		if cleared, _ := runDeferredSafetyNet(t, activePodIs("iad", testPod)); !cleared {
			t.Fatal("the deferred safety net did not clear for the pod the operator names")
		}
	})
	t.Run("monitor of a pod that is terminating", func(t *testing.T) {
		rig := newPodRig(t)
		rig.db.readOnly, rig.db.superReadOnly = true, true
		rig.fm.WithSafetyNet(rig.db).ArmSafetyNet()
		rig.setOperator(activePodIs("iad", testPod))
		rig.fm.mu.Lock()
		rig.fm.term.active = true
		rig.fm.mu.Unlock()
		rig.tick()
		if rig.db.clears != 0 {
			t.Fatal("the deferred safety net cleared super_read_only after SIGTERM")
		}
	})
	t.Run("monitor re-checks the cache under the write lock", func(t *testing.T) {
		// The tick's answer names this pod, but a newer view in the cache
		// (the operator watch, between the answer and the write) names
		// another: the clear must not happen.
		rig := newPodRig(t)
		rig.db.readOnly, rig.db.superReadOnly = true, true
		rig.fm.WithSafetyNet(rig.db).ArmSafetyNet()
		rig.fm.operatorAnswered, rig.fm.operatorActiveSite, rig.fm.operatorActivePod = true, "iad", testPod
		rig.fm.operatorAccepted = true
		rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "iad", ActivePod: otherIadPod, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
		if !rig.fm.resolveSafetyNet(context.Background(), true) {
			t.Fatal("resolveSafetyNet handed the tick on")
		}
		if rig.db.clears != 0 {
			t.Fatal("cleared although the cache names another pod")
		}
	})
}

// The safety net never clears super_read_only on a member of the demotion
// set, wherever it stands in the set.
func TestSafetyNet_DoesNotClearForAMember(t *testing.T) {
	set := []Demotion{{Site: "pdx", Token: "t1"}, {Site: "iad", Token: "t2"}}
	answer := ActiveSiteAnswer{ActiveSite: "iad", ActivePod: testPod, Demotes: set, Protocol: FenceProtocol, Accepted: true}
	if cleared, _ := runStartupSafetyNet(t, answer, testPod); cleared {
		t.Fatal("the startup safety net cleared super_read_only on a member of the set")
	}
	if cleared, _ := runDeferredSafetyNet(t, &answer); cleared {
		t.Fatal("the deferred safety net cleared super_read_only on a member of the set")
	}
	// Not a member: cleared.
	other := answer
	other.Demotes = []Demotion{{Site: "pdx", Token: "t1"}}
	if cleared, _ := runStartupSafetyNet(t, other, testPod); !cleared {
		t.Fatal("the startup safety net did not clear on a site the set does not name")
	}
}

// An answer to a request sent before the monitor learned a member of the
// cached set does not shrink the set, even when it must be applied
// because it demotes this site: the member learned since stays, so this
// sidecar keeps relaying it and does not attest an outage for that site.
func TestOperatorWatch_OlderAnswerDoesNotShrinkMembership(t *testing.T) {
	rig := newPodRig(t)
	older := rig.fm.nextViewSeq() // sent before pdx's membership is known
	if !rig.fm.adoptPeerView(TopologySnapshot{Demotes: []Demotion{{Site: "pdx", Token: "tp"}}, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()}) {
		t.Fatal("the relayed demotion of pdx was not adopted")
	}
	rig.clk.Advance(time.Second)
	own := ActiveSiteAnswer{Demotes: []Demotion{{Site: "iad", Token: "ti"}}, Protocol: FenceProtocol, Accepted: true}
	if !rig.fm.applyOperatorAnswer(older, own, rig.clk.Now(), true) {
		t.Fatal("an answer demoting this site was not applied")
	}
	snap := rig.fm.topology.Snapshot()
	if tok, member := snap.DemotionOf("iad"); !member || tok != "ti" {
		t.Fatalf("view %+v does not demote this site with its token", snap)
	}
	if tok, member := snap.DemotionOf("pdx"); !member || tok != "tp" {
		t.Fatalf("view %+v lost pdx's membership to an older answer", snap)
	}
	if ping := rig.fm.PeerPing(); ping.View == nil {
		t.Fatal("nothing relayed")
	} else if _, member := ping.View.DemotionOf("pdx"); !member {
		t.Fatalf("relayed view %+v does not demote pdx", ping.View)
	}

	// A newer answer that drops pdx withdraws it.
	newer := rig.fm.nextViewSeq()
	if !rig.fm.applyOperatorAnswer(newer, own, rig.clk.Now(), false) {
		t.Fatal("a newer answer was not applied")
	}
	if _, member := rig.fm.topology.Snapshot().DemotionOf("pdx"); member {
		t.Fatal("a newer answer could not withdraw pdx's membership")
	}
}

// Rearming after MySQL turned writable drops the stale active-site view,
// but keeps every tokened member of the demotion set, so the sidecar does
// not stop relaying another site's demotion.
func TestRearmKeepsTheDemotionSet(t *testing.T) {
	rig := newPodRig(t)
	rig.fm.topology.SetView(TopologySnapshot{
		ActiveSite: "pdx", ActivePod: "orders-pdx-0",
		Demotes:  []Demotion{{Site: "dfw", Token: "td"}, {Site: "iad", Token: "ti"}},
		Protocol: FenceProtocol, ObservedAt: rig.clk.Now(),
	})
	rig.fm.syncDemotionFromCache()
	rig.clk.Advance(time.Second)
	rig.fm.rearm(0)
	snap := rig.fm.topology.Snapshot()
	if snap.ActiveSite != "" || snap.ActivePod != "" {
		t.Errorf("rearm kept the active-site view: %+v", snap)
	}
	for site, tok := range map[string]string{"dfw": "td", "iad": "ti"} {
		if got, member := snap.DemotionOf(site); !member || got != tok {
			t.Errorf("rearm dropped %s's membership: %+v", site, snap)
		}
	}

	// Nothing to keep: the view is cleared.
	empty := newPodRig(t)
	empty.fm.topology.SetView(TopologySnapshot{ActiveSite: "pdx", Protocol: FenceProtocol, ObservedAt: empty.clk.Now()})
	empty.fm.rearm(0)
	if snap := empty.fm.topology.Snapshot(); snap.ActiveSite != "" || len(snap.Demotes) != 0 {
		t.Errorf("rearm left %+v", snap)
	}
}

// The token a fenced sidecar echoes is the token of its own site's
// membership, not of another member's.
func TestTokenProof_EchoesOwnMembershipToken(t *testing.T) {
	rig := newPodRig(t)
	rig.tick()
	rig.setOperator(&ActiveSiteAnswer{Demotes: []Demotion{{Site: "pdx", Token: "tp"}, {Site: "iad", Token: "ti"}}, Protocol: FenceProtocol, Accepted: true})
	rig.tick()
	rig.fm.WatchdogCheck(context.Background())
	if !rig.db.superReadOnly {
		t.Fatal("the member did not fence")
	}
	if got := rig.fm.Report().DemoteToken; got != "ti" {
		t.Fatalf("report echoes %q, want this site's token %q", got, "ti")
	}

	// A set that does not name this site leaves nothing to echo.
	other := newPodRig(t)
	other.db.readOnly, other.db.superReadOnly = true, true
	other.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Demotes: []Demotion{{Site: "pdx", Token: "tp"}}, Protocol: FenceProtocol, Accepted: true})
	other.tick()
	if got := other.fm.Report().DemoteToken; got != "" {
		t.Fatalf("a non-member echoes %q", got)
	}
}

// Every report carries the fence timing the sidecar runs with: the
// monitor's requests (tick and operator watch) and the startup safety
// net's.
func TestReport_CarriesEffectiveTiming(t *testing.T) {
	rig := newPodRig(t)
	r := rig.fm.Report()
	if r.LeaseTimeoutMs != 20_000 || r.CheckIntervalMs != 5_000 || r.PeerCount != 1 {
		t.Fatalf("report timing lease %dms, interval %dms, peers %d; want 20000, 5000, 1", r.LeaseTimeoutMs, r.CheckIntervalMs, r.PeerCount)
	}
	rig.tick()
	sent := rig.lastReport(t)
	if sent.LeaseTimeoutMs != 20_000 || sent.CheckIntervalMs != 5_000 || sent.PeerCount != 1 {
		t.Fatalf("the tick's request carries %+v", sent)
	}

	// Terminating reports carry it too.
	rig.fm.mu.Lock()
	rig.fm.term.active = true
	rig.fm.mu.Unlock()
	if r := rig.fm.Report(); r.LeaseTimeoutMs != 20_000 || r.CheckIntervalMs != 5_000 || r.PeerCount != 1 {
		t.Fatalf("terminating report timing %+v", r)
	}

	// The startup request reports the monitor's timing.
	op := newStartupOperator(t, *activeIs("pdx"))
	cfg := startupConfig(op, testPod)
	srv := NewServer(&mockMysqlQuerier{connectable: true}, ":0", testLogger())
	srv.SetTopology(&TopologyCache{})
	srv.SetFencing(newPodRig(t).fm)
	srv.RunSafetyNet(context.Background(), cfg)
	op.mu.Lock()
	q := op.queries[0]
	op.mu.Unlock()
	got, ok := ParseSidecarReport(q)
	if !ok || got.LeaseTimeoutMs != 20_000 || got.CheckIntervalMs != 5_000 || got.PeerCount != 1 {
		t.Fatalf("startup report %+v (ok %v)", got, ok)
	}

	// Without a monitor, it reports the configured timing, clamped.
	op2 := newStartupOperator(t, *activeIs("pdx"))
	cfg2 := startupConfig(op2, testPod)
	cfg2.LeaseTimeout, cfg2.PeerCheckInterval = 30*time.Second, 7*time.Second
	cfg2.PeerAddresses = []string{"a:1", "", "b:2"}
	srv2 := NewServer(&mockMysqlQuerier{connectable: true}, ":0", testLogger())
	srv2.RunSafetyNet(context.Background(), cfg2)
	op2.mu.Lock()
	q2 := op2.queries[0]
	op2.mu.Unlock()
	want := NewFenceTiming(30*time.Second, 7*time.Second, 2)
	if got, ok := ParseSidecarReport(q2); !ok || got.LeaseTimeoutMs != want.LeaseTimeout.Milliseconds() || got.CheckIntervalMs != want.CheckInterval.Milliseconds() || got.PeerCount != 2 {
		t.Fatalf("startup report without a monitor %+v (ok %v), want %+v", got, ok, want)
	}
}
