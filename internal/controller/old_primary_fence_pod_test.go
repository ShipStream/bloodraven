package controller

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// Fence protocol 3 (issue #389): the gate proves the old primary's fence
// from evidence bound to its pods.

// podReport is one protocol 3 /active-site request from pod of site.
type podReport struct {
	site        string
	pod         string
	protocol    int
	state       sidecar.FenceState
	ageMs       int64
	token       string
	terminating bool
	peers       []sidecar.PeerFenceReport
	// reachableFor is the sidecar's run of answered requests (default an
	// hour); sinceStart: that run began when its process started.
	reachableFor time.Duration
	sinceStart   bool
}

func (r podReport) ask(tm *TopologyManager) sidecar.ActiveSiteAnswer {
	protocol := r.protocol
	if protocol == 0 {
		protocol = sidecar.FenceProtocol
	}
	reachableFor := r.reachableFor
	if reachableFor == 0 {
		reachableFor = time.Hour
	}
	return tm.SidecarActiveSite(&sidecar.SidecarReport{
		Site:                r.site,
		Protocol:            protocol,
		ReachableSinceStart: r.sinceStart,
		ReachableForMs:      reachableFor.Milliseconds(),
		Fence:               sidecar.FenceReport{State: r.state, AgeMs: r.ageMs},
		Peers:               r.peers,
		Pod:                 r.pod,
		DemoteToken:         r.token,
		Terminating:         r.terminating,
	})
}

// currentToken is the published demotion's token, as dc2's sidecar learns
// it.
func currentToken(t *testing.T, tm *TopologyManager) string {
	t.Helper()
	a := podReport{site: "dc2", pod: "mysql-dc2-0", state: sidecar.FenceStateReadOnly}.ask(tm)
	if a.Demote != "dc1" || a.DemoteToken == "" {
		t.Fatalf("answer %+v does not demote dc1 with a token", a)
	}
	return a.DemoteToken
}

const (
	oldPod = "mysql-dc1-old"
	newPod = "mysql-dc1-new"
)

func TestFenceGate_PodProof(t *testing.T) {
	type step func(t *testing.T, tm *TopologyManager, token string)
	report := func(r podReport) step {
		return func(_ *testing.T, tm *TopologyManager, _ string) { r.ask(tm) }
	}
	withToken := func(r podReport) step {
		return func(_ *testing.T, tm *TopologyManager, token string) { r.token = token; r.ask(tm) }
	}
	advance := func(d time.Duration) step {
		return func(_ *testing.T, tm *TopologyManager, _ string) {
			tm.clock.(interface{ Advance(time.Duration) }).Advance(d)
		}
	}
	terminated := func(pod string) podReport {
		return podReport{site: "dc1", pod: pod, state: sidecar.FenceStateAbsent, terminating: true}
	}
	fenced := func(pod string) podReport {
		return podReport{site: "dc1", pod: pod, state: sidecar.FenceStateFenced}
	}
	relay := func(pod string, s sidecar.FenceState) podReport {
		return podReport{site: "dc2", pod: "mysql-dc2-0", state: sidecar.FenceStateReadOnly,
			peers: []sidecar.PeerFenceReport{{Site: "dc1", Pod: pod, Fence: sidecar.FenceReport{State: s}}}}
	}

	cases := []struct {
		name string
		// before runs before dc1 is lost and the demotion published.
		before []step
		steps  []step
		proven bool
		reason string
	}{
		{
			name:   "terminated pod",
			steps:  []step{report(terminated(oldPod))},
			proven: true,
			reason: "its pod " + oldPod + " reported mysqld stopped during its termination",
		},
		{
			name:   "termination reported before the demotion",
			before: []step{report(terminated(oldPod))},
			proven: true,
			reason: "its pod " + oldPod + " reported mysqld stopped during its termination",
		},
		{
			name:   "killed during termination",
			steps:  []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, terminating: true})},
			proven: true,
		},
		{
			name:  "terminating but its mysqld still runs",
			steps: []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, terminating: true})},
		},
		{
			name:   "fenced after it learned this demotion",
			steps:  []step{withToken(fenced(oldPod))},
			proven: true,
			reason: "its sidecar on " + oldPod + " fenced it after the demotion",
		},
		{
			name:  "fenced, no token",
			steps: []step{report(fenced(oldPod))},
		},
		{
			// The site-keyed timestamp rule, bound to the pod.
			name:   "fenced, no token, confirmed after the demotion by the request timeout",
			steps:  []step{advance(3 * time.Second), report(fenced(oldPod))},
			proven: true,
			reason: "its sidecar on " + oldPod + " reports it fenced",
		},
		{
			name:   "a peer relays the pod fenced after the demotion",
			steps:  []step{advance(5 * time.Second), report(relay(oldPod, sidecar.FenceStateFenced))},
			proven: true,
			reason: "its sidecar on " + oldPod + " reports it fenced",
		},
		{
			name:  "a peer relays the pod fenced, possibly before the demotion",
			steps: []step{advance(3 * time.Second), report(relay(oldPod, sidecar.FenceStateFenced))},
		},
		{
			name:  "fenced with a stale token",
			steps: []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, token: "stale.1.1"})},
		},
		{
			name:   "one pod terminated, its replacement fenced on the demotion",
			steps:  []step{report(terminated(oldPod)), withToken(fenced(newPod))},
			proven: true,
			reason: "its sidecar on " + newPod + " fenced it after the demotion; its pod " + oldPod + " reported mysqld stopped during its termination",
		},
		{
			name: "replacement read-only, nothing from it after the demotion",
			steps: []step{report(terminated(oldPod)),
				report(podReport{site: "dc1", pod: newPod, state: sidecar.FenceStateReadOnly})},
		},
		{
			name:  "replacement proves, the old pod is writable",
			steps: []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateWritable}), withToken(fenced(newPod))},
		},
		{
			name:  "replacement proves, the old pod is heard only through a peer",
			steps: []step{report(relay(oldPod, sidecar.FenceStateWritable)), withToken(fenced(newPod))},
		},
		{
			name:  "a peer relays the proven pod writable, confirmed after the proof for certain",
			steps: []step{withToken(fenced(oldPod)), advance(5 * time.Second), report(relay(oldPod, sidecar.FenceStateWritable))},
		},
		{
			// Review O2: the relay may predate the proof by the request
			// timeouts; the proof stands.
			name:   "a peer relays the proven pod writable, possibly from before the proof",
			steps:  []step{withToken(fenced(oldPod)), advance(time.Second), report(relay(oldPod, sidecar.FenceStateWritable))},
			proven: true,
		},
		{
			// Review O2: the pod-kill case. The pod exited; its peer still
			// relays its last state, writable, confirmed before the exit.
			name: "a peer's stale relay of a terminated pod",
			steps: []step{report(terminated(oldPod)), advance(30 * time.Second),
				report(podReport{site: "dc2", pod: "mysql-dc2-0", state: sidecar.FenceStateReadOnly,
					peers: []sidecar.PeerFenceReport{{Site: "dc1", Pod: oldPod, Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable, AgeMs: 31000}}}})},
			proven: true,
		},
		{
			name:   "a peer relays the proven pod fenced",
			steps:  []step{withToken(fenced(oldPod)), advance(time.Second), report(relay(oldPod, sidecar.FenceStateFenced))},
			proven: true,
		},
		{
			name: "a container restart reuses the terminated pod's name",
			steps: []step{report(terminated(oldPod)), advance(3 * time.Second),
				report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateReadOnly})},
		},
		{
			name: "a restarted container that has no state yet",
			steps: []step{report(terminated(oldPod)), advance(3 * time.Second),
				report(podReport{site: "dc1", pod: oldPod})},
		},
		{
			// Review O2: a request sent before the termination report may
			// arrive after it, within the request timeout.
			name: "a non-proving report within the request timeout of the termination",
			steps: []step{report(terminated(oldPod)), advance(time.Second),
				report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateReadOnly})},
			proven: true,
		},
		{
			name: "a protocol 2 sidecar of the site is heard in the window",
			steps: []step{report(terminated(oldPod)),
				report(podReport{site: "dc1", protocol: sidecar.FenceProtocolLease, state: sidecar.FenceStateFenced})},
		},
		{
			name:  "a protocol 3 report without a pod name",
			steps: []step{report(terminated(oldPod)), report(podReport{site: "dc1", state: sidecar.FenceStateFenced})},
		},
		{
			name: "a peer relays the site without a pod name",
			steps: []step{report(terminated(oldPod)), report(podReport{site: "dc2", pod: "mysql-dc2-0", state: sidecar.FenceStateReadOnly,
				peers: []sidecar.PeerFenceReport{{Site: "dc1", Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}}}})},
		},
		{
			name: "a request without a report",
			steps: []step{report(terminated(oldPod)), func(_ *testing.T, tm *TopologyManager, _ string) {
				tm.SidecarActiveSite(nil)
			}},
		},
		{
			// The site-keyed rule would take the replacement's fence for
			// the site's: with protocol 3 pods known it is not applied.
			name: "site-keyed rule not applied once pods are known",
			steps: []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateWritable}), advance(3 * time.Second),
				report(podReport{site: "dc1", pod: newPod, state: sidecar.FenceStateFenced})},
		},
		{
			name: "a pod heard long before the demotion is forgotten",
			before: []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateWritable}),
				func(t *testing.T, tm *TopologyManager, _ string) {
					advance(tm.fenceGateWindow()+time.Minute)(t, tm, "")
				}},
			steps:  []step{withToken(fenced(newPod))},
			proven: true,
		},
		{
			name: "a pod heard within the window before the demotion counts",
			before: []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateWritable}),
				func(t *testing.T, tm *TopologyManager, _ string) {
					advance(tm.fenceGateWindow()-10*time.Second)(t, tm, "")
				}},
			steps: []step{withToken(fenced(newPod))},
		},
		{
			name:  "a failure after the token proof",
			steps: []step{withToken(fenced(oldPod)), advance(time.Second), report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFailed})},
		},
		{
			// Review O3: a pod's failure is lifted by its own later proof.
			name: "a failure, then the pod's termination",
			steps: []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFailed}), advance(3 * time.Second),
				report(terminated(oldPod))},
			proven: true,
		},
		{
			name: "a failure, then the pod's token proof",
			steps: []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFailed}), advance(3 * time.Second),
				withToken(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled})},
			proven: true,
		},
		{
			name: "a failure, then a proof that may predate it",
			steps: []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFailed}), advance(time.Second),
				report(terminated(oldPod))},
		},
		{
			name: "another pod's failure is not lifted by this pod's proof",
			steps: []step{report(podReport{site: "dc1", pod: newPod, state: sidecar.FenceStateFailed}), advance(3 * time.Second),
				report(terminated(oldPod))},
		},
		{
			name:   "a fence older than a later read-only does not prove, a newer one does",
			steps:  []step{report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateReadOnly}), advance(time.Second), withToken(fenced(oldPod))},
			proven: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, _ := newGateTopologyManager(t)
			pollN(tm, 2)
			for _, s := range tc.before {
				s(t, tm, "")
			}
			tm.publishDemotion("dc1", "dc2")
			token := currentToken(t, tm)
			for _, s := range tc.steps {
				s(t, tm, token)
			}
			p := tm.oldPrimaryFenceProof("dc1")
			if p.proven != tc.proven {
				t.Fatalf("proof %+v, want proven=%v", p, tc.proven)
			}
			if tc.reason != "" && p.reason != tc.reason {
				t.Errorf("reason %q, want %q", p.reason, tc.reason)
			}
		})
	}
}

// The answer to a termination report names the pod, so its sidecar stops
// lingering; no other answer does.
func TestFenceGate_AcknowledgesTermination(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	pollN(tm, 2)
	cases := []struct {
		r    podReport
		want string
	}{
		{podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true}, oldPod},
		{podReport{site: "dc1", pod: newPod, state: sidecar.FenceStateKilled, terminating: true}, newPod},
		{podReport{site: "dc1", pod: "p3", state: sidecar.FenceStateFenced, terminating: true}, ""},
		{podReport{site: "dc1", pod: "p4", state: sidecar.FenceStateWritable, terminating: true}, ""},
		{podReport{site: "dc1", pod: "p5", state: sidecar.FenceStateAbsent}, ""},
		{podReport{site: "dc1", state: sidecar.FenceStateAbsent, terminating: true}, ""},
		{podReport{site: "ghost", pod: "p6", state: sidecar.FenceStateAbsent, terminating: true}, ""},
	}
	for _, tc := range cases {
		if got := tc.r.ask(tm).AckTerminated; got != tc.want {
			t.Errorf("report %+v: AckTerminated %q, want %q", tc.r, got, tc.want)
		}
	}
}

// A token is bound to one publication: a proof echoing the token of a
// withdrawn demotion proves nothing about the next one, and every answer
// that demotes carries the current one.
func TestFenceGate_TokenPerPublication(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.publishDemotion("dc1", "dc2")
	first := currentToken(t, tm)
	tm.publishDemotion("dc1", "dc2")
	if got := currentToken(t, tm); got != first {
		t.Fatalf("a refresh changed the token from %q to %q", first, got)
	}
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, token: first}.ask(tm)
	if !tm.oldPrimaryFenceProof("dc1").proven {
		t.Fatal("a fence echoing the current token does not prove it")
	}
	tm.withdrawDemotion("dc1", "test")
	if a := (podReport{site: "dc2", pod: "mysql-dc2-0", state: sidecar.FenceStateReadOnly}).ask(tm); a.Demote != "" || a.DemoteToken != "" {
		t.Fatalf("answer %+v after the withdrawal", a)
	}
	tm.publishDemotion("dc1", "dc2")
	second := currentToken(t, tm)
	if second == first {
		t.Fatal("a new publication reused the token")
	}
	if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
		t.Fatalf("the previous publication's proof proves the new one: %+v", p)
	}
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, token: first}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
		t.Fatalf("the previous publication's token proves the new one: %+v", p)
	}
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, token: second}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("the current token does not prove it: %+v", p)
	}
}

// The pods map stays bounded: pods not heard of in the window are pruned,
// and a site with more pods than tracked turns the pod proof off.
func TestFenceGate_PodTrackingIsBounded(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	for i := 0; i < 2*maxPodsPerSite; i++ {
		podReport{site: "dc1", pod: "p" + string(rune('a'+i%26)) + string(rune('a'+i/26)), state: sidecar.FenceStateReadOnly}.ask(tm)
	}
	tm.fence.mu.Lock()
	n := len(tm.fence.pods["dc1"])
	tm.fence.mu.Unlock()
	if n != maxPodsPerSite {
		t.Fatalf("%d pods tracked, want the bound %d", n, maxPodsPerSite)
	}
	clk.Advance(tm.fenceGateWindow() + time.Minute)
	loseOldPrimary(t, tm, site0, clk)
	currentToken(t, tm)
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true}.ask(tm)
	tm.fence.mu.Lock()
	n = len(tm.fence.pods["dc1"])
	tm.fence.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d pods tracked after the window passed, want 1", n)
	}
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("not proven once the overflow aged out: %+v", p)
	}
}

// The gate's deadline still applies when the pod proof does not hold, and
// a pod that reports itself writable past it blocks, even when another pod
// of the site reported later.
func TestFenceGate_PodWritablePastTheDeadlineBlocks(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	currentToken(t, tm)
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateReadOnly}.ask(tm)
	// Past every deadline, with the emergency path keeping the demotion.
	for i := 0; i < 3; i++ {
		clk.Advance(20 * time.Second)
		tm.publishDemotion("dc1", "dc2")
	}
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateWritable}.ask(tm)
	podReport{site: "dc1", pod: newPod, state: sidecar.FenceStateReadOnly}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); !p.blocked {
		t.Fatalf("proof %+v, want blocked on the old pod's writable report", p)
	}
}

// gtidSpy calls onRead before each GTID read of the wrapped server: the
// catch-up gate starts with one of the fenced old primary.
type gtidSpy struct {
	*mockMySQL
	onRead func()
}

func (s *gtidSpy) GetGtidExecuted(ctx context.Context) (string, error) {
	if s.onRead != nil {
		s.onRead()
	}
	return s.mockMySQL.GetGtidExecuted(ctx)
}

// Issue #389, the pod-gone failover: the old primary's pod reported its
// termination before the operator lost it, so the failover needs no gate
// wait at all.
func TestFenceGate_TerminatedPodFailsOverWithoutWaiting(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	// dc2's sidecar is in touch (review F2-3: a silent peer keeps the pod
	// proof off).
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true}.ask(tm)
	loseSite(site0)
	start := clk.Now()
	for i := 0; i < 5 && !promoted(site1); i++ {
		pollFor(tm, clk, tm.cfg.PollIntervalDuration())
	}
	if !promoted(site1) {
		t.Fatalf("dc2 not promoted within the failure threshold; waited until %s", clk.Now())
	}
	if waited := clk.Now().Sub(start); waited > time.Second {
		t.Errorf("failover took %s of fake time", waited)
	}
}

// The demotion is published as soon as the first probe of an old primary
// tracked Unreachable fails, before the fence write, and only then. When
// the operator's own fence holds, the publication this attempt made is
// withdrawn before the catch-up gate; a sidecar report arriving during the
// catch-up (killed, echoing the withdrawn token) then changes nothing: no
// demotion is served and nothing wakes the gate. A publication an earlier
// attempt made stands (review O4).
func TestExecuteWithOptions_EarlyDemotionAndOwnFenceWithdrawal(t *testing.T) {
	cases := []struct {
		name        string
		probeErr    error
		fenceErr    error
		readOnly    bool
		unreachable bool
		published   bool // a demotion stands from an earlier attempt
		want        []string
		wantPending bool // after the failed probe
	}{
		{name: "probe and fence fail, tracked unreachable", probeErr: errDown, fenceErr: errDown, unreachable: true,
			want: []string{"probeFailed"}, wantPending: true},
		{name: "probe and fence fail, not tracked unreachable", probeErr: errDown, fenceErr: errDown,
			want: []string{"probeFailed"}},
		{name: "probe fails, the fence lands", probeErr: errDown, unreachable: true,
			want: []string{"probeFailed", "fenced", "catchUp"}, wantPending: true},
		{name: "probe answers, the fence lands", unreachable: true, published: true,
			want: []string{"fenced", "catchUp"}},
		{name: "probe answers read-only, the fence fails", fenceErr: errDown, readOnly: true, unreachable: true, published: true,
			want: []string{"fenced", "catchUp"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tm, site0, site1, clk := newGateTopologyManager(t)
			tm.failover.SetCatchUpSleepForSim(func(_ context.Context, d time.Duration) error {
				clk.Advance(d)
				return nil
			})
			pollN(tm, 2)
			if tc.unreachable {
				tm.mu.Lock()
				tm.sites[0].state = state.StateUnreachable
				tm.mu.Unlock()
			}
			var token string
			if tc.published {
				tm.publishDemotion("dc1", "dc2")
				token = currentToken(t, tm)
			}
			site0.mu.Lock()
			site0.err = tc.probeErr
			site0.superReadOnlyErr = tc.fenceErr
			site0.readOnly = tc.readOnly
			site0.mu.Unlock()
			var order []string
			early, fenced := tm.earlyDemotion("dc1", "dc2")
			old := &gtidSpy{mockMySQL: site0, onRead: func() {
				if len(order) > 0 && order[len(order)-1] == "catchUp" {
					return
				}
				order = append(order, "catchUp")
				if tc.published {
					return
				}
				a := podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, token: token}.ask(tm)
				if a.Demote != "" || a.DemoteToken != "" {
					t.Errorf("answer %+v demotes during the catch-up", a)
				}
			}}
			_, _ = tm.failover.ExecuteWithOptions(context.Background(), site1, old, "dc2", FailoverOptions{
				OldPrimarySite: "dc1",
				OnOldPrimaryProbeFailed: func() {
					order = append(order, "probeFailed")
					early()
					got := tm.demotionPending()
					if (got == "dc1") != tc.wantPending {
						t.Errorf("demotion pending %q after the failed probe, want published=%v", got, tc.wantPending)
					}
					if got != "" {
						token = currentToken(t, tm)
					}
				},
				OnOldPrimaryFenced: func() {
					order = append(order, "fenced")
					fenced()
				},
				// Hold an unfenced promotion: only the hooks are under test.
				OldPrimaryFenceGate: func() fenceProof { return fenceProof{reason: "test"} },
			})
			if strings.Join(order, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("hooks %v, want %v", order, tc.want)
			}
			if tc.published {
				if got := tm.demotionPending(); got != "dc1" {
					t.Errorf("demotion pending %q: the own fence withdrew an earlier attempt's publication", got)
				}
			} else if len(tc.want) > 1 {
				if got := tm.demotionPending(); got != "" {
					t.Errorf("demotion of %q still published after the operator's own fence", got)
				}
				select {
				case <-tm.fenceWake:
					t.Error("a report after the withdrawal woke the gate")
				default:
				}
			}
		})
	}
}

// The topology manager withdraws a standing demotion when the old primary
// answers writable after its fence failed (OldPrimaryNotFencedError): it
// keeps its writes, and its sidecar must not fence it.
func TestFenceGate_WithdrawnWhenTheOldPrimaryStaysWritable(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	// dc1 answers again, writable, and refuses the fence write; the
	// topology still tracks it Unreachable, so dc2 is still the candidate.
	site0.mu.Lock()
	site0.err = nil
	site0.readOnly = false
	site0.mu.Unlock()
	// Its sidecar reported a fence, so the gate lets the attempt go on to
	// the operator's own fence.
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, token: currentToken(t, tm)}.ask(tm)
	tm.applyCrossSiteAction(context.Background(), state.EvalCrossSite(tm.observations(), nil))
	if got := tm.demotionPending(); got != "" {
		t.Fatalf("demotion of %q still published after the failover was refused over a writable old primary", got)
	}
}

// A sidecar's proof wakes the waiting failover at once: no poll interval,
// and not the gate's own retry time, which lies at the lease deadline.
func TestFenceGate_WakeDecidesWithoutWaiting(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	token := currentToken(t, tm)
	// A retry armed later for another reason (a failed attempt's backoff)
	// keeps the later bound; the gate's own retry stays the reason.
	tm.mu.Lock()
	tm.crossSiteRetryNotBefore = clk.Now().Add(time.Minute)
	tm.mu.Unlock()
	tm.mu.RLock()
	reason := tm.crossSiteRetryReason
	tm.mu.RUnlock()
	if reason != CrossSiteRetryFenceGate {
		t.Fatalf("retry armed for %q, want the gate's", reason)
	}
	start := clk.Now()
	ctx := context.Background()
	if tm.ServeFenceWakeForSim(ctx) {
		t.Fatal("a wake ran without a proving report")
	}

	// A report that does not prove the fence wakes nothing.
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateReadOnly}.ask(tm)
	if tm.ServeFenceWakeForSim(ctx) || promoted(site1) {
		t.Fatal("a read-only report woke the gate")
	}
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, token: token}.ask(tm)
	if !tm.ServeFenceWakeForSim(ctx) {
		t.Fatal("the proving report did not wake the gate")
	}
	if !promoted(site1) {
		t.Fatal("dc2 not promoted by the woken decision")
	}
	if !clk.Now().Equal(start) {
		t.Errorf("the woken decision ran %s later", clk.Now().Sub(start))
	}
	if got := tm.demotionPending(); got != "" {
		t.Errorf("demotion of %q still pending after the promotion", got)
	}
}

// The wake runs the decision only for a retry the gate armed and once the
// gate proves the fence.
func TestFenceGate_WakeOnlyForTheGate(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	token := currentToken(t, tm)
	// A cooldown armed later is not the gate's retry.
	tm.armCrossSiteRetryForAfter(CrossSiteRetryCooldown, clk.Now().Add(time.Hour))
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, token: token}.ask(tm)
	if tm.ServeFenceWakeForSim(context.Background()) || promoted(site1) {
		t.Fatal("the wake overrode a cooldown retry")
	}
}

// Run takes the wake in its select: the promotion happens with the fake
// clock standing still.
func TestFenceGate_RunWakes(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	token := currentToken(t, tm)
	// Run's first poll ends before the report (reviews O6, F2-5): the
	// baseline is taken before Run starts, and the poll's end is the
	// moment it records lastPollTime, which comes after its cross-site
	// decision. The promotion below is then the wake's, with the fake
	// clock standing still.
	tm.mu.Lock()
	before := tm.pollSeq
	tm.lastPollTime = time.Time{}
	tm.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		tm.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		tm.mu.RLock()
		seq, polled := tm.pollSeq, !tm.lastPollTime.IsZero()
		tm.mu.RUnlock()
		if seq > before && polled {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Run did not poll")
		}
		time.Sleep(time.Millisecond)
	}
	if promoted(site1) {
		t.Fatal("dc2 promoted by Run's first poll, before any proof")
	}
	start := clk.Now()
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true, token: token}.ask(tm)
	for !promoted(site1) {
		if time.Now().After(deadline) {
			t.Fatal("Run did not promote dc2 on the wake")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !clk.Now().Equal(start) {
		t.Errorf("the fake clock moved %s: not the wake's promotion", clk.Now().Sub(start))
	}
}

// Every reason string the pod proof logs names the pods it rests on.
func TestFenceGate_PodProofReasonNamesEveryPod(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	token := currentToken(t, tm)
	podReport{site: "dc1", pod: "b", state: sidecar.FenceStateFenced, token: token}.ask(tm)
	podReport{site: "dc1", pod: "a", state: sidecar.FenceStateAbsent, terminating: true}.ask(tm)
	p := tm.oldPrimaryFenceProof("dc1")
	if !p.proven || !strings.Contains(p.reason, "pod a ") || !strings.Contains(p.reason, "sidecar on b ") || strings.Index(p.reason, "pod a") > strings.Index(p.reason, "on b") {
		t.Fatalf("proof %+v, want both pods in name order", p)
	}
}

// The "served the demotion itself" deadline holds only for pods that were
// served: a demotion served to the replacement says nothing about the old
// pod, which then has the lease deadline.
func TestFenceGate_ServedDeadlinePerPod(t *testing.T) {
	for _, oldHeard := range []bool{false, true} {
		tm, _, _, clk := newGateTopologyManager(t)
		pollN(tm, 2)
		if oldHeard {
			podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateWritable}.ask(tm)
		}
		tm.publishDemotion("dc1", "dc2")
		currentToken(t, tm)
		podReport{site: "dc1", pod: newPod, state: sidecar.FenceStateReadOnly}.ask(tm)
		served := gateTiming.RequestTimeout()*2 + gateTiming.FenceBudget() + fenceGateSlack + gateTiming.CheckInterval
		clk.Advance(served + time.Second)
		tm.publishDemotion("dc1", "dc2")
		p := tm.oldPrimaryFenceProof("dc1")
		if p.proven == oldHeard {
			t.Errorf("old pod heard=%v: proof %+v after the served deadline, want proven=%v", oldHeard, p, !oldHeard)
		}
	}
}

// Wakes come with every proving report (about one a second per sidecar)
// and most change nothing: they must never hold Run's polls back.
func TestFenceGate_WakesDoNotHoldPollsBack(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	seq := func() uint64 {
		tm.mu.RLock()
		defer tm.mu.RUnlock()
		return tm.pollSeq
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		tm.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	deadline := time.Now().Add(10 * time.Second)
	for seq() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("Run did not poll")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	base := tm.cfg.PollIntervalDuration()
	for i := 0; seq() < 2; i++ {
		if i > 40 || time.Now().After(deadline) {
			t.Fatalf("no poll after %d half intervals with a wake in each", i)
		}
		tm.signalFenceWake()
		time.Sleep(5 * time.Millisecond)
		clk.Advance(base / 2)
		time.Sleep(5 * time.Millisecond)
	}
}

// Review O1: the pod proof needs every pod that can run the site's mysqld
// to have been heard of. A manager that started inside the publication's
// window (an operator restart) may not know the old pod, and a peer whose
// sidecar may have told its peers in the window that the operator was down
// may have kept an old pod writable unheard. Either falls back to the
// deadlines.
func TestFenceGate_PodCensus(t *testing.T) {
	cases := []struct {
		name         string
		trackedFor   time.Duration // how long before the publication the manager started
		peerAnswered time.Duration // dc2's sidecar's run of answered requests
		peerSilent   time.Duration // how long dc2's sidecar has not been heard since
		peerNever    bool          // dc2's sidecar was never heard
		peerProtocol int           // dc2's sidecar's protocol (default 3)
		proven       bool
	}{
		{name: "complete", trackedFor: time.Hour, peerAnswered: time.Hour, proven: true},
		{name: "the manager started inside the window", trackedFor: 10 * time.Second, peerAnswered: time.Hour},
		{name: "a peer may have attested inside the window", trackedFor: time.Hour, peerAnswered: 10 * time.Second},
		// Review F2-3: a peer that is not heard may be attesting now.
		{name: "a peer never heard", trackedFor: time.Hour, peerNever: true},
		// Round 4: a peer heard in touch after the old pods' lease ran
		// out (lapse = window start + request timeout + lease) fenced them
		// then, whatever it does after.
		{name: "a peer silent for longer than an attestation lasts, heard after the lease lapse", trackedFor: time.Hour,
			peerAnswered: time.Hour, peerSilent: gateTiming.AttestationTTL() + time.Second, proven: true},
		{name: "a peer silent since before the lease lapse", trackedFor: time.Hour, peerAnswered: time.Hour,
			peerSilent: gateTiming.AttestationTTL() + fenceGateSlack + 2*time.Second},
		{name: "a peer silent for less than an attestation lasts", trackedFor: time.Hour, peerAnswered: time.Hour,
			peerSilent: gateTiming.AttestationTTL() - time.Second, proven: true},
		{name: "a peer that predates protocol 2", trackedFor: time.Hour, peerAnswered: time.Hour, peerProtocol: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			pollN(tm, 2)
			tm.fence.mu.Lock()
			tm.fence.trackingStart = clk.Now().Add(-tc.trackedFor - tc.peerSilent)
			tm.fence.mu.Unlock()
			if !tc.peerNever {
				protocol := tc.peerProtocol
				if protocol == 0 {
					protocol = sidecar.FenceProtocol
				}
				tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Protocol: protocol,
					ReachableForMs: tc.peerAnswered.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}})
				clk.Advance(tc.peerSilent)
			}
			tm.publishDemotion("dc1", "dc2")
			podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true}.ask(tm)
			p := tm.oldPrimaryFenceProof("dc1")
			if p.proven != tc.proven {
				t.Fatalf("proof %+v, want proven=%v", p, tc.proven)
			}
			if !tc.proven && strings.Contains(p.reason, "its pod") {
				t.Errorf("reason %q rests on the pod proof", p.reason)
			}
		})
	}
}

// Review O3: a protocol 3 pod's failure blocks the gate until a later
// proof of the same pod lifts it, and the termination that lifts it is
// acknowledged only then (the sidecar stops reporting once acknowledged).
func TestFenceGate_PodFailureLiftedByItsOwnProof(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.publishDemotion("dc1", "dc2")
	currentToken(t, tm)
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFailed}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); !p.blocked {
		t.Fatalf("proof %+v, want blocked on the pod's failure", p)
	}
	clk.Advance(time.Second)
	if a := (podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, terminating: true}).ask(tm); a.AckTerminated != "" {
		t.Fatalf("a termination that may predate the failure was acknowledged: %+v", a)
	}
	if p := tm.oldPrimaryFenceProof("dc1"); !p.blocked {
		t.Fatalf("proof %+v, want still blocked", p)
	}
	clk.Advance(2 * time.Second)
	if a := (podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, terminating: true}).ask(tm); a.AckTerminated != oldPod {
		t.Fatalf("answer %+v, want the termination acknowledged", a)
	}
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven || !p.mysqldGone {
		t.Fatalf("proof %+v, want proven with mysqld gone", p)
	}
}

// hangingMySQL hangs the failover's old-primary calls (probe, fence write,
// connection kill) until their context ends, like a mysqld that is
// SIGSTOPped or a node that drops packets, and counts them.
type hangingMySQL struct {
	*mockMySQL
	calls atomic.Int32
}

func (h *hangingMySQL) hang(ctx context.Context) error {
	h.calls.Add(1)
	<-ctx.Done()
	return ctx.Err()
}

func (h *hangingMySQL) CheckReadOnly(ctx context.Context) (bool, error) { return false, h.hang(ctx) }
func (h *hangingMySQL) SetSuperReadOnly(ctx context.Context, _ bool) error {
	return h.hang(ctx)
}
func (h *hangingMySQL) KillAppConnections(ctx context.Context) (int, error) { return 0, h.hang(ctx) }

// GetGtidExecuted fails at once: the candidate picker's own-loss witness
// read (readOwnLossWitnesses) asks every other site, bounded by its
// 250ms grace on the manager's clock, which stands still here. It is not
// the failover's old-primary SQL this test is about.
func (h *hangingMySQL) GetGtidExecuted(context.Context) (string, error) {
	return "", errors.New("unreachable")
}

// Review O5: the decision a wake runs on a proof that the old primary's
// mysqld is gone (killed, absent, terminated) does not contact the old
// primary: no probe or fence write that could only wait out its timeout.
// A proof whose mysqld still runs (fenced) keeps the operator's own fence.
func TestFenceGate_GoneProofSkipsTheOldPrimary(t *testing.T) {
	for _, state := range []sidecar.FenceState{sidecar.FenceStateKilled, sidecar.FenceStateFenced} {
		t.Run(string(state), func(t *testing.T) {
			tm, site0, site1, clk := newGateTopologyManager(t)
			loseOldPrimary(t, tm, site0, clk)
			token := currentToken(t, tm)
			hung := &hangingMySQL{mockMySQL: site0}
			tm.sites[0].mysql = hung
			podReport{site: "dc1", pod: oldPod, state: state, token: token}.ask(tm)
			start := time.Now()
			if !tm.ServeFenceWakeForSim(context.Background()) {
				t.Fatal("the proving report did not wake the failover")
			}
			if !promoted(site1) {
				t.Fatal("dc2 not promoted by the woken decision")
			}
			calls := hung.calls.Load()
			if state == sidecar.FenceStateKilled {
				if calls != 0 {
					t.Errorf("the old primary was contacted %d times after its mysqld was proven killed", calls)
				}
				if took := time.Since(start); took > 2*time.Second {
					t.Errorf("the woken decision took %s", took)
				}
			} else if calls == 0 {
				t.Error("a fenced (running) old primary was not sent the operator's own fence")
			}
		})
	}
}

// Review F2-1: a peer's stale relay of a failure the pod's own later proof
// already lifted (and the operator acknowledged) does not block the gate
// again.
func TestFenceGate_StaleRelayedFailureAfterTheProof(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.publishDemotion("dc1", "dc2")
	currentToken(t, tm)
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFailed}.ask(tm)
	failedAt := clk.Now()
	clk.Advance(3 * time.Second)
	if a := (podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, terminating: true}).ask(tm); a.AckTerminated != oldPod {
		t.Fatalf("answer %+v, want the termination acknowledged", a)
	}
	clk.Advance(time.Second)
	// dc2's sidecar relays what it last heard of the old pod: the failure.
	podReport{site: "dc2", pod: "mysql-dc2-0", state: sidecar.FenceStateReadOnly,
		peers: []sidecar.PeerFenceReport{{Site: "dc1", Pod: oldPod,
			Fence: sidecar.FenceReport{State: sidecar.FenceStateFailed, AgeMs: clk.Now().Sub(failedAt).Milliseconds()}}}}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("proof %+v: a stale relayed failure blocked the gate again", p)
	}
	// A failure certainly confirmed after the proof still counts.
	clk.Advance(5 * time.Second)
	podReport{site: "dc2", pod: "mysql-dc2-0", state: sidecar.FenceStateReadOnly,
		peers: []sidecar.PeerFenceReport{{Site: "dc1", Pod: oldPod, Fence: sidecar.FenceReport{State: sidecar.FenceStateFailed}}}}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); !p.blocked {
		t.Fatalf("proof %+v, want blocked on a failure confirmed after the proof", p)
	}
}

// Review F2-2: a proof that mysqld stopped no longer says so once a state
// saying it runs (fenced) was confirmed after it for certain.
func TestFenceGate_GoneOnlyWhileNothingRunsAfter(t *testing.T) {
	cases := []struct {
		name    string
		advance time.Duration
		later   sidecar.FenceState
		gone    bool
	}{
		{name: "nothing after", gone: true},
		// The latest token-bound report is the pod's token proof, and it
		// says fenced: not taken as stopped (the conservative side).
		{name: "fenced, possibly older", advance: time.Second, later: sidecar.FenceStateFenced},
		{name: "fenced, certainly after", advance: 3 * time.Second, later: sidecar.FenceStateFenced},
		{name: "killed again", advance: 3 * time.Second, later: sidecar.FenceStateKilled, gone: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			pollN(tm, 2)
			tm.publishDemotion("dc1", "dc2")
			token := currentToken(t, tm)
			podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, token: token}.ask(tm)
			if tc.later != "" {
				clk.Advance(tc.advance)
				podReport{site: "dc1", pod: oldPod, state: tc.later, token: token}.ask(tm)
			}
			p := tm.oldPrimaryFenceProof("dc1")
			if !p.proven || p.mysqldGone != tc.gone {
				t.Fatalf("proof %+v, want proven with mysqldGone=%v", p, tc.gone)
			}
		})
	}
}

// drainHook runs a function while the candidate drains its relay log,
// between the gate's two checks.
type drainHook struct {
	*mockMySQL
	during func()
}

func (d *drainHook) WaitForRelayLogDrain(ctx context.Context, timeout time.Duration) error {
	if d.during != nil {
		d.during()
	}
	return d.mockMySQL.WaitForRelayLogDrain(ctx, timeout)
}

// Review F2-2: an attempt that left the old primary alone because its
// mysqld was proven stopped stops before promoting when the gate no longer
// says so, before touching the candidate or after the drain; the next
// attempt fences the old primary itself.
func TestExecuteWithOptions_GoneProofRecheckedBeforePromoting(t *testing.T) {
	for _, when := range []string{"before", "afterDrain"} {
		t.Run(when, func(t *testing.T) {
			old := &mockMySQL{}
			loseSite(old)
			cand := &mockMySQL{readOnly: true}
			fc := NewFailoverController(testLogger())
			gone := when == "afterDrain"
			_, err := fc.ExecuteWithOptions(t.Context(), &drainHook{mockMySQL: cand, during: func() { gone = false }}, old, "dc2", FailoverOptions{
				OldPrimarySite:      "dc1",
				OldPrimaryGone:      true,
				OldPrimaryFenceGate: func() fenceProof { return fenceProof{proven: true, mysqldGone: gone} },
			})
			var again *OldPrimaryRunningAgainError
			if !errors.As(err, &again) {
				t.Fatalf("err %v, want an OldPrimaryRunningAgainError", err)
			}
			if !cand.readOnly || cand.stopReplicaCalls != 0 {
				t.Fatal("the candidate was promoted or stopped")
			}
			old.mu.Lock()
			calls := old.superReadOnlyCalls + old.checkReadOnlyCalls
			old.mu.Unlock()
			if calls != 0 {
				t.Errorf("the old primary was contacted %d times", calls)
			}
		})
	}
}

// Review F2-2, end to end: the woken attempt skips the old primary on a
// killed proof; while it drains the candidate the pod reports a fence
// confirmed after the kill (a mysqld that runs again). The attempt stops
// without promoting, and the next one fences the old primary itself.
func TestFenceGate_RunningAgainFallsBackToTheOwnFence(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	token := currentToken(t, tm)
	cand := &drainHook{mockMySQL: site1}
	cand.during = func() {
		cand.during = nil
		clk.Advance(3 * time.Second)
		podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, token: token}.ask(tm)
	}
	tm.sites[1].mysql = cand
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, token: token}.ask(tm)
	site0.mu.Lock()
	fencesBefore := site0.superReadOnlyCalls
	site0.mu.Unlock()
	if !tm.ServeFenceWakeForSim(context.Background()) {
		t.Fatal("the killed report did not wake the failover")
	}
	if promoted(site1) {
		t.Fatal("dc2 promoted although the old pod reported its mysqld running again")
	}
	site0.mu.Lock()
	fences := site0.superReadOnlyCalls
	site0.mu.Unlock()
	if fences != fencesBefore {
		t.Fatal("the attempt on a killed proof sent the old primary a fence write")
	}
	pollFor(tm, clk, tm.cfg.PollIntervalDuration())
	site0.mu.Lock()
	fences = site0.superReadOnlyCalls
	site0.mu.Unlock()
	if fences == fencesBefore {
		t.Fatal("the next attempt did not send the operator's own fence")
	}
	if !promoted(site1) {
		t.Fatal("dc2 not promoted by the next attempt (the fenced proof holds)")
	}
}

// Review round 3: a peer site's pods are judged one by one. A peer pod that
// restarted shortly before the fault (a replacement, or the returning old
// primary) and whose requests have all been answered since its process
// started never attested, so it does not turn the pod proof off; an older
// pod of the peer site that went silent without a termination report may
// still attest, until it ages out of the window; one that reported its
// termination does not.
func TestFenceGate_PodCensusPerPeerPod(t *testing.T) {
	const peerOld, peerNew = "mysql-dc2-old", "mysql-dc2-new"
	type step func(tm *TopologyManager)
	ask := func(r podReport) step { return func(tm *TopologyManager) { r.ask(tm) } }
	advance := func(d time.Duration) step {
		return func(tm *TopologyManager) { tm.clock.(interface{ Advance(time.Duration) }).Advance(d) }
	}
	peer := func(pod string, reachableFor time.Duration, sinceStart bool) podReport {
		return podReport{site: "dc2", pod: pod, state: sidecar.FenceStateReadOnly, reachableFor: reachableFor, sinceStart: sinceStart}
	}
	cases := []struct {
		name   string
		steps  []step
		proven bool
	}{
		{name: "a long-running peer pod", steps: []step{ask(peer(peerOld, time.Hour, false))}, proven: true},
		{name: "a peer pod started 10s ago, every request answered",
			steps: []step{ask(peer(peerNew, 10*time.Second, true))}, proven: true},
		{name: "a peer pod whose run began 10s ago after a failed request",
			steps: []step{ask(peer(peerNew, 10*time.Second, false))}},
		{name: "the replaced peer pod reported its termination",
			steps: []step{ask(podReport{site: "dc2", pod: peerOld, state: sidecar.FenceStateAbsent, terminating: true, reachableFor: time.Hour}),
				advance(10 * time.Second), ask(peer(peerNew, 5*time.Second, true))},
			proven: true},
		{name: "the replaced peer pod may have attested before it terminated",
			steps: []step{ask(peer(peerOld, 2*time.Second, false)),
				ask(podReport{site: "dc2", pod: peerOld, state: sidecar.FenceStateAbsent, terminating: true, reachableFor: 2 * time.Second}),
				advance(10 * time.Second), ask(peer(peerNew, 5*time.Second, true))}},
		// Round 4: the old peer pod was in touch after the lease lapse.
		{name: "the replaced peer pod went silent without a termination report, after the lease lapse",
			steps: []step{ask(peer(peerOld, time.Hour, false)), advance(gateTiming.AttestationTTL() + time.Second),
				ask(peer(peerNew, 5*time.Second, true))},
			proven: true},
		{name: "the replaced peer pod went silent without a termination report, before the lease lapse",
			steps: []step{ask(peer(peerOld, time.Hour, false)), advance(gateTiming.AttestationTTL() + fenceGateSlack + 2*time.Second),
				ask(peer(peerNew, 5*time.Second, true))}},
		{name: "the silent replaced peer pod aged out of the window",
			steps: []step{ask(peer(peerOld, time.Hour, false)), func(tm *TopologyManager) {
				advance(tm.fenceGateWindow() + time.Minute)(tm)
			}, ask(peer(peerNew, 5*time.Second, true))},
			proven: true},
		{name: "a container restart of a peer pod that may have attested before it",
			steps: []step{ask(peer(peerOld, 5*time.Second, false)), advance(3 * time.Second), ask(peer(peerOld, time.Second, true))}},
		// Round 4: the startup safety net's request (sent before the
		// monitor's run is seeded) and the monitor's first one, 6s later.
		{name: "a new peer pod's startup request, then its monitor's",
			steps:  []step{ask(peer(peerNew, time.Millisecond, true)), advance(6 * time.Second), ask(peer(peerNew, time.Millisecond, true))},
			proven: true},
		{name: "the same peer process asking again",
			steps:  []step{ask(peer(peerNew, 10*time.Second, true)), advance(time.Second), ask(peer(peerNew, 11*time.Second, true))},
			proven: true},
		{name: "every peer pod terminated, none in touch",
			steps: []step{ask(podReport{site: "dc2", pod: peerOld, state: sidecar.FenceStateAbsent, terminating: true})}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, _ := newGateTopologyManager(t)
			pollN(tm, 2)
			for _, s := range tc.steps {
				s(tm)
			}
			tm.publishDemotion("dc1", "dc2")
			podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true}.ask(tm)
			p := tm.oldPrimaryFenceProof("dc1")
			if p.proven != tc.proven {
				t.Fatalf("proof %+v, want proven=%v", p, tc.proven)
			}
		})
	}
}

// newGateTopologyManager3 is newGateTopologyManager with a third, read-only
// site (a reader), as in the playground: dc1 primary, dc2 its candidate,
// dc3 a reader.
func newGateTopologyManager3(t *testing.T) (*TopologyManager, []*mockMySQL, *clock.FakeClock) {
	t.Helper()
	dbs := []*mockMySQL{{readOnly: false}, {readOnly: true}, {readOnly: true}}
	cfg := testTopologyConfig()
	cfg.Sites = append(cfg.Sites, SiteTopologyConfig{Name: "dc3", Zone: "lion-dc3", LoadBalancerIP: "3.3.3.3",
		Role: state.SiteRoleReadOnly, TaintSelector: taintSelector("dc3"), Host: "mysql-dc3"})
	cfg.SidecarFence = sidecar.NewFenceTiming(20*time.Second, 5*time.Second, 2)
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	tm := NewTopologyManagerWithClock(cfg, []mysql.Checker{dbs[0], dbs[1], dbs[2]}, NewFailoverControllerWithClock(testLogger(), clk),
		nil, nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), clk)
	tm.failoverCooldown = 0
	tm.fence.trackingStart = clk.Now().Add(-time.Hour)
	return tm, dbs, clk
}

// Round 4, the E2E cascade (scenarios 58 -> 09 -> 12): the candidate site's
// pod was replaced 30s before the old primary's pod is deleted,
// and the new pod's sidecar had a request fail at startup, so its run of
// answered requests began recently: it may have reported the operator down
// then. The reader stayed in touch throughout. The old primary's pod is
// deleted; its sidecar kills the mysqld still shutting down once it learns
// the demotion and reports that during its termination, 1.5s after the
// demotion. The old pod needed every peer to vouch for an outage to stay
// writable past its lease, and the reader never did, so the pod census
// holds and the failover takes the pod proof, not the lease.
func TestFenceGate_CascadeWithARecentlyRestartedPeer(t *testing.T) {
	for _, tc := range []struct {
		name         string
		readerSteady bool
	}{
		{name: "reader steady", readerSteady: true},
		{name: "reader restarted too", readerSteady: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, dbs, clk := newGateTopologyManager3(t)
			pollN(tm, 3)
			// A sidecar whose run of answered requests began at runStart.
			type sc struct {
				r        podReport
				runStart time.Time
			}
			ask := func(s *sc) sidecar.ActiveSiteAnswer {
				r := s.r
				r.reachableFor = clk.Now().Sub(s.runStart)
				if r.reachableFor <= 0 {
					r.reachableFor = time.Millisecond
				}
				return r.ask(tm)
			}
			longAgo := clk.Now().Add(-time.Hour)
			iad := &sc{podReport{site: "dc1", pod: "mysql-dc1-h6kc5", state: sidecar.FenceStateWritable}, longAgo}
			pdx := &sc{podReport{site: "dc2", pod: "mysql-dc2-nmxx2", state: sidecar.FenceStateReadOnly}, longAgo}
			reader := &sc{podReport{site: "dc3", pod: "mysql-dc3-r", state: sidecar.FenceStateReadOnly}, longAgo}
			tick := func(d time.Duration, scs ...*sc) {
				for elapsed := time.Duration(0); elapsed < d; elapsed += 5 * time.Second {
					for _, s := range scs {
						ask(s)
					}
					clk.Advance(5 * time.Second)
					pollN(tm, 1)
				}
			}
			tick(2*time.Minute, iad, pdx, reader)
			// dc2's pod is replaced 30s before the fault: the old one
			// reports its termination, the new one's first request fails
			// (its network is not ready) and its run of answered requests
			// starts 5s after it started.
			podReport{site: "dc2", pod: "mysql-dc2-nmxx2", state: sidecar.FenceStateAbsent, terminating: true}.ask(tm)
			clk.Advance(5 * time.Second)
			pdx = &sc{podReport{site: "dc2", pod: "mysql-dc2-new", state: sidecar.FenceStateReadOnly}, clk.Now()}
			if !tc.readerSteady {
				// The reader's sidecar also lost the operator then.
				reader = &sc{podReport{site: "dc3", pod: "mysql-dc3-r2", state: sidecar.FenceStateReadOnly}, clk.Now()}
			}
			tick(25*time.Second, iad, pdx, reader)

			// dc1's pod is deleted: mysqld refuses the operator, the
			// demotion is published, and 1.5s later its sidecar reports
			// the kill during its termination.
			loseSite(dbs[0])
			var token string
			for i := 0; i < 6 && token == ""; i++ {
				clk.Advance(tm.cfg.PollIntervalDuration())
				pollN(tm, 1)
				token = ask(pdx).DemoteToken
				ask(reader)
			}
			if token == "" {
				t.Fatal("no demotion published")
			}
			clk.Advance(1500 * time.Millisecond)
			podReport{site: "dc1", pod: "mysql-dc1-h6kc5", state: sidecar.FenceStateKilled, terminating: true}.ask(tm)
			p := tm.oldPrimaryFenceProof("dc1")
			if tc.readerSteady {
				if !p.proven || !strings.Contains(p.reason, "mysql-dc1-h6kc5 reported mysqld stopped") {
					t.Fatalf("proof %+v, want the pod proof", p)
				}
				if !tm.ServeFenceWakeForSim(context.Background()) || !promoted(dbs[1]) {
					t.Fatal("dc2 not promoted on the termination report's wake")
				}
				return
			}
			if p.proven {
				t.Fatalf("proof %+v, want a wait: every peer site may have vouched for an outage", p)
			}
			for _, want := range []string{
				"no pod proof: the pod census may be incomplete: no other site shows that it stopped vouching for an operator outage (",
				"dc2: pod mysql-dc2-new may have reported the operator down until ",
				"dc3: pod mysql-dc3-r2 may have reported the operator down until ",
			} {
				if !strings.Contains(p.reason, want) {
					t.Fatalf("reason %q lacks %q", p.reason, want)
				}
			}
		})
	}
}

// Round 4: a peer's attestation lapses during the publication. The only
// peer's run of answered requests began 60s before the demotion (it lost
// the operator then): an old pod it kept writable is fenced an
// AttestationTTL plus the fence budget after that, which has passed when
// the old primary's pod reports its termination. One that began 20s before
// keeps the census open, the wait names it, and it lapses while the
// publication stands.
func TestFenceGate_PeerAttestationLapsesDuringThePublication(t *testing.T) {
	for _, tc := range []struct {
		runAge time.Duration
		proven bool
	}{{runAge: 60 * time.Second, proven: true}, {runAge: 20 * time.Second}} {
		t.Run(tc.runAge.String(), func(t *testing.T) {
			tm, site0, _, clk := newGateTopologyManager(t)
			pollN(tm, 2)
			runStart := clk.Now().Add(-tc.runAge)
			peer := func() {
				podReport{site: "dc2", pod: "mysql-dc2-0", state: sidecar.FenceStateReadOnly, reachableFor: clk.Now().Sub(runStart)}.ask(tm)
			}
			peer()
			loseSite(site0)
			pollFor(tm, clk, 5*tm.cfg.PollIntervalDuration())
			peer()
			podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true}.ask(tm)
			p := tm.oldPrimaryFenceProof("dc1")
			if p.proven != tc.proven {
				t.Fatalf("proof %+v, want proven=%v", p, tc.proven)
			}
			if tc.proven {
				return
			}
			if !strings.Contains(p.reason, "dc2: pod mysql-dc2-0 may have reported the operator down until") {
				t.Fatalf("reason %q does not name dc2's pod", p.reason)
			}
			for i := 0; i < 60 && !p.proven; i++ {
				clk.Advance(time.Second)
				tm.publishDemotion("dc1", "dc2")
				peer()
				p = tm.oldPrimaryFenceProof("dc1")
			}
			if !p.proven || !strings.Contains(p.reason, "reported mysqld stopped") {
				t.Fatalf("proof %+v, want the pod proof once the attestation lapsed", p)
			}
			if lapse := clk.Now().Sub(runStart); lapse > gateTiming.RequestTimeout()+gateTiming.AttestationTTL()+gateTiming.FenceBudget()+fenceGateSlack+2*time.Second {
				t.Errorf("proven %s after the peer's run began, later than its attestation could last", lapse)
			}
		})
	}
}
