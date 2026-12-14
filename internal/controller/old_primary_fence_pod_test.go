package controller

import (
	"context"
	"errors"
	"fmt"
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
	// hour).
	reachableFor time.Duration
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
		Site:           r.site,
		Protocol:       protocol,
		ReachableForMs: reachableFor.Milliseconds(),
		Fence:          sidecar.FenceReport{State: r.state, AgeMs: r.ageMs},
		Peers:          r.peers,
		Pod:            r.pod,
		DemoteToken:    r.token,
		Terminating:    r.terminating,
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
			steps:  []step{withToken(terminated(oldPod))},
			proven: true,
			reason: "its pod " + oldPod + " reported mysqld stopped during its termination",
		},
		{
			// Round 5: a proof counts only if observed after the
			// demotion; the sidecar, not acknowledged, reports again.
			name:   "termination reported before the demotion",
			before: []step{report(terminated(oldPod))},
		},
		{
			name:   "termination reported before the demotion and again after it",
			before: []step{report(terminated(oldPod))},
			steps:  []step{withToken(terminated(oldPod))},
			proven: true,
			reason: "its pod " + oldPod + " reported mysqld stopped during its termination",
		},
		{
			name:   "killed during termination",
			steps:  []step{withToken(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateKilled, terminating: true})},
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
			steps:  []step{withToken(terminated(oldPod)), withToken(fenced(newPod))},
			proven: true,
			reason: "its sidecar on " + newPod + " fenced it after the demotion; its pod " + oldPod + " reported mysqld stopped during its termination",
		},
		{
			name: "replacement read-only, nothing from it after the demotion",
			steps: []step{withToken(terminated(oldPod)),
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
			steps: []step{withToken(terminated(oldPod)), advance(30 * time.Second),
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
			steps: []step{withToken(terminated(oldPod)), advance(3 * time.Second),
				report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateReadOnly})},
		},
		{
			name: "a restarted container that has no state yet",
			steps: []step{withToken(terminated(oldPod)), advance(3 * time.Second),
				report(podReport{site: "dc1", pod: oldPod})},
		},
		{
			// Review O2: a request sent before the termination report may
			// arrive after it, within the request timeout.
			name: "a non-proving report within the request timeout of the termination",
			steps: []step{withToken(terminated(oldPod)), advance(time.Second),
				report(podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateReadOnly})},
			proven: true,
		},
		{
			name: "a protocol 2 sidecar of the site is heard in the window",
			steps: []step{withToken(terminated(oldPod)),
				report(podReport{site: "dc1", protocol: sidecar.FenceProtocolLease, state: sidecar.FenceStateFenced})},
		},
		{
			name:  "a protocol 3 report without a pod name",
			steps: []step{withToken(terminated(oldPod)), report(podReport{site: "dc1", state: sidecar.FenceStateFenced})},
		},
		{
			name: "a peer relays the site without a pod name",
			steps: []step{withToken(terminated(oldPod)), report(podReport{site: "dc2", pod: "mysql-dc2-0", state: sidecar.FenceStateReadOnly,
				peers: []sidecar.PeerFenceReport{{Site: "dc1", Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}}}})},
		},
		{
			name: "a request without a report",
			steps: []step{withToken(terminated(oldPod)), func(_ *testing.T, tm *TopologyManager, _ string) {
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
				withToken(terminated(oldPod))},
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
				withToken(terminated(oldPod))},
		},
		{
			name: "another pod's failure is not lifted by this pod's proof",
			steps: []step{report(podReport{site: "dc1", pod: newPod, state: sidecar.FenceStateFailed}), advance(3 * time.Second),
				withToken(terminated(oldPod))},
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
// lingering, only when the report counted: a demotion of the pod's site is
// published and the report was observed under it, by echoing its token or
// by having been confirmed after it by the request-timeout margin (review
// 4, item 4). Before that, and for any other report, no answer
// acknowledges, and the sidecar keeps reporting.
func TestFenceGate_AcknowledgesTermination(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	cases := []struct {
		r            podReport
		before, want string // without, and with, the demotion of dc1 (echoing its token)
	}{
		{podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true}, "", oldPod},
		{podReport{site: "dc1", pod: newPod, state: sidecar.FenceStateKilled, terminating: true}, "", newPod},
		{podReport{site: "dc1", pod: "p3", state: sidecar.FenceStateFenced, terminating: true}, "", ""},
		{podReport{site: "dc1", pod: "p4", state: sidecar.FenceStateWritable, terminating: true}, "", ""},
		{podReport{site: "dc1", pod: "p5", state: sidecar.FenceStateAbsent}, "", ""},
		{podReport{site: "dc1", state: sidecar.FenceStateAbsent, terminating: true}, "", ""},
		{podReport{site: "dc2", pod: "p7", state: sidecar.FenceStateAbsent, terminating: true}, "", ""},
		{podReport{site: "ghost", pod: "p6", state: sidecar.FenceStateAbsent, terminating: true}, "", ""},
	}
	for _, tc := range cases {
		if got := tc.r.ask(tm).AckTerminated; got != tc.before {
			t.Errorf("no demotion, report %+v: AckTerminated %q, want %q", tc.r, got, tc.before)
		}
	}
	tm.publishDemotion("dc1", "dc2")
	token := currentToken(t, tm)
	for _, tc := range cases {
		r := tc.r
		r.token = token
		if got := r.ask(tm).AckTerminated; got != tc.want {
			t.Errorf("dc1 demoted, report %+v: AckTerminated %q, want %q", r, got, tc.want)
		}
	}

	// A report in flight when the demotion was published: no token, and
	// confirmed (at its earliest) before the publication. Not counted.
	inFlight := podReport{site: "dc1", pod: "p8", state: sidecar.FenceStateAbsent, terminating: true}
	if got := inFlight.ask(tm).AckTerminated; got != "" {
		t.Errorf("an in-flight report without the token was acknowledged: %q", got)
	}
	if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
		t.Errorf("an in-flight report proved the fence: %+v", p)
	}
	// The same pod's next report, confirmed after the publication by the
	// request timeout, counts without the token (the site-keyed rule).
	clk.Advance(gateTiming.RequestTimeout() + time.Second)
	if got := inFlight.ask(tm).AckTerminated; got != "p8" {
		t.Errorf("a report confirmed after the publication was not acknowledged: %q", got)
	}
	// A token of another publication does not count by itself.
	if got := (podReport{site: "dc1", pod: "p9", state: sidecar.FenceStateAbsent, terminating: true, token: "other.1.1", ageMs: 5000}).ask(tm).AckTerminated; got != "" {
		t.Errorf("a report echoing another publication's token was acknowledged: %q", got)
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
	token := currentToken(t, tm)
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true, token: token}.ask(tm)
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

// Issue #389, the pod-gone failover. The old primary's pod reported its
// termination before the operator lost it; that report proves nothing (it
// was not acknowledged) until the lingering sidecar reports again after
// the demotion, a second later and echoing its token, and then the
// failover goes ahead at once.
func TestFenceGate_TerminatedPodFailsOverOnceItReportsAfterTheDemotion(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	terminated := podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateAbsent, terminating: true}
	if a := terminated.ask(tm); a.AckTerminated != "" {
		t.Fatalf("answer %+v acknowledges a termination with no demotion", a)
	}
	loseSite(site0)
	for i := 0; i < 5 && tm.demotionPending() == ""; i++ {
		pollFor(tm, clk, tm.cfg.PollIntervalDuration())
	}
	if tm.demotionPending() != "dc1" {
		t.Fatal("no demotion of dc1 published")
	}
	if promoted(site1) {
		t.Fatal("dc2 promoted on a termination reported before the demotion")
	}
	// The sidecar's 1s watch learned the demotion and its token, and its
	// termination scan confirmed mysqld gone after that.
	clk.Advance(time.Second)
	terminated.token = currentToken(t, tm)
	if a := terminated.ask(tm); a.AckTerminated != oldPod {
		t.Fatalf("answer %+v, want the termination acknowledged", a)
	}
	if !tm.ServeFenceWakeForSim(context.Background()) || !promoted(site1) {
		t.Fatal("dc2 not promoted on the termination reported after the demotion")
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
	podReport{site: "dc1", pod: "a", state: sidecar.FenceStateAbsent, terminating: true, token: token}.ask(tm)
	p := tm.oldPrimaryFenceProof("dc1")
	if !p.proven || !strings.Contains(p.reason, "pod a ") || !strings.Contains(p.reason, "sidecar on b ") || strings.Index(p.reason, "pod a") > strings.Index(p.reason, "on b") {
		t.Fatalf("proof %+v, want both pods in name order", p)
	}
}

// Review 4, item 1, the lost response. The demotion is published early,
// when the operator's first probe fails; during its own fence write the
// old pod's sidecar asks and is served the demotion, but the answer is
// lost and the sidecar is then cut off. A protocol 3 pod gets no "served"
// deadline: it proves its fence with the token within about a second of
// learning it, and without that proof the gate waits for the lease. A
// protocol 2 site (pods unknown) keeps the served deadline, and for it the
// demotion is not published early (TestFenceGate_NoEarlyDemotionWithUnnamedContacts).
func TestFenceGate_NoServedDeadlineForPods(t *testing.T) {
	served := 2*gateTiming.RequestTimeout() + gateTiming.FenceBudget() + fenceGateSlack + gateTiming.CheckInterval
	lease := gateTiming.RequestTimeout() + gateTiming.LeaseTimeout + gateTiming.FenceBudget() + fenceGateSlack
	for _, protocol := range []int{sidecar.FenceProtocol, sidecar.FenceProtocolLease} {
		t.Run(fmt.Sprintf("protocol %d", protocol), func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			pollN(tm, 2)
			since, _ := tm.publishDemotion("dc1", "dc2")
			currentToken(t, tm)
			// The old pod's request, served the demotion; its answer is lost.
			podReport{site: "dc1", pod: oldPod, protocol: protocol, state: sidecar.FenceStateWritable}.ask(tm)
			step := func(until time.Duration) {
				for clk.Now().Sub(since) < until {
					clk.Advance(time.Second)
					tm.publishDemotion("dc1", "dc2")
					currentToken(t, tm)
				}
			}
			step(served + time.Second)
			p := tm.oldPrimaryFenceProof("dc1")
			if wantServed := protocol < sidecar.FenceProtocolPodEvidence; p.proven != wantServed {
				t.Fatalf("proof %+v %s after the publication, want proven=%v (served deadline only for protocol 2)", p, clk.Now().Sub(since), wantServed)
			}
			step(lease + time.Second)
			if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
				t.Fatalf("proof %+v after the lease deadline, want proven", p)
			}
		})
	}
}

// Review 4, item 1: with a report of the old site that names no pod heard
// recently (protocol 2), the demotion is not published when the first
// probe fails; it is published where main publishes it, after the fence
// write fails, so a request that arrives during the write is not served
// the demotion.
func TestFenceGate_NoEarlyDemotionWithUnnamedContacts(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ask   func(tm *TopologyManager)
		early bool
	}{
		{name: "protocol 3 pod", ask: func(tm *TopologyManager) {
			podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateWritable}.ask(tm)
		}, early: true},
		{name: "protocol 2 sidecar", ask: func(tm *TopologyManager) {
			podReport{site: "dc1", pod: oldPod, protocol: sidecar.FenceProtocolLease, state: sidecar.FenceStateWritable}.ask(tm)
		}},
		{name: "protocol 3 report without a pod", ask: func(tm *TopologyManager) {
			podReport{site: "dc1", state: sidecar.FenceStateWritable}.ask(tm)
		}},
		{name: "a request without a report", ask: func(tm *TopologyManager) { tm.SidecarActiveSite(nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, _ := newGateTopologyManager(t)
			pollN(tm, 2)
			tc.ask(tm)
			tm.mu.Lock()
			tm.sites[0].state = state.StateUnreachable
			tm.mu.Unlock()
			early, _ := tm.earlyDemotion("dc1", "dc2")
			early()
			if got := tm.demotionPending() == "dc1"; got != tc.early {
				t.Fatalf("published after the failed probe: %v, want %v", got, tc.early)
			}
		})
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
	return tm, dbs, clk
}

// Round 5, the E2E cascade (scenarios 58 -> 09 -> 12) after the pod census
// was dropped: three sites, the candidate's pod and the reader's restarted
// recently (their sidecars' runs of answered requests began 20s before the
// fault, after failed requests), which no longer matters. The old
// primary's pod reported its termination before the demotion: that alone
// proves nothing; its sidecar, not acknowledged, reports again a second
// after the demotion, and the failover goes ahead then.
func TestFenceGate_CascadeTerminationReportedAroundTheDemotion(t *testing.T) {
	tm, dbs, clk := newGateTopologyManager3(t)
	pollN(tm, 3)
	recent := clk.Now()
	peers := func() {
		podReport{site: "dc2", pod: "mysql-dc2-new", state: sidecar.FenceStateReadOnly, reachableFor: clk.Now().Sub(recent) + time.Millisecond}.ask(tm)
		podReport{site: "dc3", pod: "mysql-dc3-r2", state: sidecar.FenceStateReadOnly, reachableFor: clk.Now().Sub(recent) + time.Millisecond}.ask(tm)
	}
	for i := 0; i < 4; i++ {
		peers()
		clk.Advance(5 * time.Second)
		pollN(tm, 1)
	}
	iad := podReport{site: "dc1", pod: "mysql-dc1-h6kc5", state: sidecar.FenceStateKilled, terminating: true}
	if a := iad.ask(tm); a.AckTerminated != "" {
		t.Fatalf("answer %+v acknowledges before the demotion", a)
	}
	loseSite(dbs[0])
	for i := 0; i < 6 && tm.demotionPending() == ""; i++ {
		clk.Advance(tm.cfg.PollIntervalDuration())
		pollN(tm, 1)
		peers()
	}
	if tm.demotionPending() != "dc1" {
		t.Fatal("no demotion published")
	}
	p := tm.oldPrimaryFenceProof("dc1")
	if p.proven || !strings.Contains(p.reason, "no pod proof: pod mysql-dc1-h6kc5 reports it killed, not confirmed after the demotion") {
		t.Fatalf("proof %+v, want a wait naming the pod", p)
	}
	clk.Advance(time.Second)
	iad.token = currentToken(t, tm)
	if a := iad.ask(tm); a.AckTerminated != "mysql-dc1-h6kc5" {
		t.Fatalf("answer %+v, want the termination acknowledged", a)
	}
	if !tm.ServeFenceWakeForSim(context.Background()) || !promoted(dbs[1]) {
		t.Fatal("dc2 not promoted on the termination reported after the demotion")
	}
}
