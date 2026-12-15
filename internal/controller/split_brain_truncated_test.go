package controller

import (
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// N2 (V7 for truncated hostnames): a group whose name and site name are long
// enough that MySQL's @@hostname is the pod name truncated to 63
// characters. The split-brain winner's own pod reports Writable under its
// full name; the operator's SQL reads give the truncated name. The winner
// must still be promoted once the loser is fenced: its own pod is not
// "another writable pod of the candidate's site". The loser's truncated
// identity keeps its pod evidence off (residual R8), so its fence is
// proven by the lease, which dc2's sidecar vouches for: the loop runs two
// minutes of the fake clock.
func TestEmergencyFailover_SplitBrainWinnerPromotedWithTruncatedHostnames(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	tm.cfg.SitePriorities = []string{"dc2", "dc1"}
	site0.mu.Lock()
	site0.hostname = untellableHost("dc1")
	site0.mu.Unlock()
	site1.mu.Lock()
	site1.hostname = untellableHost("dc2")
	site1.readOnly, site1.superReadOnly = false, false
	site1.mu.Unlock()
	for i := 0; i < 120 && tm.lastFailoverTarget == ""; i++ {
		if sites := tm.demotionPendingSites(); len(sites) > 0 {
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: untellablePod("dc1"), Protocol: sidecar.FenceProtocol,
				ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced},
				DemoteToken: tokenOf(t, tm, "dc1")})
		}
		tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: untellablePod("dc2"), Protocol: sidecar.FenceProtocol,
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		clk.Advance(time.Second)
		pollN(tm, 1)
	}
	tm.mu.RLock()
	target := tm.lastFailoverTarget
	tm.mu.RUnlock()
	if target != "dc2" {
		t.Fatalf("failover target %q after 120 polls, want the policy's winner dc2 recorded (dc1 writable=%v, dc2 writable=%v)",
			target, mockWritable(site0), mockWritable(site1))
	}
	if mockWritable(site0) {
		t.Fatal("the loser dc1 is still writable")
	}
	if !mockWritable(site1) {
		t.Fatal("the winner dc2 is not writable")
	}
	if a := tm.SidecarActiveSite(nil); a.ActiveSite != "dc2" || (a.ActivePod != "" && a.ActivePod != untellablePod("dc2")) {
		t.Fatalf("answer names %q/%q active, want dc2 on its own pod (or none)", a.ActiveSite, a.ActivePod)
	}
}

// N2: a truncated hostname names a pod only when exactly one tracked pod of
// the site carries its prefix; a full hostname names itself.
func TestNamedPod_TruncatedHostnameNamesOnlyAUniquePrefixMatch(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	report := func(pod string) {
		tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: pod, Protocol: sidecar.FenceProtocol,
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}})
	}
	host := untellableHost("dc2")
	if got := tm.namedPod("dc2", host); got != "" {
		t.Fatalf("namedPod with no tracked pod = %q, want none", got)
	}
	report(untellablePod("dc2"))
	if got := tm.namedPod("dc2", host); got != untellablePod("dc2") {
		t.Fatalf("namedPod with one tracked match = %q, want %q", got, untellablePod("dc2"))
	}
	if got := tm.namedPod("dc2", "mysql-dc2-0"); got != "mysql-dc2-0" {
		t.Fatalf("namedPod of a full hostname = %q, want it unchanged", got)
	}
	report(host + "zzzz") // a second pod with the same 63-character prefix
	if got := tm.namedPod("dc2", host); got != "" {
		t.Fatalf("namedPod with two tracked matches = %q, want none (never conflate two pods)", got)
	}
}

// N2: a split-brain winner whose own pod cannot be named (two tracked pods
// share its truncated hostname) is promoted when exactly one pod of its
// site answers writable, and held when two do.
func TestCandidatePodCheck_UnnamedWinnerAllowsExactlyOneWritablePod(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	ask := func(pod string, st sidecar.FenceState) {
		tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: pod, Protocol: sidecar.FenceProtocol,
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: st}})
	}
	host := untellableHost("dc2")
	ask(untellablePod("dc2"), sidecar.FenceStateWritable)
	ask(host+"zzzz", sidecar.FenceStateReadOnly)
	check := func(selfWritable bool) reassertPodVerdict {
		tm.fence.mu.Lock()
		defer tm.fence.mu.Unlock()
		return tm.candidatePodCheckLocked("dc2", host, "", "", tm.clock.Now(), selfWritable)
	}
	if v := check(true); !v.ok {
		t.Fatalf("winner with one writable pod of its site held: %+v", v)
	}
	if v := check(false); v.ok {
		t.Fatalf("a candidate that is not writable itself skipped the site's writable pod: %+v", v)
	}
	clk.Advance(time.Second)
	ask(host+"zzzz", sidecar.FenceStateWritable)
	if v := check(true); v.ok {
		t.Fatalf("winner promoted while two pods of its site answer writable: %+v", v)
	}
}
