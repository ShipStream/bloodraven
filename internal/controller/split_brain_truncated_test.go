package controller

import (
	"strings"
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
	if a := tm.SidecarActiveSite(nil); a.ActiveSite != "" {
		t.Fatalf("answer names %q/%q active right after a promotion whose pod could not be named", a.ActiveSite, a.ActivePod)
	}
	pollN(tm, 1)
	// A poll reads it writable and cannot say on which pod either: naming
	// the site alone would let its other pods clear their fences.
	if a := tm.SidecarActiveSite(nil); a.ActiveSite != "" && a.ActivePod != untellablePod("dc2") {
		t.Fatalf("answer names %q/%q active, want dc2 on its own pod or no site", a.ActiveSite, a.ActivePod)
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

// Fixed review 2, finding 3: the fallback that takes the one writable pod
// of the winner's site as its own applies only when the winner's own pod
// cannot be named (no hostname, or one that may be truncated). A full
// hostname names its pod for certain, also before that pod's sidecar has
// reported: another tracked pod of the site that answers writable is a
// second writer, and the promotion waits for it.
//
// Fixed review 3, finding 3: the same holds for a truncated hostname that
// no tracked pod carries as a prefix. Truncation keeps the first 63
// characters, so a pod whose name does not start with them is certainly
// another pod; the fallback applies only when the one writable pod carries
// the prefix (namedPodLocked found it ambiguous).
func TestCandidatePodCheck_FullUntrackedSelfPodDoesNotTakeAnotherWritablePod(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: "mysql-dc2-ghost", Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
	check := func(selfPod string) reassertPodVerdict {
		tm.fence.mu.Lock()
		defer tm.fence.mu.Unlock()
		return tm.candidatePodCheckLocked("dc2", selfPod, "", "", tm.clock.Now(), true)
	}
	if v := check("mysql-dc2-0"); v.ok || len(v.otherPods) != 1 || v.otherPods[0] != "mysql-dc2-ghost" {
		t.Fatalf("winner on its full-named, untracked pod mysql-dc2-0 is not held for the writable mysql-dc2-ghost: %+v", v)
	}
	// Its own pod cannot be named: the one writable pod is taken as its own.
	if v := check(""); !v.ok {
		t.Fatalf("winner with no hostname held for the one writable pod of its site: %+v", v)
	}
	if v := check(untellableHost("dc2")); v.ok || len(v.otherPods) != 1 || v.otherPods[0] != "mysql-dc2-ghost" {
		t.Fatalf("winner with a truncated hostname that mysql-dc2-ghost does not start with is not held for that writable pod: %+v", v)
	}
}

// Fixed review 2, finding 4: the prefix resolution of a truncated hostname,
// end to end. The split-brain winner dc2 answers SQL under a truncated
// @@hostname; two pods of dc2 are tracked: its own (named by its sidecar's
// report, which has observed nothing of MySQL yet) and an old pod that
// still answers writable. The truncated hostname resolves to exactly the
// winner's own pod, so the old pod is another writer: the promotion waits
// until it reports its fence. Without the resolution the old pod would be
// taken as the winner's own (the one writable pod of its site), and the
// winner promoted beside it.
func TestEmergencyFailover_SplitBrainWinnerWaitsForAnotherWritablePodWithTruncatedHostname(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	tm.cfg.SitePriorities = []string{"dc2", "dc1"}
	site0.mu.Lock()
	site0.hostname = untellableHost("dc1")
	site0.mu.Unlock()
	site1.mu.Lock()
	site1.hostname = untellableHost("dc2")
	site1.readOnly, site1.superReadOnly = false, false
	site1.mu.Unlock()
	const oldPod = "mysql-dc2-0"
	oldPodState := sidecar.FenceStateWritable
	step := func() {
		if sites := tm.demotionPendingSites(); len(sites) > 0 {
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: untellablePod("dc1"), Protocol: sidecar.FenceProtocol,
				ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced},
				DemoteToken: tokenOf(t, tm, "dc1")})
		}
		// The winner's own pod: its sidecar has observed nothing yet.
		tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: untellablePod("dc2"), Protocol: sidecar.FenceProtocol,
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateUnknown}})
		tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: oldPod, Protocol: sidecar.FenceProtocol,
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: oldPodState}})
		clk.Advance(time.Second)
		pollN(tm, 1)
	}
	recorded := func() string {
		tm.mu.RLock()
		defer tm.mu.RUnlock()
		return tm.lastFailoverTarget
	}
	for i := 0; i < 120 && recorded() == ""; i++ {
		step()
	}
	if got := recorded(); got != "" {
		t.Fatalf("the winner was promoted to %q while the old pod %s of its site answers writable: its truncated hostname was not resolved to its own pod", got, oldPod)
	}
	tm.fence.mu.Lock()
	named := tm.namedPodLocked("dc2", untellableHost("dc2"))
	tm.fence.mu.Unlock()
	if named != untellablePod("dc2") {
		t.Fatalf("setup: the truncated hostname names %q, want the winner's own pod", named)
	}
	oldPodState = sidecar.FenceStateFenced
	for i := 0; i < 120 && recorded() == ""; i++ {
		step()
	}
	if got := recorded(); got != "dc2" {
		t.Fatalf("failover target %q after the old pod fenced, want the policy's winner dc2 (dc1 writable=%v, dc2 writable=%v)",
			got, mockWritable(site0), mockWritable(site1))
	}
}

// A hostname of exactly 63 characters is the whole name of a pod whose
// generated name is that long (the API server truncates the base of a
// generated name to 58 characters), so it names that pod once the API lists
// it for the site, unless another known pod of the site has a longer name
// the kubelet truncates to the same hostname. Without a pod of that very
// name it names none.
func TestSQLPod_SixtyThreeCharacterHostnameNamesTheListedPod(t *testing.T) {
	name := strings.Repeat("m", 58) + "x2p4q"
	tm, _, _, _ := newGateTopologyManager(t)
	now := tm.clock.Now()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if got := tm.sqlPodLocked("dc1", name); got != "" {
		t.Fatalf("named %q before any listing, want none", got)
	}
	if got := tm.sqlPodLocked("dc1", "mysql-short-a"); got != "mysql-short-a" {
		t.Fatalf("a short hostname named %q, want itself", got)
	}
	if got := tm.sqlPodLocked("dc1", name+"z"); got != "" {
		t.Fatalf("a hostname longer than the kubelet's limit named %q", got)
	}
	tm.noteListedLocked([]ListedPod{{Name: name, Site: "dc1"}}, now)
	if got := tm.sqlPodLocked("dc1", name); got != name {
		t.Fatalf("named %q with the pod listed for dc1, want %s", got, name)
	}
	if got := tm.sqlPodLocked("dc2", name); got != "" {
		t.Fatalf("named %q for another site", got)
	}
	tm.noteListedLocked([]ListedPod{{Name: name, Site: "dc1"}, {Name: name + "-long", Site: "dc1"}}, now)
	if got := tm.sqlPodLocked("dc1", name); got != "" {
		t.Fatalf("named %q while a longer listed name truncates to the same hostname, want none", got)
	}
}
