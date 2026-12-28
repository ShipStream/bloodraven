package controller

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// V1 and V24: pods the gate cannot tell apart (anonymous polls of v1.10.0
// sidecars, 63-character hostnames) no longer make a re-assert, or the
// legacy early exit, impossible.

// untellablePod is site's pod name in a group whose names are long: the
// sidecar reports it in full; MySQL's @@hostname is it truncated to 63
// characters (untellableHost).
func untellablePod(site string) string {
	return "mysql-a-very-long-failover-group-name-for-tenants-" + site + "-7c9d8f6b5d-x2p4q"
}

func untellableHost(site string) string {
	return untellablePod(site)[:maxPodHostnameLen]
}

// reassertLine returns the last re-assert line of logs ("" when none).
func reassertLine(logs string) string {
	line := ""
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, "re-asserting fenced promoted primary") {
			line = l
		}
	}
	return line
}

// fencedTruncatedPrimary is fencedPrimaryAfterOutage in a group whose pod
// hostnames are truncated: lastPrimary names dc1 without a pod (the
// operator never knew it), and every SQL read of either site names none.
func fencedTruncatedPrimary(t *testing.T, legacyPossible bool) (*TopologyManager, *mockMySQL, *mockMySQL, *bytes.Buffer) {
	t.Helper()
	tm, site0, site1, _ := newGateTopologyManager(t)
	tm.cfg.LegacyPossible = legacyPossible
	site0.mu.Lock()
	site0.readOnly, site0.superReadOnly, site0.gtidExecuted = true, true, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"
	site0.hostname = untellableHost("dc1")
	site0.mu.Unlock()
	site1.mu.Lock()
	site1.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-8"
	site1.hostname = untellableHost("dc2")
	site1.mu.Unlock()
	var logs bytes.Buffer
	tm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	fg := newTestFG()
	fg.Status.ActiveSite = "dc1"
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{Site: "dc1", ObservedAt: metav1.Now()}}
	tm.restoreFailoverRecordFrom(fg, types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, tm.logger, nil)
	return tm, site0, site1, &logs
}

// untellableSidecars is one round of the long-named group's sidecar
// requests: dc1's sidecar reports its pod fenced, dc2's its pod read-only,
// each after a long run of answered requests.
func untellableSidecars(tm *TopologyManager) {
	for site, st := range map[string]sidecar.FenceState{"dc1": sidecar.FenceStateFenced, "dc2": sidecar.FenceStateReadOnly} {
		tm.SidecarActiveSite(&sidecar.SidecarReport{
			Site: site, Protocol: sidecar.FenceProtocol, Pod: untellablePod(site),
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: st},
		})
	}
}

// V1: v1.10.0 sidecars of the group poll /active-site with no report at
// all, every check interval, during the whole upgrade window. They are not
// pods of the target site the gate cannot tell apart: the fenced last
// primary is still re-asserted as the same pod.
func TestPrimaryReassert_SamePodLiftedWhileLegacySidecarsPoll(t *testing.T) {
	tm, site0, site1, logs := fencedPrimaryAfterOutage(t, "dc1")
	for i := 0; i < 5 && !mockWritable(site0); i++ {
		tm.SidecarActiveSite(nil)
		pollN(tm, 1)
	}
	if !mockWritable(site0) {
		t.Fatalf("dc1 still fenced after 5 polls while legacy sidecars poll: NO PRIMARY\n%s", logs.String())
	}
	if mockWritable(site1) {
		t.Fatal("dc2 was made writable too")
	}
	if line := reassertLine(logs.String()); !strings.Contains(line, "podCheck=samePod") {
		t.Fatalf("re-assert line %q, want podCheck=samePod", line)
	}
}

// V1 (R8): in a group whose hostnames are truncated, the operator can name
// no pod of the target over SQL. With a warm gate and no legacy sidecar
// possible, the fenced last primary is re-asserted once no pod of the site
// the operator has not heard can hold a lease (podCheck=ghostFree).
func TestPrimaryReassert_TruncatedHostnameReassertedOnGhostFree(t *testing.T) {
	tm, site0, site1, logs := fencedTruncatedPrimary(t, false)
	for i := 0; i < 5 && !mockWritable(site0); i++ {
		untellableSidecars(tm)
		pollN(tm, 1)
	}
	if !mockWritable(site0) {
		t.Fatalf("dc1 still fenced after 5 polls in a group with truncated hostnames: NO PRIMARY\n%s", logs.String())
	}
	if mockWritable(site1) {
		t.Fatal("dc2 was made writable too")
	}
	if line := reassertLine(logs.String()); !strings.Contains(line, "podCheck=ghostFree") {
		t.Fatalf("re-assert line %q, want podCheck=ghostFree", line)
	}
}

// V1 (R7/R8): truncated hostnames while a legacy sidecar is possible: the
// unheard pods are never bounded then, and no pod can be named; the site
// the operator last saw as the unique primary, with no pod known, is
// re-asserted (podCheck=sameSite). Another site is not.
func TestPrimaryReassert_TruncatedHostnameLegacyWindowSameSite(t *testing.T) {
	tm, site0, site1, logs := fencedTruncatedPrimary(t, true)
	for i := 0; i < 5 && !mockWritable(site0); i++ {
		untellableSidecars(tm)
		tm.SidecarActiveSite(nil)
		pollN(tm, 1)
	}
	if !mockWritable(site0) {
		t.Fatalf("dc1 still fenced after 5 polls in the legacy window: NO PRIMARY\n%s", logs.String())
	}
	if mockWritable(site1) {
		t.Fatal("dc2 was made writable too")
	}
	if line := reassertLine(logs.String()); !strings.Contains(line, "podCheck=sameSite") {
		t.Fatalf("re-assert line %q, want podCheck=sameSite", line)
	}

	// The last primary was another site: nothing names dc1's pod, and no
	// bound on its unheard pods holds in the legacy window.
	tm2, s0, _, logs2 := fencedTruncatedPrimary(t, true)
	tm2.mu.Lock()
	tm2.lastPrimarySite = "dc2"
	tm2.mu.Unlock()
	tm2.fence.mu.Lock()
	tm2.fence.writer = lastWriter{site: "dc2", pods: []string{""}}
	tm2.fence.mu.Unlock()
	for i := 0; i < 5; i++ {
		untellableSidecars(tm2)
		pollN(tm2, 1)
	}
	if mockWritable(s0) {
		t.Fatalf("dc1 lifted as sameSite although the last primary was dc2\n%s", logs2.String())
	}
}

// Control (V1): an identified target whose site has another pod heard in
// the window without a standing proof of its fence still defers, legacy
// polls or not.
func TestPrimaryReassert_IdentifiedOtherPodUnprovenStillDefers(t *testing.T) {
	tm, site0, _, logs := fencedPrimaryAfterOutage(t, "dc1")
	for i := 0; i < 5; i++ {
		tm.SidecarActiveSite(nil)
		tm.SidecarActiveSite(&sidecar.SidecarReport{
			Site: "dc1", Protocol: sidecar.FenceProtocol, Pod: "mysql-dc1-other",
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
		})
		pollN(tm, 1)
	}
	if mockWritable(site0) {
		t.Fatalf("dc1 lifted while another of its pods is unproven\n%s", logs.String())
	}
	if !strings.Contains(logs.String(), "primary re-assert deferred: another pod of the site may still be writable") ||
		!strings.Contains(logs.String(), "mysql-dc1-other") {
		t.Fatalf("no deferral naming the other pod:\n%s", logs.String())
	}
}

// V24: while a legacy sidecar is possible, a member whose every heard pod
// echoed its token with a fence is proven early (labelled), even while
// v1.10.0 sidecars of the group poll with no report at all: those polls
// are not pods of the member's site that cannot be told apart.
func TestFenceGate_LegacyEarlyExitWithAnonymousPolls(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.cfg.LegacyPossible = true
	pollN(tm, 2)
	tm.publishDemotion([]string{"dc1"}, "dc2")
	added := memberAdded(tm, "dc1")
	clk.Advance(time.Second)
	tm.SidecarActiveSite(nil)
	tm.SidecarActiveSite(&sidecar.SidecarReport{
		Site: "dc1", Protocol: sidecar.FenceProtocol, Pod: gatePod("dc1"),
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced},
		DemoteToken: tokenOf(t, tm, "dc1"),
	})
	p := tm.oldPrimaryFenceProof("dc1")
	if !p.proven || p.path != legacyPathEarly {
		t.Fatalf("verdict %+v at %s after the demotion, want the labelled early exit", p, clk.Now().Sub(added))
	}
}
