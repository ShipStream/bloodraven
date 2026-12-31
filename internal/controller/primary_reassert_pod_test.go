package controller

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// #391: a self-fenced unique primary is re-asserted after an operator
// outage (plans/final.md §4.5).

// fencedPrimaryAfterOutage is the gate fixture after an operator outage:
// dc1, the unique primary when status was last written, self-fenced
// (super_read_only=1) while the operator was away; dc2 is read-only and
// behind. The manager is restored from that status.
func fencedPrimaryAfterOutage(t *testing.T, activeSite string) (*TopologyManager, *mockMySQL, *mockMySQL, *bytes.Buffer) {
	t.Helper()
	tm, site0, site1, _ := newGateTopologyManager(t)
	site0.mu.Lock()
	site0.readOnly, site0.superReadOnly, site0.gtidExecuted = true, true, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"
	site0.mu.Unlock()
	site1.mu.Lock()
	site1.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-8"
	site1.mu.Unlock()
	var logs bytes.Buffer
	tm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	fg := newTestFG()
	fg.Status.ActiveSite = activeSite
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{Site: "dc1", Pod: gatePod("dc1"), ObservedAt: metav1.Now()}}
	tm.restoreFailoverRecordFrom(fg, types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, tm.logger, nil)
	return tm, site0, site1, &logs
}

// The status the operator wrote before its outage named dc1 active, or
// (written at NoPrimary) named none: either way the fenced last primary is
// made writable again within a few polls, as the same pod.
func TestPrimaryReassert_RestoredActiveSiteLiftedFromFence(t *testing.T) {
	for _, active := range []string{"dc1", ""} {
		t.Run("activeSite="+active, func(t *testing.T) {
			tm, site0, site1, logs := fencedPrimaryAfterOutage(t, active)
			for i := 0; i < 5 && !mockWritable(site0); i++ {
				pollN(tm, 1)
			}
			if !mockWritable(site0) {
				t.Fatalf("dc1 still fenced after 5 polls: NO PRIMARY\n%s", logs.String())
			}
			if mockWritable(site1) {
				t.Fatal("dc2 was made writable too")
			}
			line := ""
			for _, l := range strings.Split(logs.String(), "\n") {
				if strings.Contains(l, "re-asserting fenced promoted primary") {
					line = l
				}
			}
			if !strings.Contains(line, "podCheck=samePod") || !strings.Contains(line, "pod="+gatePod("dc1")) {
				t.Fatalf("re-assert line %q, want pod and podCheck=samePod", line)
			}
			if active == "" && !strings.Contains(line, "authority=lastPrimary") {
				t.Errorf("re-assert line %q, want authority=lastPrimary", line)
			}
		})
	}
}

// F2 under R3: a source a planned run left fenced is lifted only as the
// server the run's fence names; another server is refused, also at boot
// read_only, with the planned failover's message.
func TestPrimaryReassert_PlannedBindingMismatchRefusedUnderR3(t *testing.T) {
	whole := lossUUIDOld + ":1-100"
	for _, sro := range []bool{true, false} {
		f := plannedNamedGroup(t, whole, whole, lossUUIDRe)
		f.site.mockMySQL.mu.Lock()
		f.site.mockMySQL.superReadOnly = sro
		f.site.mockMySQL.mu.Unlock()
		if f.tm.checkPrimaryReassert(context.Background()) || siteWritable(f.site) {
			t.Fatalf("super_read_only=%v: a server other than the run's fence names was lifted", sro)
		}
		if len(f.records(t, "planned failover: the fenced source is not the server the run's fence names; its fence is not lifted")) == 0 {
			t.Fatalf("super_read_only=%v: no F2 refusal logged", sro)
		}
	}
}

// A re-assert of a pod other than the last primary's (its replacement)
// waits until no pod of the site the operator never heard can hold a
// lease, and then lifts it with podCheck=ghostFree.
func TestPrimaryReassert_DifferentPodWaitsForGhostFree(t *testing.T) {
	tm, site0, _, logs := fencedPrimaryAfterOutage(t, "dc1")
	clk := tm.clock.(interface{ Advance(time.Duration) })
	tm.fence.createdAt = tm.clock.Now() // the operator restarted: cold
	site0.mu.Lock()
	site0.hostname = "mysql-dc1-new"
	site0.mu.Unlock()
	clk.Advance(tm.deferredSafetyNetClearBound()) // isolate the longer ghost wait
	for i := 0; i < 10; i++ {
		pollN(tm, 1)
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	}
	if mockWritable(site0) {
		t.Fatal("a pod other than the last primary's was lifted with the unheard pods unbounded")
	}
	if !strings.Contains(logs.String(), "primary re-assert deferred: pods of the site the operator has not heard may still hold a lease") {
		t.Fatalf("no deferral logged:\n%s", logs.String())
	}
	for i := 0; i < 60 && !mockWritable(site0); i++ {
		clk.Advance(time.Second)
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
		pollN(tm, 1)
	}
	if !mockWritable(site0) {
		t.Fatal("the replacement pod was never lifted once the unheard pods were bounded")
	}
	if !strings.Contains(logs.String(), "podCheck=ghostFree") {
		t.Fatalf("re-assert not logged with podCheck=ghostFree:\n%s", logs.String())
	}
}

// mockWritable reports whether m answers read_only=0.
func mockWritable(m *mockMySQL) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.readOnly
}
