package component

import (
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// #391 in a group whose pod names are long (V1): the group and site names
// give its pods names of 63 characters, the most a Deployment's pods have, and
// only the Kubernetes API's listing says that a hostname of that length is a
// whole name. The first operator sees dc1 primary, dc1 self-fences while no
// operator runs, the second writes NoPrimary status and stops, and the third,
// a new process (its gate cold), re-asserts dc1. It used to wedge forever:
// every SQL read of the site counted as a pod that cannot be told apart.
func TestPrimaryReassert_LongGroupNameAfterOperatorOutage(t *testing.T) {
	pod := func(site string) string {
		return ("mysql-a-very-long-failover-group-name-for-tenants-" + site + "-7c9d8f6b5d-")[:58] + "x2p4q"
	}
	var mu sync.Mutex
	fg := durableTestGroup(nil)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	gtid := "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"
	dc1 := &mockMySQL{readOnly: false, hostname: pod("dc1"), gtidExecuted: gtid}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true, hostname: pod("dc2"), gtidExecuted: gtid}
	sidecars := func(h *testHarness, dc1State sidecar.FenceState) {
		listed := []controller.ListedPod{{Name: pod("dc1"), Site: "dc1"}, {Name: pod("dc2"), Site: "dc2"}}
		for site, state := range map[string]sidecar.FenceState{"dc1": dc1State, "dc2": sidecar.FenceStateFenced} {
			h.tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: site, Pod: pod(site), Protocol: sidecar.FenceProtocol,
				ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: state}},
				controller.AuxRequest{Accepted: true, Listed: listed})
		}
	}

	p1 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	for i := 0; i < 3; i++ {
		sidecars(p1, sidecar.FenceStateWritable)
		p1.tick()
	}
	p1.tm.Stop()
	dc1.setRO(true, true) // its sidecar fenced it during the outage
	p2 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	p2.tick()
	p2.tm.Stop()
	mu.Lock()
	active := fg.Status.ActiveSite
	lastPrimary := fg.Status.FenceGate
	mu.Unlock()
	if active != "" {
		t.Fatalf("setup: status.activeSite = %q after the second process, want NoPrimary's blank", active)
	}
	if lastPrimary == nil || lastPrimary.LastPrimary == nil || lastPrimary.LastPrimary.Site != "dc1" || lastPrimary.LastPrimary.Pod != pod("dc1") {
		t.Fatalf("setup: status.fenceGate = %+v, want lastPrimary dc1 on its pod", lastPrimary)
	}

	p3 := gateProcess(t, dc1, dc2, clk, fg, &mu, false)
	start := clk.Now()
	for i := 0; i < 45 && dc1.isReadOnly(); i++ {
		sidecars(p3, sidecar.FenceStateFenced)
		p3.tick()
		if !dc1.isReadOnly() && !dc2.isReadOnly() {
			t.Fatal("two writable sites")
		}
	}
	if dc1.isReadOnly() {
		t.Fatalf("the third operator left the self-fenced last primary fenced %s after its start: NO PRIMARY", clk.Now().Sub(start))
	}
	if !dc2.isReadOnly() {
		t.Fatal("dc2 was made writable")
	}
}
