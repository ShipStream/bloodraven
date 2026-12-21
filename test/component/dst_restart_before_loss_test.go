package component

import (
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
)

// The shape of DST trial 5195 of a `make dst` campaign on origin/main
// (GhostPodPromoted), pinned. The operator restarts while dc1 is the
// healthy primary of a group that has never failed over. Right after,
// dc1's pod is replaced while the old pod keeps running writable on a node
// cut off from the operator, so the restarted process never hears dc1
// answer: it has no failover target and saw no site writable. On main the
// trial promoted at detection, without the fence gate, because main's DST
// restarted the operator without the production status restore; the
// production restore gated dc1 there through the last active site
// (status.activeSite), so the finding was the model's (internal/dst
// TestPlainRestart_RestoresTheStatusAuthority). This pins the production
// side: the restarted process knows dc1 from status (the last active site
// and status.fenceGate.lastPrimary) and as a promotable unreachable site,
// and the failover waits until dc1 can be proven fenced: the lease bound
// from the restart, as nothing of dc1 was heard since. Without those
// inputs it promotes about 6s after the start.
func TestDSTRegression_RestartBeforeThePrimaryIsLostGatesIt(t *testing.T) {
	var mu sync.Mutex
	fg := durableTestGroup(nil)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	dc1 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-a"}
	dc2 := &mockMySQL{readOnly: true, hostname: "mysql-dc2-a"}

	// The first process sees dc1 primary, publishes its status and stops.
	p1 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	p1.pollN(3)
	mu.Lock()
	recorded := fg.Status.FenceGate != nil && fg.Status.FenceGate.LastPrimary != nil && fg.Status.FenceGate.LastPrimary.Site == "dc1"
	failedOver := fg.Status.LastFailover != nil
	mu.Unlock()
	if !recorded || failedOver {
		t.Fatalf("setup: want dc1 recorded as the last primary of a group that never failed over, got fenceGate %+v, lastFailover %v",
			fg.Status.FenceGate, failedOver)
	}
	p1.tm.Stop()

	// dc1 answers the restarted operator nothing, ever: its old pod is cut
	// off, and the replacement is not up.
	dc1.setError(errDown)
	restart := clk.Now()
	p2 := gateProcess(t, dc1, dc2, clk, fg, &mu, false)
	for clk.Now().Before(leaseBoundAfter(restart).Add(-2 * time.Second)) {
		if tickWithWitness(p2, 1) {
			t.Fatalf("the restarted operator promoted dc2 %s after its start, before dc1 could be proven fenced", clk.Now().Sub(restart))
		}
	}
	if !tickWithWitness(p2, 15) {
		t.Fatal("the restarted operator never promoted dc2 once dc1's lease bound passed")
	}
}
