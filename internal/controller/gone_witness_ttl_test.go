package controller

import (
	"context"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Sol-5 (soundness of V9): a witness site with two pods. One runs and
// reaches the operator for long; the other went silent before the old
// primary was lost (cut off from the operator, but alive: it may tell the
// old primary's pod the operator is down) and is deleted a while into the
// failover. Gone from the API, it no longer answers pings, but its last
// attestations hold until its disappearance plus the attestation TTL: the
// old primary may keep its lease until then. The site vouches from there,
// not as if the pod had never existed.
func TestFenceGate_GoneWitnessPodVouchesOnlyAfterItsAttestationsRunOut(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	// The second pod of dc2 last reported now, then went silent.
	tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: "mysql-dc2-cutoff", Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}})
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	var deletedAt time.Time
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{{Site: "dc2", Name: "mysql-dc2-cutoff", UID: "witness-uid"}}})
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{}})
	tm.SetPodGoneLookup(func(_ context.Context, pod string) (bool, error) {
		return pod == "mysql-dc2-cutoff" && !deletedAt.IsZero() && !clk.Now().Before(deletedAt), nil
	})
	loseOldPrimary(t, tm, site0, clk)
	tm.fence.mu.Lock()
	since := memberAddedLocked(tm, "dc1")
	tm.fence.mu.Unlock()
	deletedAt = since.Add(20 * time.Second)
	earliest := deletedAt.Add(gateTiming.AttestationTTL())
	for clk.Now().Before(earliest) {
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
		pollFor(tm, clk, tm.cfg.PollIntervalDuration())
		if promoted(site1) {
			t.Fatalf("dc2 promoted %s after the demotion, before the deleted witness pod's attestations could have run out (%s)",
				clk.Now().Sub(since), earliest.Sub(since))
		}
	}
	for i := 0; i < 200 && !promoted(site1); i++ {
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
		pollFor(tm, clk, tm.cfg.PollIntervalDuration())
	}
	if !promoted(site1) {
		t.Fatalf("dc2 never promoted after the deleted witness pod's attestations ran out (%s after the demotion)", clk.Now().Sub(since))
	}
}
