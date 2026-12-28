package scenarios

import (
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The playground defaults of spec.sidecar (the operator's
// defaultSidecarLeaseTimeout and defaultSidecarPeerCheckInterval).
const (
	defaultSidecarLeaseTimeout      = 20 * time.Second
	defaultSidecarPeerCheckInterval = 5 * time.Second
)

// fenceGateSlack is the operator's fence gate slack s (plans/final.md §0,
// controller.fenceGateSlack): clock-rate difference and scheduling over
// one gate.
const fenceGateSlack = 3 * time.Second

// relayLogDrainBound is the emergency promotion's relay log drain bound.
const relayLogDrainBound = 30 * time.Second

// coldClassification is how long a new operator takes to classify every
// site with the default thresholds (failureThreshold x pollInterval). Until
// then its answers are marked initializing, and a sidecar that attested the
// operator's outage goes on attesting it.
const coldClassification = 6 * time.Second

// coldBoundSlack covers the poll and status write after the promotion.
const coldBoundSlack = 10 * time.Second

// fenceGateTiming is the fence timing the operator's gate uses for the
// group (plans/final.md §1, L*, I*, peers*): the elementwise maximum of the
// spec's (clamped as the sidecar clamps it, one peer per other site) and
// the durable ceiling status.fenceGate.sidecarTiming. The timing sidecars
// report themselves can only raise it further, which a cold bound built
// on this one does not cover.
func fenceGateTiming(mfg *v1beta1.MysqlFailoverGroup) sidecar.FenceTiming {
	lease, interval := defaultSidecarLeaseTimeout, defaultSidecarPeerCheckInterval
	if d := mfg.Spec.Sidecar.LeaseTimeout; d != nil {
		lease = d.Duration
	}
	if d := mfg.Spec.Sidecar.PeerCheckInterval; d != nil {
		interval = d.Duration
	}
	t := sidecar.NewFenceTiming(lease, interval, max(len(mfg.Spec.Sites)-1, 0))
	if fg := mfg.Status.FenceGate; fg != nil && fg.SidecarTiming != nil {
		rec := fg.SidecarTiming
		t.LeaseTimeout = max(t.LeaseTimeout, rec.LeaseTimeout.Duration)
		t.CheckInterval = max(t.CheckInterval, rec.PeerCheckInterval.Duration)
		t.Peers = max(t.Peers, int(rec.Peers))
	}
	return t
}

// coldFailoverBound is how long after the operator becomes Available an
// emergency failover (or the re-assert of a replaced primary pod) can take
// at most when the operator starts cold (plans/final.md §7): the gate
// proves nothing from pods it never heard until a witness sidecar, which
// lost the operator during its outage, has been answered by an operator that
// classified the sites (C, then within one check interval I) and its attestations have run out (TTL), or the
// lease of a pod renewed just before the start has (L), whichever is
// later; then the request timeout, the fence budget B and the slack s; then
// the relay log drain, and slack for the poll and status write after the
// promotion. About 99s with the defaults and two sites.
func coldFailoverBound(t sidecar.FenceTiming) time.Duration {
	coverage := max(t.LeaseTimeout, coldClassification+t.CheckInterval+t.AttestationTTL())
	return coverage + t.RequestTimeout() + t.FenceBudget() + fenceGateSlack + relayLogDrainBound + coldBoundSlack
}
