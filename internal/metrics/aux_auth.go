package metrics

import (
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

// Authentication of sidecar reports on the operator's /active-site
// endpoint (plans/final.md §1). Labels are bounded: never a pod, a token or
// a remote address.

// AuxAuthTotal counts /active-site requests by authentication result:
// result "accepted" with reason "ok" or "remote-mismatch" (the request did
// not come from an IP of the token's pod: SNAT, a mesh, a proxy in
// spec.sidecar.operatorEndpoint; observed, never rejected), or result
// "rejected" with one of the sidecar.RejectReasons.
var AuxAuthTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_aux_auth_total",
	Help: "Sidecar /active-site requests by authentication result (accepted, rejected) and bounded reason.",
}, []string{"result", "reason"})

// AuxTokenReviewDurationSeconds is the latency of the TokenReviews the
// operator sends for /active-site requests (cache misses only).
var AuxTokenReviewDurationSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
	Name:    "bloodraven_aux_tokenreview_duration_seconds",
	Help:    "Latency of TokenReviews of sidecar aux tokens (cache misses only).",
	Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
})

// AuxAuthReady is 1 while the operator's authentication capability probe
// passes (SelfSubjectAccessReview for tokenreviews, and a TokenReview of
// the operator's own aux-audience token), 0 while it fails. While it is 0
// and the token caches are cold, an emergency failover that needs sidecar
// evidence waits. Only the leader runs the probe: the series exists once
// its first round has finished, so a standby replica (or a leader before
// its first round) exports none rather than a 0 that would alert. Set it
// with AuxAuthReady.WithLabelValues().
var AuxAuthReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_aux_auth_ready",
	Help: "1 while the operator can authenticate sidecar reports (capability probe passes), 0 while it cannot. Exported by the leader only, after its first probe round.",
}, nil)

// AuxAuthCanarySlow is 1 while the capability probe's latest canary
// TokenReview answered successfully but slower than a sidecar report's
// review may take (1s), 0 otherwise. One slow round only sets it; two in a
// row also set AuxAuthReady to 0. Leader only, like AuxAuthReady.
var AuxAuthCanarySlow = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_aux_auth_canary_slow",
	Help: "1 while the operator's latest canary TokenReview answered successfully but slower than the 1s a sidecar report's review may take. Exported by the leader only, after its first probe round.",
}, nil)

// AuxAuthProbeDurationSeconds is the duration of each capability probe
// round.
var AuxAuthProbeDurationSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
	Name:    "bloodraven_aux_auth_probe_duration_seconds",
	Help:    "Duration of each aux authentication capability probe round.",
	Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
})

// AuxTokenCacheEntries is how many entries each of the verifier's token
// caches holds: "bound" (identities bound to a pod of a managed group, at
// most 4096; a full one caches no further token, so its pods' requests
// each cost a TokenReview and a TokenReview fault hits them at once),
// "unbound" (reviewed identities not bound to a group pod yet, at most 512,
// the oldest evicted first) and "negative" (definitive review failures, at
// most 1024, for 10s each).
var AuxTokenCacheEntries = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_aux_token_cache_entries",
	Help: "Entries in the operator's aux token caches: bound (at most 4096), unbound (at most 512) and negative (at most 1024).",
}, []string{"cache"})

// FenceGateUnauthenticatedPods is, per group, how many listed pods carry
// the aux token projection and sent no accepted report for longer than
// the grace: their sidecars' evidence does not count.
var FenceGateUnauthenticatedPods = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_fence_gate_unauthenticated_pods",
	Help: "Pods of the group with the aux token projection whose sidecar sent no accepted /active-site report for longer than the grace.",
}, []string{"namespace", "name"})

// AuxPodIPSignalAvailable is, per group, 1 while the group's accepted
// /active-site requests come from their pods' own IPs, 0 when at least
// 90% of them in the last five minutes did not (SNAT, a mesh, a proxy):
// during an authentication fault the group's unverified pods then count
// as legacy, because a forged report cannot be told apart.
var AuxPodIPSignalAvailable = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_aux_pod_ip_signal_available",
	Help: "1 while the group's sidecar requests arrive from their pods' own IPs, 0 when they arrive through SNAT, a mesh or a proxy.",
}, []string{"namespace", "name"})

// registerAuxAuthMetrics registers the aux authentication metrics
// (Register).
func registerAuxAuthMetrics(reg prometheus.Registerer) {
	reg.MustRegister(AuxAuthTotal, AuxTokenReviewDurationSeconds, AuxAuthReady, AuxAuthCanarySlow, AuxAuthProbeDurationSeconds,
		AuxTokenCacheEntries, FenceGateUnauthenticatedPods, AuxPodIPSignalAvailable)
}

// DeleteAuxAuthGroupMetrics deletes a deleted group's aux authentication
// series.
func DeleteAuxAuthGroupMetrics(namespace, name string) {
	FenceGateUnauthenticatedPods.DeleteLabelValues(namespace, name)
	AuxPodIPSignalAvailable.DeleteLabelValues(namespace, name)
}

// deleteAuxAuthFenceGateGroup is DeleteAuxAuthGroupMetrics for a fence
// gate group label fg ("namespace/name", DeleteFenceGateGroup).
func deleteAuxAuthFenceGateGroup(fg string) {
	if ns, name, ok := strings.Cut(fg, "/"); ok {
		DeleteAuxAuthGroupMetrics(ns, name)
	}
}
