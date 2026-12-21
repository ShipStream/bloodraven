package metrics

import "github.com/prometheus/client_golang/prometheus"

// The emergency promotion's attempt marker (controller/emergency_attempt.go):
// before an emergency promotion clears the candidate's read-only flags it
// records the attempt durably, in an annotation of the group or, when that
// write fails, in a ConfigMap of its own. A promotion whose response and
// confirmation were both lost is then recorded (or proven not to have
// landed) by the next poll, also after an operator restart or a change of
// leader.

// FailoverAttemptUnresolved is 1 while the group holds an attempt marker
// whose outcome the operator could not prove yet (the candidate cannot be
// reached, a session of the attempt is still listed, or its GTID set
// diverged from the recorded watermark), 0 otherwise. While it is 1 the
// candidate is treated as a possible writer: the re-assert of any other
// site is refused and a failover to another site must fence it first.
var FailoverAttemptUnresolved = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_failover_attempt_unresolved",
	Help: "1 while an emergency promotion attempt's outcome is unproven (the candidate is held as a possible writer), else 0.",
}, []string{"namespace", "group"})

// FailoverAttemptResolutionsTotal counts resolved attempt markers by
// outcome: landed (recorded as a failover), notLanded (the clears did not
// take effect; the decision is retried), notSent (the marker was written
// but no clear was sent), superseded (the candidate's data was replaced by
// a clone), stale (a later failover was recorded, or the marker belongs to
// another incarnation of the group).
var FailoverAttemptResolutionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_failover_attempt_resolutions_total",
	Help: "Emergency promotion attempt markers resolved, by outcome (landed, notLanded, notSent, superseded, stale).",
}, []string{"namespace", "group", "outcome"})

// FailoverAttemptMarkerWriteFailuresTotal counts attempt marker writes that
// failed or missed their bound, by phase (intent, prepared) and store
// (annotation, configMap). An emergency promotion is held (no clear is
// sent) while neither store makes the marker durable.
var FailoverAttemptMarkerWriteFailuresTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_failover_attempt_marker_write_failures_total",
	Help: "Emergency promotion attempt marker writes that failed or missed their bound, by phase (intent, prepared) and store (annotation, configMap).",
}, []string{"namespace", "group", "phase", "store"})

// FailoverAttemptStoreReady is 1 while the operator's RBAC lets it write
// the attempt marker to store (annotation: get and patch on the group;
// configMap: get on the group, and get, create, update and delete
// ConfigMaps) in namespace, 0 when it does not. It reflects RBAC only (a SelfSubjectAccessReview every
// minute); admission rejections show in
// FailoverAttemptMarkerWriteFailuresTotal. With both stores at 0 automatic
// emergency failover in the namespace waits.
var FailoverAttemptStoreReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_failover_attempt_store_ready",
	Help: "1 while RBAC lets the operator write the emergency promotion attempt marker to store (annotation, configMap) in namespace, else 0.",
}, []string{"namespace", "store"})

// FailoverAttemptRestoreReady is 1 while the operator's RBAC lets it read
// both attempt marker stores in namespace (get on the group and on
// ConfigMaps), 0 when it does not. A restarted operator or a new leader
// reads both before it decides anything (RestoreAttempts); without one of
// the reads it holds automatic failover and every topology decision an
// unresolved attempt holds. It reflects RBAC only, like
// FailoverAttemptStoreReady.
var FailoverAttemptRestoreReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_failover_attempt_restore_ready",
	Help: "1 while RBAC lets the operator read both emergency promotion attempt marker stores in namespace (what a restart or new leader needs), else 0.",
}, []string{"namespace"})

// FailoverAdoptedUnrecordedTotal counts polls that found a single writable
// site the operator had neither recorded as the failover target nor
// attempted to promote: a promotion the operator did not make (by hand, or
// by another tool). Nothing is recorded for it.
var FailoverAdoptedUnrecordedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_failover_adopted_unrecorded_total",
	Help: "Writable sites adopted as the primary without a recorded promotion or attempt (a promotion the operator did not make).",
}, []string{"namespace", "group"})

// PromotionSessionDiscoverable is 1 while an emergency promotion on the
// primary-candidate site would run on a session the site's sidecar can
// find by its tag (program_name=bloodraven-operator-promotion), 0 while the
// server would not keep the tag (performance_schema off, or
// performance_schema_session_connect_attrs_size 0 or too small for the
// operator's connection attributes), so an emergency promotion there would
// be held. The leader reads it at most every minute per site; no series
// until a read answered. Leader only: the series is dropped when the
// group's topology manager stops.
var PromotionSessionDiscoverable = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bloodraven_promotion_session_discoverable",
	Help: "1 while an emergency promotion on the site would run on a session its sidecar can find by its program_name tag, 0 while the server keeps no connection attributes for it (the promotion would be held).",
}, []string{"namespace", "group", "site"})

// registerFailoverAttemptMetrics registers the attempt marker metrics
// (Register).
func registerFailoverAttemptMetrics(reg prometheus.Registerer) {
	reg.MustRegister(FailoverAttemptUnresolved, FailoverAttemptResolutionsTotal, FailoverAttemptMarkerWriteFailuresTotal,
		FailoverAttemptStoreReady, FailoverAttemptRestoreReady, FailoverAdoptedUnrecordedTotal, PromotionSessionDiscoverable)
}

// DeleteFailoverAttemptGroupMetrics deletes the attempt marker series of a
// deleted group.
func DeleteFailoverAttemptGroupMetrics(namespace, group string) {
	labels := prometheus.Labels{"namespace": namespace, "group": group}
	FailoverAttemptUnresolved.DeletePartialMatch(labels)
	FailoverAttemptResolutionsTotal.DeletePartialMatch(labels)
	FailoverAttemptMarkerWriteFailuresTotal.DeletePartialMatch(labels)
	FailoverAdoptedUnrecordedTotal.DeletePartialMatch(labels)
}
