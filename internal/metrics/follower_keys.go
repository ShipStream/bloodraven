package metrics

import "github.com/prometheus/client_golang/prometheus"

// KeyringFollowerRotationsTotal counts the admin keyring rotations of
// replicas that the operator ran or found done (issue #393), by outcome:
//
//   - success: the operator's rotation stored a new InnoDB master key of
//     the replica's own identity;
//   - already: the replica already held one that the rotation's baseline
//     lacks (an earlier attempt, a sidecar of an older operator release,
//     an administrator), so nothing was rotated;
//   - failure: the attempt failed and is retried;
//   - aborted: the operator stopped waiting for a rotation the server
//     keeps running (its manager was replaced or stopped, or the rotation
//     outlived followerKeyRotationTimeout); its fence is restored once
//     the rotation ends.
//
// It is the operator's metric, labelled by namespace. The sidecar's
// bloodraven_keyring_rotations_total (KeyringRotationsTotal) has no
// namespace label and now counts only rotations an operator older than
// this release requested.
var KeyringFollowerRotationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_keyring_follower_rotations_total",
	Help: "Admin keyring rotations of replicas run or found done by the operator, by outcome (success, already, failure, aborted).",
}, []string{"namespace", "group", "site", "outcome"})

// FollowerFenceRepairsTotal counts the operator's fence audit repairs: a
// reachable read-only follower read super_read_only=OFF (mysqld's own boot
// state for a replica, a fence lift that was never restored, or a fence
// lowered by hand) and the operator set it back ON (fenced) or could not
// confirm that (failed, retried).
var FollowerFenceRepairsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_follower_fence_repairs_total",
	Help: "Read-only followers found at super_read_only=OFF that the operator fenced again, by outcome (fenced, failed).",
}, []string{"namespace", "group", "site", "outcome"})

// registerFollowerKeyMetrics registers the follower key and fence audit
// metrics (Register).
func registerFollowerKeyMetrics(reg prometheus.Registerer) {
	reg.MustRegister(KeyringFollowerRotationsTotal, FollowerFenceRepairsTotal)
}

// deleteFollowerKeySiteMetrics deletes a site's follower key and fence
// audit series (DeleteKeyringSiteMetrics).
func deleteFollowerKeySiteMetrics(labels prometheus.Labels) {
	KeyringFollowerRotationsTotal.DeletePartialMatch(labels)
	FollowerFenceRepairsTotal.DeletePartialMatch(labels)
}

// DeleteFollowerKeyGroupMetrics deletes every follower key and fence audit
// series of a deleted group: its rotations, its fence repairs and its key
// creations, whatever the site. Group deletion is the only path that
// removes them for a plaintext group (fence repairs) or for sites whose
// encryption status the deletion never revisits.
func DeleteFollowerKeyGroupMetrics(namespace, group string) {
	labels := prometheus.Labels{"namespace": namespace, "group": group}
	deleteFollowerKeySiteMetrics(labels)
	KeyringInnoDBMasterKeyCreationsTotal.DeletePartialMatch(labels)
}
