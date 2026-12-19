package bloodraven_test

import "testing"

// The emergency promotion attempt marker (emergency_attempt.go) is written
// to the group's annotation, or to a ConfigMap of the group when the
// annotation write fails, before the promotion clears the candidate's
// fence. Without these grants every emergency promotion is held
// (FailoverAttemptStoreUnavailable): a chart edit that drops one must fail
// here, not in a failover.
func TestClusterRoleGrantsAttemptStores(t *testing.T) {
	requireHelm(t)
	got := grants(renderedClusterRole(t).Rules)
	for _, want := range []string{
		// Annotation store: an uncached read and an optimistic-lock patch.
		"shipstream.io/mysqlfailovergroups get",
		"shipstream.io/mysqlfailovergroups patch",
		// ConfigMap store: read, create, conditioned update and delete.
		"/configmaps get",
		"/configmaps create",
		"/configmaps update",
		"/configmaps delete",
	} {
		if !got[want] {
			t.Errorf("the operator's ClusterRole lacks %q", want)
		}
	}
}
