package component

import (
	"context"
	"io"
	"log/slog"
	"testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

func TestSourceConvergenceAfterRestartWithoutFailoverHistory(t *testing.T) {
	gtid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"
	primary := &mockMySQL{readOnly: false, gtidExecuted: gtid}
	candidate := &mockMySQL{readOnly: true, gtidExecuted: gtid, replicaStatus: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "old-hop"}}
	reader := &mockMySQL{readOnly: true, gtidExecuted: gtid, replicaStatus: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "candidate-internal"}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	tm := controller.NewTopologyManager(controller.TopologyConfig{
		Name: "lion", FailureThreshold: 1, RecoveryThreshold: 1, ReadOnlyMaxLagSeconds: 30,
		Sites: []controller.SiteTopologyConfig{
			{Name: "primary", Role: state.SiteRolePrimaryCandidate, Host: "primary-internal"},
			{Name: "candidate", Role: state.SiteRolePrimaryCandidate, Host: "candidate-internal"},
			{Name: "reader", Role: state.SiteRoleReadOnly, Host: "reader-internal"},
		},
	}, []mysql.Checker{primary, candidate, reader}, controller.NewFailoverController(logger), nil, nil,
		controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "secret"}, newMockTainter(), platform.NewHub(logger), nil, logger)

	tm.Poll(context.Background())
	for name, follower := range map[string]*mockMySQL{"candidate": candidate, "reader": reader} {
		follower.mu.Lock()
		host := follower.replicaStatus.SourceHost
		changed := follower.replicationSourceSet
		reset := follower.resetReplicaAll
		follower.mu.Unlock()
		if !changed || host != "primary-internal" || reset {
			t.Fatalf("%s changed=%v source=%q reset=%v", name, changed, host, reset)
		}
	}
}

// TestSourceConvergenceClearedOnEmergencyPromotion reproduces #319 end to
// end: the replica's convergence fails (Pending/MutationFailed, its source
// still a stale host), the primary dies, and that replica is promoted. The
// promoted site must not keep its follower-era record: the follower loop
// never evaluates the active site, so a record left there gated every
// deployment lease until a planned failover demoted the site again.
func TestSourceConvergenceClearedOnEmergencyPromotion(t *testing.T) {
	gtid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"
	lag := int64(0)
	dc1 := &mockMySQL{readOnly: false, gtidExecuted: gtid}
	dc2 := &mockMySQL{readOnly: true, gtidExecuted: gtid, replicaStatus: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "stale-hop", SecondsBehindSource: &lag}}
	dc2.failNextCalls("ChangeReplicationSource", 1000)
	h := newTestHarnessWithMySQL(t, dc1, dc2)

	h.pollN(2)
	before := h.tm.Status().Sites[1]
	if before.SourceConvergenceState != v1beta1.SourceConvergencePending || before.SourceConvergenceReason != v1beta1.SourceReasonMutationFailed {
		t.Fatalf("setup: dc2 source convergence = %s/%s, want Pending/MutationFailed", before.SourceConvergenceState, before.SourceConvergenceReason)
	}

	dc1.setError(errDown)
	h.pollN(5)
	if dc2.isReadOnly() {
		t.Fatal("setup: dc2 was not promoted")
	}
	snap := h.tm.Status()
	if snap.Sites[1].State != v1beta1.SiteStateWritable {
		t.Fatalf("setup: dc2 state = %s, want Writable", snap.Sites[1].State)
	}
	if s := snap.Sites[1]; s.SourceHost != "" || s.SourceConvergenceState != "" || s.SourceConvergenceReason != "" {
		t.Fatalf("promoted dc2 kept its follower-era source record: source=%q %s/%s", s.SourceHost, s.SourceConvergenceState, s.SourceConvergenceReason)
	}
}
