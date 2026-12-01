package component

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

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

// stalePendingFollower is a two-site harness whose follower dc2 cannot be
// repointed: every CHANGE REPLICATION SOURCE fails, so it reads
// Pending/MutationFailed with its stale source, as in #319.
func stalePendingFollower(t *testing.T) (*testHarness, *mockMySQL, *mockMySQL) {
	t.Helper()
	gtid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"
	lag := int64(0)
	dc1 := &mockMySQL{readOnly: false, gtidExecuted: gtid}
	dc2 := &mockMySQL{readOnly: true, gtidExecuted: gtid, replicaStatus: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "stale-hop", SecondsBehindSource: &lag}}
	dc2.failNextCalls("ChangeReplicationSource", 1000)
	return newTestHarnessWithMySQL(t, dc1, dc2), dc1, dc2
}

// statusWriter stands in for the runner's status callback: each snapshot
// is merged into one stored status with MergeTopologySnapshotStatus, and
// a write can be made to fail, which arms the manager's status retry.
type statusWriter struct {
	tm     *controller.TopologyManager
	st     v1beta1.MysqlFailoverGroupStatus
	writes []controller.TopologySnapshot
	// failAbove fails every write whose topology generation is above it
	// (0: none fails).
	failAbove int64
}

func (w *statusWriter) write(snap controller.TopologySnapshot) {
	w.writes = append(w.writes, snap)
	if w.failAbove > 0 && snap.TopologyGeneration > w.failAbove {
		w.tm.MarkStatusWriteResult(errors.New("status write denied"))
		return
	}
	controller.MergeTopologySnapshotStatus(&w.st, snap)
	w.tm.MarkStatusWriteResult(nil)
}

func statusSite(st v1beta1.MysqlFailoverGroupStatus, name string) v1beta1.SiteStatus {
	for _, s := range st.Sites {
		if s.Name == name {
			return s
		}
	}
	return v1beta1.SiteStatus{}
}

func snapshotSite(snap controller.TopologySnapshot, name string) controller.SiteSnapshot {
	for _, s := range snap.Sites {
		if s.Name == name {
			return s
		}
	}
	return controller.SiteSnapshot{}
}

// promoteUntilNewGeneration kills dc1 and polls until a status write
// carries a topology generation above gen, returning that write.
func promoteUntilNewGeneration(t *testing.T, h *testHarness, dc1 *mockMySQL, w *statusWriter, gen int64) controller.TopologySnapshot {
	t.Helper()
	dc1.setError(errDown)
	for range 10 {
		n := len(w.writes)
		h.pollN(1)
		for _, snap := range w.writes[n:] {
			if snap.TopologyGeneration > gen {
				return snap
			}
		}
	}
	t.Fatal("setup: no status write carried the promotion's topology generation")
	return controller.TopologySnapshot{}
}

// assertNoSourceOnActive fails when the stored status names dc2 active but
// still carries its follower-era source record.
func assertNoSourceOnActive(t *testing.T, st v1beta1.MysqlFailoverGroupStatus) {
	t.Helper()
	if st.ActiveSite != "dc2" {
		t.Fatalf("status.activeSite = %q, want dc2", st.ActiveSite)
	}
	if s := statusSite(st, "dc2"); s.SourceHost != "" || s.SourceConvergenceState != "" || s.SourceConvergenceReason != "" {
		t.Fatalf("status names dc2 active with its follower-era source record: source=%q %s/%s", s.SourceHost, s.SourceConvergenceState, s.SourceConvergenceReason)
	}
	if reason := controller.DeploymentUnstableReason(&v1beta1.MysqlFailoverGroup{Status: st}); reason == v1beta1.UnstableReasonSourceConvergencePending {
		t.Fatalf("deployment gate still reads the active site's source convergence")
	}
}

// TestSourceConvergenceClearedOnEmergencyPromotion reproduces #319 end to
// end: the replica's convergence fails (Pending/MutationFailed, its source
// still a stale host), the primary dies, and that replica is promoted. The
// promoted site must not keep its follower-era record: the follower loop
// never evaluates the active site, so a record left there gated every
// deployment lease until a planned failover demoted the site again.
//
// The first status write after the promotion comes before any poll has
// observed dc2 writable: status.activeSite is the recorded authority (the
// deployment's active site), while the manager still tracks dc2 as a
// read-only follower with its Pending record. That write, and a replay of
// it after it failed, must already publish dc2 without the record.
func TestSourceConvergenceClearedOnEmergencyPromotion(t *testing.T) {
	t.Run("first post-promotion write", func(t *testing.T) {
		h, dc1, dc2 := stalePendingFollower(t)
		w := &statusWriter{tm: h.tm}
		h.tm.StatusCallback = w.write
		h.pollN(2)
		if s := statusSite(w.st, "dc2"); s.SourceConvergenceState != v1beta1.SourceConvergencePending || s.SourceConvergenceReason != v1beta1.SourceReasonMutationFailed {
			t.Fatalf("setup: dc2 source convergence = %s/%s, want Pending/MutationFailed", s.SourceConvergenceState, s.SourceConvergenceReason)
		}

		first := promoteUntilNewGeneration(t, h, dc1, w, w.st.TopologyGeneration)
		if dc2.isReadOnly() {
			t.Fatal("setup: dc2 was not promoted")
		}
		if s := snapshotSite(first, "dc2"); s.State == state.StateWritable || s.SourceConvergenceState != v1beta1.SourceConvergencePending {
			t.Fatalf("setup: the first write already observed dc2 (state %s, convergence %s); it must precede the observation", s.State, s.SourceConvergenceState)
		}
		assertNoSourceOnActive(t, w.st)

		// Once a poll has observed dc2 writable, the manager's record is
		// cleared too, so /status agrees with the CR.
		h.pollN(2)
		assertNoSourceOnActive(t, w.st)
		if s := h.tm.Status().Sites[1]; s.State != v1beta1.SiteStateWritable || s.SourceHost != "" || s.SourceConvergenceState != "" || s.SourceConvergenceReason != "" {
			t.Fatalf("/status dc2 = %s source=%q %s/%s, want Writable without a source record", s.State, s.SourceHost, s.SourceConvergenceState, s.SourceConvergenceReason)
		}
	})

	t.Run("replayed retry before the next observation", func(t *testing.T) {
		h, dc1, dc2 := stalePendingFollower(t)
		w := &statusWriter{tm: h.tm}
		h.tm.StatusCallback = w.write
		h.pollN(2)
		gen := w.st.TopologyGeneration
		w.failAbove = gen

		promoteUntilNewGeneration(t, h, dc1, w, gen)
		// dc2 cannot be read for two polls (one short of the failure
		// threshold), so no poll observes it writable. The first of them
		// reports dc2's replication as unknown, a change; the second has
		// nothing new and replays that refused write once writes are
		// accepted again. The clock moves so a fresh snapshot would carry
		// another observedAt.
		dc2.failNextCalls("CheckReadOnly", 2)
		h.clock.Advance(time.Second)
		h.pollN(1)
		refused := w.writes[len(w.writes)-1]
		if w.st.TopologyGeneration != gen {
			t.Fatal("setup: a post-promotion write was not refused")
		}
		w.failAbove = 0
		h.clock.Advance(time.Second)
		n := len(w.writes)
		h.pollN(1)
		if len(w.writes) != n+1 {
			t.Fatalf("setup: %d status writes on the retry poll, want 1", len(w.writes)-n)
		}
		replay := w.writes[n]
		if !replay.ObservedAt.Equal(refused.ObservedAt) {
			t.Fatalf("setup: the retry poll built a fresh snapshot (observedAt %s, refused write %s), want a replay", replay.ObservedAt, refused.ObservedAt)
		}
		if s := snapshotSite(replay, "dc2"); s.State == state.StateWritable || s.SourceConvergenceState != v1beta1.SourceConvergencePending {
			t.Fatalf("setup: the replay observed dc2 (state %s, convergence %s)", s.State, s.SourceConvergenceState)
		}
		if w.st.TopologyGeneration <= gen {
			t.Fatal("setup: the replay was not merged")
		}
		assertNoSourceOnActive(t, w.st)
	})
}
