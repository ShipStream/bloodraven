package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

const convergenceTestGTID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"

func newConvergenceManager(t *testing.T, roles []state.SiteRole, checkers ...*mockMySQL) *TopologyManager {
	t.Helper()
	sites := make([]SiteTopologyConfig, len(checkers))
	interfaces := make([]mysql.Checker, len(checkers))
	for i := range checkers {
		name := []string{"primary", "follower-a", "follower-b"}[i]
		sites[i] = SiteTopologyConfig{Name: name, Role: roles[i], Host: "mysql-" + name + "-internal.ns.svc.cluster.local"}
		interfaces[i] = checkers[i]
	}
	tm := NewTopologyManager(TopologyConfig{Name: "fg", Sites: sites, ReadOnlyMaxLagSeconds: 30}, interfaces,
		NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{ReplUser: "repl", ReplPassword: "secret"}, newMockTainter(), platform.NewHub(testLogger()), nil, testLogger())
	tm.SetFenceGateCoverageForTest(tm.clock.Now().Add(-time.Hour))
	tm.sites[0].state = state.StateWritable
	for i := 1; i < len(tm.sites); i++ {
		tm.sites[i].state = state.StateReadOnly
	}
	return tm
}

func TestCanonicalSourceHost(t *testing.T) {
	for _, input := range []string{
		"mysql-primary-internal.ns.svc.cluster.local",
		" MYSQL-PRIMARY-INTERNAL.NS.SVC.CLUSTER.LOCAL. ",
		"mysql-primary-internal.ns.svc.cluster.local:3306",
		"MYSQL-PRIMARY-INTERNAL.NS.SVC.CLUSTER.LOCAL.:3306",
	} {
		if got := canonicalSourceHost(input); got != "mysql-primary-internal.ns.svc.cluster.local" {
			t.Fatalf("canonicalSourceHost(%q) = %q", input, got)
		}
	}
}

func TestSourceConvergence_MultipleFollowers(t *testing.T) {
	primary := &mockMySQL{gtidExecuted: convergenceTestGTID}
	lag := int64(0)
	followerA := &mockMySQL{readOnly: true, gtidExecuted: convergenceTestGTID, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "intermediate", SecondsBehindSource: &lag}}
	followerB := &mockMySQL{readOnly: true, gtidExecuted: convergenceTestGTID, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "follower-a", SecondsBehindSource: &lag}}
	tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRoleDROnly, state.SiteRoleReadOnly}, primary, followerA, followerB)
	repl := []*mysql.ReplicaStatus{nil, followerA.replicaStatusVal, followerB.replicaStatusVal}
	handled, changed := tm.checkSourceConvergence(context.Background(), repl)
	if !changed || len(handled) != 2 {
		t.Fatalf("changed=%v handled=%v", changed, handled)
	}
	for i, follower := range []*mockMySQL{followerA, followerB} {
		if follower.stopReplicaCalls != 1 || follower.changeSourceCalls != 1 || follower.startReplicaCalls != 1 || follower.resetReplicaCalls != 0 {
			t.Fatalf("follower %d calls stop=%d change=%d start=%d reset=%d", i, follower.stopReplicaCalls, follower.changeSourceCalls, follower.startReplicaCalls, follower.resetReplicaCalls)
		}
	}
	if tm.sites[2].sourceConvergenceState != sourceConvergenceConverged {
		t.Fatalf("reader source state = %s", tm.sites[2].sourceConvergenceState)
	}
}

func TestSourceConvergence_DivergenceBeforeAndAfterStop(t *testing.T) {
	t.Run("pre stop", func(t *testing.T) {
		primary := &mockMySQL{gtidExecuted: convergenceTestGTID}
		follower := &mockMySQL{readOnly: true, gtidExecuted: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1", replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "wrong"}}
		tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRoleReadOnly}, primary, follower)
		tm.checkSourceConvergence(context.Background(), []*mysql.ReplicaStatus{nil, follower.replicaStatusVal})
		if follower.stopReplicaCalls != 0 || tm.sites[1].sourceConvergenceReason != sourceReasonGTIDDiverged {
			t.Fatalf("stop=%d reason=%s", follower.stopReplicaCalls, tm.sites[1].sourceConvergenceReason)
		}
	})
	t.Run("post stop race", func(t *testing.T) {
		primary := &mockMySQL{gtidExecuted: convergenceTestGTID}
		follower := &mockMySQL{readOnly: true, gtidSequence: []string{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1"}, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "wrong"}}
		tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRoleReadOnly}, primary, follower)
		tm.checkSourceConvergence(context.Background(), []*mysql.ReplicaStatus{nil, follower.replicaStatusVal})
		if follower.stopReplicaCalls != 1 || follower.changeSourceCalls != 0 || follower.startReplicaCalls != 0 {
			t.Fatalf("calls stop=%d change=%d start=%d", follower.stopReplicaCalls, follower.changeSourceCalls, follower.startReplicaCalls)
		}
	})
}

func TestRepointReplica_RollbackUsesFreshBoundedContext(t *testing.T) {
	primary := &mockMySQL{gtidExecuted: convergenceTestGTID, respectContext: true}
	follower := &mockMySQL{
		readOnly: true, gtidExecuted: convergenceTestGTID,
		replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "wrong"},
	}
	tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRoleReadOnly}, primary, follower)
	opCtx, cancel := context.WithCancel(context.Background())
	follower.stopReplicaCancel = cancel

	err := tm.repointReplica(opCtx, &tm.sites[0], &tm.sites[1], "wrong")
	if err == nil || !strings.Contains(err.Error(), string(sourceReasonProbeFailed)) {
		t.Fatalf("repointReplica() error = %v, want post-stop probe failure", err)
	}
	if follower.startReplicaCalls != 1 {
		t.Fatalf("rollback START REPLICA calls = %d, want 1", follower.startReplicaCalls)
	}
	if got := follower.startReplicaCtxErrs[0]; got != nil {
		t.Fatalf("rollback START REPLICA reused canceled operation context: %v", got)
	}
}

func TestSourceConvergence_MutationFailuresAndSuppression(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*mockMySQL)
	}{
		{name: "stop", configure: func(f *mockMySQL) { f.stopReplicaErr = errors.New("stop") }},
		{name: "change", configure: func(f *mockMySQL) { f.changeSourceErr = errors.New("change") }},
		{name: "start", configure: func(f *mockMySQL) { f.startReplicaErr = errors.New("start") }},
		{name: "verify", configure: func(f *mockMySQL) { f.changeDoesNotUpdate = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := &mockMySQL{gtidExecuted: convergenceTestGTID}
			follower := &mockMySQL{readOnly: true, gtidExecuted: convergenceTestGTID, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "wrong"}}
			tc.configure(follower)
			tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRoleReadOnly}, primary, follower)
			tm.checkSourceConvergence(context.Background(), []*mysql.ReplicaStatus{nil, follower.replicaStatusVal})
			if tm.sites[1].sourceConvergenceState != sourceConvergencePending || follower.resetReplicaCalls != 0 {
				t.Fatalf("state=%s reset=%d", tm.sites[1].sourceConvergenceState, follower.resetReplicaCalls)
			}
		})
	}

	for _, tc := range []struct {
		name     string
		suppress func(*TopologyManager)
	}{
		{name: "pending promotion", suppress: func(tm *TopologyManager) { tm.promotedSite = "primary" }},
		{name: "bootstrap", suppress: func(tm *TopologyManager) { tm.bootstrapPhase = BootstrapPhaseCloning }},
		{name: "restore", suppress: func(tm *TopologyManager) { tm.autoBootstrapSuppressed = true }},
		{name: "topology freeze", suppress: func(tm *TopologyManager) { tm.topologyFrozen = true }},
		{name: "planned failover", suppress: func(tm *TopologyManager) { holdPlannedClaimLockedForTest(tm, true) }},
		{name: "ordered update", suppress: func(tm *TopologyManager) {
			tm.updater = NewUpdateController(NewFailoverController(testLogger()), testLogger())
			tm.updater.updating = true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := &mockMySQL{gtidExecuted: convergenceTestGTID}
			follower := &mockMySQL{readOnly: true, gtidExecuted: convergenceTestGTID, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "wrong"}}
			tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRoleReadOnly}, primary, follower)
			tc.suppress(tm)
			tm.checkSourceConvergence(context.Background(), []*mysql.ReplicaStatus{nil, follower.replicaStatusVal})
			if follower.stopReplicaCalls != 0 || tm.sites[1].sourceConvergenceState != sourceConvergencePending {
				t.Fatalf("suppressed convergence mutated follower")
			}
		})
	}
}

// TestSourceConvergence_ClearsActiveSiteRecord pins #319: a follower whose
// last convergence attempt failed keeps Pending/MutationFailed and its old
// sourceHost when it is promoted, and the follower loop never looks at the
// active site again. The record is cleared on the next poll whether or not
// the active site is confirmed writable this poll, also when it was
// restored from status after an operator restart, and only once.
func TestSourceConvergence_ClearsActiveSiteRecord(t *testing.T) {
	for _, tc := range []struct {
		name        string
		unconfirmed bool
	}{
		{name: "confirmed active"},
		{name: "active failed its probe this poll", unconfirmed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lag := int64(0)
			primary := &mockMySQL{gtidExecuted: convergenceTestGTID}
			follower := &mockMySQL{readOnly: true, gtidExecuted: convergenceTestGTID, replicaStatusVal: &mysql.ReplicaStatus{
				IORunning: true, SQLRunning: true, SourceHost: "mysql-primary-internal.ns.svc.cluster.local", SecondsBehindSource: &lag}}
			tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate}, primary, follower)
			// The promoted site's follower-era record, as the runner
			// restores it from status.
			tm.SetSourceConvergence("primary", "mysql-follower-a-internal.ns.svc.cluster.local", sourceConvergencePending, sourceReasonMutationFailed)
			tm.sites[0].probeFailed = tc.unconfirmed

			_, changed := tm.checkSourceConvergence(context.Background(), []*mysql.ReplicaStatus{nil, follower.replicaStatusVal})
			if !changed {
				t.Fatal("clearing the active site's record was not reported as a status change")
			}
			if s := tm.sites[0]; s.sourceHost != "" || s.sourceConvergenceState != "" || s.sourceConvergenceReason != "" {
				t.Fatalf("active site source record = %q %s/%s, want empty", s.sourceHost, s.sourceConvergenceState, s.sourceConvergenceReason)
			}
			for _, entry := range tm.Status().Sites {
				if entry.Name == "primary" && (entry.SourceHost != "" || entry.SourceConvergenceState != "" || entry.SourceConvergenceReason != "") {
					t.Fatalf("status reports the active site's follower-era record: %+v", entry)
				}
			}
			if !tc.unconfirmed && tm.sites[1].sourceConvergenceState != sourceConvergenceConverged {
				t.Fatalf("follower source state = %s, want Converged", tm.sites[1].sourceConvergenceState)
			}
			if _, changed := tm.checkSourceConvergence(context.Background(), []*mysql.ReplicaStatus{nil, follower.replicaStatusVal}); changed {
				t.Fatal("second poll reported a change with nothing left to clear")
			}
		})
	}
}

// staleFollowerSnapshot is the first status write after an emergency
// promotion of dc2, before any poll has observed it writable: the manager
// observes no writer (dc1 unreachable, dc2 still tracked read-only with
// its follower-era Pending record), and the recorded authority names dc2
// at a new topology generation.
func staleFollowerSnapshot() TopologySnapshot {
	return TopologySnapshot{
		TopologyGeneration: 8, DeploymentActiveSite: "dc2",
		Sites: []SiteSnapshot{
			{Name: "dc1", Role: state.SiteRolePrimaryCandidate, State: state.StateUnreachable},
			{Name: "dc2", Role: state.SiteRolePrimaryCandidate, State: state.StateReadOnly,
				SourceHost: "mysql-dc1-internal", SourceConvergenceState: sourceConvergencePending, SourceConvergenceReason: sourceReasonMutationFailed},
		},
	}
}

// TestMergeTopologySnapshotStatus_StripsActiveSiteSource pins the status
// projection of #319: whatever site the merge publishes as
// status.activeSite carries no source record, also when that is the
// recorded authority rather than an observed writer, while a follower's
// record is published as observed.
func TestMergeTopologySnapshotStatus_StripsActiveSiteSource(t *testing.T) {
	st := v1beta1.MysqlFailoverGroupStatus{ActiveSite: "dc1", TopologyGeneration: 7}
	snap := staleFollowerSnapshot()
	if !MergeTopologySnapshotStatus(&st, snap) {
		t.Fatal("merge refused")
	}
	if st.ActiveSite != "dc2" {
		t.Fatalf("activeSite = %q, want the recorded authority dc2", st.ActiveSite)
	}
	if s := st.Sites[1]; s.SourceHost != "" || s.SourceConvergenceState != "" || s.SourceConvergenceReason != "" {
		t.Fatalf("active dc2 published with source=%q %s/%s", s.SourceHost, s.SourceConvergenceState, s.SourceConvergenceReason)
	}
	if snap.Sites[1].SourceConvergenceState != sourceConvergencePending {
		t.Fatal("the merge changed the manager's snapshot")
	}
	if got := DeploymentUnstableReason(&v1beta1.MysqlFailoverGroup{Status: st}); got == v1beta1.UnstableReasonSourceConvergencePending {
		t.Fatal("the deployment gate reads the projected active site's source convergence")
	}

	// Same generation, dc1 observed writable: dc2 is a follower and its
	// record is published.
	st = v1beta1.MysqlFailoverGroupStatus{ActiveSite: "dc1", TopologyGeneration: 8}
	snap.ActiveSite, snap.DeploymentActiveSite = "dc1", "dc1"
	snap.Sites[0].State = state.StateWritable
	MergeTopologySnapshotStatus(&st, snap)
	if s := st.Sites[1]; s.SourceConvergenceState != v1beta1.SourceConvergencePending || s.SourceHost != "mysql-dc1-internal" {
		t.Fatalf("follower dc2 published as %q %s, want its Pending record", s.SourceHost, s.SourceConvergenceState)
	}
}

// TestMergePlannedAuthority_StripsActiveSiteSource: a planned failover's
// terminal write moves status.activeSite without new site observations;
// the entry it names active loses its follower-era record. An older
// authority touches nothing.
func TestMergePlannedAuthority_StripsActiveSiteSource(t *testing.T) {
	stored := func() v1beta1.MysqlFailoverGroupStatus {
		return v1beta1.MysqlFailoverGroupStatus{ActiveSite: "dc1", TopologyGeneration: 7, Sites: []v1beta1.SiteStatus{
			{Name: "dc1", State: v1beta1.SiteStateWritable},
			{Name: "dc2", State: v1beta1.SiteStateReadOnly, SourceHost: "mysql-dc1-internal",
				SourceConvergenceState: v1beta1.SourceConvergencePending, SourceConvergenceReason: v1beta1.SourceReasonMutationFailed},
		}}
	}
	st := stored()
	if !MergePlannedAuthority(&st, PlannedAuthority{ActiveSite: "dc1", DeploymentActiveSite: "dc2", TopologyGeneration: 8}) {
		t.Fatal("merge refused")
	}
	if s := st.Sites[1]; st.ActiveSite != "dc2" || s.SourceHost != "" || s.SourceConvergenceState != "" || s.SourceConvergenceReason != "" {
		t.Fatalf("activeSite %q, dc2 source=%q %s/%s; want dc2 without a source record", st.ActiveSite, s.SourceHost, s.SourceConvergenceState, s.SourceConvergenceReason)
	}
	st = stored()
	if MergePlannedAuthority(&st, PlannedAuthority{ActiveSite: "dc2", TopologyGeneration: 6}) || st.Sites[1].SourceConvergenceState != v1beta1.SourceConvergencePending {
		t.Fatal("an older authority changed status")
	}
}

// TestStatus_PendingPromotionHasNoSourceRecord: the topology /status
// response projects the same way over its effective active site, a
// pending promotion that no poll has observed yet included.
func TestStatus_PendingPromotionHasNoSourceRecord(t *testing.T) {
	primary := &mockMySQL{gtidExecuted: convergenceTestGTID}
	follower := &mockMySQL{readOnly: true, gtidExecuted: convergenceTestGTID}
	tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate}, primary, follower)
	tm.sites[0].state = state.StateUnreachable
	tm.SetSourceConvergence("follower-a", "mysql-primary-internal.ns.svc.cluster.local", sourceConvergencePending, sourceReasonMutationFailed)
	tm.promotedSite, tm.promotedAt = "follower-a", tm.clock.Now()

	status := tm.Status()
	if status.ActiveSite != "follower-a" {
		t.Fatalf("/status activeSite = %q, want the pending promotion follower-a", status.ActiveSite)
	}
	if s := status.Sites[1]; s.SourceHost != "" || s.SourceConvergenceState != "" || s.SourceConvergenceReason != "" {
		t.Fatalf("/status publishes the promoted site's record: %q %s/%s", s.SourceHost, s.SourceConvergenceState, s.SourceConvergenceReason)
	}
	if tm.sites[1].sourceConvergenceState != sourceConvergencePending {
		t.Fatal("/status changed the manager's record")
	}
}

// TestSourceConvergence_KeepsRecordsWithoutUniqueActive: with two writable
// sites there is no active site, so no record is cleared.
func TestSourceConvergence_KeepsRecordsWithoutUniqueActive(t *testing.T) {
	primary := &mockMySQL{gtidExecuted: convergenceTestGTID}
	other := &mockMySQL{gtidExecuted: convergenceTestGTID}
	tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate}, primary, other)
	tm.sites[1].state = state.StateWritable
	tm.SetSourceConvergence("primary", "old-hop", sourceConvergencePending, sourceReasonMutationFailed)
	tm.SetSourceConvergence("follower-a", "old-hop", sourceConvergenceBlocked, sourceReasonGTIDDiverged)

	if _, changed := tm.checkSourceConvergence(context.Background(), []*mysql.ReplicaStatus{nil, nil}); changed {
		t.Fatal("a record changed without a unique active site")
	}
	if tm.sites[0].sourceConvergenceState != sourceConvergencePending || tm.sites[1].sourceConvergenceState != sourceConvergenceBlocked {
		t.Fatalf("records = %s, %s; want kept", tm.sites[0].sourceConvergenceState, tm.sites[1].sourceConvergenceState)
	}
}

// #364 review: a failed or unparsable read of the active site's GTID set
// is recorded on the follower as ActiveProbeFailed, not as the follower's
// own ProbeFailed, which the deployment API waiver may waive.
func TestSourceConvergence_ActiveProbeFailureIsNotTheFollowers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(primary, follower *mockMySQL)
		want      v1beta1.SourceConvergenceReason
	}{
		{"active read fails", func(p, _ *mockMySQL) { p.gtidExecutedErr = errors.New("timeout") }, sourceReasonActiveProbeFailed},
		{"active set unparsable", func(p, _ *mockMySQL) { p.gtidExecuted = "not a gtid set" }, sourceReasonActiveProbeFailed},
		{"follower read fails", func(_, f *mockMySQL) { f.gtidExecutedErr = errors.New("timeout") }, sourceReasonProbeFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := &mockMySQL{gtidExecuted: convergenceTestGTID}
			follower := &mockMySQL{readOnly: true, gtidExecuted: convergenceTestGTID, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "wrong"}}
			tc.configure(primary, follower)
			tm := newConvergenceManager(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRoleReadOnly}, primary, follower)
			tm.checkSourceConvergence(context.Background(), []*mysql.ReplicaStatus{nil, follower.replicaStatusVal})
			if tm.sites[1].sourceConvergenceState != sourceConvergencePending || tm.sites[1].sourceConvergenceReason != tc.want {
				t.Fatalf("follower = %s/%s, want Pending/%s", tm.sites[1].sourceConvergenceState, tm.sites[1].sourceConvergenceReason, tc.want)
			}
		})
	}
}
