package controller

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"reflect"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// problemsFixture writes topology snapshots through the runner's status
// write onto a fake API server, for a three-site group: iad (active), pdx
// and dr.
type problemsFixture struct {
	t      *testing.T
	runner *TopologyManagerRunner
	c      client.Client
	fg     *v1beta1.MysqlFailoverGroup
	nn     types.NamespacedName
}

func newProblemsFixture(t *testing.T) *problemsFixture {
	t.Helper()
	m, fg, _ := deploymentLeaseFixture(t)
	fg.Spec.Sites = append(fg.Spec.Sites, v1beta1.SiteSpec{Name: "dr", ServerID: 103, Role: v1beta1.SiteRoleDisasterRecovery})
	if err := m.client.Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	runner := &TopologyManagerRunner{client: m.client, logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
		managers: map[types.NamespacedName]*managedTopology{}}
	return &problemsFixture{t: t, runner: runner, c: m.client, fg: fg, nn: client.ObjectKeyFromObject(fg)}
}

func (f *problemsFixture) baseSnapshot() TopologySnapshot {
	lag := int64(0)
	healthy := func(name string, role state.SiteRole) SiteSnapshot {
		return SiteSnapshot{Name: name, Role: role, State: state.StateReadOnly, ReplicaStatusRead: true, ReplicationHealthy: true,
			LastProbeAnswer: v1beta1.SiteProbeAnswerReadOnly, LastSeen: time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC),
			Replication:            &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SecondsBehindSource: &lag},
			SourceConvergenceState: sourceConvergenceConverged}
	}
	return TopologySnapshot{
		ActiveSite: "iad",
		Sites: []SiteSnapshot{
			{Name: "iad", Role: state.SiteRolePrimaryCandidate, State: state.StateWritable, LastProbeAnswer: v1beta1.SiteProbeAnswerWritable, ServerUUID: iadUUID},
			healthy("pdx", state.SiteRolePrimaryCandidate),
			healthy("dr", state.SiteRoleDROnly),
		},
		DegradedReason:     v1beta1.ReasonHealthy,
		TopologyGeneration: f.fg.Status.TopologyGeneration,
		AppliedGeneration:  f.generation(),
	}
}

func (f *problemsFixture) generation() int64 {
	var got v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), f.nn, &got); err != nil {
		f.t.Fatal(err)
	}
	return got.Generation
}

func (f *problemsFixture) write(snap TopologySnapshot) *v1beta1.MysqlFailoverGroup {
	f.t.Helper()
	if err := f.runner.updateCRStatus(context.Background(), f.nn, snap); err != nil {
		f.t.Fatal(err)
	}
	var got v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), f.nn, &got); err != nil {
		f.t.Fatal(err)
	}
	return &got
}

func site(snap *TopologySnapshot, name string) *SiteSnapshot {
	for i := range snap.Sites {
		if snap.Sites[i].Name == name {
			return &snap.Sites[i]
		}
	}
	panic("no site " + name)
}

func conditionReason(fg *v1beta1.MysqlFailoverGroup, typ string) string {
	if c := apimeta.FindStatusCondition(fg.Status.Conditions, typ); c != nil {
		return string(c.Status) + "/" + c.Reason
	}
	return ""
}

func problem(condition, reason, site string) v1beta1.TopologyProblem {
	return v1beta1.TopologyProblem{Condition: condition, Reason: reason, Site: site}
}

// TestTopologyProblems_AttributesEveryCauseInTheConditionsWrite pins #366:
// the status write that sets the topology conditions also lists every
// cause behind them, the ones a higher-ranked reason hides included,
// attributed to its site or to the group, and leaves the conditions'
// reasons (their ranking) as they were.
func TestTopologyProblems_AttributesEveryCauseInTheConditionsWrite(t *testing.T) {
	const D, R, B = v1beta1.ConditionDegraded, v1beta1.ConditionRecoveryPending, v1beta1.ConditionBootstrapping
	brokenChannel := func(s *SiteSnapshot) {
		s.ReplicationHealthy = false
		s.Replication = &mysql.ReplicaStatus{IORunning: false, SQLRunning: true, LastError: "error connecting to source"}
	}
	for _, tc := range []struct {
		name     string
		change   func(*problemsFixture, *TopologySnapshot)
		degraded string
		recovery string
		want     []v1beta1.TopologyProblem
	}{
		{name: "healthy: a complete, empty attribution",
			change:   func(*problemsFixture, *TopologySnapshot) {},
			degraded: "False/Healthy", recovery: "False/NoRecoveryPending"},
		{name: "unreachable replica beside the sole primary",
			change: func(_ *problemsFixture, s *TopologySnapshot) {
				pdx := site(s, "pdx")
				pdx.State, pdx.Replication, pdx.ReplicationHealthy = state.StateUnreachable, nil, false
				s.DegradedReason = v1beta1.ReasonSiteUnhealthy
			},
			degraded: "True/SiteUnhealthy", recovery: "False/NoRecoveryPending",
			want: []v1beta1.TopologyProblem{problem(D, v1beta1.ReasonSiteUnhealthy, "pdx")}},
		{name: "split brain hidden behind a replica's broken channel",
			change: func(_ *problemsFixture, s *TopologySnapshot) {
				site(s, "pdx").State = state.StateWritable
				brokenChannel(site(s, "dr"))
				s.DegradedReason, s.Alert = v1beta1.ReasonSplitBrain, "SPLIT BRAIN"
			},
			// The per-site reasons overwrite the alert in Degraded, as
			// before; the attribution keeps it.
			degraded: "True/ReplicationError", recovery: "False/NoRecoveryPending",
			want: []v1beta1.TopologyProblem{
				problem(D, v1beta1.ReasonSplitBrain, ""),
				problem(D, v1beta1.ReasonReplicationBroken, "dr"), problem(D, v1beta1.ReasonReplicationError, "dr"),
			}},
		{name: "two sites with problems at once",
			change: func(_ *problemsFixture, s *TopologySnapshot) {
				pdx := site(s, "pdx")
				pdx.State, pdx.Replication, pdx.ReplicationHealthy = state.StateUnreachable, nil, false
				brokenChannel(site(s, "dr"))
				s.DegradedReason = v1beta1.ReasonSiteUnhealthy
			},
			degraded: "True/ReplicationError", recovery: "False/NoRecoveryPending",
			want: []v1beta1.TopologyProblem{
				problem(D, v1beta1.ReasonReplicationBroken, "dr"), problem(D, v1beta1.ReasonReplicationError, "dr"),
				problem(D, v1beta1.ReasonSiteUnhealthy, "pdx"),
			}},
		{name: "standing clone failure hides another site's error",
			change: func(_ *problemsFixture, s *TopologySnapshot) {
				pdx := site(s, "pdx")
				pdx.ReplicationHealthy, pdx.Replication = false, &mysql.ReplicaStatus{LastError: "clone left no channel"}
				site(s, "dr").Replication.LastError = "error reconnecting to source"
				s.BootstrapPhase, s.BootstrapSource, s.BootstrapTarget, s.BootstrapError = string(BootstrapPhaseFailed), "auto-clone", "pdx", "clone plugin error"
				s.BootstrapFailure = &v1beta1.BootstrapFailureStatus{Site: "pdx", Source: "auto-clone", Message: "clone plugin error", ServerUUID: pdxUUID}
			},
			degraded: "True/BootstrapFailed", recovery: "False/NoRecoveryPending",
			want: []v1beta1.TopologyProblem{
				problem(B, v1beta1.ReasonBootstrapFailed, "pdx"),
				problem(D, v1beta1.ReasonReplicationError, "dr"),
				problem(D, v1beta1.ReasonBootstrapFailed, "pdx"), problem(D, v1beta1.ReasonReplicationBroken, "pdx"),
				problem(D, v1beta1.ReasonReplicationError, "pdx"),
			}},
		{name: "a clone that failed before choosing a target is the group's",
			change: func(_ *problemsFixture, s *TopologySnapshot) {
				s.BootstrapPhase, s.BootstrapSource, s.BootstrapError = string(BootstrapPhaseFailed), "fresh-deploy", "no recipient"
				s.BootstrapFailure = &v1beta1.BootstrapFailureStatus{Source: "fresh-deploy", Message: "no recipient"}
			},
			degraded: "True/BootstrapFailed", recovery: "False/NoRecoveryPending",
			want: []v1beta1.TopologyProblem{problem(B, v1beta1.ReasonBootstrapFailed, ""), problem(D, v1beta1.ReasonBootstrapFailed, "")}},
		{name: "clone in progress",
			change: func(_ *problemsFixture, s *TopologySnapshot) {
				s.BootstrapPhase, s.BootstrapSource, s.BootstrapRecipient = string(BootstrapPhaseCloning), "reclone", "dr"
			},
			degraded: "False/Healthy", recovery: "False/NoRecoveryPending",
			want: []v1beta1.TopologyProblem{problem(B, v1beta1.ReasonCloning, "dr")}},
		{name: "a refusal hidden behind a divergence",
			change: func(f *problemsFixture, s *TopologySnapshot) {
				f.runner.SetGroupRefusal(f.fg, terminalMarkerRefusalKey, v1beta1.ReasonMetadataVersionUnsupported, "unreadable marker")
				dr := site(s, "dr")
				dr.RecoveryState, dr.DivergentGtid, dr.DivergentTxnCount = v1beta1.RecoveryStateBlocked, pdxUUID+":46", 1
				dr.DivergenceDetectedBy, dr.DivergenceComparedTo = v1beta1.DivergenceDetectorReplicaAudit, "iad"
				s.RecoveryState, s.RecoverySite, s.DivergenceDetectedBy = v1beta1.RecoveryStateBlocked, "dr", divergenceDetectedByAudit
			},
			degraded: "True/DivergentTransactions", recovery: "True/DivergentTransactions",
			want: []v1beta1.TopologyProblem{
				problem(D, v1beta1.ReasonMetadataVersionUnsupported, ""),
				problem(D, v1beta1.ReasonDivergentTransactions, "dr"),
				problem(R, v1beta1.ReasonDivergentTransactions, "dr"),
			}},
		{name: "two sites in recovery: the condition names one",
			change: func(_ *problemsFixture, s *TopologySnapshot) {
				pdx := site(s, "pdx")
				pdx.RecoveryState, pdx.ReplicationHealthy, pdx.Replication = v1beta1.RecoveryStateInProgress, false, nil
				dr := site(s, "dr")
				dr.RecoveryState, dr.LostGtid, dr.LostTxnCount, dr.LostComparedTo = v1beta1.RecoveryStateRecloneRequired, pdxUUID+":7", 1, "iad"
				dr.ReplicationHealthy, dr.Replication = false, nil
				s.RecoveryState, s.RecoverySite = v1beta1.RecoveryStateInProgress, "pdx"
			},
			degraded: "True/OwnTransactionsLost", recovery: "True/RecoveryInProgress",
			want: []v1beta1.TopologyProblem{
				problem(D, v1beta1.ReasonOwnTransactionsLost, "dr"),
				problem(R, v1beta1.ReasonOwnTransactionsLost, "dr"),
				problem(R, v1beta1.ReasonRecoveryInProgress, "pdx"),
			}},
		{name: "initializing is the group's",
			change: func(_ *problemsFixture, s *TopologySnapshot) {
				s.DegradedReason = v1beta1.ReasonInitializing
			},
			degraded: "Unknown/Initializing", recovery: "False/NoRecoveryPending",
			want: []v1beta1.TopologyProblem{problem(D, v1beta1.ReasonInitializing, "")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newProblemsFixture(t)
			snap := f.baseSnapshot()
			tc.change(f, &snap)
			got := f.write(snap)
			if d := conditionReason(got, v1beta1.ConditionDegraded); d != tc.degraded {
				t.Errorf("Degraded = %s, want %s (the ranking must not change)", d, tc.degraded)
			}
			if r := conditionReason(got, v1beta1.ConditionRecoveryPending); r != tc.recovery {
				t.Errorf("RecoveryPending = %s, want %s", r, tc.recovery)
			}
			if why := attributionUnknown(got); why != "" {
				t.Fatalf("the written attribution is not current: %s", why)
			}
			b := got.Status.TopologyProblems
			if !reflect.DeepEqual(b.Items, tc.want) {
				t.Errorf("items = %s\nwant    %s", formatProblems(b.Items), formatProblems(tc.want))
			}
			for _, name := range []string{v1beta1.ConditionDegraded, v1beta1.ConditionRecoveryPending, v1beta1.ConditionBootstrapping} {
				if c := apimeta.FindStatusCondition(got.Status.Conditions, name); c != nil && c.Status != metav1.ConditionFalse && !hasProblem(b.Items, name, c.Reason) {
					t.Errorf("%s=%s/%s is not attributed", name, c.Status, c.Reason)
				}
			}
			// A rewrite of the same snapshot is a no-op: the block is
			// deterministic and its digest survives the API round trip.
			before := got.ResourceVersion
			if again := f.write(snap); again.ResourceVersion != before {
				t.Errorf("rewriting the same snapshot wrote again (resourceVersion %s -> %s)", before, again.ResourceVersion)
			}
		})
	}
}

// TestTopologyProblems_DigestBindsTheStatusItDescribes: any change to a
// field the attribution describes, made by a writer that does not refresh
// it, makes it unknown.
func TestTopologyProblems_DigestBindsTheStatusItDescribes(t *testing.T) {
	f := newProblemsFixture(t)
	snap := f.baseSnapshot()
	pdx := site(&snap, "pdx")
	pdx.State, pdx.Replication, pdx.ReplicationHealthy = state.StateUnreachable, nil, false
	snap.DegradedReason = v1beta1.ReasonSiteUnhealthy
	stored := f.write(snap)
	if why := attributionUnknown(stored); why != "" {
		t.Fatalf("written attribution: %s", why)
	}
	for name, change := range map[string]func(*v1beta1.MysqlFailoverGroup){
		"Degraded reason": func(fg *v1beta1.MysqlFailoverGroup) {
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonReplicationBroken)
		},
		"Degraded message": func(fg *v1beta1.MysqlFailoverGroup) {
			apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionDegraded).Message += "."
		},
		"Ready": func(fg *v1beta1.MysqlFailoverGroup) {
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionTrue, v1beta1.ReasonHealthy)
		},
		"Bootstrapping (the bootstrap-only write)": func(fg *v1beta1.MysqlFailoverGroup) {
			setCond(fg, v1beta1.ConditionBootstrapping, metav1.ConditionFalse, v1beta1.ReasonBootstrapFailed)
		},
		"RecoveryPending removed": func(fg *v1beta1.MysqlFailoverGroup) {
			apimeta.RemoveStatusCondition(&fg.Status.Conditions, v1beta1.ConditionRecoveryPending)
		},
		"a site's state": func(fg *v1beta1.MysqlFailoverGroup) { fg.Status.Sites[2].State = v1beta1.SiteStateUnreachable },
		"a site's last probe": func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.Sites[1].LastProbeAnswer = v1beta1.SiteProbeAnswerWritable
		},
		"activeSite":         func(fg *v1beta1.MysqlFailoverGroup) { fg.Status.ActiveSite = "dr" },
		"topologyGeneration": func(fg *v1beta1.MysqlFailoverGroup) { fg.Status.TopologyGeneration++ },
		"bootstrapFailure": func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.BootstrapFailure = &v1beta1.BootstrapFailureStatus{Site: "pdx"}
		},
		"an item":         func(fg *v1beta1.MysqlFailoverGroup) { fg.Status.TopologyProblems.Items[0].Site = "dr" },
		"an item removed": func(fg *v1beta1.MysqlFailoverGroup) { fg.Status.TopologyProblems.Items = nil },
	} {
		fg := stored.DeepCopy()
		change(fg)
		if why := attributionUnknown(fg); why != "digest mismatch" {
			t.Errorf("%s changed: attributionUnknown = %q, want a digest mismatch", name, why)
		}
	}
	// Fields the attribution does not describe may change.
	fg := stored.DeepCopy()
	fg.Status.LastBackupTime = &metav1.Time{Time: time.Now()}
	setCond(fg, v1beta1.ConditionPITRArchiveReady, metav1.ConditionTrue, "Archiving")
	if why := attributionUnknown(fg); why != "" {
		t.Errorf("an unrelated field changed: attributionUnknown = %q", why)
	}
	// A new generation the manager has not applied.
	fg.Generation = stored.Status.TopologyProblems.ObservedGeneration + 1
	if why := attributionUnknown(fg); why != "older than the spec" {
		t.Errorf("unapplied generation: attributionUnknown = %q", why)
	}
}

// The bootstrap-only status write persists the failure at once and leaves
// the attribution unknown until the next full write.
func TestTopologyProblems_BootstrapOnlyWritePersistsTheFailure(t *testing.T) {
	f := newProblemsFixture(t)
	f.write(f.baseSnapshot())
	failure := &v1beta1.BootstrapFailureStatus{Site: "pdx", Source: "auto-clone", Message: "clone plugin error", ServerUUID: pdxUUID}
	if err := f.runner.updateBootstrappingCondition(context.Background(), f.nn, nil, f.generation(),
		BootstrapView{Phase: string(BootstrapPhaseFailed), Error: "clone plugin error", Source: "auto-clone", Target: "pdx", Failure: failure}); err != nil {
		t.Fatal(err)
	}
	var got v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), f.nn, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Status.BootstrapFailure, failure) {
		t.Fatalf("bootstrapFailure = %+v, want %+v", got.Status.BootstrapFailure, failure)
	}
	if why := attributionUnknown(&got); why != "digest mismatch" {
		t.Fatalf("after the bootstrap-only write: attributionUnknown = %q, want a digest mismatch", why)
	}
	got.Spec.Deployment = &v1beta1.DeploymentAPISpec{AdmitDuringNonActiveRecovery: true}
	if reason, waived := deploymentStability(&got, true); waived != nil {
		t.Fatalf("waived %v (%q) on an attribution the bootstrap-only write made stale", waived, reason)
	}
	// A new clone clears it.
	if err := f.runner.updateBootstrappingCondition(context.Background(), f.nn, nil, f.generation(),
		BootstrapView{Phase: string(BootstrapPhaseCloning), Source: "reclone", Recipient: "pdx"}); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Get(context.Background(), f.nn, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BootstrapFailure != nil {
		t.Fatalf("a new clone left bootstrapFailure %+v", got.Status.BootstrapFailure)
	}
}

// failedBootstrapManager returns a two-site manager (dc1 primary, dc2 a
// follower whose replication is stopped) that recorded a failed clone into
// dc2 while dc2 ran under uuid.
func failedBootstrapManager(t *testing.T, uuid string) (*TopologyManager, *mockMySQL) {
	t.Helper()
	dc1 := &mockMySQL{readOnly: false}
	dc2 := &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{IORunning: false, SQLRunning: false, SourceHost: "mysql-dc1"}}
	tm, _, _ := newTestTopologyManager(dc1, dc2)
	tm.mu.Lock()
	tm.sites[1].serverUUID = uuid
	tm.bootstrapSource = "auto-clone"
	tm.markBootstrapFailedLocked("dc2", uuid, errors.New("clone plugin error"))
	tm.mu.Unlock()
	return tm, dc2
}

// TestBootstrapFailure_RestoredAcrossARestartAndClearedSafely pins the
// durable half of #366: a standing clone failure is written to
// status.bootstrapFailure, a new manager restores it, and it ends exactly
// as one the manager saw itself would (the target replicates, reports
// another server_uuid, a new clone starts). An orphaned record is not
// restored; a stored status.sites[].serverUUID that differs from the
// record is no evidence against it (the bootstrap-only write that stored
// the failure can be newer than the full write that stored the sites).
func TestBootstrapFailure_RestoredAcrossARestartAndClearedSafely(t *testing.T) {
	tm, _ := failedBootstrapManager(t, pdxUUID)
	rec := tm.BootstrapFailure()
	if rec == nil || rec.Site != "dc2" || rec.Source != "auto-clone" || rec.Message != "clone plugin error" || rec.ServerUUID != pdxUUID || rec.FailedAt == nil {
		t.Fatalf("BootstrapFailure = %+v", rec)
	}
	// A new process restores it: Degraded and Bootstrapping report the
	// same target, with the same error.
	dc1 := &mockMySQL{readOnly: false}
	dc2 := &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{IORunning: false, SQLRunning: false, SourceHost: "mysql-dc1"}}
	restored, _, _ := newTestTopologyManager(dc1, dc2)
	if !restored.RestoreBootstrapFailure(rec) {
		t.Fatal("the recorded failure was not restored")
	}
	pollN(restored, 3)
	snap := restored.buildSnapshot(nil)
	if !bootstrapFailureStands(snap) || snap.BootstrapTarget != "dc2" || snap.BootstrapError != "clone plugin error" || degradedReason(snap) != v1beta1.ReasonBootstrapFailed {
		t.Fatalf("restored failure: stands=%t target=%q error=%q degraded=%s", bootstrapFailureStands(snap), snap.BootstrapTarget, snap.BootstrapError, degradedReason(snap))
	}
	if got := snap.BootstrapFailure; got == nil || got.Site != "dc2" || got.ServerUUID != pdxUUID || !got.FailedAt.Equal(rec.FailedAt) {
		t.Fatalf("the restored failure is not written back as recorded: %+v", got)
	}
	// It does not restore twice, or over a failure the manager holds.
	if restored.RestoreBootstrapFailure(rec) {
		t.Fatal("restored over a failure the manager already holds")
	}

	// The target replicates: resolved, and the record is cleared.
	dc2.mu.Lock()
	dc2.replicaStatusVal = &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-dc1"}
	dc2.mu.Unlock()
	pollN(restored, 4)
	if snap := restored.buildSnapshot(nil); bootstrapFailureStands(snap) || snap.BootstrapFailure != nil {
		t.Fatalf("target replicates: stands=%t record=%+v", bootstrapFailureStands(snap), snap.BootstrapFailure)
	}

	// The target reports another server_uuid than the failure recorded: a
	// later clone or a rebuild replaced it.
	rebuilt, _ := failedBootstrapManager(t, pdxUUID)
	rebuilt.mu.Lock()
	rebuilt.sites[1].serverUUID = iadUUID
	latched := rebuilt.latchBootstrapFailureResolutionLocked()
	rebuilt.mu.Unlock()
	if !latched || rebuilt.BootstrapFailure() != nil {
		t.Fatalf("another server_uuid did not resolve the failure: latched=%t record=%+v", latched, rebuilt.BootstrapFailure())
	}

	// Not restored: a target no longer configured, a manager that started
	// a bootstrap already.
	for name, tc := range map[string]struct {
		rec  v1beta1.BootstrapFailureStatus
		busy bool
	}{
		"target not configured":     {rec: v1beta1.BootstrapFailureStatus{Site: "lhr", ServerUUID: pdxUUID}},
		"bootstrap already running": {rec: *rec, busy: true},
	} {
		fresh, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		if tc.busy {
			fresh.mu.Lock()
			fresh.bootstrapPhase = BootstrapPhaseCloning
			fresh.mu.Unlock()
		}
		r := tc.rec
		if fresh.RestoreBootstrapFailure(&r) {
			t.Errorf("%s: restored", name)
		}
	}

	// A record with an unknown server_uuid on either side is restored:
	// nothing shows it stale.
	unknown := *rec
	unknown.ServerUUID = ""
	fresh, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	if !fresh.RestoreBootstrapFailure(&unknown) {
		t.Error("a record without a server_uuid was not restored")
	}
	// A record whose server_uuid the live site still reports stands; one
	// it no longer reports is resolved by the live sample, never by the
	// stored status.sites entry.
	for _, tc := range []struct {
		live  string
		stand bool
	}{{pdxUUID, true}, {iadUUID, false}} {
		next, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		if !next.RestoreBootstrapFailure(rec) {
			t.Fatalf("live %s: not restored", tc.live)
		}
		next.mu.Lock()
		next.sites[1].serverUUID = tc.live
		next.latchBootstrapFailureResolutionLocked()
		next.mu.Unlock()
		if stands := next.BootstrapFailure() != nil; stands != tc.stand {
			t.Errorf("live server_uuid %s: failure stands = %t, want %t", tc.live, stands, tc.stand)
		}
	}

	// A replaced manager in the same process hands its failure over.
	carried, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	if !carried.carryBootstrapFailure(tm) || carried.BootstrapFailure() == nil {
		t.Fatal("the replaced manager's failure was not carried over")
	}
	if fresh2, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true}); fresh2.carryBootstrapFailure(restored) {
		t.Fatal("a resolved failure was carried over")
	}
}

// TestStartManager_RestoresTheBootstrapFailure drives the runner's start:
// the failure recorded in status by the previous operator stands in the
// new manager.
func TestStartManager_RestoresTheBootstrapFailure(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	fg.Status.Sites = []v1beta1.SiteStatus{{Name: "dc1"}, {Name: "dc2", ServerUUID: pdxUUID}}
	fg.Status.BootstrapFailure = &v1beta1.BootstrapFailureStatus{Site: "dc2", Source: "reclone", Message: "clone plugin error", ServerUUID: pdxUUID}
	if err := r.startManager(context.Background(), fg, mustTopologyConfig(fg), nil); err != nil {
		t.Fatalf("startManager: %v", err)
	}
	mt := registeredManager(r, FailoverGroupNamespacedName(fg))
	if mt == nil {
		t.Fatal("no manager registered")
	}
	got := mt.tm.BootstrapFailure()
	if got == nil || got.Site != "dc2" || got.Source != "reclone" || got.Message != "clone plugin error" {
		t.Fatalf("restored failure = %+v", got)
	}
}
