package controller

import (
	"context"
	"log/slog"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

const (
	iadUUID = "11111111-1111-4111-8111-111111111111"
	pdxUUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
)

// nonActiveRecoveryGroup is a stable three-site group: iad active, pdx a
// PrimaryCandidate follower, dr a DisasterRecovery follower, all
// replicating and source-converged.
func nonActiveRecoveryGroup() *v1beta1.MysqlFailoverGroup {
	return &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: "db"},
		Spec: v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{
			{Name: "iad", ServerID: 101},
			{Name: "pdx", ServerID: 102},
			{Name: "dr", ServerID: 103, Role: v1beta1.SiteRoleDisasterRecovery},
		}},
		Status: v1beta1.MysqlFailoverGroupStatus{
			ActiveSite: "iad",
			Conditions: []metav1.Condition{
				{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonHealthy},
				{Type: v1beta1.ConditionDegraded, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonHealthy},
				{Type: v1beta1.ConditionRecoveryPending, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonNoRecoveryPending},
				{Type: v1beta1.ConditionBootstrapping, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonNotBootstrapping},
			},
			Sites: []v1beta1.SiteStatus{
				{Name: "iad", State: v1beta1.SiteStateWritable, LastProbeAnswer: v1beta1.SiteProbeAnswerWritable, ServerUUID: iadUUID,
					Replication: v1beta1.SiteReplicationNotApplicable},
				{Name: "pdx", State: v1beta1.SiteStateReadOnly, LastProbeAnswer: v1beta1.SiteProbeAnswerReadOnly, ServerUUID: pdxUUID,
					Replication:            v1beta1.SiteReplicationHealthy,
					SourceConvergenceState: v1beta1.SourceConvergenceConverged, SourceConvergenceReason: v1beta1.SourceReasonDirectSource},
				{Name: "dr", State: v1beta1.SiteStateReadOnly, LastProbeAnswer: v1beta1.SiteProbeAnswerReadOnly,
					Replication:            v1beta1.SiteReplicationHealthy,
					SourceConvergenceState: v1beta1.SourceConvergenceConverged, SourceConvergenceReason: v1beta1.SourceReasonDirectSource},
			},
		},
	}
}

func setCond(fg *v1beta1.MysqlFailoverGroup, typ string, status metav1.ConditionStatus, reason string) {
	setCondition(&fg.Status.Conditions, metav1.Condition{Type: typ, Status: status, Reason: reason})
}

// addProblem records a cause in fg's status.topologyProblems as the runner
// attributes it (site "" for the whole group). attribute stamps the digest
// once the fixture is complete.
func addProblem(fg *v1beta1.MysqlFailoverGroup, condition, reason, site string) {
	if fg.Status.TopologyProblems == nil {
		fg.Status.TopologyProblems = &v1beta1.TopologyProblemsStatus{}
	}
	fg.Status.TopologyProblems.Items = append(fg.Status.TopologyProblems.Items,
		v1beta1.TopologyProblem{Condition: condition, Reason: reason, Site: site})
}

// attribute stamps fg's status.topologyProblems as the runner's status
// write does: the causes recorded with addProblem (none when it recorded
// nothing: a complete, empty attribution), at fg's generation, which the
// same write stamps on the conditions it describes, with the digest over
// the status as it stands.
func attribute(fg *v1beta1.MysqlFailoverGroup) {
	var items []v1beta1.TopologyProblem
	if b := fg.Status.TopologyProblems; b != nil {
		items = b.Items
	}
	for i := range fg.Status.Conditions {
		if slices.Contains(topologyProblemsDigestConditions, fg.Status.Conditions[i].Type) {
			fg.Status.Conditions[i].ObservedGeneration = fg.Generation
		}
	}
	stampTopologyProblems(fg, items, fg.Generation)
}

func nonActiveSite(fg *v1beta1.MysqlFailoverGroup, name string) *v1beta1.SiteStatus {
	for i := range fg.Status.Sites {
		if fg.Status.Sites[i].Name == name {
			return &fg.Status.Sites[i]
		}
	}
	panic("no site " + name)
}

// brokenReplica makes site a follower whose replication stopped and whose
// restart failed, as the topology manager reports it.
func brokenReplica(fg *v1beta1.MysqlFailoverGroup, site string) {
	s := nonActiveSite(fg, site)
	s.Replication = v1beta1.SiteReplicationBroken
	s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergencePending, v1beta1.SourceReasonMutationFailed
	setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonReplicationBroken)
	setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
	addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationBroken, site)
	addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationSourceMismatch, site)
}

// divergentOldPrimary makes site a returning old primary that holds
// transactions the primary lacks and waits for its reclone.
func divergentOldPrimary(fg *v1beta1.MysqlFailoverGroup, site string) {
	s := nonActiveSite(fg, site)
	s.Replication, s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SiteReplicationBroken, "", ""
	s.RecoveryState, s.DivergenceDetectedBy = v1beta1.RecoveryStateBlocked, v1beta1.DivergenceDetectorOldPrimaryRecovery
	s.DivergentGtid, s.DivergenceComparedTo = pdxUUID+":46", "iad"
	setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonDivergentTransactions)
	setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonDivergentTransactions)
	setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
	addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonDivergentTransactions, site)
	addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationSourceMismatch, site)
	addProblem(fg, v1beta1.ConditionRecoveryPending, v1beta1.ReasonDivergentTransactions, site)
}

// unreachableReplica makes site unreachable while iad stays primary.
func unreachableReplica(fg *v1beta1.MysqlFailoverGroup, site string) {
	s := nonActiveSite(fg, site)
	s.State, s.Replication = v1beta1.SiteStateUnreachable, v1beta1.SiteReplicationUnknown
	setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonSiteUnhealthy)
	addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonSiteUnhealthy, site)
}

// TestDeploymentAdmissionNonActiveRecoveryMatrix pins the
// spec.deployment.admitDuringNonActiveRecovery matrix (#323): each case is
// evaluated with the policy off (the default contract, unchanged) and on.
// A waived case lists the sites the deployment API reports; every other
// case keeps refusing, with the policy's reason.
func TestDeploymentAdmissionNonActiveRecoveryMatrix(t *testing.T) {
	served := map[string]bool{}
	defer func() {
		// The deployment API doc's reason table lists exactly the reasons
		// a waived site is reported with.
		documented := nonActiveRecoveryDocReasons(t)
		if !reflect.DeepEqual(documented, served) {
			t.Errorf("nonActiveRecovery[].reason: documented %v, the matrix waives with %v", documented, served)
		}
	}()
	for _, tc := range []struct {
		name   string
		change func(*v1beta1.MysqlFailoverGroup)
		off    string
		on     string
		waived []NonActiveSiteRecovery
		// unattributed leaves status.topologyProblems as change left it
		// (absent unless it set one); afterAttribution changes the status
		// after the digest was stamped.
		unattributed     bool
		afterAttribution func(*v1beta1.MysqlFailoverGroup)
	}{
		{name: "healthy", change: func(*v1beta1.MysqlFailoverGroup) {}},

		// Waived: the recovery is a non-active site's own.
		{name: "divergent old primary awaiting reclone", change: func(fg *v1beta1.MysqlFailoverGroup) { divergentOldPrimary(fg, "pdx") },
			off: v1beta1.ReasonDivergentTransactions, waived: []NonActiveSiteRecovery{{"pdx", string(v1beta1.UnstableReasonRecoveryBlocked)}}},
		{name: "unreachable replica", change: func(fg *v1beta1.MysqlFailoverGroup) { unreachableReplica(fg, "pdx") },
			off: v1beta1.ReasonSiteUnhealthy, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSiteNotReady}}},
		{name: "broken replica, restart failed", change: func(fg *v1beta1.MysqlFailoverGroup) { brokenReplica(fg, "pdx") },
			off: v1beta1.ReasonReplicationBroken, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSourceConvergencePending}}},
		{name: "broken replica without a source", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			s := nonActiveSite(fg, "pdx")
			s.SourceConvergenceState, s.SourceConvergenceReason = "", ""
		}, off: v1beta1.ReasonReplicationBroken, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonReplicationNotRunning}}},
		{name: "replication error on a broken replica", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			nonActiveSite(fg, "pdx").ReplicationError = "Error 1062 executing row event"
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonReplicationError)
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationError, "pdx")
		}, off: v1beta1.ReasonReplicationError, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSourceConvergencePending}}},
		{name: "replica status unreadable", change: func(fg *v1beta1.MysqlFailoverGroup) {
			s := nonActiveSite(fg, "pdx")
			s.Replication = v1beta1.SiteReplicationUnknown
			s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergencePending, v1beta1.SourceReasonProbeFailed
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonReplicationSourceMismatch)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationSourceMismatch, "pdx")
		}, off: v1beta1.ReasonReplicationSourceMismatch, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSourceConvergencePending}}},
		{name: "replica holding transactions the primary lacks", change: func(fg *v1beta1.MysqlFailoverGroup) {
			s := nonActiveSite(fg, "pdx")
			s.RecoveryState, s.DivergenceDetectedBy = v1beta1.RecoveryStateBlocked, v1beta1.DivergenceDetectorReplicaAudit
			s.DivergentGtid = pdxUUID + ":46-47"
			s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergenceBlocked, v1beta1.SourceReasonGTIDDiverged
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonDivergentTransactions)
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonDivergentTransactions)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonDivergentTransactions, "pdx")
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationSourceMismatch, "pdx")
			addProblem(fg, v1beta1.ConditionRecoveryPending, v1beta1.ReasonDivergentTransactions, "pdx")
		}, off: v1beta1.UnstableReasonNotReady, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSourceConvergenceBlocked}}},
		{name: "own transactions lost", change: func(fg *v1beta1.MysqlFailoverGroup) {
			s := nonActiveSite(fg, "pdx")
			s.Replication, s.RecoveryState, s.LostGtid, s.LostComparedTo = v1beta1.SiteReplicationBroken, v1beta1.RecoveryStateRecloneRequired, pdxUUID+":7", "iad"
			s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergenceBlocked, v1beta1.SourceReasonOwnTransactionsLost
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonOwnTransactionsLost)
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonOwnTransactionsLost)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonOwnTransactionsLost, "pdx")
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationSourceMismatch, "pdx")
			addProblem(fg, v1beta1.ConditionRecoveryPending, v1beta1.ReasonOwnTransactionsLost, "pdx")
		}, off: v1beta1.ReasonOwnTransactionsLost, waived: []NonActiveSiteRecovery{{"pdx", string(v1beta1.UnstableReasonRecloneRequired)}}},
		{name: "old primary being reattached", change: func(fg *v1beta1.MysqlFailoverGroup) {
			s := nonActiveSite(fg, "pdx")
			s.Replication, s.RecoveryState, s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SiteReplicationUnknown, v1beta1.RecoveryStateInProgress, "", ""
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonRecoveryInProgress)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationSourceMismatch, "pdx")
			addProblem(fg, v1beta1.ConditionRecoveryPending, v1beta1.ReasonRecoveryInProgress, "pdx")
		}, off: v1beta1.ReasonRecoveryInProgress, waived: []NonActiveSiteRecovery{{"pdx", string(v1beta1.UnstableReasonRecoveryInProgress)}}},
		{name: "two non-active sites", change: func(fg *v1beta1.MysqlFailoverGroup) {
			divergentOldPrimary(fg, "pdx")
			unreachableReplica(fg, "dr")
		}, off: v1beta1.ReasonSiteUnhealthy, waived: []NonActiveSiteRecovery{{"pdx", string(v1beta1.UnstableReasonRecoveryBlocked)}, {"dr", v1beta1.UnstableReasonSiteNotReady}}},
		{name: "broken ReadOnly reader", change: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Sites[2].Role = v1beta1.SiteRoleReadOnly
			nonActiveSite(fg, "dr").Replication = v1beta1.SiteReplicationBroken
		}, off: v1beta1.UnstableReasonReplicationNotRunning, waived: []NonActiveSiteRecovery{{"dr", v1beta1.UnstableReasonReplicationNotRunning}}},

		// Refused with the policy too.
		{name: "ordered update", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			fg.Status.UpdatePhase = v1beta1.UpdatePhaseUpdateReplica
		}, off: v1beta1.UnstableReasonOrderedUpdate, on: v1beta1.UnstableReasonOrderedUpdate},
		{name: "planned failover", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "dr")
			fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{RunID: "run-1", Phase: v1beta1.PlannedFailoverPhaseDraining, TargetSite: "pdx"}
		}, off: v1beta1.UnstableReasonPlannedFailover, on: v1beta1.UnstableReasonPlannedFailover},
		{name: "restore in place", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceRestoring}
		}, off: v1beta1.UnstableReasonRestoreInPlace, on: v1beta1.UnstableReasonRestoreInPlace},
		{name: "post-restore reclone", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			nonActiveSite(fg, "pdx").SourceConvergenceReason = v1beta1.SourceReasonRestorePeerHold
			fg.Status.RestoreReclones = &v1beta1.RestoreReclonesStatus{ConfirmToken: "t", Phase: v1beta1.RestoreReclonesDraining, Pending: []string{"pdx"}}
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonRestoreReclonePending)
		}, off: v1beta1.UnstableReasonRestoreReclonePending, on: v1beta1.UnstableReasonRestoreReclonePending},
		{name: "dragonfly upgrade", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			fg.Status.Dragonfly = &v1beta1.DragonflyStatus{Phase: v1beta1.DragonflyPhaseReady, Upgrade: &v1beta1.DragonflyUpgradeStatus{Phase: v1beta1.DragonflyUpgradePhaseUpdatingActive}}
		}, off: v1beta1.UnstableReasonDragonflyUpgrade, on: v1beta1.UnstableReasonDragonflyUpgrade},
		{name: "dragonfly degraded", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			fg.Status.Dragonfly = &v1beta1.DragonflyStatus{Phase: v1beta1.DragonflyPhaseDegraded}
		}, off: v1beta1.UnstableReasonDragonflyDegraded, on: v1beta1.UnstableReasonDragonflyDegraded},
		{name: "clone into the recovering site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			divergentOldPrimary(fg, "pdx")
			setCond(fg, v1beta1.ConditionBootstrapping, metav1.ConditionTrue, v1beta1.ReasonCloning)
		}, off: v1beta1.ReasonDivergentTransactions, on: v1beta1.ReasonCloning},
		{name: "failed clone", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonBootstrapFailed)
		}, off: v1beta1.ReasonBootstrapFailed, on: v1beta1.ReasonBootstrapFailed},
		{name: "primary not writable", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "dr")
			nonActiveSite(fg, "iad").State = v1beta1.SiteStateReadOnly
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.UnstableReasonNoPrimary},
		{name: "no active site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "dr")
			fg.Status.ActiveSite = ""
		}, off: v1beta1.UnstableReasonNoPrimary, on: v1beta1.UnstableReasonNoPrimary},
		{name: "second writable site behind a replication reason", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// Degraded is last-writer-wins: a replica's ReplicationBroken
			// overwrote SplitBrain. The per-site states still show it.
			brokenReplica(fg, "dr")
			nonActiveSite(fg, "pdx").State = v1beta1.SiteStateWritable
		}, off: v1beta1.ReasonReplicationBroken, on: v1beta1.UnstableReasonSiteNotReady},
		{name: "unclassified site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "dr")
			nonActiveSite(fg, "pdx").State = v1beta1.SiteStateUnknown
		}, off: v1beta1.ReasonReplicationBroken, on: v1beta1.UnstableReasonSiteNotReady},
		{name: "topology alert", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonSplitBrain)
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonSplitBrain, "")
		}, off: v1beta1.ReasonSplitBrain, on: v1beta1.ReasonSplitBrain},
		{name: "workload refused", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonWorkloadSelectorMismatch)
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonWorkloadSelectorMismatch, "")
		}, off: v1beta1.ReasonWorkloadSelectorMismatch, on: v1beta1.ReasonWorkloadSelectorMismatch},
		{name: "own transactions lost on the active site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			iad := nonActiveSite(fg, "iad")
			iad.RecoveryState, iad.LostGtid = v1beta1.RecoveryStateRecloneRequired, "6f1c2a4e-4b7d-4a1f-9a0e-2d5b8c3f7e10:7"
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonOwnTransactionsLost)
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonOwnTransactionsLost},
		{name: "recovery on the active site behind a waived reason", change: func(fg *v1beta1.MysqlFailoverGroup) {
			divergentOldPrimary(fg, "pdx")
			nonActiveSite(fg, "iad").RecoveryState = v1beta1.RecoveryStateInProgress
		}, off: string(v1beta1.UnstableReasonRecoveryInProgress), on: string(v1beta1.UnstableReasonRecoveryInProgress)},
		{name: "recovery condition no site explains", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonRecoveryInProgress)
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonRecoveryInProgress},
		{name: "replication condition no waived site explains", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonReplicationError)
		}, off: v1beta1.ReasonReplicationError, on: v1beta1.ReasonReplicationError},
		{name: "source correction the operator suppresses", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "dr")
			s := nonActiveSite(fg, "pdx")
			s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergencePending, v1beta1.SourceReasonSourceMismatch
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.UnstableReasonSourceConvergencePending},
		{name: "unconverged follower behind a waived Ready", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			s := nonActiveSite(fg, "dr")
			s.SourceConvergenceState, s.SourceConvergenceReason = "", ""
		}, off: v1beta1.ReasonReplicationBroken, on: v1beta1.UnstableReasonNotReady},
		{name: "Ready false for another reason", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonInitFromBackupInProgress)
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.UnstableReasonNotReady},
		{name: "Ready false that only a reader would explain", change: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Sites[2].Role = v1beta1.SiteRoleReadOnly
			nonActiveSite(fg, "dr").Replication = v1beta1.SiteReplicationBroken
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
		}, off: v1beta1.UnstableReasonNotReady, on: v1beta1.UnstableReasonNotReady},
		{name: "site not observed", change: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Sites = append(fg.Spec.Sites, v1beta1.SiteSpec{Name: "lhr", ServerID: 104})
			unreachableReplica(fg, "pdx")
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.UnstableReasonSiteNotObserved},
		{name: "revocation pending", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			fg.Annotations = map[string]string{v1beta1.RevokeDeploymentLeasesAnnotation: "1"}
		}, off: v1beta1.UnstableReasonDeploymentRevocationPending, on: v1beta1.UnstableReasonDeploymentRevocationPending},

		// #364 review: waived only with positive evidence.
		{name: "audit warning on a healthy follower beside a reattachment", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// The audit block ranks above the rejoin in RecoveryPending.
			pdx := nonActiveSite(fg, "pdx")
			pdx.Replication, pdx.RecoveryState, pdx.SourceConvergenceState, pdx.SourceConvergenceReason = v1beta1.SiteReplicationUnknown, v1beta1.RecoveryStateInProgress, "", ""
			dr := nonActiveSite(fg, "dr")
			dr.RecoveryState, dr.DivergenceDetectedBy, dr.DivergentGtid = v1beta1.RecoveryStateBlocked, v1beta1.DivergenceDetectorReplicaAudit, pdxUUID+":46"
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonDivergentTransactions)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationSourceMismatch, "pdx")
			addProblem(fg, v1beta1.ConditionRecoveryPending, v1beta1.ReasonRecoveryInProgress, "pdx")
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonDivergentTransactions, "dr")
			addProblem(fg, v1beta1.ConditionRecoveryPending, v1beta1.ReasonDivergentTransactions, "dr")
		}, off: string(v1beta1.UnstableReasonRecoveryInProgress), waived: []NonActiveSiteRecovery{{"pdx", string(v1beta1.UnstableReasonRecoveryInProgress)}}},
		{name: "audit block and an attributed own loss on one site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			s := nonActiveSite(fg, "pdx")
			s.Replication = v1beta1.SiteReplicationBroken
			s.RecoveryState, s.DivergenceDetectedBy, s.DivergentGtid = v1beta1.RecoveryStateBlocked, v1beta1.DivergenceDetectorReplicaAudit, pdxUUID+":46"
			s.LostGtid, s.LostComparedTo = pdxUUID+":7", "iad"
			s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergenceBlocked, v1beta1.SourceReasonOwnTransactionsLost
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonDivergentTransactions)
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonDivergentTransactions)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
		}, off: v1beta1.UnstableReasonNotReady, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSourceConvergenceBlocked}}},
		{name: "reattachment while the operator suppresses source correction", change: func(fg *v1beta1.MysqlFailoverGroup) {
			s := nonActiveSite(fg, "pdx")
			s.Replication, s.RecoveryState = v1beta1.SiteReplicationUnknown, v1beta1.RecoveryStateInProgress
			s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergencePending, v1beta1.SourceReasonSourceMismatch
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonRecoveryInProgress)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
		}, off: v1beta1.ReasonRecoveryInProgress, on: v1beta1.ReasonRecoveryInProgress},
		{name: "unreachable site with a suppressed source correction from its last poll", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			s := nonActiveSite(fg, "pdx")
			s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergencePending, v1beta1.SourceReasonSourceMismatch
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "unreachable site that answered writable", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// The debounce still publishes Unreachable.
			unreachableReplica(fg, "pdx")
			nonActiveSite(fg, "pdx").LastProbeAnswer = v1beta1.SiteProbeAnswerWritable
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "unreachable former primary whose fence was never confirmed", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			s := nonActiveSite(fg, "pdx")
			s.LastProbeAnswer, s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SiteProbeAnswerWritable, "", ""
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "read-only site that answered writable", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			nonActiveSite(fg, "pdx").LastProbeAnswer = v1beta1.SiteProbeAnswerWritable
		}, off: v1beta1.ReasonReplicationBroken, on: v1beta1.ReasonReplicationBroken},
		{name: "site with no answer on record", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			nonActiveSite(fg, "pdx").LastProbeAnswer = ""
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "active server_uuid unknown", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			nonActiveSite(fg, "iad").ServerUUID = ""
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "divergent set holding the active site's own transactions", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// The primary reuses GTIDs it lost; pdx holds the originals.
			s := nonActiveSite(fg, "pdx")
			s.Replication = v1beta1.SiteReplicationBroken
			s.RecoveryState, s.DivergenceDetectedBy, s.DivergentGtid = v1beta1.RecoveryStateBlocked, v1beta1.DivergenceDetectorReplicaAudit, iadUUID+":90-95"
			s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergenceBlocked, v1beta1.SourceReasonGTIDDiverged
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonDivergentTransactions)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
		}, off: v1beta1.UnstableReasonNotReady, on: v1beta1.UnstableReasonNotReady},
		{name: "divergent set under an earlier server_uuid of the active site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			divergentOldPrimary(fg, "pdx")
			const earlier = "22222222-2222-4222-8222-222222222222"
			fg.Annotations = map[string]string{v1beta1.ServerUUIDHistoryAnnotation: `{"iad":["` + earlier + `","` + iadUUID + `"]}`}
			nonActiveSite(fg, "pdx").DivergentGtid = pdxUUID + ":46," + earlier + ":3"
		}, off: v1beta1.ReasonDivergentTransactions, on: v1beta1.ReasonDivergentTransactions},
		{name: "source blocked on a divergence with no recorded set", change: func(fg *v1beta1.MysqlFailoverGroup) {
			s := nonActiveSite(fg, "pdx")
			s.Replication = v1beta1.SiteReplicationBroken
			s.SourceConvergenceState, s.SourceConvergenceReason = v1beta1.SourceConvergenceBlocked, v1beta1.SourceReasonGTIDDiverged
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonReplicationSourceMismatch)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
		}, off: v1beta1.ReasonReplicationSourceMismatch, on: v1beta1.ReasonReplicationSourceMismatch},
		{name: "own loss held only by another site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			s := nonActiveSite(fg, "pdx")
			s.RecoveryState, s.LostGtid, s.LostComparedTo = v1beta1.RecoveryStateRecloneRequired, pdxUUID+":7", "dr"
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonOwnTransactionsLost)
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonOwnTransactionsLost)
		}, off: v1beta1.ReasonOwnTransactionsLost, on: v1beta1.ReasonOwnTransactionsLost},
		{name: "own loss restored without its set", change: func(fg *v1beta1.MysqlFailoverGroup) {
			s := nonActiveSite(fg, "pdx")
			s.Replication, s.RecoveryState = v1beta1.SiteReplicationBroken, v1beta1.RecoveryStateRecloneRequired
			setCond(fg, v1beta1.ConditionRecoveryPending, metav1.ConditionTrue, v1beta1.ReasonOwnTransactionsLost)
			setCond(fg, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonReplicationUnhealthy)
		}, off: v1beta1.ReasonOwnTransactionsLost, on: v1beta1.ReasonOwnTransactionsLost},
		{name: "active site's GTID set could not be read", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			nonActiveSite(fg, "pdx").SourceConvergenceReason = v1beta1.SourceReasonActiveProbeFailed
		}, off: v1beta1.ReasonReplicationBroken, on: v1beta1.ReasonReplicationBroken},
		{name: "replication error on a follower that replicates", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			nonActiveSite(fg, "pdx").ReplicationError = "Error 1062 executing row event"
			nonActiveSite(fg, "dr").ReplicationError = "error reconnecting to source"
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonReplicationError)
		}, off: v1beta1.ReasonReplicationError, on: v1beta1.ReasonReplicationError},
		{name: "replication error no site reports", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonReplicationError)
		}, off: v1beta1.ReasonReplicationError, on: v1beta1.ReasonReplicationError},
		{name: "failed clone reported before Degraded shows it", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			// The bootstrap-only write changes Bootstrapping, and not the
			// attribution: its digest no longer matches.
			setCond(fg, v1beta1.ConditionBootstrapping, metav1.ConditionFalse, v1beta1.ReasonBootstrapFailed)
			fg.Status.BootstrapFailure = &v1beta1.BootstrapFailureStatus{Site: "pdx", Source: "auto-clone"}
		}, off: v1beta1.ReasonReplicationBroken, on: v1beta1.ReasonReplicationBroken},
		{name: "failed clone into a non-active site, attributed", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			setCond(fg, v1beta1.ConditionDegraded, metav1.ConditionTrue, v1beta1.ReasonBootstrapFailed)
			setCond(fg, v1beta1.ConditionBootstrapping, metav1.ConditionFalse, v1beta1.ReasonBootstrapFailed)
			fg.Status.BootstrapFailure = &v1beta1.BootstrapFailureStatus{Site: "pdx", Source: "auto-clone", ServerUUID: pdxUUID}
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonBootstrapFailed, "pdx")
			addProblem(fg, v1beta1.ConditionBootstrapping, v1beta1.ReasonBootstrapFailed, "pdx")
		}, off: v1beta1.ReasonBootstrapFailed, on: v1beta1.ReasonBootstrapFailed},
		{name: "failed clone hidden behind a split brain", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// A cross-site alert outranks BootstrapFailed in Degraded;
			// the attribution still lists it.
			unreachableReplica(fg, "pdx")
			setCond(fg, v1beta1.ConditionBootstrapping, metav1.ConditionFalse, v1beta1.ReasonBootstrapFailed)
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonBootstrapFailed, "pdx")
			addProblem(fg, v1beta1.ConditionBootstrapping, v1beta1.ReasonBootstrapFailed, "pdx")
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "resolved failed clone beside an unreachable replica", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// Bootstrapping keeps the last clone's outcome after its
			// target replicated again; the attribution lists no cause.
			setCond(fg, v1beta1.ConditionBootstrapping, metav1.ConditionFalse, v1beta1.ReasonBootstrapFailed)
			unreachableReplica(fg, "pdx")
		}, off: v1beta1.ReasonSiteUnhealthy, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSiteNotReady}}},

		// #366: the attribution must be current, complete and admit every
		// cause it lists.
		{name: "attribution absent (an operator from before it)", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			fg.Status.TopologyProblems = nil
		}, unattributed: true, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "attribution stale after an older operator rewrote a site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			c := nonActiveSite(fg, "dr")
			c.State = v1beta1.SiteStateUnreachable
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "attribution stale after a message-only change", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			setCondition(&fg.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue,
				Reason: v1beta1.ReasonSiteUnhealthy, Message: "dr unreachable while iad is primary"})
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "attribution truncated", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.TopologyProblems.Truncated = true
			fg.Status.TopologyProblems.Digest = topologyProblemsDigest(&fg.Status)
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "attribution of an unknown layout", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.TopologyProblems.Version = v1beta1.TopologyProblemsVersion + 1
			fg.Status.TopologyProblems.Digest = topologyProblemsDigest(&fg.Status)
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "attribution older than the spec", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Generation++
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "attribution newer than the object", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// A read that lags the write (an older object from a cache)
			// is not the object the attribution describes.
			fg.Generation = 3
			unreachableReplica(fg, "pdx")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Generation--
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "a described condition from another generation", change: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Generation = 3
			unreachableReplica(fg, "pdx")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			// Digest recomputed: only the generation check can refuse.
			apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionDegraded).ObservedGeneration = 2
			fg.Status.TopologyProblems.Digest = topologyProblemsDigest(&fg.Status)
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "attribution that does not name the condition's reason", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			fg.Status.TopologyProblems.Items = nil
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "global blocker hidden behind a waivable replica reason", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// Degraded shows pdx's broken channel; the attribution also
			// lists a cause of the whole group that the per-site states
			// do not show.
			brokenReplica(fg, "pdx")
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonCrossSiteAlert, "")
		}, off: v1beta1.ReasonReplicationBroken, on: v1beta1.ReasonReplicationBroken},
		{name: "refusal hidden behind a divergence", change: func(fg *v1beta1.MysqlFailoverGroup) {
			divergentOldPrimary(fg, "pdx")
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonMetadataVersionUnsupported, "")
		}, off: v1beta1.ReasonDivergentTransactions, on: v1beta1.ReasonDivergentTransactions},
		{name: "cause on the active site hidden behind a waivable reason", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// A leftover channel on the primary reports an error; the
			// condition shows pdx's.
			brokenReplica(fg, "pdx")
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationError, "iad")
		}, off: v1beta1.ReasonReplicationBroken, on: v1beta1.ReasonReplicationBroken},
		{name: "two simultaneous site problems, both waivable", change: func(fg *v1beta1.MysqlFailoverGroup) {
			brokenReplica(fg, "pdx")
			unreachableReplica(fg, "dr")
		}, off: v1beta1.ReasonSiteUnhealthy, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSourceConvergencePending}, {"dr", v1beta1.UnstableReasonSiteNotReady}}},
		{name: "two simultaneous site problems, one on a replicating follower", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// dr replicates (its threads run) with an error: not a
			// candidate, so its cause refuses the waiver.
			unreachableReplica(fg, "pdx")
			nonActiveSite(fg, "dr").ReplicationError = "error reconnecting to source"
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationError, "dr")
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "lag on a follower beside a waived site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			nonActiveSite(fg, "dr").Replication = v1beta1.SiteReplicationLagging
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonReplicationLagging, "dr")
		}, off: v1beta1.ReasonSiteUnhealthy, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSiteNotReady}}},
		{name: "clone attempt without an outcome into the site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			fg.Annotations = map[string]string{v1beta1.CloneServerUUIDAnnotation: `{"pdx":{"serverUUID":"` + pdxUUID + `"}}`}
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "unreadable record of clone attempts", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			fg.Annotations = map[string]string{v1beta1.CloneServerUUIDAnnotation: `{`}
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "null record of clone attempts", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// Decodes to no map at all: malformed, not empty.
			unreachableReplica(fg, "pdx")
			fg.Annotations = map[string]string{v1beta1.CloneServerUUIDAnnotation: `null`}
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "array record of clone attempts", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			fg.Annotations = map[string]string{v1beta1.CloneServerUUIDAnnotation: `["pdx"]`}
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "clone attempt recorded without a server_uuid", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// The operator's store ignores such an entry; the waiver
			// still treats the site as cloning.
			unreachableReplica(fg, "pdx")
			fg.Annotations = map[string]string{v1beta1.CloneServerUUIDAnnotation: `{"pdx":null}`}
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "empty record of clone attempts", change: func(fg *v1beta1.MysqlFailoverGroup) {
			unreachableReplica(fg, "pdx")
			fg.Annotations = map[string]string{v1beta1.CloneServerUUIDAnnotation: `{}`}
		}, off: v1beta1.ReasonSiteUnhealthy, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSiteNotReady}}},
		{name: "clone attempt into another site", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// The record names dr, which is not waived and replicates.
			unreachableReplica(fg, "pdx")
			fg.Annotations = map[string]string{v1beta1.CloneServerUUIDAnnotation: `{"dr":{"serverUUID":"` + pdxUUID + `"}}`}
		}, off: v1beta1.ReasonSiteUnhealthy, waived: []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSiteNotReady}}},
		{name: "active site changed since the attribution", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// The attribution was written with iad active; a write that
			// did not refresh it names another site (the digest covers
			// activeSite).
			unreachableReplica(fg, "pdx")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.ActiveSite = "dr"
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "queued peer released after the attribution", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// The attribution was computed with dr queued, so dr's
			// replication error was not listed; dr then left the queue
			// with its threads running and the error reported. dr's error
			// must not stay hidden while pdx is waived: the digest covers
			// the queue (TestTopologyProblems_DigestCoversTheRestoreRecloneQueue
			// pins that alone), and the listed RestoreReclonePending refuses
			// the waiver as well.
			unreachableReplica(fg, "pdx")
			fg.Status.RestoreReclones = &v1beta1.RestoreReclonesStatus{ConfirmToken: "t", Phase: v1beta1.RestoreReclonesDraining, Pending: []string{"dr"}}
			nonActiveSite(fg, "dr").ReplicationError = "Error 1062 executing row event"
			addProblem(fg, v1beta1.ConditionDegraded, v1beta1.ReasonRestoreReclonePending, "dr")
		}, afterAttribution: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.RestoreReclones.Pending = nil
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
		{name: "unreachable peer queued for its post-restore reclone", change: func(fg *v1beta1.MysqlFailoverGroup) {
			// The runner keeps SiteUnhealthy over RestoreReclonePending,
			// and the peer carries no RestorePeerHold: only the queue
			// guard refuses.
			unreachableReplica(fg, "pdx")
			fg.Status.RestoreReclones = &v1beta1.RestoreReclonesStatus{ConfirmToken: "t", Phase: v1beta1.RestoreReclonesDraining, Pending: []string{"pdx"}}
		}, off: v1beta1.ReasonSiteUnhealthy, on: v1beta1.ReasonSiteUnhealthy},
	} {
		for _, w := range tc.waived {
			served[w.Reason] = true
		}
		t.Run(tc.name, func(t *testing.T) {
			fg := nonActiveRecoveryGroup()
			tc.change(fg)
			if !tc.unattributed {
				attribute(fg)
			}
			if tc.afterAttribution != nil {
				tc.afterAttribution(fg)
			}
			off, offWaived := deploymentStability(fg, false)
			if off != tc.off || offWaived != nil {
				t.Errorf("policy off: %q %v, want %q and nothing waived", off, offWaived, tc.off)
			}
			if got := DeploymentUnstableReason(fg); got != off {
				t.Errorf("DeploymentUnstableReason = %q, want the policy-off reason %q", got, off)
			}
			on, waived := deploymentStability(fg, true)
			if on != tc.on || !reflect.DeepEqual(waived, tc.waived) {
				t.Errorf("policy on: %q %v, want %q %v", on, waived, tc.on, tc.waived)
			}
		})
	}
}

// The lease manager applies the policy from the group's spec to grants and
// GET, and only there: UnstableReason, which the paced rollout admits
// groups by, stays the default contract.
func TestDeploymentAdmissionPolicyGrantsAndKeepsPacerStrict(t *testing.T) {
	m, fg, _ := deploymentLeaseFixture(t)
	nonActiveSite(fg, "iad").ServerUUID = iadUUID
	nonActiveSite(fg, "pdx").LastProbeAnswer = v1beta1.SiteProbeAnswerReadOnly
	unreachableReplica(fg, "pdx")
	if err := m.client.Status().Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	if reason, waived := m.AdmissionReason(fg); reason != v1beta1.ReasonSiteUnhealthy || waived != nil {
		t.Fatalf("policy off: AdmissionReason = %q %v, want %s", reason, waived, v1beta1.ReasonSiteUnhealthy)
	}
	_, err := m.Grant(context.Background(), fg, "migration", "op1", "tenant", "tenant-ns", "deployer", 30)
	requireDeploymentError(t, err, 423, "unstable")

	fg.Spec.Deployment = &v1beta1.DeploymentAPISpec{AdmitDuringNonActiveRecovery: true}
	if err := m.client.Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	// The topology manager's next status write attributes the problem for
	// the generation that enabled the policy.
	attribute(fg)
	if err := m.client.Status().Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	want := []NonActiveSiteRecovery{{"pdx", v1beta1.UnstableReasonSiteNotReady}}
	if reason, waived := m.AdmissionReason(fg); reason != "" || !reflect.DeepEqual(waived, want) {
		t.Fatalf("policy on: AdmissionReason = %q %v, want stable with %v", reason, waived, want)
	}
	if reason := m.UnstableReason(fg); reason != v1beta1.ReasonSiteUnhealthy {
		t.Fatalf("UnstableReason with the policy = %q, want the default %s", reason, v1beta1.ReasonSiteUnhealthy)
	}
	grantDeploymentLease(t, m, fg, "migration", "op1", 30)
	grantDeploymentLease(t, m, fg, "failover-hold", "op1", 30)
	if _, leases, err := m.Snapshot(context.Background(), fg); err != nil || len(leases) != 2 {
		t.Fatalf("Snapshot = %v %v, want both leases", leases, err)
	}
}

// The waiver never outranks the manager's own gates: a planned-failover
// claim, an automation hold or a group refusal the conditions do not show
// still refuse.
func TestDeploymentAdmissionPolicyKeepsManagerGates(t *testing.T) {
	newGroup := func() *v1beta1.MysqlFailoverGroup {
		fg := nonActiveRecoveryGroup()
		fg.Spec.Deployment = &v1beta1.DeploymentAPISpec{AdmitDuringNonActiveRecovery: true}
		divergentOldPrimary(fg, "pdx")
		attribute(fg)
		return fg
	}
	m := NewDeploymentLeaseManager(nil, nil, nil)
	fg := newGroup()
	if reason, waived := m.AdmissionReason(fg); reason != "" || len(waived) != 1 {
		t.Fatalf("baseline: %q %v, want stable with pdx waived", reason, waived)
	}

	m.SetPlannedClaimHeld(func(types.NamespacedName) bool { return true })
	if reason, waived := m.AdmissionReason(fg); reason != v1beta1.UnstableReasonPlannedFailover || waived != nil {
		t.Fatalf("claim held: %q %v, want %s", reason, waived, v1beta1.UnstableReasonPlannedFailover)
	}
	m.SetPlannedHoldHeld(func(types.NamespacedName) bool { return true })
	if reason, _ := m.AdmissionReason(fg); reason != v1beta1.UnstableReasonAutomaticFailoverHeld {
		t.Fatalf("hold: %q, want %s", reason, v1beta1.UnstableReasonAutomaticFailoverHeld)
	}
	m.SetPlannedClaimHeld(nil)
	m.SetPlannedHoldHeld(nil)

	runner := NewTopologyManagerRunner(nil, nil, nil, record.NewFakeRecorder(8), slog.Default())
	m.SetGroupRefusals(runner)
	// An unreadable payload: Degraded shows the divergence, which outranks
	// the refusal there.
	runner.SetGroupRefusal(fg, terminalMarkerRefusalKey, v1beta1.ReasonMetadataVersionUnsupported, "unreadable marker")
	if reason, waived := m.AdmissionReason(fg); reason != v1beta1.ReasonMetadataVersionUnsupported || waived != nil {
		t.Fatalf("payload refused: %q %v, want %s", reason, waived, v1beta1.ReasonMetadataVersionUnsupported)
	}
	runner.SetGroupRefusal(fg, workloadRefusalKey("Deployment", "orders-pdx"), v1beta1.ReasonWorkloadSelectorMismatch, "refused workload")
	if reason, _ := m.AdmissionReason(fg); reason != v1beta1.ReasonWorkloadSelectorMismatch {
		t.Fatalf("workload refused: %q, want %s", reason, v1beta1.ReasonWorkloadSelectorMismatch)
	}
}

// nonActiveRecoveryDocReasons returns the reasons the "Admitting during a
// non-active site's recovery" table of the deployment API doc lists.
func nonActiveRecoveryDocReasons(t *testing.T) map[string]bool {
	t.Helper()
	raw, err := os.ReadFile("../../site/content/docs/4.configuration/11.deployment-api.md")
	if err != nil {
		t.Fatal(err)
	}
	row := regexp.MustCompile("^\\| `([A-Za-z]+)` \\| ")
	out := map[string]bool{}
	in := false
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "#") {
			in = strings.TrimSpace(strings.TrimLeft(line, "#")) == "Admitting during a non-active site's recovery"
			continue
		}
		if !in {
			continue
		}
		if strings.HasPrefix(line, "| `nonActiveRecovery[].reason`") {
			out = map[string]bool{}
			continue
		}
		if m := row.FindStringSubmatch(line); m != nil {
			out[m[1]] = true
		}
	}
	if len(out) == 0 {
		t.Fatal("the deployment API doc has no nonActiveRecovery reason table")
	}
	return out
}

// #364 review: GroupSnapshot decides admission after its Lease reads,
// which can clear a lease refusal the waiver consults, and checks a stable
// result against the operation reservation then. A GET never reports a
// reserved group stable.
func TestGroupSnapshotDecidesAdmissionAfterLeaseReads(t *testing.T) {
	m, fg, _ := deploymentLeaseFixture(t)
	nonActiveSite(fg, "iad").ServerUUID = iadUUID
	nonActiveSite(fg, "pdx").LastProbeAnswer = v1beta1.SiteProbeAnswerReadOnly
	unreachableReplica(fg, "pdx")
	if err := m.client.Status().Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	fg.Spec.Deployment = &v1beta1.DeploymentAPISpec{AdmitDuringNonActiveRecovery: true}
	if err := m.client.Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	// The topology manager's next status write attributes the problem for
	// the generation that enabled the policy.
	attribute(fg)
	if err := m.client.Status().Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	runner := NewTopologyManagerRunner(nil, nil, nil, record.NewFakeRecorder(8), slog.Default())
	m.SetGroupRefusals(runner)
	// A refusal of a migration Lease record that is gone by now: the
	// snapshot's own Lease read clears it.
	runner.SetGroupRefusal(fg, leaseRefusalKey(deploymentLeaseName(fg.Name, "migration", "")), v1beta1.ReasonMetadataVersionUnsupported, "unreadable record")
	if hold, err := m.BeginPlanned(context.Background(), fg, deploymentOperationOrderedUpdate); err != nil || hold != nil {
		t.Fatalf("BeginPlanned = %v, %v", hold, err)
	}
	_, err := m.GroupSnapshot(context.Background(), fg)
	if e := requireDeploymentError(t, err, 423, "unstable"); e.Reason != v1beta1.UnstableReasonOrderedUpdate {
		t.Fatalf("GroupSnapshot during a reservation: reason %q, want %s", e.Reason, v1beta1.UnstableReasonOrderedUpdate)
	}
	m.EndPlanned(fg)
	snap, err := m.GroupSnapshot(context.Background(), fg)
	if err != nil || snap.UnstableReason != "" || len(snap.NonActiveRecovery) != 1 {
		t.Fatalf("GroupSnapshot after the reservation = %+v, %v; want stable with pdx waived", snap, err)
	}
}
