package controller

import (
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

// TestDeploymentUnstableReason_DragonflyPhases pins the phase-to-reason
// table that replaced "Dragonfly" + phase: every DragonflyPhase except
// Disabled and Ready gates with "Dragonfly<phase>", and the two that do not
// gate, and an absent phase, leave the group stable.
func TestDeploymentUnstableReason_DragonflyPhases(t *testing.T) {
	for _, tc := range []struct {
		phase v1beta1.DragonflyPhase
		want  string
	}{
		{"", ""},
		{v1beta1.DragonflyPhaseDisabled, ""},
		{v1beta1.DragonflyPhaseReady, ""},
		{v1beta1.DragonflyPhaseReconciling, "DragonflyReconciling"},
		{v1beta1.DragonflyPhaseConfiguringReplication, "DragonflyConfiguringReplication"},
		{v1beta1.DragonflyPhaseDegraded, "DragonflyDegraded"},
		{v1beta1.DragonflyPhasePromoting, "DragonflyPromoting"},
	} {
		fg := stableDeploymentGroup()
		fg.Status.Dragonfly = &v1beta1.DragonflyStatus{Phase: tc.phase}
		if got := DeploymentUnstableReason(fg); got != tc.want {
			t.Errorf("phase %q: unstableReason %q, want %q", tc.phase, got, tc.want)
		}
	}
}

// TestDeploymentUnstableReason_SourceConvergence pins the
// source-convergence table: Pending and Blocked gate with
// "SourceConvergence<state>", Converged and empty do not.
func TestDeploymentUnstableReason_SourceConvergence(t *testing.T) {
	for _, tc := range []struct {
		state v1beta1.SourceConvergenceState
		want  string
	}{
		{"", ""},
		{v1beta1.SourceConvergenceConverged, ""},
		{v1beta1.SourceConvergencePending, "SourceConvergencePending"},
		{v1beta1.SourceConvergenceBlocked, "SourceConvergenceBlocked"},
	} {
		fg := stableDeploymentGroup()
		fg.Status.Sites[1].SourceConvergenceState = tc.state
		if got := DeploymentUnstableReason(fg); got != tc.want {
			t.Errorf("state %q: unstableReason %q, want %q", tc.state, got, tc.want)
		}
	}
}

// TestDeploymentUnstableReason_IgnoresActiveSiteSourceConvergence pins
// #319: an active site has no source, so a convergence state left on it
// (the follower-era record of a promoted site, as an older operator
// persisted it) never gates. Only followers' states do.
func TestDeploymentUnstableReason_IgnoresActiveSiteSourceConvergence(t *testing.T) {
	for _, st := range []v1beta1.SourceConvergenceState{v1beta1.SourceConvergencePending, v1beta1.SourceConvergenceBlocked} {
		fg := stableDeploymentGroup()
		active := &fg.Status.Sites[0]
		active.SourceHost = "mysql-pdx-internal.ns.svc.cluster.local"
		active.SourceConvergenceState = st
		active.SourceConvergenceReason = v1beta1.SourceReasonMutationFailed
		if got := DeploymentUnstableReason(fg); got != "" {
			t.Errorf("active site %s: unstableReason %q, want stable", st, got)
		}
		// The same group after a failover to pdx: iad is now the
		// follower and its state gates again.
		fg.Status.ActiveSite = "pdx"
		fg.Status.Sites[0].State, fg.Status.Sites[0].Replication = v1beta1.SiteStateReadOnly, v1beta1.SiteReplicationHealthy
		fg.Status.Sites[1].State, fg.Status.Sites[1].Replication = v1beta1.SiteStateWritable, v1beta1.SiteReplicationNotApplicable
		if got, want := DeploymentUnstableReason(fg), "SourceConvergence"+string(st); got != want {
			t.Errorf("follower %s: unstableReason %q, want %q", st, got, want)
		}
	}
}

// stableDeploymentGroup is a two-site group the deployment API reports
// stable.
func stableDeploymentGroup() *v1beta1.MysqlFailoverGroup {
	return &v1beta1.MysqlFailoverGroup{
		Spec: v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{{Name: "iad", ServerID: 101}, {Name: "pdx", ServerID: 102}}},
		Status: v1beta1.MysqlFailoverGroupStatus{
			ActiveSite: "iad",
			Conditions: []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonHealthy}},
			Sites: []v1beta1.SiteStatus{
				{Name: "iad", State: v1beta1.SiteStateWritable},
				{Name: "pdx", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy},
			},
		},
	}
}

// TestNewStandbyArchiveRefusal_Reasons pins the SourceConfigKnown reason of
// a refused source archive: a mapped refusal token without its "PITR"
// prefix, whether it arrives as a VerifyError or as the first word of an
// error message, and ArchiveUnreadable for anything else.
func TestNewStandbyArchiveRefusal_Reasons(t *testing.T) {
	for tok, reason := range standbyArchiveRefusalReasons {
		if want := strings.TrimPrefix(string(tok), "PITR"); reason != want {
			t.Errorf("%s maps to %q, want %q", tok, reason, want)
		}
		if got := newStandbyArchiveRefusal(&pitrarchive.VerifyError{Token: tok, Detail: "x"}).reason; got != reason {
			t.Errorf("VerifyError %s: reason %q, want %q", tok, got, reason)
		}
		if got := newStandbyArchiveRefusal(errors.New(string(tok) + ": manifest m: bad")).reason; got != reason {
			t.Errorf("message %s: reason %q, want %q", tok, got, reason)
		}
	}
	for _, err := range []error{
		errors.New("no token here"),
		errors.New(string(pitrarchive.TokenStopAmbiguous) + ": not an archive refusal"),
	} {
		if got := newStandbyArchiveRefusal(err).reason; got != v1beta1.ReasonArchiveUnreadable {
			t.Errorf("%v: reason %q, want ArchiveUnreadable", err, got)
		}
	}
}
