package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
)

// presentationTimes are fixed so the golden output is stable: ages render
// in whole minutes, absolute times in RFC 3339.
func presentationTimes() (start, done, deadline metav1.Time) {
	now := time.Now()
	return metav1.NewTime(now.Add(-10*time.Minute - 30*time.Second)),
		metav1.NewTime(now.Add(-5*time.Minute - 30*time.Second)),
		metav1.NewTime(time.Date(2026, 12, 4, 15, 4, 5, 0, time.UTC))
}

func presentationGroup(pf *v1beta1.PlannedFailoverStatus) *v1beta1.MysqlFailoverGroup {
	fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Namespace: "orders", Name: "orders"}}
	fg.Status.PlannedFailover = pf
	return fg
}

func heldGroup(pf *v1beta1.PlannedFailoverStatus) *v1beta1.MysqlFailoverGroup {
	_, done, _ := presentationTimes()
	fg := presentationGroup(pf)
	fg.Status.PlannedFailoverHold = &v1beta1.PlannedFailoverHold{RunID: "run-7", Reason: v1beta1.PlannedFailoverReasonForeignWritable,
		SourceSite: "iad", TargetSite: "pdx", AmbiguousSites: []string{"pdx", "iad"}, HoldTime: done}
	fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionAutomaticFailoverHeld, Status: metav1.ConditionTrue,
		Reason: v1beta1.ReasonPlannedFailoverManualRecoveryRequired}}
	return fg
}

// The planned-failover section of `kubectl bloodraven status <group>`,
// whole, for each kind of run it describes.
func TestPrintPlannedFailoverGolden(t *testing.T) {
	start, done, deadline := presentationTimes()
	for name, tc := range map[string]struct {
		fg   *v1beta1.MysqlFailoverGroup
		want string
	}{
		"admitting run waiting for a peer": {
			fg: presentationGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 2, Phase: v1beta1.PlannedFailoverPhaseAdmitting,
				TargetSite: "pdx", StartTime: start, Message: `waiting for admission (PeerUnreadable): site "dr" did not answer`,
				Admission: &v1beta1.PlannedFailoverAdmission{DeadlineTime: &deadline, WaitReason: v1beta1.PlannedFailoverWaitPeerUnreadable}}),
			want: `Planned failover:
  Phase: Admitting
  Run: run-7 (revision 2)
  Source -> Target: - -> pdx
  Last recorded wait: PeerUnreadable: the source or a PrimaryCandidate or DisasterRecovery site did not answer
  Admission deadline: 2026-12-04T15:04:05Z (ends NotStarted:AdmissionTimeout)
  Message: waiting for admission (PeerUnreadable): site "dr" did not answer
  Started: 10m ago
`,
		},
		"admitting run before its first wait is recorded": {
			fg: presentationGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 1, Phase: v1beta1.PlannedFailoverPhaseAdmitting,
				TargetSite: "pdx", StartTime: start, Admission: &v1beta1.PlannedFailoverAdmission{DeadlineTime: &deadline}}),
			want: `Planned failover:
  Phase: Admitting
  Run: run-7 (revision 1)
  Source -> Target: - -> pdx
  Admission deadline: 2026-12-04T15:04:05Z (ends NotStarted:AdmissionTimeout)
  Started: 10m ago
`,
		},
		"ended by a terminal marker that carries warnings": {
			fg: func() *v1beta1.MysqlFailoverGroup {
				fg := presentationGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 6, Phase: v1beta1.PlannedFailoverPhaseRollingBack,
					SourceSite: "iad", TargetSite: "pdx", StartTime: start})
				fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: `{"schemaVersion":1,"runID":"run-7","outcome":"SourceLeftFenced","reason":"AuthorityChanged","warnings":["FenceNotAttributable","StatusStalled"]}`}
				return fg
			}(),
			want: `Planned failover:
  Phase: RollingBack
  Run: run-7 (revision 6)
  Ended by terminal marker: SourceLeftFenced:AuthorityChanged (status writes stalled)
  Source -> Target: iad -> pdx
  Warnings:
    FenceNotAttributable: the run could not prove the source's fence is its own, so it did not lift it
    StatusStalled: status writes stalled; the run ended with a terminal marker
  Next step: the operator does not lift this fence; check read_only on every site and unfence by hand: https://bloodraven.dev/docs/operations/runbooks#planned-failover-left-the-source-fenced
  Started: 10m ago
`,
		},
		"deferred run whose admission reservation is refused": {
			fg: presentationGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 3, Phase: v1beta1.PlannedFailoverPhaseDeferred,
				TargetSite: "pdx", StartTime: start, Message: "deferred; admission waiting (UpdateInFlight): an ordered update holds the sites",
				Admission: &v1beta1.PlannedFailoverAdmission{DeferReason: v1beta1.PlannedFailoverDeferCooldownActive,
					WaitReason: v1beta1.PlannedFailoverWaitUpdateInFlight, RetryTime: &deadline}}),
			want: `Planned failover:
  Phase: Deferred
  Run: run-7 (revision 3)
  Source -> Target: - -> pdx
  Last recorded wait: UpdateInFlight: an ordered update holds the sites
  Deferred for: CooldownActive: the anti-flap cooldown is active (onCooldown: Defer)
  Message: deferred; admission waiting (UpdateInFlight): an ordered update holds the sites
  Started: 10m ago
  Retry after: 2026-12-04T15:04:05Z (passed; the run re-tries admission on every pass)
`,
		},
		"a run past admission does not report its old wait": {
			fg: presentationGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 5, Phase: v1beta1.PlannedFailoverPhaseWaitingForLag,
				SourceSite: "iad", TargetSite: "pdx", StartTime: start,
				Admission: &v1beta1.PlannedFailoverAdmission{DeadlineTime: &deadline, WaitReason: v1beta1.PlannedFailoverWaitPeerUnreadable}}),
			want: `Planned failover:
  Phase: WaitingForLag
  Run: run-7 (revision 5)
  Source -> Target: iad -> pdx
  Started: 10m ago
`,
		},
		"succeeded with warnings": {
			fg: presentationGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 9, Phase: v1beta1.PlannedFailoverPhaseSucceeded,
				SourceSite: "iad", TargetSite: "pdx", StartTime: start,
				Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSucceeded, CompletionTime: done,
					Warnings: []v1beta1.PlannedFailoverWarning{v1beta1.PlannedFailoverWarningDNSUpdateFailed, v1beta1.PlannedFailoverWarningUnreachablePeers}}}),
			want: `Planned failover:
  Phase: Succeeded
  Run: run-7 (revision 9)
  Source -> Target: iad -> pdx
  Outcome: Succeeded
  Warnings:
    DNSUpdateFailed: the DNS update failed and the topology manager retries it; check the -primary Service's endpoints and the DNS record
    UnreachablePeers: one or more peers did not answer during the run; with FenceFailed or PeerUnreadable a required peer blocked it
  Started: 10m ago
  Completed: 5m ago
  Duration: 300s
`,
		},
		"rolled back": {
			fg: presentationGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 8, Phase: v1beta1.PlannedFailoverPhaseFailed,
				SourceSite: "iad", TargetSite: "pdx", StartTime: start, Message: "target did not apply the fenced set within 30s",
				Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeRolledBack, Reason: v1beta1.PlannedFailoverReasonLagTimeout,
					CompletionTime: done}}),
			want: `Planned failover:
  Phase: Failed
  Run: run-7 (revision 8)
  Source -> Target: iad -> pdx
  Outcome: RolledBack
  Reason: LagTimeout
  Message: target did not apply the fenced set within 30s
  Next step: nothing was written to the target and the source is writable; fix the reason and request again
  Started: 10m ago
  Completed: 5m ago
  Duration: 300s
`,
		},
		"manual recovery required with the hold standing": {
			fg: heldGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 8, Phase: v1beta1.PlannedFailoverPhaseFailed,
				SourceSite: "iad", TargetSite: "pdx", StartTime: start,
				Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeManualRecoveryRequired,
					Reason: v1beta1.PlannedFailoverReasonForeignWritable, CompletionTime: done}}),
			want: `Planned failover:
  Phase: Failed
  Run: run-7 (revision 8)
  Source -> Target: iad -> pdx
  Outcome: ManualRecoveryRequired
  Reason: ForeignWritable
  Next step: automatic failover is held; resolve the split brain by hand, then clear the hold as shown below
  Started: 10m ago
  Completed: 5m ago
  Duration: 300s
`,
		},
		"manual recovery required after the hold was acknowledged": {
			fg: presentationGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 8, Phase: v1beta1.PlannedFailoverPhaseFailed,
				SourceSite: "iad", TargetSite: "pdx", StartTime: start,
				Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeManualRecoveryRequired,
					Reason: v1beta1.PlannedFailoverReasonForeignWritable, CompletionTime: done}}),
			want: `Planned failover:
  Phase: Failed
  Run: run-7 (revision 8)
  Source -> Target: iad -> pdx
  Outcome: ManualRecoveryRequired
  Reason: ForeignWritable
  Started: 10m ago
  Completed: 5m ago
  Duration: 300s
`,
		},
		"ended by the terminal marker": {
			fg: func() *v1beta1.MysqlFailoverGroup {
				fg := presentationGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 6, Phase: v1beta1.PlannedFailoverPhaseDraining,
					SourceSite: "iad", TargetSite: "pdx", StartTime: start})
				fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: `{"schemaVersion":1,"runID":"run-7","outcome":"SourceLeftFenced","reason":"StatusStalled"}`}
				return fg
			}(),
			want: `Planned failover:
  Phase: Draining
  Run: run-7 (revision 6)
  Ended by terminal marker: SourceLeftFenced:StatusStalled (status writes stalled)
  Source -> Target: iad -> pdx
  Warnings:
    StatusStalled: status writes stalled; the run ended with a terminal marker
  Next step: the run did not make the source writable again; check read_only on every site, most cases heal on their own: https://bloodraven.dev/docs/operations/runbooks#planned-failover-left-the-source-fenced
  Started: 10m ago
`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			printPlannedFailover(&out, tc.fg)
			if out.String() != tc.want {
				t.Fatalf("got:\n%s\nwant:\n%s", out.String(), tc.want)
			}
		})
	}
}

// The automation-hold section of `kubectl bloodraven status <group>`, whole.
func TestPrintPlannedHoldGolden(t *testing.T) {
	start, _, _ := presentationTimes()
	run := &v1beta1.PlannedFailoverStatus{RunID: "run-7", Revision: 8, Phase: v1beta1.PlannedFailoverPhaseDraining,
		SourceSite: "iad", TargetSite: "pdx", StartTime: start}
	for name, tc := range map[string]struct {
		fg   *v1beta1.MysqlFailoverGroup
		want string
	}{
		"no hold": {fg: presentationGroup(run)},
		"a hold in status": {
			fg: heldGroup(run),
			want: `Automation hold:
  Run: run-7
  Reason: ForeignWritable
  Source -> Target: iad -> pdx
  Writable or ambiguous sites: pdx, iad
  Held since: 5m ago
  Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
  then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders --run-id run-7
`,
		},
		"an acknowledgement for another run": {
			fg: func() *v1beta1.MysqlFailoverGroup {
				fg := heldGroup(run)
				fg.Annotations = map[string]string{v1beta1.AcknowledgePlannedFailoverHoldAnnotation: "run-6"}
				return fg
			}(),
			want: `Automation hold:
  Run: run-7
  Reason: ForeignWritable
  Source -> Target: iad -> pdx
  Writable or ambiguous sites: pdx, iad
  Held since: 5m ago
  Acknowledgement: "run-6" does not name the held run; the operator ignores it
  Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
  then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders --run-id run-7
`,
		},
		"an acknowledgement not processed yet": {
			fg: func() *v1beta1.MysqlFailoverGroup {
				fg := heldGroup(run)
				fg.Annotations = map[string]string{v1beta1.AcknowledgePlannedFailoverHoldAnnotation: "run-7"}
				return fg
			}(),
			want: `Automation hold:
  Run: run-7
  Reason: ForeignWritable
  Source -> Target: iad -> pdx
  Writable or ambiguous sites: pdx, iad
  Held since: 5m ago
  Acknowledgement: written for this run; the operator clears the hold and then removes the annotation. Do not acknowledge again;
  this section disappears when the hold is gone: kubectl bloodraven status orders -n orders
`,
		},
		"a hold only the terminal marker carries": {
			fg: func() *v1beta1.MysqlFailoverGroup {
				fg := presentationGroup(run)
				fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: `{"schemaVersion":1,"runID":"run-7","outcome":"ManualRecoveryRequired","reason":"ExecuteFailed"}`}
				return fg
			}(),
			want: `Automation hold:
  Run: run-7
  Reason: ExecuteFailed
  Source -> Target: iad -> pdx
  Recorded by: the planned-failover-terminal marker only (status does not record this hold)
  Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
  then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders --run-id run-7
`,
		},
		"a condition that names no run in front of a marker of another run": {
			fg: func() *v1beta1.MysqlFailoverGroup {
				fg := presentationGroup(nil)
				fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionAutomaticFailoverHeld, Status: metav1.ConditionTrue}}
				fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: `{"schemaVersion":1,"runID":"run-5","outcome":"ManualRecoveryRequired","reason":"ExecuteFailed"}`}
				return fg
			}(),
			want: `Automation hold:
  Run: - (the AutomaticFailoverHeld condition names no run; status.plannedFailoverHold is absent)
  Automatic failover is held, and no acknowledgement can clear this hold. Resolve the sites by hand,
  then remove the AutomaticFailoverHeld condition; see https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold
  After that, the planned-failover-terminal marker still holds automation for planned failover run-5 (ExecuteFailed);
  acknowledge it too: kubectl bloodraven ack-planned-failover-hold orders -n orders --run-id run-5
`,
		},
		"a condition that names no run": {
			fg: func() *v1beta1.MysqlFailoverGroup {
				fg := presentationGroup(nil)
				fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionAutomaticFailoverHeld, Status: metav1.ConditionTrue}}
				return fg
			}(),
			want: `Automation hold:
  Run: - (the AutomaticFailoverHeld condition names no run; status.plannedFailoverHold is absent)
  Automatic failover is held, and no acknowledgement can clear this hold. Resolve the sites by hand,
  then remove the AutomaticFailoverHeld condition; see https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold
`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			printPlannedHold(&out, tc.fg, "")
			if out.String() != tc.want {
				t.Fatalf("got:\n%s\nwant:\n%s", out.String(), tc.want)
			}
		})
	}
}

// The detailed report prints the hold section, also when the hold's run is
// no longer the latest planned-failover block.
func TestPrintGroupStatus_ShowsHold(t *testing.T) {
	start, _, _ := presentationTimes()
	fg := heldGroup(&v1beta1.PlannedFailoverStatus{RunID: "run-8", Revision: 1, Phase: v1beta1.PlannedFailoverPhaseFailed,
		TargetSite: "pdx", StartTime: start, Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeNotStarted,
			Reason: v1beta1.PlannedFailoverReasonManualRecoveryPending, CompletionTime: start}})
	var buf bytes.Buffer
	if err := printGroupStatus(&buf, fg, "table", (&commonFlags{context: "prod east", kubeconfig: "/k/c"}).clusterArgs()); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{
		"  Next step: an automation hold stands; resolve the sites by hand and clear the hold as shown below, then request again\n",
		"Automation hold:\n  Run: run-7\n",
		"then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders --run-id run-7 --kubeconfig /k/c --context 'prod east'\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	fg.Status.PlannedFailoverHold, fg.Status.Conditions = nil, nil
	buf.Reset()
	if err := printGroupStatus(&buf, fg, "table", ""); err != nil {
		t.Fatal(err)
	}
	if out := buf.String(); strings.Contains(out, "Automation hold:") || !strings.Contains(out, "Next step: the automation hold has been cleared; request again") {
		t.Errorf("after the acknowledgement:\n%s", out)
	}
}

// A request written over a standing hold is warned about, with the command
// that clears it.
func TestWarnPlannedHold(t *testing.T) {
	var out bytes.Buffer
	warnPlannedHold(&out, presentationGroup(nil), "")
	if out.Len() != 0 {
		t.Fatalf("warned without a hold: %q", out.String())
	}
	warnPlannedHold(&out, heldGroup(nil), "")
	want := `warning: an automation hold stands after planned failover run-7; while it stands the operator refuses this request (ManualRecoveryPending), but an acknowledgement it processes first lets the request run.
  Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
  then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders --run-id run-7
`
	if out.String() != want {
		t.Fatalf("got:\n%s\nwant:\n%s", out.String(), want)
	}
}

// The warning for a request written over a hold names what the operator
// does with it for each form of the hold.
func TestWarnPlannedHold_Forms(t *testing.T) {
	t.Run("acknowledgement written", func(t *testing.T) {
		fg := heldGroup(nil)
		fg.Annotations = map[string]string{v1beta1.AcknowledgePlannedFailoverHoldAnnotation: " run-7\n"}
		var out bytes.Buffer
		warnPlannedHold(&out, fg, " --context prod")
		want := `warning: an automation hold stands after planned failover run-7, and its acknowledgement is written: the operator runs this request once it has cleared the hold.
  Acknowledgement: written for this run; the operator clears the hold and then removes the annotation. Do not acknowledge again;
  this section disappears when the hold is gone: kubectl bloodraven status orders -n orders --context prod
`
		if out.String() != want {
			t.Fatalf("got:\n%s\nwant:\n%s", out.String(), want)
		}
	})
	t.Run("condition naming no run", func(t *testing.T) {
		fg := presentationGroup(nil)
		fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionAutomaticFailoverHeld, Status: metav1.ConditionTrue}}
		var out bytes.Buffer
		warnPlannedHold(&out, fg, "")
		want := `warning: an automation hold stands (the AutomaticFailoverHeld condition names no run); while it stands the operator refuses this request (ManualRecoveryPending).
  Automatic failover is held, and no acknowledgement can clear this hold. Resolve the sites by hand,
  then remove the AutomaticFailoverHeld condition; see https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold
`
		if out.String() != want {
			t.Fatalf("got:\n%s\nwant:\n%s", out.String(), want)
		}
	})
}

// The next step follows the reason and the warnings where the docs make
// the action depend on them, and never claims more than the outcome proves.
func TestPlannedOutcomeNextStep(t *testing.T) {
	held := &brcontroller.PlannedHold{RunID: "run-7"}
	w := func(ws ...v1beta1.PlannedFailoverWarning) []v1beta1.PlannedFailoverWarning { return ws }
	for name, tc := range map[string]struct {
		outcome  v1beta1.PlannedFailoverOutcome
		reason   v1beta1.PlannedFailoverReason
		warnings []v1beta1.PlannedFailoverWarning
		hold     *brcontroller.PlannedHold
		want     string
	}{
		"rolled back": {outcome: v1beta1.PlannedFailoverOutcomeRolledBack, reason: v1beta1.PlannedFailoverReasonLagTimeout,
			want: "nothing was written to the target and the source is writable; fix the reason and request again"},
		"rolled back after a status stall": {outcome: v1beta1.PlannedFailoverOutcomeRolledBack, reason: v1beta1.PlannedFailoverReasonStatusStalled,
			want: "the run sent no fence and did not read the source, which may be read-only for another reason; check that it is writable; fix the reason and request again"},
		"rolled back over a replaced target": {outcome: v1beta1.PlannedFailoverOutcomeRolledBack, reason: v1beta1.PlannedFailoverReasonTargetChanged,
			want: "the source is writable; the target was replaced during the run, and any writes the replaced target accepted are lost; read the TargetChanged entry (" + plannedFailoverOutcomesURL + "); fix the reason and request again"},
		"rolled back leaving the target unfenced": {outcome: v1beta1.PlannedFailoverOutcomeRolledBack, reason: v1beta1.PlannedFailoverReasonSourceUnfenced,
			warnings: w(v1beta1.PlannedFailoverWarningTargetReplicationNotRestored, v1beta1.PlannedFailoverWarningTargetSuperReadOnlyNotRestored),
			want:     "nothing was written to the target and the source is writable; set super_read_only=ON on the target by hand and confirm it reads 1, then restore its replication channel or reclone it (" + plannedRunbookURL + "), then request again"},
		"rolled back without the target's channel": {outcome: v1beta1.PlannedFailoverOutcomeRolledBack, reason: v1beta1.PlannedFailoverReasonTargetLost,
			warnings: w(v1beta1.PlannedFailoverWarningSourceReplaced, v1beta1.PlannedFailoverWarningTargetReplicationNotRestored),
			want:     "nothing was written to the target and the source is writable; restore the target's replication channel by hand or reclone it (" + plannedRunbookURL + "), then request again"},
		"left fenced, attributable": {outcome: v1beta1.PlannedFailoverOutcomeSourceLeftFenced, reason: v1beta1.PlannedFailoverReasonSourceLost,
			want: "the run did not make the source writable again; check read_only on every site, most cases heal on their own: " + plannedFencedRunbookURL},
		"left fenced, removed site": {outcome: v1beta1.PlannedFailoverOutcomeSourceLeftFenced, reason: v1beta1.PlannedFailoverReasonUnknownSite,
			want: "the operator does not lift this fence; check read_only on every site and unfence by hand: " + plannedFencedRunbookURL},
		"left fenced without the target's channel": {outcome: v1beta1.PlannedFailoverOutcomeSourceLeftFenced, reason: v1beta1.PlannedFailoverReasonLegacyRunRefused,
			warnings: w(v1beta1.PlannedFailoverWarningTargetReplicationNotRestored),
			want: "the operator does not lift this fence; check read_only on every site and unfence by hand: " + plannedFencedRunbookURL +
				"; the target also needs repair: restore the target's replication channel by hand or reclone it (" + plannedRunbookURL + ")"},
		"refused over a hold naming no run": {outcome: v1beta1.PlannedFailoverOutcomeNotStarted, reason: v1beta1.PlannedFailoverReasonManualRecoveryPending,
			hold: &brcontroller.PlannedHold{}, want: "an automation hold stands; resolve the sites by hand and clear the hold as shown below, then request again"},
		"held after a source that lost transactions": {outcome: v1beta1.PlannedFailoverOutcomeManualRecoveryRequired, reason: v1beta1.PlannedFailoverReasonSourceUnfenced,
			hold: held, want: "automatic failover is held; the source lost transactions the target holds: save them before any reclone or channel repair, resolve the sites by hand, then clear the hold as shown below"},
		"already active": {outcome: v1beta1.PlannedFailoverOutcomeNotStarted, reason: v1beta1.PlannedFailoverReasonAlreadyActive},
	} {
		t.Run(name, func(t *testing.T) {
			if got := plannedOutcomeNextStep(tc.outcome, tc.reason, tc.warnings, tc.hold); got != tc.want {
				t.Fatalf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

// Printed commands keep the cluster flags of the invoking command and are
// safe to paste into a shell.
func TestPlannedCommandQuoting(t *testing.T) {
	fg := presentationGroup(nil)
	cf := &commonFlags{kubeconfig: "/home/o'neil/kube config", context: "prod"}
	got := plannedCommand("ack-planned-failover-hold", fg, cf.clusterArgs(), "--run-id", "run 7")
	want := `kubectl bloodraven ack-planned-failover-hold orders -n orders --run-id 'run 7' --kubeconfig '/home/o'\''neil/kube config' --context prod`
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if (&commonFlags{}).clusterArgs() != "" {
		t.Fatal("clusterArgs without flags is not empty")
	}
}

// crdEnum returns the enum of the MysqlFailoverGroup v1beta1 schema at path
// (property names; "[]" steps into array items).
func crdEnum(t *testing.T, path ...string) []string {
	t.Helper()
	raw, err := os.ReadFile("../../config/crd/bases/shipstream.io_mysqlfailovergroups.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatal(err)
	}
	for _, v := range crd.Spec.Versions {
		if v.Name != "v1beta1" {
			continue
		}
		s := v.Schema.OpenAPIV3Schema
		for _, p := range path {
			if p == "[]" {
				s = s.Items.Schema
				continue
			}
			next, ok := s.Properties[p]
			if !ok {
				t.Fatalf("no property %q on the way to %v", p, path)
			}
			s = &next
		}
		var out []string
		for _, e := range s.Enum {
			var v string
			if err := json.Unmarshal(e.Raw, &v); err != nil {
				t.Fatal(err)
			}
			out = append(out, v)
		}
		if len(out) == 0 {
			t.Fatalf("%v has no enum", path)
		}
		return out
	}
	t.Fatal("no v1beta1 version in the CRD")
	return nil
}

// Every wait reason, defer reason and warning the CRD admits has a text,
// and every outcome has a next step of its own: a value added to the API
// must be described here too.
func TestPlannedReasonTextsCoverTheCRD(t *testing.T) {
	pf := func(path ...string) []string { return append([]string{"status", "plannedFailover"}, path...) }
	for _, v := range crdEnum(t, pf("admission", "waitReason")...) {
		if plannedWaitReasonText[v1beta1.PlannedFailoverWaitReason(v)] == "" {
			t.Errorf("wait reason %s has no text in plannedWaitReasonText", v)
		}
	}
	for _, v := range crdEnum(t, pf("admission", "deferReason")...) {
		if plannedDeferReasonText[v1beta1.PlannedFailoverDeferReason(v)] == "" {
			t.Errorf("defer reason %s has no text in plannedDeferReasonText", v)
		}
	}
	for _, v := range crdEnum(t, pf("result", "warnings", "[]")...) {
		if plannedWarningText[v1beta1.PlannedFailoverWarning(v)] == "" {
			t.Errorf("warning %s has no text in plannedWarningText", v)
		}
	}
	for _, v := range crdEnum(t, pf("result", "outcome")...) {
		for _, hold := range []*brcontroller.PlannedHold{nil, {RunID: "run-7"}} {
			if next := plannedOutcomeNextStep(v1beta1.PlannedFailoverOutcome(v), "", nil, hold); next == "see "+plannedFailoverOutcomesURL {
				t.Errorf("outcome %s has no next step of its own", v)
			}
		}
	}
}
