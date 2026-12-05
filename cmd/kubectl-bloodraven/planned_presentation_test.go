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
  Waiting for: PeerUnreadable: the source or a PrimaryCandidate or DisasterRecovery site did not answer
  Admission deadline: 2026-12-04T15:04:05Z (ends NotStarted:AdmissionTimeout)
  Message: waiting for admission (PeerUnreadable): site "dr" did not answer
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
  Deferred: CooldownActive: the anti-flap cooldown is active (onCooldown: Defer)
  Waiting for: UpdateInFlight: an ordered update holds the sites
  Message: deferred; admission waiting (UpdateInFlight): an ordered update holds the sites
  Started: 10m ago
  Retry after: 2026-12-04T15:04:05Z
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
    DNSUpdateFailed: the DNS update failed; the -primary Service already carries writes and the topology manager repairs DNS
    UnreachablePeers: a peer did not answer at a step where that is allowed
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
  Next step: automatic failover is held; resolve the split brain by hand, then acknowledge the hold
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
  Next step: the source stays read-only; most cases heal on their own, see https://bloodraven.dev/docs/operations/runbooks#planned-failover-left-the-source-fenced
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
  then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders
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
  then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders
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
  Acknowledgement: written for this run; the operator has not processed it yet
  Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
  then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders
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
  Recorded by: the planned-failover-terminal marker only (status writes stalled)
  Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
  then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders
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
			printPlannedHold(&out, tc.fg)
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
	if err := printGroupStatus(&buf, fg, "table"); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{
		"  Next step: an automation hold stands; acknowledge it before requesting again\n",
		"Automation hold:\n  Run: run-7\n",
		"then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	fg.Status.PlannedFailoverHold, fg.Status.Conditions = nil, nil
	buf.Reset()
	if err := printGroupStatus(&buf, fg, "table"); err != nil {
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
	warnPlannedHold(&out, presentationGroup(nil))
	if out.Len() != 0 {
		t.Fatalf("warned without a hold: %q", out.String())
	}
	warnPlannedHold(&out, heldGroup(nil))
	want := `warning: an automation hold stands after planned failover run-7; the operator refuses this request (ManualRecoveryPending) until the hold is cleared.
  Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
  then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold orders -n orders
`
	if out.String() != want {
		t.Fatalf("got:\n%s\nwant:\n%s", out.String(), want)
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
		for _, held := range []bool{false, true} {
			if next := plannedOutcomeNextStep(v1beta1.PlannedFailoverOutcome(v), "", held); next == "see "+plannedFailoverOutcomesURL {
				t.Errorf("outcome %s has no next step of its own", v)
			}
		}
	}
}
