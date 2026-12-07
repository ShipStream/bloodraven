package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func waitFixture(marker string, phase v1beta1.PlannedFailoverPhase) *v1beta1.MysqlFailoverGroup {
	fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "lion"}}
	if marker != "" {
		fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: marker}
	}
	fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{RunID: "run-1", Revision: 4, Phase: phase, TargetSite: "pdx", SourceSite: "iad",
		StartTime: metav1.Now()}
	return fg
}

func waitClient(t *testing.T, fg *v1beta1.MysqlFailoverGroup) *fake.ClientBuilder {
	t.Helper()
	s := runtime.NewScheme()
	if err := v1beta1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(s).WithObjects(fg).WithStatusSubresource(fg).
		WithIndex(&corev1.Event{}, "involvedObject.name", func(o client.Object) []string {
			return []string{o.(*corev1.Event).InvolvedObject.Name}
		})
}

// G-m7: a run the terminal marker ended while status still reads Promoting
// is reported from the marker (outcome included), not waited on until the
// timeout.
func TestWaitForPlannedFailover_HonoursTerminalMarker(t *testing.T) {
	cases := []struct {
		name, marker string
		wantErr      string
		wantOut      string
	}{
		{name: "succeeded", marker: `{"schemaVersion":1,"runID":"run-1","outcome":"Succeeded"}`, wantOut: "succeeded (ended by the terminal marker"},
		{name: "left fenced", marker: `{"schemaVersion":1,"runID":"run-1","outcome":"SourceLeftFenced","reason":"StatusStalled"}`, wantErr: "SourceLeftFenced:StatusStalled"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cl := waitClient(t, waitFixture(tc.marker, v1beta1.PlannedFailoverPhasePromoting)).Build()
			var out, errOut bytes.Buffer
			start := time.Now()
			err := waitForPlannedFailover(&out, &errOut, cl, "ns", "lion", 5*time.Second, plannedWaitBaseline{site: "pdx"})
			if time.Since(start) > 3*time.Second {
				t.Fatalf("waited %s for a marker-ended run", time.Since(start))
			}
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("err = %v, want nil", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("err = %v, want %q", err, tc.wantErr)
			}
			if tc.wantOut != "" && !strings.Contains(out.String(), tc.wantOut) {
				t.Fatalf("stdout = %q, want %q", out.String(), tc.wantOut)
			}
		})
	}
}

// A marker of an earlier run does not end the current one.
func TestPlannedTerminalMarker_OtherRunIgnored(t *testing.T) {
	if _, ok := plannedTerminalMarker(waitFixture(`{"schemaVersion":1,"runID":"run-0","outcome":"Succeeded"}`, v1beta1.PlannedFailoverPhasePromoting)); ok {
		t.Fatal("a marker naming another run ended the current one")
	}
}

// Succeeded prints the run's warnings, and detailed status shows the marker.
func TestPlannedFailoverOutput_WarningsAndMarker(t *testing.T) {
	fg := waitFixture("", v1beta1.PlannedFailoverPhaseSucceeded)
	fg.Status.PlannedFailover.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSucceeded,
		CompletionTime: metav1.Now(), Warnings: []v1beta1.PlannedFailoverWarning{v1beta1.PlannedFailoverWarningDNSUpdateFailed}}
	cl := waitClient(t, fg).Build()
	var out, errOut bytes.Buffer
	if err := waitForPlannedFailover(&out, &errOut, cl, "ns", "lion", 5*time.Second, plannedWaitBaseline{site: "pdx"}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "warnings: DNSUpdateFailed") {
		t.Fatalf("stdout = %q", out.String())
	}
	var detail bytes.Buffer
	printPlannedFailover(&detail, waitFixture(`{"schemaVersion":1,"runID":"run-1","outcome":"SourceLeftFenced","reason":"StatusStalled"}`, v1beta1.PlannedFailoverPhaseDraining))
	if !strings.Contains(detail.String(), "Ended by terminal marker: SourceLeftFenced:StatusStalled") {
		t.Fatalf("status detail = %q", detail.String())
	}
}

// scriptedWaitClient serves the group as each snapshot in turn, one per Get
// (the last one from then on), so a test sees exactly the states the wait
// reads, whatever the scheduling.
func scriptedWaitClient(t *testing.T, snapshots ...*v1beta1.MysqlFailoverGroup) client.Client {
	t.Helper()
	n := 0
	return interceptor.NewClient(waitClient(t, snapshots[0]).Build(), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			fg, ok := obj.(*v1beta1.MysqlFailoverGroup)
			if !ok {
				return c.Get(ctx, key, obj, opts...)
			}
			snapshots[min(n, len(snapshots)-1)].DeepCopyInto(fg)
			n++
			return nil
		},
	})
}

// admittingSnapshot is run-1 Admitting for pdx with the given recorded wait.
func admittingSnapshot(reason v1beta1.PlannedFailoverWaitReason, detail string) *v1beta1.MysqlFailoverGroup {
	fg := waitFixture("", v1beta1.PlannedFailoverPhaseAdmitting)
	fg.Status.PlannedFailover.SourceSite = ""
	fg.Status.PlannedFailover.Admission = &v1beta1.PlannedFailoverAdmission{WaitReason: reason}
	fg.Status.PlannedFailover.Message = fmt.Sprintf("waiting for admission (%s): %s", reason, detail)
	return fg
}

// --wait reports each recorded admission wait as its reason or its detail
// changes, once, and when the run ends ManualRecoveryRequired its warnings,
// next step and the command that clears the hold, bound to the held run
// and to the cluster the command was run against.
func TestWaitForPlannedFailover_WaitReasonsAndHoldHint(t *testing.T) {
	fastPlannedWait(t)
	failed := waitFixture("", v1beta1.PlannedFailoverPhaseFailed)
	failed.Status.PlannedFailover.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeManualRecoveryRequired,
		Reason: v1beta1.PlannedFailoverReasonForeignWritable, CompletionTime: metav1.Now(),
		Warnings: []v1beta1.PlannedFailoverWarning{v1beta1.PlannedFailoverWarningUnreachablePeers}}
	failed.Status.PlannedFailoverHold = &v1beta1.PlannedFailoverHold{RunID: "run-1", Reason: v1beta1.PlannedFailoverReasonForeignWritable,
		SourceSite: "iad", TargetSite: "pdx", HoldTime: metav1.Now()}
	cl := scriptedWaitClient(t,
		admittingSnapshot(v1beta1.PlannedFailoverWaitPeerUnreadable, `site "dr" did not answer`),
		admittingSnapshot(v1beta1.PlannedFailoverWaitPeerUnreadable, `site "dr" did not answer`),
		admittingSnapshot(v1beta1.PlannedFailoverWaitPeerUnreadable, `site "pdx" did not answer`),
		admittingSnapshot(v1beta1.PlannedFailoverWaitTargetNotReady, "pdx replication is not running"),
		failed)
	var out, errOut bytes.Buffer
	err := waitForPlannedFailover(&out, &errOut, cl, "ns", "lion", 5*time.Second, plannedWaitBaseline{site: "pdx", cluster: " --context prod"})
	if err == nil || !strings.Contains(err.Error(), "ForeignWritable") {
		t.Fatalf("err = %v", err)
	}
	wantOut := `Request admitted as planned failover run-1.
[0s] phase: Admitting
[0s] last recorded wait: PeerUnreadable: the source or a PrimaryCandidate or DisasterRecovery site did not answer (site "dr" did not answer)
[0s] last recorded wait: PeerUnreadable: the source or a PrimaryCandidate or DisasterRecovery site did not answer (site "pdx" did not answer)
[0s] last recorded wait: TargetNotReady: the target is not a healthy replica of the source (pdx replication is not running)
[0s] phase: Failed
`
	if out.String() != wantOut {
		t.Fatalf("stdout:\n%s\nwant:\n%s", out.String(), wantOut)
	}
	wantErr := `Planned failover failed: outcome=ManualRecoveryRequired reason=ForeignWritable message=
Warnings:
  UnreachablePeers: one or more peers did not answer during the run; with FenceFailed or PeerUnreadable a required peer blocked it
Next step: automatic failover is held; resolve the split brain by hand, then clear the hold as shown below
Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold lion -n ns --run-id run-1 --context prod
`
	if errOut.String() != wantErr {
		t.Fatalf("stderr:\n%s\nwant:\n%s", errOut.String(), wantErr)
	}
}

// A run the terminal marker ended reports the marker's warnings: on
// failure with the next step they call for and the hold the marker records,
// on success after the success line.
func TestWaitForPlannedFailover_MarkerWarnings(t *testing.T) {
	t.Run("ManualRecoveryRequired", func(t *testing.T) {
		cl := waitClient(t, waitFixture(`{"schemaVersion":1,"runID":"run-1","outcome":"ManualRecoveryRequired","reason":"SourceUnfenced","warnings":["StatusStalled","TargetReplicationNotRestored"]}`,
			v1beta1.PlannedFailoverPhaseRollingBack)).Build()
		var out, errOut bytes.Buffer
		err := waitForPlannedFailover(&out, &errOut, cl, "ns", "lion", 5*time.Second, plannedWaitBaseline{site: "pdx"})
		if err == nil || !strings.Contains(err.Error(), "ManualRecoveryRequired:SourceUnfenced") {
			t.Fatalf("err = %v", err)
		}
		want := `Planned failover ended by the terminal marker after status writes stalled: outcome=ManualRecoveryRequired reason=SourceUnfenced
Warnings:
  StatusStalled: status writes stalled; the run ended with a terminal marker
  TargetReplicationNotRestored: the run left the target without a running replication channel
Next step: automatic failover is held; the source lost transactions the target holds: save them before any reclone or channel repair, resolve the sites by hand, then clear the hold as shown below
Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold lion -n ns --run-id run-1
`
		if errOut.String() != want {
			t.Fatalf("stderr:\n%s\nwant:\n%s", errOut.String(), want)
		}
	})
	t.Run("Succeeded", func(t *testing.T) {
		cl := waitClient(t, waitFixture(`{"schemaVersion":1,"runID":"run-1","outcome":"Succeeded","warnings":["DNSUpdateFailed","StatusStalled"]}`,
			v1beta1.PlannedFailoverPhasePublishing)).Build()
		var out, errOut bytes.Buffer
		if err := waitForPlannedFailover(&out, &errOut, cl, "ns", "lion", 5*time.Second, plannedWaitBaseline{site: "pdx"}); err != nil {
			t.Fatal(err)
		}
		want := "Planned failover succeeded (ended by the terminal marker after status writes stalled; warnings: DNSUpdateFailed, StatusStalled).\n" +
			"  Warnings:\n" +
			"    DNSUpdateFailed: the DNS update failed and the topology manager retries it; check the -primary Service's endpoints and the DNS record\n" +
			"    StatusStalled: status writes stalled; the run ended with a terminal marker\n"
		if !strings.HasSuffix(out.String(), want) {
			t.Fatalf("stdout:\n%s\nwant suffix:\n%s", out.String(), want)
		}
	})
}

// A followed run that ends with the request still set and a new run for
// the request that waits for the same reason: the new run's phase and wait
// are reported again, they are not the followed run's.
func TestWaitForPlannedFailover_NewRunReportsItsOwnWait(t *testing.T) {
	fastPlannedWait(t)
	followed := admittingSnapshot(v1beta1.PlannedFailoverWaitPeerUnreadable, `site "dr" did not answer`)
	followed.Annotations = map[string]string{v1beta1.PlannedFailoverAnnotation: "pdx"}
	ended := followed.DeepCopy()
	ended.Status.PlannedFailover.Phase = v1beta1.PlannedFailoverPhaseFailed
	ended.Status.PlannedFailover.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeNotStarted,
		Reason: v1beta1.PlannedFailoverReasonAdmissionTimeout, CompletionTime: metav1.Now()}
	next := admittingSnapshot(v1beta1.PlannedFailoverWaitPeerUnreadable, `site "dr" did not answer`)
	next.Status.PlannedFailover.RunID = "run-2"
	done := next.DeepCopy()
	done.Status.PlannedFailover.Phase, done.Status.PlannedFailover.Message = v1beta1.PlannedFailoverPhaseSucceeded, ""
	cl := scriptedWaitClient(t, followed, ended, next, done)
	var out, errOut bytes.Buffer
	b := plannedWaitBaseline{site: "pdx", runID: "run-1", follow: true}
	if err := waitForPlannedFailover(&out, &errOut, cl, "ns", "lion", 5*time.Second, b); err != nil {
		t.Fatalf("err = %v; stderr %q", err, errOut.String())
	}
	want := `The request joins pending planned failover run-1.
[0s] phase: Admitting
[0s] last recorded wait: PeerUnreadable: the source or a PrimaryCandidate or DisasterRecovery site did not answer (site "dr" did not answer)
Request admitted as planned failover run-2.
[0s] phase: Admitting
[0s] last recorded wait: PeerUnreadable: the source or a PrimaryCandidate or DisasterRecovery site did not answer (site "dr" did not answer)
[0s] phase: Succeeded
Planned failover succeeded.
`
	if out.String() != want {
		t.Fatalf("stdout:\n%s\nwant:\n%s", out.String(), want)
	}
}

// A run admitted for this request that ends while the request is still set
// is reported once the operator has removed the request; if it never does,
// after refusalEventWait, with a warning.
func TestWaitForPlannedFailover_NewRunEndedWithRequestSet(t *testing.T) {
	fastPlannedWait(t)
	ended := waitFixture("", v1beta1.PlannedFailoverPhaseFailed)
	ended.Status.PlannedFailover.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeNotStarted,
		Reason: v1beta1.PlannedFailoverReasonAdmissionTimeout, CompletionTime: metav1.Now()}
	withRequest := ended.DeepCopy()
	withRequest.Annotations = map[string]string{v1beta1.PlannedFailoverAnnotation: "pdx"}

	t.Run("removed", func(t *testing.T) {
		cl := scriptedWaitClient(t, withRequest, withRequest, ended)
		var out, errOut bytes.Buffer
		err := waitForPlannedFailover(&out, &errOut, cl, "ns", "lion", 5*time.Second, plannedWaitBaseline{site: "pdx"})
		if err == nil || !strings.Contains(err.Error(), "AdmissionTimeout") {
			t.Fatalf("err = %v", err)
		}
		if strings.Contains(errOut.String(), "still set") {
			t.Fatalf("stderr = %q; the request was removed", errOut.String())
		}
	})
	t.Run("never removed", func(t *testing.T) {
		cl := scriptedWaitClient(t, withRequest)
		var out, errOut bytes.Buffer
		start := time.Now()
		err := waitForPlannedFailover(&out, &errOut, cl, "ns", "lion", 5*time.Second, plannedWaitBaseline{site: "pdx"})
		if err == nil || !strings.Contains(err.Error(), "AdmissionTimeout") {
			t.Fatalf("err = %v", err)
		}
		if time.Since(start) < refusalEventWait {
			t.Fatalf("reported after %s, before refusalEventWait", time.Since(start))
		}
		if !strings.Contains(errOut.String(), "warning: planned failover run-1 ended, but the request annotation is still set") {
			t.Fatalf("stderr = %q", errOut.String())
		}
	})
}
