package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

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
	if _, _, ok := plannedTerminalMarker(waitFixture(`{"schemaVersion":1,"runID":"run-0","outcome":"Succeeded"}`, v1beta1.PlannedFailoverPhasePromoting)); ok {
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

// --wait reports each admission wait reason as it changes and, when the run
// ends ManualRecoveryRequired, its next step and the command that clears
// the hold.
func TestWaitForPlannedFailover_WaitReasonsAndHoldHint(t *testing.T) {
	fastPlannedWait(t)
	fg := waitFixture("", v1beta1.PlannedFailoverPhaseAdmitting)
	fg.Status.PlannedFailover.SourceSite = ""
	fg.Status.PlannedFailover.Admission = &v1beta1.PlannedFailoverAdmission{WaitReason: v1beta1.PlannedFailoverWaitPeerUnreadable}
	cl := waitClient(t, fg).Build()
	update := func(mutate func(*v1beta1.MysqlFailoverGroup)) {
		var cur v1beta1.MysqlFailoverGroup
		if err := cl.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "lion"}, &cur); err != nil {
			t.Error(err)
			return
		}
		mutate(&cur)
		if err := cl.Status().Update(context.Background(), &cur); err != nil {
			t.Error(err)
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(100 * time.Millisecond)
		update(func(g *v1beta1.MysqlFailoverGroup) {
			g.Status.PlannedFailover.Admission.WaitReason = v1beta1.PlannedFailoverWaitTargetNotReady
		})
		time.Sleep(100 * time.Millisecond)
		update(func(g *v1beta1.MysqlFailoverGroup) {
			pf := g.Status.PlannedFailover
			pf.Phase, pf.SourceSite = v1beta1.PlannedFailoverPhaseFailed, "iad"
			pf.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeManualRecoveryRequired,
				Reason: v1beta1.PlannedFailoverReasonForeignWritable, CompletionTime: metav1.Now(),
				Warnings: []v1beta1.PlannedFailoverWarning{v1beta1.PlannedFailoverWarningUnreachablePeers}}
			g.Status.PlannedFailoverHold = &v1beta1.PlannedFailoverHold{RunID: "run-1", Reason: v1beta1.PlannedFailoverReasonForeignWritable,
				SourceSite: "iad", TargetSite: "pdx", HoldTime: metav1.Now()}
		})
	}()
	var out, errOut bytes.Buffer
	err := waitForPlannedFailover(&out, &errOut, cl, "ns", "lion", 5*time.Second, plannedWaitBaseline{site: "pdx"})
	<-done
	if err == nil || !strings.Contains(err.Error(), "ForeignWritable") {
		t.Fatalf("err = %v", err)
	}
	stdout := out.String()
	first := strings.Index(stdout, "waiting for: PeerUnreadable: the source or a PrimaryCandidate or DisasterRecovery site did not answer\n")
	second := strings.Index(stdout, "waiting for: TargetNotReady: the target is not a healthy replica of the source\n")
	if first < 0 || second < first || strings.Count(stdout, "waiting for: PeerUnreadable") != 1 {
		t.Fatalf("stdout = %q; want each wait reason once, in order", stdout)
	}
	wantErr := `Planned failover failed: outcome=ManualRecoveryRequired reason=ForeignWritable message=
Warnings:
  UnreachablePeers: a peer did not answer at a step where that is allowed
Next step: automatic failover is held; resolve the split brain by hand, then acknowledge the hold
Automatic failover is held. Resolve the split brain by hand (https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold),
then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold lion -n ns
`
	if errOut.String() != wantErr {
		t.Fatalf("stderr:\n%s\nwant:\n%s", errOut.String(), wantErr)
	}
}
