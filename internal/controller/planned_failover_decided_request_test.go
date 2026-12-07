package controller

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// #258 follow-ups from the ultra review of the decided-request digest.

const pfDecidedRemovedEvent = "planned-failover annotation removed, not admitted"

// pfEndedWithDigest stores run-1's terminal record keeping the digest of
// raw, as the run's terminal write leaves it when raw was on the group.
func pfEndedWithDigest(h *pfEngineHarness, raw string) *v1beta1.PlannedFailoverStatus {
	h.t.Helper()
	pf := pfRunAt(v1beta1.PlannedFailoverPhaseRollingBack, h.clk.Now())
	pf.Phase = v1beta1.PlannedFailoverPhaseFailed
	pf.Revision++
	pf.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeRolledBack,
		Reason: v1beta1.PlannedFailoverReasonTargetLost, CompletionTime: metav1.NewTime(h.clk.Now())}
	pf.DecidedRequestDigest = plannedRequestDigest(raw)
	h.setBlock(pf)
	return pf
}

func (s *pfFakeSink) eventsContaining(substr string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.events {
		if strings.Contains(e, substr) {
			n++
		}
	}
	return n
}

// The claim of a run whose terminal record landed unseen (an Unknown write
// that committed) is released by the next pass, which needs no write, even
// while the request bookkeeping keeps failing: the leftover's removal
// (metadata writes refused) or the digest clear (status writes refused).
// Before, the bookkeeping ended the pass first, and emergency failover stayed
// held behind a run that had ended.
func TestDecidedRequest_ZombieClaimReleasedWhileBookkeepingFails(t *testing.T) {
	for _, tc := range []struct {
		name     string
		leftover bool
	}{
		{name: "the leftover's removal is refused", leftover: true},
		{name: "the digest clear is refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := pfHarnessAt(t, v1beta1.PlannedFailoverPhasePromoting)
			pfEndedWithDigest(h, "iad")
			if tc.leftover {
				h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "iad")
				h.faults.metaDenied = true
			} else {
				h.faults.statusDenied = true
			}
			h.step()
			if held, _ := h.topo.held(); held != "" {
				t.Fatalf("slot still held by %q behind an ended run", held)
			}
			fg := h.fg()
			if pf := fg.Status.PlannedFailover; pf.RunID != "run-1" || pf.DecidedRequestDigest == "" {
				t.Fatalf("block = %+v; want run-1's record, digest kept while writes fail", pf)
			}
			if _, ok := fg.Annotations[v1beta1.PlannedFailoverAnnotation]; ok != tc.leftover {
				t.Fatalf("request annotation present = %v, want %v", ok, tc.leftover)
			}
			if h.topo.count("claim") != 0 {
				t.Error("the leftover asked for the claim")
			}
		})
	}
}

// pfHoldStanding drives run-1 to ManualRecoveryRequired, which sets the
// automation hold in status.
func pfHoldStanding(t *testing.T) *pfEngineHarness {
	t.Helper()
	h := pfHarnessAt(t, v1beta1.PlannedFailoverPhasePromoting)
	h.topo.promote = func(PlannedRunRef) (PromoteOutcome, error) {
		return PromoteOutcome{Kind: PromoteInconsistent, Reason: v1beta1.PlannedFailoverReasonForeignWritable, MayHaveWritten: true}, nil
	}
	h.step()
	if hold := PlannedHoldFrom(h.fg()); hold == nil || hold.RunID != "run-1" {
		t.Fatalf("setup: hold = %+v", hold)
	}
	return h
}

// pfAckUntilCleared acknowledges run-1's hold and steps until the
// acknowledgement is gone.
func pfAckUntilCleared(h *pfEngineHarness) {
	h.t.Helper()
	h.setAnnotation(v1beta1.AcknowledgePlannedFailoverHoldAnnotation, "run-1")
	h.stepUntil(10, func(fg *v1beta1.MysqlFailoverGroup) bool {
		_, ok := fg.Annotations[v1beta1.AcknowledgePlannedFailoverHoldAnnotation]
		return !ok
	})
}

// A standing hold refuses a new request even while the ended run's digest
// cannot be cleared (status writes refused): the digest is bookkeeping and
// never ends the hold's pass. The request does not run after the
// acknowledgement.
func TestDecidedRequest_HoldRefusesARequestWhileTheClearFails(t *testing.T) {
	h := pfHoldStanding(t)
	pf := h.pf().DeepCopy()
	pf.DecidedRequestDigest = plannedRequestDigest("iad")
	h.setBlock(pf)
	h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "pdx")
	h.faults.statusDenied = true
	h.step()
	if _, ok := h.fg().Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Fatal("a request made while the hold stands was not refused")
	}
	if h.sink.eventsContaining("automation is held by planned failover run-1") == 0 {
		t.Fatalf("no hold refusal; events %v", h.sink.events)
	}

	h.faults.statusDenied = false
	pfAckUntilCleared(h)
	for range 3 {
		h.step()
	}
	if pf := h.pf(); pf.RunID != "run-1" || pf.DecidedRequestDigest != "" {
		t.Fatalf("block = %+v; want run-1's record with the digest cleared", pf)
	}
	if h.topo.count("claim") != 0 {
		t.Error("the refused request ran after the acknowledgement")
	}
}

// A request on the group when the hold is acknowledged was made while the
// hold stood: it is refused before a durable hold record goes, whichever
// record carries the hold, and does not run after the acknowledgement. The
// same request annotated once the acknowledgement is done is evaluated.
func TestDecidedRequest_AckRefusesARequestMadeDuringTheHold(t *testing.T) {
	for _, tc := range []struct {
		name   string
		marker bool
	}{
		{name: "hold in status"},
		{name: "hold carried by the terminal marker only", marker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h *pfEngineHarness
			if tc.marker {
				h = pfHarnessAt(t, v1beta1.PlannedFailoverPhasePromoting)
				h.setAnnotation(v1beta1.PlannedFailoverTerminalAnnotation,
					`{"schemaVersion":1,"runID":"run-1","outcome":"ManualRecoveryRequired","reason":"ForeignWritable"}`)
				h.topo.setHeld("run-1", true)
			} else {
				h = pfHoldStanding(t)
			}
			h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "pdx")
			h.setAnnotation(v1beta1.AcknowledgePlannedFailoverHoldAnnotation, "run-1")
			h.step()
			fg := h.fg()
			if _, ok := fg.Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
				t.Fatal("the request was not refused before the hold was cleared")
			}
			if PlannedHoldFrom(fg) == nil {
				t.Fatal("the hold was cleared in the pass that refused the request")
			}
			h.stepUntil(10, func(fg *v1beta1.MysqlFailoverGroup) bool {
				_, ok := fg.Annotations[v1beta1.AcknowledgePlannedFailoverHoldAnnotation]
				return !ok
			})
			h.step()
			pf := h.pf()
			if pf.RunID != "run-1" || pf.DecidedRequestDigest != "" {
				t.Fatalf("block = %+v; want run-1's record and no digest", pf)
			}
			if h.topo.count("claim") != 0 {
				t.Fatal("the request made during the hold ran after the acknowledgement")
			}
			if h.sink.eventCount(v1beta1.EventPlannedFailoverHoldAcknowledged) != 1 {
				t.Fatalf("events %v", h.sink.events)
			}

			h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "pdx")
			h.step()
			if pf := h.pf(); pf.RunID == "run-1" {
				t.Fatalf("a request made after the acknowledgement was not evaluated: block %+v", pf)
			}
			if h.sink.eventsContaining(pfDecidedRemovedEvent) != 0 {
				t.Fatalf("events %v", h.sink.events)
			}
		})
	}
}

// A legacy Deferred block is refused, and the request annotation it left
// runs as a new request (the documented upgrade contract): the refusal's
// record decides no request.
func TestDecidedRequest_LegacyDeferredRequestRunsAsNew(t *testing.T) {
	h := newPFEngineHarness(t, plannedFailoverFG(""))
	h.setBlock(&v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseDeferred, TargetSite: "pdx",
		StartTime: metav1.NewTime(h.clk.Now())})
	h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "pdx")
	h.step()
	refused := h.pf()
	if refused.Result == nil || refused.Result.Reason != v1beta1.PlannedFailoverReasonLegacyRunRefused {
		t.Fatalf("setup: block = %+v", refused)
	}
	if refused.DecidedRequestDigest != "" {
		t.Fatal("the legacy refusal recorded the request it left as decided")
	}
	h.step()
	if pf := h.pf(); pf.RunID == refused.RunID || pf.TargetSite != "pdx" {
		t.Fatalf("the legacy Deferred request did not run as a new request: block %+v", pf)
	}
	if h.sink.eventsContaining(pfDecidedRemovedEvent) != 0 {
		t.Fatalf("events %v", h.sink.events)
	}
}

// A run the terminal marker ends: the marker's write removes the request
// the live run refused (its own removal failed), and the late terminal
// record decides no request, so one made after the marker is evaluated as
// a new request once the record lands.
func TestDecidedRequest_MarkerRemovesTheRefusedRequest(t *testing.T) {
	h := pfHarnessAt(t, v1beta1.PlannedFailoverPhaseWaitingForLag)
	h.faults.statusDenied = true
	h.step() // the stall starts
	h.clk.Advance(plannedFailoverStatusStallDeadline)
	h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "iad")
	h.faults.metaFaults = []pfWriteFault{pfWriteForbidden} // consumeStaleRequest's removal
	h.step()
	fg := h.fg()
	if m, ok := ParseTerminalMarker(fg.Annotations[v1beta1.PlannedFailoverTerminalAnnotation]); !ok || m.RunID != "run-1" {
		t.Fatalf("setup: no terminal marker (%q)", fg.Annotations[v1beta1.PlannedFailoverTerminalAnnotation])
	}
	if _, ok := fg.Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Fatal("the request the live run refused outlived the terminal marker")
	}

	h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "pdx") // after the run ended
	h.faults.statusDenied = false
	h.clk.Advance(plannedFailoverMarkerRetryInterval)
	h.step() // the terminal record lands
	if pf := h.pf(); !plannedFailoverTerminal(pf) || pf.DecidedRequestDigest != "" {
		t.Fatalf("terminal record = %+v; want one that decides no request", pf)
	}
	h.step() // the marker goes
	h.step() // the request made after the marker is evaluated
	if _, ok := h.fg().Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Fatal("the request made after the marker was not evaluated")
	}
	if h.sink.eventsContaining(pfDecidedRemovedEvent) != 0 {
		t.Fatalf("a request made after the run ended was taken for a leftover; events %v", h.sink.events)
	}
}

// Once this process saw the decided annotation gone, the same value
// annotated again is a new request, even while the digest clear keeps
// failing and without a restart.
func TestDecidedRequest_SameValueAfterTheLeftoverWentIsNew(t *testing.T) {
	h := newPFEngineHarness(t, plannedFailoverFG(""))
	pfEndedWithDigest(h, "pdx")
	h.faults.statusDenied = true
	if d := h.step(); d < plannedFailoverMarkerRetryInterval {
		t.Errorf("a clear that did not commit is retried after %s; want the marker cadence", d)
	}
	if h.pf().DecidedRequestDigest == "" {
		t.Fatal("setup: the clear committed")
	}
	h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "pdx")
	h.faults.statusDenied = false
	h.step()
	if pf := h.pf(); pf.RunID == "run-1" {
		t.Fatalf("the same request annotated again was taken for the leftover: block %+v", pf)
	}
	if h.sink.eventsContaining(pfDecidedRemovedEvent) != 0 {
		t.Fatalf("events %v", h.sink.events)
	}
}

// A different request beside a digest is evaluated in the same pass,
// without waiting for the digest clear (status writes refused here).
func TestDecidedRequest_ADifferentRequestIsEvaluatedWhileTheClearFails(t *testing.T) {
	h := newPFEngineHarness(t, plannedFailoverFG(""))
	pfEndedWithDigest(h, "pdx")
	h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "iad") // the active site: skipped, a metadata write only
	h.faults.statusDenied = true
	h.step()
	if _, ok := h.fg().Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Fatal("the different request was not evaluated")
	}
	if h.sink.eventCount(v1beta1.EventPlannedFailoverSkipped) != 1 {
		t.Fatalf("events %v", h.sink.events)
	}
}

// The leftover's removal whose reply was lost is read back in the same
// pass: the refusal Event is emitted then, and the digest is cleared by
// the next pass.
func TestDecidedRequest_RemovalWithALostReplyIsReported(t *testing.T) {
	h := newPFEngineHarness(t, plannedFailoverFG(""))
	pfEndedWithDigest(h, "pdx")
	h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "pdx")
	h.faults.metaFaults = []pfWriteFault{pfWriteCommitTimeout}
	if d := h.step(); d <= 0 || d > time.Second {
		t.Errorf("requeue = %s; want the next pass soon, to clear the digest", d)
	}
	if _, ok := h.fg().Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Fatal("setup: the removal did not land")
	}
	if h.sink.eventsContaining(pfDecidedRemovedEvent) != 1 {
		t.Fatalf("events %v", h.sink.events)
	}
	h.step()
	if pf := h.pf(); pf.RunID != "run-1" || pf.DecidedRequestDigest != "" {
		t.Fatalf("block = %+v; want the digest cleared", pf)
	}
}
