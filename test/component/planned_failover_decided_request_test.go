package component

import (
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// #258: a request annotation the run decided on, whose removal fails in the
// pass that ends the run, is not admitted as a new request by the next
// pass: the terminal record keeps its digest, the next pass removes it, and
// the same request annotated again afterwards is admitted as usual.
func TestPFDecidedRequest_NotAdmittedAfterTheRunEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		// run drives a dc1 → dc2 run to its end with the leftover request
		// in place and every removal of it failing, and returns the
		// leftover's target.
		run         func(t *testing.T, h *pfHarness) string
		wantOutcome v1beta1.PlannedFailoverOutcome
	}{
		{
			name: "another request refused while the run was live",
			run: func(t *testing.T, h *pfHarness) string {
				h.request("dc2")
				h.runUntil(60, inPhase(v1beta1.PlannedFailoverPhasePromoting))
				h.store.DenyRequestRemovals(1 << 20)
				h.request("dc1") // fail back at once: refused while the run is live
				h.runUntil(60, terminal)
				return "dc1"
			},
			wantOutcome: v1beta1.PlannedFailoverOutcomeSucceeded,
		},
		{
			name: "the run's own request after a rollback",
			run: func(t *testing.T, h *pfHarness) string {
				h.tgt.setGtidExecuted(pfUUIDA + ":1-50") // the target lags: the run rolls back
				h.store.DenyRequestRemovals(1 << 20)
				h.request("dc2")
				h.runUntil(30, inPhase(v1beta1.PlannedFailoverPhaseWaitingForLag))
				h.clk.Advance(30 * time.Second)
				h.runUntil(30, terminal)
				return "dc2"
			},
			wantOutcome: v1beta1.PlannedFailoverOutcomeRolledBack,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPFHarness(t, pfOpts{})
			target := tc.run(t, h)
			ended := h.pf()
			if ended.Result.Outcome != tc.wantOutcome {
				t.Fatalf("setup: run ended %+v, want %s", ended.Result, tc.wantOutcome)
			}
			if _, ok := h.store.Object().GetAnnotations()[v1beta1.PlannedFailoverAnnotation]; !ok {
				t.Fatal("setup: the request annotation was removed despite the injected failures")
			}
			if ended.DecidedRequestDigest == "" {
				t.Fatal("the terminal record keeps no digest of the request the run decided on")
			}

			h.store.ClearFaults()
			for range 5 {
				h.pass()
				h.tick()
			}
			pf := h.pf()
			if pf.RunID != ended.RunID {
				t.Fatalf("the leftover request was admitted as run %s (phase %s, target %s)", pf.RunID, pf.Phase, pf.TargetSite)
			}
			if _, ok := h.store.Object().GetAnnotations()[v1beta1.PlannedFailoverAnnotation]; ok {
				t.Fatal("the leftover request annotation was not removed")
			}
			if pf.DecidedRequestDigest != "" {
				t.Fatal("the digest was not cleared once the leftover was removed")
			}
			if pf.Result.Outcome != tc.wantOutcome {
				t.Fatalf("the ended run's record changed: %+v", pf.Result)
			}
			if !h.sink.hasEvent("annotation removed, not admitted") {
				t.Fatalf("no Event explains the removal; events %v", h.sink.events)
			}

			// The same request annotated again is a new request.
			h.request(target)
			h.pass()
			if pf := h.pf(); pf.RunID == ended.RunID || pf.TargetSite != target {
				t.Fatalf("the request annotated again was not admitted: block %+v", pf)
			}
		})
	}
}

// A rejection's record keeps the digest of the request it removed until the
// next pass clears it. The same request annotated again in between is
// evaluated again rather than taken for a leftover: the pass that removed
// it remembers that it is gone.
func TestPFDecidedRequest_ReannotatedRightAfterARejection(t *testing.T) {
	h := newPFHarness(t, pfOpts{})
	h.request("nowhere")
	h.pass()
	first := h.pf()
	if first.Result == nil || first.Result.Reason != v1beta1.PlannedFailoverReasonUnknownSite {
		t.Fatalf("setup: block %+v, want NotStarted{UnknownSite}", first)
	}
	h.request("nowhere")
	h.pass()
	second := h.pf()
	if second.RunID == first.RunID {
		t.Fatalf("the request annotated again was not evaluated: block %+v", second)
	}
	if h.sink.hasEvent("annotation removed, not admitted") {
		t.Fatalf("the request annotated again was taken for a leftover; events %v", h.sink.events)
	}
	h.pass()
	if pf := h.pf(); pf.RunID != second.RunID || pf.DecidedRequestDigest != "" {
		t.Fatalf("block %+v; want the second rejection's record with the digest cleared", pf)
	}
}

func (s *pfSink) hasEvent(substr string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.events {
		if strings.Contains(e, substr) {
			return true
		}
	}
	return false
}
