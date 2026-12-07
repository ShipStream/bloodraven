// Package controller — the planned-failover terminal marker, the
// automation hold and its acknowledgement.
//
// A run that may have written to the target and cannot explain the result
// ends ManualRecoveryRequired. Its terminal status write also records
// status.plannedFailoverHold and the True AutomaticFailoverHeld condition
// that summarises it, and the claim slot switches to hold
// mode: automatic cross-site actions stay held for the group until a human
// resolves the split brain and annotates
// bloodraven.shipstream.io/acknowledge-planned-failover-hold=<runID>. A terminal
// marker with outcome ManualRecoveryRequired (a stalled run) holds the same
// way. The acknowledgement clears the records in an order that a restart
// at any step resumes (§10.5): the terminal record and the removal of
// status.plannedFailoverHold (the condition turns False), then the marker,
// then the slot, then the acknowledgement.
package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// holdPass keeps a standing hold in force: the slot in hold mode, new
// requests refused, and the PlannedFailoverHoldPersisted Warning every 10
// minutes. It returns the next requeue. A pending (Admitting or Deferred)
// run of another request beside the hold is ended NotStarted here; a run
// of another request that owns sites (not produced by this engine) is
// driven through claimPass, whose facade calls the hold refuses.
func (e *PlannedFailoverEngine) holdPass(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, pf *v1beta1.PlannedFailoverStatus,
	hold *PlannedHold) (time.Duration, error) {
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	if hold.RunID != "" {
		// Hydrates the hold into an empty slot, or converts the run's own
		// claim (K154: ConvertToHold installs a hold in an empty slot).
		e.topo.ConvertToHold(nn, hold.RunID, hold.Sites...)
	} else {
		// A True AutomaticFailoverHeld condition naming no run holds
		// automation too (fail closed), as startManager's hydration of it
		// does; removing the condition by hand releases it (releaseZombie).
		e.topo.ConvertToHold(nn, "")
	}

	msg := plannedHoldRefusal(hold)
	var retryConsume time.Duration
	if pf != nil && pf.RunID != hold.RunID && plannedFailoverPendingPhase(pf.Phase) && !plannedFailoverTerminal(pf) {
		return e.endNotStarted(ctx, fg, pf, v1beta1.PlannedFailoverReasonManualRecoveryPending, msg, ReleaseTerminal,
			pf.Phase == v1beta1.PlannedFailoverPhaseDeferred)
	}
	if raw, ok := fg.GetAnnotations()[v1beta1.PlannedFailoverAnnotation]; ok {
		_, keepBlock := plannedFencedSourceAwaitingHeal(fg, e.clk.Now())
		if pf == nil || (plannedFailoverTerminal(pf) && pf.RunID != hold.RunID && !keepBlock) {
			req, perr := parsePlannedFailoverAnnotation(raw)
			if perr == nil && req.Site != "" {
				next := e.newRunBlock(fg, req, v1beta1.PlannedFailoverPhaseFailed, msg)
				next.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeNotStarted,
					Reason: v1beta1.PlannedFailoverReasonManualRecoveryPending, CompletionTime: metav1.NewTime(e.clk.Now())}
				out, _, _ := e.commit(ctx, fg, false, freshRunBuild(next))
				if out != WriteCommitted {
					return requeueFor(out), nil
				}
				e.reportTerminal(nn, fg, next, v1beta1.EventPlannedFailoverRejected)
				e.consumeRequest(ctx, fg, "held")
				return plannedRequeueNext, nil
			}
		}
		// The hold run's own record stays visible; the request is refused
		// with an Event only. A removal that did not commit is retried at
		// the poll cadence, not the hold's 10-minute one: a refused request
		// left in place would start a switchover once the hold is
		// acknowledged.
		retryConsume = e.refuseHeldRequest(ctx, fg, hold)
	}
	if pf != nil && pf.RunID != hold.RunID && !plannedFailoverTerminal(pf) {
		// A run that owns sites beside a hold of another run (not produced by
		// this engine): drive it; the facade refuses its operations while the
		// slot is in hold mode.
		return e.claimPass(ctx, fg, pf)
	}

	g := e.groupMemo(nn)
	now := e.clk.Now()
	if g.holdPendingAt.IsZero() {
		g.holdPendingAt = now
	} else if now.Sub(g.holdPendingAt) >= plannedFailoverHoldPendingInterval {
		g.holdPendingAt = now
		msg := fmt.Sprintf("automatic failover is still held by planned failover %s (%s); resolve the split brain by hand, then annotate %s=%s",
			hold.RunID, hold.Reason, v1beta1.AcknowledgePlannedFailoverHoldAnnotation, hold.RunID)
		if hold.RunID == "" {
			msg = "automatic failover is still held by a True AutomaticFailoverHeld condition that names no run; resolve the split brain by hand, then remove the condition"
		}
		e.sink.Event(fg, corev1.EventTypeWarning, v1beta1.EventPlannedFailoverHoldPersisted, msg)
	}
	next := max(time.Second, plannedFailoverHoldPendingInterval-now.Sub(g.holdPendingAt))
	if retryConsume > 0 {
		next = min(next, retryConsume)
	}
	return next, nil
}

// plannedHoldRefusal is the message a request gets while hold stands. A
// hold that names no run (a bare True condition) cannot be acknowledged:
// only removing the condition clears it.
func plannedHoldRefusal(hold *PlannedHold) string {
	if hold.RunID == "" {
		return "planned failover refused: automation is held by a True AutomaticFailoverHeld condition that names no run; resolve the split brain, then remove the condition"
	}
	return fmt.Sprintf("planned failover refused: automation is held by planned failover %s (%s); resolve it, then annotate %s=%s",
		hold.RunID, hold.Reason, v1beta1.AcknowledgePlannedFailoverHoldAnnotation, hold.RunID)
}

// refuseHeldRequest refuses the request annotation with an Event only,
// keeping the hold run's record, and consumes it. It returns
// consumeRequest's requeue (non-zero while the annotation is still there).
func (e *PlannedFailoverEngine) refuseHeldRequest(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, hold *PlannedHold) time.Duration {
	raw, ok := fg.GetAnnotations()[v1beta1.PlannedFailoverAnnotation]
	if !ok {
		return 0
	}
	target := ""
	if req, err := parsePlannedFailoverAnnotation(raw); err == nil {
		target = req.Site
	}
	e.sink.Event(fg, corev1.EventTypeWarning, v1beta1.EventPlannedFailoverRejected, plannedHoldRefusal(hold))
	return e.refuseRequest(ctx, fg, target, v1beta1.PlannedFailoverReasonManualRecoveryPending, "held")
}

// plannedFailoverPendingPhase: Admitting or Deferred.
func plannedFailoverPendingPhase(p v1beta1.PlannedFailoverPhase) bool {
	return p == v1beta1.PlannedFailoverPhaseAdmitting || p == v1beta1.PlannedFailoverPhaseDeferred
}

// ackPass runs one step of the acknowledgement order (§10.5). done=false:
// the acknowledgement names another run and is ignored.
func (e *PlannedFailoverEngine) ackPass(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, hold *PlannedHold, ack string) (time.Duration, bool) {
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	if hold == nil {
		// Steps 4-6: both durable hold records are gone. Release the slot,
		// then delete the acknowledgement. Success is reported only when
		// this acknowledgement released the slot, or this process cleared
		// the hold's durable records for it (steps 2-3): an acknowledgement
		// of nothing, or one beside a slot held for another run, resumes
		// nothing (K035).
		released := e.topo.ReleasePlannedFailoverClaim(nn, ack, ReleaseAck)
		if released {
			log.FromContext(ctx).Info("planned failover: claim released", "fg", nn.String(), "runId", ack, "outcome", "", "why", string(ReleaseAck))
		}
		acked := released || (e.runMemo(ack).holdAcked && !e.topo.PlannedClaimHeld(nn))
		if out, err := e.store.DeleteHoldAck(ctx, fg, ack); out != WriteCommitted {
			log.FromContext(ctx).Info("planned failover: could not delete the hold acknowledgement; retrying",
				"fg", nn.String(), "runId", ack, "error", errString(err))
			return plannedRequeueBackoff, true
		}
		if !acked {
			msg := fmt.Sprintf("%s=%s ignored: no automation hold is standing for planned failover %q; nothing was resumed",
				v1beta1.AcknowledgePlannedFailoverHoldAnnotation, ack, ack)
			if e.topo.PlannedClaimHeld(nn) {
				msg = fmt.Sprintf("%s=%s ignored: the planned-failover claim is held for another run, which this acknowledgement does not release",
					v1beta1.AcknowledgePlannedFailoverHoldAnnotation, ack)
			}
			e.sink.Event(fg, corev1.EventTypeWarning, v1beta1.EventPlannedFailoverHoldAcknowledgmentIgnored, msg)
			return plannedRequeueNext, true
		}
		e.groupMemo(nn).holdPendingAt = time.Time{}
		e.sink.Event(fg, corev1.EventTypeNormal, v1beta1.EventPlannedFailoverHoldAcknowledged,
			fmt.Sprintf("the automation hold of planned failover %s was acknowledged and cleared; automatic failover resumes", ack))
		return plannedRequeueNext, true
	}
	if ack != hold.RunID {
		if g := e.groupMemo(nn); g.ackWarned != ack {
			g.ackWarned = ack
			e.sink.Event(fg, corev1.EventTypeWarning, v1beta1.EventPlannedFailoverHoldAcknowledgmentIgnored,
				fmt.Sprintf("%s=%s ignored: the automation hold is for planned failover %q", v1beta1.AcknowledgePlannedFailoverHoldAnnotation, ack, hold.RunID))
		}
		return 0, false
	}
	m := e.runMemo(hold.RunID)
	if !m.holdAcked {
		m.holdAcked = true
		log.FromContext(ctx).Info("planned failover: hold acknowledged", "fg", nn.String(), "runId", hold.RunID)
	}

	// A request on the group was made while the hold stood: refuse it
	// before a durable hold record goes, whichever record carries the hold.
	// The writes below are conditioned on this object, so a request made
	// after this read makes them conflict, and the next pass refuses it too.
	if _, ok := fg.GetAnnotations()[v1beta1.PlannedFailoverAnnotation]; ok {
		if d := e.refuseHeldRequest(ctx, fg, hold); d > 0 {
			return d, true
		}
		return plannedRequeueNext, true
	}

	// Step 2: the terminal record (when only the marker carries the hold)
	// and the condition removal, in one conditioned status write.
	pf := fg.Status.PlannedFailover
	var final *v1beta1.PlannedFailoverStatus
	if pf != nil && pf.RunID == hold.RunID && !plannedFailoverTerminal(pf) {
		final = m.pendingTerminal
		if final == nil || final.RunID != pf.RunID {
			final = e.terminalRecord(pf, plannedEnd{outcome: v1beta1.PlannedFailoverOutcomeManualRecoveryRequired, reason: hold.Reason,
				warnings: []v1beta1.PlannedFailoverWarning{v1beta1.PlannedFailoverWarningStatusStalled},
				msg:      fmt.Sprintf("ended ManualRecoveryRequired (%s) by the terminal marker; the hold was acknowledged", hold.Reason)})
		} else {
			final = final.DeepCopy()
		}
		final.Revision = pf.Revision + 1
		// The marker's write removed any request the run had refused, so
		// this record decides none (stampDecidedRequest).
		final.DecidedRequestDigest = ""
	}
	if final != nil || hold.FromStatus {
		out, err := e.store.ClearHold(ctx, fg, hold.RunID, final)
		e.yield(plannedYieldAfterWrite)
		if out != WriteCommitted {
			log.FromContext(ctx).Info("planned failover: could not clear the hold condition; retrying",
				"fg", nn.String(), "runId", hold.RunID, "outcome", out.String(), "error", errString(err))
			return requeueFor(out), true
		}
		if final != nil {
			// The run was reported when the marker ended it.
			m.pendingTerminal = nil
		}
		return plannedRequeueNext, true
	}
	// Step 3: the marker. A failed delete is retried; the slot stays held.
	if hold.FromMarker {
		if out, err := e.store.ClearTerminalMarker(ctx, fg, hold.RunID); out != WriteCommitted {
			log.FromContext(ctx).Info("planned failover: could not delete the hold's terminal marker; retrying",
				"fg", nn.String(), "runId", hold.RunID, "outcome", out.String(), "error", errString(err))
			return requeueFor(out), true
		}
	}
	return plannedRequeueNext, true
}
