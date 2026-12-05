package main

import (
	"fmt"
	"io"
	"strings"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
)

// Documentation the planned-failover output points to.
const (
	plannedHoldRunbookURL      = "https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold"
	plannedFencedRunbookURL    = "https://bloodraven.dev/docs/operations/runbooks#planned-failover-left-the-source-fenced"
	plannedUnconfirmedDocURL   = "https://bloodraven.dev/docs/operations/planned-failover#promoted-but-unconfirmed"
	plannedFailoverOutcomesURL = "https://bloodraven.dev/docs/operations/planned-failover#outcomes-and-reasons"
)

// plannedWaitReasonText says what an Admitting run waits for
// (admission.waitReason), after the table in the planned-failover docs.
// TestPlannedReasonTextsCoverTheCRD keeps it complete.
var plannedWaitReasonText = map[v1beta1.PlannedFailoverWaitReason]string{
	v1beta1.PlannedFailoverWaitManagerAbsent:            "no topology manager is running for the group",
	v1beta1.PlannedFailoverWaitManagerNotReady:          "the topology manager has not completed a poll",
	v1beta1.PlannedFailoverWaitManagerRetiring:          "the topology manager is being replaced",
	v1beta1.PlannedFailoverWaitPredecessorBusy:          "a replaced topology manager is still changing the sites",
	v1beta1.PlannedFailoverWaitAuthorityUnsettled:       "the primary is not settled (a failover is in flight, or no unique writable primary)",
	v1beta1.PlannedFailoverWaitPeerUnreadable:           "the source or a PrimaryCandidate or DisasterRecovery site did not answer",
	v1beta1.PlannedFailoverWaitTargetNotReady:           "the target is not a healthy replica of the source",
	v1beta1.PlannedFailoverWaitPromotionInFlight:        "a promotion holds the sites",
	v1beta1.PlannedFailoverWaitUpdateInFlight:           "an ordered update holds the sites",
	v1beta1.PlannedFailoverWaitRecoveryInFlight:         "a recovery, connection-drain or source-convergence step is running",
	v1beta1.PlannedFailoverWaitBootstrapInFlight:        "a bootstrap holds the sites",
	v1beta1.PlannedFailoverWaitRestoreInFlight:          "an in-place restore holds the sites",
	v1beta1.PlannedFailoverWaitKeyringRotation:          "a keyring rotation of the target is being admitted",
	v1beta1.PlannedFailoverWaitDragonflyUpgradeInFlight: "a Dragonfly snapshot upgrade is in flight",
	v1beta1.PlannedFailoverWaitClaimHeld:                "another run holds the claim",
	v1beta1.PlannedFailoverWaitStatusUnsettled:          "status is not settled",
}

// plannedDeferReasonText says why a run is Deferred (admission.deferReason).
var plannedDeferReasonText = map[v1beta1.PlannedFailoverDeferReason]string{
	v1beta1.PlannedFailoverDeferCooldownActive: "the anti-flap cooldown is active (onCooldown: Defer)",
	v1beta1.PlannedFailoverDeferDeploymentHold: "a deployment failover-hold lease stands",
}

// plannedWarningText says what a result.warnings entry means for the
// operator of the group.
var plannedWarningText = map[v1beta1.PlannedFailoverWarning]string{
	v1beta1.PlannedFailoverWarningDNSUpdateFailed:                "the DNS update failed; the -primary Service already carries writes and the topology manager repairs DNS",
	v1beta1.PlannedFailoverWarningDragonflySessionsLost:          "Dragonfly leads on the target while MySQL stayed on the source",
	v1beta1.PlannedFailoverWarningTargetReplicationNotRestored:   "the target has no running replication channel; restore it by hand or reclone the target",
	v1beta1.PlannedFailoverWarningUnreachablePeers:               "a peer did not answer at a step where that is allowed",
	v1beta1.PlannedFailoverWarningFenceNotAttributable:           "the source is read-only, but the fence is not provably this run's, so the run did not clear it",
	v1beta1.PlannedFailoverWarningStatusStalled:                  "status writes stalled; the run ended with a terminal marker",
	v1beta1.PlannedFailoverWarningSourceReplaced:                 "the source's server_uuid changed during the run; the target is left for a reclone",
	v1beta1.PlannedFailoverWarningTargetSuperReadOnlyNotRestored: "the target may accept writes from privileged sessions; set super_read_only=ON on it by hand",
}

// describe renders "<token>: <text>", or the token alone when it has no
// text (a value from a newer operator).
func describe[K ~string](token K, texts map[K]string) string {
	if t := texts[token]; t != "" {
		return string(token) + ": " + t
	}
	return string(token)
}

// plannedOutcomeNextStep is the next step for a terminal outcome, after the
// docs' outcome table; "" when nothing is left to do. held says whether an
// automation hold stands now: a ManualRecoveryRequired run whose hold was
// acknowledged has nothing left to do. The hold itself is described by
// printPlannedHold, which names the command that clears it.
func plannedOutcomeNextStep(outcome v1beta1.PlannedFailoverOutcome, reason v1beta1.PlannedFailoverReason, held bool) string {
	switch outcome {
	case v1beta1.PlannedFailoverOutcomeNotStarted:
		switch {
		case reason == v1beta1.PlannedFailoverReasonAlreadyActive:
			return ""
		case reason == v1beta1.PlannedFailoverReasonManualRecoveryPending && held:
			return "an automation hold stands; acknowledge it before requesting again"
		case reason == v1beta1.PlannedFailoverReasonManualRecoveryPending:
			return "the automation hold has been cleared; request again"
		}
		return "nothing was sent to any site; fix the reason and request again"
	case v1beta1.PlannedFailoverOutcomeRolledBack:
		return "nothing was written to the target and the source is writable; fix the reason and request again"
	case v1beta1.PlannedFailoverOutcomeSourceLeftFenced:
		return "the source stays read-only; most cases heal on their own, see " + plannedFencedRunbookURL
	case v1beta1.PlannedFailoverOutcomePromotedUnconfirmed:
		return "the target may be writable; see " + plannedUnconfirmedDocURL
	case v1beta1.PlannedFailoverOutcomeManualRecoveryRequired:
		if !held {
			return ""
		}
		return "automatic failover is held; resolve the split brain by hand, then acknowledge the hold"
	case v1beta1.PlannedFailoverOutcomeSucceeded, "":
		return ""
	}
	return "see " + plannedFailoverOutcomesURL
}

// printPlannedWarnings prints a result's warnings, one per line with what
// each means.
func printPlannedWarnings(out io.Writer, indent string, warnings []v1beta1.PlannedFailoverWarning) {
	if len(warnings) == 0 {
		return
	}
	fmt.Fprintf(out, "%sWarnings:\n", indent)
	for _, w := range warnings {
		fmt.Fprintf(out, "%s  %s\n", indent, describe(w, plannedWarningText))
	}
}

// printPlannedHold prints the group's automation hold, read as the operator
// reads it (brcontroller.PlannedHoldFrom), and how to clear it. It prints
// nothing when no hold stands.
func printPlannedHold(out io.Writer, fg *v1beta1.MysqlFailoverGroup) {
	hold := brcontroller.PlannedHoldFrom(fg)
	if hold == nil {
		return
	}
	fmt.Fprintln(out, "Automation hold:")
	if hold.RunID == "" {
		fmt.Fprintln(out, "  Run: - (the AutomaticFailoverHeld condition names no run; status.plannedFailoverHold is absent)")
	} else {
		fmt.Fprintf(out, "  Run: %s\n", hold.RunID)
	}
	if hold.Reason != "" {
		fmt.Fprintf(out, "  Reason: %s\n", hold.Reason)
	}
	source, target := "", ""
	if h := fg.Status.PlannedFailoverHold; h != nil && h.RunID == hold.RunID {
		source, target = h.SourceSite, h.TargetSite
	} else if pf := fg.Status.PlannedFailover; pf != nil && hold.RunID != "" && pf.RunID == hold.RunID {
		source, target = pf.SourceSite, pf.TargetSite
	}
	if source != "" || target != "" {
		fmt.Fprintf(out, "  Source -> Target: %s -> %s\n", emptyDash(source), emptyDash(target))
	}
	if len(hold.Sites) > 0 {
		fmt.Fprintf(out, "  Writable or ambiguous sites: %s\n", strings.Join(hold.Sites, ", "))
	}
	if h := fg.Status.PlannedFailoverHold; h != nil && h.RunID == hold.RunID && !h.HoldTime.IsZero() {
		fmt.Fprintf(out, "  Held since: %s ago\n", age(h.HoldTime.Time))
	}
	if !hold.FromStatus {
		fmt.Fprintln(out, "  Recorded by: the planned-failover-terminal marker only (status writes stalled)")
	}
	for _, line := range plannedHoldHint(fg, hold) {
		fmt.Fprintf(out, "  %s\n", line)
	}
}

// plannedHoldHint says how to clear hold: the acknowledgement command for a
// hold that names a run (and whether one is already pending), or, for a
// condition that names none, that only removing the condition clears it.
func plannedHoldHint(fg *v1beta1.MysqlFailoverGroup, hold *brcontroller.PlannedHold) []string {
	if hold.RunID == "" {
		return []string{
			"Automatic failover is held, and no acknowledgement can clear this hold. Resolve the sites by hand,",
			"then remove the AutomaticFailoverHeld condition; see " + plannedHoldRunbookURL,
		}
	}
	lines := []string{}
	if ack, ok := fg.Annotations[v1beta1.AcknowledgePlannedFailoverHoldAnnotation]; ok {
		if strings.TrimSpace(ack) == hold.RunID {
			lines = append(lines, "Acknowledgement: written for this run; the operator has not processed it yet")
		} else {
			lines = append(lines, fmt.Sprintf("Acknowledgement: %q does not name the held run; the operator ignores it", ack))
		}
	}
	return append(lines,
		"Automatic failover is held. Resolve the split brain by hand ("+plannedHoldRunbookURL+"),",
		"then acknowledge the hold: kubectl bloodraven ack-planned-failover-hold "+fg.Name+" -n "+fg.Namespace,
	)
}
