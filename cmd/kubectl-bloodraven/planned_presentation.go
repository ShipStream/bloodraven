package main

import (
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"

	apimeta "k8s.io/apimachinery/pkg/api/meta"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
)

// Documentation the planned-failover output points to.
const (
	plannedHoldRunbookURL      = "https://bloodraven.dev/docs/operations/runbooks#planned-failover-automation-hold"
	plannedFencedRunbookURL    = "https://bloodraven.dev/docs/operations/runbooks#planned-failover-left-the-source-fenced"
	plannedRunbookURL          = "https://bloodraven.dev/docs/operations/runbooks#planned-failover"
	plannedUnconfirmedDocURL   = "https://bloodraven.dev/docs/operations/planned-failover#promoted-but-unconfirmed"
	plannedFailoverOutcomesURL = "https://bloodraven.dev/docs/operations/planned-failover#outcomes-and-reasons"
)

// plannedWaitReasonText says what admission.waitReason means, after the
// table in the planned-failover docs. The field is the latest reason the
// claim was not granted, so the output calls it the last recorded wait.
// TestPlannedReasonTextsCoverTheCRD keeps it complete.
var plannedWaitReasonText = map[v1beta1.PlannedFailoverWaitReason]string{
	v1beta1.PlannedFailoverWaitManagerAbsent:            "no topology manager is running for the group",
	v1beta1.PlannedFailoverWaitManagerNotReady:          "the topology manager has not completed a poll",
	v1beta1.PlannedFailoverWaitManagerRetiring:          "the topology manager is being replaced",
	v1beta1.PlannedFailoverWaitPredecessorBusy:          "a replaced topology manager is still changing the sites",
	v1beta1.PlannedFailoverWaitAuthorityUnsettled:       "the primary is not settled (a failover is in flight, or no unique writable primary), or deployment admission could not be checked; the message says which",
	v1beta1.PlannedFailoverWaitPeerUnreadable:           "the source or a PrimaryCandidate or DisasterRecovery site did not answer",
	v1beta1.PlannedFailoverWaitTargetNotReady:           "the target is not a healthy replica of the source",
	v1beta1.PlannedFailoverWaitPromotionInFlight:        "a promotion holds the sites",
	v1beta1.PlannedFailoverWaitUpdateInFlight:           "an ordered update holds the sites",
	v1beta1.PlannedFailoverWaitRecoveryInFlight:         "a recovery, connection-drain or source-convergence step is running",
	v1beta1.PlannedFailoverWaitBootstrapInFlight:        "a bootstrap holds the sites",
	v1beta1.PlannedFailoverWaitRestoreInFlight:          "an in-place restore, or an initFromBackup restore that has not succeeded, holds the sites",
	v1beta1.PlannedFailoverWaitKeyringRotation:          "a keyring rotation of the target is being admitted",
	v1beta1.PlannedFailoverWaitDragonflyUpgradeInFlight: "a Dragonfly snapshot upgrade is in flight",
	v1beta1.PlannedFailoverWaitClaimHeld:                "another run holds the planned-failover claim, or the deployment admission reservation is refused; the message says which",
	v1beta1.PlannedFailoverWaitStatusUnsettled:          "status is not settled",
}

// plannedDeferReasonText says why a run is Deferred (admission.deferReason).
var plannedDeferReasonText = map[v1beta1.PlannedFailoverDeferReason]string{
	v1beta1.PlannedFailoverDeferCooldownActive: "the anti-flap cooldown is active (onCooldown: Defer)",
	v1beta1.PlannedFailoverDeferDeploymentHold: "a deployment failover-hold lease stands",
}

// plannedWarningText says what a result.warnings entry records. The texts
// describe; what to do about a warning depends on the outcome, so
// plannedOutcomeNextStep says that.
var plannedWarningText = map[v1beta1.PlannedFailoverWarning]string{
	v1beta1.PlannedFailoverWarningDNSUpdateFailed:                "the DNS update failed and the topology manager retries it; check the -primary Service's endpoints and the DNS record",
	v1beta1.PlannedFailoverWarningDragonflySessionsLost:          "Dragonfly took over on the target, but the MySQL run did not succeed; check which site MySQL is writable on",
	v1beta1.PlannedFailoverWarningTargetReplicationNotRestored:   "the run left the target without a running replication channel",
	v1beta1.PlannedFailoverWarningUnreachablePeers:               "one or more peers did not answer during the run; with FenceFailed or PeerUnreadable a required peer blocked it",
	v1beta1.PlannedFailoverWarningFenceNotAttributable:           "the run could not prove the source's fence is its own, so it did not lift it",
	v1beta1.PlannedFailoverWarningStatusStalled:                  "status writes stalled; the run ended with a terminal marker",
	v1beta1.PlannedFailoverWarningSourceReplaced:                 "the source's server_uuid changed during the run (a clone or restore replaced it)",
	v1beta1.PlannedFailoverWarningTargetSuperReadOnlyNotRestored: "the rollback could not verify super_read_only=ON on the target, which may accept writes from privileged sessions",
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
// docs' outcome table and runbooks; "" when nothing is left to do. The
// reason and the warnings refine it where the docs make the action depend
// on them. hold is the automation hold standing now (nil when none): a
// ManualRecoveryRequired run whose hold was cleared has nothing left to do.
// How to clear a hold is printed by plannedHoldHint, which knows whether
// the hold can be acknowledged; the next step only points to it.
func plannedOutcomeNextStep(outcome v1beta1.PlannedFailoverOutcome, reason v1beta1.PlannedFailoverReason,
	warnings []v1beta1.PlannedFailoverWarning, hold *brcontroller.PlannedHold) string {
	has := func(w v1beta1.PlannedFailoverWarning) bool { return slices.Contains(warnings, w) }
	// targetRepair is what a rollback that left the target behind needs
	// before another request.
	targetRepair := ""
	switch {
	case has(v1beta1.PlannedFailoverWarningTargetSuperReadOnlyNotRestored):
		targetRepair = "set super_read_only=ON on the target by hand and confirm it reads 1, then restore its replication channel or reclone it (" + plannedRunbookURL + ")"
	case has(v1beta1.PlannedFailoverWarningTargetReplicationNotRestored):
		targetRepair = "restore the target's replication channel by hand or reclone it (" + plannedRunbookURL + ")"
	}
	switch outcome {
	case v1beta1.PlannedFailoverOutcomeNotStarted:
		switch {
		case reason == v1beta1.PlannedFailoverReasonAlreadyActive:
			return ""
		case reason == v1beta1.PlannedFailoverReasonManualRecoveryPending && hold != nil:
			return "an automation hold stands; resolve the sites by hand and clear the hold as shown below, then request again"
		case reason == v1beta1.PlannedFailoverReasonManualRecoveryPending:
			return "the automation hold has been cleared; request again"
		}
		return "nothing was sent to any site; fix the reason and request again"
	case v1beta1.PlannedFailoverOutcomeRolledBack:
		state := "nothing was written to the target and the source is writable"
		switch reason {
		case v1beta1.PlannedFailoverReasonStatusStalled:
			state = "the run sent no fence and did not read the source, which may be read-only for another reason; check that it is writable"
		case v1beta1.PlannedFailoverReasonTargetChanged:
			state = "the source is writable; the target was replaced during the run, and any writes the replaced target accepted are lost; read the TargetChanged entry (" + plannedFailoverOutcomesURL + ")"
		}
		if targetRepair != "" {
			return state + "; " + targetRepair + ", then request again"
		}
		return state + "; fix the reason and request again"
	case v1beta1.PlannedFailoverOutcomeSourceLeftFenced:
		step := "the run did not make the source writable again; check read_only on every site, most cases heal on their own: " + plannedFencedRunbookURL
		if has(v1beta1.PlannedFailoverWarningFenceNotAttributable) ||
			reason == v1beta1.PlannedFailoverReasonLegacyRunRefused || reason == v1beta1.PlannedFailoverReasonUnknownSite {
			step = "the operator does not lift this fence; check read_only on every site and unfence by hand: " + plannedFencedRunbookURL
		}
		if targetRepair != "" {
			step += "; the target also needs repair: " + targetRepair
		}
		return step
	case v1beta1.PlannedFailoverOutcomePromotedUnconfirmed:
		return "the target may be writable; see " + plannedUnconfirmedDocURL
	case v1beta1.PlannedFailoverOutcomeManualRecoveryRequired:
		if hold == nil {
			return ""
		}
		if reason == v1beta1.PlannedFailoverReasonSourceUnfenced {
			return "automatic failover is held; the source lost transactions the target holds: save them before any reclone or channel repair, resolve the sites by hand, then clear the hold as shown below"
		}
		return "automatic failover is held; resolve the split brain by hand, then clear the hold as shown below"
	case v1beta1.PlannedFailoverOutcomeSucceeded, "":
		return ""
	}
	return "see " + plannedFailoverOutcomesURL
}

// plannedMarkerWarnings is the warning list of a run ended by the terminal
// marker: the marker's own, with StatusStalled, which every marker implies
// (a marker written by an older operator carries no list).
func plannedMarkerWarnings(m brcontroller.TerminalMarker) []v1beta1.PlannedFailoverWarning {
	ws := slices.Clone(m.Warnings)
	if !slices.Contains(ws, v1beta1.PlannedFailoverWarningStatusStalled) {
		ws = append(ws, v1beta1.PlannedFailoverWarningStatusStalled)
	}
	return ws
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

// plannedWaitDetail is the operator's detail for the recorded wait reason:
// the part of the run's message after "(<reason>): ", which the operator
// writes as "waiting for admission (<reason>): <detail>" or "deferred;
// admission waiting (<reason>): <detail>". "" when the message has none.
func plannedWaitDetail(msg string, reason v1beta1.PlannedFailoverWaitReason) string {
	marker := "(" + string(reason) + "): "
	if i := strings.Index(msg, marker); i >= 0 {
		return msg[i+len(marker):]
	}
	return ""
}

// printPlannedHold prints the group's automation hold, read as the operator
// reads it (brcontroller.PlannedHoldFrom), and how to clear it. It prints
// nothing when no hold stands. cluster carries the --kubeconfig and
// --context flags of the invoking command into the printed commands.
func printPlannedHold(out io.Writer, fg *v1beta1.MysqlFailoverGroup, cluster string) {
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
		fmt.Fprintln(out, "  Recorded by: the planned-failover-terminal marker only (status does not record this hold)")
	}
	for _, line := range plannedHoldHint(fg, hold, cluster) {
		fmt.Fprintf(out, "  %s\n", line)
	}
}

// plannedHoldHint says how to clear hold: the acknowledgement command,
// bound to the held run with --run-id, for a hold that names a run (or,
// when an acknowledgement for it is already written, to wait for the
// operator); for a condition that names no run, that only removing the
// condition clears it. When another hold record stands behind hold (a
// terminal marker of another run, which the operator holds on once hold is
// cleared), it says that this one needs its own acknowledgement.
func plannedHoldHint(fg *v1beta1.MysqlFailoverGroup, hold *brcontroller.PlannedHold, cluster string) []string {
	var lines []string
	if hold.RunID == "" {
		lines = []string{
			"Automatic failover is held, and no acknowledgement can clear this hold. Resolve the sites by hand,",
			"then remove the AutomaticFailoverHeld condition; see " + plannedHoldRunbookURL,
		}
	} else {
		ack, acked := fg.Annotations[v1beta1.AcknowledgePlannedFailoverHoldAnnotation]
		switch {
		case acked && strings.TrimSpace(ack) == hold.RunID:
			lines = []string{
				"Acknowledgement: written for this run; the operator clears the hold and then removes the annotation. Do not acknowledge again;",
				"this section disappears when the hold is gone: " + plannedCommand("status", fg, cluster),
			}
		case acked:
			lines = []string{
				fmt.Sprintf("Acknowledgement: %q does not name the held run; the operator ignores it", ack),
			}
			fallthrough
		default:
			lines = append(lines,
				"Automatic failover is held. Resolve the split brain by hand ("+plannedHoldRunbookURL+"),",
				"then acknowledge the hold: "+plannedCommand("ack-planned-failover-hold", fg, cluster, "--run-id", hold.RunID),
			)
		}
	}
	if next := plannedShadowedHold(fg, hold); next != nil {
		lines = append(lines, fmt.Sprintf("After that, the planned-failover-terminal marker still holds automation for planned failover %s (%s);", next.RunID, next.Reason),
			"acknowledge it too: "+plannedCommand("ack-planned-failover-hold", fg, cluster, "--run-id", next.RunID))
	}
	return lines
}

// plannedShadowedHold returns the hold the operator reads once hold's own
// records are gone: a ManualRecoveryRequired terminal marker naming another
// run, which PlannedHoldFrom reports only after status.plannedFailoverHold
// and a True AutomaticFailoverHeld condition are cleared. nil when there is
// none.
func plannedShadowedHold(fg *v1beta1.MysqlFailoverGroup, hold *brcontroller.PlannedHold) *brcontroller.PlannedHold {
	if !hold.FromStatus {
		return nil
	}
	rest := fg.DeepCopy()
	rest.Status.PlannedFailoverHold = nil
	apimeta.RemoveStatusCondition(&rest.Status.Conditions, v1beta1.ConditionAutomaticFailoverHeld)
	next := brcontroller.PlannedHoldFrom(rest)
	if next == nil || next.RunID == "" || next.RunID == hold.RunID {
		return nil
	}
	return next
}

// shellSafe matches a word a POSIX shell reads literally.
var shellSafe = regexp.MustCompile(`^[A-Za-z0-9_./:@%+=,-]+$`)

// shellWord quotes s for a POSIX shell when it needs it.
func shellWord(s string) string {
	if shellSafe.MatchString(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// plannedCommand renders "kubectl bloodraven <sub> <group> -n <ns> [args]"
// followed by cluster, every word quoted for a shell.
func plannedCommand(sub string, fg *v1beta1.MysqlFailoverGroup, cluster string, args ...string) string {
	words := []string{"kubectl", "bloodraven", sub, shellWord(fg.Name), "-n", shellWord(fg.Namespace)}
	for _, a := range args {
		words = append(words, shellWord(a))
	}
	return strings.Join(words, " ") + cluster
}
