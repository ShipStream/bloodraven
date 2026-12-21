// Package controller — the planned-failover durable-claim contract.
//
// This file fixes the names, types and error contracts the planned-failover
// engine, its status store and its topology facade are built against: the run
// identity and records, the terminal marker and the automation hold, the
// status predicates, and the interfaces between the engine (store, topology,
// registry, sink). The engine is in planned_failover_engine.go and the claim
// slot in planned_failover_claim.go.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/actionvalue"
)

// ---------- annotations ----------

// ---------- identity, records, markers ----------

// PlannedRunRef names the run a facade call acts for. Every mutating call
// checks it against the slot before its first statement.
type PlannedRunRef struct {
	Group  types.NamespacedName
	RunID  string
	Source string
	Target string
	// Start is when the run started (plannedRunStartTime); zero when not
	// known.
	Start time.Time
}

// FailoverRecordRef is {lastFailover, lastFailoverTarget} at second
// precision, UTC. Build it only with newFailoverRecordRef.
type FailoverRecordRef struct {
	LastFailover       time.Time
	LastFailoverTarget string
	// Sequence is the record's number (0: unnumbered). It is carried, not
	// compared: sameFailoverRecord identifies a record by time and target.
	Sequence int64
}

// newFailoverRecordRef truncates t to the second in UTC, the precision of
// both durable copies of the failover record.
func newFailoverRecordRef(t time.Time, target string) FailoverRecordRef {
	return FailoverRecordRef{LastFailover: t.UTC().Truncate(time.Second), LastFailoverTarget: target}
}

// sameFailoverRecord is the only comparison of failover records: the times
// at second precision (recordFailover stamps nanoseconds in memory, while
// both durable copies hold seconds) and the targets exactly.
func sameFailoverRecord(a, b FailoverRecordRef) bool {
	return a.LastFailover.UTC().Truncate(time.Second).Equal(b.LastFailover.UTC().Truncate(time.Second)) &&
		a.LastFailoverTarget == b.LastFailoverTarget
}

// failoverRecordRefFromAPI converts the persisted copy; nil is no history.
func failoverRecordRefFromAPI(r *v1beta1.FailoverRecordRef) FailoverRecordRef {
	if r == nil {
		return FailoverRecordRef{}
	}
	var t time.Time
	if r.Time != nil {
		t = r.Time.Time
	}
	ref := newFailoverRecordRef(t, r.Target)
	if validFailoverSequence(r.Sequence) {
		ref.Sequence = r.Sequence
	}
	return ref
}

// toAPI converts to the persisted copy, at second precision. A zero time is
// omitted.
func (r FailoverRecordRef) toAPI() *v1beta1.FailoverRecordRef {
	out := &v1beta1.FailoverRecordRef{Target: r.LastFailoverTarget, Sequence: r.Sequence}
	if !r.LastFailover.IsZero() {
		t := metav1.NewTime(r.LastFailover.UTC().Truncate(time.Second))
		out.Time = &t
	}
	return out
}

// failoverRecordedAfterRun reports whether rec is a failover recorded after
// the run pf started. A numbered record other than the one the run claimed
// against was recorded after the run started when its number is above that
// record's (claimBaseline.sequence; every number is given above the
// numbers the group held, and nothing records a failover under the claim),
// whatever its stamp says: a later failover stamped by a slower clock is
// still later. An unnumbered record (an older operator's), or a run that
// claimed nothing, is judged by time against the run's start.
func failoverRecordedAfterRun(rec FailoverRecord, pf *v1beta1.PlannedFailoverStatus) bool {
	if rec.IsZero() {
		return false
	}
	if pf.ClaimBaseline != nil && rec.Sequence > 0 {
		base := failoverRecordRefFromAPI(pf.ClaimBaseline)
		if !sameFailoverRecord(newFailoverRecordRef(rec.LastFailover, rec.LastFailoverTarget), base) {
			return rec.Sequence > base.Sequence
		}
	}
	return rec.LastFailover.UTC().Truncate(time.Second).After(plannedRunStartTime(pf).UTC().Truncate(time.Second))
}

// durableFailoverRecord is the newer of status and the out-of-band record
// (EffectiveFailoverRecord), as a FailoverRecordRef; err as EffectiveFailoverRecord.
func durableFailoverRecord(fg *v1beta1.MysqlFailoverGroup, now time.Time) (FailoverRecordRef, error) {
	rec, _, err := EffectiveFailoverRecord(fg, now)
	return newFailoverRecordRef(rec.LastFailover, rec.LastFailoverTarget), err
}

// TerminalMarkerSchemaVersion is the only planned-failover-terminal payload
// version this operator writes and reads.
const TerminalMarkerSchemaVersion = 1

// TerminalMarker is the planned-failover-terminal annotation value.
type TerminalMarker struct {
	RunID   string
	Outcome v1beta1.PlannedFailoverOutcome
	Reason  v1beta1.PlannedFailoverReason
	// Warnings are the run's terminal warnings. A restart reads them back
	// where the terminal status record has not landed: FenceNotAttributable
	// keeps a SourceLeftFenced source from being named for re-assert.
	Warnings []v1beta1.PlannedFailoverWarning
}

// terminalMarkerPayload is the annotation's JSON form.
type terminalMarkerPayload struct {
	SchemaVersion int                              `json:"schemaVersion"`
	RunID         string                           `json:"runID"`
	Outcome       v1beta1.PlannedFailoverOutcome   `json:"outcome"`
	Reason        v1beta1.PlannedFailoverReason    `json:"reason,omitempty"`
	Warnings      []v1beta1.PlannedFailoverWarning `json:"warnings,omitempty"`
}

// String renders the versioned JSON payload; the reason may be empty.
func (m TerminalMarker) String() string {
	b, err := json.Marshal(terminalMarkerPayload{SchemaVersion: TerminalMarkerSchemaVersion, RunID: m.RunID,
		Outcome: m.Outcome, Reason: m.Reason, Warnings: m.Warnings})
	if err != nil {
		// Unreachable: every member is a string or an int.
		panic(err)
	}
	return string(b)
}

// ParseTerminalMarker parses a TerminalMarker. false means malformed: not
// the JSON payload, an unknown schemaVersion, an empty runID, or an unknown
// outcome, reason or warning. A malformed marker never proves anything: callers
// treat it as absent and log it.
func ParseTerminalMarker(v string) (TerminalMarker, bool) {
	var p terminalMarkerPayload
	dec := json.NewDecoder(strings.NewReader(v))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil || p.SchemaVersion != TerminalMarkerSchemaVersion || p.RunID == "" {
		return TerminalMarker{}, false
	}
	// Anything after the object but whitespace is malformed. Decoder.More
	// is not enough: it reports false before a stray '}' or ']'.
	var rest json.RawMessage
	if err := dec.Decode(&rest); !errors.Is(err, io.EOF) {
		return TerminalMarker{}, false
	}
	m := TerminalMarker{RunID: p.RunID, Outcome: p.Outcome, Reason: p.Reason, Warnings: p.Warnings}
	if !slices.Contains(plannedFailoverOutcomes, m.Outcome) {
		return TerminalMarker{}, false
	}
	if m.Reason != "" && !slices.Contains(plannedFailoverReasons, m.Reason) {
		return TerminalMarker{}, false
	}
	for _, w := range m.Warnings {
		if !slices.Contains(plannedFailoverWarnings, w) {
			return TerminalMarker{}, false
		}
	}
	return m, true
}

// parseHoldMarker reads a terminal marker for hold detection only. A hold
// fails closed: a marker the strict parse rejects (an unknown field or
// schemaVersion, an unfamiliar reason, a newer or edited writer) still
// holds automation when it is a JSON object naming a run with outcome
// ManualRecoveryRequired. Its reason is kept only when it is a known one.
// Nothing else may read a marker this leniently: it proves no terminal
// outcome, only that automation must stay held.
func parseHoldMarker(v string) (TerminalMarker, bool) {
	if m, ok := ParseTerminalMarker(v); ok {
		return m, m.Outcome == v1beta1.PlannedFailoverOutcomeManualRecoveryRequired
	}
	var p terminalMarkerPayload
	if err := json.Unmarshal([]byte(v), &p); err != nil || strings.TrimSpace(p.RunID) == "" ||
		p.Outcome != v1beta1.PlannedFailoverOutcomeManualRecoveryRequired {
		return TerminalMarker{}, false
	}
	m := TerminalMarker{RunID: p.RunID, Outcome: p.Outcome}
	if slices.Contains(plannedFailoverReasons, p.Reason) {
		m.Reason = p.Reason
	}
	return m, true
}

// TerminalMarkerNames reports whether the terminal marker value v names
// runID: strictly parsed, or a hold marker parseHoldMarker accepts (so an
// acknowledgement can delete the marker that holds automation).
func TerminalMarkerNames(v, runID string) bool {
	if m, ok := ParseTerminalMarker(v); ok {
		return m.RunID == runID
	}
	m, ok := parseHoldMarker(v)
	return ok && m.RunID == runID
}

// plannedFailoverOutcomes and plannedFailoverReasons are every value of the
// API enums, in their kubebuilder order.
var (
	plannedFailoverOutcomes = []v1beta1.PlannedFailoverOutcome{
		v1beta1.PlannedFailoverOutcomeSucceeded,
		v1beta1.PlannedFailoverOutcomeNotStarted,
		v1beta1.PlannedFailoverOutcomeRolledBack,
		v1beta1.PlannedFailoverOutcomeSourceLeftFenced,
		v1beta1.PlannedFailoverOutcomePromotedUnconfirmed,
		v1beta1.PlannedFailoverOutcomeManualRecoveryRequired,
	}
	plannedFailoverWarnings = []v1beta1.PlannedFailoverWarning{
		v1beta1.PlannedFailoverWarningDNSUpdateFailed,
		v1beta1.PlannedFailoverWarningDragonflySessionsLost,
		v1beta1.PlannedFailoverWarningTargetReplicationNotRestored,
		v1beta1.PlannedFailoverWarningUnreachablePeers,
		v1beta1.PlannedFailoverWarningFenceNotAttributable,
		v1beta1.PlannedFailoverWarningStatusStalled,
		v1beta1.PlannedFailoverWarningSourceReplaced,
		v1beta1.PlannedFailoverWarningTargetSuperReadOnlyNotRestored,
	}
	plannedFailoverReasons = []v1beta1.PlannedFailoverReason{
		v1beta1.PlannedFailoverReasonInvalidAnnotation,
		v1beta1.PlannedFailoverReasonUnknownSite,
		v1beta1.PlannedFailoverReasonTargetNotPromotable,
		v1beta1.PlannedFailoverReasonAlreadyActive,
		v1beta1.PlannedFailoverReasonTargetUnhealthy,
		v1beta1.PlannedFailoverReasonDivergentTarget,
		v1beta1.PlannedFailoverReasonKeyringRotation,
		v1beta1.PlannedFailoverReasonCooldownActive,
		v1beta1.PlannedFailoverReasonConcurrentOperation,
		v1beta1.PlannedFailoverReasonInvalidFailoverState,
		v1beta1.PlannedFailoverReasonCanceled,
		v1beta1.PlannedFailoverReasonAdmissionTimeout,
		v1beta1.PlannedFailoverReasonAuthorityChanged,
		v1beta1.PlannedFailoverReasonLegacyRunRefused,
		v1beta1.PlannedFailoverReasonFenceFailed,
		v1beta1.PlannedFailoverReasonSourceLost,
		v1beta1.PlannedFailoverReasonSourceUnfenced,
		v1beta1.PlannedFailoverReasonTargetLost,
		v1beta1.PlannedFailoverReasonForeignWritable,
		v1beta1.PlannedFailoverReasonPeerUnreadable,
		v1beta1.PlannedFailoverReasonLagTimeout,
		v1beta1.PlannedFailoverReasonInvalidGTID,
		v1beta1.PlannedFailoverReasonDragonflySyncTimeout,
		v1beta1.PlannedFailoverReasonDragonflyPromotionFailed,
		v1beta1.PlannedFailoverReasonTargetChanged,
		v1beta1.PlannedFailoverReasonPromotionAborted,
		v1beta1.PlannedFailoverReasonPromotionUnconfirmed,
		v1beta1.PlannedFailoverReasonManagerUnavailable,
		v1beta1.PlannedFailoverReasonStatusStalled,
		v1beta1.PlannedFailoverReasonManualRecoveryPending,
		v1beta1.PlannedFailoverReasonExecuteFailed,
		v1beta1.PlannedFailoverReasonInternalError,
	}
)

// PlannedHold is the uncached evidence of an automation hold.
// ManagerWiring.HoldFrom carries it; nil means no hold.
type PlannedHold struct {
	RunID      string
	Reason     v1beta1.PlannedFailoverReason
	Sites      []string // status.plannedFailoverHold.ambiguousSites (nil from a marker or a bare condition)
	FromStatus bool     // status.plannedFailoverHold names RunID (or a True AutomaticFailoverHeld condition stands without it)
	FromMarker bool     // a terminal marker with outcome ManualRecoveryRequired names RunID
}

// plannedHoldConditionMessage is the human-readable message of a True
// AutomaticFailoverHeld condition, a summary of status.plannedFailoverHold.
// Nothing reads it back: the hold's fields are the record.
func plannedHoldConditionMessage(h *v1beta1.PlannedFailoverHold) string {
	named := "none recorded"
	if len(h.AmbiguousSites) > 0 {
		named = strings.Join(h.AmbiguousSites, ", ")
	}
	return fmt.Sprintf("planned failover run %s ended ManualRecoveryRequired (%s); writable or ambiguous sites: %s. "+
		"Automatic failover is held: resolve the split brain by hand, then annotate %s=%s",
		h.RunID, h.Reason, named, v1beta1.AcknowledgePlannedFailoverHoldAnnotation, h.RunID)
}

// setPlannedHold records the automation hold h in status and sets the True
// AutomaticFailoverHeld condition that summarises it, stamped with
// generation (the generation of the object the terminal write is built on).
// Runner status writes preserve both: they are reconciler-owned.
func setPlannedHold(st *v1beta1.MysqlFailoverGroupStatus, h v1beta1.PlannedFailoverHold, generation int64) {
	st.PlannedFailoverHold = h.DeepCopy()
	apimeta.SetStatusCondition(&st.Conditions, metav1.Condition{
		Type:               v1beta1.ConditionAutomaticFailoverHeld,
		Status:             metav1.ConditionTrue,
		Reason:             v1beta1.ReasonPlannedFailoverManualRecoveryRequired,
		Message:            plannedHoldConditionMessage(&h),
		ObservedGeneration: generation,
		LastTransitionTime: h.HoldTime,
	})
}

// ClearPlannedHold removes the hold of runID from status and sets the
// AutomaticFailoverHeld condition False/PlannedFailoverHoldAcknowledged.
// false: status carries no hold of runID, and nothing changed.
func ClearPlannedHold(st *v1beta1.MysqlFailoverGroupStatus, runID string, generation int64, now time.Time) bool {
	if st.PlannedFailoverHold == nil || st.PlannedFailoverHold.RunID != runID {
		return false
	}
	st.PlannedFailoverHold = nil
	apimeta.SetStatusCondition(&st.Conditions, metav1.Condition{
		Type:               v1beta1.ConditionAutomaticFailoverHeld,
		Status:             metav1.ConditionFalse,
		Reason:             v1beta1.ReasonPlannedFailoverHoldAcknowledged,
		Message:            fmt.Sprintf("the automation hold of planned failover run %s was acknowledged; automatic failover resumes", runID),
		ObservedGeneration: generation,
		LastTransitionTime: metav1.NewTime(now),
	})
	return true
}

// statusHoldNames reports whether status records the hold of runID.
func statusHoldNames(st *v1beta1.MysqlFailoverGroupStatus, runID string) bool {
	return st.PlannedFailoverHold != nil && st.PlannedFailoverHold.RunID == runID
}

// deadlineStartGrammar is the A-78 grammar of a durable deadline start:
// the run id, then since=<instant> in the ISO 8601 basic UTC form (an
// instant inside an annotation value has no colons), and, on the
// planned-failover-confirmed annotation, sequence=<n>: the number the
// run's failover record was given.
var deadlineStartGrammar = actionvalue.Grammar{Keys: []string{"since", "sequence"}, Required: []string{"since"}}

// FormatDeadlineStart renders a durable deadline start:
// "<runID>:since=<YYYYMMDDThhmmssZ>", at second precision.
func FormatDeadlineStart(runID string, start time.Time) string {
	return FormatDeadlineStartWithSequence(runID, start, 0)
}

// FormatDeadlineStartWithSequence is FormatDeadlineStart with
// ":sequence=<n>" appended when sequence is a valid failover sequence.
func FormatDeadlineStartWithSequence(runID string, start time.Time, sequence int64) string {
	pairs := []actionvalue.Pair{{Key: "since", Value: actionvalue.FormatInstant(start)}}
	if validFailoverSequence(sequence) {
		pairs = append(pairs, actionvalue.Pair{Key: "sequence", Value: strconv.FormatInt(sequence, 10)})
	}
	return actionvalue.Format(runID, pairs...)
}

// deadlineStartSequence is the sequence a deadline start recorded for
// runID, or 0 (absent, malformed, another run, or not a valid number).
func deadlineStartSequence(v, runID string) int64 {
	parsed, err := actionvalue.Parse(v, deadlineStartGrammar)
	if err != nil || parsed.Subject() != runID {
		return 0
	}
	raw, ok := parsed.Get("sequence")
	if !ok {
		return 0
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || !validFailoverSequence(n) {
		return 0
	}
	return n
}

// ParseDeadlineStart reads a FormatDeadlineStart value; false when it is
// absent or malformed.
func ParseDeadlineStart(v string) (runID string, start time.Time, ok bool) {
	parsed, err := actionvalue.Parse(v, deadlineStartGrammar)
	if err != nil {
		return "", time.Time{}, false
	}
	since, _ := parsed.Get("since")
	t, err := actionvalue.ParseInstant(since)
	if err != nil {
		return "", time.Time{}, false
	}
	return parsed.Subject(), t.UTC(), true
}

// statusFenceLayout is the ISO 8601 basic UTC form with nanoseconds, so
// that every bump changes the value.
const statusFenceLayout = "20060102T150405.000000000Z"

// FormatStatusFenceValue renders a planned-failover-status-fence bump.
func FormatStatusFenceValue(now time.Time) string {
	return now.UTC().Format(statusFenceLayout)
}

// ---------- predicates; defined here, wired by the engine and the claim ----------

// plannedFailoverRun returns the planned-failover block and whether the
// terminal marker names its run. A marked run is terminal whatever its
// phase says.
func plannedFailoverRun(fg *v1beta1.MysqlFailoverGroup) (pf *v1beta1.PlannedFailoverStatus, marked bool) {
	if fg == nil || fg.Status.PlannedFailover == nil {
		return nil, false
	}
	pf = fg.Status.PlannedFailover
	if pf.RunID == "" {
		return pf, false
	}
	m, ok := ParseTerminalMarker(fg.GetAnnotations()[v1beta1.PlannedFailoverTerminalAnnotation])
	return pf, ok && m.RunID == pf.RunID
}

// plannedFailoverPending: the run is Admitting or Deferred and not marked.
// It owns nothing in status. The slot may hold a provisional grant between
// the grant and a committed Fencing write; consumers that must exclude it
// also ask Runner.PlannedClaimHeld.
func plannedFailoverPending(fg *v1beta1.MysqlFailoverGroup) bool {
	pf, marked := plannedFailoverRun(fg)
	if pf == nil || marked {
		return false
	}
	switch pf.Phase {
	case v1beta1.PlannedFailoverPhaseAdmitting, v1beta1.PlannedFailoverPhaseDeferred:
		return true
	}
	return false
}

// plannedFailoverOwnsSites: the run holds the claim durably (Fencing
// through Promoting, or RollingBack) and is not marked.
func plannedFailoverOwnsSites(fg *v1beta1.MysqlFailoverGroup) bool {
	pf, marked := plannedFailoverRun(fg)
	if pf == nil || marked {
		return false
	}
	switch pf.Phase {
	case v1beta1.PlannedFailoverPhaseFencing,
		v1beta1.PlannedFailoverPhaseDraining,
		v1beta1.PlannedFailoverPhaseWaitingForLag,
		v1beta1.PlannedFailoverPhaseWaitingForDragonflySync,
		v1beta1.PlannedFailoverPhasePromotingDragonfly,
		v1beta1.PlannedFailoverPhasePromoting,
		v1beta1.PlannedFailoverPhaseRollingBack:
		return true
	}
	return false
}

// PlannedRunNeedsClaim reports whether fg's run must hold the claim, which
// hydration (manager registration, EnsureClaim) re-establishes from the
// durable block: it owns the sites (plannedFailoverOwnsSites) and is not a
// Promoting block whose own failover record is already durable. Such a run
// released its claim once the promotion was recorded and published (the
// DST-4 ruling) and has only its Publishing write left: hydrating it back
// would defer automation again, and a re-proof after a later emergency
// failover would hold the group (O-m1). The engine drives it to Publishing
// without a claim.
func PlannedRunNeedsClaim(fg *v1beta1.MysqlFailoverGroup, now time.Time) bool {
	if !plannedFailoverOwnsSites(fg) {
		return false
	}
	return !plannedPromotionRecorded(fg, fg.Status.PlannedFailover, now)
}

// plannedPromotionRecorded reports whether pf is a Promoting block whose
// own failover record (recognised by content) is the durable record of fg.
func plannedPromotionRecorded(fg *v1beta1.MysqlFailoverGroup, pf *v1beta1.PlannedFailoverStatus, now time.Time) bool {
	return pf != nil && pf.Phase == v1beta1.PlannedFailoverPhasePromoting && plannedOwnRecordDurable(fg, pf, now)
}

// plannedFailoverActive: the run is not terminal (pending, owning sites, or
// Publishing) and not marked. Use it only for informational and
// conservative refusals.
func plannedFailoverActive(fg *v1beta1.MysqlFailoverGroup) bool {
	if plannedFailoverPending(fg) || plannedFailoverOwnsSites(fg) {
		return true
	}
	pf, marked := plannedFailoverRun(fg)
	return pf != nil && !marked && pf.Phase == v1beta1.PlannedFailoverPhasePublishing
}

// plannedFailoverFencedSite returns the run's source while the run owns
// sites; otherwise "".
func plannedFailoverFencedSite(fg *v1beta1.MysqlFailoverGroup) string {
	if !plannedFailoverOwnsSites(fg) {
		return ""
	}
	return fg.Status.PlannedFailover.SourceSite
}

// plannedFailoverRoutingFencedSite returns the run's source site whenever
// routing labels (mysql-<group>-primary and workload-role) must keep that
// source excluded from active traffic: while the run owns the sites, while
// Publishing waits for status.activeSite to catch up to the promoted target,
// or after a stalled run ended via a terminal marker whose outcome left the
// source fenced while status still reads stale.
func plannedFailoverRoutingFencedSite(fg *v1beta1.MysqlFailoverGroup) string {
	if fenced := plannedFailoverFencedSite(fg); fenced != "" {
		return fenced
	}
	pf, marked := plannedFailoverRun(fg)
	if pf == nil || pf.SourceSite == "" {
		return ""
	}
	if !marked {
		if pf.Phase == v1beta1.PlannedFailoverPhasePublishing {
			return pf.SourceSite
		}
		return ""
	}
	m, ok := ParseTerminalMarker(fg.GetAnnotations()[v1beta1.PlannedFailoverTerminalAnnotation])
	if !ok || m.RunID != pf.RunID {
		return ""
	}
	switch m.Outcome {
	case v1beta1.PlannedFailoverOutcomeSourceLeftFenced:
		return pf.SourceSite
	case v1beta1.PlannedFailoverOutcomeManualRecoveryRequired:
		if pf.Fence != nil && pf.Fence.State == v1beta1.PlannedFailoverFenceApplied {
			return pf.SourceSite
		}
	}
	return ""
}

// PlannedHoldFrom returns the durable evidence of an automation hold, or nil.
// Either record holds on its own: status.plannedFailoverHold, or a terminal
// marker with outcome ManualRecoveryRequired. A True AutomaticFailoverHeld
// condition without status.plannedFailoverHold (an inconsistent or
// hand-edited status) still holds, fail closed, with RunID "": no
// acknowledgement can match it, so an administrator removes it by hand.
// When both records name different runs the status hold's run is reported;
// the marker rebuilds its own hold once the status hold is gone.
func PlannedHoldFrom(fg *v1beta1.MysqlFailoverGroup) *PlannedHold {
	if fg == nil {
		return nil
	}
	var hold *PlannedHold
	if h := fg.Status.PlannedFailoverHold; h != nil {
		hold = &PlannedHold{RunID: h.RunID, Reason: h.Reason, Sites: h.AmbiguousSites, FromStatus: true}
	} else if c := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionAutomaticFailoverHeld); c != nil && c.Status == metav1.ConditionTrue {
		hold = &PlannedHold{FromStatus: true}
	}
	m, ok := parseHoldMarker(fg.GetAnnotations()[v1beta1.PlannedFailoverTerminalAnnotation])
	if !ok {
		return hold
	}
	switch {
	case hold == nil:
		return &PlannedHold{RunID: m.RunID, Reason: m.Reason, FromMarker: true}
	case hold.RunID == m.RunID:
		hold.FromMarker = true
		if hold.Reason == "" {
			hold.Reason = m.Reason
		}
	}
	return hold
}

// ---------- sentinels ----------

var (
	errManagerAbsent   = errors.New("planned failover: no topology manager registered")
	errClaimLost       = errors.New("planned failover: the claim is not held by this run")
	errLeaderLost      = errors.New("planned failover: leadership lost")
	errReproveRequired = errors.New("planned failover: hydrated claim must re-prove first")
	errGateBusy        = errors.New("planned failover: follower mutation in flight") // internal: maps to Wait{RecoveryInFlight}
)

// ---------- store ----------

// WriteOutcome classifies a conditioned write. err is nil iff the outcome is
// WriteCommitted; otherwise it carries the cause for logs.
type WriteOutcome int

const (
	WriteCommitted    WriteOutcome = iota // 2xx, or settled Committed: the announced side effect may run
	WriteConflict                         // 409: nothing committed; reload and recompute (≤3 per pass), then requeue 1s
	WriteNotCommitted                     // 403/422, or settled NotCommitted: proven not committed
	WriteGone                             // 404: the CR is gone; the run ends
	WriteUnknown                          // Ambiguous and unsettled: no side effect, keep the claim, requeue 2s
)

func (o WriteOutcome) String() string {
	switch o {
	case WriteCommitted:
		return "Committed"
	case WriteConflict:
		return "Conflict"
	case WriteNotCommitted:
		return "NotCommitted"
	case WriteGone:
		return "Gone"
	case WriteUnknown:
		return "Unknown"
	}
	return fmt.Sprintf("WriteOutcome(%d)", int(o))
}

// DeadlineKind names a durable deadline start.
type DeadlineKind string

const (
	DeadlineStatusStall   DeadlineKind = "stall"          // planned-failover-stall-since
	DeadlineManagerAbsent DeadlineKind = "manager-absent" // planned-failover-manager-absent-since
	// DeadlinePromotionConfirmed is no deadline: the run's confirmation
	// time, kept in the same (runID, time) form.
	DeadlinePromotionConfirmed DeadlineKind = "promotion-confirmed" // planned-failover-confirmed
)

// Annotation is the annotation that holds the deadline start; "" for an
// unknown kind.
func (k DeadlineKind) Annotation() string {
	switch k {
	case DeadlineStatusStall:
		return v1beta1.PlannedFailoverStallSinceAnnotation
	case DeadlineManagerAbsent:
		return v1beta1.PlannedFailoverManagerAbsentSinceAnnotation
	case DeadlinePromotionConfirmed:
		return v1beta1.PlannedFailoverConfirmedAnnotation
	}
	return ""
}

// PlannedFailoverStore is the run's only path to the API server. Reads are
// uncached (APIReader); writes are conditioned on base.ResourceVersion.
// Implementations: apiPlannedFailoverStore, simPlannedStore and the
// component in-memory store.
type PlannedFailoverStore interface {
	// Load returns a deep copy of the uncached object; (nil, nil) on
	// NotFound. Any other error: requeue, nothing decided.
	Load(ctx context.Context, nn types.NamespacedName) (*v1beta1.MysqlFailoverGroup, error)
	// Write issues Status().Update of base with status.plannedFailover = next
	// and mutate applied (terminal writes: the failover record and the hold
	// condition; nil otherwise). An Ambiguous response is settled inside
	// Write, so the caller never sees "Ambiguous".
	Write(ctx context.Context, base *v1beta1.MysqlFailoverGroup, next v1beta1.PlannedFailoverStatus,
		mutate func(*v1beta1.MysqlFailoverGroupStatus)) (WriteOutcome, error)
	// Settle decides an ambiguous write of (runID, revision) made against
	// baseRV: detached from ctx's deadline, 10s per attempt, at most 3
	// attempts. Exported on the interface for tests.
	Settle(ctx context.Context, nn types.NamespacedName, baseRV, runID string, revision int64) (WriteOutcome, error)

	// Metadata writes: MergeFromWithOptimisticLock on base, never /status.
	// WriteConflict means reload and retry. WriteTerminalMarker also removes
	// the request annotation base carries, in the same patch.
	WriteTerminalMarker(ctx context.Context, base *v1beta1.MysqlFailoverGroup, m TerminalMarker) (WriteOutcome, error)
	ClearTerminalMarker(ctx context.Context, base *v1beta1.MysqlFailoverGroup, runID string) (WriteOutcome, error) // only if it names runID
	// ConsumeRequest removes the request annotation; only after Admitting committed.
	ConsumeRequest(ctx context.Context, base *v1beta1.MysqlFailoverGroup) (WriteOutcome, error)
	// MarkDeadlineStart records now for (kind, runID) unless a value for the
	// same runID exists, and returns the durable start (never moved forward).
	// sequence (DeadlinePromotionConfirmed only; 0 elsewhere) is the number
	// the run's failover record was given, recorded beside the start.
	MarkDeadlineStart(ctx context.Context, base *v1beta1.MysqlFailoverGroup, kind DeadlineKind, runID string,
		now time.Time, sequence int64) (time.Time, WriteOutcome, error)
	ClearDeadlineStart(ctx context.Context, base *v1beta1.MysqlFailoverGroup, kind DeadlineKind, runID string) (WriteOutcome, error)
	// ClearHold commits, in one conditioned status write, the terminal record
	// final (when base does not carry it yet; nil otherwise), the removal of
	// status.plannedFailoverHold naming runID, and the AutomaticFailoverHeld
	// condition set False/PlannedFailoverHoldAcknowledged (it is never
	// removed; see ClearPlannedHold).
	ClearHold(ctx context.Context, base *v1beta1.MysqlFailoverGroup, runID string,
		final *v1beta1.PlannedFailoverStatus) (WriteOutcome, error)
	DeleteHoldAck(ctx context.Context, base *v1beta1.MysqlFailoverGroup, runID string) (WriteOutcome, error)
}

// ---------- topology facade ----------

// PlannedClaimRequest asks the topology manager for the planned-failover
// claim.
type PlannedClaimRequest struct {
	RunID           string
	Target          string
	DurableBaseline FailoverRecordRef // durableFailoverRecord of this pass's uncached read
}

// ClaimDecisionKind is the kind of a PlannedClaimDecision.
type ClaimDecisionKind int

const (
	ClaimGranted ClaimDecisionKind = iota
	ClaimWait
	ClaimReject
)

// PlannedClaimDecision is the topology manager's answer to a claim request.
type PlannedClaimDecision struct {
	Kind             ClaimDecisionKind
	Source           string                            // Granted
	SourceServerUUID string                            // Granted: the grant probe's pooled ReadGTIDSnapshot
	Baseline         FailoverRecordRef                 // Granted: persisted as claimBaseline
	WaitReason       v1beta1.PlannedFailoverWaitReason // Wait
	RejectReason     v1beta1.PlannedFailoverReason     // Reject
	Message          string
}

// ClaimReleaseReason records why a claim was released.
type ClaimReleaseReason string

const (
	ReleaseNotCommitted     ClaimReleaseReason = "notCommitted"
	ReleaseAdmissionTimeout ClaimReleaseReason = "admissionTimeout"
	ReleasePublishing       ClaimReleaseReason = "publishing"
	ReleaseTerminal         ClaimReleaseReason = "terminal"
	ReleaseToHold           ClaimReleaseReason = "toHold"
	ReleaseAck              ClaimReleaseReason = "ack"
	ReleaseZombie           ClaimReleaseReason = "zombie"
	ReleaseManagerAbsent    ClaimReleaseReason = "managerAbsent"
	ReleaseStatusStalled    ClaimReleaseReason = "statusStalled"
	// ReleaseOrphanHold releases a Hold-mode claim that no durable hold
	// record (status.plannedFailoverHold, a True AutomaticFailoverHeld
	// condition, a ManualRecoveryRequired terminal marker) backs any
	// more: a hold hydrated from a read that an acknowledgement then
	// cleared, one inherited by a recreated group, or a condition-only
	// hold whose condition was removed by hand.
	ReleaseOrphanHold ClaimReleaseReason = "orphanHold"
)

// FenceAttribution says how a super_read_only=ON on the source was
// attributed to the run.
type FenceAttribution int

const (
	FenceUnattributed    FenceAttribution = iota
	FenceByMemo                           // same process: fenceMemo[runId] names this server
	FenceByIntentAndUUID                  // cross process: durable intent + matching server_uuid
)

// FenceResultKind is the kind of a FenceProof.
type FenceResultKind int

const (
	FenceApplied           FenceResultKind = iota // the proof below holds
	FenceNotSent                                  // authority moved before the SET: see Reason
	FenceForeignWritable                          // the post-fence proof saw a writable peer
	FenceNotAttributable                          // re-run: super_read_only=ON is not the run's
	FenceRetry                                    // SET or proof failed with the source reachable; retry until fenceDeadline
	FenceSourceUnreachable                        // counts toward the source-loss window
)

// FenceProof is the result of a fence attempt or of re-proving a fence.
type FenceProof struct {
	Kind             FenceResultKind
	Reason           v1beta1.PlannedFailoverReason
	SourceWritable   bool // FenceNotSent: RolledBack vs SourceLeftFenced
	SourceServerUUID string
	GtidSet          string // F, when Applied
	Attribution      FenceAttribution
	UnreadablePeers  []string // recorded as UnreachablePeers; enforced at the gate
	// Sent reports that the facade's memo records a SET super_read_only=ON
	// sent for the run (it may have applied, whatever Kind says). The
	// engine treats it as its own fence.sent: the fence is attributable to
	// the run, and the next attempt re-proves it rather than re-sending.
	Sent bool
	// SentAt is when the memo's SET was sent (zero when the facade does not
	// know): the start of the write pause the engine reports.
	SentAt time.Time
}

// LagProbe is one observation of the target catching up with the fenced set.
// It is GTID containment only: the applier's state and the target's
// identity are proven later, on the pinned promotion session (§7.1), whose
// STOP REPLICA and GTID proofs re-check F before anything is written.
type LagProbe struct {
	SourceReachable bool
	TargetReachable bool // the target's GTID set was read and parsed
	CaughtUp        bool // target GTID_EXECUTED ⊇ F
	Divergent       bool // target holds GTIDs outside F (DivergentTarget)
}

// PromotionStage is the target's promotion stage classified from its live
// state on a pinned session.
type PromotionStage string

const (
	PromotionStageNotStarted     PromotionStage = "NotStarted"
	PromotionStageReplicaStopped PromotionStage = "ReplicaStopped"
	PromotionStageReplicaReset   PromotionStage = "ReplicaReset"
	PromotionStageWasWritable    PromotionStage = "WasWritable"
	PromotionStageWritable       PromotionStage = "Writable"
	PromotionStageTargetReplaced PromotionStage = "TargetReplaced"
	PromotionStageInconsistent   PromotionStage = "Inconsistent"
)

// PromoteOutcomeKind is the kind of a PromoteOutcome.
type PromoteOutcomeKind int

const (
	PromoteConfirmed    PromoteOutcomeKind = iota // the confirmed tail runs next
	PromoteAborted                                // nothing written by this attempt: RollingBack{Reason} unless Terminal is set
	PromoteUnconfirmed                            // stay Promoting; PromotedUnconfirmed past the window or deadline
	PromoteInconsistent                           // ManualRecoveryRequired{Reason} plus a hold
)

// PromoteOutcome is the result of one promotion attempt.
type PromoteOutcome struct {
	Kind             PromoteOutcomeKind
	Stage            PromotionStage
	Reason           v1beta1.PlannedFailoverReason
	Terminal         v1beta1.PlannedFailoverOutcome // non-empty: a direct terminal outcome
	Warnings         []v1beta1.PlannedFailoverWarning
	TargetServerUUID string
	TargetReachable  bool // feeds the target-loss window
	MayHaveWritten   bool // the memo, or the stage, says SRO=OFF may have been sent
	// ClearsUnknown marks an Aborted{ForeignWritable} verdict over a target
	// found writable with its replication channel, decided by a process
	// that has no promotion memo for the run. The outcome is the same in
	// both readings (someone else made the target writable; or an earlier
	// process of the run cleared its flags and someone then configured the
	// channel), but only in the first is it true that the run wrote nothing
	// to the target, so the record must not claim it.
	ClearsUnknown bool
	// RollbackIfUnrecorded marks an Inconsistent verdict for a target
	// found replaced after a clear may have been sent (read-only, nothing
	// outside F, and another @@server_uuid than the intent's or part of F
	// missing; with or without this
	// process's memo) where the source still holds all of F under the run's
	// attributable fence and no site is writable (the DST-3 ruling). The
	// engine rolls back instead of holding when the run's own failover
	// record is not durable either: the run never reached
	// RecordPlannedPromotion, so DNS never pointed at the target, and
	// anything only the replaced pod could hold was written after the fence
	// (the async-DR RPO).
	RollbackIfUnrecorded bool
	// Sites are the sites the refusal classified (a writable or unreadable
	// peer, the target, the source): the hold of a ManualRecoveryRequired
	// end lists them as ambiguous beside the run's own source and target.
	Sites []string
}

// ReproveResult: OK, or exactly one of RollBack, Hold, HandOff.
type ReproveResult struct {
	OK       bool
	RollBack *v1beta1.PlannedFailoverReason // go to RollingBack with this reason
	Hold     *v1beta1.PlannedFailoverReason // ManualRecoveryRequired{reason} plus a hold
	HandOff  *PromoteOutcome                // apply the pre-write gate / confirm mapping
	// SourceUnreachable: the source did not answer the re-proof's identity
	// read before Promoting. Nothing is decided; the engine counts it
	// toward the source-loss window and re-proves on its next pass.
	SourceUnreachable bool
}

// RollbackResult is the result of one rollback attempt.
type RollbackResult struct {
	Outcome  v1beta1.PlannedFailoverOutcome // "": not finished; retry until rollbackDeadline
	Reason   v1beta1.PlannedFailoverReason
	Warnings []v1beta1.PlannedFailoverWarning
	// LostGtid is set only for ManualRecoveryRequired{SourceUnfenced}: the
	// transactions the writable source provably lacks (plannedSourceLost).
	LostGtid string
	// SourceUnreachable is set on an unfinished pass (Outcome "") that
	// could not read the source at all: the pass knows neither whether the
	// source is fenced nor whether it is writable. The engine ends the run
	// SourceLeftFenced{SourceLost} when the rollback deadline passes on
	// such a pass.
	SourceUnreachable bool
	// Unfenced is set on a RolledBack result whose pass lifted the run's
	// (attributed) fence from the source and read it back writable: proof
	// that the fence was on the source, also when its Applied state was
	// never recorded.
	Unfenced bool
}

// PlannedFailoverTopology is the engine's only path to topology managers and
// MySQL. Implemented by runnerPlannedTopology over a ManagerRegistry.
//
// Error contract for every method that takes a PlannedRunRef: errLeaderLost,
// errClaimLost, errReproveRequired and errManagerAbsent mean nothing was
// sent; any other error is a MySQL or transport failure that the engine
// counts toward the phase's loss window or deadline. Probe-only methods need
// no claim. ctx carries the pass bound.
type PlannedFailoverTopology interface {
	ClaimPlannedFailover(ctx context.Context, nn types.NamespacedName, req PlannedClaimRequest) (PlannedClaimDecision, error)
	EnsureClaim(ctx context.Context, ref PlannedRunRef, fg *v1beta1.MysqlFailoverGroup) (PlannedClaimDecision, error)
	ReleasePlannedFailoverClaim(nn types.NamespacedName, runID string, why ClaimReleaseReason) bool
	// ConvertToHold is why=toHold; sites, when known, are the hold's
	// ambiguous sites (for the log only).
	ConvertToHold(nn types.NamespacedName, runID string, sites ...string) bool
	PlannedClaimHeld(nn types.NamespacedName) bool
	// HeldRunClaim returns the run whose Run-mode claim the slot holds
	// (ok=false: empty, or a hold). The engine's zombie clear (§3.4) uses
	// it to release a claim hydrated for a run this process never saw live.
	HeldRunClaim(nn types.NamespacedName) (runID string, ok bool)
	// HeldHoldClaim returns the run whose Hold-mode claim the slot holds
	// (ok=false: empty, or a Run claim). The engine releases such a hold
	// as an orphan when its uncached read finds no durable hold record
	// left and no acknowledgement pending.
	HeldHoldClaim(nn types.NamespacedName) (runID string, ok bool)
	// ManagerAuthority is the current manager's view of authority, which
	// the terminal Succeeded write merges into status beside the failover
	// record (§5.3); ok=false when no manager is registered.
	ManagerAuthority(nn types.NamespacedName) (PlannedAuthority, bool)

	// CheckRunClaim is §3.3's check for a side effect the facade does not
	// send itself (the Dragonfly takeover): the leader context is alive, a
	// manager is registered, and the slot holds ref's Run claim, re-proven
	// (errReproveRequired for a hydrated claim). It sends nothing.
	CheckRunClaim(ref PlannedRunRef) error

	Reprove(ctx context.Context, ref PlannedRunRef, fg *v1beta1.MysqlFailoverGroup) (ReproveResult, error)
	Fence(ctx context.Context, ref PlannedRunRef, sourceServerUUID string) (FenceProof, error)
	ProveFence(ctx context.Context, ref PlannedRunRef, fence v1beta1.PlannedFailoverFenceRecord) (FenceProof, error)
	KillAppConnections(ctx context.Context, ref PlannedRunRef) (remaining int32, err error)
	ProbeLag(ctx context.Context, ref PlannedRunRef, fenced string) (LagProbe, error)
	ReadTargetServerUUID(ctx context.Context, ref PlannedRunRef) (string, error) // pinned; for the Promoting intent
	Promote(ctx context.Context, ref PlannedRunRef, pf *v1beta1.PlannedFailoverStatus) (PromoteOutcome, error)
	// RecordPlannedPromotion returns the number the run's failover record
	// was given (0: none, the record was ignored as older than the
	// manager's).
	RecordPlannedPromotion(ctx context.Context, ref PlannedRunRef, confirmedAt time.Time, watermark string) (int64, error)
	ApplyDNS(ctx context.Context, ref PlannedRunRef) (v1beta1.PlannedFailoverDNSState, error)
	NameUnconfirmedTarget(ref PlannedRunRef) error // errManagerAbsent: no name recorded
	// NameFencedSource binds the name to sourceServerUUID, the server the
	// run's fence intent names. errManagerAbsent: restoreFailoverState names
	// it later.
	NameFencedSource(ref PlannedRunRef, sourceServerUUID, fenceGtid string) error
	Rollback(ctx context.Context, ref PlannedRunRef, pf *v1beta1.PlannedFailoverStatus) (RollbackResult, error)
	ActiveSite(nn types.NamespacedName) (site string, ok bool)
}

// PlannedAuthority is the slice of a topology manager's snapshot that the
// planned failover's terminal Succeeded write takes: the fields
// MergeTopologySnapshotStatus derives status.activeSite and
// status.topologyGeneration from.
type PlannedAuthority struct {
	ActiveSite           string
	DeploymentActiveSite string
	TopologyGeneration   int64
	// Failover is the manager's in-memory failover record. The terminal
	// write takes the sequence of the run's record from it when it is the
	// same event.
	Failover FailoverRecord
}

// ManagerRegistry is what the facade needs from the runner. Implemented by
// TopologyManagerRunner and simRegistry.
type ManagerRegistry interface {
	// Snapshot returns the group's claim slot (created on first use) and
	// its current and retiring managers; the caller inspects them with no
	// registry lock held.
	Snapshot(nn types.NamespacedName) RegistrySnapshot
	// Slot is created on first use and never nil.
	Slot(nn types.NamespacedName) *PlannedClaimSlot
	// LeaderContext is cancelled when leadership is lost.
	LeaderContext() context.Context
}

// RegistrySnapshot is the registry state for one group.
type RegistrySnapshot struct {
	Current  *TopologyManager   // nil: no registered manager
	Retiring []*TopologyManager // copy
	Slot     *PlannedClaimSlot
}

// PlannedFailoverSink receives events and metrics. Production: the
// reconciler's Recorder and internal/metrics; tests: a recorder fake.
type PlannedFailoverSink interface {
	Event(fg *v1beta1.MysqlFailoverGroup, eventType, reason, message string)
	// RunTerminal records bloodraven_planned_failovers_total{target_site,
	// result=labels.PlannedFailoverResult(pf.Result.Outcome)},
	// bloodraven_planned_failover_outcomes_total{outcome, reason} and the
	// duration histogram.
	RunTerminal(nn types.NamespacedName, pf *v1beta1.PlannedFailoverStatus)
	LagWaitObserved(nn types.NamespacedName, target string, d time.Duration)
	Deferred(nn types.NamespacedName, reason v1beta1.PlannedFailoverDeferReason)
	// AdmissionGranted reports the time from a run's acceptance to the
	// grant of its claim, once per run, after its Fencing write committed.
	AdmissionGranted(nn types.NamespacedName, target string, wait time.Duration)
	// WritePauseObserved reports how long the run kept writes paused, once
	// per run, for a terminal outcome that resumed them (Succeeded or
	// RolledBack).
	WritePauseObserved(nn types.NamespacedName, target string, outcome v1beta1.PlannedFailoverOutcome, d time.Duration)
	// WatermarkMismatch reports, once per run, a durable failover record
	// that names the run's promotion with a watermark other than its
	// fenced set.
	WatermarkMismatch(nn types.NamespacedName)
}

// SimHooks is nil-Yield in production.
type SimHooks struct {
	Yield func(point string)
}

// ---------- engine ----------
//
// PlannedFailoverEngine, NewPlannedFailoverEngine and Step live in
// planned_failover_engine.go; their signatures are part of this contract.

// ---------- manager wiring ----------

// ManagerWiring is everything a manager must see before Run.
type ManagerWiring struct {
	Slot                   *PlannedClaimSlot
	HydrateFrom            *v1beta1.PlannedFailoverStatus // uncached, non-marked owns-sites run; nil = nothing to hydrate
	HoldFrom               *PlannedHold                   // nil = no hold
	PendingRotations       []string
	RetiringUpdateInFlight bool
	// RetiringCloneHoldSweep: a retiring manager's clone-hold sweep is
	// still running (TopologyManager.predecessorCloneHoldSweep).
	RetiringCloneHoldSweep bool
	RetiringBusy           func() bool // nil when no retiring manager
	// Predecessors are the group's retiring managers. Their in-memory
	// failover records (an ordered-update handoff recorded on a manager
	// that is being replaced, say) are carried into the new manager under
	// the failover record order (mergeFailoverRecord) before its Run
	// (DST-1).
	Predecessors []*TopologyManager
	// RetiredFailover is the newest record a manager of the group held
	// when it retired, for a predecessor that has already left retiring.
	RetiredFailover *RetiredFailoverRecord
}

// WireRegisteredManager applies everything a manager must see before Run:
// pending rotation reservations, the predecessor guards, the planned-failover
// claim slot (hydrated uncached) and any promotion recorded on the claim.
// The runner's registerManager and the simulator's registry both call it.
func WireRegisteredManager(tm *TopologyManager, w ManagerWiring) { fillWireRegisteredManager(tm, w) }
