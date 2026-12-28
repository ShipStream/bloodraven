package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
)

const (

	// FailoverClockSkewGrace bounds how far either durable timestamp may be
	// ahead of the reader's clock. A larger jump is unsafe to install because
	// the cooldown gate treats negative elapsed time as still active.
	FailoverClockSkewGrace = 5 * time.Minute
)

// failoverStateWriteTimeout bounds one out-of-band write. It runs inline on
// the poll goroutine immediately after a promotion, so it must not be able
// to stall the loop indefinitely; a write that misses this budget is retried
// on the next poll by the pending-record path in Poll.
//
// The promotion path waits for an in-flight write before starting its own,
// so its worst case is TWO of these budgets back to back (~20s): one
// draining the write it queued behind, one for its own API call. That only
// happens when two promotions race, and a bounded post-promotion delay is
// preferred over a promotion whose record silently loses the race.
const failoverStateWriteTimeout = 10 * time.Second

// maxPromotionGtidAnnotationBytes bounds the out-of-band watermark the
// annotation carries inline. A GTID set this large means thousands of
// intervals; such a watermark is stored in a ConfigMap of its own and the
// annotations name it (failover_watermark_store.go).
const maxPromotionGtidAnnotationBytes = 64 << 10

// FailoverRecord is the anti-flap state that must survive an operator
// restart: when the last promotion happened, which site it landed on, and
// the promotion watermark (the GTID set the promoted site held when it
// took writes). The watermark rides with the record so a status outage
// after a promotion cannot leave an older watermark in force.
//
// Sequence is the record's number (compareFailoverRecords); 0 is a record
// an operator release from before the number wrote.
type FailoverRecord struct {
	LastFailover          time.Time
	LastFailoverTarget    string
	PromotionGtidExecuted string
	Sequence              int64
}

// IsZero reports whether the record carries no failover history at all.
func (r FailoverRecord) IsZero() bool {
	return r.LastFailover.IsZero() && r.LastFailoverTarget == ""
}

// sameEvent reports whether r and o describe the same promotion: equal
// time (second precision) and target, whatever their watermarks and
// sequences.
func (r FailoverRecord) sameEvent(o FailoverRecord) bool {
	return r.LastFailover.UTC().Truncate(time.Second).Equal(o.LastFailover.UTC().Truncate(time.Second)) &&
		r.LastFailoverTarget == o.LastFailoverTarget
}

// validFailoverSequence reports whether n can number a record: positive
// and at most v1beta1.MaxFailoverSequence.
func validFailoverSequence(n int64) bool {
	return n > 0 && n <= v1beta1.MaxFailoverSequence
}

// compareFailoverRecords orders two failover records: positive when a is
// newer than b, negative when it is older, 0 when neither is (the same
// event, or a tie the caller breaks; see mergeFailoverRecord).
//
// Two numbered records are ordered by their numbers. Every promotion an
// operator records, emergency, ordered-update handoff or planned, takes
// the next number of the group's sequencer in that process, which starts
// above every number either durable copy holds; so the order does not
// depend on the clocks of the processes that stamped the records, and
// among numbered records it is a total order. A record without a number
// (one an operator release from before the number wrote) is ordered by
// lastFailover at second precision, as is a pair with equal numbers, which
// only two processes that each missed the other's record can produce.
// Preferring a numbered record over an unnumbered one outright would be
// wrong after a downgrade, where the older operator's newer promotion
// carries none.
func compareFailoverRecords(a, b FailoverRecord) int {
	if a.Sequence > 0 && b.Sequence > 0 && a.Sequence != b.Sequence {
		if a.Sequence > b.Sequence {
			return 1
		}
		return -1
	}
	return a.LastFailover.UTC().Truncate(time.Second).Compare(b.LastFailover.UTC().Truncate(time.Second))
}

// failoverTie says which record mergeFailoverRecord keeps when neither is
// newer and they name different targets.
type failoverTie int

const (
	// tieKeepsStored keeps the stored record: the retired-manager carry,
	// and restore, where status is the stored record.
	tieKeepsStored failoverTie = iota
	// tieTakesTarget keeps the stored record with the incoming target:
	// the status write, where a planned failover names a target it could
	// not confirm beside the record's time and watermark (OPEN-2).
	tieTakesTarget
	// tieTakesIncoming takes the incoming record: the annotation writer
	// and the planned terminal write.
	tieTakesIncoming
)

// mergeFailoverRecord is the one merge rule of failover records: what is
// kept when incoming is written over stored. The newer by
// compareFailoverRecords wins; a tie is broken by tie. When the two are
// the same event, the kept record takes the higher number of the two and
// the other's watermark when it has none, so no copy loses either. Every
// writer goes through it: the status write, the annotation writer, the
// planned terminal write, the retired-manager carry and its stash, and
// restore.
func mergeFailoverRecord(stored, incoming FailoverRecord, tie failoverTie) FailoverRecord {
	var out FailoverRecord
	switch c := compareFailoverRecords(incoming, stored); {
	case c > 0:
		out = incoming
	case c < 0:
		out = stored
	case tie == tieTakesIncoming:
		out = incoming
	case tie == tieTakesTarget:
		out = stored
		out.LastFailoverTarget = incoming.LastFailoverTarget
	default:
		out = stored
	}
	if stored.sameEvent(incoming) {
		out.Sequence = max(stored.Sequence, incoming.Sequence)
		if out.PromotionGtidExecuted == "" {
			out.PromotionGtidExecuted = stored.PromotionGtidExecuted
		}
		if out.PromotionGtidExecuted == "" {
			out.PromotionGtidExecuted = incoming.PromotionGtidExecuted
		}
	}
	return out
}

// inlineWatermark reports whether the record's watermark fits the
// annotation inline (maxPromotionGtidAnnotationBytes); a larger one is
// stored in the watermark ConfigMap and named by reference.
func (r FailoverRecord) inlineWatermark() bool {
	return len(r.PromotionGtidExecuted) <= maxPromotionGtidAnnotationBytes
}

// failoverStampFutureDated reports whether a stored lastFailover is more
// than FailoverClockSkewGrace ahead of the writer's clock now (zero: no
// clock, never). EffectiveFailoverRecord ignores such a copy on restore, so
// a promotion it no longer blocks must not then be refused by the writers:
// they treat it as absent and write over it (K023).
func failoverStampFutureDated(stored, now time.Time) bool {
	return !now.IsZero() && !stored.IsZero() && stored.After(now.Add(FailoverClockSkewGrace))
}

// FailoverStateRecorder persists a FailoverRecord out of band from the CR
// status subresource. Implemented in production by the annotation store
// below and in the deterministic simulator by a store whose availability is
// modeled independently of simulated status writes — which is the whole
// reason the seam exists.
type FailoverStateRecorder interface {
	RecordFailoverState(ctx context.Context, rec FailoverRecord) error
}

// annotationFailoverStateRecorder writes the record to the failover group's
// annotations.
type annotationFailoverStateRecorder struct {
	client client.Client
	reader client.Reader
	nn     types.NamespacedName
	clock  clock.Clock // the writer's clock for the future-dated check
	// uid is the incarnation of the group the recorder writes for; ""
	// writes to whatever object has the name (the offline tools, which
	// have no manager to belong to). A manager's recorder is bound: its
	// record is one incarnation's history, and a group created again under
	// the same name must never receive it.
	uid types.UID
	// watermarks holds a watermark too large for the annotation.
	watermarks *failoverWatermarkStore
}

// failoverStateConflictRetries bounds the conditioned write's retries on a
// conflict; a write still conflicting is left dirty for the per-poll retry.
const failoverStateConflictRetries = 3

// NewAnnotationFailoverStateRecorder returns the production out-of-band
// anti-flap store: the failover group's own object annotations. reader must
// be uncached (the runner passes its APIReader): the write is conditioned
// on what it reads.
func NewAnnotationFailoverStateRecorder(c client.Client, reader client.Reader, nn types.NamespacedName) FailoverStateRecorder {
	return NewAnnotationFailoverStateRecorderWithClock(c, reader, nn, clock.RealClock{})
}

// NewAnnotationFailoverStateRecorderWithClock is NewAnnotationFailoverStateRecorder
// with the writer's clock injected. The future-dated check (supersedes) must
// use the same clock as the manager that reads the record back through
// EffectiveFailoverRecord: against another clock a stored record stamped by
// the manager looks future-dated and is written over by an older one.
func NewAnnotationFailoverStateRecorderWithClock(c client.Client, reader client.Reader, nn types.NamespacedName,
	clk clock.Clock) FailoverStateRecorder {
	return NewAnnotationFailoverStateRecorderFor(c, reader, nn, "", clk)
}

// NewAnnotationFailoverStateRecorderFor is the recorder of one incarnation
// of the group: the object named nn with UID uid. Every attempt of a write
// reads the group and refuses (errFailoverGroupReplaced) when the object it
// read has another UID, before it stores a watermark or patches anything,
// so the record of a deleted group is never written to a group created
// again under its name. The topology manager's recorder is made with this
// (the runner passes the UID of the object the manager was started for);
// uid "" binds nothing.
func NewAnnotationFailoverStateRecorderFor(c client.Client, reader client.Reader, nn types.NamespacedName, uid types.UID,
	clk clock.Clock) FailoverStateRecorder {
	if reader == nil {
		reader = c
	}
	return &annotationFailoverStateRecorder{client: c, reader: reader, nn: nn, clock: clk, uid: uid,
		watermarks: newFailoverWatermarkStore(c, reader)}
}

// RecordFailoverState writes the record's annotations as a read-compare-
// patch: an uncached read, then a merge patch conditioned on the read's
// resourceVersion (MergeFromWithOptimisticLock). What it writes is rec
// merged over the stored record (mergeFailoverRecord, a tie taking rec), and
// it writes nothing when that is the stored record, so a late write from an
// older process can no longer overwrite a newer record. A corrupt or
// implausibly future-dated stored record is no record (K023). A conflict
// re-reads and retries, at most failoverStateConflictRetries times. Only
// the owned keys change; every other annotation on the object is left
// alone. A record without a number keeps the stored sequence annotation: its
// binding no longer names the record, but its number still counts toward
// the next promotion's (FailoverSequenceFloor).
//
// A watermark too large for the annotation is written to the watermark
// ConfigMap first, and the patch then names it by digest
// (PromotionGtidExecutedRefAnnotation), so a reference always names an
// object that was written. The stored record is compared with the
// watermark its own reference names. The ConfigMap a replaced reference
// named is left alone: nothing here deletes a watermark object, because a
// later write may name it again without writing it (see
// failover_watermark_store.go); the garbage collector removes them with
// the group.
//
// A recorder bound to an incarnation (NewAnnotationFailoverStateRecorderFor)
// checks the UID of every read, the retries after a conflict included: a
// conflict is exactly what a group deleted and created again between the
// read and the patch produces, and the next read would return the new
// object.
//
// A watermark that cannot be stored there, because the ConfigMap cannot
// hold it either (errFailoverWatermarkTooLarge) or because another object
// has its name (errFailoverWatermarkConflict), does not hold the record
// back: its time, target and number are written, with the reference, and
// the error is returned. The reference then names a set no object holds.
// That is deliberate: a restart that does not find the watermark in the
// status copy either must know that one exists and hold promotion
// (promotionWatermarkUnavailable), not take the record to have none and
// judge candidates by an older event's.
//
// The zero record deletes the owned annotations unconditionally (an
// intentional clear, see ClearFailoverState), the last-writer record with
// them.
func (s *annotationFailoverStateRecorder) RecordFailoverState(ctx context.Context, rec FailoverRecord) error {
	_, err := s.record(ctx, rec, nil)
	return err
}

// RecordLastWriter writes rec (the zero record: none) and the last-writer
// record w in one patch (LastWriterRecorder). A w another process's record
// refuses, or whose set was made against an older failover than the stored
// one, is left out (errLastWriterForeign) and rec is written all the same.
func (s *annotationFailoverStateRecorder) RecordLastWriter(ctx context.Context, rec FailoverRecord, w LastWriterWrite) (writerErr, recErr error) {
	if !rec.IsZero() {
		return s.record(ctx, rec, &w)
	}
	var lastErr error
	unknown := false // an earlier try may have landed
	for attempt := 0; attempt < failoverStateConflictRetries; attempt++ {
		var cur v1beta1.MysqlFailoverGroup
		if err := s.reader.Get(ctx, s.nn, &cur); err != nil {
			return err, nil
		}
		if s.uid != "" && cur.UID != s.uid {
			return fmt.Errorf("%w: %s has UID %s, the record is of UID %s", errFailoverGroupReplaced, s.nn, cur.UID, s.uid), nil
		}
		stored, ok := cur.GetAnnotations()[v1beta1.LastWriterAnnotation]
		if w.Request != "" && w.Value != "" && stored == w.Value {
			return nil, nil // an earlier try landed
		}
		if w.Value != "" && !w.accepts(stored, ok) {
			return &foreignLastWriterError{stored: stored}, nil
		}
		if w.Request != "" && cur.GetAnnotations()[v1beta1.ConfirmPodGoneAnnotation] != w.Request {
			if w.Value == "" && unknown {
				return errors.New("the confirm-pod-gone request left the group, perhaps by a write that got no answer"), nil
			}
			return errConfirmPodGoneWithdrawn, nil
		}
		base := cur.DeepCopy()
		ann := maps.Clone(cur.GetAnnotations())
		if ann == nil {
			ann = map[string]string{}
		}
		if w.Value != "" {
			ann[v1beta1.LastWriterAnnotation] = w.Value
		}
		if w.Request != "" {
			delete(ann, v1beta1.ConfirmPodGoneAnnotation)
		}
		cur.SetAnnotations(ann)
		err := s.client.Patch(ctx, &cur, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
		if apierrors.IsConflict(err) || (w.Request != "" && err != nil && !lastWriterWriteRefused(err)) {
			// Of a request's write the next read tells whether it landed.
			lastErr, unknown = err, unknown || !apierrors.IsConflict(err)
			continue
		}
		if err != nil {
			return err, nil
		}
		return lastWriterAdmitted(&cur, w), nil
	}
	if unknown {
		// Not wrapped: a conflict that came last would read as a refusal.
		return fmt.Errorf("last-writer record: an earlier try may have written it: %v", lastErr), nil
	}
	return fmt.Errorf("last-writer record not written: %w", lastErr), nil
}

// lastWriterAdmitted reports whether the object the API server admitted
// holds w as written.
func lastWriterAdmitted(cur *v1beta1.MysqlFailoverGroup, w LastWriterWrite) error {
	if got := cur.GetAnnotations()[v1beta1.LastWriterAnnotation]; w.Value != "" && got != w.Value {
		return fmt.Errorf("the API server admitted the write without the last-writer record as written: it holds %q", got)
	}
	return nil
}

// record is RecordFailoverState with a last-writer record in the same patch
// (nil: none, and the stored one stays).
func (s *annotationFailoverStateRecorder) record(ctx context.Context, rec FailoverRecord, w *LastWriterWrite) (writerErr, recErr error) {
	// Until a patch is admitted, what holds one back holds the other.
	both := func(err error) (error, error) { return err, err }
	clearing := rec.LastFailover.IsZero()
	if clearing {
		if rec.LastFailoverTarget != "" {
			return both(fmt.Errorf("failover-state record has target %q without a timestamp", rec.LastFailoverTarget))
		}
	} else if _, err := FailoverRecordAnnotations(rec); err != nil {
		return both(err)
	}
	rec.LastFailover = rec.LastFailover.UTC().Truncate(time.Second)
	var lastErr error
	for attempt := 0; attempt < failoverStateConflictRetries; attempt++ {
		var cur v1beta1.MysqlFailoverGroup
		if err := s.reader.Get(ctx, s.nn, &cur); err != nil {
			return both(err)
		}
		if s.uid != "" && cur.UID != s.uid {
			return both(fmt.Errorf("%w: %s has UID %s, the record is of UID %s", errFailoverGroupReplaced, s.nn, cur.UID, s.uid))
		}
		// putWriter: the patch carries w. A set another process's record
		// replaced since, or one from before a later failover, stays out.
		putWriter := false
		writerErr = nil
		storedWriter, hasWriter := cur.GetAnnotations()[v1beta1.LastWriterAnnotation]
		if w != nil {
			if putWriter = w.accepts(storedWriter, hasWriter); !putWriter {
				writerErr = &foreignLastWriterError{stored: storedWriter}
			}
		}
		var encoded map[string]string
		var unstored error // the watermark has no object; the reference is written all the same
		if !clearing {
			view, err := s.watermarks.Resolve(ctx, &cur)
			if err != nil && !errors.Is(err, errFailoverWatermarkUnavailable) {
				// Not knowing the stored watermark, the merge could drop it.
				return both(err)
			}
			unresolved := err != nil
			stored, err := FailoverRecordFromAnnotations(view.GetAnnotations())
			if err != nil || failoverStampFutureDated(stored.LastFailover, s.clock.Now()) {
				stored = FailoverRecord{}
			}
			write := mergeFailoverRecord(stored, rec, tieTakesIncoming)
			if putWriter && compareFailoverRecords(stored, rec) > 0 {
				putWriter, writerErr = false, &foreignLastWriterError{stored: storedWriter}
			}
			if write == stored && !putWriter {
				return writerErr, nil
			}
			if !write.inlineWatermark() {
				switch _, err := s.watermarks.Put(ctx, &cur, write); {
				case errors.Is(err, errFailoverWatermarkTooLarge), errors.Is(err, errFailoverWatermarkConflict):
					unstored = err
				case err != nil:
					return both(err)
				}
			}
			if encoded, err = FailoverRecordAnnotations(write); err != nil {
				return both(err)
			}
			if unresolved && write.PromotionGtidExecuted == "" && !stored.IsZero() && stored.sameEvent(write) {
				// The stored event has a watermark this write does not know
				// and cannot read. Its reference stays: without it a reader
				// would take the event to have none and fall back to an
				// older event's.
				encoded[v1beta1.PromotionGtidExecutedRefAnnotation] = cur.GetAnnotations()[v1beta1.PromotionGtidExecutedRefAnnotation]
			}
			if raw, ok := cur.GetAnnotations()[v1beta1.FailoverSequenceAnnotation]; ok && write.Sequence == 0 {
				if _, _, err := parseFailoverSequenceAnnotation(raw); err == nil {
					encoded[v1beta1.FailoverSequenceAnnotation] = raw
				}
			}
			if !putWriter && maps.Equal(encoded, ownedFailoverAnnotations(cur.GetAnnotations())) {
				// The difference is a watermark the annotations name by
				// reference.
				return writerErr, unstored
			}
		}
		base := cur.DeepCopy()
		ann := make(map[string]string, len(cur.GetAnnotations())+3)
		for k, v := range cur.GetAnnotations() {
			ann[k] = v
		}
		for _, k := range failoverRecordAnnotationKeys {
			delete(ann, k)
		}
		for k, v := range encoded {
			ann[k] = v
		}
		switch {
		case clearing:
			delete(ann, v1beta1.LastWriterAnnotation)
		case putWriter:
			ann[v1beta1.LastWriterAnnotation] = w.Value
		}
		cur.SetAnnotations(ann)
		err := s.client.Patch(ctx, &cur, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
		if apierrors.IsConflict(err) {
			lastErr = err
			continue
		}
		if err != nil {
			return both(err)
		}
		if putWriter {
			writerErr = lastWriterAdmitted(&cur, *w)
		}
		// The client decodes the object the API server admitted into cur:
		// the record is durable only when that object holds it as written.
		// A mutating admission policy that strips or rewrites it makes the
		// write fail, so the caller keeps the record dirty and every
		// emergency attempt marker it would cover.
		if got := ownedFailoverAnnotations(cur.GetAnnotations()); !maps.Equal(got, encoded) {
			return writerErr, fmt.Errorf("%w: %s holds %v, not the %v written", errFailoverRecordNotAdmitted, s.nn, got, encoded)
		}
		return writerErr, unstored
	}
	return both(fmt.Errorf("out-of-band failover record kept conflicting: %w", lastErr))
}

// errFailoverRecordNotAdmitted says the API server accepted a failover
// record write but the object it admitted does not hold the record as
// written: the record is not durable there.
var errFailoverRecordNotAdmitted = errors.New("the API server admitted the write without the failover record as written")

// ownedFailoverAnnotations is the subset of annotations the out-of-band
// record owns.
func ownedFailoverAnnotations(annotations map[string]string) map[string]string {
	out := make(map[string]string, len(failoverRecordAnnotationKeys))
	for _, k := range failoverRecordAnnotationKeys {
		if v, ok := annotations[k]; ok {
			out[k] = v
		}
	}
	return out
}

// FailoverRecordAnnotations encodes a non-zero record exactly as the
// production annotation writer does. The simulator uses the same helper so
// its durable-store seam exercises the real precision and parsing contract.
func FailoverRecordAnnotations(rec FailoverRecord) (map[string]string, error) {
	if rec.LastFailover.IsZero() {
		return nil, fmt.Errorf("cannot encode a zero failover record; use ClearFailoverState to delete it")
	}
	if rec.LastFailoverTarget == "" {
		return nil, fmt.Errorf("failover-state record has timestamp %s without a target", rec.LastFailover.UTC().Format(time.RFC3339Nano))
	}
	out := map[string]string{
		v1beta1.LastFailoverAnnotation:       failoverStampFormat(rec.LastFailover),
		v1beta1.LastFailoverTargetAnnotation: rec.LastFailoverTarget,
	}
	switch {
	case rec.PromotionGtidExecuted == "":
	case rec.inlineWatermark():
		out[v1beta1.PromotionGtidExecutedAnnotation] = rec.PromotionGtidExecuted
		out[v1beta1.PromotionGtidExecutedForAnnotation] = failoverWatermarkBinding(rec.LastFailover, rec.LastFailoverTarget)
	default:
		// Named by reference: the caller stores the set in the watermark
		// ConfigMap before it writes these annotations
		// (failoverWatermarkStore.Put).
		out[v1beta1.PromotionGtidExecutedRefAnnotation] = newFailoverWatermarkRef(rec).String()
	}
	if rec.Sequence > 0 {
		out[v1beta1.FailoverSequenceAnnotation] = strconv.FormatInt(rec.Sequence, 10) + " " +
			failoverWatermarkBinding(rec.LastFailover, rec.LastFailoverTarget)
	}
	return out, nil
}

// failoverRecordAnnotationKeys are the annotations the out-of-band record
// owns: every write replaces all of them, a clear deletes them.
var failoverRecordAnnotationKeys = []string{
	v1beta1.LastFailoverAnnotation,
	v1beta1.LastFailoverTargetAnnotation,
	v1beta1.PromotionGtidExecutedAnnotation,
	v1beta1.PromotionGtidExecutedForAnnotation,
	v1beta1.PromotionGtidExecutedRefAnnotation,
	v1beta1.FailoverSequenceAnnotation,
}

// parseFailoverSequenceAnnotation splits a FailoverSequenceAnnotation
// value into its sequence and its event binding.
func parseFailoverSequenceAnnotation(raw string) (int64, string, error) {
	seqText, binding, ok := strings.Cut(raw, " ")
	if !ok {
		return 0, "", fmt.Errorf("%s annotation %q is not `<sequence> <last-failover> <last-failover-target>`", v1beta1.FailoverSequenceAnnotation, raw)
	}
	seq, err := strconv.ParseInt(seqText, 10, 64)
	if err != nil || !validFailoverSequence(seq) {
		return 0, "", fmt.Errorf("%s annotation %q: the sequence is not an integer from 1 to %d", v1beta1.FailoverSequenceAnnotation, raw,
			v1beta1.MaxFailoverSequence)
	}
	return seq, binding, nil
}

// ClearFailoverState deletes the out-of-band anti-flap annotations. Callers
// that intentionally clear status.lastFailover (its time and target) must
// call this while the operator is stopped, otherwise the running manager
// can immediately repopulate either durable copy. A watermark ConfigMap
// the cleared reference named stays, like every other: the garbage
// collector removes it with the group.
func ClearFailoverState(ctx context.Context, c client.Client, nn types.NamespacedName) error {
	return NewAnnotationFailoverStateRecorder(c, c, nn).RecordFailoverState(ctx, FailoverRecord{})
}

// failoverStampFormat renders a promotion instant for the annotation, at the
// same UTC second precision metav1.Time gives status.lastFailover.
func failoverStampFormat(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// FailoverRecordFromAnnotations reads the out-of-band anti-flap record off a
// failover group's annotations. A missing timestamp yields the zero time
// (no history); an unparseable one is an error, because silently treating
// corrupt state as "no history" is what resets the cooldown.
//
// A watermark the annotations name by reference
// (PromotionGtidExecutedRefAnnotation) is not part of the result: pass the
// group through failoverWatermarkStore.Resolve first where the watermark
// matters, and treat a reference that does not resolve as a watermark that
// exists and is unknown, never as none.
//
// Parsing accepts RFC3339Nano defensively, but normalizes it to the same
// second precision as the write path and metav1.Time status copy.
func FailoverRecordFromAnnotations(annotations map[string]string) (FailoverRecord, error) {
	var rec FailoverRecord
	if len(annotations) == 0 {
		return rec, nil
	}
	rec.LastFailoverTarget = annotations[v1beta1.LastFailoverTargetAnnotation]
	raw := annotations[v1beta1.LastFailoverAnnotation]
	if raw == "" {
		if rec.LastFailoverTarget != "" {
			return FailoverRecord{}, fmt.Errorf("%s annotation is set without %s", v1beta1.LastFailoverTargetAnnotation, v1beta1.LastFailoverAnnotation)
		}
		return rec, nil
	}
	if rec.LastFailoverTarget == "" {
		return FailoverRecord{}, fmt.Errorf("%s annotation is set without %s", v1beta1.LastFailoverAnnotation, v1beta1.LastFailoverTargetAnnotation)
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return FailoverRecord{}, fmt.Errorf("parse %s annotation %q: %w", v1beta1.LastFailoverAnnotation, raw, err)
	}
	rec.LastFailover = t.UTC().Truncate(time.Second)
	// The watermark counts only when its binding names this event (K095):
	// a writer that knows only the two failover keys can advance them
	// beside an older event's watermark. The sequence is bound the same
	// way: an operator from before it advances the record and leaves the
	// older event's sequence behind.
	binding := failoverWatermarkBinding(rec.LastFailover, rec.LastFailoverTarget)
	if annotations[v1beta1.PromotionGtidExecutedForAnnotation] == binding {
		rec.PromotionGtidExecuted = annotations[v1beta1.PromotionGtidExecutedAnnotation]
	}
	if raw, ok := annotations[v1beta1.FailoverSequenceAnnotation]; ok {
		seq, seqBinding, err := parseFailoverSequenceAnnotation(raw)
		if err != nil {
			return FailoverRecord{}, err
		}
		if seqBinding == binding {
			rec.Sequence = seq
		}
	}
	return rec, nil
}

// FailoverSequenceFloor is the highest failover sequence fg holds: the
// status record's, the annotation's whether or not its binding still names
// the annotated event (an unbound one was written for an earlier event,
// and a later promotion must still number above it), and the one an
// unfinished Dragonfly upgrade recorded at its start (it supersedes itself
// on a failover numbered above it). Copies EffectiveFailoverRecord ignores
// (future-dated, naming a site no longer in spec, a status number without
// a record) count too, for the same reason. A number that is not valid
// (validFailoverSequence) counts as none.
func FailoverSequenceFloor(fg *v1beta1.MysqlFailoverGroup) int64 {
	var floor int64
	if n := fg.Status.LastFailoverSequence(); validFailoverSequence(n) {
		floor = n
	}
	if raw, ok := fg.GetAnnotations()[v1beta1.FailoverSequenceAnnotation]; ok {
		if seq, _, err := parseFailoverSequenceAnnotation(raw); err == nil {
			floor = max(floor, seq)
		}
	}
	if up := dragonflyUpgradeStatus(fg); up != nil && up.FailoverSequence != nil && up.CompletionTime == nil &&
		validFailoverSequence(*up.FailoverSequence) {
		floor = max(floor, *up.FailoverSequence)
	}
	return floor
}

// failoverWatermarkBinding is the PromotionGtidExecutedForAnnotation value
// for the event {at, target}.
func failoverWatermarkBinding(at time.Time, target string) string {
	return failoverStampFormat(at) + " " + target
}

// FailoverRecordFromStatus reads the status-subresource copy of the durable
// anti-flap record.
func FailoverRecordFromStatus(fg *v1beta1.MysqlFailoverGroup) FailoverRecord {
	return statusFailoverRecord(&fg.Status)
}

// statusFailoverRecord is FailoverRecordFromStatus for a status.
func statusFailoverRecord(st *v1beta1.MysqlFailoverGroupStatus) FailoverRecord {
	rec := FailoverRecord{LastFailoverTarget: st.LastFailoverTarget(), PromotionGtidExecuted: st.PromotionGtidExecuted()}
	if st.LastFailoverTime() != nil && !st.LastFailoverTime().IsZero() {
		rec.LastFailover = st.LastFailoverTime().Time.UTC().Truncate(time.Second)
	}
	// A number orders a record only beside the event it numbers: a status
	// copy with a number and no time or target (a partial edit or restore)
	// must not win over a complete annotation record by it. Its number
	// still counts toward the next one (FailoverSequenceFloor).
	if n := st.LastFailoverSequence(); validFailoverSequence(n) && !rec.LastFailover.IsZero() && rec.LastFailoverTarget != "" {
		rec.Sequence = n
	}
	return rec
}

// setStatusFailoverRecord writes merged, the merge of a record over stored
// (statusFailoverRecord of st, or the zero record for one K023 ignores),
// to st.lastFailover; it leaves st alone when merged is stored.
func setStatusFailoverRecord(st *v1beta1.MysqlFailoverGroupStatus, stored, merged FailoverRecord) {
	if merged == stored {
		return
	}
	var at *metav1.Time
	if !merged.LastFailover.IsZero() {
		t := metav1.NewTime(merged.LastFailover)
		at = &t
	}
	st.SetLastFailover(at, merged.LastFailoverTarget, merged.PromotionGtidExecuted)
	st.SetLastFailoverSequence(merged.Sequence)
}

// FailoverRecordReadError reports invalid durable copies while allowing the
// caller to continue with any valid copy that remains.
type FailoverRecordReadError struct {
	Status      error
	Annotations error
}

func (e *FailoverRecordReadError) Error() string {
	if joined := errors.Join(e.Status, e.Annotations); joined != nil {
		return joined.Error()
	}
	return ""
}

// EffectiveFailoverRecord returns the newest safe durable copy. Malformed,
// unpaired, or implausibly future-dated copies are ignored independently so
// one bad path cannot poison the cooldown or discard the other good path.
func EffectiveFailoverRecord(fg *v1beta1.MysqlFailoverGroup, now time.Time) (FailoverRecord, bool, error) {
	statusRecord, oobRecord, err := safeFailoverRecordCopies(fg, now)
	return NewerFailoverRecord(statusRecord, oobRecord), compareFailoverRecords(oobRecord, statusRecord) > 0, err
}

// failoverCooldownStart is when fg's anti-flap cooldown runs from: the
// later stamp of its two safe copies (safeFailoverRecordCopies), zero
// without history. The newer record is chosen by number
// (EffectiveFailoverRecord), the cooldown by time: a number orders
// records, it measures no elapsed time, and a copy stamped later by
// another process's clock keeps the cooldown it had before records were
// numbered.
func failoverCooldownStart(fg *v1beta1.MysqlFailoverGroup, now time.Time) time.Time {
	statusRecord, oobRecord, _ := safeFailoverRecordCopies(fg, now)
	if oobRecord.LastFailover.After(statusRecord.LastFailover) {
		return oobRecord.LastFailover
	}
	return statusRecord.LastFailover
}

// safeFailoverRecordCopies returns fg's status and out-of-band copies of the
// failover record, each the zero record when it is malformed, unpaired,
// implausibly future-dated or names a site no longer in spec (err says
// which).
func safeFailoverRecordCopies(fg *v1beta1.MysqlFailoverGroup, now time.Time) (FailoverRecord, FailoverRecord, error) {
	statusRecord := FailoverRecordFromStatus(fg)
	oobRecord, oobErr := FailoverRecordFromAnnotations(fg.GetAnnotations())
	readErr := &FailoverRecordReadError{Annotations: oobErr}

	limit := now.Add(FailoverClockSkewGrace)
	if !statusRecord.LastFailover.IsZero() && statusRecord.LastFailover.After(limit) {
		readErr.Status = fmt.Errorf("status.lastFailover.time %s is more than %s ahead of local time %s",
			statusRecord.LastFailover.Format(time.RFC3339), FailoverClockSkewGrace, now.UTC().Format(time.RFC3339))
		statusRecord = FailoverRecord{}
	}
	if oobErr == nil && !oobRecord.LastFailover.IsZero() && oobRecord.LastFailover.After(limit) {
		readErr.Annotations = fmt.Errorf("%s annotation %s is more than %s ahead of local time %s",
			v1beta1.LastFailoverAnnotation, oobRecord.LastFailover.Format(time.RFC3339), FailoverClockSkewGrace, now.UTC().Format(time.RFC3339))
		oobRecord = FailoverRecord{}
	}
	if statusRecord.LastFailoverTarget != "" && !failoverTargetInSpec(fg, statusRecord.LastFailoverTarget) {
		readErr.Status = errors.Join(readErr.Status,
			fmt.Errorf("status.lastFailover.target %q is not present in spec.sites", statusRecord.LastFailoverTarget))
		statusRecord = FailoverRecord{}
	}
	if oobErr == nil && oobRecord.LastFailoverTarget != "" && !failoverTargetInSpec(fg, oobRecord.LastFailoverTarget) {
		readErr.Annotations = errors.Join(readErr.Annotations,
			fmt.Errorf("%s annotation target %q is not present in spec.sites", v1beta1.LastFailoverTargetAnnotation, oobRecord.LastFailoverTarget))
		oobRecord = FailoverRecord{}
	}

	if readErr.Status == nil && readErr.Annotations == nil {
		return statusRecord, oobRecord, nil
	}
	return statusRecord, oobRecord, readErr
}

func failoverTargetInSpec(fg *v1beta1.MysqlFailoverGroup, target string) bool {
	for i := range fg.Spec.Sites {
		if fg.Spec.Sites[i].Name == target {
			return true
		}
	}
	return false
}

// NewerFailoverRecord returns the newer of a and b by mergeFailoverRecord
// (the higher number when both are numbered, otherwise the later stamp),
// with the number and watermark of the other when they are the same event.
//
// The two durable paths fail independently, so either can be the fresher
// one after a restart: status is ahead when the annotation write was
// rejected, the annotation is ahead when the status write was. Ties go to
// the first argument, which callers pass as the CR status copy — when both
// carry the same number and instant they describe the same promotion.
//
// For a pair ordered by time that tie rule rests on a precondition: no two
// promotions share a truncated second. Both paths store second precision
// (see the annotation doc above), so two unnumbered promotions inside one
// second would be indistinguishable here, and a tie between them would be
// broken arbitrarily rather than correctly — the rehydrated
// LastFailoverTarget could name the earlier one. The precondition holds
// because a promotion is several MySQL round-trips (fence, GTID wait,
// writable grant) and the paths that can promote back to back — planned
// switchover and the ordered-update handoff — each complete one before
// starting the next. The exposure if it were ever violated is bounded to a
// stale fencing target for one cooldown window: the timestamps are equal,
// so the cooldown deadline itself is correct either way. Numbered records
// do not need it: the group's sequencer gives each promotion of one
// operator process its own number.
func NewerFailoverRecord(a, b FailoverRecord) FailoverRecord {
	return mergeFailoverRecord(a, b, tieKeepsStored)
}

// plannedFailoverInternalAnnotations are the planned failover's
// operator-internal and acknowledgement annotations.
var plannedFailoverInternalAnnotations = []string{
	v1beta1.PlannedFailoverStatusFenceAnnotation,
	v1beta1.PlannedFailoverTerminalAnnotation,
	v1beta1.AcknowledgePlannedFailoverHoldAnnotation,
	v1beta1.PlannedFailoverStallSinceAnnotation,
	v1beta1.PlannedFailoverManagerAbsentSinceAnnotation,
}

// ClearPlannedFailoverAnnotations deletes the planned failover's internal
// and acknowledgement annotations. A reset that clears status.plannedFailover
// and the conditions must call it too: a terminal marker left behind with
// outcome ManualRecoveryRequired rebuilds an automation hold on the next
// operator start. Like ClearFailoverState, call it with the operator
// stopped.
func ClearPlannedFailoverAnnotations(ctx context.Context, c client.Client, nn types.NamespacedName) error {
	annotations := make(map[string]any, len(plannedFailoverInternalAnnotations))
	for _, k := range plannedFailoverInternalAnnotations {
		annotations[k] = nil
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": annotations}})
	if err != nil {
		return fmt.Errorf("marshal planned-failover annotation patch: %w", err)
	}
	obj := &v1beta1.MysqlFailoverGroup{}
	obj.Namespace, obj.Name = nn.Namespace, nn.Name
	return c.Patch(ctx, obj, client.RawPatch(types.MergePatchType, patch))
}
