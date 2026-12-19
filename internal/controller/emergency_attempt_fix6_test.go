package controller

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/shipstream/bloodraven/api/v1beta1"
)

// Regression tests of the emergency promotion attempt marker: the retired
// marker fits wherever the prepared one did.

// eatPaddingAnnotation is another tool's annotation on the group, sized to
// put the group's annotations at their limit.
const eatPaddingAnnotation = "example.com/padding"

// eatAnnotationLimitedStore is the production attempt store over a fake
// API server that refuses, as the real one does, a group whose
// annotations exceed TotalAnnotationSizeLimitB. padding is the size of
// the padding annotation the group starts with.
func eatAnnotationLimitedStore(t *testing.T, padding int) (client.Client, AttemptStore, types.NamespacedName) {
	t.Helper()
	fg := newTestFG()
	fg.UID = eatGroupUID
	fg.Annotations = map[string]string{eatPaddingAnnotation: strings.Repeat("x", padding)}
	limit := func(obj client.Object) error {
		if _, ok := obj.(*v1beta1.MysqlFailoverGroup); ok && apivalidation.ValidateAnnotationsSize(obj.GetAnnotations()) != nil {
			return eatAnnotationTooLarge()
		}
		return nil
	}
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if err := limit(obj); err != nil {
				return err
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := limit(obj); err != nil {
				return err
			}
			return c.Update(ctx, obj, opts...)
		},
	}).Build()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	return c, NewAPIAttemptStore(c, c, nn, fg.UID), nn
}

// eatAnnotationBytes is the size the API server counts for annotations.
func eatAnnotationBytes(ann map[string]string) int {
	n := 0
	for k, v := range ann {
		n += len(k) + len(v)
	}
	return n
}

// The group's annotations with the prepared marker are exactly at the API
// server's limit. The prepared marker fits; the promotion's answer is lost,
// and a resolution proves the candidate read-only at exactly the watermark.
// Its retirement must fit where the prepared marker did: a retired copy
// that grew (the outcome added) would be refused on every poll, and the
// group held until a person removed it.
func TestEmergencyAttemptFix6_RetirementFitsWhereThePreparedMarkerFit(t *testing.T) {
	ctx := context.Background()
	f := newEatFixture(t)
	a := f.prepared()
	raw, err := EncodeEmergencyAttempts([]EmergencyAttempt{a})
	if err != nil {
		t.Fatal(err)
	}
	fixed := eatAnnotationBytes(newTestFG().Annotations) + len(eatPaddingAnnotation) +
		len(v1beta1.EmergencyPromotionAttemptAnnotation) + len(raw)
	padding := apivalidation.TotalAnnotationSizeLimitB - fixed

	// The limit is enforced at the byte: one more byte of padding and the
	// prepared marker is refused.
	_, over, _ := eatAnnotationLimitedStore(t, padding+1)
	if err := over.WriteAttempt(ctx, AttemptStoreAnnotation, a); err == nil {
		t.Fatal("setup: the prepared marker fit one byte past the limit")
	}

	c, store, nn := eatAnnotationLimitedStore(t, padding)
	if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, a); err != nil {
		t.Fatalf("setup: the prepared marker did not fit at the limit: %v", err)
	}
	var fg v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &fg); err != nil {
		t.Fatal(err)
	}
	if got := eatAnnotationBytes(fg.Annotations); got != apivalidation.TotalAnnotationSizeLimitB {
		t.Fatalf("setup: annotations hold %d bytes, want exactly the limit %d", got, apivalidation.TotalAnnotationSizeLimitB)
	}

	tm := eatSuccessorOn(t, f, store, "leader-b")
	ts := tm.trackedAttempts()
	if len(ts) != 1 {
		t.Fatalf("%d attempts restored, want 1", len(ts))
	}
	if got := tm.resolveEmergencyAttempt(ctx, ts[0]); got != AttemptNotLanded {
		t.Fatalf("outcome %q, want %q: the retired marker did not fit where the prepared one did", got, AttemptNotLanded)
	}
	tm.detachedWork.Wait()
	if h := tm.attemptHold(); h != "" {
		t.Fatalf("still held: %s", h)
	}
	for _, kind := range attemptStoreKinds {
		if as, err := store.ReadAttempts(ctx, kind); err != nil || len(as) != 0 {
			t.Fatalf("%s markers %+v (%v), want none", kind, as, err)
		}
	}
}

// The tombstone's size bound, for prepared markers from the smallest one
// the encoder accepts to a full one, beside other markers and alone, for
// both outcomes a retirement writes. A retired marker that carries more
// (an in-memory copy of the prepared one) is stored as the tombstone.
func TestRetiredMarkerNeverOutgrowsThePreparedOne(t *testing.T) {
	minimal := EmergencyAttempt{ID: "a", Phase: AttemptPhasePrepared, Candidate: AttemptCandidate{Site: "b"}}
	minimalKnown := minimal
	minimalKnown.WatermarkKnown = true
	full := astAttempt("a3", AttemptPhasePrepared, 7, 1)
	full.PriorEvent = AttemptPriorEvent{Time: astBase.Add(-time.Hour), Target: "dc1"}
	full.Members = []string{"lion-dc1-0"}
	full.LegacyPaths = map[string]string{"lion-dc1-0": "/fence"}
	full.CandidateWasWritable, full.Supersedable = true, true
	full.Watermark, full.WatermarkKnown = strings.Repeat("u", 60<<10), true
	full.LeaderIdentity = "operator-abc"
	full.Candidate.DecisionPod, full.Candidate.Hostname = "lion-dc2-0", "host-2"
	refd := full
	refd.Watermark, refd.WatermarkRef = "", "lion-failover-watermark-0123456789abcdef/7"
	other := astAttempt("other", AttemptPhaseIntent, 6, 0)
	for name, p := range map[string]EmergencyAttempt{"minimal": minimal, "minimal, watermark known": minimalKnown, "full": full, "watermark by reference": refd} {
		for _, outcome := range []AttemptOutcome{AttemptNotLanded, AttemptNotSent} {
			for _, beside := range [][]EmergencyAttempt{nil, {other}} {
				prepared, err := EncodeEmergencyAttempts(append(append([]EmergencyAttempt(nil), beside...), p))
				if err != nil {
					t.Fatal(err)
				}
				// As retireAttempt writes it, and as a caller that only set
				// the phase and outcome would.
				r := p.retired(outcome)
				loose := p
				loose.Phase, loose.Outcome = AttemptPhaseRetired, outcome
				for _, x := range []EmergencyAttempt{r, loose} {
					retired, err := EncodeEmergencyAttempts(append(append([]EmergencyAttempt(nil), beside...), x))
					if err != nil {
						t.Fatal(err)
					}
					if len(retired) >= len(prepared) {
						t.Errorf("%s, %s, %d beside: retired %d bytes, prepared %d: %s", name, outcome, len(beside), len(retired), len(prepared), retired)
					}
					got, err := DecodeEmergencyAttempts(retired)
					if err != nil {
						t.Fatal(err)
					}
					d := got[len(got)-1]
					d.V = 0
					want := r
					want.V = 0
					if !attemptEqualTombstone(d, want) {
						t.Errorf("%s, %s: stored retired marker %+v, want the tombstone %+v", name, outcome, d, want)
					}
				}
			}
		}
	}
	// The bound leaves room for an outcome of up to 10 bytes.
	for _, o := range []AttemptOutcome{AttemptLanded, AttemptNotLanded, AttemptNotSent, AttemptSuperseded, AttemptStale, attemptUnresolved, attemptKept} {
		if b, _ := json.Marshal(o); len(b)-2 > 10 {
			t.Errorf("outcome %q is %d bytes; the retired marker's size bound allows 10", o, len(b)-2)
		}
	}
}

// attemptEqualTombstone compares two tombstones (no maps or slices in
// them).
func attemptEqualTombstone(a, b EmergencyAttempt) bool {
	return a.ID == b.ID && a.Phase == b.Phase && a.GroupUID == b.GroupUID && a.PriorSequence == b.PriorSequence &&
		a.PriorEvent.Time.Equal(b.PriorEvent.Time) && a.PriorEvent.Target == b.PriorEvent.Target && a.Candidate == b.Candidate &&
		a.AttemptAt.Equal(b.AttemptAt) && a.LeaderIdentity == b.LeaderIdentity && a.Outcome == b.Outcome &&
		len(a.Members) == 0 && len(a.LegacyPaths) == 0 && a.Watermark == "" && a.WatermarkRef == "" && !a.WatermarkKnown &&
		!a.CandidateWasWritable && !a.Supersedable
}
