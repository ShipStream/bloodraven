package controller

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
)

// largeGTIDSet is a GTID set of n server UUIDs: about 46 bytes each, so
// 1800 of them exceed the 64 KiB an annotation carries inline. salt makes
// two sets differ.
func largeGTIDSet(n, salt int) string {
	parts := make([]string, 0, n)
	for i := range n {
		parts = append(parts, fmt.Sprintf("%08x-0000-0000-0000-%012x:1-%d", i+1, salt, i+2))
	}
	return strings.Join(parts, ",")
}

// unstorableGTIDText is text gzip cannot bring under the watermark
// ConfigMap's bound.
func unstorableGTIDText() string {
	r := rand.New(rand.NewSource(1))
	const hexdigits = "0123456789abcdef"
	b := make([]byte, 3<<20)
	for i := range b {
		b[i] = hexdigits[r.Intn(len(hexdigits))]
	}
	return string(b)
}

func watermarkConfigMaps(t *testing.T, c client.Client, ns string) []corev1.ConfigMap {
	t.Helper()
	var list corev1.ConfigMapList
	if err := c.List(context.Background(), &list, client.InNamespace(ns),
		client.MatchingLabels{v1beta1.ResourceLabel: failoverWatermarkResource}); err != nil {
		t.Fatal(err)
	}
	return list.Items
}

// TestFailoverWatermarkRef: the reference annotation's format, what a
// reader refuses, and when the annotations carry a reference for the event
// they record.
func TestFailoverWatermarkRef(t *testing.T) {
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	rec := FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", PromotionGtidExecuted: largeGTIDSet(1800, 1), Sequence: 3}
	ref := newFailoverWatermarkRef(rec)
	parsed, err := parseFailoverWatermarkRef(ref.String())
	if err != nil || parsed != ref {
		t.Fatalf("round trip = %+v, %v; want %+v", parsed, err, ref)
	}
	for _, bad := range []string{
		"", "sha256:abc 5 2030-01-01T00:00:00Z dc2", ref.SHA256 + " 5 2030-01-01T00:00:00Z dc2",
		"sha256:" + strings.ToUpper(ref.SHA256) + " 5 2030-01-01T00:00:00Z dc2",
		"sha256:" + ref.SHA256 + " 0 2030-01-01T00:00:00Z dc2", "sha256:" + ref.SHA256 + " x 2030-01-01T00:00:00Z dc2",
		"sha256:" + ref.SHA256 + " 5", "sha256:" + ref.SHA256 + " 99999999999 2030-01-01T00:00:00Z dc2",
	} {
		if _, err := parseFailoverWatermarkRef(bad); err == nil {
			t.Errorf("parsed %q", bad)
		}
	}

	ann, err := FailoverRecordAnnotations(rec)
	if err != nil {
		t.Fatal(err)
	}
	if _, inline := ann[v1beta1.PromotionGtidExecutedAnnotation]; inline || ann[v1beta1.PromotionGtidExecutedRefAnnotation] != ref.String() {
		t.Fatalf("annotations of a large watermark = %v; want the reference and no inline set", ann)
	}
	if got, ok, err := failoverWatermarkRefFromAnnotations(ann); err != nil || !ok || got != ref {
		t.Fatalf("reference from annotations = %+v, %t, %v", got, ok, err)
	}
	// The pure reader gives the record without the watermark; the number
	// and the event are unaffected.
	if got, err := FailoverRecordFromAnnotations(ann); err != nil || got.PromotionGtidExecuted != "" || got.Sequence != 3 || !got.sameEvent(rec) {
		t.Fatalf("record = %+v, %v", got, err)
	}

	// An operator from before the reference advances the two keys it knows
	// and leaves the reference: it names the older event and is none.
	older := map[string]string{}
	for k, v := range ann {
		older[k] = v
	}
	older[v1beta1.LastFailoverAnnotation] = failoverStampFormat(at.Add(time.Minute))
	older[v1beta1.LastFailoverTargetAnnotation] = "dc1"
	if _, ok, err := failoverWatermarkRefFromAnnotations(older); ok || err != nil {
		t.Fatalf("a reference bound to another event was used (ok=%t, err=%v)", ok, err)
	}
	// An inline watermark bound to the event wins over a reference.
	inline := map[string]string{}
	for k, v := range ann {
		inline[k] = v
	}
	inline[v1beta1.PromotionGtidExecutedAnnotation] = opsUUIDA + ":1-5"
	inline[v1beta1.PromotionGtidExecutedForAnnotation] = failoverWatermarkBinding(at, "dc2")
	if _, ok, _ := failoverWatermarkRefFromAnnotations(inline); ok {
		t.Fatal("a reference was used beside an inline watermark of the same event")
	}
	// A malformed reference is an error, never "no watermark".
	ann[v1beta1.PromotionGtidExecutedRefAnnotation] = "garbage"
	if _, _, err := failoverWatermarkRefFromAnnotations(ann); err == nil {
		t.Fatal("a malformed reference read as none")
	}

	// The name follows from the group's name, its UID and the set: another
	// incarnation of the group, or another set, is another object.
	name := failoverWatermarkObjectName("lion", "uid-a", ref.SHA256)
	if !strings.HasPrefix(name, "lion-failover-watermark-") || len(name) != len("lion-failover-watermark-")+failoverWatermarkNameDigits {
		t.Fatalf("object name %q", name)
	}
	if name == failoverWatermarkObjectName("lion", "uid-b", ref.SHA256) {
		t.Fatal("two incarnations of the group share a watermark object name")
	}
	if name == failoverWatermarkObjectName("lion", "uid-a", newFailoverWatermarkRef(FailoverRecord{PromotionGtidExecuted: largeGTIDSet(1800, 2)}).SHA256) {
		t.Fatal("two sets share a watermark object name")
	}
	if long := failoverWatermarkObjectName(strings.Repeat("g", 250), "uid-a", ref.SHA256); len(long) > 253 {
		t.Fatalf("object name %q (%d chars)", long, len(long))
	}
	if !failoverWatermarkStorable(rec.PromotionGtidExecuted) || failoverWatermarkStorable(unstorableGTIDText()) {
		t.Fatal("failoverWatermarkStorable is wrong about a large or an unstorable set")
	}
}

// TestFailoverStateRecorder_LargeWatermark: a watermark above the
// annotation's inline limit is not dropped any more. It is stored in an
// immutable ConfigMap the group controls, the annotations name it by
// digest, and every later write keeps or replaces the reference with the
// record. No write deletes a watermark ConfigMap: one that is no longer
// named stays until the group is deleted, and a later record of the same
// set names it again.
func TestFailoverStateRecorder_LargeWatermark(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).Build()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	t1 := time.Date(2030, 1, 1, 0, 0, 10, 0, time.UTC)
	rec := NewAnnotationFailoverStateRecorderWithClock(c, c, nn, clock.NewFakeClock(t1.Add(time.Hour)))
	store := newFailoverWatermarkStore(c, c)
	resolved := func() FailoverRecord {
		t.Helper()
		view, err := store.Resolve(ctx, getFGByKey(t, c, nn))
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
		got, err := FailoverRecordFromAnnotations(view.GetAnnotations())
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	first := FailoverRecord{LastFailover: t1, LastFailoverTarget: "dc2", PromotionGtidExecuted: largeGTIDSet(1800, 1), Sequence: 1}
	if len(first.PromotionGtidExecuted) <= maxPromotionGtidAnnotationBytes {
		t.Fatal("setup: the watermark is not above the inline limit")
	}
	if err := rec.RecordFailoverState(ctx, first); err != nil {
		t.Fatal(err)
	}
	if got := resolved(); got != first {
		t.Fatalf("resolved record lost its watermark: %d bytes, want %d", len(got.PromotionGtidExecuted), len(first.PromotionGtidExecuted))
	}
	stored := getFGByKey(t, c, nn)
	if _, inline := stored.Annotations[v1beta1.PromotionGtidExecutedAnnotation]; inline {
		t.Fatal("the large watermark was written inline")
	}
	cms := watermarkConfigMaps(t, c, fg.Namespace)
	if len(cms) != 1 {
		t.Fatalf("%d watermark ConfigMaps, want 1", len(cms))
	}
	cm := cms[0]
	if cm.Immutable == nil || !*cm.Immutable || !controlledByGroup(&cm, fg.UID) || cm.Labels[v1beta1.FailoverGroupLabel] != fg.Name ||
		cm.Labels[v1beta1.FailoverGroupUIDLabel] != string(fg.UID) ||
		cm.Name != failoverWatermarkObjectName(fg.Name, fg.UID, newFailoverWatermarkRef(first).SHA256) {
		t.Fatalf("watermark ConfigMap %s: immutable=%v owners=%v labels=%v", cm.Name, cm.Immutable, cm.OwnerReferences, cm.Labels)
	}

	// The same record again writes nothing.
	rv := stored.ResourceVersion
	if err := rec.RecordFailoverState(ctx, first); err != nil {
		t.Fatal(err)
	}
	if got := getFGByKey(t, c, nn).ResourceVersion; got != rv {
		t.Fatal("recording the stored record again patched the group")
	}
	// The same event without a watermark (a status copy that never had it)
	// keeps the stored one.
	bare := first
	bare.PromotionGtidExecuted = ""
	if err := rec.RecordFailoverState(ctx, bare); err != nil {
		t.Fatal(err)
	}
	if got := resolved(); got != first {
		t.Fatal("a write of the same event without a watermark dropped the stored one")
	}
	// An unnumbered record stamped later (an older operator's) is the
	// newer one by time. The reference goes with the event it named; the
	// ConfigMap stays.
	if err := rec.RecordFailoverState(ctx, FailoverRecord{LastFailover: t1.Add(time.Minute), LastFailoverTarget: "dc1"}); err != nil {
		t.Fatal(err)
	}
	if got := resolved(); got.LastFailoverTarget != "dc1" || got.PromotionGtidExecuted != "" {
		t.Fatalf("record = %+v", got)
	}
	if n := len(watermarkConfigMaps(t, c, fg.Namespace)); n != 1 {
		t.Fatalf("%d watermark ConfigMaps after the record that named one was replaced, want 1: a write must not delete one", n)
	}

	// A newer large watermark is another object; a newer small one goes
	// back inline; a clear removes the annotations. The objects stay.
	second := FailoverRecord{LastFailover: t1.Add(2 * time.Minute), LastFailoverTarget: "dc2", PromotionGtidExecuted: largeGTIDSet(1800, 2), Sequence: 2}
	third := FailoverRecord{LastFailover: t1.Add(3 * time.Minute), LastFailoverTarget: "dc1", PromotionGtidExecuted: largeGTIDSet(1800, 3), Sequence: 3}
	for i, r := range []FailoverRecord{second, third} {
		if err := rec.RecordFailoverState(ctx, r); err != nil {
			t.Fatal(err)
		}
		if got := resolved(); got != r {
			t.Fatalf("record #%d not stored with its watermark", r.Sequence)
		}
		if cms := watermarkConfigMaps(t, c, fg.Namespace); len(cms) != 2+i {
			t.Fatalf("after #%d: %d watermark ConfigMaps, want %d", r.Sequence, len(cms), 2+i)
		}
	}
	// An older process's late write of #2 changes nothing.
	if err := rec.RecordFailoverState(ctx, second); err != nil {
		t.Fatal(err)
	}
	if got := resolved(); got != third {
		t.Fatal("a late older record replaced the newer one")
	}
	small := FailoverRecord{LastFailover: t1.Add(4 * time.Minute), LastFailoverTarget: "dc2", PromotionGtidExecuted: opsUUIDA + ":1-9", Sequence: 4}
	if err := rec.RecordFailoverState(ctx, small); err != nil {
		t.Fatal(err)
	}
	after := getFGByKey(t, c, nn)
	if _, has := after.Annotations[v1beta1.PromotionGtidExecutedRefAnnotation]; has {
		t.Fatal("an inline watermark left the reference behind")
	}
	// A later failover whose set is the first one's again (review P1
	// "cleanup", repro B: X -> Y, then Y -> X) names the object written
	// for the first: it was not deleted when its reference was replaced,
	// so the reference does not dangle.
	again := FailoverRecord{LastFailover: t1.Add(5 * time.Minute), LastFailoverTarget: "dc1", PromotionGtidExecuted: first.PromotionGtidExecuted, Sequence: 5}
	if err := rec.RecordFailoverState(ctx, again); err != nil {
		t.Fatal(err)
	}
	if got := resolved(); got != again {
		t.Fatal("a record of a set stored before did not resolve: its ConfigMap was reused and must still exist")
	}
	if n := len(watermarkConfigMaps(t, c, fg.Namespace)); n != 3 {
		t.Fatalf("%d watermark ConfigMaps, want 3 (one per distinct set)", n)
	}
	if err := ClearFailoverState(ctx, c, nn); err != nil {
		t.Fatal(err)
	}
	cleared := getFGByKey(t, c, nn)
	if len(ownedFailoverAnnotations(cleared.Annotations)) != 0 {
		t.Fatalf("clear left %v", ownedFailoverAnnotations(cleared.Annotations))
	}
	// Every object is controlled by the group: the garbage collector is
	// what removes them, with the group.
	for _, cm := range watermarkConfigMaps(t, c, fg.Namespace) {
		if !controlledByGroup(&cm, fg.UID) || cm.OwnerReferences[0].BlockOwnerDeletion == nil || !*cm.OwnerReferences[0].BlockOwnerDeletion {
			t.Fatalf("ConfigMap %s is not controlled by the group: %v", cm.Name, cm.OwnerReferences)
		}
	}
}

// TestFailoverStateRecorder_WatermarkWriteOrder: the ConfigMap exists
// before the annotations name it. A create the API server refuses leaves
// the annotations as they were (the write is retried), and a ConfigMap of
// that name with other content is never adopted.
func TestFailoverStateRecorder_WatermarkWriteOrder(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	rec := FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", PromotionGtidExecuted: largeGTIDSet(1800, 1), Sequence: 1}

	t.Run("create refused", func(t *testing.T) {
		deny := true
		base := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg.DeepCopy()).Build()
		c := interceptor.NewClient(base, interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok && deny {
					return apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, obj.GetName(), errors.New("denied"))
				}
				return cl.Create(ctx, obj, opts...)
			},
		})
		w := NewAnnotationFailoverStateRecorderWithClock(c, c, nn, clock.NewFakeClock(at))
		if err := w.RecordFailoverState(ctx, rec); err == nil {
			t.Fatal("the record was written although its watermark could not be stored")
		}
		if got := ownedFailoverAnnotations(getFGByKey(t, c, nn).Annotations); len(got) != 0 {
			t.Fatalf("annotations %v name a watermark that was never stored", got)
		}
		deny = false
		if err := w.RecordFailoverState(ctx, rec); err != nil {
			t.Fatalf("retry: %v", err)
		}
		view, err := newFailoverWatermarkStore(c, c).Resolve(ctx, getFGByKey(t, c, nn))
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := FailoverRecordFromAnnotations(view.Annotations); got != rec {
			t.Fatal("the retried write did not store the record with its watermark")
		}
	})
	t.Run("a foreign object of that name", func(t *testing.T) {
		squatter := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: fg.Namespace,
			Name: failoverWatermarkObjectName(fg.Name, fg.UID, newFailoverWatermarkRef(rec).SHA256)}, Data: map[string]string{"x": "y"}}
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg.DeepCopy(), squatter).Build()
		w := NewAnnotationFailoverStateRecorderWithClock(c, c, nn, clock.NewFakeClock(at))
		if err := w.RecordFailoverState(ctx, rec); !errors.Is(err, errFailoverWatermarkConflict) {
			t.Fatalf("err = %v, want errFailoverWatermarkConflict: a ConfigMap that does not hold the set must not be adopted", err)
		}
		var kept corev1.ConfigMap
		if err := c.Get(ctx, client.ObjectKeyFromObject(squatter), &kept); err != nil || kept.Data["x"] != "y" {
			t.Fatalf("the foreign ConfigMap was replaced (%v)", err)
		}
		// The record itself is written, and says a watermark exists: a
		// restart does not take it to have none.
		stored := getFGByKey(t, c, nn)
		got, gerr := FailoverRecordFromAnnotations(stored.Annotations)
		if gerr != nil || !got.sameEvent(rec) || got.Sequence != 1 {
			t.Fatalf("record = %+v, %v", got, gerr)
		}
		if _, err := newFailoverWatermarkStore(c, c).Resolve(ctx, stored); !errors.Is(err, errFailoverWatermarkUnavailable) {
			t.Fatalf("resolve = %v, want the watermark reported unavailable", err)
		}
	})
	t.Run("too large for the ConfigMap", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg.DeepCopy()).Build()
		w := NewAnnotationFailoverStateRecorderWithClock(c, c, nn, clock.NewFakeClock(at))
		huge := rec
		huge.PromotionGtidExecuted = unstorableGTIDText()
		err := w.RecordFailoverState(ctx, huge)
		if !errors.Is(err, errFailoverWatermarkTooLarge) {
			t.Fatalf("err = %v, want errFailoverWatermarkTooLarge", err)
		}
		// The rest of the record is written, with a reference: a restart
		// that does not find the watermark in status holds promotion
		// instead of judging candidates by an older failover's.
		stored := getFGByKey(t, c, nn)
		got, gerr := FailoverRecordFromAnnotations(stored.Annotations)
		if gerr != nil || !got.sameEvent(rec) || got.Sequence != 1 || got.PromotionGtidExecuted != "" {
			t.Fatalf("record = %+v, %v", got, gerr)
		}
		if _, err := newFailoverWatermarkStore(c, c).Resolve(ctx, stored); !errors.Is(err, errFailoverWatermarkUnavailable) {
			t.Fatalf("resolve = %v, want the watermark reported unavailable", err)
		}
		if len(watermarkConfigMaps(t, c, fg.Namespace)) != 0 {
			t.Fatal("a ConfigMap was written for a set it cannot hold")
		}
		// Writing it again changes nothing and reports the same.
		rv := stored.ResourceVersion
		if err := w.RecordFailoverState(ctx, huge); !errors.Is(err, errFailoverWatermarkTooLarge) || getFGByKey(t, c, nn).ResourceVersion != rv {
			t.Fatalf("second write: err %v, resourceVersion moved %t", err, getFGByKey(t, c, nn).ResourceVersion != rv)
		}
		// The manager's flush reports it once and stops retrying.
		tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		tm.SetFailoverStateRecorder(w)
		tm.recordFailover(ctx, at, "dc2", huge.PromotionGtidExecuted)
		if tm.failoverStateDirty {
			t.Fatal("a watermark that cannot be stored keeps the record dirty for ever")
		}
	})
}

// TestFailoverWatermark_RestoreFromConfigMap: the promotion watermark of a
// failover whose status write never landed survives a restart when it is
// too large for the annotation. Before the watermark ConfigMap the restart
// kept the previous failover's watermark beside the new target.
func TestFailoverWatermark_RestoreFromConfigMap(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	fg := newTestFG()
	old := metav1.NewTime(base.Add(-time.Hour))
	fg.Status.SetLastFailover(&old, "dc1", opsUUIDA+":1-10")
	fg.Status.SetLastFailoverSequence(1)
	s := newSequenceTestCluster(t, fg)
	watermark := largeGTIDSet(1800, 7)

	// Leader A fails over to dc2; its status write never lands.
	a := s.lead(base)
	a.recordFailover(ctx, a.clock.Now(), "dc2", watermark)
	if st, oob := s.copies(); st.LastFailoverTarget != "dc1" || oob.LastFailoverTarget != "dc2" || oob.Sequence != 2 {
		t.Fatalf("setup: status %+v, annotations %+v", st, oob)
	}

	// Leader B restores the record with its watermark.
	b := s.lead(base.Add(time.Minute))
	if got, _ := b.FailoverRecordForSim(); got.LastFailoverTarget != "dc2" || got.Sequence != 2 {
		t.Fatalf("B restored %+v, want dc2 #2", got)
	}
	if b.promotionGtidExecuted != watermark || b.PromotionWatermarkUnavailable() != "" {
		t.Fatalf("B restored a %d-byte watermark (hold %q), want the %d bytes dc2 was promoted at",
			len(b.promotionGtidExecuted), b.PromotionWatermarkUnavailable(), len(watermark))
	}
	// Its first status write gives status the record and the watermark.
	s.persist(b)
	if st, _ := s.copies(); st.LastFailoverTarget != "dc2" || st.PromotionGtidExecuted != watermark || st.Sequence != 2 {
		t.Fatalf("status after B = target %q, %d-byte watermark, #%d", st.LastFailoverTarget, len(st.PromotionGtidExecuted), st.Sequence)
	}
}

// TestFailoverWatermark_UnavailableHoldsPromotion: when the ConfigMap a
// reference names is gone or holds something else, the watermark is
// unknown, not absent. The restart keeps no older watermark in its place,
// refuses every candidate and the re-assert, and takes the watermark back
// when the object is readable again.
func TestFailoverWatermark_UnavailableHoldsPromotion(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	watermark := largeGTIDSet(1800, 7)
	setup := func(t *testing.T) (*sequenceTestCluster, corev1.ConfigMap) {
		fg := newTestFG()
		old := metav1.NewTime(base.Add(-time.Hour))
		fg.Status.SetLastFailover(&old, "dc1", opsUUIDA+":1-10")
		fg.Status.SetLastFailoverSequence(1)
		s := newSequenceTestCluster(t, fg)
		a := s.lead(base)
		a.recordFailover(ctx, a.clock.Now(), "dc2", watermark)
		cms := watermarkConfigMaps(t, s.c, fg.Namespace)
		if len(cms) != 1 {
			t.Fatalf("setup: %d watermark ConfigMaps", len(cms))
		}
		return s, cms[0]
	}
	recreate := func(t *testing.T, s *sequenceTestCluster, cm corev1.ConfigMap) {
		t.Helper()
		_ = s.c.Delete(ctx, cm.DeepCopy())
		fresh := cm.DeepCopy()
		fresh.ResourceVersion = ""
		if err := s.c.Create(ctx, fresh); err != nil {
			t.Fatal(err)
		}
	}
	held := func(t *testing.T, s *sequenceTestCluster) *TopologyManager {
		t.Helper()
		b := s.lead(base.Add(time.Minute))
		if got, _ := b.FailoverRecordForSim(); got.LastFailoverTarget != "dc2" || got.Sequence != 2 {
			t.Fatalf("restored %+v, want dc2 #2: the record itself must not be lost with its watermark", got)
		}
		if b.PromotionWatermarkUnavailable() == "" {
			t.Fatal("no hold although the watermark cannot be read")
		}
		if b.promotionGtidExecuted != "" {
			t.Fatalf("restored the previous failover's watermark %q in place of the unreadable one", b.promotionGtidExecuted)
		}
		select {
		case ev := <-s.runner.recorder.(*record.FakeRecorder).Events:
			if !strings.Contains(ev, v1beta1.EventPromotionWatermarkUnavailable) {
				t.Fatalf("event %q", ev)
			}
		default:
			t.Fatal("no PromotionWatermarkUnavailable event")
		}
		return b
	}

	t.Run("deleted, then restored", func(t *testing.T) {
		s, cm := setup(t)
		if err := s.c.Delete(ctx, cm.DeepCopy()); err != nil {
			t.Fatal(err)
		}
		b := held(t, s)
		// Every candidate is refused, whatever it holds.
		pickTM, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true, gtidExecuted: watermark}, &mockMySQL{readOnly: true, gtidExecuted: watermark})
		pickTM.promotionWatermarkUnavailable = "gone"
		if winner := pickTM.pickFreshestCandidate(ctx, []string{"dc1", "dc2"}); winner != "" {
			t.Fatalf("picked %q while the last promotion's watermark is unknown", winner)
		}
		// The status write does not pair the new target with the old
		// failover's watermark.
		s.persist(b)
		if st, _ := s.copies(); st.LastFailoverTarget != "dc2" || st.PromotionGtidExecuted != "" {
			t.Fatalf("status = target %q with watermark %q; want dc2 without one", st.LastFailoverTarget, st.PromotionGtidExecuted)
		}
		// The annotation writer keeps the reference although it cannot read
		// what it names.
		b.flushFailoverState(ctx, true)
		if _, ok, err := failoverWatermarkRefFromAnnotations(s.group().Annotations); !ok || err != nil {
			t.Fatalf("the reference was dropped by a write that could not read it (ok=%t, err=%v)", ok, err)
		}
		// Still gone: still held.
		b.retryPromotionWatermark(ctx)
		if b.PromotionWatermarkUnavailable() == "" {
			t.Fatal("the hold ended without the watermark")
		}
		recreate(t, s, cm)
		b.retryPromotionWatermark(ctx)
		if b.PromotionWatermarkUnavailable() != "" || b.promotionGtidExecuted != watermark {
			t.Fatalf("after the ConfigMap came back: hold %q, %d-byte watermark", b.PromotionWatermarkUnavailable(), len(b.promotionGtidExecuted))
		}
		s.persist(b)
		if st, _ := s.copies(); st.PromotionGtidExecuted != watermark {
			t.Fatal("status did not take the watermark once it was readable")
		}
	})
	t.Run("holds other content", func(t *testing.T) {
		s, cm := setup(t)
		forged := cm.DeepCopy()
		payload, err := compressFailoverWatermark(largeGTIDSet(1800, 8))
		if err != nil {
			t.Fatal(err)
		}
		forged.BinaryData[failoverWatermarkDataKey] = payload
		recreate(t, s, *forged)
		held(t, s)
	})
	t.Run("owned by another incarnation", func(t *testing.T) {
		s, cm := setup(t)
		other := cm.DeepCopy()
		other.OwnerReferences[0].UID = "someone-else"
		recreate(t, s, *other)
		held(t, s)
	})
	t.Run("a malformed reference", func(t *testing.T) {
		s, _ := setup(t)
		fg := s.group()
		fg.Annotations[v1beta1.PromotionGtidExecutedRefAnnotation] = "garbage"
		if err := s.c.Update(ctx, fg); err != nil {
			t.Fatal(err)
		}
		held(t, s)
	})
	t.Run("a later promotion ends the hold", func(t *testing.T) {
		s, cm := setup(t)
		if err := s.c.Delete(ctx, cm.DeepCopy()); err != nil {
			t.Fatal(err)
		}
		b := held(t, s)
		b.recordFailover(ctx, b.clock.Now(), "dc1", opsUUIDA+":1-50")
		if b.PromotionWatermarkUnavailable() != "" || b.promotionGtidExecuted != opsUUIDA+":1-50" {
			t.Fatal("a recorded promotion did not replace the unreadable watermark")
		}
	})
	t.Run("given up by removing the reference", func(t *testing.T) {
		s, cm := setup(t)
		if err := s.c.Delete(ctx, cm.DeepCopy()); err != nil {
			t.Fatal(err)
		}
		b := held(t, s)
		fg := s.group()
		delete(fg.Annotations, v1beta1.PromotionGtidExecutedRefAnnotation)
		if err := s.c.Update(ctx, fg); err != nil {
			t.Fatal(err)
		}
		b.retryPromotionWatermark(ctx)
		if b.PromotionWatermarkUnavailable() != "" {
			t.Fatal("still held after the administrator removed the reference")
		}
	})
	t.Run("the API server fails the read", func(t *testing.T) {
		s, _ := setup(t)
		failing := interceptor.NewClient(s.c.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok {
					return apierrors.NewServiceUnavailable("etcd is busy")
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
		runner := &TopologyManagerRunner{client: failing, logger: testLogger(), recorder: record.NewFakeRecorder(8),
			managers: make(map[types.NamespacedName]*managedTopology)}
		tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		if err := runner.restoreFailoverStateFrom(ctx, tm, s.group(), s.nn); err == nil {
			t.Fatal("the manager started without the watermark although the read only failed")
		}
	})
}

// TestFailoverWatermark_ReadProof: every read of a watermark ConfigMap
// proves that the object is the group's own copy: immutable, labelled,
// controlled by this incarnation of the group, of the reference's length
// and digest. Nothing is remembered between reads, so an object that was
// deleted or replaced since the last read is not answered for.
func TestFailoverWatermark_ReadProof(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	rec := FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", PromotionGtidExecuted: largeGTIDSet(1800, 1), Sequence: 1}
	build := func(t *testing.T) (client.Client, *failoverWatermarkStore, failoverWatermarkRef, corev1.ConfigMap) {
		t.Helper()
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg.DeepCopy()).Build()
		store := newFailoverWatermarkStore(c, c)
		ref, err := store.Put(ctx, fg, rec)
		if err != nil {
			t.Fatal(err)
		}
		if set, err := store.Get(ctx, fg, ref); err != nil || set != rec.PromotionGtidExecuted {
			t.Fatalf("get = %d bytes, %v", len(set), err)
		}
		return c, store, ref, watermarkConfigMaps(t, c, fg.Namespace)[0]
	}
	replace := func(t *testing.T, c client.Client, cm corev1.ConfigMap, mutate func(*corev1.ConfigMap)) {
		t.Helper()
		if err := c.Delete(ctx, cm.DeepCopy()); err != nil {
			t.Fatal(err)
		}
		fresh := cm.DeepCopy()
		fresh.ResourceVersion = ""
		mutate(fresh)
		if err := c.Create(ctx, fresh); err != nil {
			t.Fatal(err)
		}
	}
	no, yes := false, true
	for name, mutate := range map[string]func(*corev1.ConfigMap){
		"not immutable":         func(cm *corev1.ConfigMap) { cm.Immutable = &no },
		"immutable unset":       func(cm *corev1.ConfigMap) { cm.Immutable = nil },
		"owned, not controlled": func(cm *corev1.ConfigMap) { cm.OwnerReferences[0].Controller = &no },
		"no owner":              func(cm *corev1.ConfigMap) { cm.OwnerReferences = nil },
		"another incarnation":   func(cm *corev1.ConfigMap) { cm.OwnerReferences[0].UID = "someone-else" },
		"controlled by another kind": func(cm *corev1.ConfigMap) {
			cm.OwnerReferences[0].Kind = "Deployment"
			cm.OwnerReferences[0].APIVersion = "apps/v1"
		},
		"a second, controlling owner": func(cm *corev1.ConfigMap) {
			cm.OwnerReferences[0].Controller = nil
			cm.OwnerReferences = append(cm.OwnerReferences, metav1.OwnerReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "x", UID: "y", Controller: &yes})
		},
		"not labelled":      func(cm *corev1.ConfigMap) { delete(cm.Labels, v1beta1.ResourceLabel) },
		"another uid label": func(cm *corev1.ConfigMap) { cm.Labels[v1beta1.FailoverGroupUIDLabel] = "someone-else" },
		"no payload":        func(cm *corev1.ConfigMap) { cm.BinaryData = nil },
	} {
		t.Run(name, func(t *testing.T) {
			c, store, ref, cm := build(t)
			replace(t, c, cm, mutate)
			if _, err := store.Get(ctx, fg, ref); !errors.Is(err, errFailoverWatermarkUnavailable) {
				t.Fatalf("get = %v, want errFailoverWatermarkUnavailable", err)
			}
			// The writer does not adopt it either.
			if _, err := store.Put(ctx, fg, rec); !errors.Is(err, errFailoverWatermarkConflict) {
				t.Fatalf("put = %v, want errFailoverWatermarkConflict", err)
			}
		})
	}
	t.Run("deleted after a successful read", func(t *testing.T) {
		c, store, ref, cm := build(t)
		if err := c.Delete(ctx, cm.DeepCopy()); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Get(ctx, fg, ref); !errors.Is(err, errFailoverWatermarkUnavailable) {
			t.Fatalf("get after the delete = %v: the store answered from memory", err)
		}
	})
	t.Run("the reference's length is checked on every read", func(t *testing.T) {
		_, store, ref, _ := build(t)
		wrong := ref
		wrong.Bytes++
		if _, err := store.Get(ctx, fg, wrong); !errors.Is(err, errFailoverWatermarkUnavailable) {
			t.Fatalf("get with another length = %v, want errFailoverWatermarkUnavailable", err)
		}
	})
	t.Run("a group without a UID proves nothing", func(t *testing.T) {
		_, store, ref, _ := build(t)
		anon := fg.DeepCopy()
		anon.UID = ""
		if _, err := store.Get(ctx, anon, ref); !errors.Is(err, errFailoverWatermarkUnavailable) {
			t.Fatalf("get = %v", err)
		}
		if _, err := store.Put(ctx, anon, rec); err == nil {
			t.Fatal("stored a watermark no group owns")
		}
	})
}

// TestFailoverStateRecorder_BoundToIncarnation (review P1 "a retired
// group's recorder can publish its watermark on the replacement group"):
// a manager's recorder belongs to one incarnation of the group. When the
// object of that name is another one, on the first read or on the read
// after a conflict, it writes nothing: no annotation on the new group and
// no ConfigMap owned by it.
func TestFailoverStateRecorder_BoundToIncarnation(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	rec := FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", PromotionGtidExecuted: largeGTIDSet(1800, 1), Sequence: 7}
	oldFG := newTestFG()
	oldFG.UID = "uid-a"
	nn := types.NamespacedName{Namespace: oldFG.Namespace, Name: oldFG.Name}
	recreate := func(t *testing.T, c client.Client) {
		t.Helper()
		var cur v1beta1.MysqlFailoverGroup
		if err := c.Get(ctx, nn, &cur); err != nil {
			t.Fatal(err)
		}
		if err := c.Delete(ctx, &cur); err != nil {
			t.Fatal(err)
		}
		fresh := newTestFG()
		fresh.UID = "uid-b"
		if err := c.Create(ctx, fresh); err != nil {
			t.Fatal(err)
		}
	}
	untouched := func(t *testing.T, c client.Client) {
		t.Helper()
		got := getFGByKey(t, c, nn)
		if got.UID != "uid-b" {
			t.Fatalf("setup: group uid %q", got.UID)
		}
		if owned := ownedFailoverAnnotations(got.Annotations); len(owned) != 0 {
			t.Fatalf("the old incarnation's record was written to the new group: %v", owned)
		}
		for _, cm := range watermarkConfigMaps(t, c, nn.Namespace) {
			if controlledByGroup(&cm, "uid-b") {
				t.Fatalf("ConfigMap %s holding the old incarnation's watermark is owned by the new group", cm.Name)
			}
		}
	}

	t.Run("replaced before the first read", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(oldFG.DeepCopy()).Build()
		w := NewAnnotationFailoverStateRecorderFor(c, c, nn, "uid-a", clock.NewFakeClock(at))
		recreate(t, c)
		if err := w.RecordFailoverState(ctx, rec); !errors.Is(err, errFailoverGroupReplaced) {
			t.Fatalf("err = %v, want errFailoverGroupReplaced", err)
		}
		untouched(t, c)
	})
	t.Run("replaced between the read and the patch", func(t *testing.T) {
		base := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(oldFG.DeepCopy()).Build()
		replaced := false
		c := interceptor.NewClient(base, interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*v1beta1.MysqlFailoverGroup); ok && !replaced {
					// The group is deleted and created again after the
					// recorder read it: its conditioned patch conflicts.
					replaced = true
					recreate(t, base)
					return apierrors.NewConflict(schema.GroupResource{Group: "shipstream.io", Resource: "mysqlfailovergroups"}, obj.GetName(),
						errors.New("the object has been modified"))
				}
				return cl.Patch(ctx, obj, patch, opts...)
			},
		})
		w := NewAnnotationFailoverStateRecorderFor(c, c, nn, "uid-a", clock.NewFakeClock(at))
		if err := w.RecordFailoverState(ctx, rec); !errors.Is(err, errFailoverGroupReplaced) {
			t.Fatalf("err = %v, want errFailoverGroupReplaced: the retry read the new group", err)
		}
		if !replaced {
			t.Fatal("setup: the patch was never attempted")
		}
		untouched(t, base)
		// The watermark the old incarnation stored before its patch is the
		// old incarnation's: the new group, promoted at the same set before
		// the garbage collector removed it, stores its own under another
		// name and reads its own back.
		nw := NewAnnotationFailoverStateRecorderFor(base, base, nn, "uid-b", clock.NewFakeClock(at))
		if err := nw.RecordFailoverState(ctx, rec); err != nil {
			t.Fatalf("the new group could not record the same set: %v", err)
		}
		cms := watermarkConfigMaps(t, base, nn.Namespace)
		if len(cms) != 2 || cms[0].Name == cms[1].Name {
			t.Fatalf("%d watermark ConfigMaps, want one per incarnation", len(cms))
		}
		view, err := newFailoverWatermarkStore(base, base).Resolve(ctx, getFGByKey(t, base, nn))
		if err != nil {
			t.Fatalf("the new group's reference does not resolve: %v", err)
		}
		if got, _ := FailoverRecordFromAnnotations(view.Annotations); got != rec {
			t.Fatal("the new group's record lost its watermark")
		}
	})
	t.Run("the runner binds the manager's recorder", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(oldFG.DeepCopy()).Build()
		runner := &TopologyManagerRunner{client: c, logger: testLogger(), recorder: record.NewFakeRecorder(8),
			managers: make(map[types.NamespacedName]*managedTopology)}
		tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		runner.restoreFailoverState(tm, getFGByKey(t, c, nn), nn)
		recreate(t, c)
		tm.recordFailover(ctx, tm.clock.Now(), "dc2", largeGTIDSet(1800, 1))
		untouched(t, c)
		if !tm.failoverStateDirty {
			t.Fatal("the refused write was taken for written")
		}
	})
}

// TestRecordCarriesWatermark: the planned failover recognises its own
// record by its fenced set also when the out-of-band record names the set
// by reference, without reading the ConfigMap. That is identity only: the
// run's durable-record proof wants the set itself (review P1 "the planned
// failover can finish through a dangling watermark reference").
func TestRecordCarriesWatermark(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	set := largeGTIDSet(1800, 1)
	rec := FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", PromotionGtidExecuted: set, Sequence: 4}
	ann, err := FailoverRecordAnnotations(rec)
	if err != nil {
		t.Fatal(err)
	}
	fg := newTestFG()
	fg.Annotations = ann
	selected, _, _ := EffectiveFailoverRecord(fg, at)
	if !selected.sameEvent(rec) || selected.PromotionGtidExecuted != "" {
		t.Fatalf("setup: selected %+v", selected)
	}
	if got := recordCarriesWatermark(fg, selected, set); got != watermarkSame {
		t.Fatalf("own set by reference = %d, want watermarkSame", got)
	}
	if got := recordCarriesWatermark(fg, selected, largeGTIDSet(1800, 2)); got != watermarkOther {
		t.Fatalf("another set by reference = %d, want watermarkOther", got)
	}
	bare := fg.DeepCopy()
	delete(bare.Annotations, v1beta1.PromotionGtidExecutedRefAnnotation)
	if got := recordCarriesWatermark(bare, selected, set); got != watermarkNone {
		t.Fatalf("no watermark = %d, want watermarkNone", got)
	}
	confirmed := metav1.NewTime(at)
	pf := &v1beta1.PlannedFailoverStatus{RunID: "run-1", TargetSite: "dc2", SourceSite: "dc1",
		Fence:     &v1beta1.PlannedFailoverFenceRecord{GtidSet: &set},
		Promotion: &v1beta1.PlannedFailoverPromotionRecord{IntentTime: metav1.NewTime(at.Add(-time.Second)), ConfirmationTime: &confirmed}}
	if !ownFailoverRecord(fg, selected, pf) {
		t.Fatal("the run does not recognise its own record by the reference")
	}
	// A matching reference alone is not a durable watermark: nothing says
	// an object holds the set.
	if runRecordDurable(fg, pf, at, at) {
		t.Fatal("a reference with a matching digest was counted as a durable watermark without its payload")
	}
	// Read from the ConfigMap, it is.
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg.DeepCopy()).Build()
	store := newFailoverWatermarkStore(c, c)
	if _, err := store.Put(ctx, fg, rec); err != nil {
		t.Fatal(err)
	}
	view, err := store.Resolve(ctx, fg)
	if err != nil {
		t.Fatal(err)
	}
	if !runRecordDurable(view, pf, at, at) {
		t.Fatal("a run's record whose watermark was read from its ConfigMap is not counted as durable")
	}
	// So is the set in status beside the same event, whatever the
	// reference names.
	inStatus := fg.DeepCopy()
	inStatus.Status.SetLastFailover(&confirmed, "dc2", set)
	if !runRecordDurable(inStatus, pf, at, at) {
		t.Fatal("the same event's status copy with the set is not counted as durable")
	}
	otherEvent := fg.DeepCopy()
	earlier := metav1.NewTime(at.Add(-time.Hour))
	otherEvent.Status.SetLastFailover(&earlier, "dc2", set)
	if runRecordDurable(otherEvent, pf, at, at) {
		t.Fatal("another event's status copy was counted as the run's durable watermark")
	}
	other := largeGTIDSet(1800, 2)
	pf.Fence.GtidSet = &other
	if runRecordDurable(view, pf, at, at) || !plannedRecordWatermarkMismatch(fg, pf, time.Time{}, at) {
		t.Fatal("another run's record was taken for this run's by its reference")
	}
}

// The all-read-only recovery path bypasses candidate selection. It must
// independently honor the hold even if the former primary looks freshest.
func TestPrimaryReassert_MissingPromotionWatermark(t *testing.T) {
	ctx := context.Background()
	target := &mockMySQL{readOnly: true, gtidExecuted: opsUUIDA + ":1-10"}
	peer := &mockMySQL{readOnly: true, gtidExecuted: opsUUIDA + ":1-8"}
	tm, _, _ := newTestTopologyManager(target, peer)
	setWedgedTopology(tm, "dc1")
	tm.promotionWatermarkUnavailable = "missing ConfigMap"
	if tm.checkPrimaryReassert(ctx) {
		t.Fatal("reasserted the primary without its promotion watermark")
	}
	if ro, err := target.CheckReadOnly(ctx); err != nil || !ro {
		t.Fatalf("fenced target read_only=%v err=%v", ro, err)
	}
	tm.promotionGtidExecuted = opsUUIDA + ":1-9"
	tm.promotionWatermarkUnavailable = ""
	if !tm.checkPrimaryReassert(ctx) {
		t.Fatal("expected reassertion once the watermark is available")
	}
}
