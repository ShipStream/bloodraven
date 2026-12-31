//go:build envtest

package envtest

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
)

// envLargeGTIDSet is a GTID set of n server UUIDs, about 46 bytes each.
func envLargeGTIDSet(n, salt int) string {
	parts := make([]string, 0, n)
	for i := range n {
		parts = append(parts, fmt.Sprintf("%08x-0000-0000-0000-%012x:1-%d", i+1, salt, i+2))
	}
	return strings.Join(parts, ",")
}

func failoverWatermarkConfigMaps(t *testing.T, c client.Client, ns string) []corev1.ConfigMap {
	t.Helper()
	var list corev1.ConfigMapList
	if err := c.List(ctx, &list, client.InNamespace(ns), client.MatchingLabels{v1beta1.ResourceLabel: "failover-watermark"}); err != nil {
		t.Fatal(err)
	}
	return list.Items
}

// The out-of-band failover record of a promotion whose watermark is larger
// than every annotation of an object may be together (256 KiB), against a
// real API server: the watermark goes to an immutable ConfigMap the group
// controls, the annotations name it, and a reader gets the whole set back.
// The API server enforces the immutability the reference relies on. The
// operator deletes no watermark ConfigMap: the garbage collector removes
// them with the group (envtest runs none, so they simply stay here).
func TestEnvtest_FailoverWatermarkConfigMap(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "failover-watermark-"}}
	if err := k8sClient.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	fg := newTestFG(ns.Name)
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatal(err)
	}
	nn := types.NamespacedName{Namespace: ns.Name, Name: fg.Name}
	rec := controller.NewAnnotationFailoverStateRecorder(k8sClient, k8sClient, nn)
	at := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)

	set := envLargeGTIDSet(7000, 1)
	if len(set) <= 256<<10 {
		t.Fatalf("setup: the set is %d bytes, not above the 256 KiB an object's annotations may hold", len(set))
	}
	first := controller.FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", PromotionGtidExecuted: set, Sequence: 1}
	if err := rec.RecordFailoverState(ctx, first); err != nil {
		t.Fatalf("record a promotion with a %d-byte watermark: %v", len(set), err)
	}
	var stored v1beta1.MysqlFailoverGroup
	if err := k8sClient.Get(ctx, nn, &stored); err != nil {
		t.Fatal(err)
	}
	if _, inline := stored.Annotations[v1beta1.PromotionGtidExecutedAnnotation]; inline {
		t.Fatal("the watermark was written inline")
	}
	view, err := controller.ResolveFailoverWatermark(ctx, k8sClient, k8sClient, &stored)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	got, err := controller.FailoverRecordFromAnnotations(view.Annotations)
	if err != nil || got != first {
		t.Fatalf("resolved record: %v, %d-byte watermark, sequence %d; want the recorded one", err, len(got.PromotionGtidExecuted), got.Sequence)
	}
	effective, fromAnnotations, err := controller.EffectiveFailoverRecord(view, time.Now())
	if err != nil || !fromAnnotations || effective != first {
		t.Fatalf("effective record = %v (from annotations %t), %v", effective.LastFailoverTarget, fromAnnotations, err)
	}

	name, ok := controller.FailoverWatermarkConfigMapName(&stored)
	if !ok {
		t.Fatal("the annotations name no watermark ConfigMap")
	}
	var cm corev1.ConfigMap
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: name}, &cm); err != nil {
		t.Fatal(err)
	}
	if len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].UID != stored.UID || cm.OwnerReferences[0].Controller == nil || !*cm.OwnerReferences[0].Controller {
		t.Fatalf("owner references %+v, want the group as controller", cm.OwnerReferences)
	}
	// Nobody can swap the set under the reference: the API server refuses.
	cm.BinaryData["promotion-gtid-executed.gz"] = []byte("other")
	if err := k8sClient.Update(ctx, &cm); !apierrors.IsInvalid(err) {
		t.Fatalf("update of the watermark ConfigMap = %v, want it refused as immutable", err)
	}

	// The same record again is a no-op; a newer one is another object and
	// the first stays; a clear removes the annotations only.
	rv := stored.ResourceVersion
	if err := rec.RecordFailoverState(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(ctx, nn, &stored); err != nil || stored.ResourceVersion != rv {
		t.Fatalf("recording the stored record again changed the group (%v)", err)
	}
	second := controller.FailoverRecord{LastFailover: at.Add(time.Minute), LastFailoverTarget: "dc1", PromotionGtidExecuted: envLargeGTIDSet(7000, 2), Sequence: 2}
	if err := rec.RecordFailoverState(ctx, second); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(ctx, nn, &stored); err != nil {
		t.Fatal(err)
	}
	newName, _ := controller.FailoverWatermarkConfigMapName(&stored)
	if cms := failoverWatermarkConfigMaps(t, k8sClient, ns.Name); len(cms) != 2 || newName == name {
		t.Fatalf("%d watermark ConfigMaps after a newer record, want the replaced one kept beside %s", len(cms), newName)
	}
	// A record of the first set again names the object written for it,
	// which is still there: a delete of it could have raced this write.
	third := controller.FailoverRecord{LastFailover: at.Add(2 * time.Minute), LastFailoverTarget: "dc2", PromotionGtidExecuted: set, Sequence: 3}
	if err := rec.RecordFailoverState(ctx, third); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(ctx, nn, &stored); err != nil {
		t.Fatal(err)
	}
	if reused, _ := controller.FailoverWatermarkConfigMapName(&stored); reused != name {
		t.Fatalf("the same set is named %s, want the object stored for it before (%s)", reused, name)
	}
	if view, err := controller.ResolveFailoverWatermark(ctx, k8sClient, k8sClient, &stored); err != nil {
		t.Fatalf("resolve a reused watermark object: %v", err)
	} else if got, _ := controller.FailoverRecordFromAnnotations(view.Annotations); got != third {
		t.Fatal("the reused watermark object did not give the record back")
	}
	secondName := newName
	newName = name
	// A deleted ConfigMap is a watermark that is unknown, not absent.
	if err := k8sClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: newName}}); err != nil {
		t.Fatal(err)
	}
	if _, err := controller.ResolveFailoverWatermark(ctx, k8sClient, k8sClient, &stored); !controller.IsFailoverWatermarkUnavailable(err) {
		t.Fatalf("resolve without the ConfigMap = %v, want it reported unavailable", err)
	}
	if err := controller.ClearFailoverState(ctx, k8sClient, nn); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(ctx, nn, &stored); err != nil {
		t.Fatal(err)
	}
	if _, has := stored.Annotations[v1beta1.PromotionGtidExecutedRefAnnotation]; has {
		t.Fatal("a clear left the reference")
	}
	if n := len(failoverWatermarkConfigMaps(t, k8sClient, ns.Name)); n != 1 {
		t.Fatalf("%d watermark ConfigMaps after the clear, want the one this test did not delete itself", n)
	}

	// The group is deleted and created again under its name before the
	// garbage collector has removed the old incarnation's objects. The old
	// incarnation's recorder writes nothing to the new group, and the new
	// group stores the same set in an object of its own.
	oldUID := stored.UID
	bound := controller.NewAnnotationFailoverStateRecorderFor(k8sClient, k8sClient, nn, oldUID, clock.RealClock{})
	if err := k8sClient.Delete(ctx, &stored); err != nil {
		t.Fatal(err)
	}
	fresh := newTestFG(ns.Name)
	if err := k8sClient.Create(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	// The set of the second record: the old incarnation's object for it
	// (secondName) still exists.
	late := controller.FailoverRecord{LastFailover: at.Add(3 * time.Minute), LastFailoverTarget: "dc1",
		PromotionGtidExecuted: second.PromotionGtidExecuted, Sequence: 4}
	if err := bound.RecordFailoverState(ctx, late); err == nil {
		t.Fatal("the recorder of a deleted group wrote its record to the group created again under its name")
	}
	if err := k8sClient.Get(ctx, nn, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.UID == oldUID {
		t.Fatal("setup: the group was not created again")
	}
	if _, has := stored.Annotations[v1beta1.LastFailoverAnnotation]; has {
		t.Fatalf("the new group carries the old incarnation's failover record: %v", stored.Annotations)
	}
	for _, cm := range failoverWatermarkConfigMaps(t, k8sClient, ns.Name) {
		if len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].UID != oldUID {
			t.Fatalf("ConfigMap %s is owned by %+v after the refused write, want only the old incarnation's objects", cm.Name, cm.OwnerReferences)
		}
	}
	own := controller.NewAnnotationFailoverStateRecorderFor(k8sClient, k8sClient, nn, stored.UID, clock.RealClock{})
	if err := own.RecordFailoverState(ctx, late); err != nil {
		t.Fatalf("the new group could not record the set its predecessor's ConfigMap still holds: %v", err)
	}
	if err := k8sClient.Get(ctx, nn, &stored); err != nil {
		t.Fatal(err)
	}
	ownName, _ := controller.FailoverWatermarkConfigMapName(&stored)
	if ownName == secondName {
		t.Fatal("the new incarnation's watermark object has its predecessor's name")
	}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: secondName}, &corev1.ConfigMap{}); err != nil {
		t.Fatalf("setup: the old incarnation's object for the same set is gone: %v", err)
	}
	view, err = controller.ResolveFailoverWatermark(ctx, k8sClient, k8sClient, &stored)
	if err != nil {
		t.Fatalf("resolve the new incarnation's watermark: %v", err)
	}
	if got, _ := controller.FailoverRecordFromAnnotations(view.Annotations); got != late {
		t.Fatal("the new incarnation's record lost its watermark")
	}
}

// Dragonfly promotion records written at once by several writers each get
// a number of their own: the status patch is conditioned on the
// resourceVersion it read, which the API server enforces on the status
// subresource, and a writer that loses reads the stored number again.
func TestEnvtest_DragonflyPromotionSequenceIsConditioned(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "df-promotion-seq-"}}
	if err := k8sClient.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	fg := newTestFG(ns.Name)
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatal(err)
	}
	nn := types.NamespacedName{Namespace: ns.Name, Name: fg.Name}

	const writers = 5
	var wg sync.WaitGroup
	seqs := make([]int64, writers)
	errs := make([]error, writers)
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Each writer's clock reads something else; none of it orders
			// the records.
			when := metav1.NewTime(time.Now().Add(time.Duration(writers-i) * time.Minute))
			ref, err := controller.RecordDragonflyPromotion(ctx, k8sClient, k8sClient, nn, []string{"dc1", "dc2"}[i%2], when, true)
			seqs[i], errs[i] = ref.Sequence, err
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("writer %d: %v", i, err)
		}
	}
	sort.Slice(seqs, func(a, b int) bool { return seqs[a] < seqs[b] })
	for i, n := range seqs {
		if n != int64(i+1) {
			t.Fatalf("numbers given = %v, want 1..%d each once", seqs, writers)
		}
	}
	var stored v1beta1.MysqlFailoverGroup
	if err := k8sClient.Get(ctx, nn, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Dragonfly == nil || stored.Status.Dragonfly.LastPromotionSequence != writers {
		t.Fatalf("status.dragonfly = %+v, want lastPromotionSequence %d", stored.Status.Dragonfly, writers)
	}

	// The baselines a snapshot upgrade and a planned takeover record are
	// accepted and returned by the API server.
	base := v1beta1.DragonflyPromotionRef{Sequence: writers, Time: stored.Status.Dragonfly.LastPromotionTime, Target: stored.Status.Dragonfly.LastPromotionTarget}
	start := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	stored.Status.Dragonfly.Upgrade = &v1beta1.DragonflyUpgradeStatus{Phase: v1beta1.DragonflyUpgradePhasePending, StartTime: &start,
		PromotionBaseline: base.DeepCopy()}
	if err := k8sClient.Status().Update(ctx, &stored); err != nil {
		t.Fatalf("status with an upgrade's promotionBaseline: %v", err)
	}
	if err := k8sClient.Get(ctx, nn, &stored); err != nil {
		t.Fatal(err)
	}
	if got := stored.Status.Dragonfly.Upgrade.PromotionBaseline; got == nil || got.Sequence != writers || got.Target != base.Target {
		t.Fatalf("stored promotionBaseline = %+v", got)
	}
}

// A group whose records the published v1.7.0 wrote (a failover record and
// a Dragonfly promotion record without numbers, the watermark inline),
// after this build's CRDs are applied over them: the unnumbered records
// stay valid and are ordered by time, the first records this build writes
// are numbered, a large watermark goes to the ConfigMap, and a write by an
// operator that knows only v1.7.0's keys (a rollback) is still the newer
// record, with the reference it left behind out of use.
func TestEnvtest_FailoverRecordOrderingAfterUpgradeFromV170(t *testing.T) {
	e := startUpgradeEnv(t, "crd-v1.7.0")
	ns := e.namespace("failover-ordering")
	v170Fixtures(e, ns)
	fixture := loadObject(t, filepath.Join("..", "fixtures", "v1alpha1", "mysqlfailovergroup.yaml"))
	e.applyBuildCRDs()
	c := e.admin
	nn := types.NamespacedName{Namespace: ns, Name: fixture.GetName()}
	group := func() *v1beta1.MysqlFailoverGroup {
		t.Helper()
		var fg v1beta1.MysqlFailoverGroup
		if err := c.Get(ctx, nn, &fg); err != nil {
			t.Fatal(err)
		}
		return &fg
	}

	// What v1.7.0 stored reads as an unnumbered record with its watermark.
	fg := group()
	old, _, err := controller.EffectiveFailoverRecord(fg, time.Now())
	if err != nil || old.LastFailoverTarget != "iad" || old.Sequence != 0 || old.PromotionGtidExecuted == "" {
		t.Fatalf("v1.7.0 record = %+v, %v; want iad, unnumbered, with its watermark", old, err)
	}
	if floor := controller.FailoverSequenceFloor(fg); floor != 0 {
		t.Fatalf("sequence floor of a v1.7.0 group = %d", floor)
	}
	if df := fg.Status.Dragonfly; df == nil || df.LastPromotionTarget != "iad" || df.LastPromotionSequence != 0 {
		t.Fatalf("v1.7.0 status.dragonfly = %+v", fg.Status.Dragonfly)
	}

	// The first Dragonfly promotion this build records is number 1.
	ref, err := controller.RecordDragonflyPromotion(ctx, c, c, nn, "pdx", metav1.Now(), true)
	if err != nil || ref.Sequence != 1 {
		t.Fatalf("first promotion record after the upgrade = %+v, %v", ref, err)
	}
	if df := group().Status.Dragonfly; df.LastPromotionSequence != 1 || df.ActiveSite != "pdx" {
		t.Fatalf("status.dragonfly after the record = %+v", df)
	}

	// The first failover this build records is numbered and, with a large
	// watermark, uses the ConfigMap. It is stamped before v1.7.0's record
	// (this leader's clock runs behind): its number does not help against
	// an unnumbered record, so it is recorded only once it is later by
	// time, which is the documented order for a record without a number.
	rec := controller.NewAnnotationFailoverStateRecorder(c, c, nn)
	behind := controller.FailoverRecord{LastFailover: old.LastFailover.Add(-time.Minute), LastFailoverTarget: "pdx",
		PromotionGtidExecuted: envLargeGTIDSet(1800, 1), Sequence: 1}
	if err := rec.RecordFailoverState(ctx, behind); err != nil {
		t.Fatal(err)
	}
	if got, _ := controller.FailoverRecordFromAnnotations(group().Annotations); got.LastFailoverTarget != "iad" {
		t.Fatalf("a numbered record stamped before an unnumbered one replaced it: %+v", got)
	}
	first := behind
	first.LastFailover = old.LastFailover.Add(time.Minute)
	if err := rec.RecordFailoverState(ctx, first); err != nil {
		t.Fatal(err)
	}
	fg = group()
	view, err := controller.ResolveFailoverWatermark(ctx, c, c, fg)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := controller.FailoverRecordFromAnnotations(view.Annotations); got != first {
		t.Fatalf("record after the upgrade: target %q, #%d, %d-byte watermark", got.LastFailoverTarget, got.Sequence, len(got.PromotionGtidExecuted))
	}
	if _, inline := fg.Annotations[v1beta1.PromotionGtidExecutedAnnotation]; inline || len(failoverWatermarkConfigMaps(t, c, ns)) != 1 {
		t.Fatal("the large watermark is not in its ConfigMap")
	}
	if floor := controller.FailoverSequenceFloor(fg); floor != 1 {
		t.Fatalf("sequence floor = %d, want 1", floor)
	}

	// A rollback: v1.7.0 leads again and records a failover. It rewrites
	// the four keys it knows and leaves the sequence and the reference.
	rolledBack := first.LastFailover.Add(time.Minute)
	patch := client.MergeFrom(fg.DeepCopy())
	fg.Annotations[v1beta1.LastFailoverAnnotation] = rolledBack.UTC().Format(time.RFC3339)
	fg.Annotations[v1beta1.LastFailoverTargetAnnotation] = "iad"
	fg.Annotations[v1beta1.PromotionGtidExecutedAnnotation] = "f792da05-e215-11f1-b2b4-eea4c82fa102:1-99"
	fg.Annotations[v1beta1.PromotionGtidExecutedForAnnotation] = rolledBack.UTC().Format(time.RFC3339) + " iad"
	if err := c.Patch(ctx, fg, patch); err != nil {
		t.Fatal(err)
	}
	fg = group()
	view, err = controller.ResolveFailoverWatermark(ctx, c, c, fg)
	if err != nil || view != fg {
		t.Fatalf("a reference bound to the replaced event was resolved (%v)", err)
	}
	got, err := controller.FailoverRecordFromAnnotations(fg.Annotations)
	if err != nil || got.LastFailoverTarget != "iad" || got.Sequence != 0 || got.PromotionGtidExecuted != "f792da05-e215-11f1-b2b4-eea4c82fa102:1-99" {
		t.Fatalf("record after the rollback's write = %+v, %v; want its event, unnumbered, with its own watermark", got, err)
	}
	if floor := controller.FailoverSequenceFloor(fg); floor != 1 {
		t.Fatalf("the number this build gave no longer counts toward the next (floor %d)", floor)
	}

	// This build leads again: number 2. The reference goes; the ConfigMap
	// nothing names any more stays until the group is deleted.
	second := controller.FailoverRecord{LastFailover: rolledBack.Add(time.Minute), LastFailoverTarget: "pdx",
		PromotionGtidExecuted: "f792da05-e215-11f1-b2b4-eea4c82fa102:1-120", Sequence: 2}
	if err := rec.RecordFailoverState(ctx, second); err != nil {
		t.Fatal(err)
	}
	fg = group()
	if got, _ := controller.FailoverRecordFromAnnotations(fg.Annotations); got != second {
		t.Fatalf("record = %+v, want %+v", got, second)
	}
	if _, has := fg.Annotations[v1beta1.PromotionGtidExecutedRefAnnotation]; has {
		t.Fatal("the reference the rollback left outlived the next record")
	}
	if n := len(failoverWatermarkConfigMaps(t, c, ns)); n != 1 {
		t.Fatalf("%d watermark ConfigMaps, want the unreferenced one kept: no write deletes one", n)
	}
}

// The last-writer record against a real API server: it lands with the failover
// record of a promotion, a re-assert replaces it alone, and a process whose
// copy is stale does not put its own back while its failover is still
// recorded.
func TestEnvtest_LastWriterRecord(t *testing.T) {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "last-writer-"}}
	if err := k8sClient.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	fg := newTestFG(ns.Name)
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatal(err)
	}
	nn := types.NamespacedName{Namespace: ns.Name, Name: fg.Name}
	rec, ok := controller.NewAnnotationFailoverStateRecorder(k8sClient, k8sClient, nn).(controller.LastWriterRecorder)
	if !ok {
		t.Fatal("the annotation recorder stores no last-writer record")
	}
	at := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	promotion := func(seq int64) controller.FailoverRecord {
		return controller.FailoverRecord{LastFailover: at.Add(time.Duration(seq) * time.Minute), LastFailoverTarget: "dc2",
			PromotionGtidExecuted: envLargeGTIDSet(3, int(seq)), Sequence: seq}
	}
	grant := fmt.Sprintf(`{"v":1,"groupUID":%q,"generation":1,"site":"dc1","pods":[{"pod":"a"}],"grants":[{"site":"dc2","pod":"b","at":%q,"by":"handoff"}]}`, fg.UID, at.Format(time.RFC3339))
	settled := fmt.Sprintf(`{"v":1,"groupUID":%q,"generation":2,"site":"dc2","pods":[{"pod":"b"}]}`, fg.UID)
	for _, tc := range []struct {
		name       string
		rec        controller.FailoverRecord
		write      controller.LastWriterWrite
		refused    bool
		wantWriter string
		wantRec    controller.FailoverRecord
	}{
		{name: "write ahead", write: controller.LastWriterWrite{Value: grant}, wantWriter: grant},
		{name: "settlement", rec: promotion(1), write: controller.LastWriterWrite{Value: settled, Accept: []string{grant}}, wantWriter: settled, wantRec: promotion(1)},
		{name: "a re-assert", write: controller.LastWriterWrite{Value: "w2", Accept: []string{settled}}, wantWriter: "w2", wantRec: promotion(1)},
		{name: "a stale re-assert", write: controller.LastWriterWrite{Value: "w3", Accept: []string{settled}}, refused: true,
			wantWriter: "w2", wantRec: promotion(1)},
		{name: "a promotion of a stale process", rec: promotion(2), write: controller.LastWriterWrite{Value: "w3", Accept: []string{settled}}, refused: true,
			wantWriter: "w2", wantRec: promotion(2)},
	} {
		werr, rerr := rec.RecordLastWriter(ctx, tc.rec, tc.write)
		if rerr != nil {
			t.Fatalf("%s: failover record: %v", tc.name, rerr)
		}
		if (werr != nil) != tc.refused {
			t.Fatalf("%s: last-writer record: %v, want refused=%t", tc.name, werr, tc.refused)
		}
		var stored v1beta1.MysqlFailoverGroup
		if err := k8sClient.Get(ctx, nn, &stored); err != nil {
			t.Fatal(err)
		}
		got, err := controller.FailoverRecordFromAnnotations(stored.Annotations)
		if err != nil {
			t.Fatal(err)
		}
		grants := controller.LastWriterGrants(&stored)
		if tc.wantWriter == grant {
			if len(grants) != 1 || grants[0].Site != "dc2" || grants[0].Pod != "b" || !grants[0].At.Equal(at) {
				t.Fatalf("grant round trip: %+v", grants)
			}
		} else if len(grants) > 0 {
			t.Fatalf("grant survived settlement: %+v", grants)
		}
		if w := stored.Annotations[v1beta1.LastWriterAnnotation]; w != tc.wantWriter || got != tc.wantRec {
			t.Fatalf("%s: stored %q with failover %d to %q, want %q with %d", tc.name, w, got.Sequence, got.LastFailoverTarget, tc.wantWriter, tc.wantRec.Sequence)
		}
	}
}
