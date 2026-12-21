package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func keptBackup(b v1beta1.MysqlBackup) *v1beta1.MysqlBackup {
	b.Spec.RetentionPolicy = v1beta1.BackupRetentionPolicyKeep
	return &b
}

func keptPastRetention(t *testing.T, c client.Client, name string) *metav1.Condition {
	t.Helper()
	var b v1beta1.MysqlBackup
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: name}, &b); err != nil {
		t.Fatalf("get %s: %v", name, err)
	}
	return apiMeta.FindStatusCondition(b.Status.Conditions, v1beta1.ConditionKeptPastRetention)
}

// TestPruneRetention_KeepExemptsBackups pins #353: a backup whose
// retentionPolicy is Keep is never deleted, takes no keepLast or
// keepFailed slot, and carries KeptPastRetention saying whether retention
// would delete it without the Keep. The Event is recorded once, when the
// condition turns True, and a pass that changes nothing writes nothing.
func TestPruneRetention_KeepExemptsBackups(t *testing.T) {
	now := time.Now()
	h, d := time.Hour, 24*time.Hour
	at := func(age time.Duration) metav1.Time { return metav1.NewTime(now.Add(-age)) }
	fg := fgWithBackup()
	fg.Spec.Backup.Profiles[0].Retention = v1beta1.BackupRetention{KeepLast: 2, KeepFailed: new(int32(0))}
	const profile = "nightly-s3"
	s00 := succeededBackup("s-00", "ns", fg.Name, profile, at(h))
	s01 := keptBackup(succeededBackup("s-01", "ns", fg.Name, profile, at(2*h)))
	s01.Status.PITRArchiveID = "ar1-aaaaaaaaaaaaaaaaaaaaaaaaaa"
	s02 := succeededBackup("s-02", "ns", fg.Name, profile, at(3*h))
	s03 := succeededBackup("s-03", "ns", fg.Name, profile, at(4*h))
	s04 := keptBackup(succeededBackup("s-04", "ns", fg.Name, profile, at(30*d)))
	s04.Status.PITRArchiveID = "ar1-aaaaaaaaaaaaaaaaaaaaaaaaaa"
	f00 := keptBackup(failedBackup("f-00", fg.Name, profile, at(h)))
	f01 := failedBackup("f-01", fg.Name, profile, at(2*h))
	r, c := newBackupReconciler(t, fg, &s00, s01, &s02, &s03, s04, f00, &f01)
	rec := r.Recorder.(*record.FakeRecorder)

	trigger := s00
	if _, err := r.pruneRetention(context.Background(), &trigger); err != nil {
		t.Fatalf("pruneRetention: %v", err)
	}
	// keepLast 2 keeps the two newest backups under the profile's
	// retention (s-00, s-02): s-01 does not take a slot from s-02.
	assertEqualSet(t, listBackupNames(t, r), []string{"s-00", "s-01", "s-02", "s-04", "f-00"})

	for _, tc := range []struct {
		name   string
		status metav1.ConditionStatus
		reason string
		text   string
	}{
		{"s-01", metav1.ConditionFalse, v1beta1.ReasonWithinRetention, `the retention of profile "nightly-s3" (keepLast 2) keeps this backup as well`},
		// The binlog note is on both branches: the cutoff ignores a kept
		// backup whatever the condition says.
		{"s-01", metav1.ConditionFalse, v1beta1.ReasonWithinRetention, "Keep does not hold the binary logs written after this backup"},
		{"s-04", metav1.ConditionTrue, v1beta1.ReasonRetentionPolicyKeep, "Keep does not hold the binary logs written after this backup"},
		{"f-00", metav1.ConditionTrue, v1beta1.ReasonRetentionPolicyKeep, `the retention of profile "nightly-s3" (keepFailed 0) would delete this backup`},
	} {
		cond := keptPastRetention(t, c, tc.name)
		if cond == nil || cond.Status != tc.status || cond.Reason != tc.reason || !strings.Contains(cond.Message, tc.text) {
			t.Errorf("%s: KeptPastRetention = %+v, want %s/%s containing %q", tc.name, cond, tc.status, tc.reason, tc.text)
		}
	}
	for _, name := range []string{"s-00", "s-02"} {
		if cond := keptPastRetention(t, c, name); cond != nil {
			t.Errorf("%s: KeptPastRetention on a backup under the profile's retention: %+v", name, cond)
		}
	}
	events := drainEventReasons(rec)
	if len(events) != 2 {
		t.Fatalf("events = %q, want one KeptPastRetention each for s-04 and f-00", events)
	}
	for _, reason := range events {
		if reason != v1beta1.EventKeptPastRetention {
			t.Errorf("event reason %q, want %s", reason, v1beta1.EventKeptPastRetention)
		}
	}

	var before v1beta1.MysqlBackup
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "s-04"}, &before); err != nil {
		t.Fatal(err)
	}
	if _, err := r.pruneRetention(context.Background(), &trigger); err != nil {
		t.Fatalf("second pruneRetention: %v", err)
	}
	var after v1beta1.MysqlBackup
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "s-04"}, &after); err != nil {
		t.Fatal(err)
	}
	if after.ResourceVersion != before.ResourceVersion {
		t.Errorf("a pass that changed nothing wrote s-04 (resourceVersion %s -> %s)", before.ResourceVersion, after.ResourceVersion)
	}
	if events := drainEventReasons(rec); len(events) != 0 {
		t.Errorf("a pass that changed nothing recorded %q", events)
	}
}

// TestPruneRetention_ReleasedKeepRanksByCompletion pins how a backup whose
// Keep is removed comes back under retention: ranked by its completion
// time, so one outside the profile's retention is deleted at the next pass
// and one inside it stays and loses KeptPastRetention.
func TestPruneRetention_ReleasedKeepRanksByCompletion(t *testing.T) {
	now := time.Now()
	d := 24 * time.Hour
	at := func(age time.Duration) metav1.Time { return metav1.NewTime(now.Add(-age)) }
	for _, tc := range []struct {
		name    string
		age     time.Duration
		deleted bool
	}{
		{name: "outside the retention", age: 30 * d, deleted: true},
		{name: "inside keepWithinDays", age: 2 * d},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := fgWithBackup()
			fg.Spec.Backup.Profiles[0].Retention = v1beta1.BackupRetention{KeepLast: 1, KeepWithinDays: new(int32(7))}
			newest := succeededBackup("newest", "ns", fg.Name, "nightly-s3", at(time.Hour))
			held := keptBackup(succeededBackup("held", "ns", fg.Name, "nightly-s3", at(tc.age)))
			r, c := newBackupReconciler(t, fg, &newest, held)
			if _, err := r.pruneRetention(context.Background(), &newest); err != nil {
				t.Fatal(err)
			}
			if cond := keptPastRetention(t, c, "held"); cond == nil {
				t.Fatal("no KeptPastRetention on the kept backup")
			}

			var b v1beta1.MysqlBackup
			if err := c.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "held"}, &b); err != nil {
				t.Fatal(err)
			}
			b.Spec.RetentionPolicy = v1beta1.BackupRetentionPolicyProfile
			if err := c.Update(context.Background(), &b); err != nil {
				t.Fatal(err)
			}
			if _, err := r.pruneRetention(context.Background(), &b); err != nil {
				t.Fatal(err)
			}
			if tc.deleted {
				assertEqualSet(t, listBackupNames(t, r), []string{"newest"})
				return
			}
			assertEqualSet(t, listBackupNames(t, r), []string{"newest", "held"})
			if cond := keptPastRetention(t, c, "held"); cond != nil {
				t.Errorf("KeptPastRetention kept after the release: %+v", cond)
			}
		})
	}
}

// TestPruneRetention_KeepSetAfterCachedListWins: retention ranks from the
// cache, which can predate a Keep. Each victim is read again from the API
// server, so a Keep the cache has not seen yet still stops its deletion,
// for a successful and a failed backup alike.
func TestPruneRetention_KeepSetAfterCachedListWins(t *testing.T) {
	now := time.Now()
	at := func(age time.Duration) metav1.Time { return metav1.NewTime(now.Add(-age)) }
	fg := fgWithBackup()
	fg.Spec.Backup.Profiles[0].Retention = v1beta1.BackupRetention{KeepLast: 1, KeepFailed: new(int32(0))}
	newest := succeededBackup("newest", "ns", fg.Name, "nightly-s3", at(time.Hour))
	old := succeededBackup("old", "ns", fg.Name, "nightly-s3", at(48*time.Hour))
	failed := failedBackup("failed", fg.Name, "nightly-s3", at(2*time.Hour))
	r, c := newBackupReconciler(t, fg, &newest, &old, &failed)
	// The API server's copy has the Keep, with the resourceVersion the
	// cache holds: only the check of the fresh copy stops the delete.
	r.APIReader = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := cl.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if b, ok := obj.(*v1beta1.MysqlBackup); ok && key.Name != "newest" {
				b.Spec.RetentionPolicy = v1beta1.BackupRetentionPolicyKeep
			}
			return nil
		},
	})

	if _, err := r.pruneRetention(context.Background(), &newest); err != nil {
		t.Fatal(err)
	}
	assertEqualSet(t, listBackupNames(t, r), []string{"newest", "old", "failed"})
}

func TestKeptPastRetentionCondition(t *testing.T) {
	now := time.Now()
	at := func(age time.Duration) metav1.Time { return metav1.NewTime(now.Add(-age)) }
	old := keptBackup(succeededBackup("old", "ns", "lion", "nightly", at(90*24*time.Hour)))
	newer := []v1beta1.MysqlBackup{
		*old,
		succeededBackup("a", "ns", "lion", "nightly", at(time.Hour)),
		succeededBackup("b", "ns", "lion", "nightly", at(2*time.Hour)),
	}
	for _, tc := range []struct {
		name   string
		b      *v1beta1.MysqlBackup
		policy backupRetentionPolicy
		latest map[string]bool
		status metav1.ConditionStatus
		text   string
	}{
		{name: "profile gone keeps every success", b: old, policy: resolveRetention(nil),
			status: metav1.ConditionFalse, text: `profile "nightly" is not in the failover group`},
		{name: "count window", b: old, policy: backupRetentionPolicy{pruneSucceeded: true, keepLast: 3},
			status: metav1.ConditionFalse, text: "(keepLast 3) keeps"},
		{name: "outside both rules", b: old, policy: backupRetentionPolicy{pruneSucceeded: true, keepLast: 2, keepWithin: 30 * 24 * time.Hour},
			status: metav1.ConditionTrue, text: "(keepLast 2, keepWithinDays 30) would delete"},
		{name: "age window", b: old, policy: backupRetentionPolicy{pruneSucceeded: true, keepLast: 1, keepWithin: 100 * 24 * time.Hour},
			status: metav1.ConditionFalse, text: "keepWithinDays 100"},
		{name: "schedule's latest failed backup", b: keptBackup(failedBackup("old", "lion", "nightly", at(time.Hour))),
			policy: backupRetentionPolicy{keepFailed: 0}, latest: map[string]bool{"old": true},
			status: metav1.ConditionFalse, text: "never deletes its schedule's latest backup"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := keptPastRetentionCondition(tc.b, newer, tc.policy, "nightly", tc.latest)
			if c.Status != tc.status || !strings.Contains(c.Message, tc.text) {
				t.Errorf("condition = %s %q, want %s containing %q", c.Status, c.Message, tc.status, tc.text)
			}
			if strings.Contains(c.Message, "PITR") {
				t.Errorf("a backup with no PITR archive stamp got the binlog note: %q", c.Message)
			}
		})
	}
}

// TestKeptBackupsCollector: the kept-backup gauges come from a List at
// scrape time, so a series disappears with the last kept backup of its
// profile; only the leader exports them.
func TestKeptBackupsCollector(t *testing.T) {
	now := time.Now()
	at := func(age time.Duration) metav1.Time { return metav1.NewTime(now.Add(-age)) }
	a := keptBackup(succeededBackup("a", "ns", "lion", "nightly", at(48*time.Hour)))
	a.Status.SizeBytes = 100
	b := keptBackup(succeededBackup("b", "ns", "lion", "nightly", at(time.Hour)))
	b.Status.SizeBytes = 50
	// The oldest finished kept backup is a failed one: it counts for the
	// age gauge, not for the bytes.
	f := keptBackup(failedBackup("f", "lion", "nightly", at(100*time.Hour)))
	f.Status.SizeBytes = 7
	plain := succeededBackup("plain", "ns", "lion", "nightly", at(time.Hour))
	plain.Status.SizeBytes = 1000
	deleting := keptBackup(succeededBackup("deleting", "ns", "lion", "nightly", at(time.Hour)))
	deleting.DeletionTimestamp = &metav1.Time{Time: now}
	deleting.Finalizers = []string{v1beta1.MysqlBackupFinalizer}
	reader := fake.NewClientBuilder().WithScheme(testScheme()).
		WithIndex(&v1beta1.MysqlBackup{}, KeptBackupIndex, KeptBackupIndexer).
		WithObjects(a, b, f, &plain, deleting).Build()

	elected := make(chan struct{})
	col := NewKeptBackupsCollector(reader, elected)
	if n := testutil.CollectAndCount(col); n != 0 {
		t.Fatalf("a replica that is not the leader exported %d series", n)
	}
	close(elected)
	want := `
# HELP bloodraven_backup_kept MysqlBackups whose spec.retentionPolicy is Keep, not being deleted, per (namespace, group, profile).
# TYPE bloodraven_backup_kept gauge
bloodraven_backup_kept{group="lion",namespace="ns",profile="nightly"} 3
# HELP bloodraven_backup_kept_bytes Sum of status.sizeBytes of the Succeeded MysqlBackups whose spec.retentionPolicy is Keep, per (namespace, group, profile). Backups of unknown size count as 0.
# TYPE bloodraven_backup_kept_bytes gauge
bloodraven_backup_kept_bytes{group="lion",namespace="ns",profile="nightly"} 150
`
	if err := testutil.CollectAndCompare(col, strings.NewReader(want), "bloodraven_backup_kept", "bloodraven_backup_kept_bytes"); err != nil {
		t.Error(err)
	}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(col)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range families {
		if mf.GetName() == "bloodraven_backup_kept_oldest_completion_timestamp_seconds" {
			if got := int64(mf.GetMetric()[0].GetGauge().GetValue()); got != f.Status.CompletionTime.Unix() {
				t.Errorf("oldest completion = %d, want the failed backup's %d", got, f.Status.CompletionTime.Unix())
			}
			return
		}
	}
	t.Error("no oldest-completion series")
}

// TestRetentionRanksTiesLikeThePruner pins one total order for retention
// and KeptPastRetention: at a completion-time tie the name decides, on both
// sides of the keepLast boundary, so the condition's verdict is what a
// release then gets.
func TestRetentionRanksTiesLikeThePruner(t *testing.T) {
	done := metav1.NewTime(time.Now().Add(-48 * time.Hour).Truncate(time.Second))
	for _, tc := range []struct {
		kept, other string
		deleted     bool
	}{
		{kept: "a-kept", other: "b-plain"},
		{kept: "z-kept", other: "b-plain", deleted: true},
	} {
		t.Run(tc.kept, func(t *testing.T) {
			fg := fgWithBackup()
			fg.Spec.Backup.Profiles[0].Retention = v1beta1.BackupRetention{KeepLast: 1}
			other := succeededBackup(tc.other, "ns", fg.Name, "nightly-s3", done)
			kept := keptBackup(succeededBackup(tc.kept, "ns", fg.Name, "nightly-s3", done))
			r, c := newBackupReconciler(t, fg, &other, kept)
			if _, err := r.pruneRetention(context.Background(), &other); err != nil {
				t.Fatal(err)
			}
			cond := keptPastRetention(t, c, tc.kept)
			if cond == nil || (cond.Status == metav1.ConditionTrue) != tc.deleted {
				t.Fatalf("KeptPastRetention = %+v, want True=%v", cond, tc.deleted)
			}
			var b v1beta1.MysqlBackup
			if err := c.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: tc.kept}, &b); err != nil {
				t.Fatal(err)
			}
			b.Spec.RetentionPolicy = v1beta1.BackupRetentionPolicyProfile
			if err := c.Update(context.Background(), &b); err != nil {
				t.Fatal(err)
			}
			if _, err := r.pruneRetention(context.Background(), &b); err != nil {
				t.Fatal(err)
			}
			want := []string{tc.kept}
			if tc.deleted {
				want = []string{tc.other}
			}
			assertEqualSet(t, listBackupNames(t, r), want)
		})
	}
}

// TestSyncKeptPastRetention_FailedWriteDoesNotStopThePass: a status write
// that fails on one kept backup does not keep the others from being
// judged; the pass reports the error and asks to be run again, and a
// conflict records no Event.
func TestSyncKeptPastRetention_FailedWriteDoesNotStopThePass(t *testing.T) {
	now := time.Now()
	at := func(age time.Duration) metav1.Time { return metav1.NewTime(now.Add(-age)) }
	fg := fgWithBackup()
	fg.Spec.Backup.Profiles[0].Retention = v1beta1.BackupRetention{KeepLast: 1}
	newest := succeededBackup("newest", "ns", fg.Name, "nightly-s3", at(time.Hour))
	broken := keptBackup(succeededBackup("a-broken", "ns", fg.Name, "nightly-s3", at(48*time.Hour)))
	racing := keptBackup(succeededBackup("b-racing", "ns", fg.Name, "nightly-s3", at(49*time.Hour)))
	fine := keptBackup(succeededBackup("c-fine", "ns", fg.Name, "nightly-s3", at(50*time.Hour)))
	r, c := newBackupReconciler(t, fg, &newest, broken, racing, fine)
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			switch obj.GetName() {
			case "a-broken":
				return apierrors.NewInternalError(errors.New("etcd unavailable"))
			case "b-racing":
				return apierrors.NewConflict(schema.GroupResource{Group: "shipstream.io", Resource: "mysqlbackups"}, obj.GetName(), errors.New("changed"))
			}
			return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
	rec := r.Recorder.(*record.FakeRecorder)
	requeue, err := r.pruneRetention(context.Background(), &newest)
	if err == nil || !strings.Contains(err.Error(), "a-broken") {
		t.Fatalf("pruneRetention error = %v, want the failed write named", err)
	}
	if requeue != keptConditionRetry {
		t.Errorf("requeue = %s, want %s", requeue, keptConditionRetry)
	}
	if cond := keptPastRetention(t, c, "c-fine"); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Errorf("c-fine after a failed write on another backup: %+v", cond)
	}
	if events := drainEventReasons(rec); len(events) != 1 {
		t.Errorf("events = %q, want only c-fine's", events)
	}
}

// TestPruneRetention_NoConditionWhileTheGroupIsUnreadable: without the
// group the rules are unknown, so no KeptPastRetention is written.
func TestPruneRetention_NoConditionWhileTheGroupIsUnreadable(t *testing.T) {
	fg := fgWithBackup()
	kept := keptBackup(succeededBackup("kept", "ns", fg.Name, "nightly-s3", metav1.NewTime(time.Now().Add(-48*time.Hour))))
	r, c := newBackupReconciler(t, fg, kept)
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.MysqlFailoverGroup); ok {
				return apierrors.NewServiceUnavailable("api server unavailable")
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	if _, err := r.pruneRetention(context.Background(), kept); err != nil {
		t.Fatal(err)
	}
	if cond := keptPastRetention(t, c, "kept"); cond != nil {
		t.Errorf("condition written without the group's rules: %+v", cond)
	}
}

// TestAcknowledgeTerminalGeneration_DropsKeptPastRetentionOnRelease: the
// release's own reconcile removes the condition in the write that
// acknowledges the new generation, before the pass that may delete the
// backup; a Terminating backup is in no later pass.
func TestAcknowledgeTerminalGeneration_DropsKeptPastRetentionOnRelease(t *testing.T) {
	b := succeededBackup("released", "ns", "lion", "nightly-s3", metav1.NewTime(time.Now()))
	b.Generation, b.Status.ObservedGeneration = 2, 1
	b.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionKeptPastRetention, Status: metav1.ConditionTrue,
		Reason: v1beta1.ReasonRetentionPolicyKeep, LastTransitionTime: metav1.Now()}}
	r, c := newBackupReconciler(t, &b)
	if err := r.acknowledgeTerminalGeneration(context.Background(), &b); err != nil {
		t.Fatal(err)
	}
	if cond := keptPastRetention(t, c, "released"); cond != nil {
		t.Errorf("KeptPastRetention left on a released backup: %+v", cond)
	}
}

// TestStripDeadLiveHolds_VerificationHoldOnKeptBackup: a stamped
// verification hold keeps a kept backup's binlogs in the PITR cutoff, so
// a dead one is stripped from a kept live backup; on any other live
// backup it is left (it protects nothing there, as before).
func TestStripDeadLiveHolds_VerificationHoldOnKeptBackup(t *testing.T) {
	for _, keep := range []bool{true, false} {
		t.Run(fmt.Sprintf("keep=%v", keep), func(t *testing.T) {
			b := succeededBackup("held", "ns", "lion", "nightly-s3", metav1.NewTime(time.Now()))
			if keep {
				b.Spec.RetentionPolicy = v1beta1.BackupRetentionPolicyKeep
			}
			b.Annotations = map[string]string{v1beta1.VerificationHoldAnnotationPrefix + "uid-gone": "gone"}
			r, c := newBackupReconciler(t, &b)
			var fresh v1beta1.MysqlBackup
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(&b), &fresh); err != nil {
				t.Fatal(err)
			}
			requeue, err := r.stripDeadLiveHolds(context.Background(), &fresh)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(&b), &fresh); err != nil {
				t.Fatal(err)
			}
			if held := controllerHasVerificationHold(&fresh); held == keep {
				t.Errorf("hold present = %v after the strip (keep=%v)", held, keep)
			}
			if requeue != 0 {
				t.Errorf("requeue = %s with no live hold left", requeue)
			}
		})
	}
}

func controllerHasVerificationHold(b *v1beta1.MysqlBackup) bool {
	return backupHasHold(b, []string{v1beta1.VerificationHoldAnnotationPrefix})
}
