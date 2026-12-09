package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/platform"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const retentionTestSID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

func retentionBoundaryBackup(name, gtids string, start time.Time) *v1beta1.MysqlBackup {
	s, c := metav1.NewTime(start), metav1.NewTime(start.Add(2*time.Hour))
	return &v1beta1.MysqlBackup{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Labels: map[string]string{"bloodraven.shipstream.io/failover-group": "fg", "bloodraven.shipstream.io/backup-profile": "p"}}, Spec: v1beta1.MysqlBackupSpec{FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "fg"}, ProfileName: "p"}, Status: v1beta1.MysqlBackupStatus{Phase: v1beta1.BackupPhaseSucceeded, StartTime: &s, CompletionTime: &c, GtidExecuted: gtids}}
}

func TestPITRCutoffRequiresEveryBackupGTIDBoundary(t *testing.T) {
	start := time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, secondGTID string
		known            bool
	}{
		{"lagging newer backup", retentionTestSID + ":1-10", true},
		{"missing metadata", "", false},
		{"missing start time", retentionTestSID + ":1-10", false}, {"malformed metadata", "not-a-gtid", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := v1beta1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			first := retentionBoundaryBackup("old", retentionTestSID+":1-20", start)
			second := retentionBoundaryBackup("new", tc.secondGTID, start.Add(time.Hour))
			if tc.name == "missing start time" {
				second.Status.StartTime = nil
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(first, second, cutoffTestGroup()).Build()
			mux := newAuxMux(nil, platform.NewHub(slog.Default()), c)
			request := func(query string) map[string]any {
				t.Helper()
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/pitr-cutoff?namespace=ns&group=fg&archive="+cutoffTestArchive+query, nil))
				if w.Code != http.StatusOK {
					t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
				}
				var body map[string]any
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				return body
			}
			legacy := request("")
			if legacy["cutoffTime"] != nil {
				t.Errorf("legacy sidecar was authorized for unsafe time-only deletion: %v", legacy)
			}
			if legacy["archive"] != cutoffTestArchive || legacy["profile"] != nil {
				t.Errorf("legacy reply does not echo the archive: %v", legacy)
			}
			proof := request("&coverage=gtid-v1")
			if tc.known {
				if proof["cutoffTime"] != start.Format(time.RFC3339) || proof["coverage"] != "gtid-v1" {
					t.Errorf("snapshot boundary missing: %v", proof)
				}
				raw, ok := proof["retainedGTIDs"].([]any)
				if !ok || len(raw) != 2 {
					t.Fatalf("all retained backup bounds required: %v", proof)
				}
				sets := []string{raw[0].(string), raw[1].(string)}
				slices.Sort(sets)
				want := []string{retentionTestSID + ":1-10", retentionTestSID + ":1-20"}
				if !slices.Equal(sets, want) {
					t.Errorf("backup GTID bounds = %v", sets)
				}
			} else if proof["cutoffTime"] != nil {
				t.Errorf("unknown backup metadata authorized deletion: %v", proof)
			}
			if body := request(""); body["cutoffTime"] != nil {
				t.Errorf("coverage cache leaked a cutoff to legacy caller: %v", body)
			}
		})
	}
}

func TestPITRCutoffDoesNotCachePositiveCoverage(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC)
	first := retentionBoundaryBackup("old", retentionTestSID+":1-20", start)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(first, cutoffTestGroup()).Build()
	mux := newAuxMux(nil, platform.NewHub(slog.Default()), c)
	read := func() map[string]any {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/pitr-cutoff?namespace=ns&group=fg&archive="+cutoffTestArchive+"&coverage=gtid-v1", nil))
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	_ = read()
	second := retentionBoundaryBackup("new", retentionTestSID+":1-10", start.Add(time.Hour))
	second.Labels = nil // Safety depends on retained CR specs, including unlabelled CRs.
	if err := c.Create(context.Background(), second); err != nil {
		t.Fatal(err)
	}
	if body := read(); body["cutoffTime"] != nil {
		t.Fatalf("rate-limited query reused stale delete authority: %v", body)
	}
	// A fresh admission window must include the newly observed unlabelled CR.
	mux = newAuxMux(nil, platform.NewHub(slog.Default()), c)
	proof := read()
	sets, ok := proof["retainedGTIDs"].([]any)
	if !ok || len(sets) != 2 {
		t.Fatalf("new retained backup was hidden by cached proof or label filter: %v", proof)
	}
}

// TestPITRCutoffKeepsHeldTerminatingBackup pins #211: a backup deleted
// while a verification reads it keeps its artifact until the run stops, so
// it must keep bounding binlog retention for that long too, including for a
// run started by an operator that did not stamp holds.
func TestPITRCutoffKeepsHeldTerminatingBackup(t *testing.T) {
	start := time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC)
	reading := &v1beta1.MysqlBackupVerification{
		ObjectMeta: metav1.ObjectMeta{Name: "v", Namespace: "ns", UID: "uid-v"},
		Spec:       v1beta1.MysqlBackupVerificationSpec{FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "fg"}, ProfileName: "p"},
		Status: v1beta1.MysqlBackupVerificationStatus{Phase: v1beta1.VerificationPhaseRestoring,
			BackupRef: &v1beta1.VerificationBackupRef{Name: "deleting", UID: "uid-deleting", ArtifactStorage: &v1beta1.BackupArtifactStorage{Type: v1beta1.BackupStorageS3, Location: "x/deleting"}}},
	}
	for _, tc := range []struct {
		name      string
		held      bool
		reader    bool
		listError bool
		cutoff    time.Time
		wantErr   bool
	}{
		{name: "stamped hold", held: true, cutoff: start},
		{name: "unstamped, verification still reading", reader: true, cutoff: start},
		{name: "not read", cutoff: start.Add(time.Hour)},
		{name: "reader lookup fails closed", listError: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := clientgoscheme.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			if err := v1beta1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			deleting := retentionBoundaryBackup("deleting", retentionTestSID+":1-10", start)
			deleting.UID = "uid-deleting"
			now := metav1.Now()
			deleting.DeletionTimestamp = &now
			deleting.Finalizers = []string{v1beta1.MysqlBackupFinalizer}
			if tc.held {
				deleting.Annotations = map[string]string{v1beta1.VerificationHoldAnnotationPrefix + "uid-v": "v"}
			}
			kept := retentionBoundaryBackup("kept", retentionTestSID+":1-20", start.Add(time.Hour))
			objs := []client.Object{deleting, kept}
			if tc.reader {
				objs = append(objs, reading)
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
			var holdReader client.Reader = c
			if tc.listError {
				holdReader = interceptor.NewClient(c, interceptor.Funcs{
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if _, ok := list.(*v1beta1.MysqlBackupVerificationList); ok {
							return errors.New("injected")
						}
						return c.List(ctx, list, opts...)
					},
				})
			}
			resp, err := resolvePITRCutoff(context.Background(), c, holdReader, "ns", "fg", cutoffTestArchive)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("an unknown reader set produced a cutoff: %v", resp)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if resp["cutoffTime"] != tc.cutoff.Format(time.RFC3339) {
				t.Fatalf("cutoff %v, want %s", resp["cutoffTime"], tc.cutoff.Format(time.RFC3339))
			}
		})
	}
}

// TestPITRCutoffKeepsTerminatingBackupARestoreReads pins #275: a backup
// deleted while a restore reads it (here a point-in-time initFromBackup of
// another group in the namespace) keeps its artifact until the restore
// ends, so it must keep bounding binlog retention for that long too: the
// replay reads the binlogs after it. The restore is matched by the UID it
// pinned, and stops counting once it is Succeeded or Failed.
func TestPITRCutoffKeepsTerminatingBackupARestoreReads(t *testing.T) {
	start := time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC)
	restoring := func(phase v1beta1.BackupPhase, pinnedUID string) *v1beta1.MysqlFailoverGroup {
		fg := &v1beta1.MysqlFailoverGroup{
			ObjectMeta: metav1.ObjectMeta{Name: "restored", Namespace: "ns", UID: "uid-restored"},
			Spec: v1beta1.MysqlFailoverGroupSpec{InitFromBackup: &v1beta1.InitFromBackupSpec{
				Source:      v1beta1.RestoreSource{BackupRef: &v1beta1.LocalMysqlBackupRef{Name: "deleting"}},
				PointInTime: &v1beta1.PointInTimeSpec{},
			}},
		}
		if phase != "" {
			fg.Status.Restore = &v1beta1.RestoreStatus{Phase: phase, JobName: "mysql-restored-iad-restore"}
			if pinnedUID != "" {
				fg.Status.Restore.BackupRef = &v1beta1.RestoreBackupRef{Name: "deleting", UID: pinnedUID, HoldID: "hold-1"}
			}
		}
		return fg
	}
	for _, tc := range []struct {
		name      string
		held      bool
		group     *v1beta1.MysqlFailoverGroup
		listError bool
		cutoff    time.Time
		wantErr   bool
	}{
		{name: "stamped hold", held: true, cutoff: start},
		{name: "unstamped, pinned restore running", group: restoring(v1beta1.BackupPhaseRunning, "uid-deleting"), cutoff: start},
		{name: "unstamped, unpinned restore running (older operator)", group: restoring(v1beta1.BackupPhaseRunning, ""), cutoff: start},
		{name: "restore succeeded", group: restoring(v1beta1.BackupPhaseSucceeded, "uid-deleting"), cutoff: start.Add(time.Hour)},
		{name: "restore failed", group: restoring(v1beta1.BackupPhaseFailed, "uid-deleting"), cutoff: start.Add(time.Hour)},
		{name: "restore pinned to an earlier backup of this name", group: restoring(v1beta1.BackupPhaseRunning, "uid-deleting-previous"), cutoff: start.Add(time.Hour)},
		{name: "restore not started cannot pin a backup being deleted", group: restoring("", ""), cutoff: start.Add(time.Hour)},
		{name: "group lookup fails closed", listError: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := clientgoscheme.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			if err := v1beta1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			deleting := retentionBoundaryBackup("deleting", retentionTestSID+":1-10", start)
			deleting.UID = "uid-deleting"
			now := metav1.Now()
			deleting.DeletionTimestamp = &now
			deleting.Finalizers = []string{v1beta1.MysqlBackupFinalizer}
			if tc.held {
				deleting.Annotations = map[string]string{v1beta1.RestoreHoldAnnotationPrefix + "hold-1": "restored"}
			}
			kept := retentionBoundaryBackup("kept", retentionTestSID+":1-20", start.Add(time.Hour))
			objs := []client.Object{deleting, kept}
			if tc.group != nil {
				objs = append(objs, tc.group)
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
			var holdReader client.Reader = c
			if tc.listError {
				holdReader = interceptor.NewClient(c, interceptor.Funcs{
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if _, ok := list.(*v1beta1.MysqlFailoverGroupList); ok {
							return errors.New("injected")
						}
						return c.List(ctx, list, opts...)
					},
				})
			}
			resp, err := resolvePITRCutoff(context.Background(), c, holdReader, "ns", "fg", cutoffTestArchive)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("an unknown reader set produced a cutoff: %v", resp)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if resp["cutoffTime"] != tc.cutoff.Format(time.RFC3339) {
				t.Fatalf("cutoff %v, want %s", resp["cutoffTime"], tc.cutoff.Format(time.RFC3339))
			}
		})
	}
}

// TestPITRCutoffListsVerificationsOnce pins that a lookup with many stuck
// Terminating backups costs one uncached List of verifications and one of
// failover groups, not one each.
func TestPITRCutoffListsVerificationsOnce(t *testing.T) {
	start := time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC)
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	objs := []client.Object{retentionBoundaryBackup("kept", retentionTestSID+":1-20", start.Add(time.Hour))}
	now := metav1.Now()
	for _, name := range []string{"stuck-a", "stuck-b", "stuck-c", "stuck-d"} {
		b := retentionBoundaryBackup(name, retentionTestSID+":1-10", start)
		b.UID = types.UID("uid-" + name)
		b.DeletionTimestamp = &now
		b.Finalizers = []string{"bloodraven.shipstream.io/mysqlbackup"}
		objs = append(objs, b)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	lists, groupLists := 0, 0
	holdReader := interceptor.NewClient(c, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *v1beta1.MysqlBackupVerificationList:
				lists++
			case *v1beta1.MysqlFailoverGroupList:
				groupLists++
			}
			return c.List(ctx, list, opts...)
		},
	})
	resp, err := resolvePITRCutoff(context.Background(), c, holdReader, "ns", "fg", cutoffTestArchive)
	if err != nil {
		t.Fatal(err)
	}
	if lists != 1 || groupLists != 1 {
		t.Fatalf("verification Lists = %d, failover group Lists = %d, want 1 of each per request", lists, groupLists)
	}
	if resp["archive"] != cutoffTestArchive {
		t.Fatalf("response echoes archive %v, want %s", resp["archive"], cutoffTestArchive)
	}
	if _, ok := resp["profile"]; ok {
		t.Fatalf("response still echoes a profile: %v", resp)
	}
	if resp["cutoffTime"] != start.Add(time.Hour).Format(time.RFC3339) {
		t.Fatalf("cutoff %v", resp["cutoffTime"])
	}
}

// TestPITRCutoffIgnoresKeptBackup pins #353: a successful backup whose
// spec.retentionPolicy is Keep does not bound binlog retention, so keeping
// an old backup does not hold the archive for as long as it is kept. One
// with a stamped read hold still does, so a replay in progress is not cut
// short; readers are not looked up live for a kept backup (no live LISTs
// per lookup), so an unstamped reader (a run of an operator that predates
// holds) does not count. A kept backup still in flight defers retention
// like any other, and a Terminating kept backup is judged like any
// Terminating backup.
func TestPITRCutoffIgnoresKeptBackup(t *testing.T) {
	start := time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC)
	reading := &v1beta1.MysqlBackupVerification{
		ObjectMeta: metav1.ObjectMeta{Name: "v", Namespace: "ns", UID: "uid-v"},
		Spec:       v1beta1.MysqlBackupVerificationSpec{FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "fg"}, ProfileName: "p"},
		Status: v1beta1.MysqlBackupVerificationStatus{Phase: v1beta1.VerificationPhaseRestoring,
			BackupRef: &v1beta1.VerificationBackupRef{Name: "old", UID: "uid-old", ArtifactStorage: &v1beta1.BackupArtifactStorage{Type: v1beta1.BackupStorageS3, Location: "x/old"}}},
	}
	for _, tc := range []struct {
		name     string
		held     bool
		reader   bool
		running  bool
		cutoff   time.Time
		retained int
		deferred string
	}{
		{name: "kept and not read", cutoff: start.Add(time.Hour), retained: 1},
		{name: "kept with a stamped hold", held: true, cutoff: start, retained: 2},
		{name: "kept, unstamped, verification reading", reader: true, cutoff: start.Add(time.Hour), retained: 1},
		{name: "kept and still running", running: true, deferred: "backupInFlight"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := clientgoscheme.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			if err := v1beta1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			old := retentionBoundaryBackup("old", retentionTestSID+":1-10", start)
			old.UID = "uid-old"
			old.Spec.RetentionPolicy = v1beta1.BackupRetentionPolicyKeep
			if tc.held {
				old.Annotations = map[string]string{v1beta1.VerificationHoldAnnotationPrefix + "uid-v": "v"}
			}
			if tc.running {
				old.Status.Phase = v1beta1.BackupPhaseRunning
			}
			newer := retentionBoundaryBackup("newer", retentionTestSID+":1-20", start.Add(time.Hour))
			objs := []client.Object{old, newer}
			if tc.reader {
				objs = append(objs, reading)
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
			resp, err := resolvePITRCutoff(context.Background(), c, c, "ns", "fg", cutoffTestArchive)
			if err != nil {
				t.Fatal(err)
			}
			if tc.deferred != "" {
				if resp["retentionDeferredReason"] != tc.deferred || resp["cutoffTime"] != nil {
					t.Fatalf("got %v, want retention deferred %s", resp, tc.deferred)
				}
				return
			}
			if resp["cutoffTime"] != tc.cutoff.Format(time.RFC3339) {
				t.Fatalf("cutoff %v, want %s", resp["cutoffTime"], tc.cutoff.Format(time.RFC3339))
			}
			if sets, _ := resp["retainedGTIDs"].([]string); len(sets) != tc.retained {
				t.Fatalf("retainedGTIDs %v, want %d", resp["retainedGTIDs"], tc.retained)
			}
		})
	}
}

// TestPITRCutoffMakesNoLiveReadsForKeptBackups: a kept backup is
// long-lived, so its readers are taken from its stamped holds only and the
// uncached reader is never asked; a lookup that would fail on a live LIST
// still answers.
func TestPITRCutoffMakesNoLiveReadsForKeptBackups(t *testing.T) {
	start := time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC)
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	old := retentionBoundaryBackup("old", retentionTestSID+":1-10", start)
	old.Spec.RetentionPolicy = v1beta1.BackupRetentionPolicyKeep
	newer := retentionBoundaryBackup("newer", retentionTestSID+":1-20", start.Add(time.Hour))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(old, newer).Build()
	live := interceptor.NewClient(c, interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("live LIST")
		},
	})
	resp, err := resolvePITRCutoff(context.Background(), c, live, "ns", "fg", cutoffTestArchive)
	if err != nil {
		t.Fatalf("a kept backup made a live read: %v", err)
	}
	if resp["cutoffTime"] != start.Add(time.Hour).Format(time.RFC3339) {
		t.Fatalf("cutoff %v, want the non-kept backup's start", resp["cutoffTime"])
	}
}
