//go:build envtest

package envtest

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/controller"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Issue #373: the largest status.dump the operator writes (an inventory at
// its bounds, 64-character names) is accepted by the API server, through
// the real reconcile path.
func TestEnvtest_BackupRecordsBoundedSchemaInventory(t *testing.T) {
	ns := createNamespace(t, "backup-schema-inventory")
	ensureSecret(t, ns)
	fg := newVerificationFG(ns)
	fg.Spec.Backup.Profiles[0].Storage.S3.Prefix = "prod_backups"
	fg.Spec.Backup.Profiles[0].Dump = &v1beta1.DumpOptions{ExcludeSchemas: []string{"scratch"}}
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatal(err)
	}
	fg.Status.ActiveSite = "dc1"
	fg.Status.Sites = []v1beta1.SiteStatus{{Name: "dc1", State: v1beta1.SiteStateWritable}}
	if err := k8sClient.Status().Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	backup := newSucceededBackup(ns, fg.Name, "nightly-s3")
	if err := k8sClient.Create(ctx, backup); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKeyFromObject(backup)
	r := &controller.MysqlBackupReconciler{Client: k8sClient, Scheme: scheme, Recorder: record.NewFakeRecorder(20)}
	for range 5 {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	if err := k8sClient.Get(ctx, key, backup); err != nil {
		t.Fatal(err)
	}
	var job batchv1.Job
	if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: backup.Status.JobName}, &job); err != nil {
		t.Fatal(err)
	}
	now := metav1.Now()
	job.Status.StartTime, job.Status.CompletionTime, job.Status.Succeeded = &now, &now, 1
	job.Status.Conditions = []batchv1.JobCondition{
		{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue, LastTransitionTime: now},
		{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: now},
	}
	if err := k8sClient.Status().Update(ctx, &job); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "completed", Namespace: ns, Labels: job.Spec.Template.Labels}, Spec: job.Spec.Template.Spec}
	if err := k8sClient.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Phase = corev1.PodSucceeded
	if err := k8sClient.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	location := backupmeta.DumpLocation("prod_backups", ns, backup.Name)
	var names []string
	for i := range backupmeta.MaxInventorySchemas + 1 {
		names = append(names, fmt.Sprintf("%04d", i)+strings.Repeat("t", backupmeta.MaxSchemaNameChars-4))
	}
	inventory := backupmeta.NewDumpSchemas(location, names, nil)
	if inventory.State != backupmeta.InventoryTruncated {
		t.Fatalf("test premise: inventory %s", inventory.State)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, backupmeta.FormatDumpComplete(backupmeta.DumpComplete{Location: location, SizeBytes: 42}))
		_, _ = fmt.Fprintln(w, backupmeta.FormatDumpSchemas(inventory))
	}))
	defer server.Close()
	logClient, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	r.Clientset = logClient
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(ctx, key, backup); err != nil {
		t.Fatal(err)
	}
	d := backup.Status.Dump
	if backup.Status.Phase != v1beta1.BackupPhaseSucceeded || d == nil || d.Inventory != v1beta1.BackupSchemaInventoryTruncated ||
		len(d.Schemas) != len(inventory.Schemas) || d.SchemaCount == nil || int(*d.SchemaCount) != len(names) ||
		d.Filters == nil || len(d.Filters.ExcludeSchemas) != 1 || d.Filters.ExcludeSchemas[0] != "scratch" || d.Consistent != nil {
		t.Fatalf("status.dump = %+v", d)
	}
	if _, known := d.ContainsSchema(names[len(names)-1]); known {
		t.Fatal("a truncated inventory claimed to know about an unlisted schema")
	}
}

// The schema bounds reject a status no operator writes.
func TestEnvtest_BackupDumpStatusBounds(t *testing.T) {
	ns := createNamespace(t, "backup-dump-bounds")
	backup := newSucceededBackup(ns, "lion", "nightly-s3")
	if err := k8sClient.Create(ctx, backup); err != nil {
		t.Fatal(err)
	}
	count, maxCount, negative, yes := int32(1), int32(math.MaxInt32), int32(-1), true
	for _, tc := range []struct {
		name string
		dump v1beta1.BackupDumpStatus
		ok   bool
	}{
		{name: "complete", ok: true, dump: v1beta1.BackupDumpStatus{Inventory: v1beta1.BackupSchemaInventoryComplete, Schemas: []string{strings.Repeat("備", 64)}, SchemaCount: &count}},
		{name: "unknown", ok: true, dump: v1beta1.BackupDumpStatus{Inventory: v1beta1.BackupSchemaInventoryUnknown, InventoryMessage: "logs gone"}},
		{name: "the separate GTID observation and the largest count", ok: true, dump: v1beta1.BackupDumpStatus{Inventory: v1beta1.BackupSchemaInventoryTruncated,
			Schemas: []string{"a"}, SchemaCount: &maxCount, Consistent: &yes, GtidExecutedInconsistent: &yes}},
		{name: "a negative count", dump: v1beta1.BackupDumpStatus{Inventory: v1beta1.BackupSchemaInventoryTruncated, Schemas: []string{"a"}, SchemaCount: &negative}},
		{name: "name over 64 characters", dump: v1beta1.BackupDumpStatus{Inventory: v1beta1.BackupSchemaInventoryComplete, Schemas: []string{strings.Repeat("x", 65)}}},
		{name: "over 1000 names", dump: v1beta1.BackupDumpStatus{Inventory: v1beta1.BackupSchemaInventoryComplete, Schemas: make([]string, 1001)}},
		{name: "unknown state", dump: v1beta1.BackupDumpStatus{Inventory: "Partial"}},
		{name: "no state", dump: v1beta1.BackupDumpStatus{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got v1beta1.MysqlBackup
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(backup), &got); err != nil {
				t.Fatal(err)
			}
			got.Status.Dump = tc.dump.DeepCopy()
			for i := range got.Status.Dump.Schemas {
				if got.Status.Dump.Schemas[i] == "" {
					got.Status.Dump.Schemas[i] = fmt.Sprintf("s%d", i)
				}
			}
			err := k8sClient.Status().Update(ctx, &got)
			if (err == nil) != tc.ok {
				t.Fatalf("status write err = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

func TestEnvtest_MysqlDatabaseCreatedTimeRoundTrips(t *testing.T) {
	ns := createNamespace(t, "mydb-created-time")
	cr := newMysqlDatabaseCR(ns, "tenant-acme")
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, cr) })
	nn := types.NamespacedName{Namespace: ns, Name: cr.Name}
	var got v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &got); err != nil {
		t.Fatal(err)
	}
	at := metav1.NewTime(time.Date(2026, 12, 12, 10, 0, 6, 0, time.UTC))
	got.Status.DatabaseCreated = true
	got.Status.DatabaseCreatedTime = &at
	if err := k8sClient.Status().Update(ctx, &got); err != nil {
		t.Fatal(err)
	}
	var back v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, nn, &back); err != nil {
		t.Fatal(err)
	}
	if back.Status.DatabaseCreatedTime == nil || !back.Status.DatabaseCreatedTime.Equal(&at) {
		t.Fatalf("databaseCreatedTime = %v", back.Status.DatabaseCreatedTime)
	}
}
