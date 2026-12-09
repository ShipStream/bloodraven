package controller

import (
	"context"
	"reflect"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupmeta"
)

// #270: same-name backups of two namespaces that share a profile's bucket
// and prefix (or claim and subPath) write to different dump locations and
// different stamp keys, with the backup name kept as the last segment.
func TestBackupDumpLocationSeparatesNamespaces(t *testing.T) {
	SetOperatorImageDefaults(cleanupTestImage, "bloodraven")
	t.Cleanup(func() { SetOperatorImageDefaults("", "") })
	for _, tc := range []struct {
		name    string
		fg      func() *v1beta1.MysqlFailoverGroup
		profile int
		want    map[string]string
	}{
		{name: "S3", fg: fgWithBackup, profile: 0, want: map[string]string{
			"orders": "lion/ns_orders/nightly-1", "billing": "lion/ns_billing/nightly-1"}},
		{name: "encrypted S3", fg: fgWithEncryptedBackup, profile: 0, want: map[string]string{
			"orders": "s3://bloodraven-backups/lion/ns_orders/nightly-1/", "billing": "s3://bloodraven-backups/lion/ns_billing/nightly-1/"}},
		{name: "PVC", fg: fgWithBackup, profile: 1, want: map[string]string{
			"orders": "/backups/ns_orders/nightly-1", "billing": "/backups/ns_billing/nightly-1"}},
		{name: "GCS", fg: fgWithGCSBackup, profile: 2, want: map[string]string{
			"orders": "gs://lion-backups/prod/ns_orders/nightly-1/", "billing": "gs://lion-backups/prod/ns_billing/nightly-1/"}},
		{name: "encrypted GCS", fg: fgWithEncryptedGCSBackup, profile: 2, want: map[string]string{
			"orders": "gs://lion-backups/prod/ns_orders/nightly-1/", "billing": "gs://lion-backups/prod/ns_billing/nightly-1/"}},
		{name: "Azure Blob", fg: fgWithAzureBackup, profile: 2, want: map[string]string{
			"orders": "azblob://lionbackups/mysql/prod/ns_orders/nightly-1/", "billing": "azblob://lionbackups/mysql/prod/ns_billing/nightly-1/"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stamps := map[string]string{}
			for namespace, want := range tc.want {
				fg := tc.fg()
				fg.Namespace = namespace
				profile := fg.Spec.Backup.Profiles[tc.profile]
				mb := backupCR("nightly-1", fg.Name, profile.Name)
				mb.Namespace = namespace
				job, err := BuildBackupJob(BackupJobInputs{DumpKeySecretName: testDumpKeySecret, FailoverGroup: fg, Profile: profile, Backup: mb,
					SourceSite: "pdx", CredsSecretName: "creds", ScriptsConfigMapName: "scripts"})
				if err != nil {
					t.Fatal(err)
				}
				storage, err := artifactStorageFromJob(job)
				if err != nil {
					t.Fatal(err)
				}
				if storage.Location != want {
					t.Fatalf("namespace %s: location %q, want %q", namespace, storage.Location, want)
				}
				if name := backupmeta.CleanupArtifactName(storage.Location); name != mb.Name {
					t.Fatalf("namespace %s: last segment %q, want the backup name", namespace, name)
				}
				output, _ := stampTestEnv(jobContainer(job, backupStampInitContainerName), "BLOODRAVEN_OUTPUT_URL")
				stamps[namespace] = backupmeta.StampKey(output)
			}
			if stamps["orders"] == stamps["billing"] {
				t.Fatalf("both namespaces stamp %q", stamps["orders"])
			}
		})
	}
}

// A backup always has a name and a namespace; one without is refused rather
// than written to "ns_/<name>", in both layouts: the legacy path has no
// namespace in it, but the Job still stamps the backup's namespace.
func TestBuildBackupJobRefusesBackupWithoutNamespace(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, tc := range []struct{ name, namespace, want string }{
			{name: "nightly-1", namespace: "", want: "no namespace"},
			{name: "", namespace: "ns", want: "no name"},
		} {
			fg := fgWithBackup()
			mb := backupCR(tc.name, fg.Name, fg.Spec.Backup.Profiles[0].Name)
			mb.Namespace = tc.namespace
			_, err := BuildBackupJob(BackupJobInputs{FailoverGroup: fg, Profile: fg.Spec.Backup.Profiles[0], Backup: mb, LegacyDumpLocation: legacy,
				SourceSite: "pdx", CredsSecretName: "creds", ScriptsConfigMapName: "scripts"})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("legacy=%v name=%q namespace=%q: err = %v, want a refusal naming %q", legacy, tc.name, tc.namespace, err, tc.want)
			}
		}
	}
}

// A profile prefix or subPath whose last segment is spelled like a
// namespace directory is refused for new dumps (stored before the CRD rule);
// a legacy replacement still writes where its backup recorded.
func TestBuildBackupJobRefusesReservedPrefix(t *testing.T) {
	SetOperatorImageDefaults(cleanupTestImage, "bloodraven")
	t.Cleanup(func() { SetOperatorImageDefaults("", "") })
	for _, tc := range []struct {
		name    string
		fg      func() *v1beta1.MysqlFailoverGroup
		profile int
		set     func(*v1beta1.BackupProfile)
	}{
		{name: "S3", fg: fgWithBackup, profile: 0, set: func(p *v1beta1.BackupProfile) { p.Storage.S3.Prefix = "prod/ns_billing/" }},
		{name: "PVC", fg: fgWithBackup, profile: 1, set: func(p *v1beta1.BackupProfile) { p.Storage.PVC.SubPath = "prod/ns_billing" }},
		{name: "GCS", fg: fgWithGCSBackup, profile: 2, set: func(p *v1beta1.BackupProfile) { p.Storage.GCS.Prefix = "/prod/ns_billing/" }},
		{name: "Azure Blob", fg: fgWithAzureBackup, profile: 2, set: func(p *v1beta1.BackupProfile) { p.Storage.AzureBlob.Prefix = "prod/ns_billing" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := tc.fg()
			profile := fg.Spec.Backup.Profiles[tc.profile]
			tc.set(&profile)
			mb := backupCR("nightly-1", fg.Name, profile.Name)
			in := BackupJobInputs{FailoverGroup: fg, Profile: profile, Backup: mb,
				SourceSite: "pdx", CredsSecretName: "creds", ScriptsConfigMapName: "scripts"}
			if _, err := BuildBackupJob(in); err == nil || !strings.Contains(err.Error(), "reserved for the namespace directories") {
				t.Fatalf("err = %v, want the reserved-segment refusal", err)
			}
			in.LegacyDumpLocation = true
			if _, err := BuildBackupJob(in); err != nil {
				t.Fatalf("legacy replacement refused: %v", err)
			}
		})
	}
}

// runningBackupOf reconciles a fresh backup of fg's profile until its Job
// runs, like runningBackup for any group and profile.
func runningBackupOf(t *testing.T, fg *v1beta1.MysqlFailoverGroup, profile, name string, objs ...client.Object) (*MysqlBackupReconciler, client.Client, types.NamespacedName) {
	t.Helper()
	fg.Status = v1beta1.MysqlFailoverGroupStatus{
		ActiveSite: "iad",
		Sites: []v1beta1.SiteStatus{
			{Name: "iad", State: v1beta1.SiteStateWritable},
			{Name: "pdx", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy},
		},
	}
	mb := backupCR(name, fg.Name, profile)
	mb.UID = types.UID(name + "-uid")
	r, c := newBackupReconciler(t, append([]client.Object{fg, mb, operatorCredsSecret()}, objs...)...)
	reconcileUntilStable(t, r, name)
	key := types.NamespacedName{Namespace: "ns", Name: name}
	if got := readBackupByKey(t, c, key); got.Status.Phase != v1beta1.BackupPhaseRunning || got.Status.ArtifactStorage == nil {
		t.Fatalf("setup: phase %q storage %+v, want Running with a recorded destination", got.Status.Phase, got.Status.ArtifactStorage)
	}
	return r, c, key
}

// #270 compatibility: a backup launched by an earlier release recorded its
// dump at "<prefix>/<name>". When its Job is deleted mid-run, the
// replacement writes there too, not at the new layout, so the immutable
// status.artifactStorage still names the artifact: the replacement's whole
// destination (type, location, bucket, endpoint, region, claim, passphrase
// key) equals the recorded one, on plain and encrypted S3, GCS and Azure
// Blob and on PVC with and without subPath. A profile edited since the launch still refuses the
// replacement, and the refusal names the edit, not the layout: the legacy
// layout is used only when it reproduces the recorded destination exactly.
func TestBackupReplacementJobKeepsLegacyLocation(t *testing.T) {
	SetOperatorImageDefaults(cleanupTestImage, "bloodraven")
	t.Cleanup(func() { SetOperatorImageDefaults("", "") })
	withSubPath := func() *v1beta1.MysqlFailoverGroup {
		fg := fgWithBackup()
		fg.Spec.Backup.Profiles[1].Storage.PVC.SubPath = "orders/daily"
		return fg
	}
	for _, tc := range []struct {
		name    string
		fg      func() *v1beta1.MysqlFailoverGroup
		profile string
		objs    []client.Object
		edit    func(*v1beta1.MysqlFailoverGroup)
		refusal string
	}{
		{name: "plain S3", fg: fgWithBackup, profile: "nightly-s3"},
		{name: "encrypted S3", fg: fgWithEncryptedBackup, profile: "nightly-s3"},
		{name: "PVC", fg: fgWithBackup, profile: "daily-local"},
		{name: "PVC with subPath", fg: withSubPath, profile: "daily-local"},
		{name: "S3 prefix edited", fg: fgWithBackup, profile: "nightly-s3", edit: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Backup.Profiles[0].Storage.S3.Prefix = "elsewhere"
		}, refusal: "elsewhere"},
		{name: "S3 bucket edited", fg: fgWithBackup, profile: "nightly-s3", edit: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Backup.Profiles[0].Storage.S3.Bucket = "another-bucket"
		}, refusal: `bucket="another-bucket"`},
		{name: "GCS", fg: fgWithGCSBackup, profile: "nightly-gcs"},
		{name: "encrypted GCS", fg: fgWithEncryptedGCSBackup, profile: "nightly-gcs"},
		{name: "GCS prefix edited", fg: fgWithGCSBackup, profile: "nightly-gcs", edit: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Backup.Profiles[2].Storage.GCS.Prefix = "elsewhere"
		}, refusal: "elsewhere"},
		{name: "GCS bucket edited", fg: fgWithGCSBackup, profile: "nightly-gcs", edit: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Backup.Profiles[2].Storage.GCS.Bucket = "another-bucket"
		}, refusal: "another-bucket"},
		{name: "Azure Blob", fg: fgWithAzureBackup, profile: "nightly-azure"},
		{name: "encrypted Azure Blob", fg: fgWithEncryptedAzureBackup, profile: "nightly-azure"},
		{name: "Azure Blob container edited", fg: fgWithAzureBackup, profile: "nightly-azure", edit: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Backup.Profiles[2].Storage.AzureBlob.Container = "another-container"
		}, refusal: "another-container"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := "legacy-" + strings.ToLower(strings.ReplaceAll(tc.name, " ", "-"))
			r, c, key := runningBackupOf(t, tc.fg(), tc.profile, name, tc.objs...)
			ctx := context.Background()
			b := readBackupByKey(t, c, key)
			launched := b.Status.ArtifactStorage.Location
			legacy := strings.Replace(launched, "/ns_ns/", "/", 1)
			if legacy == launched {
				t.Fatalf("setup: launched at %q, want the namespace layout", launched)
			}
			b.Status.ArtifactStorage.Location = legacy
			recorded := b.Status.ArtifactStorage.DeepCopy()
			if err := c.Status().Update(ctx, b); err != nil {
				t.Fatal(err)
			}
			if tc.edit != nil {
				var fg v1beta1.MysqlFailoverGroup
				if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "lion"}, &fg); err != nil {
					t.Fatal(err)
				}
				tc.edit(&fg)
				if err := c.Update(ctx, &fg); err != nil {
					t.Fatal(err)
				}
			}
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: backupJobName(name)}}
			if err := c.Delete(ctx, job); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			got := readBackupByKey(t, c, key)
			getErr := c.Get(ctx, client.ObjectKeyFromObject(job), job)
			if tc.refusal != "" {
				ready := apiMeta.FindStatusCondition(got.Status.Conditions, v1beta1.ConditionReady)
				if got.Status.Phase != v1beta1.BackupPhaseFailed || ready == nil || ready.Reason != v1beta1.ReasonBuildJobFailed {
					t.Fatalf("phase %q Ready %+v, want Failed/BuildJobFailed", got.Status.Phase, ready)
				}
				if !strings.Contains(ready.Message, tc.refusal) || strings.Contains(ready.Message, "ns_ns") {
					t.Fatalf("Ready message %q does not name the edit (%s) without the layout", ready.Message, tc.refusal)
				}
				if !apierrors.IsNotFound(getErr) {
					t.Fatalf("a replacement Job was created at another destination: %v", getErr)
				}
				return
			}
			if getErr != nil {
				t.Fatalf("no replacement Job: %v", getErr)
			}
			if got.Status.Phase != v1beta1.BackupPhaseRunning {
				t.Fatalf("phase %q, want Running", got.Status.Phase)
			}
			actual, err := artifactStorageFromJob(job)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(actual, recorded) {
				t.Fatalf("replacement writes %s, want the recorded %s", describeArtifactStorage(actual), describeArtifactStorage(recorded))
			}
			output, _ := stampTestEnv(jobContainer(job, backupStampInitContainerName), "BLOODRAVEN_OUTPUT_URL")
			if !strings.Contains(legacy, output) {
				t.Fatalf("stamp writes %q, not the recorded %q", output, legacy)
			}
		})
	}
}

// fgWithGCSBackup is fgWithBackup with a third profile, "nightly-gcs", on
// GCS with Workload Identity (bucket "lion-backups", prefix "/prod/").
func fgWithGCSBackup() *v1beta1.MysqlFailoverGroup {
	return fgWithGCSProfile(gcsProfile("nightly-gcs", "mysql-backup", ""))
}

// fgWithEncryptedGCSBackup is fgWithGCSBackup with the GCS profile
// encrypting its dumps.
func fgWithEncryptedGCSBackup() *v1beta1.MysqlFailoverGroup {
	p := gcsProfile("nightly-gcs", "mysql-backup", "")
	p.Encryption = &v1beta1.BackupEncryptionSpec{
		Algorithm:              "AES-256-GCM",
		PassphraseSecretKeyRef: v1beta1.PassphraseSecretKeyRef{Name: "backup-passphrase", Key: "passphrase"},
	}
	return fgWithGCSProfile(p)
}

// fgWithAzureBackup is fgWithBackup with a third profile, "nightly-azure",
// on Azure Blob with Workload Identity (account "lionbackups", container
// "mysql", prefix "prod").
func fgWithAzureBackup() *v1beta1.MysqlFailoverGroup {
	return fgWithGCSProfile(azureProfile("nightly-azure", "mysql-backup", ""))
}

// fgWithEncryptedAzureBackup is fgWithAzureBackup with the Azure Blob
// profile encrypting its dumps.
func fgWithEncryptedAzureBackup() *v1beta1.MysqlFailoverGroup {
	p := azureProfile("nightly-azure", "mysql-backup", "")
	p.Encryption = &v1beta1.BackupEncryptionSpec{
		Algorithm:              "AES-256-GCM",
		PassphraseSecretKeyRef: v1beta1.PassphraseSecretKeyRef{Name: "backup-passphrase", Key: "passphrase"},
	}
	return fgWithGCSProfile(p)
}
