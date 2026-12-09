package controller

import (
	"context"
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

// A backup always has a namespace; one without is refused rather than
// written to "ns_/<name>".
func TestBuildBackupJobRefusesBackupWithoutNamespace(t *testing.T) {
	fg := fgWithBackup()
	mb := backupCR("nightly-1", fg.Name, fg.Spec.Backup.Profiles[0].Name)
	mb.Namespace = ""
	_, err := BuildBackupJob(BackupJobInputs{FailoverGroup: fg, Profile: fg.Spec.Backup.Profiles[0], Backup: mb,
		SourceSite: "pdx", CredsSecretName: "creds", ScriptsConfigMapName: "scripts"})
	if err == nil || !strings.Contains(err.Error(), "no namespace") {
		t.Fatalf("err = %v, want a refusal naming the missing namespace", err)
	}
}

// #270 compatibility: a backup launched by an earlier release recorded its
// dump at "<prefix>/<name>". When its Job is deleted mid-run, the
// replacement writes there too, not at the new layout, so the immutable
// status.artifactStorage still names the artifact. A profile edited since
// the launch still refuses the replacement: the legacy layout is used only
// when it reproduces the recorded destination exactly.
func TestBackupReplacementJobKeepsLegacyLocation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		editPrefix bool
	}{{name: "recorded legacy location"}, {name: "legacy location under an edited prefix", editPrefix: true}} {
		t.Run(tc.name, func(t *testing.T) {
			name := "legacy-run"
			if tc.editPrefix {
				name = "legacy-moved"
			}
			r, c, key := runningBackup(t, name)
			ctx := context.Background()
			legacy := "lion/" + name
			b := readBackupByKey(t, c, key)
			if b.Status.ArtifactStorage.Location != "lion/ns_ns/"+name {
				t.Fatalf("setup: launched at %q, want the namespace layout", b.Status.ArtifactStorage.Location)
			}
			b.Status.ArtifactStorage.Location = legacy
			if err := c.Status().Update(ctx, b); err != nil {
				t.Fatal(err)
			}
			if tc.editPrefix {
				var fg v1beta1.MysqlFailoverGroup
				if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: "lion"}, &fg); err != nil {
					t.Fatal(err)
				}
				fg.Spec.Backup.Profiles[0].Storage.S3.Prefix = "elsewhere"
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
			if tc.editPrefix {
				ready := apiMeta.FindStatusCondition(got.Status.Conditions, v1beta1.ConditionReady)
				if got.Status.Phase != v1beta1.BackupPhaseFailed || ready == nil || ready.Reason != v1beta1.ReasonBuildJobFailed {
					t.Fatalf("phase %q Ready %+v, want Failed/BuildJobFailed", got.Status.Phase, ready)
				}
				if !apierrors.IsNotFound(getErr) {
					t.Fatalf("a replacement Job was created at another destination: %v", getErr)
				}
				return
			}
			if getErr != nil {
				t.Fatalf("no replacement Job: %v", getErr)
			}
			if got.Status.Phase != v1beta1.BackupPhaseRunning || got.Status.ArtifactStorage.Location != legacy {
				t.Fatalf("phase %q location %q, want Running at %q", got.Status.Phase, got.Status.ArtifactStorage.Location, legacy)
			}
			for _, container := range []string{backupStampInitContainerName, backupJobContainerName} {
				if output, _ := stampTestEnv(jobContainer(job, container), "BLOODRAVEN_OUTPUT_URL"); output != legacy {
					t.Fatalf("%s writes %q, want the recorded %q", container, output, legacy)
				}
			}
		})
	}
}
