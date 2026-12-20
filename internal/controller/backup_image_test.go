package controller

import (
	"context"
	"os"
	"regexp"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// The default backup image is the sites' default image (issue #327): a
// multi-arch index, and a verification's ephemeral mysqld runs the same
// server version as the sites it verifies.
func TestDefaultBackupImageIsTheSitesDefaultImage(t *testing.T) {
	if v1beta1.DefaultBackupImage != "mysql:9.7" {
		t.Errorf("DefaultBackupImage = %q, want mysql:9.7", v1beta1.DefaultBackupImage)
	}
	if v1beta1.DefaultBackupImage != defaultMySQLImage {
		t.Errorf("DefaultBackupImage = %q, the sites' default image is %q", v1beta1.DefaultBackupImage, defaultMySQLImage)
	}
	if got := backupImage(&v1beta1.MysqlFailoverGroup{}); got != v1beta1.DefaultBackupImage {
		t.Errorf("backupImage without spec.backup = %q, want %q", got, v1beta1.DefaultBackupImage)
	}
}

// The CRD default of spec.backup.image (the value the API server stores on
// every group that leaves it unset) is the operator's fallback, in every
// served version.
func TestCRDBackupImageDefaultIsDefaultBackupImage(t *testing.T) {
	raw, err := os.ReadFile("../../config/crd/bases/shipstream.io_mysqlfailovergroups.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatal(err)
	}
	if len(crd.Spec.Versions) == 0 {
		t.Fatal("CRD has no versions")
	}
	for _, v := range crd.Spec.Versions {
		image := v.Schema.OpenAPIV3Schema.Properties["spec"].Properties["backup"].Properties["image"]
		if image.Default == nil || string(image.Default.Raw) != `"`+v1beta1.DefaultBackupImage+`"` {
			t.Errorf("%s: spec.backup.image default = %v, want %q", v.Name, image.Default, v1beta1.DefaultBackupImage)
		}
	}
}

// Every mysqlsh a backup-image container runs starts with --no-defaults:
// the Docker Official Image's /etc/my.cnf has a [client] socket, which
// mysqlsh reads and connects to at start, exiting before the script runs.
func TestBackupImageJobsRunMysqlshWithoutOptionFiles(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	t.Cleanup(func() { SetOperatorImageDefaults("", "") })

	assertCommand := func(t *testing.T, fg *v1beta1.MysqlFailoverGroup, spec corev1.PodSpec, wantScript string) {
		t.Helper()
		found := false
		for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
			if c.Image != backupImage(fg) {
				continue
			}
			found = true
			if len(c.Command) < 2 || c.Command[0] != "mysqlsh" || c.Command[1] != "--no-defaults" {
				t.Errorf("container %s command = %q, want mysqlsh --no-defaults first", c.Name, c.Command)
				continue
			}
			if got := c.Command[len(c.Command)-1]; got != backupScriptsMountPath+"/"+wantScript {
				t.Errorf("container %s runs %q, want %q", c.Name, got, backupScriptsMountPath+"/"+wantScript)
			}
		}
		if !found {
			t.Errorf("no container runs the backup image %q", backupImage(fg))
		}
	}

	for _, encrypted := range []bool{false, true} {
		fg := fgWithBackup()
		if encrypted {
			fg = fgWithEncryptedBackup()
		}
		backup := &v1beta1.MysqlBackup{
			ObjectMeta: metav1.ObjectMeta{Name: "lion-nightly-abc", Namespace: "ns"},
			Spec: v1beta1.MysqlBackupSpec{
				FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "lion"},
				ProfileName:      "nightly-s3",
			},
		}
		job, err := BuildBackupJob(BackupJobInputs{
			DumpKeySecretName:    testDumpKeySecret,
			FailoverGroup:        fg,
			Profile:              fg.Spec.Backup.Profiles[0],
			Backup:               backup,
			SourceSite:           "pdx",
			CredsSecretName:      "mysql-creds",
			ScriptsConfigMapName: "backup-scripts",
		})
		if err != nil {
			t.Fatalf("BuildBackupJob (encrypted=%v): %v", encrypted, err)
		}
		assertCommand(t, fg, job.Spec.Template.Spec, "dump.py")
	}

	fg := fgWithBackup()
	r, _ := newReconciler(fg)
	job, err := r.buildRestoreJobSpec(context.Background(), fg, restoreJobInputs{
		TargetSite: "iad",
		CredsName:  "mysql-creds",
		Source: v1beta1.RestoreSource{
			PVC: &v1beta1.InitFromBackupPVCSource{ClaimName: "restore-source", SubPath: "dump"},
		},
	})
	if err != nil {
		t.Fatalf("buildRestoreJobSpec: %v", err)
	}
	assertCommand(t, fg, job.Spec.Template.Spec, "restore.py")

	// The verification Job runs verify.sh, which runs restore.py with mysqlsh.
	mysqlsh := regexp.MustCompile(`(?m)^[^#\n]*\bmysqlsh\b(.*)$`)
	calls := mysqlsh.FindAllStringSubmatch(BackupVerifyScript(), -1)
	if len(calls) == 0 {
		t.Fatal("verify.sh runs no mysqlsh")
	}
	for _, call := range calls {
		if !regexp.MustCompile(`^\s+--no-defaults\b`).MatchString(call[1]) {
			t.Errorf("verify.sh runs mysqlsh without --no-defaults first: %q", call[0])
		}
	}
}
