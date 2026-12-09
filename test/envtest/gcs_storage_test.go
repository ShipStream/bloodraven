//go:build envtest

package envtest

import (
	"testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// GCS backup storage at admission: the storage union admits exactly one
// backend matching its type, and a GCS profile names at most one of a
// credentials Secret and a Workload Identity ServiceAccount.
func TestEnvtest_GCSBackupStorageAdmission(t *testing.T) {
	ns := "envtest-gcs-storage"
	ensureNamespace(t, ns)

	gcs := func(name string, mutate func(*v1beta1.BackupStorage)) *v1beta1.MysqlFailoverGroup {
		fg := newTestFG(ns)
		fg.Name = name
		storage := v1beta1.BackupStorage{Type: v1beta1.BackupStorageGCS, GCS: &v1beta1.GCSStorage{
			Bucket: "lion-backups", Prefix: "prod", ServiceAccountName: "mysql-backup",
		}}
		if mutate != nil {
			mutate(&storage)
		}
		fg.Spec.Backup = &v1beta1.BackupSpec{Profiles: []v1beta1.BackupProfile{{Name: "nightly", Storage: storage}}}
		return fg
	}

	if err := k8sClient.Create(ctx, gcs("gcs-wi", nil)); err != nil {
		t.Fatalf("GCS profile with Workload Identity: %v", err)
	}
	if err := k8sClient.Create(ctx, gcs("gcs-key", func(s *v1beta1.BackupStorage) {
		s.GCS.ServiceAccountName, s.GCS.CredentialsSecretName = "", "gcs-key"
	})); err != nil {
		t.Fatalf("GCS profile with a service account key: %v", err)
	}
	if err := k8sClient.Create(ctx, gcs("gcs-ambient", func(s *v1beta1.BackupStorage) {
		s.GCS.ServiceAccountName = ""
	})); err != nil {
		t.Fatalf("GCS profile with the namespace's default ServiceAccount: %v", err)
	}

	wantRefused(t, "both a key and a ServiceAccount", k8sClient.Create(ctx, gcs("gcs-both", func(s *v1beta1.BackupStorage) {
		s.GCS.CredentialsSecretName = "gcs-key"
	})), "at most one of credentialsSecretName")
	wantRefused(t, "type GCS without gcs", k8sClient.Create(ctx, gcs("gcs-missing", func(s *v1beta1.BackupStorage) {
		s.GCS = nil
	})), "exactly one of s3, pvc or gcs")
	wantRefused(t, "type GCS with s3 too", k8sClient.Create(ctx, gcs("gcs-and-s3", func(s *v1beta1.BackupStorage) {
		s.S3 = &v1beta1.S3Storage{Bucket: "b", CredentialsSecretName: "s3"}
	})), "exactly one of s3, pvc or gcs")
	wantRefused(t, "type S3 with gcs", k8sClient.Create(ctx, gcs("s3-with-gcs", func(s *v1beta1.BackupStorage) {
		s.Type = v1beta1.BackupStorageS3
		s.S3 = &v1beta1.S3Storage{Bucket: "b", CredentialsSecretName: "s3"}
	})), "exactly one of s3, pvc or gcs")
	wantRefused(t, "an uppercase bucket", k8sClient.Create(ctx, gcs("gcs-bucket", func(s *v1beta1.BackupStorage) {
		s.GCS.Bucket = "Lion"
	})), "bucket")
	wantRefused(t, "a dot-dot prefix", k8sClient.Create(ctx, gcs("gcs-prefix", func(s *v1beta1.BackupStorage) {
		s.GCS.Prefix = "a/../b"
	})), "prefix")
	wantRefused(t, "an endpoint with credentials", k8sClient.Create(ctx, gcs("gcs-endpoint", func(s *v1beta1.BackupStorage) {
		s.GCS.EndpointURL = "https://user:pw@storage.example"
	})), "endpointURL")

	// A direct GCS restore source is one of the restore source alternatives.
	direct := newTestFG(ns)
	direct.Name = "gcs-restore"
	direct.Spec.InitFromBackup = &v1beta1.InitFromBackupSpec{Source: v1beta1.RestoreSource{GCS: &v1beta1.GCSStorage{Bucket: "lion-backups", Prefix: "dr/orders-1"}}}
	if err := k8sClient.Create(ctx, direct); err != nil {
		t.Fatalf("direct GCS restore source: %v", err)
	}
	two := newTestFG(ns)
	two.Name = "gcs-restore-two"
	two.Spec.InitFromBackup = &v1beta1.InitFromBackupSpec{Source: v1beta1.RestoreSource{
		GCS: &v1beta1.GCSStorage{Bucket: "lion-backups", Prefix: "dr/orders-1"},
		S3:  &v1beta1.S3Storage{Bucket: "b", Prefix: "p", CredentialsSecretName: "s3"},
	}}
	wantRefused(t, "two restore sources", k8sClient.Create(ctx, two), "exactly one of backupRef, s3, pvc, or gcs")
}
