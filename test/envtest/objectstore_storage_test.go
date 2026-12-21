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
	})), "exactly one of s3, pvc, gcs or azureBlob")
	wantRefused(t, "type GCS with s3 too", k8sClient.Create(ctx, gcs("gcs-and-s3", func(s *v1beta1.BackupStorage) {
		s.S3 = &v1beta1.S3Storage{Bucket: "b", CredentialsSecretName: "s3"}
	})), "exactly one of s3, pvc, gcs or azureBlob")
	wantRefused(t, "type S3 with gcs", k8sClient.Create(ctx, gcs("s3-with-gcs", func(s *v1beta1.BackupStorage) {
		s.Type = v1beta1.BackupStorageS3
		s.S3 = &v1beta1.S3Storage{Bucket: "b", CredentialsSecretName: "s3"}
	})), "exactly one of s3, pvc, gcs or azureBlob")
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
	wantRefused(t, "two restore sources", k8sClient.Create(ctx, two), "exactly one of backupRef, s3, pvc, gcs, or azureBlob")
}

// Azure Blob storage at admission, as for GCS: one backend matching the
// type, at most one identity, account and container grammar.
func TestEnvtest_AzureBlobBackupStorageAdmission(t *testing.T) {
	ns := "envtest-azure-storage"
	ensureNamespace(t, ns)
	az := func(name string, mutate func(*v1beta1.BackupStorage)) *v1beta1.MysqlFailoverGroup {
		fg := newTestFG(ns)
		fg.Name = name
		storage := v1beta1.BackupStorage{Type: v1beta1.BackupStorageAzureBlob, AzureBlob: &v1beta1.AzureBlobStorage{
			StorageAccount: "lionbackups", Container: "mysql", Prefix: "prod", ServiceAccountName: "mysql-backup",
		}}
		if mutate != nil {
			mutate(&storage)
		}
		fg.Spec.Backup = &v1beta1.BackupSpec{Profiles: []v1beta1.BackupProfile{{Name: "nightly", Storage: storage}}}
		return fg
	}
	if err := k8sClient.Create(ctx, az("az-wi", nil)); err != nil {
		t.Fatalf("Azure Blob profile with Workload Identity: %v", err)
	}
	if err := k8sClient.Create(ctx, az("az-key", func(s *v1beta1.BackupStorage) {
		s.AzureBlob.ServiceAccountName, s.AzureBlob.CredentialsSecretName = "", "az-key"
	})); err != nil {
		t.Fatalf("Azure Blob profile with a key Secret: %v", err)
	}
	wantRefused(t, "both a Secret and a ServiceAccount", k8sClient.Create(ctx, az("az-both", func(s *v1beta1.BackupStorage) {
		s.AzureBlob.CredentialsSecretName = "az-key"
	})), "at most one of credentialsSecretName")
	wantRefused(t, "type AzureBlob without azureBlob", k8sClient.Create(ctx, az("az-missing", func(s *v1beta1.BackupStorage) {
		s.AzureBlob = nil
	})), "exactly one of s3, pvc, gcs or azureBlob")
	wantRefused(t, "an uppercase account", k8sClient.Create(ctx, az("az-account", func(s *v1beta1.BackupStorage) {
		s.AzureBlob.StorageAccount = "Lion"
	})), "storageAccount")
	wantRefused(t, "a container with a double hyphen", k8sClient.Create(ctx, az("az-container", func(s *v1beta1.BackupStorage) {
		s.AzureBlob.Container = "my--sql"
	})), "container")
	direct := newTestFG(ns)
	direct.Name = "az-restore"
	direct.Spec.InitFromBackup = &v1beta1.InitFromBackupSpec{Source: v1beta1.RestoreSource{AzureBlob: &v1beta1.AzureBlobStorage{
		StorageAccount: "lionbackups", Container: "mysql", Prefix: "dr/orders-1"}}}
	if err := k8sClient.Create(ctx, direct); err != nil {
		t.Fatalf("direct Azure Blob restore source: %v", err)
	}
}
