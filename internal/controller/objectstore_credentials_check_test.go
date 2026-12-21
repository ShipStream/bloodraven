package controller

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// testServiceAccountKey is a service account key in the JSON Google issues,
// with a freshly generated private key.
func testServiceAccountKey(t *testing.T) []byte {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	key, err := json.Marshal(map[string]string{
		"type":           "service_account",
		"project_id":     "lion-project",
		"private_key_id": "0123456789abcdef",
		"private_key":    string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"client_email":   "mysql-backup@lion-project.iam.gserviceaccount.com",
		"client_id":      "123456789",
		"token_uri":      "https://oauth2.googleapis.com/token",
	})
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func gcsCredsTestFG() *v1beta1.MysqlFailoverGroup {
	fg := newTestFG()
	fg.Spec.Backup = &v1beta1.BackupSpec{Profiles: []v1beta1.BackupProfile{gcsProfile("nightly", "", "gcs-key")}}
	return fg
}

func gcsCredsCondition(t *testing.T, r *MysqlFailoverGroupReconciler, fg *v1beta1.MysqlFailoverGroup) *metav1.Condition {
	t.Helper()
	var got v1beta1.MysqlFailoverGroup
	if err := r.Get(context.Background(), types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}, &got); err != nil {
		t.Fatal(err)
	}
	return apimeta.FindStatusCondition(got.Status.Conditions, v1beta1.ConditionGCSCredentialsReady)
}

// GCSCredentialsReady applies the check every Job step and archiver applies
// to credentials.json, so a key they refuse (a user's credentials, an
// external account configuration, not JSON) is reported before a Job fails.
func TestReconcileGCSCredentialsCondition(t *testing.T) {
	secret := func(data map[string][]byte) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "gcs-key", Namespace: "shared-lion"}, Data: data}
	}
	for _, tc := range []struct {
		name       string
		secret     *corev1.Secret
		wantStatus metav1.ConditionStatus
		wantInMsg  string
	}{
		{
			name:       "service account key",
			secret:     secret(map[string][]byte{"credentials.json": testServiceAccountKey(t)}),
			wantStatus: metav1.ConditionTrue,
			wantInMsg:  "service account key",
		},
		{
			name:       "missing secret",
			wantStatus: metav1.ConditionFalse,
			wantInMsg:  `spec.backup.profiles[nightly].storage.gcs.credentialsSecretName: Secret "gcs-key" not found`,
		},
		{
			name:       "empty key",
			secret:     secret(map[string][]byte{"credentials.json": []byte(" \n")}),
			wantStatus: metav1.ConditionFalse,
			wantInMsg:  `Secret "gcs-key" has no non-empty credentials.json`,
		},
		{
			name: "user credentials",
			secret: secret(map[string][]byte{"credentials.json": []byte(
				`{"type":"authorized_user","client_id":"c","client_secret":"s","refresh_token":"r"}`)}),
			wantStatus: metav1.ConditionFalse,
			wantInMsg:  `Secret "gcs-key" has a credentials.json that is not a service account key`,
		},
		{
			name: "external account configuration",
			secret: secret(map[string][]byte{"credentials.json": []byte(
				`{"type":"external_account","audience":"a","subject_token_type":"t","token_url":"https://sts.googleapis.com/v1/token","credential_source":{"file":"/tmp/t"}}`)}),
			wantStatus: metav1.ConditionFalse,
			wantInMsg:  "that is not a service account key",
		},
		{
			name:       "not JSON",
			secret:     secret(map[string][]byte{"credentials.json": []byte("not json")}),
			wantStatus: metav1.ConditionFalse,
			wantInMsg:  "that is not a service account key",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := gcsCredsTestFG()
			objs := []client.Object{fg}
			if tc.secret != nil {
				objs = append(objs, tc.secret)
			}
			r, _ := newReconciler(objs...)
			rec := record.NewFakeRecorder(10)
			r.Recorder = rec

			if err := r.reconcileObjectStoreCredentialsCondition(context.Background(), fg, v1beta1.BackupStorageGCS); err != nil {
				t.Fatal(err)
			}
			cond := gcsCredsCondition(t, r, fg)
			if cond == nil || cond.Status != tc.wantStatus {
				t.Fatalf("condition = %+v, want status %s", cond, tc.wantStatus)
			}
			if !strings.Contains(cond.Message, tc.wantInMsg) {
				t.Errorf("condition message = %q, want it to contain %q", cond.Message, tc.wantInMsg)
			}
			if strings.Contains(cond.Message, "PRIVATE KEY") || strings.Contains(cond.Message, `"s"`) {
				t.Errorf("condition message quotes the key: %q", cond.Message)
			}
			gotEvent := len(rec.Events) > 0
			if wantEvent := tc.wantStatus == metav1.ConditionFalse; gotEvent != wantEvent {
				t.Errorf("warning event emitted = %t, want %t", gotEvent, wantEvent)
			}
		})
	}
}

// A change to a Secret that S3CredentialsReady, GCSCredentialsReady or
// AzureBlobCredentialsReady reads (a profile's, or a direct restore source's) reconciles the group,
// so the condition follows the Secret being created, fixed or deleted
// instead of waiting for an unrelated change to the group.
func TestSecretToFailoverGroup_StorageCredentials(t *testing.T) {
	fg := newTestFG()
	fg.Spec.Backup = &v1beta1.BackupSpec{Profiles: []v1beta1.BackupProfile{
		gcsProfile("gcs", "", "gcs-key"),
		gcsProfile("gcs-wi", "mysql-backup", ""),
		{Name: "s3", Storage: v1beta1.BackupStorage{Type: v1beta1.BackupStorageS3, S3: &v1beta1.S3Storage{Bucket: "b", CredentialsSecretName: "s3-creds"}}},
		azureProfile("azure", "", "azure-key"),
		azureProfile("azure-wi", "mysql-archiver", ""),
	}}
	fg.Spec.InitFromBackup = &v1beta1.InitFromBackupSpec{Source: v1beta1.RestoreSource{
		GCS: &v1beta1.GCSStorage{Bucket: "import", Prefix: "dr/orders", CredentialsSecretName: "gcs-import-key"},
	}}
	fg.Spec.RestoreInPlace = &v1beta1.RestoreInPlaceSpec{Source: v1beta1.RestoreSource{
		S3: &v1beta1.S3Storage{Bucket: "import", Prefix: "dr/orders", CredentialsSecretName: "s3-import-creds"},
	}}
	r, _ := newReconciler(fg)

	for _, tc := range []struct {
		secret string
		want   bool
	}{
		{"gcs-key", true},
		{"s3-creds", true},
		{"gcs-import-key", true},
		{"s3-import-creds", true},
		{"azure-key", true},
		{"mysql-backup", false},
		{"mysql-archiver", false},
		{"unrelated", false},
	} {
		t.Run(tc.secret, func(t *testing.T) {
			s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: tc.secret, Namespace: fg.Namespace}}
			got := r.secretToFailoverGroup(context.Background(), s)
			if matched := len(got) == 1 && got[0].Name == fg.Name; matched != tc.want {
				t.Errorf("requests = %v, want a request for the group = %v", got, tc.want)
			}
		})
	}

	// After the bootstrap restore succeeded nothing reads its source, as
	// the conditions skip it.
	fg.Status.Restore = &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhaseSucceeded}
	if groupReferencesSecret(fg, "gcs-import-key") {
		t.Error("a finished bootstrap restore's source Secret still maps to the group")
	}
}
