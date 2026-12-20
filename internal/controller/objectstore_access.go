package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Native object store access (Google Cloud Storage and Azure Blob Storage)
// for the operator's Jobs and the PITR archiver. mysqlsh reaches neither
// with workload identity, so every such artifact is written and read by the
// operator image's own steps (backup-stamp, encrypt-upload in plaintext or
// encrypted mode, decrypt-download, dump-meta, artifact-cleanup,
// pitr-download and the sidecar's archiver), and mysqlsh only ever sees the
// Job's staging volume.

const (
	// Where a credentials Secret is mounted in a Job step
	// (BLOODRAVEN_GCS_CREDS_DIR, BLOODRAVEN_AZURE_CREDS_DIR), and the PITR
	// archive's own mounts (BLOODRAVEN_PITR_*_CREDS_DIR), kept apart from
	// the dump's as pitrAWSCredsMountDir is.
	backupGCSCredsMountPath   = "/run/bloodraven/gcs-creds"
	backupAzureCredsMountPath = "/run/bloodraven/azure-creds"
	pitrGCSCredsMountDir      = "/run/bloodraven/pitr-gcs-creds"
	pitrAzureCredsMountDir    = "/run/bloodraven/pitr-azure-creds"

	// gcsCredentialsSecretKey is the data key of a GCS credentials Secret.
	gcsCredentialsSecretKey = "credentials.json"
	// Azure credentials Secret keys; exactly one is set.
	azureStorageKeySecretKey = "AZURE_STORAGE_KEY"
	azureSASTokenSecretKey   = "AZURE_STORAGE_SAS_TOKEN"

	// azureWorkloadIdentityLabel opts a pod into the Azure Workload
	// Identity webhook, which projects the federated token and sets
	// AZURE_CLIENT_ID, AZURE_TENANT_ID and AZURE_FEDERATED_TOKEN_FILE.
	azureWorkloadIdentityLabel = "azure.workload.identity/use"
)

// nativeObjectStore reports a backend mysqlsh cannot reach, whose artifacts
// the operator image stages.
func nativeObjectStore(t v1beta1.BackupStorageType) bool {
	return t == v1beta1.BackupStorageGCS || t == v1beta1.BackupStorageAzureBlob
}

// objectAccess is how a pod reaches a native object store: the destination
// (an Azure storage account, the GCS bucket or Azure container, the
// endpoint) and the identity (a credentials Secret, or the ServiceAccount
// the pod runs as for workload identity).
type objectAccess struct {
	Type               v1beta1.BackupStorageType
	Account            string
	Bucket             string
	EndpointURL        string
	CredentialsSecret  string
	ServiceAccountName string
}

// objectAccessFor is the access a GCS or Azure Blob storage block names.
func objectAccessFor(gcs *v1beta1.GCSStorage, az *v1beta1.AzureBlobStorage) (objectAccess, string) {
	switch {
	case gcs != nil:
		return objectAccess{Type: v1beta1.BackupStorageGCS, Bucket: gcs.Bucket, EndpointURL: gcs.EndpointURL,
			CredentialsSecret: gcs.CredentialsSecretName, ServiceAccountName: gcs.ServiceAccountName}, gcs.Prefix
	case az != nil:
		return objectAccess{Type: v1beta1.BackupStorageAzureBlob, Account: az.StorageAccount, Bucket: az.Container, EndpointURL: az.EndpointURL,
			CredentialsSecret: az.CredentialsSecretName, ServiceAccountName: az.ServiceAccountName}, az.Prefix
	}
	return objectAccess{}, ""
}

// objectAccessForProfile is the access of a GCS or Azure Blob profile at
// its live destination, and the profile's prefix.
func objectAccessForProfile(profile *v1beta1.BackupProfile) (objectAccess, string, error) {
	if profile == nil {
		return objectAccess{}, "", fmt.Errorf("no profile")
	}
	switch profile.Storage.Type {
	case v1beta1.BackupStorageGCS:
		if profile.Storage.GCS == nil {
			return objectAccess{}, "", fmt.Errorf("profile %q storage.type=GCS but storage.gcs is nil", profile.Name)
		}
	case v1beta1.BackupStorageAzureBlob:
		if profile.Storage.AzureBlob == nil {
			return objectAccess{}, "", fmt.Errorf("profile %q storage.type=AzureBlob but storage.azureBlob is nil", profile.Name)
		}
	default:
		return objectAccess{}, "", fmt.Errorf("profile %q stores to %s, not a native object store", profile.Name, profile.Storage.Type)
	}
	a, prefix := objectAccessFor(profile.Storage.GCS, profile.Storage.AzureBlob)
	return a, prefix, nil
}

// objectAccessForArtifact is the access to a recorded GCS or Azure Blob
// artifact, and its key prefix: the bucket (or account and container) and
// endpoint its producing Job recorded, read with the identity the live
// profile supplies (as an S3 artifact takes only its credentials from the
// profile). Values are rendered literally (literalArtifactEnvValue).
func objectAccessForArtifact(storage *v1beta1.BackupArtifactStorage, profile *v1beta1.BackupProfile) (objectAccess, string, error) {
	if storage == nil || storage.Bucket == "" {
		return objectAccess{}, "", fmt.Errorf("%s artifact records no bucket or container", storageTypeOf(storage))
	}
	account, key, err := objectArtifactLocation(storage)
	if err != nil {
		return objectAccess{}, "", err
	}
	if profile == nil {
		return objectAccess{}, "", fmt.Errorf("the profile that supplies the %s identity is missing from spec.backup.profiles", storage.Type)
	}
	if profile.Storage.Type != storage.Type {
		return objectAccess{}, "", fmt.Errorf("profile %q now stores to %s, so it no longer supplies the %s identity the artifact is read with", profile.Name, profile.Storage.Type, storage.Type)
	}
	a, _, err := objectAccessForProfile(profile)
	if err != nil {
		return objectAccess{}, "", err
	}
	a.Account = literalArtifactEnvValue(account)
	a.Bucket = literalArtifactEnvValue(storage.Bucket)
	a.EndpointURL = literalArtifactEnvValue(storage.EndpointURL)
	return a, strings.Trim(key, "/"), nil
}

func storageTypeOf(storage *v1beta1.BackupArtifactStorage) v1beta1.BackupStorageType {
	if storage == nil {
		return ""
	}
	return storage.Type
}

// objectArtifactLocation splits a recorded GCS (gs://<bucket>/<key>/) or
// Azure Blob (azblob://<account>/<container>/<key>/) location and checks
// it names the recorded bucket or container. It returns the Azure storage
// account ("" for GCS) and the key.
func objectArtifactLocation(storage *v1beta1.BackupArtifactStorage) (account, key string, err error) {
	switch storage.Type {
	case v1beta1.BackupStorageGCS:
		bucket, key, ok := backupmeta.SplitGCSLocation(storage.Location)
		if !ok {
			return "", "", fmt.Errorf("GCS location %q is not gs://<bucket>/<key>/", storage.Location)
		}
		if bucket != storage.Bucket {
			return "", "", fmt.Errorf("location bucket %q differs from the recorded bucket %q", bucket, storage.Bucket)
		}
		return "", key, nil
	case v1beta1.BackupStorageAzureBlob:
		account, container, key, ok := backupmeta.SplitAzureLocation(storage.Location)
		if !ok {
			return "", "", fmt.Errorf("Azure Blob location %q is not azblob://<account>/<container>/<key>/", storage.Location)
		}
		if container != storage.Bucket {
			return "", "", fmt.Errorf("location container %q differs from the recorded container %q", container, storage.Bucket)
		}
		return account, key, nil
	}
	return "", "", fmt.Errorf("storage type %q is not a native object store", storage.Type)
}

// jobEnv is the env of a Job step that opens the store
// (storageConfigFromEnv, artifact cleanup).
func (a objectAccess) jobEnv() []corev1.EnvVar {
	return a.env("BLOODRAVEN_", backupGCSCredsMountPath, backupAzureCredsMountPath)
}

// pitrEnv is the env of an archive reader or writer (sidecar,
// pitr-download, the binding check).
func (a objectAccess) pitrEnv() []corev1.EnvVar {
	return a.env("BLOODRAVEN_PITR_", pitrGCSCredsMountDir, pitrAzureCredsMountDir)
}

func (a objectAccess) env(prefix, gcsCreds, azureCreds string) []corev1.EnvVar {
	var env []corev1.EnvVar
	add := func(name, value string) {
		if value != "" {
			env = append(env, corev1.EnvVar{Name: prefix + name, Value: value})
		}
	}
	switch a.Type {
	case v1beta1.BackupStorageGCS:
		env = append(env, corev1.EnvVar{Name: prefix + "GCS_BUCKET", Value: a.Bucket})
		add("GCS_ENDPOINT_URL", a.EndpointURL)
		if a.CredentialsSecret != "" {
			add("GCS_CREDS_DIR", gcsCreds)
		}
	case v1beta1.BackupStorageAzureBlob:
		env = append(env,
			corev1.EnvVar{Name: prefix + "AZURE_ACCOUNT", Value: a.Account},
			corev1.EnvVar{Name: prefix + "AZURE_CONTAINER", Value: a.Bucket},
		)
		add("AZURE_ENDPOINT_URL", a.EndpointURL)
		if a.CredentialsSecret != "" {
			add("AZURE_CREDS_DIR", azureCreds)
		}
	}
	return env
}

// credsVolume projects the credentials Secret: GCS's one key, or the Azure
// Secret whole (it holds one of two keys). mode and optional differ between
// Jobs (0400) and the MySQL pods (0444 for the non-root sidecar, optional
// so a missing Secret does not keep MySQL from starting).
func (a objectAccess) credsVolume(name string, mode int32, optional bool) corev1.Volume {
	src := &corev1.SecretVolumeSource{SecretName: a.CredentialsSecret, DefaultMode: ptr32(mode)}
	if a.Type == v1beta1.BackupStorageGCS {
		src.Items = []corev1.KeyToPath{{Key: gcsCredentialsSecretKey, Path: gcsCredentialsSecretKey}}
	}
	if optional {
		src.Optional = boolPtr(true)
	}
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Secret: src}}
}

func (a objectAccess) volumeNames() (job, pitr string) {
	if a.Type == v1beta1.BackupStorageAzureBlob {
		return "azure-creds", "pitr-azure-creds"
	}
	return "gcs-creds", "pitr-gcs-creds"
}

func (a objectAccess) mountPaths() (job, pitr string) {
	if a.Type == v1beta1.BackupStorageAzureBlob {
		return backupAzureCredsMountPath, pitrAzureCredsMountDir
	}
	return backupGCSCredsMountPath, pitrGCSCredsMountDir
}

// jobVolumes and jobMounts mount the credentials Secret, if any, for a Job
// step.
func (a objectAccess) jobVolumes() []corev1.Volume {
	if a.CredentialsSecret == "" {
		return nil
	}
	name, _ := a.volumeNames()
	return []corev1.Volume{a.credsVolume(name, 0o400, false)}
}

func (a objectAccess) jobMounts() []corev1.VolumeMount {
	if a.CredentialsSecret == "" {
		return nil
	}
	name, _ := a.volumeNames()
	path, _ := a.mountPaths()
	return []corev1.VolumeMount{{Name: name, MountPath: path, ReadOnly: true}}
}

// namedJobCreds mounts the credentials Secret under a volume name of the
// caller's (a container whose volumes are its own, such as dump-meta).
func (a objectAccess) namedJobCreds(name string) ([]corev1.Volume, []corev1.VolumeMount) {
	if a.CredentialsSecret == "" {
		return nil, nil
	}
	path, _ := a.mountPaths()
	return []corev1.Volume{a.credsVolume(name, 0o400, false)}, []corev1.VolumeMount{{Name: name, MountPath: path, ReadOnly: true}}
}

// pitrVolumes and pitrMounts mount the credentials Secret, if any, for an
// archive reader in a Job (pitr-download, the binding check).
func (a objectAccess) pitrVolumes() []corev1.Volume {
	if a.CredentialsSecret == "" {
		return nil
	}
	_, name := a.volumeNames()
	return []corev1.Volume{a.credsVolume(name, 0o400, false)}
}

func (a objectAccess) pitrMounts() []corev1.VolumeMount {
	if a.CredentialsSecret == "" {
		return nil
	}
	_, name := a.volumeNames()
	_, path := a.mountPaths()
	return []corev1.VolumeMount{{Name: name, MountPath: path, ReadOnly: true}}
}

// sidecarVolumes and sidecarMounts are the archiver's credentials on the
// MySQL pods: readable by the non-root sidecar without a pod fsGroup, as
// the S3 credentials are, and optional, as the archive key is: a missing
// Secret leaves mysqld running and the archiver failing closed at store
// init, instead of keeping the MySQL pod from starting.
func (a objectAccess) sidecarVolumes() []corev1.Volume {
	if a.CredentialsSecret == "" {
		return nil
	}
	_, name := a.volumeNames()
	return []corev1.Volume{a.credsVolume(name, 0o444, true)}
}

// workloadIdentity reports access through the pod's ServiceAccount.
func (a objectAccess) workloadIdentity() bool { return a.CredentialsSecret == "" }

// applyIdentity makes the pod run as the access's ServiceAccount, the
// identity GKE Workload Identity and Azure Workload Identity hand out
// credentials for, and labels an Azure pod for the Workload Identity
// webhook. The pod keeps AutomountServiceAccountToken off: the GKE metadata
// server identifies a pod without its token, and the Azure webhook
// projects a token volume of its own.
func (a objectAccess) applyIdentity(tmpl *corev1.PodTemplateSpec) {
	var p podIdentity
	_ = p.need(&a, "")
	p.apply(tmpl)
}

// podIdentity collects the ServiceAccount every native object store step
// of one pod needs. A step with a credentials Secret needs none; one
// without needs the pod to run as its serviceAccountName ("" is the
// namespace's default). A pod runs as one ServiceAccount, so two steps
// that need different ones (a restore whose dump and PITR archive profiles
// name different ServiceAccounts) cannot share a pod and are refused.
type podIdentity struct {
	set   bool
	name  string
	why   string
	azure bool
}

func (p *podIdentity) need(a *objectAccess, why string) error {
	if a == nil || !a.workloadIdentity() {
		return nil
	}
	if a.Type == v1beta1.BackupStorageAzureBlob {
		p.azure = true
	}
	if p.set && p.name != a.ServiceAccountName {
		return fmt.Errorf("%s needs the pod to run as ServiceAccount %s for workload identity, but %s needs %s; one pod runs as one ServiceAccount: "+
			"name the same serviceAccountName on both profiles, or give one a credentialsSecretName",
			why, describeServiceAccount(a.ServiceAccountName), p.why, describeServiceAccount(p.name))
	}
	p.set, p.name, p.why = true, a.ServiceAccountName, why
	return nil
}

func (p *podIdentity) apply(tmpl *corev1.PodTemplateSpec) {
	if p.set && p.name != "" {
		tmpl.Spec.ServiceAccountName = p.name
	}
	if p.azure {
		if tmpl.Labels == nil {
			tmpl.Labels = map[string]string{}
		} else {
			// The template's labels are often the Job's own map.
			labels := make(map[string]string, len(tmpl.Labels)+1)
			for k, v := range tmpl.Labels {
				labels[k] = v
			}
			tmpl.Labels = labels
		}
		tmpl.Labels[azureWorkloadIdentityLabel] = "true"
	}
}

func describeServiceAccount(name string) string {
	if name == "" {
		return "the namespace's default"
	}
	return fmt.Sprintf("%q", name)
}

// objectStorageField is the spelling of a native object store's block in
// BackupStorage and RestoreSource ("gcs" or "azureBlob").
func objectStorageField(typ v1beta1.BackupStorageType) string {
	if typ == v1beta1.BackupStorageAzureBlob {
		return "azureBlob"
	}
	return "gcs"
}

// objectCredentialRefs lists the GCS and Azure Blob credentialsSecretName
// references a Job can still read: the backup profiles', and the direct
// restore sources' as s3CredentialRefs lists them.
func objectCredentialRefs(fg *v1beta1.MysqlFailoverGroup, typ v1beta1.BackupStorageType) []s3CredentialRef {
	var refs []s3CredentialRef
	add := func(field string, gcs *v1beta1.GCSStorage, az *v1beta1.AzureBlobStorage) {
		a, _ := objectAccessFor(gcs, az)
		if a.Type == typ && a.CredentialsSecret != "" {
			refs = append(refs, s3CredentialRef{field: fmt.Sprintf(field, objectStorageField(typ)), secret: a.CredentialsSecret})
		}
	}
	if fg.Spec.Backup != nil {
		for _, p := range fg.Spec.Backup.Profiles {
			add("spec.backup.profiles["+p.Name+"].storage.%s.credentialsSecretName", p.Storage.GCS, p.Storage.AzureBlob)
		}
	}
	if in := fg.Spec.InitFromBackup; in != nil && !initRestoreSucceeded(fg) {
		add("spec.initFromBackup.source.%s.credentialsSecretName", in.Source.GCS, in.Source.AzureBlob)
	}
	if in := fg.Spec.RestoreInPlace; in != nil {
		add("spec.restoreInPlace.source.%s.credentialsSecretName", in.Source.GCS, in.Source.AzureBlob)
	}
	return refs
}

// objectCredentialProblem is why a Job would reject Secret s of a typ
// store, or "".
func objectCredentialProblem(typ v1beta1.BackupStorageType, s *corev1.Secret) string {
	nonEmpty := func(k string) bool { return strings.TrimSpace(string(s.Data[k])) != "" }
	switch typ {
	case v1beta1.BackupStorageGCS:
		if !nonEmpty(gcsCredentialsSecretKey) {
			return "has no non-empty " + gcsCredentialsSecretKey
		}
		// The check every Job step and the archiver apply: a service
		// account key, not a user's credentials or an external account
		// configuration.
		if err := sidecar.CheckGCSServiceAccountKey(s.Data[gcsCredentialsSecretKey]); err != nil {
			return "has a " + gcsCredentialsSecretKey + " that is not a service account key: " + err.Error()
		}
	case v1beta1.BackupStorageAzureBlob:
		key, sas := nonEmpty(azureStorageKeySecretKey), nonEmpty(azureSASTokenSecretKey)
		switch {
		case key && sas:
			return "sets both " + azureStorageKeySecretKey + " and " + azureSASTokenSecretKey
		case !key && !sas:
			return "has no non-empty " + azureStorageKeySecretKey + " or " + azureSASTokenSecretKey
		}
	}
	return ""
}

// objectCredentialConditions are the condition, event and complete
// message of each native store's credentials check.
var objectCredentialConditions = map[v1beta1.BackupStorageType]struct {
	condition, event, ready string
}{
	v1beta1.BackupStorageGCS: {v1beta1.ConditionGCSCredentialsReady, v1beta1.EventGCSCredentialsIncomplete,
		"every GCS credentialsSecretName has a service account key in " + gcsCredentialsSecretKey},
	v1beta1.BackupStorageAzureBlob: {v1beta1.ConditionAzureBlobCredentialsReady, v1beta1.EventAzureBlobCredentialsIncomplete,
		"every Azure Blob credentialsSecretName has exactly one of " + azureStorageKeySecretKey + " and " + azureSASTokenSecretKey},
}

// reconcileObjectStoreCredentialsConditions reports incomplete GCS and
// Azure Blob credentials Secrets as Warning events and the
// GCSCredentialsReady and AzureBlobCredentialsReady conditions, and drops
// a condition when nothing names a Secret of its store.
func (r *MysqlFailoverGroupReconciler) reconcileObjectStoreCredentialsConditions(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	for _, typ := range []v1beta1.BackupStorageType{v1beta1.BackupStorageGCS, v1beta1.BackupStorageAzureBlob} {
		if err := r.reconcileObjectStoreCredentialsCondition(ctx, fg, typ); err != nil {
			return err
		}
	}
	return nil
}

func (r *MysqlFailoverGroupReconciler) reconcileObjectStoreCredentialsCondition(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, typ v1beta1.BackupStorageType) error {
	meta := objectCredentialConditions[typ]
	var cond *metav1.Condition
	if refs := objectCredentialRefs(fg, typ); len(refs) > 0 {
		var problems []string
		for _, ref := range refs {
			var s corev1.Secret
			err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: ref.secret}, &s)
			if apierrors.IsNotFound(err) {
				problems = append(problems, fmt.Sprintf("%s: Secret %q not found", ref.field, ref.secret))
				continue
			}
			if err != nil {
				return fmt.Errorf("get %s credentials secret %s: %w", typ, ref.secret, err)
			}
			if problem := objectCredentialProblem(typ, &s); problem != "" {
				problems = append(problems, fmt.Sprintf("%s: Secret %q %s", ref.field, ref.secret, problem))
			}
		}
		sort.Strings(problems)
		cond = &metav1.Condition{
			Type:               meta.condition,
			Status:             metav1.ConditionTrue,
			Reason:             v1beta1.ReasonCredentialsComplete,
			Message:            meta.ready,
			ObservedGeneration: fg.Generation,
			LastTransitionTime: metav1.Now(),
		}
		if len(problems) > 0 {
			cond.Status = metav1.ConditionFalse
			cond.Reason = v1beta1.ReasonCredentialsIncomplete
			cond.Message = "backup, restore, verification and cleanup Jobs of these profiles will fail; a credentials Secret is never replaced by workload identity: " +
				strings.Join(problems, "; ")
			if r.Recorder != nil {
				r.Recorder.Event(fg, corev1.EventTypeWarning, meta.event, cond.Message)
			}
		}
	}
	return k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, &fresh); err != nil {
			return err
		}
		before := fresh.Status.DeepCopy()
		if cond != nil {
			setCondition(&fresh.Status.Conditions, *cond)
		} else {
			removeCondition(&fresh.Status.Conditions, meta.condition)
		}
		if equality.Semantic.DeepEqual(before, &fresh.Status) {
			return nil
		}
		return r.Status().Update(ctx, &fresh)
	})
}

// applyPITRPodIdentity makes a MySQL pod run as the ServiceAccount its GCS
// or Azure Blob archive is reached with, and labels it for the Azure
// Workload Identity webhook, when the render reaches the archive through
// workload identity.
func applyPITRPodIdentity(tmpl *corev1.PodTemplateSpec, in pitrRenderInputs) {
	if in.CredentialsSecret != "" {
		return
	}
	switch v1beta1.BackupStorageType(in.StorageType) {
	case v1beta1.BackupStorageGCS, v1beta1.BackupStorageAzureBlob:
		a := objectAccess{Type: v1beta1.BackupStorageType(in.StorageType), ServiceAccountName: in.ServiceAccountName}
		a.applyIdentity(tmpl)
	}
}
