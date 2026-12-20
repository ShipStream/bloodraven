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
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Google Cloud Storage access for the operator's Jobs and the PITR
// archiver. mysqlsh cannot reach GCS, so every GCS artifact is written and
// read by the operator image's own steps (backup-stamp, encrypt-upload in
// plaintext or encrypted mode, decrypt-download, dump-meta, artifact-cleanup,
// pitr-download and the sidecar's archiver), and mysqlsh only ever sees the
// Job's staging volume.

const (
	// backupGCSCredsMountPath is where a GCS credentials Secret is mounted
	// in a Job step (BLOODRAVEN_GCS_CREDS_DIR).
	backupGCSCredsMountPath = "/run/bloodraven/gcs-creds"
	// pitrGCSCredsMountDir is the PITR archive's GCS credentials mount
	// (BLOODRAVEN_PITR_GCS_CREDS_DIR), kept apart from the dump's as
	// pitrAWSCredsMountDir is.
	pitrGCSCredsMountDir = "/run/bloodraven/pitr-gcs-creds"

	gcsCredsVolumeName     = "gcs-creds"
	pitrGCSCredsVolumeName = "pitr-gcs-creds"
)

// gcsAccess is how a pod reaches a GCS bucket: the destination (bucket,
// endpoint) and the identity (a credentials Secret, or the ServiceAccount
// the pod runs as for Workload Identity).
type gcsAccess struct {
	Bucket             string
	EndpointURL        string
	CredentialsSecret  string
	ServiceAccountName string
}

// gcsAccessForProfile is the access of a GCS profile at its live
// destination.
func gcsAccessForProfile(profile *v1beta1.BackupProfile) (gcsAccess, error) {
	if profile == nil || profile.Storage.GCS == nil {
		name := ""
		if profile != nil {
			name = profile.Name
		}
		return gcsAccess{}, fmt.Errorf("profile %q storage.type=GCS but storage.gcs is nil", name)
	}
	g := profile.Storage.GCS
	return gcsAccess{Bucket: g.Bucket, EndpointURL: g.EndpointURL, CredentialsSecret: g.CredentialsSecretName, ServiceAccountName: g.ServiceAccountName}, nil
}

// gcsAccessForArtifact is the access to a recorded GCS artifact: the
// bucket and endpoint its producing Job recorded, read with the identity
// the live profile supplies (as an S3 artifact takes only its credentials
// from the profile).
func gcsAccessForArtifact(storage *v1beta1.BackupArtifactStorage, profile *v1beta1.BackupProfile) (gcsAccess, error) {
	if storage == nil || storage.Bucket == "" {
		return gcsAccess{}, fmt.Errorf("GCS artifact records no bucket")
	}
	if profile == nil {
		return gcsAccess{}, fmt.Errorf("the profile that supplies the GCS identity is missing from spec.backup.profiles")
	}
	if profile.Storage.Type != v1beta1.BackupStorageGCS || profile.Storage.GCS == nil {
		return gcsAccess{}, fmt.Errorf("profile %q now stores to %s, so it no longer supplies the GCS identity the artifact is read with", profile.Name, profile.Storage.Type)
	}
	a, _ := gcsAccessForProfile(profile)
	a.Bucket = literalArtifactEnvValue(storage.Bucket)
	a.EndpointURL = literalArtifactEnvValue(storage.EndpointURL)
	return a, nil
}

// jobEnv is the env of a Job step that opens the store
// (storageConfigFromEnv, artifact cleanup).
func (a gcsAccess) jobEnv() []corev1.EnvVar {
	env := []corev1.EnvVar{{Name: "BLOODRAVEN_GCS_BUCKET", Value: a.Bucket}}
	if a.EndpointURL != "" {
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_GCS_ENDPOINT_URL", Value: a.EndpointURL})
	}
	if a.CredentialsSecret != "" {
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_GCS_CREDS_DIR", Value: backupGCSCredsMountPath})
	}
	return env
}

// pitrEnv is the env of an archive reader or writer (sidecar,
// pitr-download, the binding check).
func (a gcsAccess) pitrEnv() []corev1.EnvVar {
	env := []corev1.EnvVar{{Name: "BLOODRAVEN_PITR_GCS_BUCKET", Value: a.Bucket}}
	if a.EndpointURL != "" {
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_PITR_GCS_ENDPOINT_URL", Value: a.EndpointURL})
	}
	if a.CredentialsSecret != "" {
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_PITR_GCS_CREDS_DIR", Value: pitrGCSCredsMountDir})
	}
	return env
}

func gcsCredsVolume(name, secret string) corev1.Volume {
	return corev1.Volume{
		Name: name,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName:  secret,
				DefaultMode: ptr32(0o400),
				Items:       []corev1.KeyToPath{{Key: gcsCredentialsSecretKey, Path: gcsCredentialsSecretKey}},
			},
		},
	}
}

// gcsCredentialsSecretKey is the data key of a GCS credentials Secret.
const gcsCredentialsSecretKey = "credentials.json"

// jobVolumes and jobMounts mount the credentials Secret, if any, for a Job
// step.
func (a gcsAccess) jobVolumes() []corev1.Volume {
	if a.CredentialsSecret == "" {
		return nil
	}
	return []corev1.Volume{gcsCredsVolume(gcsCredsVolumeName, a.CredentialsSecret)}
}

func (a gcsAccess) jobMounts() []corev1.VolumeMount {
	if a.CredentialsSecret == "" {
		return nil
	}
	return []corev1.VolumeMount{{Name: gcsCredsVolumeName, MountPath: backupGCSCredsMountPath, ReadOnly: true}}
}

func (a gcsAccess) pitrVolumes() []corev1.Volume {
	if a.CredentialsSecret == "" {
		return nil
	}
	return []corev1.Volume{gcsCredsVolume(pitrGCSCredsVolumeName, a.CredentialsSecret)}
}

func (a gcsAccess) pitrMounts() []corev1.VolumeMount {
	if a.CredentialsSecret == "" {
		return nil
	}
	return []corev1.VolumeMount{{Name: pitrGCSCredsVolumeName, MountPath: pitrGCSCredsMountDir, ReadOnly: true}}
}

// applyIdentity makes the pod run as the access's ServiceAccount, the
// identity GKE Workload Identity hands out credentials for. The pod keeps
// AutomountServiceAccountToken off: the GKE metadata server identifies the
// pod without its token.
func (a gcsAccess) applyIdentity(spec *corev1.PodSpec) {
	if a.CredentialsSecret == "" && a.ServiceAccountName != "" {
		spec.ServiceAccountName = a.ServiceAccountName
	}
}

// podIdentity collects the ServiceAccount every GCS step of one pod needs.
// A step with a credentials Secret needs none; one without needs the pod
// to run as its serviceAccountName ("" is the namespace's default). A pod
// runs as one ServiceAccount, so two steps that need different ones (a
// restore whose dump and PITR archive profiles name different
// ServiceAccounts) cannot share a pod and are refused.
type podIdentity struct {
	set  bool
	name string
	why  string
}

func (p *podIdentity) need(a *gcsAccess, why string) error {
	if a == nil || a.CredentialsSecret != "" {
		return nil
	}
	if p.set && p.name != a.ServiceAccountName {
		return fmt.Errorf("%s needs the pod to run as ServiceAccount %s for Workload Identity, but %s needs %s; one pod runs as one ServiceAccount: "+
			"name the same serviceAccountName on both GCS profiles, or give one a credentialsSecretName",
			why, describeServiceAccount(a.ServiceAccountName), p.why, describeServiceAccount(p.name))
	}
	p.set, p.name, p.why = true, a.ServiceAccountName, why
	return nil
}

func (p *podIdentity) apply(spec *corev1.PodSpec) {
	if p.set && p.name != "" {
		spec.ServiceAccountName = p.name
	}
}

func describeServiceAccount(name string) string {
	if name == "" {
		return "the namespace's default"
	}
	return fmt.Sprintf("%q", name)
}

// gcsCredentialRefs lists the GCS credentialsSecretName references a Job
// can still read: the backup profiles', and the direct restore sources' as
// s3CredentialRefs lists them.
func gcsCredentialRefs(fg *v1beta1.MysqlFailoverGroup) []s3CredentialRef {
	var refs []s3CredentialRef
	if fg.Spec.Backup != nil {
		for _, p := range fg.Spec.Backup.Profiles {
			if g := p.Storage.GCS; g != nil && g.CredentialsSecretName != "" {
				refs = append(refs, s3CredentialRef{
					field:  fmt.Sprintf("spec.backup.profiles[%s].storage.gcs.credentialsSecretName", p.Name),
					secret: g.CredentialsSecretName,
				})
			}
		}
	}
	if in := fg.Spec.InitFromBackup; in != nil && in.Source.GCS != nil && in.Source.GCS.CredentialsSecretName != "" && !initRestoreSucceeded(fg) {
		refs = append(refs, s3CredentialRef{field: "spec.initFromBackup.source.gcs.credentialsSecretName", secret: in.Source.GCS.CredentialsSecretName})
	}
	if in := fg.Spec.RestoreInPlace; in != nil && in.Source.GCS != nil && in.Source.GCS.CredentialsSecretName != "" {
		refs = append(refs, s3CredentialRef{field: "spec.restoreInPlace.source.gcs.credentialsSecretName", secret: in.Source.GCS.CredentialsSecretName})
	}
	return refs
}

// gcsCredentialProblems checks each referenced Secret's credentials.json
// with the check every Job step and archiver applies (a service account
// key) and returns one message per Secret they would reject.
func (r *MysqlFailoverGroupReconciler) gcsCredentialProblems(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) ([]string, error) {
	var problems []string
	for _, ref := range gcsCredentialRefs(fg) {
		var s corev1.Secret
		err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: ref.secret}, &s)
		if apierrors.IsNotFound(err) {
			problems = append(problems, fmt.Sprintf("%s: Secret %q not found", ref.field, ref.secret))
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("get GCS credentials secret %s: %w", ref.secret, err)
		}
		key := s.Data[gcsCredentialsSecretKey]
		if strings.TrimSpace(string(key)) == "" {
			problems = append(problems, fmt.Sprintf("%s: Secret %q has no non-empty %s", ref.field, ref.secret, gcsCredentialsSecretKey))
			continue
		}
		if err := sidecar.CheckGCSServiceAccountKey(key); err != nil {
			problems = append(problems, fmt.Sprintf("%s: Secret %q: %s is not a service account key: %v", ref.field, ref.secret, gcsCredentialsSecretKey, err))
		}
	}
	sort.Strings(problems)
	return problems, nil
}

// reconcileGCSCredentialsCondition reports incomplete GCS credentials
// Secrets as a Warning event and the GCSCredentialsReady condition, and
// drops the condition when no GCS profile names a Secret.
func (r *MysqlFailoverGroupReconciler) reconcileGCSCredentialsCondition(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	var cond *metav1.Condition
	if len(gcsCredentialRefs(fg)) > 0 {
		problems, err := r.gcsCredentialProblems(ctx, fg)
		if err != nil {
			return err
		}
		cond = &metav1.Condition{
			Type:               v1beta1.ConditionGCSCredentialsReady,
			Status:             metav1.ConditionTrue,
			Reason:             v1beta1.ReasonCredentialsComplete,
			Message:            "every GCS credentialsSecretName has a service account key in " + gcsCredentialsSecretKey,
			ObservedGeneration: fg.Generation,
			LastTransitionTime: metav1.Now(),
		}
		if len(problems) > 0 {
			cond.Status = metav1.ConditionFalse
			cond.Reason = v1beta1.ReasonCredentialsIncomplete
			cond.Message = "backup, restore, verification and cleanup Jobs of these profiles will fail; a credentials Secret is never replaced by Workload Identity: " +
				strings.Join(problems, "; ")
			if r.Recorder != nil {
				r.Recorder.Event(fg, corev1.EventTypeWarning, v1beta1.EventGCSCredentialsIncomplete, cond.Message)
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
			removeCondition(&fresh.Status.Conditions, v1beta1.ConditionGCSCredentialsReady)
		}
		if equality.Semantic.DeepEqual(before, &fresh.Status) {
			return nil
		}
		return r.Status().Update(ctx, &fresh)
	})
}
