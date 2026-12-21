package v1beta1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mbk;mbks,categories=bloodraven;mysql
// +kubebuilder:printcolumn:name="Group",type=string,JSONPath=`.spec.failoverGroupRef.name`
// +kubebuilder:printcolumn:name="Profile",type=string,JSONPath=`.spec.profileName`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Retention",type=string,JSONPath=`.spec.retentionPolicy`
// +kubebuilder:printcolumn:name="Started",type=date,JSONPath=`.status.startTime`
// +kubebuilder:printcolumn:name="Completed",type=date,JSONPath=`.status.completionTime`
// +kubebuilder:printcolumn:name="Location",type=string,JSONPath=`.status.artifactStorage.location`,priority=1
// +kubebuilder:printcolumn:name="Size",type=string,JSONPath=`.status.size`,priority=1
// +kubebuilder:printcolumn:name="Schemas",type=integer,JSONPath=`.status.dump.schemaCount`,priority=1
// +kubebuilder:printcolumn:name="Inventory",type=string,JSONPath=`.status.dump.inventory`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="metadata.name must be at most 63 characters: it is a label value on the objects the run creates"
// +kubebuilder:validation:XValidation:rule="self.spec.failoverGroupRef.name == oldSelf.spec.failoverGroupRef.name",message="spec.failoverGroupRef is immutable; create a new object instead"
// +kubebuilder:validation:XValidation:rule="self.spec.profileName == oldSelf.spec.profileName",message="spec.profileName is immutable; create a new object instead"
// +kubebuilder:validation:XValidation:rule="has(self.spec.sourceSite) == has(oldSelf.spec.sourceSite) && (!has(self.spec.sourceSite) || self.spec.sourceSite == oldSelf.spec.sourceSite)",message="spec.sourceSite is immutable; create a new object instead"
// +kubebuilder:validation:XValidation:rule="!self.metadata.name.endsWith('.bloodraven-backup.json')",message="metadata.name must not end in .bloodraven-backup.json: that is the backup stamp's key suffix, and the dump location ends in the backup's name"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.artifactStorage) || !has(oldSelf.status.artifactStorage.location) || (has(self.status) && has(self.status.artifactStorage) && self.status.artifactStorage == oldSelf.status.artifactStorage)",message="status.artifactStorage cannot be changed or removed once its location is recorded"

// MysqlBackup represents a single backup run against a MysqlFailoverGroup.
// It may be created directly by an operator (one-off backup) or indirectly
// by a CronJob materialized from spec.backup.schedules[].
type MysqlBackup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec MysqlBackupSpec `json:"spec"`
	// +optional
	Status MysqlBackupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MysqlBackupList contains a list of MysqlBackup.
type MysqlBackupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MysqlBackup `json:"items"`
}

// MysqlBackupSpec defines the desired state of a MysqlBackup.
type MysqlBackupSpec struct {
	// FailoverGroupRef identifies the MysqlFailoverGroup in the same
	// namespace whose profile should drive this backup.
	// +required
	FailoverGroupRef LocalFailoverGroupRef `json:"failoverGroupRef"`

	// ProfileName is the name of a spec.backup.profiles[] entry on the
	// referenced failover group.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	ProfileName string `json:"profileName"`

	// SourceSite, if set, forces a specific site (a spec.sites[].name of
	// the referenced group) to be the dump source. Leave empty to let the
	// reconciler choose (replica-first).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=20
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	SourceSite string `json:"sourceSite,omitempty"`

	// DeletionPolicy controls what happens to the backup's artifact when
	// this CR is deleted, by hand or by retention:
	//   - Delete (default) removes the artifact from storage, and then the
	//     backup's dump-key snapshot Secret, so retention frees storage.
	//   - Retain leaves the artifact in storage and keeps the dump-key
	//     snapshot Secret that decrypts it; an ArtifactRetained Event names
	//     both. Nothing tracks them afterwards: delete them by hand when
	//     they are no longer needed.
	// It is read when the deletion is processed, so it can be changed up to
	// then. Once the deletion has started the cleanup (status.cleanupStartTime
	// is set just before the first cleanup Job is created), a change to
	// Retain is not applied: a cleanup Job may already have deleted part of
	// the artifact, so the cleanup runs to its end.
	// +kubebuilder:default=Delete
	// +optional
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

	// RetentionPolicy decides whether the profile's retention may delete
	// this backup:
	//   - Profile (default) puts it under the profile's retention
	//     (keepLast, keepWithinDays, keepFailed).
	//   - Keep exempts it: retention never deletes it, and it takes no
	//     keepLast or keepFailed slot from the profile's other backups. It
	//     does not hold binary logs: the PITR archive's retention ignores
	//     it unless a verification or a restore holds it, so once the
	//     backups that retention keeps started after it, the backup
	//     restores as a full dump but point-in-time recovery from it fails
	//     closed (typically PITRArchiveGap). The KeptPastRetention
	//     condition says whether the last retention pass would have
	//     deleted it without the Keep.
	// It can be changed at any time, and only an operator that knows the
	// field honours it. Setting it back to Profile ranks the backup by its
	// completion time again at the next retention pass: a backup outside
	// the profile's retention is deleted, and one inside it can push
	// another backup out of keepLast. A scheduled retry of a kept backup
	// that failed is kept too. It does not protect the backup from a
	// delete by hand or from the deletion of its failover group.
	// +kubebuilder:default=Profile
	// +optional
	RetentionPolicy BackupRetentionPolicy `json:"retentionPolicy,omitempty"`
}

// BackupRetentionPolicy is spec.retentionPolicy of a MysqlBackup.
// +kubebuilder:validation:Enum=Profile;Keep
type BackupRetentionPolicy string

const (
	// BackupRetentionPolicyProfile puts the backup under its profile's
	// retention.
	BackupRetentionPolicyProfile BackupRetentionPolicy = "Profile"
	// BackupRetentionPolicyKeep exempts the backup from retention.
	BackupRetentionPolicyKeep BackupRetentionPolicy = "Keep"
)

// KeptByPolicy reports whether spec.retentionPolicy exempts the backup
// from retention. Anything but Keep, the empty value of an object stored
// before the field existed included, is Profile.
func (b *MysqlBackup) KeptByPolicy() bool {
	return b.Spec.RetentionPolicy == BackupRetentionPolicyKeep
}

// LocalFailoverGroupRef is a same-namespace reference to a MysqlFailoverGroup.
type LocalFailoverGroupRef struct {
	// Name of the MysqlFailoverGroup.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +required
	Name string `json:"name"`
}

// LocalMysqlBackupRef is a same-namespace reference to a MysqlBackup.
type LocalMysqlBackupRef struct {
	// Name of the MysqlBackup.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +required
	Name string `json:"name"`
}

// BackupPhase is the lifecycle phase of a MysqlBackup.
// +kubebuilder:validation:Enum=Pending;Running;Succeeded;Failed
type BackupPhase string

const (
	// BackupPhasePending indicates the CR has been accepted but no Job exists yet.
	BackupPhasePending BackupPhase = "Pending"
	// BackupPhaseRunning indicates the backup Job has been created and is executing.
	BackupPhaseRunning BackupPhase = "Running"
	// BackupPhaseSucceeded indicates the backup Job completed successfully.
	BackupPhaseSucceeded BackupPhase = "Succeeded"
	// BackupPhaseFailed indicates the backup Job failed terminally.
	BackupPhaseFailed BackupPhase = "Failed"
)

// MysqlBackupStatus tracks the observed state of a MysqlBackup.
type MysqlBackupStatus struct {
	// Phase is the lifecycle phase of this backup run.
	// +optional
	Phase BackupPhase `json:"phase,omitempty"`

	// StartTime is when the backup Job was created.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// CompletionTime is when the backup Job reached a terminal state.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`

	// JobName is the name of the batchv1.Job running the dump.
	// +optional
	JobName string `json:"jobName,omitempty"`

	// SourceSite is the site name whose MySQL instance was used as the
	// dump source.
	// +optional
	SourceSite string `json:"sourceSite,omitempty"`

	// ArtifactStorage records the storage destination the producing Job
	// wrote to: the storage type and the exact artifact location, plus
	// bucket, endpoint and region for S3 or the claim for PVC. It is
	// captured from the Job when the Job is created and never follows later
	// profile edits, so restores, verifications and artifact cleanup cannot
	// be redirected to another bucket, claim or prefix. Once its location is
	// recorded it is immutable. Credentials are deliberately not recorded:
	// consumers read them from the profile's current credentialsSecretName.
	// Durable: after the producing Job is gone it is the only record of
	// where the artifact is and which key encrypted it.
	// +optional
	ArtifactStorage *BackupArtifactStorage `json:"artifactStorage,omitempty"`

	// Size is the reported backup size as a human-readable string, best
	// effort. Empty when the Job log did not report a size.
	// +optional
	Size string `json:"size,omitempty"`

	// SizeBytes is the structured backup size emitted by the dump
	// sidecar. 0 when unknown (e.g. remote output where the dump
	// utility did not return a total).
	// +optional
	SizeBytes int64 `json:"sizeBytes,omitempty"`

	// GtidExecuted is the value of @@global.gtid_executed captured at
	// dump time. Empty on non-GTID instances.
	// +optional
	GtidExecuted string `json:"gtidExecuted,omitempty"`

	// BinlogPosition is the binary-log position at dump time, for
	// pre-GTID point-in-time tooling. Unset when the dump did not report
	// one.
	// +optional
	BinlogPosition *BinlogCoordinate `json:"binlogPosition,omitempty"`

	// MysqlImage is the resolved MySQL server image (spec.image, or the
	// controller default) that was in use on the source failover group
	// when this backup was taken. Captured when the backup Job is
	// created, and filled from the live spec on a later reconcile when
	// empty. Verification Jobs run on the backup image (spec.backup.image)
	// and do not read this field.
	// +optional
	MysqlImage string `json:"mysqlImage,omitempty"`

	// ActiveSiteAtStart records MysqlFailoverGroup.status.activeSite as
	// observed when this backup's Job was created. The reconciler uses
	// this to emit an InFlightFailover warning when the group's active
	// site drifts while the backup is running.
	// +optional
	ActiveSiteAtStart string `json:"activeSiteAtStart,omitempty"`

	// Attempt is the retry attempt number for scheduled CRs: 1 for the
	// original attempt, 2 for the first retry, and so on. 0 is treated
	// as 1 for older CRs.
	// +optional
	Attempt int32 `json:"attempt,omitempty"`

	// Encryption attributes the artifact's encryption: Passphrase when the
	// producing Job encrypted it (artifactStorage.passphraseSecretKeyRef
	// names the key), None when it wrote plaintext. It is written from the
	// owned producing Job when the Job is created, and derived again from
	// that Job at completion. Absent when no owned producing Job attributes
	// it. Restores and verifications use it to decide whether to decrypt.
	// +optional
	Encryption *BackupEncryptionStatus `json:"encryption,omitempty"`

	// FailoverGroupUID is the metadata.uid of the source failover group,
	// pinned in the backup Job's template when the Job is created and
	// recovered from the Job. The backup's stamp records the same UID.
	// Durable: after the producing Job is gone it is the only record of
	// which group incarnation produced the artifact.
	// +optional
	FailoverGroupUID types.UID `json:"failoverGroupUID,omitempty"`

	// PITRArchiveID is the archive ID of the source group's active PITR
	// archive when the Job was created, pinned in the Job's template and
	// recovered from it. Empty when PITR was disabled.
	// Durable: PITR replay and binlog retention select the archive by it.
	// +optional
	// +kubebuilder:validation:Pattern=`^(ar1-[a-z2-7]{26})?$`
	PITRArchiveID string `json:"pitrArchiveID,omitempty"`

	// Dump describes what the producing dump contains: the schema filters
	// it ran with, the consistency mode mysqlsh reported, and the schema
	// inventory its own metadata lists. It is recorded once the backup
	// succeeded, from the producing Job and the metadata of the attempt
	// that produced the artifact; absent on a backup
	// that did not succeed or that completed before the field existed,
	// which means unknown. Read coverage from it, not from the profile's
	// current dump settings, which may have been edited since.
	// +optional
	Dump *BackupDumpStatus `json:"dump,omitempty"`

	// CleanupStartTime is when the deletion of this backup committed to
	// removing its artifact. It is recorded just before the first cleanup
	// Job is created, against the spec that said Delete. It is removed
	// again only when that Job cannot be created; otherwise it stays, and
	// a deletionPolicy changed to Retain is no longer applied.
	// +optional
	CleanupStartTime *metav1.Time `json:"cleanupStartTime,omitempty"`

	// Message is a human-readable status message.
	// +optional
	Message string `json:"message,omitempty"`

	// ObservedGeneration is the .metadata.generation this status was
	// computed against.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions represent the latest available observations of this
	// backup's state.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// BackupDumpStatus describes the content of a finished dump.
type BackupDumpStatus struct {
	// Filters are the schema filters the producing Job dumped with: the
	// ones in the backup stamp it pinned (which the artifact's stamp
	// records), as its containers received them, and only when they agree
	// with the options the Job handed mysqlsh. Present with both lists
	// empty for a dump of every schema. Absent means unknown: the Job
	// pinned no stamp, its filters depend on environment the operator
	// cannot reconstruct, or the stamp and the dump options disagree.
	// +optional
	Filters *BackupDumpFilters `json:"filters,omitempty"`

	// Consistent is the consistent flag mysqlsh recorded in the dump's
	// @.json: the consistency mode the dump ran with (mysqlsh's
	// consistent option, on by default). It reports the mode mysqlsh used,
	// not a verification of the result; see GtidExecutedInconsistent.
	// Absent when unknown.
	// +optional
	Consistent *bool `json:"consistent,omitempty"`

	// GtidExecutedInconsistent is the gtidExecutedInconsistent flag
	// mysqlsh recorded in the dump's @.json: true when mysqlsh could not
	// guarantee that the gtidExecuted it recorded matches the dumped
	// data. It is a separate observation from Consistent, and a dump can
	// carry both as true; a point-in-time restore refuses a dump with it
	// set (PITRBackupInconsistent). Absent when unknown.
	// +optional
	GtidExecutedInconsistent *bool `json:"gtidExecutedInconsistent,omitempty"`

	// Inventory says how much of the dump's schema list Schemas holds:
	// Complete (every schema the dump contains), Truncated (the first
	// names in byte order of a list over the bounds; a schema not listed
	// may still be in the dump) or Unknown (the list could not be read or
	// could not be tied to the producing attempt; InventoryMessage says
	// why).
	// +required
	Inventory BackupSchemaInventory `json:"inventory"`

	// Schemas lists the schemas the dump's own metadata (mysqlsh's @.json
	// of the attempt that produced the artifact) says it contains, sorted
	// by byte order. Only an Inventory of Complete proves that a schema missing
	// from it is not in the dump.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=1000
	// +kubebuilder:validation:items:MaxLength=64
	Schemas []string `json:"schemas,omitempty"`

	// SchemaCount is the number of schemas the dump contains, also when
	// Schemas is truncated. Absent when the inventory is Unknown.
	// +optional
	// +kubebuilder:validation:Minimum=0
	SchemaCount *int32 `json:"schemaCount,omitempty"`

	// InventoryMessage explains an Unknown inventory.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	InventoryMessage string `json:"inventoryMessage,omitempty"`
}

// BackupDumpFilters are the schema filters a dump ran with.
type BackupDumpFilters struct {
	// IncludeSchemas is the dump's includeSchemas; empty for none.
	// +optional
	// +listType=atomic
	IncludeSchemas []string `json:"includeSchemas,omitempty"`
	// ExcludeSchemas is the dump's excludeSchemas; empty for none.
	// +optional
	// +listType=atomic
	ExcludeSchemas []string `json:"excludeSchemas,omitempty"`
}

// BackupSchemaInventory is status.dump.inventory of a MysqlBackup.
// +kubebuilder:validation:Enum=Complete;Truncated;Unknown
type BackupSchemaInventory string

const (
	// BackupSchemaInventoryComplete: status.dump.schemas lists every
	// schema the dump contains.
	BackupSchemaInventoryComplete BackupSchemaInventory = "Complete"
	// BackupSchemaInventoryTruncated: the dump contains more schemas than
	// status.dump.schemas lists.
	BackupSchemaInventoryTruncated BackupSchemaInventory = "Truncated"
	// BackupSchemaInventoryUnknown: the dump's schema list was not read.
	BackupSchemaInventoryUnknown BackupSchemaInventory = "Unknown"
)

// ContainsSchema reports whether the dump is known to contain schema
// (known true), known not to contain it (known false), or whether that
// is not known. Only a Complete inventory can say a schema is absent.
func (d *BackupDumpStatus) ContainsSchema(schema string) (contains, known bool) {
	if d == nil {
		return false, false
	}
	switch d.Inventory {
	case BackupSchemaInventoryComplete, BackupSchemaInventoryTruncated:
		for _, s := range d.Schemas {
			if s == schema {
				return true, true
			}
		}
		return false, d.Inventory == BackupSchemaInventoryComplete
	}
	return false, false
}

// BackupEncryptionStatus attributes a backup artifact's encryption.
type BackupEncryptionStatus struct {
	// Mode is Passphrase for an encrypted artifact and None for plaintext.
	// +required
	Mode EncryptionMode `json:"mode"`

	// Algorithm is the algorithm stamped onto the artifact header; empty
	// for None.
	// +optional
	Algorithm EncryptionAlgorithm `json:"algorithm,omitempty"`
}

// BackupArtifactStorage is the immutable storage destination of a backup
// artifact. Immutability is enforced from the MysqlBackup root, so removing
// the whole status does not bypass it.
type BackupArtifactStorage struct {
	// Type is the storage backend the producing Job wrote to.
	// +required
	Type BackupStorageType `json:"type"`

	// Location is the artifact location the producing Job wrote, e.g.
	// "s3://bucket/prefix/ns_namespace/backup-name/",
	// "gs://bucket/prefix/ns_namespace/backup-name/",
	// "azblob://account/container/prefix/ns_namespace/backup-name/" or
	// "/backups/subpath/ns_namespace/backup-name" ("prefix/backup-name" for a
	// backup created before the namespace directory). An Azure Blob location
	// names the storage account.
	// +optional
	Location string `json:"location,omitempty"`
	// Bucket is the S3 or GCS bucket, or the Azure Blob container, the
	// artifact was written to.
	// +optional
	Bucket string `json:"bucket,omitempty"`
	// EndpointURL is the S3, GCS or Azure Blob endpoint override in effect
	// for the producing Job, empty for the provider's default endpoint.
	// +optional
	EndpointURL string `json:"endpointURL,omitempty"`
	// Region is the S3 region in effect for the producing Job.
	// +optional
	Region string `json:"region,omitempty"`
	// ClaimName is the PersistentVolumeClaim the artifact was written to.
	// +optional
	ClaimName string `json:"claimName,omitempty"`
	// PassphraseSecretKeyRef is the passphrase Secret and key the producing Job
	// mounted, for an encrypted backup: the backup's own immutable dump-key
	// snapshot (mysqlbackup-<name>-dump-key-<uid8>, key passphrase), which
	// the operator made from the profile's passphrase before the Job and
	// deletes only after the backup's artifacts are deleted. Restores,
	// verifications and cleanup of a backup that never succeeded decrypt
	// with it, so a profile edited since the launch does not decide which
	// passphrase is used.
	// +optional
	PassphraseSecretKeyRef *SecretKeyRef `json:"passphraseSecretKeyRef,omitempty"`
}

// SecretKeyRef selects one data key of a Secret in the same namespace.
// Both fields are required; it is the shape a reference takes when there
// is no default key, such as the key a producing backup Job encrypted its
// artifact with.
type SecretKeyRef struct {
	// Name is the Secret name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +required
	Name string `json:"name"`
	// Key is the data key within the Secret.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	// +required
	Key string `json:"key"`
}

func init() {
	SchemeBuilder.Register(&MysqlBackup{}, &MysqlBackupList{})
}
