package v1beta1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EncryptionAtRestSpec configures MySQL InnoDB data-at-rest encryption
// backed by the GPL `component_keyring_file` keyring component.
//
// The design intentionally keeps MySQL key material off the MySQL data
// PVC and off worker-node disks:
//
//   - In steady state ("sealed"), the keyring data file is projected
//     read-only from a per-site Kubernetes Secret. kubelet materializes
//     Secret volumes on node-local tmpfs, so the key never lands on a
//     persistent disk, and mounts them read-only, so mysqld cannot add
//     keys. The component config also says `"read_only": true`, which
//     only makes mysqld report Read_only = Yes: MySQL 8.4 and 9.7 still
//     store keys in a writable file with it set (measured).
//   - Key-creating operations (initial bootstrap, CLONE INSTANCE into a
//     recipient, master-key rotation) require an "unsealed" pod: the
//     keyring lives on a memory-backed emptyDir, seeded from the escrow
//     Secret. The sidecar escrows every change back to a new immutable
//     Secret version, and the operator re-seals only after it has
//     independently verified that the escrowed digest matches the live
//     keyring.
//
// Because escrow and sealing are gated, the only window in which a
// keyring can be lost is while a site is deliberately unsealed. The
// operator refuses to unseal the active primary for rotation, so a site
// that loses its keyring in that window is always recoverable by
// re-cloning it from a healthy peer.
//
// This is NOT Oracle "MySQL Enterprise Transparent Data Encryption".
// Oracle explicitly states that the file-based keyring components are
// not intended as regulatory-compliance solutions. See
// https://bloodraven.dev/docs/configuration/encryption-at-rest for the full threat model.
type EncryptionAtRestSpec struct {
	// Enabled turns on data-at-rest encryption for every site in the
	// group. Enabling requires spec.tls to be set, because MySQL
	// requires a secure connection to clone encrypted data. Once true it
	// cannot be set back to false or removed, even if encryption never
	// started (a refused adoption): a group without encryption is a new
	// group restored from a backup.
	//
	// Encryption covers all data only on a group enabled before it
	// bootstraps. An existing group's data moves to a new encrypted group
	// restored from a backup, as documented in
	// https://bloodraven.dev/docs/configuration/encryption-at-rest.
	// On a group whose sites already hold unencrypted data, ExistingData
	// decides.
	// +kubebuilder:default=false
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// ExistingData decides what happens when encryption is enabled on a
	// group that is already serving, whose existing tablespaces MySQL
	// does not rewrite:
	//   - Refuse (default): encryption is not started, and
	//     EncryptionAtRestReady is False with reason AdoptionRefused.
	//     Restore a backup into a new encrypted group instead.
	//   - LeavePlaintext: encryption starts and covers data written from
	//     then on; the existing tablespaces stay plaintext until they are
	//     rebuilt (status.encryptionAtRest.sites[].coverage reports how
	//     much is still exposed).
	// It is read only when encryption is first turned on.
	// +kubebuilder:default=Refuse
	// +optional
	ExistingData EncryptionExistingDataPolicy `json:"existingData,omitempty"`

	// Coverage selects which MySQL encryption settings the operator
	// enforces in the generated my.cnf. Every field defaults to true;
	// setting one to false narrows the security claim and is reported
	// on status.encryptionAtRest.
	// +optional
	Coverage *EncryptionCoverageSpec `json:"coverage,omitempty"`

	// Keyring configures the keyring component paths and the escrow
	// Secret lifecycle.
	// +optional
	Keyring *KeyringSpec `json:"keyring,omitempty"`
}

// EncryptionExistingDataPolicy is spec.encryptionAtRest.existingData.
// +kubebuilder:validation:Enum=Refuse;LeavePlaintext
type EncryptionExistingDataPolicy string

const (
	// EncryptionExistingDataRefuse refuses to enable encryption on a
	// group that already holds data.
	EncryptionExistingDataRefuse EncryptionExistingDataPolicy = "Refuse"
	// EncryptionExistingDataLeavePlaintext enables encryption and leaves
	// the existing tablespaces plaintext.
	EncryptionExistingDataLeavePlaintext EncryptionExistingDataPolicy = "LeavePlaintext"
)

// EncryptionCoverageSpec selects the MySQL encryption settings the
// operator writes into the generated my.cnf. These are operator-owned
// once encryption is enabled: spec.mysqlConf overrides for the same keys
// are ignored, so a stray override cannot silently drop coverage.
type EncryptionCoverageSpec struct {
	// Tables sets default_table_encryption. When true (default), every
	// newly created schema and file-per-table tablespace is encrypted.
	// It does NOT retroactively encrypt tables that already exist.
	// +kubebuilder:default=true
	// +optional
	Tables *bool `json:"tables,omitempty"`

	// PrivilegeCheck sets table_encryption_privilege_check. When true
	// (default), creating a table whose encryption differs from the
	// schema default requires TABLE_ENCRYPTION_ADMIN, so application
	// users cannot opt individual tables out of encryption.
	// +kubebuilder:default=true
	// +optional
	PrivilegeCheck *bool `json:"privilegeCheck,omitempty"`

	// RedoLog sets innodb_redo_log_encrypt. Default true.
	// +kubebuilder:default=true
	// +optional
	RedoLog *bool `json:"redoLog,omitempty"`

	// UndoLog sets innodb_undo_log_encrypt. Default true.
	// +kubebuilder:default=true
	// +optional
	UndoLog *bool `json:"undoLog,omitempty"`

	// BinaryLog sets binlog_encryption, which covers both binary logs
	// on the primary and relay logs on replicas. Default true.
	// +kubebuilder:default=true
	// +optional
	BinaryLog *bool `json:"binaryLog,omitempty"`

	// SystemTablespace controls whether the operator runs
	// `ALTER TABLESPACE mysql ENCRYPTION='Y'` once a site is sealed.
	// The `mysql` system tablespace is not covered by
	// default_table_encryption and holds the data dictionary, so leaving
	// this false leaves table and column names in plaintext on disk.
	// Default true. The statement reuses the existing master key, so it
	// is safe to run against a sealed (read-only) keyring.
	// A change rolls every site, as the sidecar reads it at start.
	// +kubebuilder:default=true
	// +optional
	SystemTablespace *bool `json:"systemTablespace,omitempty"`
}

// KeyringSpec configures `component_keyring_file` placement and the
// escrow Secret lifecycle.
//
// MysqldDir and PluginDir are image-specific. The defaults match the
// official `mysql:9.x` images (Oracle Linux based). If you run a
// different MySQL image, verify them with:
//
//	docker run --rm --entrypoint sh <image> -c 'command -v mysqld; mysqld --verbose --help | grep plugin_dir'
//
// The three paths are limited to the characters [A-Za-z0-9._/-]: the
// operator embeds them in the mysqld launcher shell script. They cannot
// change while encryption is enabled, so set them for the image before
// enabling it.
type KeyringSpec struct {
	// DataFileDir is the in-container directory holding the keyring data
	// file. It is backed by a Secret volume when sealed and by a
	// memory-backed emptyDir when unsealed. MySQL requires that this
	// path is NOT inside the data directory. Admission rejects the
	// default /var/lib/mysql datadir and its descendants; custom-image
	// datadirs must be checked manually.
	// +kubebuilder:default="/run/mysql-keyring"
	// +kubebuilder:validation:Pattern=`^/[A-Za-z0-9._/-]*[A-Za-z0-9._-]$`
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	DataFileDir string `json:"dataFileDir,omitempty"`

	// MysqldDir is the directory containing the mysqld binary. MySQL
	// only reads its global component manifest from there, so the
	// operator mounts `mysqld.my` into this directory.
	// +kubebuilder:default="/usr/sbin"
	// +kubebuilder:validation:Pattern=`^/[A-Za-z0-9._/-]*[A-Za-z0-9._-]$`
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	MysqldDir string `json:"mysqldDir,omitempty"`

	// PluginDir is MySQL's plugin_dir. MySQL only reads the global
	// `component_keyring_file.cnf` from there, so the operator mounts
	// the generated config into this directory.
	// +kubebuilder:default="/usr/lib64/mysql/plugin"
	// +kubebuilder:validation:Pattern=`^/[A-Za-z0-9._/-]*[A-Za-z0-9._-]$`
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	PluginDir string `json:"pluginDir,omitempty"`

	// RetainVersions is how many superseded escrow Secret versions the
	// operator keeps per site. Older versions are garbage-collected.
	// Keeping more than one lets an operator roll a site back onto a
	// previous keyring if a rotation went wrong.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=2
	// +kubebuilder:validation:Maximum=50
	// +optional
	RetainVersions int32 `json:"retainVersions,omitempty"`

	// EscrowTimeout is how long the operator waits for a freshly unsealed
	// site to escrow its keyring before reporting the site as failed on
	// status. The site is not sealed and not admitted to service until
	// escrow succeeds; the timeout only controls when the condition flips
	// to a loud failure. Default: 10m. Bounds: 30s to 1h.
	// +kubebuilder:default="10m0s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('30s') && duration(self) <= duration('1h')",message="keyring.escrowTimeout must be between 30s and 1h"
	// +optional
	EscrowTimeout *metav1.Duration `json:"escrowTimeout,omitempty"`
}

// SiteKeyringPhase is the per-site keyring lifecycle state. It drives
// how the operator renders that site's MySQL Deployment.
// +kubebuilder:validation:Enum=Pending;Unsealed;Escrowed;Sealed;Failed
type SiteKeyringPhase string

const (
	// KeyringPhasePending means the site has no escrowed keyring yet.
	// The Deployment renders unsealed with an empty memory keyring so
	// MySQL can create its master keys during initialization.
	KeyringPhasePending SiteKeyringPhase = "Pending"

	// KeyringPhaseUnsealed means the site is deliberately running with a
	// writable memory-backed keyring: initial bootstrap, a CLONE
	// INSTANCE into this site, or an admin-triggered rotation. Sites in
	// this phase are not considered protected.
	KeyringPhaseUnsealed SiteKeyringPhase = "Unsealed"

	// KeyringPhaseEscrowed means the live keyring has been captured into
	// an immutable Secret and the operator has verified the digest. The
	// Deployment is being rolled onto the sealed rendering.
	KeyringPhaseEscrowed SiteKeyringPhase = "Escrowed"

	// KeyringPhaseSealed is the steady state: the keyring is projected
	// read-only from the escrow Secret and mysqld cannot add keys.
	KeyringPhaseSealed SiteKeyringPhase = "Sealed"

	// KeyringPhaseFailed means the operator could not complete the
	// lifecycle (escrow timed out, digest mismatch, missing Secret).
	KeyringPhaseFailed SiteKeyringPhase = "Failed"
)

// KeyringUnsealReason records why a site is currently unsealed. Absent
// when the site is sealed, or when a clone hold has been released after
// its clone and reseal is in progress. Clone is a control signal: the
// operator must not advance that site to Escrowed until the clone
// bootstrap finishes.
// +kubebuilder:validation:Enum=Bootstrap;Clone;Rotation;CloneAbandoned
type KeyringUnsealReason string

const (
	// UnsealReasonBootstrap is the initial keyring creation on a fresh
	// data directory.
	UnsealReasonBootstrap KeyringUnsealReason = "Bootstrap"

	// UnsealReasonClone is a CLONE INSTANCE into this site. The clone
	// recipient re-encrypts the donor's tablespace keys under its own
	// new master key, which requires a writable keyring.
	UnsealReasonClone KeyringUnsealReason = "Clone"

	// UnsealReasonRotation is an admin-triggered master-key rotation.
	UnsealReasonRotation KeyringUnsealReason = "Rotation"

	// UnsealReasonCloneAbandoned is a site whose pod had rolled onto the
	// writable keyring for a clone whose bootstrap did not complete (the
	// request was withdrawn or dropped, or the clone failed), now being
	// escrowed and sealed again. It lets the ordered update reseal the
	// site even when it is not a direct replica, after fencing it.
	// Cleared when the site is Sealed.
	UnsealReasonCloneAbandoned KeyringUnsealReason = "CloneAbandoned"
)

// EncryptionAtRestStatus is the observed state of the encryption
// subsystem, reported on MysqlFailoverGroup.status.
type EncryptionAtRestStatus struct {
	// Sites is the per-site keyring lifecycle state.
	// +optional
	// +listType=map
	// +listMapKey=name
	Sites []SiteEncryptionStatus `json:"sites,omitempty"`

	// ObservedGeneration is the CR generation the encryption subsystem
	// last reconciled. It is the encryption reconcile's own and can lag or
	// lead status.observedGeneration, the topology manager's.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// SiteEncryptionStatus is the per-site keyring lifecycle state.
type SiteEncryptionStatus struct {
	// Name is the site identifier, mirrored from spec.sites[].name.
	// +required
	Name string `json:"name"`

	// Phase is the keyring lifecycle phase for this site.
	// +optional
	Phase SiteKeyringPhase `json:"phase,omitempty"`

	// UnsealReason records why the site is unsealed. Empty when the site
	// is sealed, or after a clone hold is released and reseal has begun.
	// +optional
	UnsealReason KeyringUnsealReason `json:"unsealReason,omitempty"`

	// KeyringSecret is the name of the escrow Secret this site is
	// currently sealed against (or seeded from while unsealed).
	// +optional
	KeyringSecret string `json:"keyringSecret,omitempty"`

	// KeyringVersion is the escrow Secret version. Monotonically
	// increasing per site; each version is an immutable Secret.
	// +optional
	KeyringVersion int32 `json:"keyringVersion,omitempty"`

	// KeyringDigest is "sha256:<hex>" over the escrowed keyring bytes.
	// The operator refuses to seal a site until the sidecar reports the
	// same digest for the live keyring file.
	// +optional
	KeyringDigest string `json:"keyringDigest,omitempty"`

	// LastEscrowTime is when the current KeyringVersion was accepted.
	// +optional
	LastEscrowTime *metav1.Time `json:"lastEscrowTime,omitempty"`

	// UnsealTime is when the site entered the Unsealed phase. Used to
	// evaluate keyring.escrowTimeout.
	// +optional
	UnsealTime *metav1.Time `json:"unsealTime,omitempty"`

	// Message is a human-readable explanation of the current phase,
	// populated on Failed and on transient waits.
	// +optional
	Message string `json:"message,omitempty"`

	// Coverage is the encryption coverage last observed on this site's
	// live MySQL instance.
	// +optional
	Coverage *SiteEncryptionCoverage `json:"coverage,omitempty"`

	// RotationBaseline is what an admin keyring rotation of this site
	// started from. Set when the rotation is admitted, kept through
	// Escrowed and any return to Unsealed, cleared when the site is
	// Sealed again. The rotation is proven by an InnoDB master key of the
	// site's own server that is not in it.
	// +optional
	RotationBaseline *KeyringRotationBaseline `json:"rotationBaseline,omitempty"`
}

// KeyringRotationBaseline is what an admin rotation of a site started
// from: the InnoDB master key data_ids of the escrow the site was sealed
// against when the rotation was admitted.
type KeyringRotationBaseline struct {
	// EscrowSecret is the escrow Secret the keys were read from.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	EscrowSecret string `json:"escrowSecret"`

	// InnoDBKeys are the InnoDB master key data_ids
	// (INNODBKey-<server_uuid>-<id>) that escrow held: all of them, or,
	// when ServerUUID is set, only that server identity's.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=4096
	// +kubebuilder:validation:items:MaxLength=128
	InnoDBKeys []string `json:"innodbKeys,omitempty"`

	// ServerUUID, when set, is the server identity whose keys InnoDBKeys
	// holds: the escrow held more InnoDB master keys than InnoDBKeys can
	// list, so only that identity's were recorded. The rotation is then
	// proven by a key of that identity (or of the server's identity now,
	// when the sidecar reports it) outside InnoDBKeys.
	// +optional
	// +kubebuilder:validation:MaxLength=36
	ServerUUID string `json:"serverUUID,omitempty"`
}

// SiteEncryptionCoverage is what the operator actually observed on the
// live instance, as opposed to what the spec asked for. A site can be
// Sealed and still have incomplete coverage — for example when an
// existing schema was adopted and its tables were never rebuilt. Each flag
// is unset when the probe did not report it; an unknown value is never
// reported as false.
type SiteEncryptionCoverage struct {
	// KeyringComponent is the Component_name reported by
	// performance_schema.keyring_component_status.
	// +optional
	KeyringComponent string `json:"keyringComponent,omitempty"`

	// KeyringReadOnly mirrors the component's Read_only status. In the
	// Sealed phase this must be true.
	// +optional
	KeyringReadOnly *bool `json:"keyringReadOnly,omitempty"`

	// SystemTablespaceEncrypted reports whether the `mysql` tablespace
	// is encrypted.
	// +optional
	SystemTablespaceEncrypted *bool `json:"systemTablespaceEncrypted,omitempty"`

	// UnencryptedTablespaces counts user tablespaces reporting
	// ENCRYPTION='N'. Non-zero on an adopted cluster whose pre-existing
	// tables were never rebuilt.
	// +optional
	UnencryptedTablespaces int64 `json:"unencryptedTablespaces,omitempty"`

	// RedoLogEncrypted mirrors @@innodb_redo_log_encrypt.
	// +optional
	RedoLogEncrypted *bool `json:"redoLogEncrypted,omitempty"`

	// UndoLogEncrypted mirrors @@innodb_undo_log_encrypt.
	// +optional
	UndoLogEncrypted *bool `json:"undoLogEncrypted,omitempty"`

	// BinlogEncrypted mirrors @@binlog_encryption.
	// +optional
	BinlogEncrypted *bool `json:"binlogEncrypted,omitempty"`

	// LastCheckTime is when coverage was last sampled.
	// +optional
	LastCheckTime *metav1.Time `json:"lastCheckTime,omitempty"`
}
