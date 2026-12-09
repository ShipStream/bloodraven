package v1beta1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=msc;mscs,categories=bloodraven;mysql;dr
// +kubebuilder:printcolumn:name="Dump",type=string,JSONPath=`.status.discovered.latestDump.name`
// +kubebuilder:printcolumn:name="NewestBinlog",type=date,JSONPath=`.status.discovered.binlogArchive.newestEventTime`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// MysqlStandbyCluster is a passive observability descriptor for a DR
// relationship from this cluster to a source MysqlFailoverGroup's dumps and
// PITR archive in a shared object store. The controller scans the source
// prefix every spec.freshness.discoveryInterval and publishes the
// BucketReadable, SourceConfigKnown and PITRArchiveBindingReady conditions,
// summarised by Ready, with status.discovered (the newest dump and the
// verified binlog archive window) and status.pitrArchiveBindings (the
// archive encryption identity it accepted). It never contacts MySQL, runs no
// restore Jobs and writes nothing to the bucket; the only objects it creates
// are the immutable key snapshot Secrets of its bindings.
//
// One MysqlStandbyCluster per DR relationship per namespace. Failback uses a
// second MysqlStandbyCluster on the original source cluster pointing at the
// new primary's prefix.
type MysqlStandbyCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec MysqlStandbyClusterSpec `json:"spec"`
	// +optional
	Status MysqlStandbyClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MysqlStandbyClusterList contains a list of MysqlStandbyCluster.
type MysqlStandbyClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MysqlStandbyCluster `json:"items"`
}

// MysqlStandbyClusterSpec defines the desired state of MysqlStandbyCluster.
type MysqlStandbyClusterSpec struct {
	// Transport selects the DR data path. ObjectStore, the only transport,
	// reads the source group's dumps and PITR archive from its object store.
	// +kubebuilder:default="ObjectStore"
	// +optional
	Transport StandbyTransport `json:"transport,omitempty"`

	// Source is the source group's object store and, for an encrypted
	// source, the passphrase that decrypts it.
	// +required
	Source StandbySource `json:"source"`

	// Freshness configures the bucket-discovery cadence.
	// +optional
	Freshness *StandbyFreshnessSpec `json:"freshness,omitempty"`
}

// StandbyTransport selects the DR data path.
// +kubebuilder:validation:Enum=ObjectStore
type StandbyTransport string

const (
	// StandbyTransportObjectStore reads the source's dumps and PITR archive
	// from its object store.
	StandbyTransportObjectStore StandbyTransport = "ObjectStore"
)

// StandbySource names the object store the source group writes its dumps
// and PITR archive to. The standby only reads it.
type StandbySource struct {
	// S3 is the S3-compatible object store and prefix the source group's
	// backup profile writes to.
	// +required
	S3 StandbyS3Source `json:"s3"`

	// Decryption provides the passphrase that decrypts the source archive.
	// Required when the source profile encrypts. The Secret must exist in
	// this (DR) cluster's namespace; see
	// https://bloodraven.dev/docs/architecture/multi-cluster-dr for
	// distributing the passphrase across clusters. The archive is read with
	// it until a scan verifies the archive: the standby then binds the
	// archive to a key snapshot (status.pitrArchiveBindings) and reads the
	// archive with the snapshot. A later edit of the Secret, or of this
	// field, is reported (PITRArchiveBindingReady=False/KeyChangeRefused,
	// KeySourceRemoved or EncryptionChangeRefused, and so Ready=False) and
	// never changes what the archive is read with; put the accepted key
	// back. Dumps' metadata is read with this passphrase first, then the
	// snapshot's.
	// +optional
	Decryption *BackupDecryptionSpec `json:"decryption,omitempty"`
}

// StandbyS3Source is the source group's S3 backup destination, read-only.
// The fields mean what they mean on the source profile's S3Storage, except
// that the prefix is required: the standby scans "<prefix>/ns_<namespace>/<dump>/"
// and, for dumps taken before the namespace directory, "<prefix>/<dump>/" for
// dumps, and "<prefix>/binlogs/" for the PITR archive, never a bucket root.
type StandbyS3Source struct {
	// Bucket is the S3 bucket name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="bytes(self).size() <= 63",message="bucket must be at most 63 bytes (UTF-8)"
	// +required
	Bucket string `json:"bucket"`

	// Prefix is the source profile's object-name prefix inside the bucket.
	// It must belong to one source group: the standby takes the newest dump
	// of any namespace under it, beside the one PITR archive there. Dumps are
	// found under "<prefix>/ns_<namespace>/<dump>/" and, from before the
	// namespace directory, "<prefix>/<dump>/".
	// A leading or trailing "/" is ignored; at least one segment is
	// required. Empty segments ("a//b") and "." or ".." segments are
	// refused, as on S3Storage.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="bytes(self).size() <= 512",message="prefix must be at most 512 bytes (UTF-8)"
	// +kubebuilder:validation:Pattern=`^/?([^/.][^/]*|\.[^/.][^/]*|\.\.[^/]+)(/([^/.][^/]*|\.[^/.][^/]*|\.\.[^/]+))*/?$`
	// +required
	Prefix string `json:"prefix"`

	// Region is the AWS region. Optional for non-AWS S3 stores.
	// +optional
	Region string `json:"region,omitempty"`

	// EndpointURL overrides the S3 endpoint (e.g. MinIO, Ceph, Wasabi).
	// Must be an absolute http:// or https:// URL without credentials, a
	// query or a fragment.
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="bytes(self).size() <= 512",message="endpointURL must be at most 512 bytes (UTF-8)"
	// +kubebuilder:validation:Pattern=`^https?://[^\s/?#@]+(/[^\s?#]*)?$`
	// +optional
	EndpointURL string `json:"endpointURL,omitempty"`

	// CredentialsSecretName names a Secret in this namespace with read access
	// to the bucket. Expected keys: AWS_ACCESS_KEY_ID and
	// AWS_SECRET_ACCESS_KEY (required), AWS_SESSION_TOKEN and AWS_REGION
	// (optional; AWS_REGION overrides region).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +required
	CredentialsSecretName string `json:"credentialsSecretName"`
}

// StandbyFreshnessSpec configures the bucket-discovery cadence.
type StandbyFreshnessSpec struct {
	// DiscoveryInterval controls how often the controller re-scans
	// the source bucket to refresh status.discovered.
	// Default: 5m. Bounds: 30s to 24h (shorter intervals produce no
	// scheduled poll; the reconciler also enforces the floor as
	// defense-in-depth).
	// +kubebuilder:default="5m0s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('30s') && duration(self) <= duration('24h')",message="discoveryInterval must be between 30s and 24h"
	// +optional
	DiscoveryInterval *metav1.Duration `json:"discoveryInterval,omitempty"`
}

// MysqlStandbyClusterStatus describes the observed state of a MysqlStandbyCluster.
type MysqlStandbyClusterStatus struct {
	// ObservedGeneration is the .metadata.generation this status was
	// computed against.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Discovered is the result of the most recent complete bucket scan. A
	// scan that fails or is cut short leaves it unchanged; the conditions
	// say why.
	// +optional
	Discovered *StandbyDiscovered `json:"discovered,omitempty"`

	// PITRArchiveBindings are the encryption identities the standby
	// accepted for the source archives it reads, one per destination: the
	// destination of spec.source.s3 and earlier ones, which stay until they
	// are released. A binding is taken by the first scan that verifies the
	// archive's descriptor with the source.decryption passphrase (or as
	// None without one); for Passphrase the passphrase is copied into an
	// immutable key snapshot Secret (msc-<name>-pitr-key-<h10>, truncated
	// for long names; the entry's encryption.keySecretName names it) and
	// every later scan reads the archive with that snapshot. Entries are
	// always Bound, with reason Bound or KeyMaterialLost; check is never
	// set. A lost encrypted entry is rebuilt from its snapshot's acceptance
	// annotation; a lost plaintext entry is taken again by the next scan.
	// A release removes an entry and keeps its snapshot.
	// +optional
	// +listType=map
	// +listMapKey=id
	// +kubebuilder:validation:MaxItems=16
	PITRArchiveBindings []PITRArchiveBinding `json:"pitrArchiveBindings,omitempty"`

	// Conditions are BucketReadable, SourceConfigKnown and
	// PITRArchiveBindingReady, and Ready, which summarises them.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// StandbyDiscovered is the result of a complete bucket scan.
type StandbyDiscovered struct {
	// LastScanTime is when the most recent complete scan finished.
	// +optional
	LastScanTime *metav1.Time `json:"lastScanTime,omitempty"`

	// LatestDump is the newest dump under the prefix. Absent when the
	// prefix holds no dump (SourceConfigKnown=False/NoDumpFound).
	// +optional
	LatestDump *StandbyDump `json:"latestDump,omitempty"`

	// BinlogArchive is the source PITR archive's verified identity and the
	// window its manifests cover, published together. Absent when the
	// prefix holds no archive, or while the archive's descriptor is missing
	// or refused (SourceConfigKnown says why); LatestDump is still
	// published then.
	// +optional
	BinlogArchive *StandbyBinlogArchive `json:"binlogArchive,omitempty"`
}

// StandbyDump is a dump found under the source prefix.
type StandbyDump struct {
	// Name is the dump directory's basename (the source MysqlBackup name).
	// +required
	Name string `json:"name"`

	// Location is the dump directory's object key under the bucket, with
	// a trailing "/" (e.g. "orders/west/ns_orders/orders-nightly-20260520/",
	// or "orders/west/orders-nightly-20260520/" for a dump taken before the
	// namespace directory).
	// +required
	Location string `json:"location"`

	// CompletionTime is the source-side completion time mysqlsh records in
	// the dump's @.done.json when the dump finishes. Absent for a dump that
	// has not finished.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`

	// GtidExecuted is the GTID set recorded in the dump's @.json metadata.
	// +optional
	GtidExecuted string `json:"gtidExecuted,omitempty"`

	// SizeBytes is the dump's size from its @.json metadata. Absent when the
	// metadata does not record one.
	// +optional
	SizeBytes *int64 `json:"sizeBytes,omitempty"`
}

// StandbyBinlogArchive is the verified source PITR archive under
// "<prefix>/binlogs/" and the window its per-site manifests cover. Sites
// whose manifest carries a history-integrity marker are counted in
// ManifestCount but contribute no files to the window.
type StandbyBinlogArchive struct {
	// Identity is the identity read from the archive's descriptor and
	// verified against every manifest.
	// +required
	Identity PITRArchiveIdentity `json:"identity"`

	// ManifestCount is the number of per-site manifests.
	// +required
	ManifestCount int32 `json:"manifestCount"`

	// FileCount is the number of archived binlog files in the window.
	// +required
	FileCount int32 `json:"fileCount"`

	// SizeBytes is the total size of the archived binlog files in the
	// window.
	// +required
	SizeBytes int64 `json:"sizeBytes"`

	// OldestEventTime is the earliest first-event time of an archived file.
	// +optional
	OldestEventTime *metav1.Time `json:"oldestEventTime,omitempty"`

	// NewestEventTime is the latest last-event time of an archived file.
	// Together with LatestDump it bounds the recoverable point-in-time
	// window.
	// +optional
	NewestEventTime *metav1.Time `json:"newestEventTime,omitempty"`
}

func init() {
	SchemeBuilder.Register(&MysqlStandbyCluster{}, &MysqlStandbyClusterList{})
}
