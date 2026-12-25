package v1beta1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mfg;mfgs,categories=bloodraven;mysql
// +kubebuilder:printcolumn:name="Active",type=string,JSONPath=`.status.activeSite`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z]([-a-z0-9]*[a-z0-9])?$')",message="metadata.name must be a DNS-1035 label (a lowercase letter, then lowercase letters, digits or '-', ending in a letter or digit): it starts the names of the group's Services"
// +kubebuilder:validation:XValidation:rule="self.spec.sites.all(s, size(self.metadata.name) + size(s.name) <= 41)",message="metadata.name plus each spec.sites[].name must be at most 41 characters: the site's Dragonfly StatefulSet <group>-dragonfly-<site> must fit in 52"
// +kubebuilder:validation:XValidation:rule="oldSelf.spec.sites.all(o, self.spec.sites.exists(s, s.name == o.name))",message="spec.sites cannot be removed or renamed; see the site-replacement procedure (Operations > Replacing a site)"
// +kubebuilder:validation:XValidation:rule="has(self.spec.initFromBackup) == has(oldSelf.spec.initFromBackup) && (!has(self.spec.initFromBackup) || ((has(self.spec.initFromBackup.source.backupRef) == has(oldSelf.spec.initFromBackup.source.backupRef) && (!has(self.spec.initFromBackup.source.backupRef) || self.spec.initFromBackup.source.backupRef.name == oldSelf.spec.initFromBackup.source.backupRef.name)) && (has(self.spec.initFromBackup.source.s3) == has(oldSelf.spec.initFromBackup.source.s3) && (!has(self.spec.initFromBackup.source.s3) || (self.spec.initFromBackup.source.s3.bucket == oldSelf.spec.initFromBackup.source.s3.bucket && (has(self.spec.initFromBackup.source.s3.prefix) ? self.spec.initFromBackup.source.s3.prefix : '') == (has(oldSelf.spec.initFromBackup.source.s3.prefix) ? oldSelf.spec.initFromBackup.source.s3.prefix : '') && (has(self.spec.initFromBackup.source.s3.region) ? self.spec.initFromBackup.source.s3.region : '') == (has(oldSelf.spec.initFromBackup.source.s3.region) ? oldSelf.spec.initFromBackup.source.s3.region : '') && (has(self.spec.initFromBackup.source.s3.endpointURL) ? self.spec.initFromBackup.source.s3.endpointURL : '') == (has(oldSelf.spec.initFromBackup.source.s3.endpointURL) ? oldSelf.spec.initFromBackup.source.s3.endpointURL : '') && self.spec.initFromBackup.source.s3.credentialsSecretName == oldSelf.spec.initFromBackup.source.s3.credentialsSecretName))) && (has(self.spec.initFromBackup.source.pvc) == has(oldSelf.spec.initFromBackup.source.pvc) && (!has(self.spec.initFromBackup.source.pvc) || (self.spec.initFromBackup.source.pvc.claimName == oldSelf.spec.initFromBackup.source.pvc.claimName && (has(self.spec.initFromBackup.source.pvc.subPath) ? self.spec.initFromBackup.source.pvc.subPath : '') == (has(oldSelf.spec.initFromBackup.source.pvc.subPath) ? oldSelf.spec.initFromBackup.source.pvc.subPath : '')))) && (has(self.spec.initFromBackup.source.gcs) == has(oldSelf.spec.initFromBackup.source.gcs) && (!has(self.spec.initFromBackup.source.gcs) || (self.spec.initFromBackup.source.gcs.bucket == oldSelf.spec.initFromBackup.source.gcs.bucket && (has(self.spec.initFromBackup.source.gcs.prefix) ? self.spec.initFromBackup.source.gcs.prefix : '') == (has(oldSelf.spec.initFromBackup.source.gcs.prefix) ? oldSelf.spec.initFromBackup.source.gcs.prefix : '') && (has(self.spec.initFromBackup.source.gcs.endpointURL) ? self.spec.initFromBackup.source.gcs.endpointURL : '') == (has(oldSelf.spec.initFromBackup.source.gcs.endpointURL) ? oldSelf.spec.initFromBackup.source.gcs.endpointURL : '') && (has(self.spec.initFromBackup.source.gcs.credentialsSecretName) ? self.spec.initFromBackup.source.gcs.credentialsSecretName : '') == (has(oldSelf.spec.initFromBackup.source.gcs.credentialsSecretName) ? oldSelf.spec.initFromBackup.source.gcs.credentialsSecretName : '') && (has(self.spec.initFromBackup.source.gcs.serviceAccountName) ? self.spec.initFromBackup.source.gcs.serviceAccountName : '') == (has(oldSelf.spec.initFromBackup.source.gcs.serviceAccountName) ? oldSelf.spec.initFromBackup.source.gcs.serviceAccountName : '')))) && (has(self.spec.initFromBackup.source.azureBlob) == has(oldSelf.spec.initFromBackup.source.azureBlob) && (!has(self.spec.initFromBackup.source.azureBlob) || (self.spec.initFromBackup.source.azureBlob.storageAccount == oldSelf.spec.initFromBackup.source.azureBlob.storageAccount && self.spec.initFromBackup.source.azureBlob.container == oldSelf.spec.initFromBackup.source.azureBlob.container && (has(self.spec.initFromBackup.source.azureBlob.prefix) ? self.spec.initFromBackup.source.azureBlob.prefix : '') == (has(oldSelf.spec.initFromBackup.source.azureBlob.prefix) ? oldSelf.spec.initFromBackup.source.azureBlob.prefix : '') && (has(self.spec.initFromBackup.source.azureBlob.endpointURL) ? self.spec.initFromBackup.source.azureBlob.endpointURL : '') == (has(oldSelf.spec.initFromBackup.source.azureBlob.endpointURL) ? oldSelf.spec.initFromBackup.source.azureBlob.endpointURL : '') && (has(self.spec.initFromBackup.source.azureBlob.credentialsSecretName) ? self.spec.initFromBackup.source.azureBlob.credentialsSecretName : '') == (has(oldSelf.spec.initFromBackup.source.azureBlob.credentialsSecretName) ? oldSelf.spec.initFromBackup.source.azureBlob.credentialsSecretName : '') && (has(self.spec.initFromBackup.source.azureBlob.serviceAccountName) ? self.spec.initFromBackup.source.azureBlob.serviceAccountName : '') == (has(oldSelf.spec.initFromBackup.source.azureBlob.serviceAccountName) ? oldSelf.spec.initFromBackup.source.azureBlob.serviceAccountName : '')))) && (has(self.spec.initFromBackup.decryption) == has(oldSelf.spec.initFromBackup.decryption) && (!has(self.spec.initFromBackup.decryption) || (self.spec.initFromBackup.decryption.passphraseSecretKeyRef.name == oldSelf.spec.initFromBackup.decryption.passphraseSecretKeyRef.name && (has(self.spec.initFromBackup.decryption.passphraseSecretKeyRef.key) ? self.spec.initFromBackup.decryption.passphraseSecretKeyRef.key : '') == (has(oldSelf.spec.initFromBackup.decryption.passphraseSecretKeyRef.key) ? oldSelf.spec.initFromBackup.decryption.passphraseSecretKeyRef.key : '')))) && (has(self.spec.initFromBackup.loadOptions) == has(oldSelf.spec.initFromBackup.loadOptions) && (!has(self.spec.initFromBackup.loadOptions) || ((has(self.spec.initFromBackup.loadOptions.threads) ? self.spec.initFromBackup.loadOptions.threads : 0) == (has(oldSelf.spec.initFromBackup.loadOptions.threads) ? oldSelf.spec.initFromBackup.loadOptions.threads : 0) && (has(self.spec.initFromBackup.loadOptions.skipBinlog) == has(oldSelf.spec.initFromBackup.loadOptions.skipBinlog) && (!has(self.spec.initFromBackup.loadOptions.skipBinlog) || self.spec.initFromBackup.loadOptions.skipBinlog == oldSelf.spec.initFromBackup.loadOptions.skipBinlog)) && (has(self.spec.initFromBackup.loadOptions.loadIndexes) == has(oldSelf.spec.initFromBackup.loadOptions.loadIndexes) && (!has(self.spec.initFromBackup.loadOptions.loadIndexes) || self.spec.initFromBackup.loadOptions.loadIndexes == oldSelf.spec.initFromBackup.loadOptions.loadIndexes)) && (has(self.spec.initFromBackup.loadOptions.deferTableIndexes) ? self.spec.initFromBackup.loadOptions.deferTableIndexes : '') == (has(oldSelf.spec.initFromBackup.loadOptions.deferTableIndexes) ? oldSelf.spec.initFromBackup.loadOptions.deferTableIndexes : '') && (has(self.spec.initFromBackup.loadOptions.includeSchemas) ? self.spec.initFromBackup.loadOptions.includeSchemas : []) == (has(oldSelf.spec.initFromBackup.loadOptions.includeSchemas) ? oldSelf.spec.initFromBackup.loadOptions.includeSchemas : []) && (has(self.spec.initFromBackup.loadOptions.excludeSchemas) ? self.spec.initFromBackup.loadOptions.excludeSchemas : []) == (has(oldSelf.spec.initFromBackup.loadOptions.excludeSchemas) ? oldSelf.spec.initFromBackup.loadOptions.excludeSchemas : [])))) && (has(self.spec.initFromBackup.pointInTime) == has(oldSelf.spec.initFromBackup.pointInTime) && (!has(self.spec.initFromBackup.pointInTime) || ((has(self.spec.initFromBackup.pointInTime.archiveProfileName) ? self.spec.initFromBackup.pointInTime.archiveProfileName : '') == (has(oldSelf.spec.initFromBackup.pointInTime.archiveProfileName) ? oldSelf.spec.initFromBackup.pointInTime.archiveProfileName : '') && (has(self.spec.initFromBackup.pointInTime.allowPartial) && self.spec.initFromBackup.pointInTime.allowPartial) == (has(oldSelf.spec.initFromBackup.pointInTime.allowPartial) && oldSelf.spec.initFromBackup.pointInTime.allowPartial) && self.spec.initFromBackup.pointInTime.stopTime == oldSelf.spec.initFromBackup.pointInTime.stopTime && (has(self.spec.initFromBackup.pointInTime.excludeGtids) ? self.spec.initFromBackup.pointInTime.excludeGtids : '') == (has(oldSelf.spec.initFromBackup.pointInTime.excludeGtids) ? oldSelf.spec.initFromBackup.pointInTime.excludeGtids : ''))))))",message="spec.initFromBackup is fixed at creation: it cannot be added, changed or removed. To retry a bootstrap restore that never succeeded, delete the group and create it again with the corrected block (see Backup and restore > A failed bootstrap restore)"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.spec.encryptionAtRest) || !(has(oldSelf.spec.encryptionAtRest.enabled) && oldSelf.spec.encryptionAtRest.enabled) || (has(self.spec.encryptionAtRest) && has(self.spec.encryptionAtRest.enabled) && self.spec.encryptionAtRest.enabled)",message="spec.encryptionAtRest.enabled cannot be turned off or removed once it is true, even if encryption never started. A group without encryption is a new group restored from a backup"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.spec.encryptionAtRest) || !(has(oldSelf.spec.encryptionAtRest.enabled) && oldSelf.spec.encryptionAtRest.enabled) || !has(self.spec.encryptionAtRest) || !(has(self.spec.encryptionAtRest.enabled) && self.spec.encryptionAtRest.enabled) || ((has(self.spec.encryptionAtRest.keyring) && has(self.spec.encryptionAtRest.keyring.dataFileDir) ? self.spec.encryptionAtRest.keyring.dataFileDir : '/run/mysql-keyring') == (has(oldSelf.spec.encryptionAtRest.keyring) && has(oldSelf.spec.encryptionAtRest.keyring.dataFileDir) ? oldSelf.spec.encryptionAtRest.keyring.dataFileDir : '/run/mysql-keyring') && (has(self.spec.encryptionAtRest.keyring) && has(self.spec.encryptionAtRest.keyring.mysqldDir) ? self.spec.encryptionAtRest.keyring.mysqldDir : '/usr/sbin') == (has(oldSelf.spec.encryptionAtRest.keyring) && has(oldSelf.spec.encryptionAtRest.keyring.mysqldDir) ? oldSelf.spec.encryptionAtRest.keyring.mysqldDir : '/usr/sbin') && (has(self.spec.encryptionAtRest.keyring) && has(self.spec.encryptionAtRest.keyring.pluginDir) ? self.spec.encryptionAtRest.keyring.pluginDir : '/usr/lib64/mysql/plugin') == (has(oldSelf.spec.encryptionAtRest.keyring) && has(oldSelf.spec.encryptionAtRest.keyring.pluginDir) ? oldSelf.spec.encryptionAtRest.keyring.pluginDir : '/usr/lib64/mysql/plugin'))",message="spec.encryptionAtRest.keyring.dataFileDir, mysqldDir and pluginDir cannot change while encryption is enabled"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.spec.backup) || !has(self.spec.backup) || !has(oldSelf.spec.backup.pitr) || !has(self.spec.backup.pitr) || !(has(oldSelf.spec.backup.pitr.enabled) && oldSelf.spec.backup.pitr.enabled) || !(has(self.spec.backup.pitr.enabled) && self.spec.backup.pitr.enabled) || !has(oldSelf.spec.backup.pitr.profileName) || !has(self.spec.backup.pitr.profileName) || oldSelf.spec.backup.pitr.profileName != self.spec.backup.pitr.profileName || !has(oldSelf.spec.backup.profiles) || !has(self.spec.backup.profiles) || self.spec.backup.profiles.all(p, p.name != self.spec.backup.pitr.profileName || oldSelf.spec.backup.profiles.all(o, o.name != p.name || !(o.storage.type == p.storage.type && has(o.storage.s3) == has(p.storage.s3) && (!has(o.storage.s3) || (o.storage.s3.bucket == p.storage.s3.bucket && (has(o.storage.s3.prefix) ? o.storage.s3.prefix : '') == (has(p.storage.s3.prefix) ? p.storage.s3.prefix : '') && (has(o.storage.s3.endpointURL) ? o.storage.s3.endpointURL : '') == (has(p.storage.s3.endpointURL) ? p.storage.s3.endpointURL : ''))) && has(o.storage.pvc) == has(p.storage.pvc) && (!has(o.storage.pvc) || ((has(o.storage.pvc.claimName) ? o.storage.pvc.claimName : '') == (has(p.storage.pvc.claimName) ? p.storage.pvc.claimName : '') && (has(o.storage.pvc.subPath) ? o.storage.pvc.subPath : '') == (has(p.storage.pvc.subPath) ? p.storage.pvc.subPath : '')))) || (has(o.encryption) == has(p.encryption) && (!has(o.encryption) || ((has(o.encryption.algorithm) ? o.encryption.algorithm : 'AES-256-GCM') == (has(p.encryption.algorithm) ? p.encryption.algorithm : 'AES-256-GCM') && o.encryption.passphraseSecretKeyRef.name == p.encryption.passphraseSecretKeyRef.name && (has(o.encryption.passphraseSecretKeyRef.key) ? o.encryption.passphraseSecretKeyRef.key : 'passphrase') == (has(p.encryption.passphraseSecretKeyRef.key) ? p.encryption.passphraseSecretKeyRef.key : 'passphrase'))))))",message="spec.backup.profiles[pitr.profileName].encryption (presence, algorithm, passphraseSecretKeyRef) cannot change while that profile archives PITR binlogs to the same storage; create a new profile with a new storage prefix and its own passphrase, switch spec.backup.pitr.profileName to it, wait until its archive binding is Bound, then take a full backup (see Backup encryption > Rotation)"

// MysqlFailoverGroup is the Schema for the mysqlfailovergroups API.
type MysqlFailoverGroup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec MysqlFailoverGroupSpec `json:"spec"`
	// +optional
	Status MysqlFailoverGroupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MysqlFailoverGroupList contains a list of MysqlFailoverGroup.
type MysqlFailoverGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MysqlFailoverGroup `json:"items"`
}

// The initFromBackup archive-profile rule runs at creation only
// (optionalOldSelf: oldSelf has no value on create). It tests
// oldSelf.?sites, not oldSelf.hasValue(), so it still compiles where the
// API server drops optionalOldSelf from a CRD (CRDValidationRatcheting off,
// possible on 1.31 and 1.32): there it is an update-only rule that passes.

// MysqlFailoverGroupSpec defines the desired state of MysqlFailoverGroup.
// +kubebuilder:validation:XValidation:rule="self.sites.all(x, self.sites.filter(y, y.serverID == x.serverID).size() == 1)",message="spec.sites[].serverID must be unique within the group"
// +kubebuilder:validation:XValidation:rule="self.sites.filter(s, s.role == 'PrimaryCandidate').size() >= 2",message="spec.sites must contain at least two sites with role PrimaryCandidate"
// +kubebuilder:validation:XValidation:rule="!has(self.splitBrainPolicy) || !has(self.splitBrainPolicy.sitePriorities) || self.splitBrainPolicy.sitePriorities.all(p, self.sites.exists(s, s.name == p && s.role == 'PrimaryCandidate'))",message="splitBrainPolicy.sitePriorities entries must match the names of sites with role PrimaryCandidate"
// +kubebuilder:validation:XValidation:rule="!has(self.serviceTemplate) || !has(self.serviceTemplate.externalTrafficPolicy) || (has(self.serviceTemplate.type) && self.serviceTemplate.type in ['NodePort', 'LoadBalancer'])",message="serviceTemplate.externalTrafficPolicy requires serviceTemplate.type NodePort or LoadBalancer"
// +kubebuilder:validation:XValidation:rule="self.sites.all(s, !has(s.serviceTemplate) || !has(s.serviceTemplate.externalTrafficPolicy) || ((has(s.serviceTemplate.type) ? s.serviceTemplate.type : (has(self.serviceTemplate) && has(self.serviceTemplate.type) ? self.serviceTemplate.type : 'ClusterIP')) in ['NodePort', 'LoadBalancer']))",message="site serviceTemplate.externalTrafficPolicy requires an effective type of NodePort or LoadBalancer"
// +kubebuilder:validation:XValidation:rule="self.sites.all(s, !has(s.serviceTemplate) || !has(s.serviceTemplate.nodePort) || ((has(s.serviceTemplate.type) ? s.serviceTemplate.type : (has(self.serviceTemplate) && has(self.serviceTemplate.type) ? self.serviceTemplate.type : 'ClusterIP')) in ['NodePort', 'LoadBalancer']))",message="site serviceTemplate.nodePort requires an effective type of NodePort or LoadBalancer"
// +kubebuilder:validation:XValidation:rule="self.sites.all(s, !has(self.serviceTemplate) || !has(self.serviceTemplate.externalTrafficPolicy) || ((has(s.serviceTemplate) && has(s.serviceTemplate.type) ? s.serviceTemplate.type : (has(self.serviceTemplate.type) ? self.serviceTemplate.type : 'ClusterIP')) in ['NodePort', 'LoadBalancer']))",message="inherited externalTrafficPolicy requires each effective site service type to be NodePort or LoadBalancer"
// +kubebuilder:validation:XValidation:rule="!has(self.encryptionAtRest) || !self.encryptionAtRest.enabled || has(self.tls)",message="spec.encryptionAtRest.enabled requires spec.tls: MySQL requires a secure connection to clone encrypted data"
// +kubebuilder:validation:XValidation:rule="!has(self.encryptionAtRest) || !self.encryptionAtRest.enabled || !has(self.encryptionAtRest.keyring) || !has(self.encryptionAtRest.keyring.dataFileDir) || (self.encryptionAtRest.keyring.dataFileDir != '/var/lib/mysql' && !self.encryptionAtRest.keyring.dataFileDir.startsWith('/var/lib/mysql/'))",message="spec.encryptionAtRest.keyring.dataFileDir must not be inside the MySQL data directory"
// +kubebuilder:validation:XValidation:rule="oldSelf.?sites.hasValue() || !has(self.initFromBackup) || !has(self.initFromBackup.pointInTime) || !has(self.initFromBackup.pointInTime.archiveProfileName) || (has(self.backup) && has(self.backup.profiles) && self.backup.profiles.exists(p, p.name == self.initFromBackup.pointInTime.archiveProfileName))",message="spec.initFromBackup.pointInTime.archiveProfileName must name an entry of spec.backup.profiles",optionalOldSelf=true
type MysqlFailoverGroupSpec struct {
	// Image is the MySQL container image. Default: mysql:9.7
	// +kubebuilder:default="mysql:9.7"
	// +optional
	Image string `json:"image,omitempty"`

	// ImagePullSecrets are the pull Secrets of the MySQL pods, in the
	// group's namespace. They apply to every image those pods run: image
	// (also run by the init and keyring-init containers), the sidecar, and
	// extraContainers and extraInitContainers. A non-empty list replaces
	// the pull Secrets of the pods' ServiceAccount (the namespace's
	// default), as in any pod, so it must cover every registry the pods
	// pull from. The group's Jobs and CronJobs use
	// spec.backup.imagePullSecrets instead. Order does not matter. A change
	// rolls the sites. Keyed by name; a name must not be empty.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:XValidation:rule="self.all(s, size(s.name) > 0)",message="spec.imagePullSecrets[].name must not be empty"
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// Sites defines the sites that form this failover group. The slice must
	// contain at least two sites with role PrimaryCandidate; additional
	// sites with role DisasterRecovery may be appended for cross-region DR.
	// Failover is performed by picking the best PrimaryCandidate replica
	// when the active site is lost.
	//
	// The list is a map keyed by name, so names are unique and server-side
	// apply merges per site. MaxItems is set to 16 so the Kubernetes CEL
	// cost estimator can bound the serverID-uniqueness and priority
	// validation rules. Real deployments are expected to use well under
	// that.
	// +required
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=2
	// +kubebuilder:validation:MaxItems=16
	Sites []SiteSpec `json:"sites"`

	// Credentials configures per-role MySQL credential management. The
	// operator manages MySQL users and privileges for each configured role.
	// +required
	Credentials CredentialsSpec `json:"credentials"`

	// TLS configures TLS for the MySQL instances.
	// +optional
	TLS *TLSSpec `json:"tls,omitempty"`

	// DNS configures the external DNS record managed via the external-dns DNSEndpoint CRD.
	// +required
	DNS DNSSpec `json:"dns"`

	// PollInterval is the interval for polling MySQL instances. After a site
	// reaches FailureThreshold and continues failing, that site's probes back
	// off exponentially to a 30s cap; other sites keep this interval.
	// Default: 2s. Bounds: 1s to 5m.
	// +kubebuilder:default="2s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1s') && duration(self) <= duration('5m')",message="pollInterval must be between 1s and 5m"
	// +optional
	PollInterval *metav1.Duration `json:"pollInterval,omitempty"`

	// FailureThreshold is how many consecutive failures before marking unreachable. Default: 3
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +optional
	FailureThreshold int32 `json:"failureThreshold,omitempty"`

	// RecoveryThreshold is how many consecutive successes before marking recovered. Default: 2
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +optional
	RecoveryThreshold int32 `json:"recoveryThreshold,omitempty"`

	// FailoverCooldown is the minimum time between failovers, the
	// anti-flap guard; it cannot be disabled. Default: 5m. Bounds: 30s to
	// 24h.
	// +kubebuilder:default="5m0s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('30s') && duration(self) <= duration('24h')",message="failoverCooldown must be between 30s and 24h"
	// +optional
	FailoverCooldown *metav1.Duration `json:"failoverCooldown,omitempty"`

	// ConnectionDrainTimeout bounds the operator-side retry window for
	// evicting application sessions from a fenced former primary after an
	// emergency failover or autonomous self-fence. This drain runs only
	// after promotion has completed, so it cannot kill the operator's
	// promotion session. Default: 30s. Bounds: 1s to 10m.
	// +kubebuilder:default="30s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1s') && duration(self) <= duration('10m')",message="connectionDrainTimeout must be between 1s and 10m"
	// +optional
	ConnectionDrainTimeout *metav1.Duration `json:"connectionDrainTimeout,omitempty"`

	// Sidecar configures the sidecar container: its image, resources,
	// lease and peer-check timing. Default: {} (the block's own defaults
	// apply when it is omitted).
	// +kubebuilder:default={}
	// +optional
	Sidecar SidecarSpec `json:"sidecar,omitempty"`

	// CloneTimeout bounds CLONE INSTANCE operations. It sets the session
	// variables net_read_timeout and net_write_timeout (per session before
	// cloning) and the global variable clone_ddl_timeout (GLOBAL-only; set
	// via SET GLOBAL before cloning), all in whole seconds, rounded up.
	// Default: 1h. Bounds: 1m to 24h.
	// +kubebuilder:default="1h0m0s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('24h')",message="cloneTimeout must be between 1m and 24h"
	// +optional
	CloneTimeout *metav1.Duration `json:"cloneTimeout,omitempty"`

	// MysqlConf overrides default my.cnf settings. Keys are option names
	// (letters, digits, '_', '.', '-'); values are single lines.
	// +optional
	// +kubebuilder:validation:MaxProperties=128
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.matches('^[A-Za-z0-9_.-]+$'))",message="mysqlConf keys must be option names: letters, digits, '_', '.' or '-'"
	MysqlConf map[string]MysqlConfValue `json:"mysqlConf,omitempty"`

	// Replication configures replication health monitoring.
	// +optional
	Replication *ReplicationSpec `json:"replication,omitempty"`

	// UpdateStrategy controls how spec changes are rolled out. Default:
	// {type: OrderedUpdate}.
	// +kubebuilder:default={}
	// +optional
	UpdateStrategy UpdateStrategy `json:"updateStrategy,omitempty"`

	// TerminationGracePeriodSeconds is the grace period for MySQL container shutdown.
	// Default: 600 (groups created while the default was 60 store 60 and keep it
	// until the field is set). It is a maximum, not a delay: mysqld exits as soon as its
	// shutdown flush ends; the cost is that a hung mysqld is killed later.
	// A change rolls every site: an ordered update under OrderedUpdate, every
	// site at once under Recreate.
	// +kubebuilder:default=600
	// +kubebuilder:validation:Minimum=1
	// +optional
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`

	// PodLabels are additional labels applied to every MySQL pod managed by this failover group.
	// These are merged with the operator's required labels; operator labels take precedence on conflict.
	// A change rolls every site: an ordered update under OrderedUpdate, every
	// site at once under Recreate.
	// +optional
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// PodAnnotations are additional annotations applied to every MySQL pod managed by this failover group.
	// These are merged with the operator's required annotations; operator annotations take precedence on conflict.
	// A change rolls every site: an ordered update under OrderedUpdate, every
	// site at once under Recreate.
	// +optional
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// ServiceTemplate customizes the Services created by the operator (site, primary, and replicas).
	// +optional
	ServiceTemplate *ServiceTemplate `json:"serviceTemplate,omitempty"`

	// ExtraContainers are additional containers injected into every MySQL pod.
	// Useful for exporters, log shippers, or other sidecars. Keyed by name.
	// A change rolls every site: an ordered update under OrderedUpdate, every
	// site at once under Recreate.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	ExtraContainers []corev1.Container `json:"extraContainers,omitempty"`

	// ExtraInitContainers are additional init containers injected into every MySQL pod.
	// These run after the operator's built-in init container. Keyed by name.
	// A change rolls every site: an ordered update under OrderedUpdate, every
	// site at once under Recreate.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	ExtraInitContainers []corev1.Container `json:"extraInitContainers,omitempty"`

	// Backup configures scheduled and on-demand backups for this failover
	// group. Omit the field to disable backups entirely.
	// +optional
	Backup *BackupSpec `json:"backup,omitempty"`

	// InitFromBackup, when set, gates normal bootstrap on a one-shot
	// restore of the given backup into the initial primary site. The
	// restore runs once; after success it is skipped on subsequent
	// reconciles even if this field is still populated.
	// +optional
	InitFromBackup *InitFromBackupSpec `json:"initFromBackup,omitempty"`

	// SplitBrainPolicy configures automated resolution when more than
	// one site is simultaneously writable and there is no prior
	// failover history the operator can use to pick a winner (for
	// example, after a fresh deploy or an operator restart that lost
	// in-memory state). When omitted, or when SitePriorities is empty,
	// the operator takes no automated action and alerts only (manual
	// resolution required).
	// +optional
	SplitBrainPolicy *SplitBrainPolicySpec `json:"splitBrainPolicy,omitempty"`

	// RestoreInPlace, when set, runs a re-triggerable destructive
	// restore against the currently-active primary. Unlike
	// InitFromBackup (one-shot, greenfield), this field is meant to be
	// edited repeatedly: bumping spec.restoreInPlace.confirm to a newer
	// RFC 3339 timestamp triggers another restore. See RestoreInPlaceSpec
	// for the full-instance vs per-schema semantics and the fencing
	// choreography.
	// +optional
	RestoreInPlace *RestoreInPlaceSpec `json:"restoreInPlace,omitempty"`

	// PlannedFailover configures cluster-wide defaults for the graceful
	// planned-failover API. The admin triggers a planned failover by
	// annotating the CR with bloodraven.shipstream.io/planned-failover=<site>;
	// this block lets the knobs live on the CR rather than being spelled
	// into every kubectl annotate.
	// +optional
	PlannedFailover *PlannedFailoverSpec `json:"plannedFailover,omitempty"`

	// Deployment configures how the deployment API (/deploy/v1) admits
	// coordination for this group. Omitted keeps the defaults of every
	// field.
	// +optional
	Deployment *DeploymentAPISpec `json:"deployment,omitempty"`

	// Dragonfly configures an optional per-site Dragonfly cluster
	// co-managed with MySQL. When omitted or disabled, no Dragonfly
	// resources are created.
	// +optional
	Dragonfly *DragonflySpec `json:"dragonfly,omitempty"`

	// PodSecurityContext optionally sets the pod-level security context for
	// the MySQL Deployment. When nil (default), no security context is
	// set on the pod; this preserves backward compatibility with existing
	// clusters whose PVCs were created without FSGroup. Setting this field
	// will apply the value as-is to the pod; the operator does not merge it
	// with hardened defaults. To enable Restricted PSS, set the standard
	// fields (RunAsNonRoot, RunAsUser, RunAsGroup, FSGroup, SeccompProfile).
	// See https://bloodraven.dev/docs/configuration/production-hardening for the upgrade procedure.
	// +optional
	PodSecurityContext *corev1.PodSecurityContext `json:"podSecurityContext,omitempty"`

	// ContainerSecurityContext optionally sets the container-level security
	// context for the MySQL Deployment's `mysql` and `sidecar` containers.
	// Same backward-compatibility semantics as PodSecurityContext.
	// +optional
	ContainerSecurityContext *corev1.SecurityContext `json:"containerSecurityContext,omitempty"`

	// IDAssignment selects who chooses the user, group and fsGroup IDs of
	// the pods the operator creates for this group.
	//
	// Operator (the default, also when unset) keeps the IDs the operator
	// fills in where its pods need one: the sidecar runs as uid/gid 999
	// (the MySQL image's mysql user) when PITR or encryption at rest is
	// on, and backup, restore, verification and cleanup Jobs run as
	// uid/gid/fsGroup 27.
	//
	// Platform sets none of those IDs: the platform assigns them, as
	// OpenShift's restricted-v2 SecurityContextConstraints do (an
	// arbitrary uid from the namespace's range, group 0, the namespace's
	// fsGroup), and rejects a pod that asks for any other. Every
	// container of a MySQL pod must then run with the same uid, which
	// OpenShift does; on other platforms set
	// spec.podSecurityContext.runAsUser. With encryption at rest the
	// mysql container also gets a memory-backed emptyDir at
	// /opt/bloodraven for its private mysqld copy and keyring component
	// files, which a non-root process cannot write into the image.
	// IDs set in spec.podSecurityContext, spec.containerSecurityContext
	// or spec.backup.{pod,container}SecurityContext still apply in both
	// modes.
	//
	// Choose it when the group is created. Changing it on a running group
	// rolls its MySQL pods when PITR or encryption at rest is on, and the
	// new pods run as a different uid than the one that owns the data
	// directory. See https://bloodraven.dev/docs/get-started/install-production#openshift.
	// +kubebuilder:validation:Enum=Operator;Platform
	// +optional
	IDAssignment IDAssignment `json:"idAssignment,omitempty"`

	// EncryptionAtRest configures MySQL InnoDB data-at-rest encryption
	// using the GPL component_keyring_file keyring component, with the
	// live keyring projected from a per-site Kubernetes Secret so no key
	// material lands on the MySQL data PVC or a worker-node disk.
	//
	// Requires spec.tls: MySQL mandates a secure connection when cloning
	// encrypted data, and Bloodraven bootstraps replicas with CLONE
	// INSTANCE.
	// +optional
	EncryptionAtRest *EncryptionAtRestSpec `json:"encryptionAtRest,omitempty"`

	// License is an optional Ed25519-signed JWT recording this group's
	// Bloodraven license. It is a public assertion, not a credential —
	// leaking it does not grant access to anything. The operator verifies
	// it offline (no network) and exposes organization, edition, and
	// update-period end as logs and metrics. It never gates functionality
	// or changes failover behavior. When empty, the operator-level license
	// is used if set; otherwise the group is observed as Community. The
	// value is a compact JWS (three base64url segments joined by '.').
	// +optional
	// +kubebuilder:validation:MaxLength=4096
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$`
	License string `json:"license,omitempty"`

	// WorkloadRouting configures opt-in active-site role labeling on
	// warm-standby application pods (Strategy 3) so shared cross-site
	// application Services follow the active writable site without failing
	// standby Deployment readiness probes.
	// +optional
	WorkloadRouting *WorkloadRoutingSpec `json:"workloadRouting,omitempty"`
}

// WorkloadRoutingSpec configures opt-in active-site role labeling on
// warm-standby application pods.
type WorkloadRoutingSpec struct {
	// Enabled turns on active-site pod label syncing for opt-in application
	// pods carrying bloodraven.shipstream.io/workload-group,
	// bloodraven.shipstream.io/workload-group-namespace, and
	// bloodraven.shipstream.io/site.
	Enabled bool `json:"enabled"`

	// Namespaces optionally restricts which namespaces are searched for
	// opt-in workload pods. When omitted or empty, all namespaces are
	// searched. Each entry must be a valid DNS-1123 Kubernetes namespace name.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +listType=set
	Namespaces []string `json:"namespaces,omitempty"`
}

// MysqlConfValue is one my.cnf option value: a single line of at most 1024
// characters, written after "key=" as it is.
// +kubebuilder:validation:MaxLength=1024
// +kubebuilder:validation:Pattern=`^[^\r\n\x00]*$`
type MysqlConfValue string

// SplitBrainPolicySpec configures automated split-brain resolution.
//
// SitePriorities declares an ordered list of authoritative sites that
// win unresolvable ties. When more than one site is writable and the
// operator cannot infer a winner from its own failover history, the
// operator walks the list in order and promotes the first entry that
// is currently writable; every other writable site is fenced.
//
// Entries must reference sites with role PrimaryCandidate: a
// DisasterRecovery site is never auto-promoted, and naming one here is
// rejected by validation.
//
// This is a policy decision, not a safety feature: any writes accepted
// on losing sites that did not replicate to the winner will be isolated
// when those sites are fenced. The existing divergent-GTID detection
// will block auto-rejoin of any losing site whose GTID set contains
// transactions the winner never saw; those transactions are only
// recoverable via re-clone.
type SplitBrainPolicySpec struct {
	// SitePriorities is the ordered list of PrimaryCandidate site
	// names that win unresolvable split-brain ties. The first entry
	// that is currently writable becomes the new primary; every other
	// writable site is fenced. If empty, the operator falls back to
	// manual resolution (alert only).
	//
	// MaxItems must stay equal to spec.sites' MaxItems so the CEL cost
	// estimator can bound the "every priority entry names a real
	// PrimaryCandidate" rule.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MaxLength=20
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="self.all(x, self.filter(y, y == x).size() == 1)",message="splitBrainPolicy.sitePriorities entries must be unique"
	SitePriorities []string `json:"sitePriorities,omitempty"`
}

// DeploymentAPISpec configures the deployment API's admission policy for
// one group.
type DeploymentAPISpec struct {
	// AdmitDuringNonActiveRecovery keeps the group stable for the
	// deployment API, so it grants new leases, while the only recovery in
	// the group is that of sites other than the active site and is their
	// own: an unreachable replica, a replica that does not replicate or
	// whose source correction failed, an old primary waiting for its
	// reclone or being reattached, or a site that lost transactions the
	// active site still holds. Every default per-site check runs on every
	// site, and a site is waived only when each check it fails is one of
	// these and its latest probe answered read-only. Anything else that
	// makes the group unstable still refuses: a planned failover, an
	// ordered update, a restore and its peer reclones, a Dragonfly upgrade
	// or Dragonfly problem, a clone in progress (the reclone itself) or
	// one that failed, a writable, unclassified or writable-answering
	// non-active site, a source correction the operator holds back itself
	// or that failed on the active site, a topology change not yet
	// persisted or observed, and any recovery or divergence on the active
	// site. The deployment API lists the waived sites in
	// nonActiveRecovery. The policy changes deployment admission only (GET
	// and grants), not failover, promotion or the paced rollout, and
	// changing it does not revoke a held lease.
	//
	// The cost is redundancy: schema changes then run while the waived
	// sites are behind or unavailable. If the active site fails meanwhile,
	// emergency failover can still promote a waived read-only site, which
	// lacks the deployment's changes and every write it missed. DDL can
	// also make a later replay of a divergent site's transactions fail.
	// Default: false (any site's recovery makes the group unstable).
	// +optional
	AdmitDuringNonActiveRecovery bool `json:"admitDuringNonActiveRecovery,omitempty"`
}

// AdmitsDuringNonActiveRecovery reports whether the group's deployment
// admission waives the recovery of non-active sites
// (spec.deployment.admitDuringNonActiveRecovery).
func (s *MysqlFailoverGroupSpec) AdmitsDuringNonActiveRecovery() bool {
	return s.Deployment != nil && s.Deployment.AdmitDuringNonActiveRecovery
}

// ReplicationSpec configures replication health monitoring.
type ReplicationSpec struct {
	// MaxLagSeconds is the maximum acceptable replication lag, in seconds,
	// before marking degraded. 0 requires the replica to be fully caught
	// up. Default: 300.
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxLagSeconds *int64 `json:"maxLagSeconds,omitempty"`

	// ReadOnlyMaxLagSeconds is the maximum lag for a read-only site's
	// client-facing endpoint. Nil inherits MaxLagSeconds; explicit zero
	// requires the reader to be fully caught up.
	// +optional
	// +kubebuilder:validation:Minimum=0
	ReadOnlyMaxLagSeconds *int64 `json:"readOnlyMaxLagSeconds,omitempty"`
}

// SiteRole describes the promotion eligibility of a site.
//
// PrimaryCandidate sites are full participants: they can be promoted
// as the active primary during failover, and they count against the
// minimum-two-candidate quorum that the CRD requires.
//
// DisasterRecovery sites are passive replicas. They follow the active
// primary (typical use: cross-region DR) and are never considered as
// promotion targets: the operator will not auto-promote them on
// failover, and the split-brain priority picker treats them as
// ineligible winners.
//
// A writable DisasterRecovery site is an anomaly (the role implies
// read-only replication), and when the operator detects that anomaly
// during split-brain resolution it fences the site along with the other
// losers so divergent writes cannot continue. The role limits
// *promotion* and *policy eligibility*; it does not exempt the site
// from the same safety fencing that protects PrimaryCandidate losers.
//
// ReadOnly sites are serving replicas that are never promoted and do not
// participate in core failover-group readiness.
// +kubebuilder:validation:Enum=PrimaryCandidate;DisasterRecovery;ReadOnly
type SiteRole string

const (
	// SiteRolePrimaryCandidate is the default role: a site that
	// participates in failover elections.
	SiteRolePrimaryCandidate SiteRole = "PrimaryCandidate"

	// SiteRoleDisasterRecovery is a passive replica role: a site that
	// follows the active primary but is never promoted automatically.
	SiteRoleDisasterRecovery SiteRole = "DisasterRecovery"

	// SiteRoleReadOnly is a serving replica that is never promoted and
	// does not participate in core failover-group readiness.
	SiteRoleReadOnly SiteRole = "ReadOnly"
)

// UpdateStrategyType is how spec changes are rolled out to the sites.
// +kubebuilder:validation:Enum=OrderedUpdate;Recreate
type UpdateStrategyType string

const (
	// UpdateStrategyOrderedUpdate rolls one site at a time: the followers
	// first, then the active site after a handoff to an updated standby.
	UpdateStrategyOrderedUpdate UpdateStrategyType = "OrderedUpdate"
	// UpdateStrategyRecreate patches every site's Deployment at once.
	UpdateStrategyRecreate UpdateStrategyType = "Recreate"
)

// UpdateStrategy controls how spec changes are rolled out.
type UpdateStrategy struct {
	// Type is the rollout strategy. Default: OrderedUpdate.
	// +kubebuilder:default=OrderedUpdate
	// +optional
	Type UpdateStrategyType `json:"type,omitempty"`
}

// EffectiveType returns the strategy type, defaulting to OrderedUpdate
// when unset (an object that bypassed CRD defaulting).
func (u UpdateStrategy) EffectiveType() UpdateStrategyType {
	if u.Type == "" {
		return UpdateStrategyOrderedUpdate
	}
	return u.Type
}

// SiteSpec defines the configuration for a single site in the failover group.
// +kubebuilder:validation:XValidation:rule="self.role == 'ReadOnly' || (has(self.taintNodeSelector) && has(self.loadBalancerIP))",message="taintNodeSelector and loadBalancerIP are required unless role is ReadOnly"
type SiteSpec struct {
	// Name is the site identifier (e.g. "iad", "pdx", "lhr"), the key of
	// spec.sites. It is a DNS label of at most 20 characters, and the
	// group name plus the site name are at most 41 characters: the site
	// name is part of the names of the site's Deployment, PVC, Services
	// and Dragonfly StatefulSet, of label values and of object-storage
	// keys. Sites cannot be removed or renamed.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=20
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// ServerID is the MySQL server_id of this site's server. It must be
	// unique within the group, and it cannot change: it identifies the
	// server in the binary logs, the PITR archive and backup stamps, so it
	// does not depend on the order of spec.sites. Use 101, 102, ... in
	// declaration order unless another scheme is needed.
	// +required
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4294967295
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="serverID is immutable; see the site-replacement procedure"
	ServerID int64 `json:"serverID"`

	// Role governs whether this site can be auto-promoted on failover.
	// Default: PrimaryCandidate.
	// +kubebuilder:default=PrimaryCandidate
	// +optional
	Role SiteRole `json:"role,omitempty"`

	// Zone is the Kubernetes topology zone for node selection. It cannot
	// change: the site's volume is bound to its zone. It is the value of
	// the pods' topology.kubernetes.io/zone node selector, so it follows
	// the Kubernetes label-value grammar.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="zone is immutable: the site's volume cannot follow its pods into another zone; see the site-replacement procedure"
	// +required
	Zone string `json:"zone"`

	// TaintNodeSelector identifies the Kubernetes nodes that receive this
	// failover group's db-readonly taint when this site is not writable. Use
	// group-scoped labels so one physical node can participate in multiple
	// failover groups at the same site.
	// +kubebuilder:validation:MinProperties=1
	// +optional
	TaintNodeSelector map[string]string `json:"taintNodeSelector,omitempty"`

	// LoadBalancerIP is the IPv4 address the DNS record points at while
	// this site is active. Required unless role is ReadOnly.
	// +kubebuilder:validation:Format=ipv4
	// +kubebuilder:validation:MaxLength=15
	// +optional
	LoadBalancerIP string `json:"loadBalancerIP,omitempty"`

	// Storage configures the persistent volume for this site.
	// +required
	Storage StorageSpec `json:"storage"`

	// Resources defines the compute resources for the MySQL container.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// MysqlConf overrides group-level MySQL settings for this site, with
	// the same key and value rules as spec.mysqlConf.
	// +optional
	// +kubebuilder:validation:MaxProperties=128
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.matches('^[A-Za-z0-9_.-]+$'))",message="mysqlConf keys must be option names: letters, digits, '_', '.' or '-'"
	MysqlConf map[string]MysqlConfValue `json:"mysqlConf,omitempty"`

	// ServiceTemplate overrides the group Service template for this site's
	// client-facing MySQL Service.
	// +optional
	ServiceTemplate *SiteServiceTemplate `json:"serviceTemplate,omitempty"`
}

// EffectiveRole returns the site's role, defaulting to
// SiteRolePrimaryCandidate when unset. Callers should prefer this over
// reading Role directly so that the default is applied consistently even
// for objects that bypassed CRD validation (e.g., in-memory test fixtures).
func (s SiteSpec) EffectiveRole() SiteRole {
	if s.Role == "" {
		return SiteRolePrimaryCandidate
	}
	return s.Role
}

// IsPromotable reports whether this site can be auto-promoted to primary
// during failover.
func (s SiteSpec) IsPromotable() bool {
	return s.EffectiveRole() == SiteRolePrimaryCandidate
}

// StorageSpec defines the class and requested size of the site's data PVC.
type StorageSpec struct {
	// StorageClassName is the name of the StorageClass, a DNS-1123
	// subdomain as the PVC requires. Immutable.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storageClassName is immutable; see the site-replacement procedure"
	// +required
	StorageClassName string `json:"storageClassName"`

	// Size is the storage requested for the site's data PVC, including a
	// replacement after PVC loss. It can increase. Sizes are compared by
	// quantity, so 1Gi and 1024Mi are equivalent.
	// +kubebuilder:validation:XValidation:rule="quantity(self).compareTo(quantity(oldSelf)) >= 0",message="storage size cannot decrease"
	// +required
	Size StorageQuantity `json:"size"`
}

// StorageQuantity is a positive storage size written as a Kubernetes
// quantity string, such as "100Gi" or "1.5Ti". It is a string rather than
// a resource.Quantity: the operator's own writes keep it as written, and
// its length is bounded, which a CEL rule comparing two sizes needs to stay
// within the cost budget. A bare integer is a number of bytes and must be
// quoted ("10737418240").
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=64
// +kubebuilder:validation:Pattern=`^(([0-9]+(\.[0-9]*)?)|(\.[0-9]+))(([KMGTPE]i)|[numkMGTPE]|([eE](\+|-)?(([0-9]+(\.[0-9]*)?)|(\.[0-9]+))))?$`
// +kubebuilder:validation:XValidation:rule="quantity(self).isGreaterThan(quantity('0'))",message="a storage size must be greater than 0"
type StorageQuantity string

// Quantity parses the size. Admission refuses a value it cannot parse.
func (q StorageQuantity) Quantity() (resource.Quantity, error) {
	return resource.ParseQuantity(string(q))
}

// TLSSpec configures TLS for MySQL.
type TLSSpec struct {
	// SecretName is the name of the Secret holding the server certificate
	// (tls.crt), its private key (tls.key) and the CA bundle (ca.crt). The
	// operator does not issue certificates; create the Secret yourself or
	// with a tool such as cert-manager.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +required
	SecretName string `json:"secretName"`
}

// DNSSpec configures the external DNS record managed by the operator.
// Bloodraven creates a DNSEndpoint CR (externaldns.k8s.io/v1alpha1) that
// external-dns watches and syncs to the configured DNS provider.
type DNSSpec struct {
	// Hostname is the fully-qualified DNS name to update on failover
	// (e.g. "lion.az.example.com"). Apps should CNAME to this hostname.
	// +kubebuilder:validation:MinLength=1
	// +required
	Hostname string `json:"hostname"`

	// TTLSeconds is the DNS record TTL in seconds. Default: 60
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=1
	// +optional
	TTLSeconds int64 `json:"ttlSeconds,omitempty"`
}

// DeletionPolicy is what happens to the state a resource manages outside
// Kubernetes when the resource is deleted. Each kind's deletionPolicy field
// says what that state is and which value is its default.
// +kubebuilder:validation:Enum=Retain;Delete
type DeletionPolicy string

const (
	// DeletionPolicyRetain leaves the managed state in place.
	DeletionPolicyRetain DeletionPolicy = "Retain"
	// DeletionPolicyDelete deletes the managed state before the resource
	// is released.
	DeletionPolicyDelete DeletionPolicy = "Delete"
)

// SidecarSpec configures the sidecar container behavior.
// +kubebuilder:validation:XValidation:rule="duration(has(self.leaseTimeout) ? self.leaseTimeout : '20s') >= duration(has(self.peerCheckInterval) ? self.peerCheckInterval : '5s') + duration(has(self.peerCheckInterval) ? self.peerCheckInterval : '5s') + duration(has(self.peerCheckInterval) ? self.peerCheckInterval : '5s')",message="sidecar.leaseTimeout must be at least 3x sidecar.peerCheckInterval"
type SidecarSpec struct {
	// Image is the sidecar image, also used by the init container. Unset
	// means the sidecar image the running operator release ships with
	// (the chart's sidecar.image.repository and sidecar.image.tag), so an
	// operator upgrade moves the sidecar with it; an empty string is
	// refused. A value pins the image; the operator warns
	// (SidecarVersionSkew) when a pin is tagged with a different release
	// than the operator.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Image string `json:"image,omitempty"`

	// Resources defines the compute resources for the sidecar container.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// LeaseTimeout is how long before a sidecar lease expires. Default: 20s.
	// Bounds: 3s to 10m, and at least 3x PeerCheckInterval.
	// A change rolls every site: an ordered update under OrderedUpdate, every
	// site at once under Recreate.
	// +kubebuilder:default="20s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('3s') && duration(self) <= duration('10m')",message="sidecar.leaseTimeout must be between 3s and 10m"
	// +optional
	LeaseTimeout *metav1.Duration `json:"leaseTimeout,omitempty"`

	// PeerCheckInterval is how often the sidecar checks its peer. Default: 5s.
	// Bounds: 1s to 1m.
	// A change rolls every site: an ordered update under OrderedUpdate, every
	// site at once under Recreate.
	// +kubebuilder:default="5s"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1s') && duration(self) <= duration('1m')",message="sidecar.peerCheckInterval must be between 1s and 1m"
	// +optional
	PeerCheckInterval *metav1.Duration `json:"peerCheckInterval,omitempty"`

	// OperatorEndpoint is the host:port of the Bloodraven operator's
	// auxiliary endpoint, which the sidecar calls for its startup
	// active-site check and the PITR retention cutoff. When empty, the
	// operator uses its configured default auxiliary Service address.
	// A change rolls every site: an ordered update under OrderedUpdate, every
	// site at once under Recreate.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9.-]+:[0-9]{1,5}$`
	// +optional
	OperatorEndpoint string `json:"operatorEndpoint,omitempty"`
}

// ServiceTemplate customizes the Services created by the operator.
type ServiceTemplate struct {
	// Type is the Kubernetes Service type. Default: ClusterIP
	// +kubebuilder:validation:Enum=ClusterIP;LoadBalancer;NodePort
	// +optional
	Type corev1.ServiceType `json:"type,omitempty"`

	// ExternalTrafficPolicy controls external traffic routing for Services
	// whose effective type is NodePort or LoadBalancer.
	// +optional
	// +kubebuilder:validation:Enum=Cluster;Local
	ExternalTrafficPolicy corev1.ServiceExternalTrafficPolicyType `json:"externalTrafficPolicy,omitempty"`

	// Annotations are additional annotations applied to every Service managed by this failover group.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
}

// SiteServiceTemplate customizes one client-facing site Service.
type SiteServiceTemplate struct {
	// Type overrides the group Service type.
	// +optional
	// +kubebuilder:validation:Enum=ClusterIP;LoadBalancer;NodePort
	Type corev1.ServiceType `json:"type,omitempty"`

	// ExternalTrafficPolicy overrides the group policy.
	// +optional
	// +kubebuilder:validation:Enum=Cluster;Local
	ExternalTrafficPolicy corev1.ServiceExternalTrafficPolicyType `json:"externalTrafficPolicy,omitempty"`

	// NodePort requests a specific port for this site's MySQL endpoint.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	NodePort int32 `json:"nodePort,omitempty"`

	// Annotations are merged over group Service annotations for this site.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
}

// CredentialsSpec configures per-role MySQL credential management.
// Each field references a Secret with 'username' and 'password' keys.
// The operator creates MySQL users with role-appropriate privileges
// and rotates passwords when the referenced Secrets change.
type CredentialsSpec struct {
	// OperatorSecretName names the Secret for operator and sidecar connections.
	// Required keys: username, password, MYSQL_ROOT_PASSWORD.
	// Optional keys: MYSQL_REPLICATION_USER and MYSQL_REPLICATION_PASSWORD,
	// set together (with neither, the operator username/password
	// replicate). A dedicated
	// replication account is created on first boot with replication and
	// clone grants.
	// Grants: ALL PRIVILEGES WITH GRANT OPTION.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +required
	OperatorSecretName string `json:"operatorSecretName"`

	// AppSecretName names the Secret for application read-write connections.
	// Required keys: username, password.
	// Grants on *.*: data and schema privileges (SELECT, INSERT, UPDATE,
	// DELETE, CREATE, DROP, ALTER, INDEX, REFERENCES, CREATE TEMPORARY
	// TABLES, LOCK TABLES, EXECUTE, CREATE/SHOW VIEW, CREATE/ALTER ROUTINE,
	// EVENT, TRIGGER, SHOW DATABASES). No GRANT OPTION, SUPER, CREATE USER,
	// or other administrative privileges.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +optional
	AppSecretName string `json:"appSecretName,omitempty"`

	// ReadOnlySecretName names the Secret for application read-only connections.
	// Required keys: username, password.
	// Grants: SELECT, SHOW VIEW, SHOW DATABASES, PROCESS.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +optional
	ReadOnlySecretName string `json:"readOnlySecretName,omitempty"`

	// MonitorSecretName names the Secret for Prometheus exporter connections.
	// Required keys: username, password.
	// Grants: PROCESS, REPLICATION CLIENT, SELECT on performance_schema.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +optional
	MonitorSecretName string `json:"monitorSecretName,omitempty"`

	// BackupSecretName names the Secret for backup connections. Restore
	// Jobs run as the operator account instead: they need DDL, SET GLOBAL
	// and CONNECTION_ADMIN, which this role does not have.
	// Required keys: username, password.
	// Grants: SELECT, LOCK TABLES, SHOW VIEW, EVENT, TRIGGER, RELOAD,
	// BACKUP_ADMIN, REPLICATION CLIENT.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?(\.[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?)*$`
	// +optional
	BackupSecretName string `json:"backupSecretName,omitempty"`
}

// MysqlFailoverGroupStatus defines the observed state of MysqlFailoverGroup.
type MysqlFailoverGroupStatus struct {
	// BinlogSeal holds the durable on-demand PITR seal receipt and rotation throttle.
	// +optional
	BinlogSeal *BinlogSealStatus `json:"binlogSeal,omitempty"`

	// ObservedGeneration is the .metadata.generation the topology manager
	// has applied: the generation its configuration was built from, or the
	// newest generation an unchanged configuration was resynchronised
	// against. The topology conditions (Ready, Degraded, Bootstrapping,
	// Updating, RecoveryPending) carry the same value. DivergentPromotion
	// keeps the generation at which its promotion was recorded: only an
	// administrator removes it. A condition another writer owns carries
	// the generation that writer evaluated, and
	// status.encryptionAtRest.observedGeneration is the encryption
	// reconcile's own.
	// +optional
	// +kubebuilder:validation:Minimum=0
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// ActiveSite is the name of the site currently acting as primary (writable).
	// Durable: the topology manager restores it after a restart, before it
	// has observed the sites. If status is lost while failover history remains,
	// the UID-scoped awaiting-primary-observation annotation holds automatic
	// promotion until a unique writable primary candidate is observed.
	// +optional
	ActiveSite string `json:"activeSite,omitempty"`

	// TopologyGeneration increments whenever the authoritative active site changes
	// and persists across operator restarts to fence deployment leases.
	// Durable: it is restored after a restart and never moves backwards.
	// +optional
	// +kubebuilder:validation:Minimum=0
	TopologyGeneration int64 `json:"topologyGeneration,omitempty"`

	// Sites is the observed state of each site, keyed by name.
	// +optional
	// +listType=map
	// +listMapKey=name
	Sites []SiteStatus `json:"sites,omitempty"`

	// Conditions represent the latest available observations.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// TopologyProblems attributes every cause behind the Degraded,
	// RecoveryPending and Bootstrapping conditions to the site it belongs
	// to, or to the whole group, including causes a higher-ranked reason
	// hides in a condition. The topology manager writes it in the same
	// status write as those conditions and binds it to them with a digest.
	// Absent until the first status write of an operator that writes it.
	// The conditions stay the human summary and keep their ranking.
	// +optional
	TopologyProblems *TopologyProblemsStatus `json:"topologyProblems,omitempty"`

	// BootstrapFailure is the clone (fresh-deploy bootstrap, reclone or
	// auto-clone) that failed last, while its failure stands: its target
	// has neither replicated nor been the writable primary since, and no
	// later clone has started. Absent otherwise.
	// Durable: a restarted operator restores the failure from it, so
	// Degraded and Bootstrapping keep reporting BootstrapFailed for the
	// same target.
	// +optional
	BootstrapFailure *BootstrapFailureStatus `json:"bootstrapFailure,omitempty"`

	// LastFailover is the record of the most recent failover: when it was
	// recorded, the site it promoted and that site's GTID set at promotion.
	// Durable: the topology manager restores the failover cooldown and the
	// promotion watermark from it, or from its annotation copies
	// (bloodraven.shipstream.io/last-failover, last-failover-target,
	// promotion-gtid-executed and failover-sequence) when those are newer,
	// after a restart.
	// +optional
	LastFailover *FailoverRecord `json:"lastFailover,omitempty"`

	// UpdatePhase is the current phase of an ordered update. Absent when
	// no ordered update is running.
	// +optional
	UpdatePhase UpdatePhase `json:"updatePhase,omitempty"`

	// Rollout is the group's place in the operator's paced rollout of a
	// pod change that an operator release causes (a new launcher, render or
	// default sidecar image). The operator admits one group at a time; a
	// group that is not admitted keeps its current pods.
	// Durable: the admission, the latched start and a stall are restored
	// after an operator restart, so a halted rollout stays halted.
	// +optional
	Rollout *RolloutStatus `json:"rollout,omitempty"`

	// Restore tracks an in-flight or completed initFromBackup operation.
	// Durable: until it records Succeeded the group is treated as still
	// restoring (no DNS, no application endpoints, no fresh-deploy clone).
	// +optional
	Restore *RestoreStatus `json:"restore,omitempty"`

	// RestoreInPlace tracks an in-flight or completed in-place restore
	// (spec.restoreInPlace). The consumed confirm token is stamped here
	// on success so subsequent reconciles can distinguish "restore
	// already done" from "new restore requested". Once a run is accepted
	// this status, not the spec, drives it: removing spec.restoreInPlace
	// while its Job runs keeps the fence until the Job finishes.
	// Durable: confirmTokenUsed is the only record that a confirm was
	// consumed, and the run record is what a restarted operator resumes.
	// +optional
	RestoreInPlace *RestoreInPlaceStatus `json:"restoreInPlace,omitempty"`

	// RestoreReclones is the queue of peer sites a full-instance in-place
	// restore still has to reclone from the restored primary. It lives
	// outside restoreInPlace because it outlives that restore: it drains
	// after the restore has succeeded, across later restores and spec
	// edits. Empty when nothing is queued.
	// Durable: pending sites are never promoted and do not replicate until
	// recloned; fencedGtidExecuted decides whether a failed restore's queue
	// is discarded or held.
	// +optional
	RestoreReclones *RestoreReclonesStatus `json:"restoreReclones,omitempty"`

	// RestoreOfflineFence is the offline_mode fence a full-instance
	// in-place restore holds on its target primary. It is cleared once the
	// restore has finished and the prior offline_mode is back.
	// Durable: it is written before offline_mode changes, and a restarted
	// operator re-applies the fence and restores the prior value from it.
	// +optional
	RestoreOfflineFence *RestoreOfflineFenceStatus `json:"restoreOfflineFence,omitempty"`

	// RestoreDamage keeps the primary fenced after a full-instance loader may
	// have changed its dataset. It survives retries, spec edits and failures.
	// Durable: keep this record with the offline fence and held peer queue
	// across backups and CR migrations so automation cannot resume prematurely.
	// +optional
	RestoreDamage *RestoreDamageStatus `json:"restoreDamage,omitempty"`

	// BackupSchedules is a per-schedule rollup of the most recent backup
	// activity for each entry in spec.backup.schedules.
	// +optional
	// +listType=map
	// +listMapKey=name
	BackupSchedules []BackupScheduleStatus `json:"backupSchedules,omitempty"`

	// LastBackupTime is the completion time of the most recent successful
	// MysqlBackup across all profiles, regardless of whether it was
	// scheduled or on-demand.
	// +optional
	LastBackupTime *metav1.Time `json:"lastBackupTime,omitempty"`

	// PITR summarizes the continuous binary-log archive (oldest/newest
	// archived events, count, bytes, per-site errors). The operator
	// populates it from its periodic polls of each sidecar's
	// /archiver/status endpoint while spec.backup.pitr.enabled is true.
	// Whether archiving is currently running is reported by the
	// PITRArchiveReady condition.
	// +optional
	PITR *PITRStatus `json:"pitr,omitempty"`

	// PlannedFailover tracks the most recent planned (admin-triggered)
	// failover attempt. Terminal status is retained until a newer
	// annotation replaces the block; the field is how kubectl describe
	// tells the story of a switchover after the fact.
	// Durable: its write-ahead fence and promotion records are what a
	// restarted operator resumes, rolls back or ends from.
	// +optional
	PlannedFailover *PlannedFailoverStatus `json:"plannedFailover,omitempty"`

	// PlannedFailoverHold is the automation hold left by a planned
	// failover that may have written to its target and ended
	// ManualRecoveryRequired. It outlives that run's plannedFailover block
	// (a refused request can replace the block) and stays until an
	// administrator acknowledges it with
	// bloodraven.shipstream.io/acknowledge-planned-failover-hold=<runID>.
	// The AutomaticFailoverHeld condition summarises it.
	// Durable: losing it would re-enable automatic failover beside a
	// possible split brain; the condition and the planned-failover-terminal
	// annotation are second copies that keep the hold until it is
	// acknowledged.
	// +optional
	PlannedFailoverHold *PlannedFailoverHold `json:"plannedFailoverHold,omitempty"`

	// Dragonfly is the observed state of the Dragonfly subsystem when
	// spec.dragonfly is configured.
	// +optional
	Dragonfly *DragonflyStatus `json:"dragonfly,omitempty"`

	// EncryptionAtRest is the observed state of the data-at-rest
	// encryption subsystem when spec.encryptionAtRest.enabled is true.
	// +optional
	EncryptionAtRest *EncryptionAtRestStatus `json:"encryptionAtRest,omitempty"`

	// PITRArchiveBindings are the encryption identities accepted for the
	// PITR archive destinations this group writes or reads. Written
	// by the group reconciler.
	// Durable: a binding pins the key snapshot every writer and reader of
	// its archive mounts. A lost encrypted entry is rebuilt from the
	// acceptance its key snapshot records (snapshots outlive the group); a
	// lost plaintext entry stays Pending until a writer or a check Job
	// proves the archive again.
	// +optional
	// +listType=map
	// +listMapKey=id
	// +kubebuilder:validation:MaxItems=16
	PITRArchiveBindings []PITRArchiveBinding `json:"pitrArchiveBindings,omitempty"`

	// Storage is the observed state of each site's data volume against
	// spec.sites[].storage.size: the size asked for, what the claim
	// requests, what the volume holds and whether growth is progressing.
	// Written by the group reconciler. Absent until the first
	// observation.
	// +optional
	Storage *StorageStatus `json:"storage,omitempty"`

	// FenceGate is the operator's durable record for the emergency
	// failover's fence gate and the primary re-assert: the last unique
	// writable primary pod, the longest fence timing a sidecar of the group
	// may still run, and the pods whose sidecar reported a fence failure.
	// Durable: losing lastPrimary leaves a self-fenced primary for a human
	// after an operator outage; losing sidecarTiming lets a restarted
	// operator wait a shorter lease than a running sidecar holds; losing a
	// fence failure lets a failover promote past a writable old primary.
	// +optional
	FenceGate *FenceGateStatus `json:"fenceGate,omitempty"`
}

// FenceGateStatus is status.fenceGate. Each field has one writer: the
// topology status merge writes lastPrimary and unresolvedFenceFailures, the
// group reconciler writes sidecarTiming.
type FenceGateStatus struct {
	// LastPrimary is the last pod the operator saw as the group's unique
	// writable primary. NoPrimary never clears it. Written by the topology
	// merge.
	// +optional
	LastPrimary *LastPrimaryPod `json:"lastPrimary,omitempty"`

	// SidecarTiming is the longest fence timing, and the narrowest peer
	// set, a sidecar of the group may still run. Written by the group
	// reconciler only: raised before it writes a sidecar template that
	// changes them and when a pod reports a longer timing, and lowered to
	// the spec once every pod runs the current template and reported fence
	// protocol 3 itself.
	// +optional
	SidecarTiming *SidecarFenceTimingRecord `json:"sidecarTiming,omitempty"`

	// UnresolvedFenceFailures are pods whose sidecar reported that it could
	// neither set super_read_only nor kill mysqld, with no later proof of
	// the same pod. Each blocks every emergency promotion past its site.
	// Written by the topology merge; cleared by a later proof of the pod, or
	// by an administrator who confirmed the pod's mysqld is gone. At most 32
	// are recorded; the operator keeps blocking on any it could not record.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	UnresolvedFenceFailures []PodFenceFailure `json:"unresolvedFenceFailures,omitempty"`
}

// LastPrimaryPod is the last pod the operator saw as the group's unique
// writable primary.
type LastPrimaryPod struct {
	// Site is the primary's site.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Site string `json:"site"`

	// Pod is the primary's pod (its MySQL @@hostname). Empty when the
	// hostname did not name one pod.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Pod string `json:"pod,omitempty"`

	// ObservedAt is when the operator last saw that pod writable as the
	// unique primary.
	// +required
	ObservedAt metav1.Time `json:"observedAt"`
}

// SidecarFenceTimingRecord is the fence timing ceiling: the longest lease
// and peer check interval, and the most peers, any sidecar of the group
// may still run with, and the sites every such sidecar pings.
type SidecarFenceTimingRecord struct {
	// LeaseTimeout is the longest operator lease a sidecar may run with.
	// +required
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s') && duration(self) <= duration('10m')",message="fenceGate.sidecarTiming.leaseTimeout must be between 0s and 10m"
	LeaseTimeout metav1.Duration `json:"leaseTimeout"`

	// PeerCheckInterval is the longest peer check interval a sidecar may
	// run with.
	// +required
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s') && duration(self) <= duration('1m')",message="fenceGate.sidecarTiming.peerCheckInterval must be between 0s and 1m"
	PeerCheckInterval metav1.Duration `json:"peerCheckInterval"`

	// Peers is the most peer sidecars a sidecar may ping.
	// +required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=15
	Peers int32 `json:"peers"`

	// WitnessSites are the sites every sidecar template that may still run
	// pings. Only their sidecars can vouch that an old primary's lease is
	// no longer extended by a peer's attestation.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	WitnessSites []string `json:"witnessSites,omitempty"`

	// LegacyPossible is true while a pod of the group may still run a
	// sidecar without the operator lease (v1.10.0 or older). While it is
	// true the lease rule and the unheard-pod bound never prove an old
	// primary fenced: an emergency failover past it is promoted on the
	// labelled legacy path, on its pods' own evidence (early) or at the
	// legacy deadline (unproven). Set when the record is initialised and
	// again on positive evidence of such a sidecar; cleared only when the
	// record is lowered to the spec.
	// +optional
	LegacyPossible bool `json:"legacyPossible,omitempty"`

	// SettledSpecHash is the spec hash every pod of the group ran (each
	// site's, combined in site order) when the record was last lowered to
	// the spec. Empty while a rollout that changes the timing runs, and
	// after LegacyPossible was set again.
	// +optional
	SettledSpecHash string `json:"settledSpecHash,omitempty"`

	// UpdatedAt is when the record last changed.
	// +required
	UpdatedAt metav1.Time `json:"updatedAt"`
}

// PodFenceFailure is a pod whose sidecar reported that it could neither
// set super_read_only nor kill mysqld.
type PodFenceFailure struct {
	// Site is the pod's site.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Site string `json:"site"`

	// Pod is the pod's name.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Pod string `json:"pod"`

	// ReportedAt is when the failure was last reported, rounded up to the
	// minute.
	// +required
	ReportedAt metav1.Time `json:"reportedAt"`
}

// SiteStatus describes the observed state of a single site.
type SiteStatus struct {
	// Name is the site identifier, mirrored from spec: the key of
	// status.sites.
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// State is the current state: Writable, ReadOnly, Unreachable, or
	// Unknown.
	// +optional
	State SiteState `json:"state,omitempty"`

	// LastSeenTime is the last time this site was successfully polled.
	// +optional
	LastSeenTime *metav1.Time `json:"lastSeenTime,omitempty"`

	// GtidExecuted is the site's executed GTID set, sampled at the poll
	// that last set lastSeenTime: Executed_Gtid_Set from SHOW REPLICA
	// STATUS on a follower, @@global.gtid_executed on a site without a
	// replication channel (the active site included). It is written with
	// the other topology fields, when the topology changes, not on every
	// poll, so it can be older than the site's current set. Every
	// transaction the site had committed before lastSeenTime is in it.
	// Empty when that poll's read of the site failed or had not answered
	// when status was written.
	// +optional
	GtidExecuted string `json:"gtidExecuted,omitempty"`

	// ServerUUID is the @@server_uuid the site last reported to the
	// operator's poll. A clone gives the site a new one; it is kept
	// while the site cannot be read. Empty until the operator has read
	// the site.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	ServerUUID string `json:"serverUUID,omitempty"`

	// Replication is the site's replication state: NotApplicable on the
	// writable primary; Healthy or Lagging once both replication threads
	// have run with a source set for consecutive polls (Lagging when
	// secondsBehindSource exceeds spec.replication.maxLagSeconds); Broken
	// when replica status was read and a thread is stopped or no source is
	// set; Unknown when replica status could not be read, the site has not
	// been probed, or the healthy streak is still building.
	// +optional
	Replication SiteReplicationState `json:"replication,omitempty"`

	// SecondsBehindSource is the replication lag in seconds (populated when replication status is enriched).
	// +optional
	SecondsBehindSource *int64 `json:"secondsBehindSource,omitempty"`

	// ReplicationError is the last error the site's replica status
	// reported (Last_IO_Error or Last_SQL_Error), at most 512 bytes. It is
	// written with the other topology fields, the same write that reports
	// it in the Degraded condition (ReplicationError), and is empty when
	// the site reported none or its replica status was not read.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	ReplicationError string `json:"replicationError,omitempty"`

	// LastProbeAnswer is what the site answered the operator's latest
	// successful probe: ReadOnly or Writable. A probe that fails leaves
	// it unchanged, so an Unreachable site shows what it last answered,
	// and a site that answers writable shows Writable before the
	// recoveryThreshold debounce publishes the state. It is kept while no
	// operator process has had an answer from the site. Empty until the
	// operator has had one.
	// +optional
	LastProbeAnswer SiteProbeAnswer `json:"lastProbeAnswer,omitempty"`

	// RecoveryState tracks old-primary recovery progress after failover.
	// Absent when no recovery is needed. RecoveryInProgress means the site is
	// being reconfigured, or is stabilizing, as a replica of the current primary.
	// RecoveryBlocked means the site holds transactions the primary lacks
	// (see DivergenceDetectedBy): it is not promoted by an ordered update or
	// a planned failover, and it must be recloned or the primary made to
	// contain the set. Replication may still be running. RecloneRequired
	// means the site lacks transactions it issued itself (LostGtid) and
	// holds nothing the primary lacks: it is not promoted. When the
	// primary holds those transactions, its replication is not started
	// and the operator reclones it. When only another site holds them
	// (the RecoveryPending condition names it), the site keeps
	// replicating and is not recloned automatically: the report ends when
	// that site is recloned or the primary contains the transactions.
	// +optional
	RecoveryState SiteRecoveryState `json:"recoveryState,omitempty"`

	// LostGtid is the GTID set of transactions this site issued under a
	// server_uuid it has had, that another site holds (the primary, or a
	// site that holds transactions the primary lacks, or a peer when no
	// site was writable) and the site no longer does (its volume came
	// back older, or a crash lost them).
	// Replication cannot bring them back: the site's receiver drops
	// events that carry its own server_id. Populated while the loss
	// stands, with RecoveryState RecloneRequired, or RecoveryBlocked when
	// the site also holds transactions the primary lacks.
	// +optional
	LostGtid string `json:"lostGtid,omitempty"`

	// LostTransactionCount is the number of transactions in LostGtid.
	// +optional
	LostTransactionCount *int64 `json:"lostTransactionCount,omitempty"`

	// LostComparedTo names the site that holds LostGtid: the site this
	// one was compared with when the loss was found. When it is the
	// active primary (status.activeSite) the site cannot replicate the
	// transactions and is recloned. When it is another site, the primary
	// does not hold them: this site keeps replicating, is not promoted,
	// and the report ends once every other site has been compared and
	// none holds them (the named site was recloned, or the transactions
	// were replayed onto the primary and replicated back). Empty when
	// LostGtid is, and for a report restored from a status that did not
	// carry the field.
	// +optional
	LostComparedTo string `json:"lostComparedTo,omitempty"`

	// DivergentGtid is the GTID set of transactions on this site that
	// the primary named by DivergenceComparedTo lacks. Populated when
	// RecoveryState is RecoveryBlocked.
	// +optional
	DivergentGtid string `json:"divergentGtid,omitempty"`

	// DivergentTransactionCount is the number of divergent transactions.
	// +optional
	DivergentTransactionCount *int64 `json:"divergentTransactionCount,omitempty"`

	// DivergenceDetectedBy names the check that recorded DivergentGtid:
	// OldPrimaryRecovery (a returning former primary was compared with
	// the new primary) or ReplicaAudit (a replica, possibly replicating
	// normally, was found to hold transactions the primary lacks).
	// Populated when RecoveryState is RecoveryBlocked.
	// +optional
	DivergenceDetectedBy DivergenceDetector `json:"divergenceDetectedBy,omitempty"`

	// DivergenceComparedTo is the site whose GTID set DivergentGtid was
	// computed against: the primary at the time of the comparison.
	// Populated when RecoveryState is RecoveryBlocked.
	// +optional
	DivergenceComparedTo string `json:"divergenceComparedTo,omitempty"`

	// SourceHost is the replication source reported by MySQL. Empty on the
	// active site.
	// +optional
	SourceHost string `json:"sourceHost,omitempty"`

	// SourceConvergenceState reports whether this follower directly follows
	// the confirmed active primary. Empty on the active site, which has no
	// source: it is cleared when a site becomes the active site.
	// +optional
	SourceConvergenceState SourceConvergenceState `json:"sourceConvergenceState,omitempty"`

	// SourceConvergenceReason is a stable machine-readable explanation of
	// SourceConvergenceState.
	// +optional
	SourceConvergenceReason SourceConvergenceReason `json:"sourceConvergenceReason,omitempty"`
}

// TopologyProblemsVersion is the layout of status.topologyProblems this
// operator writes: what its digest covers. A consumer that finds another
// version treats the attribution as unknown.
const TopologyProblemsVersion int32 = 1

// MaxTopologyProblems bounds status.topologyProblems.items.
const MaxTopologyProblems = 200

// TopologyProblemsStatus is status.topologyProblems.
type TopologyProblemsStatus struct {
	// Version is the layout of this block and of what Digest covers.
	// +required
	// +kubebuilder:validation:Minimum=1
	Version int32 `json:"version"`

	// ObservedGeneration is the .metadata.generation the topology manager
	// had applied when it wrote the block: the observedGeneration of the
	// conditions it attributes.
	// +optional
	// +kubebuilder:validation:Minimum=0
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Digest is a SHA-256 over this block's items and the status fields
	// they describe: activeSite, topologyGeneration, status.sites,
	// status.bootstrapFailure and the Ready, Degraded, RecoveryPending and
	// Bootstrapping conditions (type, status, reason, message and
	// observedGeneration). A write that changes any of those without
	// writing this block (an operator from before it, the bootstrap-only
	// condition write) leaves a digest that no longer matches, and the
	// attribution is then unknown.
	// +required
	// +kubebuilder:validation:MaxLength=71
	Digest string `json:"digest"`

	// Truncated says that more causes stood than items holds: the
	// attribution is incomplete.
	// +optional
	Truncated bool `json:"truncated,omitempty"`

	// Items lists every cause, sorted by condition, site and reason. An
	// empty list with a matching digest says that nothing stands.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=200
	Items []TopologyProblem `json:"items,omitempty"`
}

// TopologyProblem is one cause behind a topology condition.
type TopologyProblem struct {
	// Condition is the condition the cause belongs to: Degraded,
	// RecoveryPending or Bootstrapping.
	// +required
	// +kubebuilder:validation:Enum=Degraded;RecoveryPending;Bootstrapping
	Condition string `json:"condition"`

	// Reason is the reason the condition carries when this cause is the
	// highest-ranked one.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Reason string `json:"reason"`

	// Site is the site the cause belongs to. Empty for a cause of the
	// whole group (a topology alert, a refusal, a fence that protects the
	// primary, a clone that failed before it chose a target).
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Site string `json:"site,omitempty"`
}

// BootstrapFailureStatus is status.bootstrapFailure.
type BootstrapFailureStatus struct {
	// Site is the clone's target. Empty when the clone failed before it
	// chose one.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Site string `json:"site,omitempty"`

	// Source is what started the clone: fresh-deploy, reclone or
	// auto-clone.
	// +optional
	// +kubebuilder:validation:MaxLength=32
	Source string `json:"source,omitempty"`

	// Message is the clone's error, at most 1024 bytes.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	Message string `json:"message,omitempty"`

	// FailedAt is when the clone failed.
	// +optional
	FailedAt *metav1.Time `json:"failedAt,omitempty"`

	// ServerUUID is the target's server_uuid as the failed attempt last
	// knew it: the one a clone the attempt installed gave the target, when
	// the attempt failed after the clone. A failed clone keeps the
	// target's; a site that later reports another one was cloned or
	// rebuilt since, and the failure no longer stands. Empty when the
	// attempt could not know it; such a failure ends only when the target
	// replicates, becomes the primary, or a new clone starts.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	ServerUUID string `json:"serverUUID,omitempty"`
}

// SiteProbeAnswer is what a site answered a probe.
// +kubebuilder:validation:Enum=ReadOnly;Writable
type SiteProbeAnswer string

const (
	// SiteProbeAnswerReadOnly: the site answered read_only=1.
	SiteProbeAnswerReadOnly SiteProbeAnswer = "ReadOnly"
	// SiteProbeAnswerWritable: the site answered read_only=0.
	SiteProbeAnswerWritable SiteProbeAnswer = "Writable"
)

// SiteState is the observed state of a site's MySQL server.
// +kubebuilder:validation:Enum=Writable;ReadOnly;Unreachable;Unknown
type SiteState string

const (
	// SiteStateWritable means the server answered with read_only=OFF.
	SiteStateWritable SiteState = "Writable"
	// SiteStateReadOnly means the server answered with read_only=ON.
	SiteStateReadOnly SiteState = "ReadOnly"
	// SiteStateUnreachable means the operator could not query the server.
	SiteStateUnreachable SiteState = "Unreachable"
	// SiteStateUnknown means the site has not been classified since the
	// operator started.
	SiteStateUnknown SiteState = "Unknown"
)

// SiteReplicationState is status.sites[].replication.
// +kubebuilder:validation:Enum=Healthy;Lagging;Broken;Unknown;NotApplicable
type SiteReplicationState string

const (
	// SiteReplicationHealthy: both replication threads run with a source
	// set, over consecutive polls, within spec.replication.maxLagSeconds.
	SiteReplicationHealthy SiteReplicationState = "Healthy"
	// SiteReplicationLagging: as Healthy, but secondsBehindSource exceeds
	// spec.replication.maxLagSeconds (the Degraded ReplicationLagging
	// threshold). A Lagging site reads Healthy again once its lag is a
	// fifth of the threshold (at least a second) below it, so lag that
	// hovers around the threshold does not flip the state every poll.
	SiteReplicationLagging SiteReplicationState = "Lagging"
	// SiteReplicationBroken: replica status was read, and the IO or SQL
	// thread is stopped or no source is set.
	SiteReplicationBroken SiteReplicationState = "Broken"
	// SiteReplicationUnknown: replica status could not be read, the site
	// has not been probed, or the healthy streak is still building.
	SiteReplicationUnknown SiteReplicationState = "Unknown"
	// SiteReplicationNotApplicable: the site is the writable primary.
	SiteReplicationNotApplicable SiteReplicationState = "NotApplicable"
)

// Running reports whether replication runs: Healthy or Lagging. It is the
// predicate every reader that needs a replicating follower uses; a reader
// that also bounds lag applies its own threshold to secondsBehindSource.
func (s SiteReplicationState) Running() bool {
	return s == SiteReplicationHealthy || s == SiteReplicationLagging
}

// FailoverRecord is the durable record of the most recent failover. It
// embeds the {time, target} reference a planned run's claimBaseline
// records, and adds the promotion watermark.
type FailoverRecord struct {
	FailoverRecordRef `json:",inline"`

	// PromotionGtidExecuted is the GTID executed set recorded on the
	// target at the moment of its promotion, before it began accepting
	// writes. Used for data-loss accounting.
	// +optional
	PromotionGtidExecuted string `json:"promotionGtidExecuted,omitempty"`
}

// UpdatePhase is the phase of an in-flight ordered update. While the
// update runs it is also the reason of the Updating condition.
// +kubebuilder:validation:Enum=UpdateReplica;WaitReplica;Failover;UpdateOldPrimary;WaitOldPrimary
type UpdatePhase string

const (
	// UpdatePhaseUpdateReplica means a follower's Deployment is being
	// updated.
	UpdatePhaseUpdateReplica UpdatePhase = ReasonUpdateReplica
	// UpdatePhaseWaitReplica means the update waits for an updated
	// follower to be ready and caught up.
	UpdatePhaseWaitReplica UpdatePhase = ReasonWaitReplica
	// UpdatePhaseFailover means the active site is being handed off to an
	// updated standby.
	UpdatePhaseFailover UpdatePhase = ReasonFailover
	// UpdatePhaseUpdateOldPrimary means the former active site's
	// Deployment is being updated.
	UpdatePhaseUpdateOldPrimary UpdatePhase = ReasonUpdateOldPrimary
	// UpdatePhaseWaitOldPrimary means the update waits for the former
	// active site to replicate from the new primary.
	UpdatePhaseWaitOldPrimary UpdatePhase = ReasonWaitOldPrimary
)

// SourceConvergenceState describes direct-primary source convergence.
// +kubebuilder:validation:Enum=Converged;Pending;Blocked
type SourceConvergenceState string

const (
	SourceConvergenceConverged SourceConvergenceState = "Converged"
	SourceConvergencePending   SourceConvergenceState = "Pending"
	SourceConvergenceBlocked   SourceConvergenceState = "Blocked"
)

// SourceConvergenceReason explains a SourceConvergenceState.
// +kubebuilder:validation:Enum=DirectSource;SourceMismatch;ProbeFailed;ActiveProbeFailed;MutationFailed;GTIDDiverged;RestorePeerHold;OwnTransactionsLost
type SourceConvergenceReason string

const (
	// SourceReasonDirectSource: the follower replicates directly from the
	// confirmed active primary.
	SourceReasonDirectSource SourceConvergenceReason = "DirectSource"
	// SourceReasonSourceMismatch: the follower replicates from another
	// source, or its threads are not running.
	SourceReasonSourceMismatch SourceConvergenceReason = "SourceMismatch"
	// SourceReasonProbeFailed: the follower's replication status or GTID
	// set could not be read.
	SourceReasonProbeFailed SourceConvergenceReason = "ProbeFailed"
	// SourceReasonActiveProbeFailed: the active primary's GTID set could
	// not be read or parsed, so the follower was not compared with it.
	SourceReasonActiveProbeFailed SourceConvergenceReason = "ActiveProbeFailed"
	// SourceReasonMutationFailed: a source correction failed.
	SourceReasonMutationFailed SourceConvergenceReason = "MutationFailed"
	// SourceReasonGTIDDiverged: the follower holds transactions the
	// primary lacks, so it is not repointed.
	SourceReasonGTIDDiverged SourceConvergenceReason = "GTIDDiverged"
	// SourceReasonRestorePeerHold: the site awaits its post-restore
	// reclone (status.restoreReclones.pending) and its replication is held
	// stopped, so convergence does not touch it.
	SourceReasonRestorePeerHold SourceConvergenceReason = "RestorePeerHold"
	// SourceReasonOwnTransactionsLost: the site lacks transactions it
	// issued itself (status.sites[].lostGtid), so its replication is not
	// started or repointed; it is recloned.
	SourceReasonOwnTransactionsLost SourceConvergenceReason = "OwnTransactionsLost"
)

// SiteRecoveryState is status.sites[].recoveryState. Absent means no
// recovery is needed.
// +kubebuilder:validation:Enum=RecoveryInProgress;RecoveryBlocked;RecloneRequired
type SiteRecoveryState string

const (
	// RecoveryStateInProgress means the site is being reconfigured, or is
	// stabilizing, as a replica of the current primary.
	RecoveryStateInProgress SiteRecoveryState = "RecoveryInProgress"
	// RecoveryStateBlocked means the site holds transactions the primary
	// lacks.
	RecoveryStateBlocked SiteRecoveryState = "RecoveryBlocked"
	// RecoveryStateRecloneRequired means the site lacks transactions it
	// issued itself and holds nothing the primary lacks. Replication
	// cannot repair it, so it is recloned.
	RecoveryStateRecloneRequired SiteRecoveryState = "RecloneRequired"
)

// DivergenceDetector names the check that recorded a divergence report.
// +kubebuilder:validation:Enum=OldPrimaryRecovery;ReplicaAudit
type DivergenceDetector string

const (
	// DivergenceDetectorOldPrimaryRecovery: a returning former primary was
	// compared with the new primary.
	DivergenceDetectorOldPrimaryRecovery DivergenceDetector = "OldPrimaryRecovery"
	// DivergenceDetectorReplicaAudit: a replica, possibly replicating
	// normally, was found to hold transactions the primary lacks.
	DivergenceDetectorReplicaAudit DivergenceDetector = "ReplicaAudit"
)

func init() {
	SchemeBuilder.Register(&MysqlFailoverGroup{}, &MysqlFailoverGroupList{})
}

// RolloutPhase is where a group stands in the paced rollout of a
// release-driven pod change.
// +kubebuilder:validation:Enum=Pending;Admitted;Rolling;Stalled;Complete
type RolloutPhase string

const (
	// RolloutPhasePending means the group has a release-driven pod change
	// to roll and is not admitted: it keeps its current pods.
	RolloutPhasePending RolloutPhase = "Pending"
	// RolloutPhaseAdmitted means the group holds the rollout slot and has
	// not changed a workload yet.
	RolloutPhaseAdmitted RolloutPhase = "Admitted"
	// RolloutPhaseRolling means the group holds the slot and has started
	// to change its workloads.
	RolloutPhaseRolling RolloutPhase = "Rolling"
	// RolloutPhaseStalled means the group started its roll and has not
	// finished it in time. It keeps the slot, so no other group is admitted.
	RolloutPhaseStalled RolloutPhase = "Stalled"
	// RolloutPhaseComplete means every workload of the group runs the
	// release's pod template and the group is stable again.
	RolloutPhaseComplete RolloutPhase = "Complete"
)

// RolloutReason is a value of status.rollout.reason that the paced rollout
// sets by itself. The reason label of the rollout metrics carries the same
// values.
type RolloutReason string

const (
	// RolloutReasonWaitingForSlot: another group holds the rollout slot,
	// or the soak after the last completed roll has not elapsed.
	RolloutReasonWaitingForSlot RolloutReason = "WaitingForSlot"
	// RolloutReasonHalted: the group that holds the slot is stalled.
	RolloutReasonHalted RolloutReason = "RolloutHalted"
	// RolloutReasonGroupNotStable: the group is passed over until it is
	// stable (a restore, not Ready, a planned failover, a failover hold).
	RolloutReasonGroupNotStable RolloutReason = "GroupNotStable"
	// RolloutReasonNotStarted: an admission was withdrawn before the
	// group changed a workload; the group is at the back of the queue.
	RolloutReasonNotStarted RolloutReason = "NotStarted"
	// RolloutReasonAdmitted: the group was given the slot from the queue.
	RolloutReasonAdmitted RolloutReason = "Admitted"
	// RolloutReasonAdmittedByAnnotation: the rollout-admit annotation
	// admitted the group outside the queue.
	RolloutReasonAdmittedByAnnotation RolloutReason = "AdmittedByAnnotation"
	// RolloutReasonStarted: the start latch is set; the group is rolling.
	RolloutReasonStarted RolloutReason = "Started"
	// RolloutReasonStallTimeout: a started roll did not finish in time.
	RolloutReasonStallTimeout RolloutReason = "StallTimeout"
)

// RolloutStatus is a group's record in the operator's paced rollout.
type RolloutStatus struct {
	// Renderer identifies the operator release the record is for: a
	// digest of the operator image, its default sidecar image and its
	// render versions. Workloads carry the renderer that last wrote their
	// pod template in the bloodraven.shipstream.io/rendered-by annotation.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	Renderer string `json:"renderer,omitempty"`

	// Phase summarises the record.
	// +optional
	Phase RolloutPhase `json:"phase,omitempty"`

	// Reason says why the group is in its phase, as a CamelCase word: a
	// RolloutReason (WaitingForSlot, RolloutHalted, GroupNotStable,
	// NotStarted, Admitted, AdmittedByAnnotation, Started, StallTimeout),
	// or OrderedUpdateStalled when the group's ordered update reported the
	// stall.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	Reason string `json:"reason,omitempty"`

	// Message is the human-readable detail of Reason.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	Message string `json:"message,omitempty"`

	// AdmittedTime is when the group was given the rollout slot. Set while
	// the group holds the slot and after it completed.
	// +optional
	AdmittedTime *metav1.Time `json:"admittedTime,omitempty"`

	// StartedTime is the latch: it is written before the first workload of
	// the group is changed and stays set until the roll completes, through
	// any stall. An admission that has started is never withdrawn.
	// +optional
	StartedTime *metav1.Time `json:"startedTime,omitempty"`

	// StalledTime is when a started roll was found stalled. It stays set
	// until the roll completes.
	// +optional
	StalledTime *metav1.Time `json:"stalledTime,omitempty"`

	// CompletedTime is when the roll completed.
	// +optional
	CompletedTime *metav1.Time `json:"completedTime,omitempty"`

	// DeferredTime is when an admission that had not started was last
	// withdrawn, because the group could not start in time. A deferred
	// group goes to the back of the queue.
	// +optional
	DeferredTime *metav1.Time `json:"deferredTime,omitempty"`
}

// InFlight reports whether the record holds an admission that has not
// completed, for any renderer.
func (r *RolloutStatus) InFlight() bool {
	return r != nil && r.AdmittedTime != nil && r.CompletedTime == nil
}

// Started reports whether the record's roll has started and not completed.
func (r *RolloutStatus) Started() bool {
	return r.InFlight() && r.StartedTime != nil
}
