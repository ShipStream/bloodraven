package v1beta1

// Condition types and reasons, per kind, and the deployment API's
// unstableReason values. The controllers write only the values declared
// here; internal/apiregistry derives every value they can write and fails
// on an undeclared one.

// Condition types. Ready is shared by the kinds that have it; the
// MysqlStandbyCluster types are the StandbyCondition constants.
const (
	// ConditionReady is the Ready condition type. Every kind has it. On a
	// MysqlDatabase, together with status.observedGeneration, it is the
	// contract a caller polls instead of opening a MySQL connection, so
	// treat both as API surface rather than as diagnostics.
	//
	// MysqlFailoverGroup: True/Healthy when a site is writable and
	// replication is healthy; False/NoWritablePrimary,
	// False/PlannedWritePause while the operator itself has paused writes
	// (the handoff of an ordered update, a planned failover),
	// False/ReplicationUnhealthy, or False/InitFromBackupInProgress or
	// False/InitFromBackupFailed while the spec.initFromBackup restore has
	// not succeeded; Unknown/Initializing until the sites are classified
	// after an operator start.
	//
	// MysqlBackup: False from the first reconcile: Pending until a
	// specific reason is known, the pending reason while the backup waits
	// (WaitingForHealthySource, BackupJobConflict,
	// PITRArchiveRolloutPending, DumpKeySnapshotConflict,
	// PassphraseSecretMissing), Running while the Job runs; then
	// True/Succeeded, or False with the failure reason. A wait longer than
	// 30 minutes fails the backup with NoHealthySource (it waited for a
	// source) or PendingTimedOut (any other wait, named in the message).
	//
	// MysqlBackupVerification: mirrors Verified once it is set, and is
	// False/InProgress before.
	//
	// MysqlStandbyCluster: True/SourceDiscovered when BucketReadable and
	// SourceConfigKnown are both True and PITRArchiveBindingReady is True
	// or absent; otherwise the status, reason and message of the first of
	// the three that is not (False, or Unknown for a binding still to be
	// taken).
	ConditionReady = "Ready"
)

// MysqlFailoverGroup condition types.
const (
	// ConditionAutomaticFailoverHeld summarises status.plannedFailoverHold. It is
	// True while a planned failover that may have written to its target and
	// ended ManualRecoveryRequired holds automatic cross-site actions (emergency
	// failover, re-assert, split-brain resolution, ordered updates, rotations,
	// follower mutations, bootstrap and DNS reconciliation) for the group, and
	// False once an administrator has acknowledged the hold with the
	// bloodraven.shipstream.io/acknowledge-planned-failover-hold=<runID>
	// annotation. It is absent on a group that was never held.
	//
	// Its observedGeneration is the generation of the object the hold was
	// read from and written to (the planned failover's terminal write, or
	// the acknowledgement), not status.observedGeneration: the hold comes
	// from durable run evidence, not from the configuration the topology
	// manager applied.
	ConditionAutomaticFailoverHeld = "AutomaticFailoverHeld"
	// ConditionBootstrapping is True only while a clone into a site runs,
	// with the clone's phase as its reason (Cloning, WaitingForRestart,
	// SetupReplication). Otherwise it is False/NotBootstrapping, or
	// False/BootstrapFailed after the last clone failed; the failure also
	// sets Degraded=True/BootstrapFailed until the site replicates or a
	// new clone starts.
	ConditionBootstrapping = "Bootstrapping"
	// ConditionDegraded is False/Healthy, False/PlannedWritePause (no site
	// is writable because the operator paused writes itself),
	// Unknown/Initializing, or True
	// with the most important problem: a cross-site alert (SplitBrain,
	// NoPrimary, TotalLoss, CrossSiteAlert), BootstrapFailed, a site that
	// is not healthy (SiteUnhealthy), DivergentTransactions, something the
	// operator refuses to act on (WorkloadSelectorMismatch: a site
	// workload whose immutable selector differs from the rendered one;
	// MetadataVersionUnsupported: an internal annotation payload with an
	// unknown schemaVersion), a per-site replication problem
	// (ReplicationBroken, ReplicationError, ReplicationLagging,
	// ReplicationSourceMismatch), RestoreReclonePending or
	// OwnTransactionsLost (a site lacks transactions it issued itself and
	// awaits its reclone).
	ConditionDegraded = "Degraded"
	// ConditionDivergentPromotion records that a site holding transactions its
	// former primary lacked was promoted. Set by the operator, removed only by
	// an administrator.
	ConditionDivergentPromotion = "DivergentPromotion"
	// ConditionEncryptionAtRestReady summarises the encryption-at-rest
	// subsystem.
	ConditionEncryptionAtRestReady = "EncryptionAtRestReady"
	// ConditionPITRArchiveBindingReady reports the group's PITR archive
	// bindings. A MysqlStandbyCluster has it too, for the binding of the
	// source archive it reads at its current destination: True/Bound,
	// False/KeyChangeRefused, EncryptionChangeRefused, KeySourceRemoved,
	// KeyMaterialLost, KeySnapshotCreateFailed or BindingLimitReached, or
	// Unknown/Authenticating until a scan verifies the archive there.
	ConditionPITRArchiveBindingReady = "PITRArchiveBindingReady"
	// ConditionPITRArchiveReady reports whether every site's PITR archiver is
	// running. It is separate from Degraded, which replication reasons
	// overwrite last-writer-wins, so an archive failure can neither hide nor
	// be hidden by a replication problem.
	ConditionPITRArchiveReady = "PITRArchiveReady"
	// ConditionPITRMysqlConfAccepted reports whether spec.mysqlConf sets an
	// option that breaks PITR replay certification while
	// spec.backup.pitr.enabled is true. Such an option is refused: it is left
	// out of the rendered my.cnf, so the server keeps MySQL's safe default
	// (ROW, FULL, no filter). Present only while PITR is enabled.
	ConditionPITRMysqlConfAccepted = "PITRMysqlConfAccepted"
	ConditionRecoveryPending       = "RecoveryPending"
	// ConditionS3CredentialsReady reports whether every S3 credentialsSecretName the
	// group references holds the keys backup, restore and cleanup Jobs require.
	// Those Jobs fail rather than fall back to ambient (IRSA, Workload Identity,
	// instance-profile) credentials, so a Secret that relied on the fallback
	// would otherwise surface only when the next scheduled Job fails. The
	// spec.initFromBackup.source.s3 Secret counts only until the bootstrap
	// restore succeeds: nothing reads it after that.
	ConditionS3CredentialsReady = "S3CredentialsReady"
	// ConditionGCSCredentialsReady reports whether every GCS
	// credentialsSecretName the group references holds, in
	// credentials.json, a service account key the Jobs and the archiver
	// accept (not a user's credentials or an external account
	// configuration). A Job or archiver with such a Secret never falls back
	// to Workload Identity, so a missing or wrong key would otherwise
	// surface only when the next Job fails. Re-evaluated when such a Secret
	// changes. Present only while a GCS profile names a credentials Secret.
	ConditionGCSCredentialsReady = "GCSCredentialsReady"
	// ConditionAzureBlobCredentialsReady is ConditionGCSCredentialsReady
	// for Azure Blob: every credentialsSecretName holds exactly one of a
	// non-empty AZURE_STORAGE_KEY and AZURE_STORAGE_SAS_TOKEN.
	ConditionAzureBlobCredentialsReady = "AzureBlobCredentialsReady"
	// ConditionUpdating is True while an ordered update runs, with the
	// update phase as its reason, and True/OrderedUpdateStalled while it is
	// stopped on a site whose pod is not Ready; otherwise
	// False/NotUpdating.
	ConditionUpdating = "Updating"
)

// MysqlBackup condition types.
const (
	// ConditionArtifactCleanup reports why a deleted MysqlBackup's artifact has
	// not been removed yet. It is only written while the CR is Terminating.
	ConditionArtifactCleanup  = "ArtifactCleanup"
	ConditionJobCreated       = "JobCreated"
	ConditionMetadataComplete = "MetadataComplete"
	// ConditionKeptPastRetention is present on a finished MysqlBackup whose
	// spec.retentionPolicy is Keep, and is written by each retention pass
	// of its profile: True/RetentionPolicyKeep when the profile's retention
	// would delete the backup without the Keep (setting retentionPolicy
	// back to Profile deletes it), False/WithinRetention when retention
	// would keep it anyway. It is information about the last pass, not a
	// promise: time passing alone moves a backup out of keepWithinDays. It
	// is removed when retentionPolicy is Profile.
	ConditionKeptPastRetention = "KeptPastRetention"
)

// MysqlBackupVerification condition types.
const (
	ConditionResourcesCleanedUp = "ResourcesCleanedUp"
	ConditionVerified           = "Verified"
)

// MysqlStandbyCluster condition types.
const (
	// StandbyConditionBucketReadable is True when the source
	// bucket+prefix was successfully listed within the last discovery
	// interval. Message carries the underlying error on False.
	//
	// Reasons:
	//   - ListSucceeded (True): the bucket prefix was listed.
	//   - ListFailed (False): the List call returned a genuine error.
	//   - ScanIncomplete (False): the List call did not complete before the
	//     scan deadline (a context deadline/cancel during List, distinct from a
	//     genuine ListFailed). The previous status.discovered is preserved.
	//   - AuthFailed (False): archive-store construction failed.
	//   - ConfigError (False): missing/invalid spec fields.
	StandbyConditionBucketReadable = "BucketReadable"

	// StandbyConditionSourceConfigKnown is True when the controller has
	// resolved at least one full dump AND at least one binlog manifest
	// under the configured prefix, and verified the source PITR archive's
	// identity (descriptor and every manifest). The Ready condition, and
	// its `kubectl get` column, summarise it with BucketReadable.
	//
	// Reasons:
	//   - DumpFound (True): a dump and at least one binlog manifest exist,
	//     and the source archive's descriptor and manifests verified.
	//   - NoDumpFound (False): no dump @.json under the prefix.
	//   - NoBinlogManifests (False): a dump WAS found, but no PITR binlog
	//     manifests exist under <prefix>/binlogs/ yet. This is NOT a
	//     misconfiguration — it is the expected state for a dump-only
	//     source (no continuous binlog archival), or a brand-new source
	//     whose first binlog manifest has not yet been uploaded. Recovery
	//     is limited to the dump (no point-in-time window).
	//   - MetadataUnreadable (False): the dump @.json could not be parsed
	//     (genuinely malformed metadata, not a deadline).
	//   - ScanIncomplete (False): the scan was cut short by a context
	//     deadline/cancel before it finished reading every dump @.json (or the
	//     manifest loop). The selection would be partial, so it is NOT
	//     published; the previous status.discovered is preserved (last-known-
	//     good) and no BucketScanned event is emitted. Distinct from
	//     MetadataUnreadable (which is genuine corruption) and ListFailed.
	//   - ConfigError (False): propagated from a storage-backend error.
	//   - Archive* (False): the source PITR archive was refused:
	//     status.discovered.latestDump is still published, binlogArchive
	//     (identity and window) is not. The reason
	//     is the refusal token without its "PITR" prefix:
	//     ArchiveListFailed, ArchiveDescriptorMissing, ArchiveLegacy,
	//     ArchiveVersionUnsupported, ArchiveObjectInvalid,
	//     ArchiveEncryptionMismatch, ArchiveKeyMismatch,
	//     ArchiveIdentityMismatch (a manifest names another archive),
	//     ArchiveHistoryReset (a site's manifest records a reset epoch),
	//     ArchiveUnsafeHistory (every site carries a history-integrity
	//     marker), or ArchiveUnreadable (no other token). A marked site among
	//     unmarked ones is left out of the window instead.
	StandbyConditionSourceConfigKnown = "SourceConfigKnown"
)

// MysqlFailoverGroup AutomaticFailoverHeld reasons.
const (
	// ReasonPlannedFailoverManualRecoveryRequired is the reason of a True
	// AutomaticFailoverHeld condition. It is the same token as the
	// PlannedFailoverManualRecoveryRequired Event (EventPlannedFailoverManualRecoveryRequired).
	// The run's result outcome is the shorter ManualRecoveryRequired
	// (PlannedFailoverOutcomeManualRecoveryRequired).
	ReasonPlannedFailoverManualRecoveryRequired = "PlannedFailoverManualRecoveryRequired"

	// ReasonPlannedFailoverHoldAcknowledged is the reason of a False
	// AutomaticFailoverHeld condition after the hold was acknowledged. It is
	// the same token as the PlannedFailoverHoldAcknowledged Event.
	ReasonPlannedFailoverHoldAcknowledged = "PlannedFailoverHoldAcknowledged"
)

// MysqlFailoverGroup condition reasons.
const (
	ReasonAccepted                 = "Accepted"
	ReasonAdoptionRefused          = "AdoptionRefused"
	ReasonAllSitesSealed           = "AllSitesSealed"
	ReasonArchiveStoreInitFailed   = "ArchiveStoreInitFailed"
	ReasonArchiverDisabled         = "ArchiverDisabled"
	ReasonArchiverError            = "ArchiverError"
	ReasonArchiving                = "Archiving"
	ReasonAwaitingFirstPoll        = "AwaitingFirstPoll"
	ReasonAwaitingRollout          = "AwaitingRollout"
	ReasonBindingLimitReached      = "BindingLimitReached"
	ReasonBootstrapFailed          = "BootstrapFailed"
	ReasonCloning                  = "Cloning"
	ReasonCredentialsComplete      = "CredentialsComplete"
	ReasonCredentialsIncomplete    = "CredentialsIncomplete"
	ReasonCrossSiteAlert           = "CrossSiteAlert"
	ReasonDivergentSitePromoted    = "DivergentSitePromoted"
	ReasonDivergentTransactions    = "DivergentTransactions"
	ReasonEncryptionChangeRefused  = "EncryptionChangeRefused"
	ReasonFailover                 = "Failover"
	ReasonHealthy                  = "Healthy"
	ReasonInitFromBackupFailed     = "InitFromBackupFailed"
	ReasonInitFromBackupInProgress = "InitFromBackupInProgress"
	ReasonInitializing             = "Initializing"
	ReasonKeyChangeRefused         = "KeyChangeRefused"
	ReasonKeyringFailed            = "KeyringFailed"
	ReasonKeyringNotSealed         = "KeyringNotSealed"
	ReasonNoPrimary                = "NoPrimary"
	ReasonNoRecoveryPending        = "NoRecoveryPending"
	ReasonNoWritablePrimary        = "NoWritablePrimary"
	ReasonNotBootstrapping         = "NotBootstrapping"
	ReasonNotUpdating              = "NotUpdating"
	// ReasonOrderedUpdateStalled is the Updating condition reason, and the
	// Warning Event reason, for an ordered update stopped on a site whose pod
	// is not Ready.
	ReasonOrderedUpdateStalled = "OrderedUpdateStalled"
	// ReasonPlannedWritePause is the Ready and Degraded reason (both False)
	// while no site is writable because the operator paused writes itself:
	// the maintenance handoff of an ordered update has fenced the active
	// site and not promoted the standby yet, or a planned failover has
	// fenced its source and not promoted its target yet. The pause is
	// bounded and ends without anyone acting; the message names the
	// operation. The same topology from any other cause is NoPrimary. It is
	// also the Pending reason of a MysqlDatabase with something to apply
	// while its group is in such a pause (an ordered update's handoff; a
	// planned failover reports PlannedFailoverInProgress); a Ready tenant
	// keeps Ready through the pause.
	ReasonPlannedWritePause = "PlannedWritePause"
	// ReasonOwnTransactionsLost is the RecoveryPending and Degraded reason,
	// and the Warning Event reason, for a site that lacks transactions it
	// issued itself (status.sites[].lostGtid).
	ReasonOwnTransactionsLost       = "OwnTransactionsLost"
	ReasonPITRUnsafeSettingRefused  = "PITRUnsafeSettingRefused"
	ReasonRecoveryInProgress        = "RecoveryInProgress"
	ReasonReplicationBroken         = "ReplicationBroken"
	ReasonReplicationError          = "ReplicationError"
	ReasonReplicationLagging        = "ReplicationLagging"
	ReasonReplicationSourceMismatch = "ReplicationSourceMismatch"
	ReasonReplicationUnhealthy      = "ReplicationUnhealthy"
	ReasonRestoreReclonePending     = "RestoreReclonePending"
	ReasonSetupReplication          = "SetupReplication"
	ReasonSidecarOutdated           = "SidecarOutdated"
	ReasonSidecarUnreachable        = "SidecarUnreachable"
	ReasonSiteUnhealthy             = "SiteUnhealthy"
	ReasonSplitBrain                = "SplitBrain"
	ReasonTotalLoss                 = "TotalLoss"
	ReasonUpdateOldPrimary          = "UpdateOldPrimary"
	ReasonUpdateReplica             = "UpdateReplica"
	ReasonWaitOldPrimary            = "WaitOldPrimary"
	ReasonWaitReplica               = "WaitReplica"
	ReasonWaitingForRestart         = "WaitingForRestart"
	// ReasonWorkloadSelectorMismatch is the Degraded reason while a site's
	// Deployment or Dragonfly StatefulSet has a selector other than the one
	// the operator renders. The selector is immutable, so the workload is
	// not updated until it is deleted and re-created.
	ReasonWorkloadSelectorMismatch = "WorkloadSelectorMismatch"
)

// MysqlBackup condition reasons.
const (
	ReasonBackupJobConflict = "BackupJobConflict"
	// ReasonBackupStorageMismatch fails a MysqlBackup whose profile's
	// owned claim has another StorageClass or a smaller request than
	// pvc.provisioned.
	ReasonBackupStorageMismatch     = "BackupStorageMismatch"
	ReasonCleanupFailed             = "CleanupFailed"
	ReasonCleanupJobConflict        = "CleanupJobConflict"
	ReasonCleanupJobInvalid         = "CleanupJobInvalid"
	ReasonCleanupPending            = "CleanupPending"
	ReasonCleanupRejected           = "CleanupRejected"
	ReasonCollected                 = "Collected"
	ReasonCreated                   = "Created"
	ReasonCredentialsUnavailable    = "CredentialsUnavailable"
	ReasonDestinationMismatch       = "DestinationMismatch"
	ReasonDestinationUnavailable    = "DestinationUnavailable"
	ReasonDumpKeySnapshotConflict   = "DumpKeySnapshotConflict"
	ReasonForegroundDeletion        = "ForegroundDeletion"
	ReasonHeldByRestore             = "HeldByRestore"
	ReasonHeldByVerification        = "HeldByVerification"
	ReasonLocationMismatch          = "LocationMismatch"
	ReasonNoHealthySource           = "NoHealthySource"
	ReasonNotCreated                = "NotCreated"
	ReasonOperatorImageUnset        = "OperatorImageUnset"
	ReasonOrphanDeletion            = "OrphanDeletion"
	ReasonPITRArchiveRolloutPending = "PITRArchiveRolloutPending"
	ReasonPassphraseSecretMissing   = "PassphraseSecretMissing"
	// ReasonPending is the generic Ready=False reason of a MysqlBackup
	// before its first launch attempt names a specific one.
	ReasonPending = "Pending"
	// ReasonPendingTimedOut fails a MysqlBackup that waited longer than 30
	// minutes for anything but a healthy source; the message names the
	// wait.
	ReasonPendingTimedOut   = "PendingTimedOut"
	ReasonProducerStopStuck = "ProducerStopStuck"
	ReasonProfileReadOnly   = "ProfileReadOnly"
	// ReasonRetentionPolicyKeep is KeptPastRetention=True: only
	// spec.retentionPolicy Keep stops retention from deleting the backup.
	ReasonRetentionPolicyKeep = "RetentionPolicyKeep"
	// ReasonWithinRetention is KeptPastRetention=False: the profile's
	// retention would keep the backup without the Keep as well.
	ReasonWithinRetention = "WithinRetention"
	// ReasonRunning is the Ready=False reason of a MysqlBackup whose Job
	// runs.
	ReasonRunning             = "Running"
	ReasonSentinelMissing     = "SentinelMissing"
	ReasonSentinelUnavailable = "SentinelUnavailable"
	// ReasonWaitingForHealthySource keeps a MysqlBackup Pending while no
	// site qualifies as its source. Past 30 minutes the backup fails with
	// NoHealthySource.
	ReasonWaitingForHealthySource = "WaitingForHealthySource"
)

// MysqlBackupVerification condition reasons.
const (
	ReasonBackupNotAvailable          = "BackupNotAvailable"
	ReasonBlockedByActiveVerification = "BlockedByActiveVerification"
	ReasonCleanedUp                   = "CleanedUp"
	ReasonInProgress                  = "InProgress"
	ReasonSanityCheckFailed           = "SanityCheckFailed"
	ReasonSanityCheckTimeout          = "SanityCheckTimeout"
)

// MysqlDatabase condition reasons.
const (
	ReasonApplying             = "Applying"
	ReasonDatabaseNameConflict = "DatabaseNameConflict"
	ReasonDatabasePreExists    = "DatabasePreExists"
	ReasonDatabaseReconciled   = "DatabaseReconciled"
	ReasonDeleting             = "Deleting"
	ReasonGrantUserMissing     = "GrantUserMissing"
	// ReasonGroupNotYetCreated keeps a MysqlDatabase Pending until its
	// MysqlFailoverGroup exists.
	ReasonGroupNotYetCreated        = "GroupNotYetCreated"
	ReasonGroupSecretMissing        = "GroupSecretMissing"
	ReasonGroupTerminating          = "GroupTerminating"
	ReasonInvalidSpec               = "InvalidSpec"
	ReasonMySQLError                = "MySQLError"
	ReasonNoActiveSite              = "NoActiveSite"
	ReasonOwnerConflict             = "OwnerConflict"
	ReasonOwnerSecretIncomplete     = "OwnerSecretIncomplete"
	ReasonOwnerSecretMissing        = "OwnerSecretMissing"
	ReasonOwnerUserReserved         = "OwnerUserReserved"
	ReasonPartialRevokesOff         = "PartialRevokesOff"
	ReasonPeerOwnerSecretMissing    = "PeerOwnerSecretMissing"
	ReasonPlannedFailoverInProgress = "PlannedFailoverInProgress"
	ReasonPreExistingOwnerUser      = "PreExistingOwnerUser"
	ReasonPreExistingUser           = "PreExistingUser"
	// ReasonPrimaryNotVerified keeps a MysqlDatabase Pending when its
	// applied state could not be verified on a new primary within the
	// verification bound after a failover (the primary stayed unreachable,
	// read-only or unsettled). Only the verification bound and ceiling set
	// it, so it is distinguishable from an apply-time PrimaryUnavailable.
	ReasonPrimaryNotVerified   = "PrimaryNotVerified"
	ReasonPrimaryUnavailable   = "PrimaryUnavailable"
	ReasonRestoreInProgress    = "RestoreInProgress"
	ReasonUserClaimedBySibling = "UserClaimedBySibling"
	ReasonUserReserved         = "UserReserved"
	ReasonUserSecretIncomplete = "UserSecretIncomplete"
	ReasonUserSecretMissing    = "UserSecretMissing"
)

// MysqlStandbyCluster condition reasons.
const (
	// SourceConfigKnown=False reasons for a refused source archive that are
	// not PITRArchiveRefusalReason values. ArchiveUnreadable is a refusal
	// without a recognised token.
	ReasonArchiveHistoryReset     = "ArchiveHistoryReset"
	ReasonArchiveIdentityMismatch = "ArchiveIdentityMismatch"
	ReasonArchiveListFailed       = "ArchiveListFailed"
	ReasonArchiveObjectInvalid    = "ArchiveObjectInvalid"
	ReasonArchiveUnreadable       = "ArchiveUnreadable"
	ReasonAuthFailed              = "AuthFailed"
	ReasonConfigError             = "ConfigError"
	ReasonDumpFound               = "DumpFound"
	// PITRArchiveBindingReady=False reasons of a standby: the
	// spec.source.decryption Secret or key of a bound Passphrase archive is
	// gone (the standby keeps reading with its key snapshot, but a restore
	// that reads the Secret would have no key), or the key snapshot of a
	// verified archive could not be created (quota, admission, RBAC).
	ReasonKeySnapshotCreateFailed = "KeySnapshotCreateFailed"
	ReasonKeySourceRemoved        = "KeySourceRemoved"
	ReasonListFailed              = "ListFailed"
	ReasonListSucceeded           = "ListSucceeded"
	ReasonMetadataUnreadable      = "MetadataUnreadable"
	ReasonNoBinlogManifests       = "NoBinlogManifests"
	ReasonNoDumpFound             = "NoDumpFound"
	ReasonScanIncomplete          = "ScanIncomplete"
	ReasonSourceDiscovered        = "SourceDiscovered"
)

// Condition reasons used by more than one kind.
const (
	ReasonBackupIdentityMismatch = "BackupIdentityMismatch" // MysqlBackupVerification, MysqlStandbyCluster
	ReasonBuildJobFailed         = "BuildJobFailed"         // MysqlBackup, MysqlBackupVerification
	ReasonFailed                 = "Failed"                 // MysqlBackup, MysqlBackupVerification
	ReasonGroupNotFound          = "GroupNotFound"          // MysqlBackup, MysqlBackupVerification
	// ReasonMetadataVersionUnsupported: an internal annotation payload
	// carries a schemaVersion this operator does not know. On a
	// MysqlFailoverGroup it is a Degraded reason; on a
	// MysqlBackupVerification the Verified reason of the failed run.
	ReasonMetadataVersionUnsupported = "MetadataVersionUnsupported" // MysqlFailoverGroup, MysqlBackupVerification
	ReasonProfileNotFound            = "ProfileNotFound"            // MysqlBackup, MysqlBackupVerification
	ReasonSucceeded                  = "Succeeded"                  // MysqlBackup, MysqlBackupVerification
)

// PITRToken is a PITR refusal token: the first word of a PITR Job's
// termination message, of a sidecar error, or of a reconcile-time refusal.
// The same strings are the MysqlBackupVerification Verified=False reasons
// and the status.restore.reason values for a refused point-in-time restore.
// The sidecar, which does not import this package, keeps an identical
// catalog in internal/pitrarchive. The replay script's failure sentinel,
// BLOODRAVEN_PITR_FAILED, stays in Job messages and logs and is served as
// PITRReplayFailed.
type PITRToken string

// PITRToken values.
const (
	PITRTokenArchiveListFailed         PITRToken = "PITRArchiveListFailed"
	PITRTokenArchiveNotFound           PITRToken = "PITRArchiveNotFound"
	PITRTokenArchiveLegacy             PITRToken = "PITRArchiveLegacy"
	PITRTokenArchiveDescriptorMissing  PITRToken = "PITRArchiveDescriptorMissing"
	PITRTokenArchiveVersionUnsupported PITRToken = "PITRArchiveVersionUnsupported"
	PITRTokenArchiveIdentityMismatch   PITRToken = "PITRArchiveIdentityMismatch"
	PITRTokenArchiveForeign            PITRToken = "PITRArchiveForeign"
	PITRTokenArchiveCopy               PITRToken = "PITRArchiveCopy"
	PITRTokenArchiveEncryptionMismatch PITRToken = "PITRArchiveEncryptionMismatch"
	PITRTokenArchiveKeyMismatch        PITRToken = "PITRArchiveKeyMismatch"
	PITRTokenArchiveStoreUnsupported   PITRToken = "PITRArchiveStoreUnsupported"
	PITRTokenArchiveUnsafeHistory      PITRToken = "PITRArchiveUnsafeHistory"
	PITRTokenArchiveHistoryReset       PITRToken = "PITRArchiveHistoryReset"
	PITRTokenArchiveObjectInvalid      PITRToken = "PITRArchiveObjectInvalid"
	PITRTokenArchiveNamespaceReuse     PITRToken = "PITRArchiveNamespaceReuse"
	PITRTokenArchiveSplitBrain         PITRToken = "PITRArchiveSplitBrain"
	PITRTokenArchiveDivergentHistory   PITRToken = "PITRArchiveDivergentHistory"
	PITRTokenArchiveGap                PITRToken = "PITRArchiveGap"
	PITRTokenArchiveOrderConflict      PITRToken = "PITRArchiveOrderConflict"
	PITRTokenArchiveOrderInversion     PITRToken = "PITRArchiveOrderInversion"
	PITRTokenArchiveDestinationShared  PITRToken = "PITRArchiveDestinationShared"
	PITRTokenArchiveBindingNotReady    PITRToken = "PITRArchiveBindingNotReady"
	PITRTokenBackupIdentityUnknown     PITRToken = "PITRBackupIdentityUnknown"
	PITRTokenBackupIdentityMismatch    PITRToken = "PITRBackupIdentityMismatch"
	PITRTokenBackupInconsistent        PITRToken = "PITRBackupInconsistent"
	PITRTokenBackupFiltered            PITRToken = "PITRBackupFiltered"
	PITRTokenBackupIncomplete          PITRToken = "PITRBackupIncomplete"
	PITRTokenBackupDumpKeyMissing      PITRToken = "PITRBackupDumpKeyMissing"
	PITRTokenBackupAfterTarget         PITRToken = "PITRBackupAfterTarget"
	PITRTokenBackupNotOnLineage        PITRToken = "PITRBackupNotOnLineage"
	PITRTokenExcludeIntersectsBackup   PITRToken = "PITRExcludeIntersectsBackup"
	PITRTokenStopAmbiguous             PITRToken = "PITRStopAmbiguous"
	PITRTokenTargetNotCovered          PITRToken = "PITRTargetNotCovered"
	PITRTokenTargetInvalid             PITRToken = "PITRTargetInvalid"
	PITRTokenNoArchivedReplay          PITRToken = "PITRNoArchivedReplay"
	PITRTokenReplayUnsupported         PITRToken = "PITRReplayUnsupported"
	PITRTokenPlanTooLarge              PITRToken = "PITRPlanTooLarge"
	PITRTokenCoverageInvalid           PITRToken = "PITRCoverageInvalid"
	PITRTokenReplayMismatch            PITRToken = "PITRReplayMismatch"
	PITRTokenReplayFailed              PITRToken = "PITRReplayFailed"
)

// PITRArchiveBindingReason values: status.pitrArchiveBindings[].reason, and
// the PITRArchiveBindingReady reasons that name a binding. Pending:
// Authenticating, Establishing. Bound: Bound, KeyMaterialLost. Refused: the
// rest.
const (
	PITRArchiveBindingReasonAuthenticating            PITRArchiveBindingReason = "Authenticating"
	PITRArchiveBindingReasonEstablishing              PITRArchiveBindingReason = "Establishing"
	PITRArchiveBindingReasonBound                     PITRArchiveBindingReason = "Bound"
	PITRArchiveBindingReasonKeyMaterialLost           PITRArchiveBindingReason = "KeyMaterialLost"
	PITRArchiveBindingReasonKeyMismatch               PITRArchiveBindingReason = "KeyMismatch"
	PITRArchiveBindingReasonArchiveForeign            PITRArchiveBindingReason = "ArchiveForeign"
	PITRArchiveBindingReasonArchiveCopy               PITRArchiveBindingReason = "ArchiveCopy"
	PITRArchiveBindingReasonArchiveLegacy             PITRArchiveBindingReason = "ArchiveLegacy"
	PITRArchiveBindingReasonArchiveDescriptorMissing  PITRArchiveBindingReason = "ArchiveDescriptorMissing"
	PITRArchiveBindingReasonArchiveNotFound           PITRArchiveBindingReason = "ArchiveNotFound"
	PITRArchiveBindingReasonArchiveEncryptionMismatch PITRArchiveBindingReason = "ArchiveEncryptionMismatch"
	PITRArchiveBindingReasonArchiveVersionUnsupported PITRArchiveBindingReason = "ArchiveVersionUnsupported"
	PITRArchiveBindingReasonArchiveListFailed         PITRArchiveBindingReason = "ArchiveListFailed"
)

// PITRArchiveRefusalReason values: status.pitr.archive.reason, and the
// PITRArchiveReady=False reasons for a refused archive. Each is a
// PITRToken without its "PITR" prefix.
const (
	PITRArchiveRefusalReasonArchiveForeign            PITRArchiveRefusalReason = "ArchiveForeign"
	PITRArchiveRefusalReasonArchiveCopy               PITRArchiveRefusalReason = "ArchiveCopy"
	PITRArchiveRefusalReasonArchiveLegacy             PITRArchiveRefusalReason = "ArchiveLegacy"
	PITRArchiveRefusalReasonArchiveDescriptorMissing  PITRArchiveRefusalReason = "ArchiveDescriptorMissing"
	PITRArchiveRefusalReasonArchiveEncryptionMismatch PITRArchiveRefusalReason = "ArchiveEncryptionMismatch"
	PITRArchiveRefusalReasonArchiveKeyMismatch        PITRArchiveRefusalReason = "ArchiveKeyMismatch"
	PITRArchiveRefusalReasonArchiveVersionUnsupported PITRArchiveRefusalReason = "ArchiveVersionUnsupported"
	PITRArchiveRefusalReasonArchiveStoreUnsupported   PITRArchiveRefusalReason = "ArchiveStoreUnsupported"
	PITRArchiveRefusalReasonArchiveUnsafeHistory      PITRArchiveRefusalReason = "ArchiveUnsafeHistory"
)

// Deployment API unstableReason values: why GET /deploy/v1 reports a group
// unstable, and the reason of a 423 "unstable" lease refusal. Empty means
// stable. A True Degraded, RecoveryPending or Bootstrapping condition also
// gates: unstableReason is then that condition's reason, or its type when
// the reason is empty.
const (
	UnstableReasonDeploymentRevocationPending = "DeploymentRevocationPending"
	UnstableReasonInitializing                = ReasonInitializing
	UnstableReasonNoPrimary                   = ReasonNoPrimary
	// UnstableReasonPlannedFailover: a planned failover run is in flight,
	// or the operator holds its claim (including a provisional grant
	// status does not show yet).
	UnstableReasonPlannedFailover = "PlannedFailover"
	// UnstableReasonAutomaticFailoverHeld: a planned failover ended
	// ManualRecoveryRequired and its automation hold stands until it is
	// acknowledged (status.plannedFailoverHold, a True
	// AutomaticFailoverHeld condition, a ManualRecoveryRequired terminal
	// marker, or the hold the operator loaded from one of them).
	UnstableReasonAutomaticFailoverHeld = ConditionAutomaticFailoverHeld
	UnstableReasonOrderedUpdate         = "OrderedUpdate"
	UnstableReasonRestore               = "Restore"
	UnstableReasonDragonflyUpgrade      = "DragonflyUpgrade"
	UnstableReasonRestoreInPlace        = "RestoreInPlace"
	UnstableReasonNotReady              = "NotReady"
	UnstableReasonSiteNotObserved       = "SiteNotObserved"
	UnstableReasonSiteNotReady          = "SiteNotReady"
	UnstableReasonRestoreReclonePending = ReasonRestoreReclonePending
	UnstableReasonReplicationNotRunning = "ReplicationNotRunning"

	// The Dragonfly subsystem is in a phase other than Disabled or Ready:
	// "Dragonfly" followed by the DragonflyPhase.
	UnstableReasonDragonflyReconciling            = "Dragonfly" + string(DragonflyPhaseReconciling)
	UnstableReasonDragonflyConfiguringReplication = "Dragonfly" + string(DragonflyPhaseConfiguringReplication)
	UnstableReasonDragonflyDegraded               = "Dragonfly" + string(DragonflyPhaseDegraded)
	UnstableReasonDragonflyPromoting              = "Dragonfly" + string(DragonflyPhasePromoting)

	// A site's status.sites[].sourceConvergenceState is Pending or Blocked.
	UnstableReasonSourceConvergencePending = "SourceConvergence" + string(SourceConvergencePending)
	UnstableReasonSourceConvergenceBlocked = "SourceConvergence" + string(SourceConvergenceBlocked)

	// A site's status.sites[].recoveryState gates.
	UnstableReasonRecoveryInProgress = RecoveryStateInProgress
	UnstableReasonRecoveryBlocked    = RecoveryStateBlocked
	UnstableReasonRecloneRequired    = RecoveryStateRecloneRequired

	// Lease refusals only (423): another coordinated operation holds the
	// group, the topology has not been persisted or observed yet, or it
	// changed while a lease was being granted.
	UnstableReasonConcurrentOperation        = "ConcurrentOperation"
	UnstableReasonTopologyPersistencePending = "TopologyPersistencePending"
	UnstableReasonTopologyNotObserved        = "TopologyNotObserved"
	UnstableReasonTopologyObservationChanged = "TopologyObservationChanged"
)

// Deployment lease revocation reasons: the reason of a 409 "revoked" lease
// response, of a revoked lease record and of the DeploymentLeaseRevoked
// Event message.
const (
	DeploymentLeaseRevokedByOperator      = "OperatorRevoked"
	DeploymentLeaseRevokedTopologyChanged = "TopologyChanged"
)

const (
	// ConditionRestoreInPlaceDamagedPrimaryFenced reports the persistent full-instance restore fence.
	ConditionRestoreInPlaceDamagedPrimaryFenced = "RestoreInPlaceDamagedPrimaryFenced"

	ReasonRestoreFailedAfterJob      = "RestoreFailedAfterJob"
	ReasonRepaired                   = "Repaired"
	ReasonAwaitingPrimaryObservation = "AwaitingPrimaryObservation"
	ReasonRestoreDamagedPrimary      = "RestoreDamagedPrimary"
)
