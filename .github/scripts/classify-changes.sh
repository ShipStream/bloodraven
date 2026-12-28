#!/usr/bin/env bash
# Classify changed paths into Go, site, course, PITR-native and
# Dragonfly-native, and MySQL workload jobs; uncertainty selects all.
#
# pitr gates test-pitr-native: the replay code paths (pitr-download,
# the planner, the sidecar binlog reader, restore.py, verify_script.sh), the
# packages they link that change what is replayed (internal/mysql's GTID sets,
# internal/backupcrypto's archive decryption, the controller's PITR Job
# rendering, backup.go's embedding of restore.py, and the Python harness
# in script_credentials_test.go that the native replay test runs it with)
# and their contracts. The native restore settings test
# (TestPITRNativeRestoreSettings) runs restore.py with the Job the operator
# renders and the operator's put-back, so pitr also covers restore.go,
# backup_job.go (the load options) and restore_settings*.go. The parallel
# replay (internal/pitrreplay, and the operator's removal of its channel in
# replay_channel*.go) rests on what mysqld makes of the stream it is sent.
# The same job runs the native MySQL launcher test
# (TestMySQLLauncherNative, #265), so pitr also covers what renders the mysql
# container's launcher: mysql_launcher*.go and encryption.go's keyring steps.
# It also runs the native own-loss lag proof test
# (TestOwnLossLagProofNative), so pitr covers the proof and its caller:
# own_transactions_lost*.go and gtid_audit.go (internal/mysql, which reads
# the positions, is covered already). And the native tenant verification
# tests (TestTenantVerifyNative*, TestTenantFailoverVerifyNative,
# TestTenantPasswordPolicyNative), so pitr covers the tenant reconciler
# (mysqldatabase_*.go: the snapshot, the verifier and the apply it must
# match), the admin dial those tests run through (credentials.go:
# openAdminConnection and the bulk-read dial options) and the vector
# capture (cachingsha2_*.go); internal/mysql holds the cachingsha2 package.
# The same step runs the sql_mode pin tests (#398:
# TestTenantPasswordNoBackslashEscapesNative,
# TestTenantPasswordPolicyUnderPinNative,
# TestCredentialEncodingMigrationNative), so pitr also covers the init-users
# script, the credential encoding migration and the stored-password check.
# It also runs the native InnoDB master key test (TestInnoDBMasterKeyNative,
# #175), so pitr covers the seal gate and the follower key creation it pins:
# encryption_reconcile.go and follower_master_key*.go (internal/mysql's
# evidence reader and the sidecar's bootstrap are covered already), and the
# operator's replica rotation and fence audit it also pins (#393):
# follower_key_rotation*.go, follower_fence_audit*.go and the rotation
# admission in keyring_promotion.go. And it runs the native restart cost
# test (TestRestartCostNative), so pitr covers the planned pre-flush and the
# mysql container's preStop it pins: updater_preflush*.go, mysql_prestop*.go
# and the test itself (internal/mysql's preflush.go is covered already).
#
# dragonfly gates test-dragonfly-native (the TestDragonflyNative* tests in
# internal/dragonfly and internal/controller, against real Dragonfly
# servers): the client, the controller's Dragonfly files (the manager, the
# rollout and upgrade paths, the planned failover's Dragonfly phase, which
# also render the flags the servers are started with), and the files that
# name the Dragonfly image the playground and the CRD examples pin.
# workload gates the native dashboard test against the example scrape config,
# the default MySQL image, and the monitor account's provisioning.
# telemetry gates the usage report server's Rust checks (telemetry-server/).
# objectstore gates test-objectstore-native (the emulator tests of the
# native object store backends, TestGCS*Native against fake-gcs-server and
# TestAzureBlob*Native against Azurite): the stores and the GCS client, the
# ArchiveStore contract they implement, and the Job steps that drive them
# (encrypt-upload's plaintext mode, artifact cleanup).
set -euo pipefail

go=false site=false course=false pitr=false dragonfly=false workload=false telemetry=false objectstore=false any=false
all() { go=true; site=true; course=true; pitr=true; dragonfly=true; workload=true; telemetry=true; objectstore=true; }
while IFS= read -r f || [ -n "$f" ]; do
  [ -n "$f" ] || continue
  any=true
  case "$f" in *.go) go=true ;; esac
  case "$f" in
    cmd/bloodraven/*|internal/pitrplan/*|internal/pitrreplay/*|internal/pitrarchive/*|internal/backupmeta/*|internal/sidecar/*|internal/mysql/*|internal/backupcrypto/*|internal/controller/pitr*.go|internal/controller/mysql_launcher*.go|internal/controller/encryption.go|internal/controller/own_transactions_lost*.go|internal/controller/gtid_audit.go|internal/controller/innodb_master_key_native_test.go|internal/controller/encryption_reconcile.go|internal/controller/follower_master_key*.go|internal/controller/follower_key_rotation*.go|internal/controller/follower_fence_audit*.go|internal/controller/keyring_promotion.go|internal/controller/mysqldatabase_*.go|internal/controller/cachingsha2_*.go|internal/controller/credentials.go|internal/controller/init_users.go|internal/controller/credential_encoding*.go|internal/controller/stored_password*.go|internal/controller/credentials_sqlmode*.go|internal/controller/backup.go|internal/controller/script_credentials_test.go|internal/controller/restore_script.py|internal/controller/restore.go|internal/controller/restore_settings*.go|internal/controller/replay_channel*.go|internal/controller/backup_job.go|internal/controller/verify_script.sh|internal/controller/updater_preflush*.go|internal/controller/mysql_prestop*.go|internal/controller/restart_cost_native_test.go|go.mod|go.sum) pitr=true ;;
  esac
  case "$f" in
    internal/dragonfly/*|internal/controller/dragonfly_*.go|internal/controller/planned_failover_df*.go|api/v1beta1/dragonfly_types.go|playground/manifests/failovergroup.yaml|go.mod|go.sum) dragonfly=true ;;
  esac
  case "$f" in
    internal/sidecar/*store*.go|internal/sidecar/gcs_*.go|internal/sidecar/binlog_storage*.go|internal/sidecar/encrypted_store*.go|internal/sidecar/archive_descriptor*.go|cmd/bloodraven/encrypt_upload*.go|cmd/bloodraven/artifact_cleanup*.go|cmd/bloodraven/objectstore_*.go|internal/backupmeta/*|go.mod|go.sum) objectstore=true ;;
  esac
  case "$f" in
    charts/bloodraven/dashboards/mysql-workload.json|examples/mysqld-exporter*.yaml|internal/controller/mysql_workload_native_test.go|internal/controller/own_transactions_lost_native_test.go|internal/controller/reconciler.go|internal/controller/credentials.go|internal/controller/init_users.go|internal/mysql/*|go.mod|go.sum) workload=true ;;
  esac
  case "$f" in
    .github/workflows/ci.yml|.github/actions/*|.github/scripts/*|Makefile|.gitignore) all ;;
    telemetry-server/*|.github/workflows/deploy-telemetry.yml) telemetry=true ;;
    site/public/courses/*) site=true; course=true ;;
    site/*) site=true ;;
    course/*) course=true ;;
    # Go tests pin these workflows: the full profile's shard matrix and
    # job timeout (TestFullProfileShardsFitCIJob), the pitr job's
    # scenario list (TestPITRScenariosInPITRE2EJob), and where the arm64
    # E2E may run (TestArm64E2EOnlyOnReleases reads every workflow; these
    # are the ones that wire E2E jobs).
    .github/workflows/e2e.yml|.github/workflows/_e2e.yml|.github/workflows/_e2e-images.yml|.github/workflows/e2e-arm64.yml|.github/workflows/release.yml) go=true ;;
    .github/*|proposals/*|skills/*|.agents/*|.claude/*|.thespider/*) ;;
    api/*|cmd/*|internal/*|test/*|config/*|charts/*|playground/*|examples/*|hack/*) go=true ;;
    go.mod|go.sum|tools.go|.golangci.yml|Dockerfile|.dockerignore) go=true ;;
    */*) all ;;
    *.md) ;;
    *) all ;;
  esac
done
$any || all
printf 'go=%s\nsite=%s\ncourse=%s\npitr=%s\ndragonfly=%s\nworkload=%s\ntelemetry=%s\nobjectstore=%s\n' "$go" "$site" "$course" "$pitr" "$dragonfly" "$workload" "$telemetry" "$objectstore"
