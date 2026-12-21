package controller

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// TestInnoDBMasterKeyNative pins, against the default MySQL image, what
// issue #175 item 6 rests on: a site whose keyring is sealed without a
// usable InnoDB master key fails the first encrypted DDL, and the
// production code that detects and fixes that
// (mysql.ReadInnoDBMasterKeyEvidence, mysql.InnoDBMasterKeyUsable and the
// checker's EnsureFollowerInnoDBMasterKey) does what it claims over a real
// connection. Every case asserts with MySQL's own answers.
//
// The coverage is redoLog=false, undoLog=false (binary log encryption on):
// the one with which a site starts without an InnoDB master key. Only a
// durable anchor (the mysql tablespace, the redo or undo log encrypted)
// makes a key of another identity usable; a tenant's encrypted table does
// not (case f).
//
// It also writes the keyring documents internal/mysql's unit tests read
// (internal/mysql/testdata/innodb-master-key/), when
// BLOODRAVEN_UPDATE_KEYRING_FIXTURES=1:
//
//	BLOODRAVEN_MYSQL_NATIVE_TEST=1 BLOODRAVEN_UPDATE_KEYRING_FIXTURES=1 \
//	  go test ./internal/controller -run TestInnoDBMasterKeyNative -timeout 30m
//
// The keys in them are throwaway keys of the test's own containers.
func TestInnoDBMasterKeyNative(t *testing.T) {
	if os.Getenv("BLOODRAVEN_MYSQL_NATIVE_TEST") != "1" {
		t.Skip("set BLOODRAVEN_MYSQL_NATIVE_TEST=1 to run against a real MySQL in docker")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	image := os.Getenv("BLOODRAVEN_MYSQL_NATIVE_IMAGE")
	if image == "" {
		image = defaultMySQLImage
	}
	// Each case runs at most two servers; at most two cases run at once.
	slots := make(chan struct{}, 2)
	run := func(name string, fg func() *v1beta1.MysqlFailoverGroup, f func(t *testing.T, e *launcherNativeEnv)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			slots <- struct{}{}
			// Registered first, so it runs after the containers are gone.
			t.Cleanup(func() { <-slots })
			e := newLauncherNativeEnv(t, docker, image, "", fg())
			e.publish = true
			f(t, e)
		})
	}
	run("bug pinned: adopted replica sealed without a key", mkNativeUnencryptedFG, mkNativeBugPinned)
	run("follower key created unlogged under super_read_only", mkNativeBinlogOnlyFG, mkNativeFollowerKey)
	run("clone recipient with a previous identity's key", mkNativeBinlogOnlyFG, mkNativeStaleIdentityClone)
	run("clone recipient of an encrypted donor", mkNativeBinlogOnlyFG, mkNativeEncryptedDonorClone)
	run("clone recipient whose only encrypted object is a tenant table", mkNativeBinlogOnlyFG, mkNativeTenantAnchorClone)
	run("default coverage is usable at start", mkNativeDefaultCoverageFG, mkNativeDefaultCoverage)
	// Issue #393: replica rotation (follower_key_rotation_native_test.go).
	run("r1 sidecar rotation refused under super_read_only", mkNativeBinlogOnlyFG, mkNativeSidecarRotationRefused)
	run("r2 r5 operator rotation of a fenced replica", mkNativeBinlogOnlyFG, mkNativeOperatorRotation)
	run("r3 r4 r6 long rotation timing, blocking and abort", mkNativeBinlogOnlyFG, mkNativeLongRotation)
}

func mkNativeUnencryptedFG() *v1beta1.MysqlFailoverGroup { return newTestFG() }

func mkNativeBinlogOnlyFG() *v1beta1.MysqlFailoverGroup {
	off := false
	fg := newTestFG()
	fg.Spec.EncryptionAtRest = &v1beta1.EncryptionAtRestSpec{Enabled: true,
		Coverage: &v1beta1.EncryptionCoverageSpec{RedoLog: &off, UndoLog: &off}}
	return fg
}

func mkNativeDefaultCoverageFG() *v1beta1.MysqlFailoverGroup {
	fg := newTestFG()
	fg.Spec.EncryptionAtRest = &v1beta1.EncryptionAtRestSpec{Enabled: true}
	return fg
}

// a. The failure, as the issue reports it: a live unencrypted group
// adopted into encryption at rest with redoLog and undoLog off. Each
// keyring holds only binary log keys, so the sites seal without an InnoDB
// master key. Sealed, the primary refuses encrypted DDL (3185); unsealed,
// its ALTER TABLESPACE replicates and stops the sealed replica's applier
// (1533).
func mkNativeBugPinned(t *testing.T, e *launcherNativeEnv) {
	p := e.start("p", 1)
	r := e.start("r", 2)
	p.waitUp()
	r.waitUp()
	p.sql(fmt.Sprintf("SET GLOBAL read_only = 0; CREATE USER 'repl'@'%%' IDENTIFIED BY '%s'; GRANT REPLICATION SLAVE, BACKUP_ADMIN, CLONE_ADMIN ON *.* TO 'repl'@'%%'; CREATE DATABASE app; CREATE TABLE app.t (id INT PRIMARY KEY); INSERT INTO app.t VALUES (1)", launcherNativeReplPassword))
	mkNativeReplicate(r, p)
	mkNativeWaitApplied(r, p)

	// Adopt: keyring-init's empty document and the encrypted, unsealed
	// rendering, replica first.
	e.fg = mkNativeBinlogOnlyFG()
	for _, s := range []*launcherNativeServer{r, p} {
		mkNativeAdopt(s)
		s.recreate(false)
	}
	p.sql("SET GLOBAL read_only = 0")
	r.sql("SET GLOBAL super_read_only = 1; START REPLICA")
	p.sql("INSERT INTO app.t VALUES (2)")
	mkNativeWaitApplied(r, p)
	for _, s := range []*launcherNativeServer{p, r} {
		ev := mkNativeEvidence(s)
		if ev.Usable() || ev.KeyringReadOnly {
			t.Fatalf("%s after adoption: evidence %+v, want no usable key on a writable keyring", s.name, ev)
		}
		mkNativeFileAgrees(s, ev)
		if keys := s.keyringKeys(); strings.Contains(keys, mysql.InnoDBMasterKeyPrefix) || !strings.Contains(keys, "MySQLReplicationKey_") {
			t.Fatalf("%s keyring after adoption = [%s], want binary log keys only", s.name, keys)
		}
	}

	// Seal both: their keyrings are not empty, so the pre-#175 operator
	// escrowed and sealed them.
	r.recreate(true)
	r.sql("SET GLOBAL super_read_only = 1; START REPLICA")
	p.recreate(true)
	p.sql("SET GLOBAL read_only = 0")
	for _, s := range []*launcherNativeServer{p, r} {
		if got := s.keyringReadOnlyStatus(); got != "Yes" {
			t.Fatalf("%s keyring Read_only = %q after the sealed restart", s.name, got)
		}
		ev := mkNativeEvidence(s)
		if ev.Usable() || !ev.KeyringReadOnly {
			t.Fatalf("%s sealed: evidence %+v, want a sealed keyring without a usable key", s.name, ev)
		}
		mkNativeFileAgrees(s, ev)
	}
	// Too late for the follower: a sealed keyring stores no key.
	if _, err := mkNativeEnsureFollowerKey(r); !errors.Is(err, mysql.ErrKeyringSealed) {
		t.Fatalf("EnsureFollowerInnoDBMasterKey on the sealed replica: %v, want ErrKeyringSealed", err)
	}
	if got := r.sql("SELECT @@global.super_read_only"); got != "1" {
		t.Fatalf("replica super_read_only = %s after the refused key creation", got)
	}

	// The sealed keyless primary refuses a new tenant's table.
	p.sql("CREATE DATABASE tenant")
	mkNativeWaitApplied(r, p)
	if out, err := p.trySQL("CREATE TABLE tenant.t (id INT PRIMARY KEY)"); err == nil || !strings.Contains(out, "ERROR 3185") {
		t.Fatalf("CREATE TABLE on the sealed keyless primary: %v %s, want ERROR 3185", err, out)
	}
	if out, err := p.trySQL("ALTER TABLESPACE mysql ENCRYPTION='Y'"); err == nil || !strings.Contains(out, "ERROR 1533") {
		t.Fatalf("ALTER TABLESPACE mysql on the sealed keyless primary: %v %s, want ERROR 1533", err, out)
	}

	// Unsealed (a rotation), the primary creates its key implicitly and
	// the replicated statement stops the sealed keyless replica.
	p.recreate(false)
	p.sql("SET GLOBAL read_only = 0; ALTER TABLESPACE mysql ENCRYPTION='Y'")
	if !mkNativeEvidence(p).Usable() {
		t.Fatal("the unsealed primary has no usable key after ALTER TABLESPACE mysql")
	}
	msg := mkNativeWaitApplierError(r, 1533)
	if !strings.Contains(msg, "ALTER TABLESPACE mysql") {
		t.Fatalf("replica applier stopped on %q, want the replicated ALTER TABLESPACE mysql", msg)
	}
	if got := r.sql("SELECT SERVICE_STATE FROM performance_schema.replication_applier_status"); got != "OFF" {
		t.Fatalf("replica applier state = %s, want OFF", got)
	}
}

// b. The fix on a follower: EnsureFollowerInnoDBMasterKey gives a replica
// at read_only=ON, super_read_only=ON a key of its own without a GTID and
// with the fence back on. That key survives the sealed restart as InnoDB's
// master key, and the replicated encrypted DDL applies.
func mkNativeFollowerKey(t *testing.T, e *launcherNativeEnv) {
	p, r := mkNativePair(e)
	pKeys := p.keyringKeys()
	if _, err := mkNativeEnsureFollowerKey(p); !errors.Is(err, mysql.ErrFollowerWritable) {
		t.Fatalf("EnsureFollowerInnoDBMasterKey on the writable primary: %v, want ErrFollowerWritable", err)
	}
	if got := p.keyringKeys(); got != pKeys {
		t.Fatalf("primary keyring changed by a refused follower key creation: [%s] -> [%s]", pKeys, got)
	}

	before := mkNativeEvidence(r)
	if before.Usable() || !before.ReadOnly || !before.SuperReadOnly || before.KeyringReadOnly {
		t.Fatalf("replica before: evidence %+v, want a fenced replica with a writable keyring and no usable key", before)
	}
	mkNativeFileAgrees(r, before)
	mkNativeFixture(r, "binlog-only", "", before)
	gtid := r.gtidExecuted()

	res, err := mkNativeEnsureFollowerKey(r)
	if err != nil {
		t.Fatalf("EnsureFollowerInnoDBMasterKey: %v", err)
	}
	if !res.Created || !res.FenceLifted || !res.FenceRestored || res.ServerUUID != before.ServerUUID {
		t.Fatalf("EnsureFollowerInnoDBMasterKey = %+v, want a key created under a lifted and restored fence", res)
	}
	if keys := r.keyringKeys(); !strings.Contains(keys, mysql.InnoDBMasterKeyPrefix+before.ServerUUID+"-") {
		t.Fatalf("replica keyring = [%s], want INNODBKey-%s-<id>", keys, before.ServerUUID)
	}
	if got := r.gtidExecuted(); got != gtid {
		t.Fatalf("key creation wrote a GTID: gtid_executed %s -> %s", gtid, got)
	}
	if got := r.sql("SELECT CONCAT(@@global.read_only, @@global.super_read_only)"); got != "11" {
		t.Fatalf("replica read_only, super_read_only = %s after key creation, want 11", got)
	}
	after := mkNativeEvidence(r)
	if !after.Usable() || !after.OwnKeyInKeyring {
		t.Fatalf("replica after: evidence %+v, want its own usable key", after)
	}
	mkNativeFileAgrees(r, after)
	mkNativeFixture(r, "own-key", "", after)

	if again, err := mkNativeEnsureFollowerKey(r); err != nil || again.Created || again.FenceLifted {
		t.Fatalf("second EnsureFollowerInnoDBMasterKey = %+v, %v; want a no-op", again, err)
	}
	mkNativeRestoreOwedFence(r, before.ServerUUID)

	r.recreate(true)
	r.sql("SET GLOBAL super_read_only = 1; START REPLICA")
	sealed := mkNativeEvidence(r)
	if !sealed.Usable() || !sealed.KeyringReadOnly {
		t.Fatalf("replica sealed: evidence %+v, want a usable key on a sealed keyring", sealed)
	}
	mkNativeFileAgrees(r, sealed)
	mkNativeEncryptedDDLApplies(p, r)
}

// c. A clone recipient gets a new server_uuid. Its keyring still holds
// the InnoDB key of its previous identity, and with nothing encrypted
// InnoDB does not use it: a check for any INNODBKey- would let the site
// seal keyless. EnsureFollowerInnoDBMasterKey gives it a key of its own.
func mkNativeStaleIdentityClone(t *testing.T, e *launcherNativeEnv) {
	p, r := mkNativePair(e)
	if res, err := mkNativeEnsureFollowerKey(r); err != nil || !res.Created {
		t.Fatalf("key for the recipient's first identity: %+v, %v", res, err)
	}
	previous := mkNativeEvidence(r).ServerUUID

	r.clone(p)
	uuid := r.startAgain()
	if uuid == previous {
		t.Fatalf("the clone kept server_uuid %s", uuid)
	}
	r.sql("SET GLOBAL super_read_only = 1")
	ev := mkNativeEvidence(r)
	if ev.ServerUUID != uuid || ev.EncryptionInUse || ev.OwnKeyInKeyring || ev.Usable() {
		t.Fatalf("recipient after the clone: evidence %+v, want no usable key for %s", ev, uuid)
	}
	raw := mkNativeKeyringFile(r)
	if has, ok := mysql.KeyringDocumentHasInnoDBKey(raw, previous); !ok || !has {
		t.Fatalf("recipient keyring lost the previous identity's key: [%s]", r.keyringKeys())
	}
	if has, _ := mysql.KeyringDocumentHasInnoDBKey(raw, ""); !has {
		t.Fatal("a bare INNODBKey- prefix check should see the stale key")
	}
	mkNativeFileAgrees(r, ev)
	mkNativeFixture(r, "stale-identity", previous, ev)

	res, err := mkNativeEnsureFollowerKey(r)
	if err != nil || !res.Created || res.ServerUUID != uuid {
		t.Fatalf("EnsureFollowerInnoDBMasterKey on the recipient = %+v, %v", res, err)
	}
	if after := mkNativeEvidence(r); !after.Usable() {
		t.Fatalf("recipient after key creation: evidence %+v", after)
	}

	r.recreate(true)
	r.sql("SET GLOBAL super_read_only = 1")
	mkNativeReplicate(r, p)
	if sealed := mkNativeEvidence(r); !sealed.Usable() || !sealed.KeyringReadOnly {
		t.Fatalf("recipient sealed: evidence %+v", sealed)
	}
	mkNativeEncryptedDDLApplies(p, r)
}

// d. A clone recipient of a donor whose mysql tablespace is encrypted
// keeps using the key that tablespace names, although the key carries
// another server_uuid: usable without a key of its own, so a reclone does
// not rotate needlessly, and it works sealed.
func mkNativeEncryptedDonorClone(t *testing.T, e *launcherNativeEnv) {
	p, r := mkNativePair(e)
	// What the primary's sidecar does: bootstrap its key, then encrypt
	// the system tablespace.
	p.sql("SET SESSION sql_log_bin = 0; ALTER INSTANCE ROTATE INNODB MASTER KEY")
	p.sql("SET SESSION sql_log_bin = 1; ALTER TABLESPACE mysql ENCRYPTION='Y'")

	r.clone(p)
	uuid := r.startAgain()
	r.sql("SET GLOBAL super_read_only = 1")
	ev := mkNativeEvidence(r)
	if ev.ServerUUID != uuid || !ev.EncryptionInUse || ev.OwnKeyInKeyring || !ev.Usable() {
		t.Fatalf("recipient after the clone: evidence %+v, want usable through the encrypted tablespace only", ev)
	}
	mkNativeFileAgrees(r, ev)
	mkNativeFixture(r, "encrypted-donor", "", ev)

	keys := r.keyringKeys()
	if res, err := mkNativeEnsureFollowerKey(r); err != nil || res.Created || res.FenceLifted {
		t.Fatalf("EnsureFollowerInnoDBMasterKey on the recipient = %+v, %v; want a no-op", res, err)
	}
	if got := r.keyringKeys(); got != keys {
		t.Fatalf("recipient keyring changed: [%s] -> [%s]", keys, got)
	}

	r.recreate(true)
	r.sql("SET GLOBAL super_read_only = 1")
	mkNativeReplicate(r, p)
	if sealed := mkNativeEvidence(r); !sealed.Usable() || !sealed.KeyringReadOnly {
		t.Fatalf("recipient sealed: evidence %+v", sealed)
	}
	mkNativeEncryptedDDLApplies(p, r)
}

// f. A tenant's encrypted tablespace is not a durable anchor for the
// donor's key a clone recipient inherits: the tenant can drop it, and a
// restart with nothing encrypted then looks for a key of the recipient's
// own server_uuid, which a sealed keyring cannot create. The evidence says
// not usable while the tenant table is the only encrypted object, and
// EnsureFollowerInnoDBMasterKey gives the recipient a key of its own.
//
// It also pins a limitation that key does not remove (a #175 follow-up):
// the rotation continues the master key id the tenant table names, so the
// recipient's key is INNODBKey-<uuid>-2. With nothing encrypted InnoDB
// uses only INNODBKey-<own uuid>-1, so once the tenant drops the table and
// the sealed recipient restarts, the first encrypted DDL stops its applier
// with 1533 although the evidence reports its own key. A fix that makes
// that DDL apply must change the last assertion.
func mkNativeTenantAnchorClone(t *testing.T, e *launcherNativeEnv) {
	p, r := mkNativePair(e)
	// The primary's sidecar bootstraps its key (unlogged); a tenant then
	// creates an encrypted table. Nothing else is encrypted.
	p.sql("SET SESSION sql_log_bin = 0; ALTER INSTANCE ROTATE INNODB MASTER KEY")
	p.sql("SET SESSION sql_log_bin = 1; CREATE DATABASE tenant; CREATE TABLE tenant.t (id INT PRIMARY KEY) ENCRYPTION='Y'; INSERT INTO tenant.t VALUES (1)")

	r.clone(p)
	uuid := r.startAgain()
	r.sql("SET GLOBAL super_read_only = 1")
	if got := r.sql("SELECT GROUP_CONCAT(CONCAT(NAME, '=', ENCRYPTION) ORDER BY NAME) FROM information_schema.INNODB_TABLESPACES WHERE NAME IN ('mysql', 'tenant/t')"); got != "mysql=N,tenant/t=Y" {
		t.Fatalf("recipient tablespaces after the clone: %s, want only the tenant's encrypted", got)
	}
	ev := mkNativeEvidence(r)
	if ev.ServerUUID != uuid || ev.EncryptionInUse || ev.OwnKeyInKeyring || ev.Usable() {
		t.Fatalf("recipient after the clone: evidence %+v, want no durable anchor and no usable key for %s", ev, uuid)
	}
	mkNativeFileAgrees(r, ev)

	res, err := mkNativeEnsureFollowerKey(r)
	if err != nil || !res.Created || res.ServerUUID != uuid {
		t.Fatalf("EnsureFollowerInnoDBMasterKey on the recipient = %+v, %v", res, err)
	}
	if after := mkNativeEvidence(r); !after.Usable() || !after.OwnKeyInKeyring {
		t.Fatalf("recipient after key creation: evidence %+v", after)
	}

	r.recreate(true)
	r.sql("SET GLOBAL super_read_only = 1")
	mkNativeReplicate(r, p)
	// The tenant drops its only encrypted table; the sealed recipient
	// restarts with nothing encrypted at all.
	p.sql("DROP DATABASE tenant")
	mkNativeWaitApplied(r, p)
	r.recreate(true)
	r.sql("SET GLOBAL super_read_only = 1; START REPLICA")
	sealed := mkNativeEvidence(r)
	if sealed.EncryptionInUse || !sealed.OwnKeyInKeyring || !sealed.KeyringReadOnly {
		t.Fatalf("recipient sealed with nothing encrypted: evidence %+v, want its own key on a sealed keyring", sealed)
	}
	mkNativeFileAgrees(r, sealed)
	raw := mkNativeKeyringFile(r)
	ids, _ := mysql.KeyringDocumentInnoDBKeys(raw)
	if !slices.Contains(ids, mysql.InnoDBMasterKeyPrefix+uuid+"-2") || slices.Contains(ids, mysql.InnoDBMasterKeyPrefix+uuid+"-1") {
		t.Fatalf("recipient InnoDB keys %v, want its own key at id 2 and none at id 1", ids)
	}
	p.sql("ALTER TABLESPACE mysql ENCRYPTION='Y'")
	if msg := mkNativeWaitApplierError(r, 1533); !strings.Contains(msg, "TABLESPACE mysql") {
		t.Fatalf("recipient applier stopped with %q, want 1533 on ALTER TABLESPACE mysql", msg)
	}
}

// e. The default coverage encrypts the redo and undo logs, which creates
// the InnoDB master key at the first start: nothing changes there.
func mkNativeDefaultCoverage(t *testing.T, e *launcherNativeEnv) {
	s := e.start("s", 1)
	s.waitUp()
	ev := mkNativeEvidence(s)
	if !ev.EncryptionInUse || !ev.OwnKeyInKeyring || !ev.Usable() {
		t.Fatalf("default coverage at start: evidence %+v, want a usable key of its own", ev)
	}
	mkNativeFileAgrees(s, ev)
	mkNativeFixture(s, "default-coverage", "", ev)
	keys := s.keyringKeys()
	if res, err := mkNativeEnsureFollowerKey(s); err != nil || res.Created || res.FenceLifted {
		t.Fatalf("EnsureFollowerInnoDBMasterKey = %+v, %v; want a no-op", res, err)
	}
	if got := s.keyringKeys(); got != keys {
		t.Fatalf("keyring changed: [%s] -> [%s]", keys, got)
	}
}

// mkNativePair starts an encrypted, unsealed primary p and a replica r of
// it fenced the way the sidecar fences a replica (read_only=ON,
// super_read_only=ON).
func mkNativePair(e *launcherNativeEnv) (p, r *launcherNativeServer) {
	p = e.start("p", 1)
	r = e.start("r", 2)
	p.waitUp()
	r.waitUp()
	p.sql(fmt.Sprintf("SET GLOBAL read_only = 0; CREATE USER 'repl'@'%%' IDENTIFIED BY '%s'; GRANT REPLICATION SLAVE, BACKUP_ADMIN, CLONE_ADMIN ON *.* TO 'repl'@'%%'", launcherNativeReplPassword))
	r.sql("SET GLOBAL super_read_only = 1")
	mkNativeReplicate(r, p)
	mkNativeWaitApplied(r, p)
	return p, r
}

// mkNativeEncryptedDDLApplies runs on p what breaks a keyless sealed
// replica (the system tablespace ALTER and a new tenant's encrypted
// table) and asserts r applied all of it, encrypted.
func mkNativeEncryptedDDLApplies(p, r *launcherNativeServer) {
	t := r.env.t
	t.Helper()
	p.sql("ALTER TABLESPACE mysql ENCRYPTION='Y'; CREATE DATABASE tenant; CREATE TABLE tenant.t (id INT PRIMARY KEY); INSERT INTO tenant.t VALUES (1)")
	mkNativeWaitApplied(r, p)
	if got := r.sql("SELECT COUNT(*) FROM tenant.t"); got != "1" {
		t.Fatalf("replica tenant.t holds %s rows, want 1", got)
	}
	if got := r.sql("SELECT GROUP_CONCAT(CONCAT(NAME, '=', ENCRYPTION) ORDER BY NAME) FROM information_schema.INNODB_TABLESPACES WHERE NAME IN ('mysql', 'tenant/t')"); got != "mysql=Y,tenant/t=Y" {
		t.Fatalf("replica tablespaces: %s, want both encrypted", got)
	}
}

// mkNativeAdopt is what adopting a running site into encryption at rest
// gives its pod: the rendered my.cnf and a keyring volume prepared by
// keyring-init (no escrowed keyring yet). The next recreate starts the
// server on them.
func mkNativeAdopt(s *launcherNativeServer) {
	e := s.env
	t := e.t
	t.Helper()
	kr := e.fg.Spec.EffectiveKeyring()
	s.keyringVolume = s.volume + "-keyring"
	host := t.TempDir()
	s.conf = filepath.Join(host, "conf")
	s.keyringSrc = filepath.Join(host, "keyring-src")
	for _, dir := range []string{s.conf, s.keyringSrc} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	s.writeMounted(s.conf, "bloodraven.cnf", generateMyCnf(e.fg, false, e.fg.Spec.Sites[0]))
	if out, err := exec.Command(e.docker, "run", "--rm", "--network", "none", "-v", s.keyringVolume+":"+kr.DataFileDir,
		"--entrypoint", "sh", e.image, "-c", keyringInitScript(false), "keyring-init", e.fg.Spec.KeyringDataFilePath(), kr.DataFileDir, "/nonexistent").CombinedOutput(); err != nil {
		t.Fatalf("keyring-init for %s: %v %s", s.name, err, out)
	}
	vol, name, docker := s.keyringVolume, s.name, e.docker
	t.Cleanup(func() {
		_ = exec.Command(docker, "rm", "-f", "-v", name).Run()
		_ = exec.Command(docker, "volume", "rm", "-f", vol).Run()
	})
}

func mkNativeReplicate(r, p *launcherNativeServer) {
	r.env.t.Helper()
	r.sql(fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST = '%s', SOURCE_PORT = 3306, SOURCE_USER = 'repl', SOURCE_PASSWORD = '%s', SOURCE_AUTO_POSITION = 1, GET_SOURCE_PUBLIC_KEY = 1, SOURCE_CONNECT_RETRY = 1, SOURCE_RETRY_COUNT = 86400; START REPLICA",
		p.name, launcherNativeReplPassword))
}

// mkNativeWaitApplied waits until r has applied everything p executed.
func mkNativeWaitApplied(r, p *launcherNativeServer) {
	t := r.env.t
	t.Helper()
	gtid := p.gtidExecuted()
	if got := r.sql(fmt.Sprintf("SELECT WAIT_FOR_EXECUTED_GTID_SET('%s', 120)", gtid)); got != "0" {
		t.Fatalf("%s did not apply %s: %s", r.name, gtid, mkNativeApplierState(r))
	}
}

// mkNativeWaitApplierError waits for r's applier to stop on code and
// returns its error message.
func mkNativeWaitApplierError(r *launcherNativeServer, code int) string {
	t := r.env.t
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		out := r.sql("SELECT CONCAT(LAST_ERROR_NUMBER, ' ', LAST_ERROR_MESSAGE) FROM performance_schema.replication_applier_status_by_worker WHERE LAST_ERROR_NUMBER <> 0 LIMIT 1")
		if n, msg, ok := strings.Cut(out, " "); ok && n == fmt.Sprint(code) {
			return msg
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s applier did not stop on %d: %s", r.name, code, mkNativeApplierState(r))
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func mkNativeApplierState(s *launcherNativeServer) string {
	io, _ := s.trySQL("SELECT CONCAT(SERVICE_STATE, ' ', LAST_ERROR_NUMBER, ' ', LAST_ERROR_MESSAGE) FROM performance_schema.replication_connection_status")
	sqlThread, _ := s.trySQL("SELECT CONCAT(SERVICE_STATE, ' ', LAST_ERROR_NUMBER, ' ', LAST_ERROR_MESSAGE) FROM performance_schema.replication_applier_status_by_worker")
	return "io=[" + io + "] sql=[" + sqlThread + "]"
}

// hostDSN is root's DSN for the server's published port. The port
// changes with every new container.
func (s *launcherNativeServer) hostDSN() string {
	t := s.env.t
	t.Helper()
	if !s.env.publish {
		t.Fatal("hostDSN needs launcherNativeEnv.publish")
	}
	out, err := exec.Command(s.env.docker, "port", s.name, "3306/tcp").CombinedOutput()
	if err != nil {
		t.Fatalf("docker port %s: %v %s", s.name, err, out)
	}
	addr := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	return fmt.Sprintf("root:%s@tcp(%s)/", launcherNativeRootPassword, addr)
}

// mkNativeEvidence reads the evidence with the production reader.
func mkNativeEvidence(s *launcherNativeServer) mysql.InnoDBMasterKeyEvidence {
	t := s.env.t
	t.Helper()
	db, err := sql.Open("mysql", s.hostDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ev, err := mysql.ReadInnoDBMasterKeyEvidence(ctx, db)
	if err != nil {
		t.Fatalf("%s: ReadInnoDBMasterKeyEvidence: %v", s.name, err)
	}
	t.Logf("%s evidence %+v keyring [%s]", s.name, ev, s.keyringKeys())
	return ev
}

// mkNativeEnsureFollowerKey calls the production
// EnsureFollowerInnoDBMasterKey through a checker on the server.
func mkNativeEnsureFollowerKey(s *launcherNativeServer) (mysql.FollowerMasterKeyResult, error) {
	t := s.env.t
	t.Helper()
	c, err := mysql.NewChecker(s.hostDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ensurer, ok := c.(interface {
		EnsureFollowerInnoDBMasterKey(context.Context) (mysql.FollowerMasterKeyResult, error)
	})
	if !ok {
		t.Fatal("the checker does not implement EnsureFollowerInnoDBMasterKey")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	res, err := ensurer.EnsureFollowerInnoDBMasterKey(ctx)
	t.Logf("%s EnsureFollowerInnoDBMasterKey = %+v, %v", s.name, res, err)
	return res, err
}

// mkNativeRestoreOwedFence drives the production RestoreFollowerFence
// against a session that lowered super_read_only and is still open (the
// case an owed fence guards against): it must KILL that session, see it
// leave PROCESSLIST, and leave super_read_only ON.
func mkNativeRestoreOwedFence(s *launcherNativeServer, serverUUID string) {
	t := s.env.t
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	db, err := sql.Open("mysql", s.hostDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	lowering, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lowering.Close()
	var id uint64
	if err := lowering.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
		t.Fatal(err)
	}
	if _, err := lowering.ExecContext(ctx, "SET GLOBAL super_read_only = 0"); err != nil {
		t.Fatal(err)
	}
	c, err := mysql.NewChecker(s.hostDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	restorer, ok := c.(interface {
		RestoreFollowerFence(context.Context, string, uint64) error
	})
	if !ok {
		t.Fatal("the checker does not implement RestoreFollowerFence")
	}
	if err := restorer.RestoreFollowerFence(ctx, serverUUID, id); err != nil {
		t.Fatalf("RestoreFollowerFence: %v", err)
	}
	if got := s.sql(fmt.Sprintf("SELECT CONCAT(@@global.super_read_only, (SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = %d))", id)); got != "10" {
		t.Fatalf("after RestoreFollowerFence: super_read_only and the lowering session's PROCESSLIST rows = %s, want 1 and 0", got)
	}
}

// mkNativeKeyringFile is the keyring file's bytes: what the sidecar
// escrows and the operator seals.
func mkNativeKeyringFile(s *launcherNativeServer) []byte {
	t := s.env.t
	t.Helper()
	out, err := exec.Command(s.env.docker, "exec", s.name, "cat", s.env.fg.Spec.KeyringDataFilePath()).Output()
	if err != nil {
		t.Fatalf("read the keyring of %s: %v", s.name, err)
	}
	return out
}

// mkNativeFileAgrees asserts that the verdict the sidecar computes from
// the keyring file (InnoDBMasterKeyUsable) is the server's own.
func mkNativeFileAgrees(s *launcherNativeServer, ev mysql.InnoDBMasterKeyEvidence) {
	t := s.env.t
	t.Helper()
	usable, known := mysql.InnoDBMasterKeyUsable(mkNativeKeyringFile(s), ev.ServerUUID, ev.EncryptionInUse)
	if !known || usable != ev.Usable() {
		t.Fatalf("%s: InnoDBMasterKeyUsable(file) = %v (known %v), the server says %v (%+v)", s.name, usable, known, ev.Usable(), ev)
	}
}

// mkNativeFixtureMeta describes a captured keyring document
// (internal/mysql/testdata/innodb-master-key/<name>.keyring).
type mkNativeFixtureMeta struct {
	ServerUUID         string `json:"serverUUID"`
	PreviousServerUUID string `json:"previousServerUUID,omitempty"`
	EncryptionInUse    bool   `json:"encryptionInUse"`
	Usable             bool   `json:"usable"`
}

// mkNativeFixture writes the server's keyring document and what the
// server said about it, with BLOODRAVEN_UPDATE_KEYRING_FIXTURES=1.
func mkNativeFixture(s *launcherNativeServer, name, previous string, ev mysql.InnoDBMasterKeyEvidence) {
	t := s.env.t
	t.Helper()
	if os.Getenv("BLOODRAVEN_UPDATE_KEYRING_FIXTURES") != "1" {
		return
	}
	dir := filepath.Join("..", "mysql", "testdata", "innodb-master-key")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	meta, err := json.MarshalIndent(mkNativeFixtureMeta{
		ServerUUID: ev.ServerUUID, PreviousServerUUID: previous,
		EncryptionInUse: ev.EncryptionInUse, Usable: ev.Usable(),
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".keyring"), mkNativeKeyringFile(s), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".json"), append(meta, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote fixture %s", name)
}
