package controller

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// TestMySQLLauncherNative is opt-in (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker;
// CI job test-pitr-native). It starts two servers of the default MySQL
// image through the launcher mysqlLauncher renders, the way the kubelet
// starts the mysql container (Command replaces the image ENTRYPOINT, Args
// its CMD, the data directory is a volume that outlives the container),
// and drives the recipient through every state the server_uuid rotation
// has to tell apart:
//
//   - first boot of an empty volume (the image's initialization runs);
//   - an ordinary restart (server_uuid unchanged);
//   - an in-place CLONE INSTANCE and the restart that installs it (a new
//     server_uuid, the donor's data and GTID state, replication from the
//     donor with SOURCE_AUTO_POSITION, and the first transaction the
//     recipient commits afterwards is <new uuid>:1, not the next number
//     of the uuid whose history the clone discarded);
//   - an ordinary restart after the clone, with the clone's status files
//     still in #clone (unchanged);
//   - a clone killed mid-copy and the restart that rolls it back
//     (unchanged, by the launcher's own log line);
//   - two more clones in a row (a new server_uuid each time);
//   - the donor (unchanged throughout).
//
// It also asserts the files MySQL leaves in #clone between a clone and its
// restart, because the launcher's rule reads them and their names are
// MySQL-internal: an upstream change fails here with the file listing,
// not as a silently disabled rotation.
//
// Three renderings run it: the image default (the launcher runs as root
// and the entrypoint drops to mysql), a pod pinned to the mysql uid by
// spec.containerSecurityContext with every capability dropped (the
// launcher runs as that uid), and
// spec.encryptionAtRest with the rendered my.cnf, keyring component files
// and keyring-init script (every table, the redo and undo logs and the
// binary log encrypted). The encrypted run goes on to the keyring states
// (runSealed): a recloned site sealed again, and a clone that a sealed pod
// finds staged, where the launcher must not rotate. A fourth rendering is
// encryption at rest with coverage.binaryLog off: there a new server_uuid
// needs no new key, so the sealed pod does rotate, unless a persisted
// binlog_encryption says the binary log is encrypted after all. The last two
// renderings are spec.idAssignment: Platform, without and with encryption at
// rest, run as OpenShift's restricted-v2 SCC runs them: a uid the image does
// not know, group 0, no capabilities, so the launcher cannot write into the
// image and uses its emptyDir (encryptionMysqlLauncherPlatformIDs).
func TestMySQLLauncherNative(t *testing.T) {
	if os.Getenv("BLOODRAVEN_MYSQL_NATIVE_TEST") != "1" {
		t.Skip("opt-in native MySQL launcher test (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	image := os.Getenv("BLOODRAVEN_MYSQL_NATIVE_IMAGE")
	if image == "" {
		image = defaultMySQLImage
	}
	encrypted := newTestFG()
	encrypted.Spec.EncryptionAtRest = &v1beta1.EncryptionAtRestSpec{Enabled: true}
	binlogOff := false
	encryptedNoBinlog := newTestFG()
	encryptedNoBinlog.Spec.EncryptionAtRest = &v1beta1.EncryptionAtRestSpec{Enabled: true,
		Coverage: &v1beta1.EncryptionCoverageSpec{BinaryLog: &binlogOff}}
	for _, tc := range []struct {
		name string
		user string // docker --user; "" keeps the image default (root)
		fg   *v1beta1.MysqlFailoverGroup
	}{
		{name: "image default user", fg: newTestFG()},
		{name: "runAsUser mysql", user: fmt.Sprintf("%d:%d", mysqlDataUID, mysqlDataGID), fg: newTestFG()},
		{name: "encryption at rest", fg: encrypted},
		{name: "encryption at rest, binary log not encrypted", fg: encryptedNoBinlog},
		// spec.idAssignment: Platform as OpenShift's restricted-v2 SCC
		// runs it: a uid from the namespace's range that the image does
		// not know, group 0, every capability dropped.
		{name: "platform-assigned uid", user: launcherNativePlatformUser, fg: platformAssignsIDs(newTestFG())},
		{name: "platform-assigned uid, encryption at rest", user: launcherNativePlatformUser, fg: platformAssignsIDs(encrypted.DeepCopy())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newLauncherNativeEnv(t, docker, image, tc.user, tc.fg)
			env.run()
		})
	}
}

const (
	launcherNativeRootPassword = "launcher-native-root"
	launcherNativeReplPassword = "launcher-native-repl"
	// launcherNativePlatformUser is a uid of the kind OpenShift assigns
	// (the start of a namespace's range), with group 0.
	launcherNativePlatformUser = "1000680000:0"
)

func platformAssignsIDs(fg *v1beta1.MysqlFailoverGroup) *v1beta1.MysqlFailoverGroup {
	fg.Spec.IDAssignment = v1beta1.IDAssignmentPlatform
	return fg
}

type launcherNativeEnv struct {
	t       *testing.T
	docker  string
	image   string
	user    string
	fg      *v1beta1.MysqlFailoverGroup
	network string
	// publish publishes each server's 3306 on a random 127.0.0.1 port, for
	// tests that drive the production Go code over a real connection
	// (launcherNativeServer.hostDSN).
	publish bool
}

type launcherNativeServer struct {
	env      *launcherNativeEnv
	name     string // container name and network alias
	volume   string
	serverID uint32
	// Encryption only: the keyring volume, and the host directories
	// mounted as conf.d and as the launcher's keyring component source.
	// runtimeVolume is the mysqlRuntimeVolumeName emptyDir of
	// spec.idAssignment: Platform.
	keyringVolume string
	runtimeVolume string
	conf          string
	keyringSrc    string
}

func newLauncherNativeEnv(t *testing.T, docker, image, user string, fg *v1beta1.MysqlFailoverGroup) *launcherNativeEnv {
	t.Helper()
	env := &launcherNativeEnv{t: t, docker: docker, image: image, user: user, fg: fg,
		network: fmt.Sprintf("bloodraven-launcher-native-%d", time.Now().UnixNano())}
	if out, err := exec.Command(docker, "network", "create", env.network).CombinedOutput(); err != nil {
		t.Fatalf("create network: %v %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command(docker, "network", "rm", env.network).Run() })
	return env
}

// start runs a server the way the kubelet runs the mysql container of the
// group (without TLS): mysqlLauncher's Command as the entrypoint and its
// Args as the command, over a fresh named volume. With encryption it also
// gets what the pod's volumes and init containers provide: the rendered
// my.cnf, the keyring component sources and a keyring volume prepared by
// the keyring-init script.
func (e *launcherNativeEnv) start(role string, serverID uint32) *launcherNativeServer {
	e.t.Helper()
	s := &launcherNativeServer{env: e, name: e.network + "-" + role, volume: e.network + "-" + role, serverID: serverID}
	volumes := []string{s.volume}
	if e.fg.Spec.EncryptionEnabled() {
		kr := e.fg.Spec.EffectiveKeyring()
		s.keyringVolume = s.volume + "-keyring"
		volumes = append(volumes, s.keyringVolume)
		// The mounted directories and files must be readable by the
		// container's users, whatever the host's umask is.
		host := e.t.TempDir()
		s.conf = filepath.Join(host, "conf")
		s.keyringSrc = filepath.Join(host, "keyring-src")
		for _, dir := range []string{s.conf, s.keyringSrc} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				e.t.Fatal(err)
			}
			if err := os.Chmod(dir, 0o755); err != nil {
				e.t.Fatal(err)
			}
		}
		s.writeMounted(s.conf, "bloodraven.cnf", generateMyCnf(e.fg, false, e.fg.Spec.Sites[0]))
		emptyDirs := []string{s.keyringVolume}
		if e.fg.Spec.PlatformAssignsIDs() {
			s.runtimeVolume = s.volume + "-runtime"
			volumes = append(volumes, s.runtimeVolume)
			emptyDirs = append(emptyDirs, s.runtimeVolume)
		}
		if e.user != "" {
			// A Docker volume over a path the image lacks is created
			// root-owned 0755; the kubelet creates an emptyDir 0777.
			for _, v := range emptyDirs {
				if out, err := exec.Command(e.docker, "run", "--rm", "--network", "none", "-v", v+":/emptydir",
					"--entrypoint", "chmod", e.image, "0777", "/emptydir").CombinedOutput(); err != nil {
					e.t.Fatalf("prepare %s as an emptyDir: %v %s", v, err, out)
				}
			}
		}
		// keyring-init, as the init container runs it for an unsealed
		// site with no escrowed keyring yet: with the pod's user.
		initRun := []string{"run", "--rm", "--network", "none", "-v", s.keyringVolume + ":" + kr.DataFileDir}
		if e.user != "" {
			initRun = append(initRun, "--user", e.user, "--cap-drop", "ALL", "--security-opt", "no-new-privileges")
		}
		initRun = append(initRun, "--entrypoint", "sh", e.image, "-c", keyringInitScript(false), "keyring-init", e.fg.Spec.KeyringDataFilePath(), kr.DataFileDir, "/nonexistent")
		if out, err := exec.Command(e.docker, initRun...).CombinedOutput(); err != nil {
			e.t.Fatalf("keyring-init for %s: %v %s", s.name, err, out)
		}
	}
	e.t.Cleanup(func() {
		_ = exec.Command(e.docker, "rm", "-f", "-v", s.name).Run()
		for _, v := range volumes {
			_ = exec.Command(e.docker, "volume", "rm", "-f", v).Run()
		}
	})
	s.runContainer(false)
	return s
}

func (s *launcherNativeServer) writeMounted(dir, name, content string) {
	s.env.t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		s.env.t.Fatal(err)
	}
	if err := os.Chmod(p, 0o644); err != nil {
		s.env.t.Fatal(err)
	}
}

// runContainer creates and starts the server's container on its volumes.
// sealed (encryption only) is the rendering of a site whose keyring is
// escrowed: the component config says read_only and the keyring volume is
// mounted read-only, as the Secret that holds a sealed keyring is.
func (s *launcherNativeServer) runContainer(sealed bool) {
	s.env.t.Helper()
	s.runContainerKeyring(sealed, sealed)
}

// runContainerKeyring is runContainer with the two halves of the sealed
// rendering chosen apart: configReadOnly is the component config's
// "read_only", mountReadOnly the keyring volume's mount. The operator
// never renders them apart; runSealed does, to pin which of the two stops
// mysqld from writing the keyring.
func (s *launcherNativeServer) runContainerKeyring(configReadOnly, mountReadOnly bool) {
	e := s.env
	e.t.Helper()
	command, args := mysqlLauncher(e.fg, mysqlServerArgs(s.serverID, false))
	run := []string{"run", "-d", "--name", s.name, "--network", e.network,
		"-v", s.volume + ":" + mysqlDataDir, "-e", "MYSQL_ROOT_PASSWORD=" + launcherNativeRootPassword,
		// The test's root logs in over TCP; the Docker Official Image
		// creates root@'%' by default, Oracle's image only on request.
		"-e", "MYSQL_ROOT_HOST=%", "-e", "TZ=UTC"}
	if e.publish {
		run = append(run, "-p", "127.0.0.1::3306")
	}
	if e.user != "" {
		// The hardened rendering the docs give for the image: a non-root
		// user, no capabilities, no privilege escalation.
		run = append(run, "--user", e.user, "--cap-drop", "ALL", "--security-opt", "no-new-privileges")
	}
	if e.fg.Spec.EncryptionEnabled() {
		for name, content := range keyringConfigMapData(e.fg, configReadOnly) {
			s.writeMounted(s.keyringSrc, name, content)
		}
		keyringMount := s.keyringVolume + ":" + e.fg.Spec.EffectiveKeyring().DataFileDir
		if mountReadOnly {
			keyringMount += ":ro"
		}
		run = append(run,
			"-v", s.conf+":/etc/mysql/conf.d:ro",
			"-v", s.keyringSrc+":"+keyringComponentSrcMount+":ro",
			"-v", keyringMount)
		if s.runtimeVolume != "" {
			run = append(run, "-v", s.runtimeVolume+":"+mysqlRuntimeMountPath)
		}
	}
	run = append(run, "--entrypoint", command[0], e.image)
	run = append(run, command[1:]...)
	run = append(run, args...)
	if out, err := exec.Command(e.docker, run...).CombinedOutput(); err != nil {
		e.t.Fatalf("start %s: %v %s", s.name, err, out)
	}
}

// recreate replaces the server's container with a new one on the same
// volumes, as a pod roll does (sealing and unsealing a site roll its pod),
// and returns the server_uuid it comes up with. The new container's log
// starts empty.
func (s *launcherNativeServer) recreate(sealed bool) string {
	s.env.t.Helper()
	return s.recreateKeyring(sealed, sealed)
}

// recreateKeyring is recreate over runContainerKeyring.
func (s *launcherNativeServer) recreateKeyring(configReadOnly, mountReadOnly bool) string {
	s.env.t.Helper()
	if s.running() {
		if out, err := exec.Command(s.env.docker, "stop", "-t", "60", s.name).CombinedOutput(); err != nil {
			s.env.t.Fatalf("stop %s: %v %s", s.name, err, out)
		}
	}
	if out, err := exec.Command(s.env.docker, "rm", "-f", s.name).CombinedOutput(); err != nil {
		s.env.t.Fatalf("remove %s: %v %s", s.name, err, out)
	}
	s.runContainerKeyring(configReadOnly, mountReadOnly)
	return s.waitUp()
}

// keyringKeys are the IDs of the keys in the server's keyring, sorted.
func (s *launcherNativeServer) keyringKeys() string {
	s.env.t.Helper()
	return s.sql("SELECT IFNULL(GROUP_CONCAT(KEY_ID ORDER BY KEY_ID), '') FROM performance_schema.keyring_keys")
}

// keyringReadOnlyStatus is the component's Read_only status ("Yes"/"No").
func (s *launcherNativeServer) keyringReadOnlyStatus() string {
	s.env.t.Helper()
	return s.sql("SELECT STATUS_VALUE FROM performance_schema.keyring_component_status WHERE STATUS_KEY = 'Read_only'")
}

// rotateInnoDBMasterKey asks the server for a new InnoDB master key, which
// it must store in the keyring, and returns the statement's error output
// ("" when it succeeded).
func (s *launcherNativeServer) rotateInnoDBMasterKey() string {
	s.env.t.Helper()
	out, err := s.trySQL("SET GLOBAL read_only = 0; SET SESSION sql_log_bin = 0; ALTER INSTANCE ROTATE INNODB MASTER KEY")
	s.sql("SET GLOBAL read_only = 1")
	if err == nil {
		return ""
	}
	return out
}

// trySQL runs q as root over TCP. The image's first-boot initialization
// runs a temporary server on the socket only, so a TCP answer is the real
// server's.
func (s *launcherNativeServer) trySQL(q string) (string, error) {
	out, err := exec.Command(s.env.docker, "exec", "-e", "MYSQL_PWD="+launcherNativeRootPassword, s.name,
		"mysql", "-uroot", "-h127.0.0.1", "-P3306", "-N", "-B", "-e", q).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (s *launcherNativeServer) sql(q string) string {
	s.env.t.Helper()
	out, err := s.trySQL(q)
	if err != nil {
		s.env.t.Fatalf("%s: %s: %v %s", s.name, q, err, out)
	}
	return out
}

// gtidExecuted is @@global.gtid_executed on one line (the server separates
// uuids with a newline, which mysql --batch prints as the two characters
// \n).
func (s *launcherNativeServer) gtidExecuted() string {
	s.env.t.Helper()
	return strings.NewReplacer(`\n`, "", "\n", "").Replace(s.sql("SELECT @@global.gtid_executed"))
}

func (s *launcherNativeServer) running() bool {
	out, err := exec.Command(s.env.docker, "inspect", "-f", "{{.State.Running}}", s.name).CombinedOutput()
	return err == nil && strings.TrimSpace(string(out)) == "true"
}

func (s *launcherNativeServer) logs() string {
	out, _ := exec.Command(s.env.docker, "logs", s.name).CombinedOutput()
	return string(out)
}

// launcherLines are the lines the launcher itself logged, over every start
// of the container.
func (s *launcherNativeServer) launcherLines() []string {
	var lines []string
	for _, line := range strings.Split(s.logs(), "\n") {
		if strings.HasPrefix(line, mysqlLauncherLogPrefix) {
			lines = append(lines, line)
		}
	}
	return lines
}

func (s *launcherNativeServer) launcherLineCount(substr string) int {
	n := 0
	for _, line := range s.launcherLines() {
		if strings.Contains(line, substr) {
			n++
		}
	}
	return n
}

// waitUp waits for the server to answer over TCP and returns its
// server_uuid.
func (s *launcherNativeServer) waitUp() string {
	s.env.t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for {
		out, err := s.trySQL("SELECT @@global.server_uuid")
		if err == nil && len(out) == 36 {
			return out
		}
		if !s.running() {
			s.env.t.Fatalf("%s exited instead of starting:\n%s", s.name, tailLines(s.logs(), 40))
		}
		if time.Now().After(deadline) {
			s.env.t.Fatalf("%s did not start: %v %s\n%s", s.name, err, out, tailLines(s.logs(), 40))
		}
		time.Sleep(time.Second)
	}
}

func (s *launcherNativeServer) waitExited() {
	s.env.t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for s.running() {
		if time.Now().After(deadline) {
			s.env.t.Fatalf("%s is still running:\n%s", s.name, tailLines(s.logs(), 40))
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// restart is an ordinary restart: a clean shutdown, then the same
// container started again.
func (s *launcherNativeServer) restart() string {
	s.env.t.Helper()
	if out, err := exec.Command(s.env.docker, "restart", "-t", "60", s.name).CombinedOutput(); err != nil {
		s.env.t.Fatalf("restart %s: %v %s", s.name, err, out)
	}
	return s.waitUp()
}

// startAgain starts the exited container again, as the kubelet restarts a
// container whose mysqld exited: same command, same volume, no init
// containers.
func (s *launcherNativeServer) startAgain() string {
	s.env.t.Helper()
	if out, err := exec.Command(s.env.docker, "start", s.name).CombinedOutput(); err != nil {
		s.env.t.Fatalf("start %s: %v %s", s.name, err, out)
	}
	return s.waitUp()
}

// cloneFiles lists <datadir>/#clone through a helper container, so it
// works while the server's container is stopped.
func (s *launcherNativeServer) cloneFiles() map[string]bool {
	s.env.t.Helper()
	out, err := exec.Command(s.env.docker, "run", "--rm", "--network", "none", "-v", s.volume+":/d:ro",
		"--entrypoint", "/bin/bash", s.env.image, "-c", `ls -A "/d/`+mysqlCloneDir+`" 2>/dev/null || true`).CombinedOutput()
	if err != nil {
		s.env.t.Fatalf("list %s/%s: %v %s", s.name, mysqlCloneDir, err, out)
	}
	files := map[string]bool{}
	for _, f := range strings.Fields(string(out)) {
		files[f] = true
	}
	return files
}

// autoCnfUUID is the server-uuid in the volume's auto.cnf.
func (s *launcherNativeServer) autoCnfUUID() string {
	s.env.t.Helper()
	out, err := exec.Command(s.env.docker, "exec", s.name, "cat", mysqlDataDir+"/auto.cnf").CombinedOutput()
	if err != nil {
		s.env.t.Fatalf("read %s auto.cnf: %v %s", s.name, err, out)
	}
	for _, line := range strings.Split(string(out), "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "server-uuid="); ok {
			return v
		}
	}
	s.env.t.Fatalf("%s auto.cnf has no server-uuid:\n%s", s.name, out)
	return ""
}

// cloneStatement is the CLONE INSTANCE the operator issues (bootstrap.go).
func (e *launcherNativeEnv) cloneStatement(donor *launcherNativeServer) string {
	return fmt.Sprintf("CLONE INSTANCE FROM 'repl'@'%s':3306 IDENTIFIED BY '%s'", donor.name, launcherNativeReplPassword)
}

// prepareClone is what BootstrapReplica does on the recipient before the
// statement: lift super_read_only (read_only stays ON) and name the donor.
// mibPerSecond throttles the copy; 0 does not.
func (s *launcherNativeServer) prepareClone(donor *launcherNativeServer, mibPerSecond int) {
	s.env.t.Helper()
	s.sql(fmt.Sprintf("SET GLOBAL super_read_only = 0; SET GLOBAL clone_valid_donor_list = '%s:3306'; SET GLOBAL clone_max_data_bandwidth = %d; SET GLOBAL clone_max_network_bandwidth = %d",
		donor.name, mibPerSecond, mibPerSecond))
}

// clone runs an in-place clone of donor on s to completion and waits for
// mysqld to exit. With no supervisor in the container (the Docker Official
// Image) the clone ends in error 3707 and a shutdown, which
// isCloneConnectionDrop treats as the expected end of a clone. An image
// whose entrypoint declares one (Oracle's sets MYSQLD_PARENT_PID) returns
// from the statement and mysqld exits to be restarted. Either way the
// container stops and the kubelet starts it again.
func (s *launcherNativeServer) clone(donor *launcherNativeServer) {
	s.env.t.Helper()
	s.prepareClone(donor, 0)
	if out, err := s.trySQL(s.env.cloneStatement(donor)); err != nil && !isCloneConnectionDrop(fmt.Errorf("%s", out)) {
		s.env.t.Fatalf("%s: CLONE INSTANCE failed: %v %s", s.name, err, out)
	}
	s.waitExited()
}

func (s *launcherNativeServer) killClone(donor *launcherNativeServer) {
	e := s.env
	t := e.t
	t.Helper()
	// Give the clone 256 MiB of payload so both rollback markers stay
	// observable well past the poll deadline at 1 MiB/s. MySQL can exceed
	// that rate with multiple threads. The fixture stays out of the binlog
	// and is dropped before the subsequent clones.
	donor.sql(`SET SESSION sql_log_bin = 0;
CREATE TABLE app.clone_filler (id INT AUTO_INCREMENT PRIMARY KEY, pad VARBINARY(1024) NOT NULL) ENGINE=InnoDB;
INSERT INTO app.clone_filler (pad)
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 512)
SELECT RANDOM_BYTES(1024) FROM seq a CROSS JOIN seq b`)
	s.prepareClone(donor, 1)
	s.sql("SET GLOBAL clone_max_concurrency = 1")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	type cloneResult struct {
		output  string
		err     error
		elapsed time.Duration
	}
	cloneDone := make(chan cloneResult, 1)
	started := time.Now()
	go func() {
		out, err := s.trySQL(e.cloneStatement(donor))
		cloneDone <- cloneResult{output: out, err: err, elapsed: time.Since(started)}
	}()

	probe := fmt.Sprintf(`test -e "%[1]s/%[2]s/%[3]s" && test -e "%[1]s/%[2]s/%[4]s"`, mysqlDataDir, mysqlCloneDir, mysqlCloneReplaceFiles, mysqlCloneStatusError)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	polls := 0
	for {
		polls++
		if exec.CommandContext(ctx, e.docker, "exec", s.name, "/bin/bash", "-c", probe).Run() == nil {
			break
		}
		select {
		case result := <-cloneDone:
			t.Fatalf("clone ended after %s and %d polls before it could be killed: %v %s (%s holds %v)",
				result.elapsed, polls, result.err, result.output, mysqlCloneDir, s.cloneFiles())
		case <-ctx.Done():
			t.Fatalf("after %s and %d polls, the running clone never showed %s and %s in %s: %v",
				time.Since(started), polls, mysqlCloneReplaceFiles, mysqlCloneStatusError, mysqlCloneDir, s.cloneFiles())
		case <-ticker.C:
		}
	}
	if out, err := exec.CommandContext(ctx, e.docker, "kill", s.name).CombinedOutput(); err != nil {
		t.Fatalf("kill %s after %s and %d polls: %v %s", s.name, time.Since(started), polls, err, out)
	}
	select {
	case result := <-cloneDone:
		t.Logf("clone interrupted after %s and %d marker polls", result.elapsed, polls)
	case <-ctx.Done():
		t.Fatalf("clone client still running after %s and %d polls: %v", time.Since(started), polls, ctx.Err())
	}
	s.waitExited()
	donor.sql("SET SESSION sql_log_bin = 0; DROP TABLE app.clone_filler")
}

func tailLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

func (e *launcherNativeEnv) run() {
	t := e.t
	donor := e.start("donor", 1)
	recipient := e.start("recipient", 2)

	// First boot of an empty volume: the launcher finds nothing staged and
	// the image entrypoint initializes the data directory. The root login
	// with MYSQL_ROOT_PASSWORD proves the entrypoint's init ran.
	donorUUID := donor.waitUp()
	uuid0 := recipient.waitUp()
	if lines := recipient.launcherLines(); len(lines) != 0 {
		t.Fatalf("the launcher logged on the first boot of an empty volume: %q", lines)
	}
	if got := recipient.autoCnfUUID(); got != uuid0 {
		t.Fatalf("auto.cnf has %s, the server reports %s", got, uuid0)
	}
	if ro := recipient.sql("SELECT @@global.read_only"); ro != "1" {
		t.Fatalf("recipient read_only = %s after first boot, want 1 (the rendered --read-only=ON)", ro)
	}

	encrypted := e.fg.Spec.EncryptionEnabled()
	if encrypted {
		for _, s := range []*launcherNativeServer{donor, recipient} {
			if got := s.sql("SELECT STATUS_VALUE FROM performance_schema.keyring_component_status WHERE STATUS_KEY = 'Component_status'"); got != "Active" {
				t.Fatalf("%s: keyring component status = %q, want Active (the launcher's encryption steps)", s.name, got)
			}
			want := "1110"
			if e.binlogEncrypted() {
				want = "1111"
			}
			if got := s.sql("SELECT CONCAT(@@global.default_table_encryption, @@global.innodb_redo_log_encrypt, @@global.innodb_undo_log_encrypt, @@global.binlog_encryption)"); got != want {
				t.Fatalf("%s: encryption settings (tables, redo, undo, binlog) = %q, want %q (the rendered my.cnf)", s.name, got, want)
			}
		}
	}

	// An ordinary restart keeps the identity.
	if got := recipient.restart(); got != uuid0 {
		t.Fatalf("server_uuid changed across an ordinary restart: %s -> %s", uuid0, got)
	}

	// The recipient is an old primary: it committed transactions under its
	// own uuid, of which the donor received only :1-3.
	recipient.sql("SET GLOBAL read_only = 0; CREATE DATABASE old_primary; CREATE TABLE old_primary.t (id INT PRIMARY KEY); INSERT INTO old_primary.t VALUES (1), (2); SET GLOBAL read_only = 1")
	donor.sql("SET GLOBAL read_only = 0")
	donor.sql(fmt.Sprintf("CREATE USER 'repl'@'%%' IDENTIFIED BY '%s'; GRANT REPLICATION SLAVE, BACKUP_ADMIN, CLONE_ADMIN ON *.* TO 'repl'@'%%'", launcherNativeReplPassword))
	donor.sql("CREATE DATABASE app; CREATE TABLE app.t (id INT PRIMARY KEY); INSERT INTO app.t VALUES (1), (2), (3)")
	for i := 1; i <= 3; i++ {
		donor.sql(fmt.Sprintf("SET GTID_NEXT = '%s:%d'; BEGIN; COMMIT; SET GTID_NEXT = 'AUTOMATIC'", uuid0, i))
	}
	if encrypted {
		if got := donor.sql("SELECT CREATE_OPTIONS FROM information_schema.tables WHERE table_schema = 'app' AND table_name = 't'"); !strings.Contains(got, "ENCRYPTION='Y'") {
			t.Fatalf("app.t on the donor has options %q, want ENCRYPTION='Y'", got)
		}
	}
	before := recipient.gtidExecuted()
	if !strings.Contains(before, uuid0+":1-") {
		t.Fatalf("recipient gtid_executed = %s, want its own history under %s", before, uuid0)
	}

	// Clone 1. Between the clone and the restart the data directory holds
	// the staged clone: the state the launcher's rule reads.
	recipient.clone(donor)
	staged := recipient.cloneFiles()
	if !staged[mysqlCloneReplaceFiles] || staged[mysqlCloneStatusError] || staged[mysqlCloneStatusInProgress] {
		t.Fatalf("after a finished clone %s holds %v; want %s without %s or %s (the launcher's evidence of a clone to install)",
			mysqlCloneDir, staged, mysqlCloneReplaceFiles, mysqlCloneStatusError, mysqlCloneStatusInProgress)
	}
	uuid1 := recipient.startAgain()
	if uuid1 == uuid0 || uuid1 == donorUUID {
		t.Fatalf("server_uuid after the clone = %s; want a new one (before: %s, donor: %s)\n%s", uuid1, uuid0, donorUUID, tailLines(recipient.logs(), 40))
	}
	if got := recipient.autoCnfUUID(); got != uuid1 {
		t.Fatalf("auto.cnf has %s, the server reports %s", got, uuid1)
	}
	if n := recipient.launcherLineCount("removed auto.cnf"); n != 1 {
		t.Fatalf("launcher rotation lines = %d, want 1: %q", n, recipient.launcherLines())
	}
	if n := recipient.launcherLineCount("previous: " + uuid0); n != 1 {
		t.Fatalf("the rotation line does not name the previous server_uuid %s: %q", uuid0, recipient.launcherLines())
	}
	if st := recipient.sql("SELECT STATE FROM performance_schema.clone_status"); st != "Completed" {
		t.Fatalf("clone_status = %q, want Completed", st)
	}
	if after := recipient.cloneFiles(); after[mysqlCloneReplaceFiles] {
		t.Fatalf("%s survived the start that installed the clone: %v", mysqlCloneReplaceFiles, after)
	}
	// The donor's data and GTID state, none of the recipient's own.
	donorGtid := donor.gtidExecuted()
	if got := recipient.gtidExecuted(); got != donorGtid {
		t.Fatalf("recipient gtid_executed after the clone = %s, want the donor's %s", got, donorGtid)
	}
	if got := recipient.sql("SELECT GROUP_CONCAT(id ORDER BY id) FROM app.t"); got != "1,2,3" {
		t.Fatalf("app.t on the recipient = %q, want 1,2,3", got)
	}
	if got := recipient.sql("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = 'old_primary'"); got != "0" {
		t.Fatalf("the recipient's own schema survived the clone")
	}
	if ro := recipient.sql("SELECT @@global.read_only"); ro != "1" {
		t.Fatalf("recipient read_only = %s after the clone, want 1", ro)
	}

	// Replication from the donor with auto-position, as SetupReplication
	// configures it.
	recipient.sql(fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST = '%s', SOURCE_PORT = 3306, SOURCE_USER = 'repl', SOURCE_PASSWORD = '%s', SOURCE_AUTO_POSITION = 1, GET_SOURCE_PUBLIC_KEY = 1; START REPLICA",
		donor.name, launcherNativeReplPassword))
	donor.sql("INSERT INTO app.t VALUES (4)")
	deadline := time.Now().Add(time.Minute)
	for recipient.sql("SELECT GROUP_CONCAT(id ORDER BY id) FROM app.t") != "1,2,3,4" {
		if time.Now().After(deadline) {
			t.Fatalf("the recloned recipient did not replicate from the donor:\n%s", recipient.sql("SHOW REPLICA STATUS\\G"))
		}
		time.Sleep(time.Second)
	}

	// Promoted, the recipient numbers its transactions under the new
	// uuid from 1. Without the rotation this INSERT would be <uuid0>:4, a
	// GTID the old primary had already used for another transaction.
	recipient.sql("STOP REPLICA; RESET REPLICA ALL; SET GLOBAL read_only = 0; INSERT INTO app.t VALUES (100); SET GLOBAL read_only = 1")
	promoted := recipient.gtidExecuted()
	if !gtidSetHas(promoted, uuid1, "1") {
		t.Fatalf("gtid_executed after the recloned server's first transaction = %s, want %s:1", promoted, uuid1)
	}
	if !gtidSetHas(promoted, uuid0, "1-3") {
		t.Fatalf("gtid_executed = %s: the old uuid %s must still end at 3 (a reissued GTID would extend it)", promoted, uuid0)
	}

	if encrypted {
		// The recipient's keyring holds the donor's keys, under the
		// donor's server_uuid, and now serves a server with a third one:
		// new encrypted tables and a master key rotation must work.
		recipient.sql("SET GLOBAL read_only = 0; CREATE TABLE app.after_clone (id INT PRIMARY KEY); INSERT INTO app.after_clone VALUES (1); ALTER INSTANCE ROTATE INNODB MASTER KEY; SET GLOBAL read_only = 1")
		if got := recipient.sql("SELECT CREATE_OPTIONS FROM information_schema.tables WHERE table_schema = 'app' AND table_name = 'after_clone'"); !strings.Contains(got, "ENCRYPTION='Y'") {
			t.Fatalf("a table created after the clone has options %q, want ENCRYPTION='Y'", got)
		}
	}

	// An ordinary restart after the clone: MySQL's clone status files are
	// still there and do not rotate again.
	if got := recipient.restart(); got != uuid1 {
		t.Fatalf("server_uuid changed across an ordinary restart after a clone: %s -> %s", uuid1, got)
	}
	if left := recipient.cloneFiles(); len(left) == 0 {
		t.Fatalf("%s is empty after the clone; the test expects MySQL to keep its status files there", mysqlCloneDir)
	}
	if n := recipient.launcherLineCount("removed auto.cnf"); n != 1 {
		t.Fatalf("launcher rotation lines = %d after an ordinary restart, want 1: %q", n, recipient.launcherLines())
	}

	// Kill the clone and verify what the launcher sees on restart.
	recipient.killClone(donor)
	if killed := recipient.cloneFiles(); !killed[mysqlCloneReplaceFiles] || !killed[mysqlCloneStatusError] {
		t.Fatalf("after a killed clone %s holds %v; want %s and %s", mysqlCloneDir, killed, mysqlCloneReplaceFiles, mysqlCloneStatusError)
	}
	if got := recipient.startAgain(); got != uuid1 {
		t.Fatalf("server_uuid changed across the rollback of a killed clone: %s -> %s", uuid1, got)
	}
	if n := recipient.launcherLineCount("an interrupted clone is staged"); n != 1 {
		t.Fatalf("launcher lines for the interrupted clone = %d, want 1: %q", n, recipient.launcherLines())
	}
	if n := recipient.launcherLineCount("removed auto.cnf"); n != 1 {
		t.Fatalf("launcher rotation lines = %d after a killed clone, want 1: %q", n, recipient.launcherLines())
	}
	// What the operator sees of a killed clone: no data, no Completed
	// status. verifyCloneOutcome fails the bootstrap on it and
	// promotionDataRegression keeps the site from promotion.
	if got := recipient.gtidExecuted(); got != "" {
		t.Fatalf("gtid_executed after a killed clone = %q, want empty (the clone drops the recipient's data first)", got)
	}
	if st := recipient.sql("SELECT STATE FROM performance_schema.clone_status"); st == "Completed" {
		t.Fatalf("clone_status = Completed after a killed clone")
	}
	if rolledBack := recipient.cloneFiles(); rolledBack[mysqlCloneReplaceFiles] || rolledBack[mysqlCloneStatusError] {
		t.Fatalf("the rollback left %v in %s", rolledBack, mysqlCloneDir)
	}

	// The retry, and one more clone straight after it: each rotates.
	seen := map[string]bool{uuid0: true, uuid1: true, donorUUID: true}
	for i := 2; i <= 3; i++ {
		recipient.clone(donor)
		got := recipient.startAgain()
		if seen[got] {
			t.Fatalf("clone %d left server_uuid %s, which an earlier incarnation (or the donor) had", i, got)
		}
		seen[got] = true
		if n := recipient.launcherLineCount("removed auto.cnf"); n != i {
			t.Fatalf("launcher rotation lines = %d after clone %d, want %d: %q", n, i, i, recipient.launcherLines())
		}
		if got, want := recipient.gtidExecuted(), donor.gtidExecuted(); got != want {
			t.Fatalf("recipient gtid_executed after clone %d = %s, want the donor's %s", i, got, want)
		}
		if got := recipient.sql("SELECT GROUP_CONCAT(id ORDER BY id) FROM app.t"); got != "1,2,3,4" {
			t.Fatalf("app.t on the recipient after clone %d = %q, want 1,2,3,4", i, got)
		}
	}

	if encrypted {
		e.runSealed(donor, recipient)
		e.runSealedVolumeLoss(donor, recipient)
	}

	// A donor is never rotated: it served every clone above and restarts
	// with its identity.
	if got := donor.restart(); got != donorUUID {
		t.Fatalf("the donor's server_uuid changed across a restart: %s -> %s", donorUUID, got)
	}
	if lines := donor.launcherLines(); len(lines) != 0 {
		t.Fatalf("the launcher logged on the donor: %q", lines)
	}
}

// runSealed covers what encryption at rest adds to a clone: the keyring.
// A server with a new server_uuid stores a new binary log encryption key
// (MySQLReplicationKey_<server_uuid>) when it starts.
func (e *launcherNativeEnv) runSealed(donor, recipient *launcherNativeServer) {
	t := e.t
	last := recipient.autoCnfUUID()

	// Sealed, as the operator leaves a recloned site once its keyring is
	// escrowed: the key stored on the clone's restart is in the keyring, so
	// a start on a read-only keyring needs no write, and the binary log is
	// still encrypted with it.
	if got := recipient.recreate(true); got != last {
		t.Fatalf("server_uuid changed across the sealing roll: %s -> %s", last, got)
	}
	if got := recipient.keyringReadOnlyStatus(); got != "Yes" {
		t.Fatalf("the sealed recipient's keyring read_only = %q, want Yes", got)
	}
	// The sealed rendering stops mysqld from adding a key: a master key
	// rotation is refused and the keyring holds what it held.
	sealedKeys := recipient.keyringKeys()
	if out := recipient.rotateInnoDBMasterKey(); !strings.Contains(out, "ERROR 3185") {
		t.Fatalf("ALTER INSTANCE ROTATE INNODB MASTER KEY on a sealed keyring: %q, want ERROR 3185 (the key cannot be stored)", out)
	}
	if got := recipient.keyringKeys(); got != sealedKeys {
		t.Fatalf("the sealed keyring changed: %q -> %q", sealedKeys, got)
	}
	recipient.sql("SET GLOBAL read_only = 0; INSERT INTO app.t VALUES (200); SET GLOBAL read_only = 1")
	if got := recipient.sql("SELECT GROUP_CONCAT(id ORDER BY id) FROM app.t"); got != "1,2,3,4,200" {
		t.Fatalf("app.t on the sealed recipient = %q, want 1,2,3,4,200", got)
	}
	if lines := recipient.launcherLines(); len(lines) != 0 {
		t.Fatalf("the launcher logged on a sealed start with nothing staged: %q", lines)
	}

	// What stops the write is the read-only mount, not the component
	// config. Each half of the sealed rendering alone, on the same data:
	//   - only the mount read-only (the config says read_only false): the
	//     rotation is refused as above;
	//   - only the config's "read_only": true, on a writable volume: mysqld
	//     reports Read_only = Yes and stores the new key all the same
	//     (measured on 8.4.11 and 9.7.4).
	// So the operator's guarantee rests on the Secret volume being mounted
	// read-only, and Read_only = Yes only shows that mysqld loaded the
	// sealed config. If a MySQL release starts to enforce the config, the
	// second half fails here: update the encryption-at-rest page then, and
	// keep the mount.
	if got := recipient.recreateKeyring(false, true); got != last {
		t.Fatalf("server_uuid changed across a roll onto a read-only keyring mount: %s -> %s", last, got)
	}
	if got := recipient.keyringReadOnlyStatus(); got != "No" {
		t.Fatalf("keyring Read_only = %q with read_only false in the component config, want No", got)
	}
	if out := recipient.rotateInnoDBMasterKey(); !strings.Contains(out, "ERROR 3185") {
		t.Fatalf("ALTER INSTANCE ROTATE INNODB MASTER KEY on a read-only keyring mount: %q, want ERROR 3185", out)
	}
	if got := recipient.keyringKeys(); got != sealedKeys {
		t.Fatalf("the keyring on a read-only mount changed: %q -> %q", sealedKeys, got)
	}
	if got := recipient.recreateKeyring(true, false); got != last {
		t.Fatalf("server_uuid changed across a roll onto a writable keyring with a read_only config: %s -> %s", last, got)
	}
	if got := recipient.keyringReadOnlyStatus(); got != "Yes" {
		t.Fatalf("keyring Read_only = %q with read_only true in the component config, want Yes", got)
	}
	if out := recipient.rotateInnoDBMasterKey(); out != "" {
		t.Fatalf("ALTER INSTANCE ROTATE INNODB MASTER KEY with only the component config read_only: %q; "+
			"this MySQL enforces the config, see the comment above", out)
	}
	if got := recipient.keyringKeys(); got == sealedKeys {
		t.Fatalf("the rotation succeeded and the keyring did not change (%q)", got)
	}

	// A clone whose restart did not happen before the site was sealed
	// again (the operator unseals before every clone, so this takes a
	// failed wait for the restart): the sealed pod finds the clone
	// staged. Rotating there would abort mysqld, which cannot store the
	// new key (MY-013288), on every start. The launcher keeps the old
	// identity and says so, and the server installs the clone.
	if got := recipient.recreate(false); got != last {
		t.Fatalf("server_uuid changed across the unsealing roll: %s -> %s", last, got)
	}
	recipient.clone(donor)
	if !e.binlogEncrypted() {
		e.runSealedWithoutBinlogEncryption(donor, recipient, last)
		return
	}
	if got := recipient.recreate(true); got != last {
		t.Fatalf("a clone installed by a sealed pod left server_uuid %s, want the previous %s kept\n%s", got, last, tailLines(recipient.logs(), 40))
	}
	if n := recipient.launcherLineCount("is read-only (the site is sealed)"); n != 1 || recipient.launcherLineCount("NOT rotated (stays "+last+")") != 1 {
		t.Fatalf("launcher lines for a clone staged under a sealed keyring: %q", recipient.launcherLines())
	}
	if n := recipient.launcherLineCount("removed auto.cnf"); n != 0 {
		t.Fatalf("the launcher rotated under a sealed keyring: %q", recipient.launcherLines())
	}
	if got, want := recipient.gtidExecuted(), donor.gtidExecuted(); got != want {
		t.Fatalf("recipient gtid_executed after the clone installed under a sealed keyring = %s, want the donor's %s", got, want)
	}
	if st := recipient.sql("SELECT STATE FROM performance_schema.clone_status"); st != "Completed" {
		t.Fatalf("clone_status = %q after the clone installed under a sealed keyring, want Completed", st)
	}
}

// runSealedVolumeLoss is a sealed site that loses its data volume (#334).
// Without the launcher's guard the image entrypoint runs mysqld
// --initialize on the read-only keyring, which aborts ("InnoDB Database
// creation was aborted with error Generic error") and leaves ibdata1,
// auto.cnf and the redo files without the mysql directory, so every later
// start aborts with "the data directory has files in it". With it the
// container exits with the refusal and leaves the volume empty, and the
// same volume then initializes on the writable keyring and takes a clone.
func (e *launcherNativeEnv) runSealedVolumeLoss(donor, recipient *launcherNativeServer) {
	t := e.t
	docker := e.docker
	if out, err := exec.Command(docker, "rm", "-f", recipient.name).CombinedOutput(); err != nil {
		t.Fatalf("remove %s: %v %s", recipient.name, err, out)
	}
	for _, args := range [][]string{{"volume", "rm", recipient.volume}, {"volume", "create", recipient.volume}} {
		if out, err := exec.Command(docker, args...).CombinedOutput(); err != nil {
			t.Fatalf("docker %v: %v %s", args, err, out)
		}
	}
	dataFiles := func() string {
		out, err := exec.Command(docker, "run", "--rm", "--network", "none", "-v", recipient.volume+":/d:ro",
			"--entrypoint", "/bin/bash", e.image, "-c", "ls -A /d").CombinedOutput()
		if err != nil {
			t.Fatalf("list the data volume: %v %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}

	// Sealed, on the empty volume: refused, twice (a container restart
	// finds the volume as empty as the first start left it).
	recipient.runContainer(true)
	for start := 1; start <= 2; start++ {
		recipient.waitExited()
		out, err := exec.Command(docker, "inspect", "-f", "{{.State.ExitCode}}", recipient.name).CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != fmt.Sprint(mysqlSealedUninitializedExitCode) {
			t.Fatalf("start %d of a sealed pod on an empty volume exited %s (%v), want %d\n%s", start, out, err,
				mysqlSealedUninitializedExitCode, tailLines(recipient.logs(), 40))
		}
		if n := recipient.launcherLineCount(mysqlSealedUninitializedReason + ": "); n != start {
			t.Fatalf("refusal lines after start %d = %d: %q", start, n, recipient.launcherLines())
		}
		if strings.Contains(recipient.logs(), "Initializing database files") || strings.Contains(recipient.logs(), "MY-013169") {
			t.Fatalf("mysqld --initialize ran on the sealed keyring:\n%s", tailLines(recipient.logs(), 40))
		}
		if files := dataFiles(); files != "" {
			t.Fatalf("the refused start left files in the data volume: %q", files)
		}
		if start == 1 {
			if out, err := exec.Command(docker, "start", recipient.name).CombinedOutput(); err != nil {
				t.Fatalf("start %s again: %v %s", recipient.name, err, out)
			}
		}
	}

	// What an aborted initialization leaves (files, no mysql directory) is
	// refused too, but with the reason the operator never takes as proof.
	onVolume := func(script string) {
		if out, err := exec.Command(docker, "run", "--rm", "--network", "none", "-v", recipient.volume+":/d",
			"--entrypoint", "/bin/bash", e.image, "-c", script).CombinedOutput(); err != nil {
			t.Fatalf("%s on the data volume: %v %s", script, err, out)
		}
	}
	onVolume("touch /d/ibdata1 /d/auto.cnf")
	if out, err := exec.Command(docker, "start", recipient.name).CombinedOutput(); err != nil {
		t.Fatalf("start %s on residue: %v %s", recipient.name, err, out)
	}
	recipient.waitExited()
	if out, err := exec.Command(docker, "inspect", "-f", "{{.State.ExitCode}}", recipient.name).CombinedOutput(); err != nil ||
		strings.TrimSpace(string(out)) != fmt.Sprint(mysqlSealedUninitializedExitCode) {
		t.Fatalf("a sealed start on residue exited %s (%v), want %d\n%s", out, err, mysqlSealedUninitializedExitCode, tailLines(recipient.logs(), 40))
	}
	if n := recipient.launcherLineCount(mysqlSealedUnusableReason + ": "); n != 1 {
		t.Fatalf("refusal lines for residue = %d: %q", n, recipient.launcherLines())
	}
	if n := recipient.launcherLineCount(mysqlSealedUninitializedReason + ": "); n != 2 {
		t.Fatalf("residue was refused as an empty data directory: %q", recipient.launcherLines())
	}
	if files := dataFiles(); files != "auto.cnf\nibdata1" {
		t.Fatalf("the refused start changed the residue: %q", files)
	}
	onVolume("rm -f /d/ibdata1 /d/auto.cnf")

	// The roll onto the writable keyring (seeded with the escrowed keys):
	// the entrypoint initializes the volume, and the server takes a clone.
	recipient.recreate(false)
	if ro := recipient.sql("SELECT @@global.read_only"); ro != "1" {
		t.Fatalf("read_only = %s after the first boot on the writable keyring, want 1", ro)
	}
	if n := recipient.launcherLineCount(mysqlSealedUninitializedReason); n != 0 {
		t.Fatalf("the guard fired on the writable keyring: %q", recipient.launcherLines())
	}
	recipient.clone(donor)
	recipient.startAgain()
	if got, want := recipient.gtidExecuted(), donor.gtidExecuted(); got != want {
		t.Fatalf("gtid_executed after the clone into the replaced volume = %s, want the donor's %s", got, want)
	}
	if got := recipient.sql("SELECT GROUP_CONCAT(id ORDER BY id) FROM app.t"); got != "1,2,3,4" {
		t.Fatalf("app.t after the clone into the replaced volume = %q, want 1,2,3,4", got)
	}
}

// binlogEncrypted reports whether the group renders binlog_encryption=ON.
func (e *launcherNativeEnv) binlogEncrypted() bool {
	if !e.fg.Spec.EncryptionEnabled() {
		return false
	}
	cov := e.fg.Spec.EffectiveEncryptionCoverage()
	return cov.BinaryLog != nil && *cov.BinaryLog
}

// runSealedWithoutBinlogEncryption is the end of runSealed for a group
// with coverage.binaryLog off (R4 B3). The recipient has a finished clone
// staged and its previous server_uuid is last.
//
// A server with a new server_uuid stores a new keyring key only for an
// encrypted binary log. Without one, the sealed pod that finds the clone
// staged rotates like any other, and mysqld starts on the read-only
// keyring. The guard stays for one case: binlog_encryption persisted with
// SET PERSIST, which outranks the rendered my.cnf.
func (e *launcherNativeEnv) runSealedWithoutBinlogEncryption(donor, recipient *launcherNativeServer, last string) {
	t := e.t
	rotated := recipient.recreate(true)
	if rotated == last {
		t.Fatalf("a clone installed by a sealed pod kept server_uuid %s although the binary log is not encrypted\n%s", last, tailLines(recipient.logs(), 40))
	}
	if n := recipient.launcherLineCount("removed auto.cnf"); n != 1 || recipient.launcherLineCount("previous: "+last) != 1 {
		t.Fatalf("launcher lines for a clone staged under a sealed keyring without binary log encryption: %q", recipient.launcherLines())
	}
	if n := recipient.launcherLineCount("is read-only (the site is sealed)"); n != 0 {
		t.Fatalf("the sealed-keyring guard fired without binary log encryption: %q", recipient.launcherLines())
	}
	if got := recipient.sql("SELECT STATUS_VALUE FROM performance_schema.keyring_component_status WHERE STATUS_KEY = 'Read_only'"); got != "Yes" {
		t.Fatalf("the sealed recipient's keyring read_only = %q, want Yes", got)
	}
	if got, want := recipient.gtidExecuted(), donor.gtidExecuted(); got != want {
		t.Fatalf("recipient gtid_executed after the clone installed under a sealed keyring = %s, want the donor's %s", got, want)
	}
	if st := recipient.sql("SELECT STATE FROM performance_schema.clone_status"); st != "Completed" {
		t.Fatalf("clone_status = %q after the clone installed under a sealed keyring, want Completed", st)
	}
	// The rotated server works on its read-only keyring: it reads the
	// encrypted tables and writes to them (its first own transaction is
	// <new uuid>:1), and it survives an ordinary restart with its identity.
	recipient.sql("SET GLOBAL read_only = 0; INSERT INTO app.t VALUES (300); SET GLOBAL read_only = 1")
	if got := recipient.sql("SELECT GROUP_CONCAT(id ORDER BY id) FROM app.t"); got != "1,2,3,4,300" {
		t.Fatalf("app.t on the sealed, rotated recipient = %q, want 1,2,3,4,300", got)
	}
	if set := recipient.gtidExecuted(); !gtidSetHas(set, rotated, "1") {
		t.Fatalf("gtid_executed = %s, want %s:1 for the rotated server's first transaction", set, rotated)
	}
	if got := recipient.restart(); got != rotated {
		t.Fatalf("server_uuid changed across an ordinary sealed restart: %s -> %s", rotated, got)
	}

	// binlog_encryption persisted ON over the rendered OFF. The server
	// then stores a binary log key per server_uuid after all, so a sealed
	// pod that rotated would abort (MY-013288). The launcher sees the
	// variable in mysqld-auto.cnf and keeps the identity.
	if got := recipient.recreate(false); got != rotated {
		t.Fatalf("server_uuid changed across the unsealing roll: %s -> %s", rotated, got)
	}
	recipient.sql("SET PERSIST binlog_encryption = ON")
	if got := recipient.restart(); got != rotated {
		t.Fatalf("server_uuid changed across a restart: %s -> %s", rotated, got)
	}
	if got := recipient.sql("SELECT @@global.binlog_encryption"); got != "1" {
		t.Fatalf("binlog_encryption = %s after SET PERSIST and a restart, want 1: the persisted value must outrank the rendered my.cnf for this case to exist", got)
	}
	recipient.clone(donor)
	if got := recipient.recreate(true); got != rotated {
		t.Fatalf("a clone installed by a sealed pod with a persisted binlog_encryption left server_uuid %s, want the previous %s kept\n%s", got, rotated, tailLines(recipient.logs(), 40))
	}
	if n := recipient.launcherLineCount("is read-only (the site is sealed)"); n != 1 || recipient.launcherLineCount("NOT rotated (stays "+rotated+")") != 1 {
		t.Fatalf("launcher lines for a clone staged under a sealed keyring with a persisted binlog_encryption: %q", recipient.launcherLines())
	}
	if st := recipient.sql("SELECT STATE FROM performance_schema.clone_status"); st != "Completed" {
		t.Fatalf("clone_status = %q, want Completed", st)
	}
}

// gtidSetHas reports whether the GTID set text holds exactly the interval
// list intervals for uuid ("1-3", "1").
func gtidSetHas(set, uuid, intervals string) bool {
	for _, entry := range strings.Split(set, ",") {
		if u, iv, ok := strings.Cut(strings.TrimSpace(entry), ":"); ok && u == uuid {
			return iv == intervals
		}
	}
	return false
}
