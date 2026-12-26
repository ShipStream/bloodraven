package controller

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"maps"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// TestPITRNativeParallelRestoreJob is opt-in (BLOODRAVEN_PITR_NATIVE_TEST=1,
// docker; CI job test-pitr-native). It runs restore.py in a mysql:9.7
// container with the environment and the tools mount of the rendered
// initFromBackup Job and the real bloodraven binary: a dump is loaded into a
// real server and a binlog replayed through its replication channel. The
// replay is stopped at a known transaction by a row lock, where the test looks
// at the server itself, so a replay that went the serial way cannot pass. In
// order:
//
//   - the annotation makes the restore serial;
//   - a parallel restore: several workers hold transactions at the gate, and
//     afterwards the target has the source's content, exactly its GTIDs and
//     the configured settings, and no channel;
//   - a Job killed at the gate leaves the channel and the relaxed settings. A
//     Job beside them loads nothing. The operator's cleanup removes the
//     channel and puts the settings back, and the next Job succeeds;
//   - with spec.tls, the target verifies the source with the mounted CA.
func TestPITRNativeParallelRestoreJob(t *testing.T) {
	n := newSettingsNative(t, "--sync-binlog=1", "--innodb-flush-log-at-trx-commit=1", "--replica-parallel-workers=4", "--replica-preserve-commit-order=ON")
	tools := t.TempDir()
	build := exec.Command("go", "build", "-o", filepath.Join(tools, "bloodraven"), "../../cmd/bloodraven")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	if err := os.Chmod(tools, 0o755); err != nil {
		t.Fatal(err)
	}
	configured := settingsNativeValues{syncBinlog: "1", flush: "1", localInfile: "0", redo: "104857600"}
	want := n.content(n.source)
	wantGTIDs := n.source.query("SELECT @@global.gtid_executed")
	const workersBusy = "SELECT COUNT(*) FROM performance_schema.replication_applier_status_by_worker WHERE CHANNEL_NAME = '" + mysql.ReplayChannelName + "' AND APPLYING_TRANSACTION <> ''"

	start := func(label, certs string) *settingsNativeJob {
		t.Helper()
		lagNativeWait(t, "the server to be up long enough", settingsNativeStuck, func() bool { return n.uptime() > 4 })
		job, err := n.r.buildRestoreJob(context.Background(), n.fg, "iad", "creds")
		if err != nil {
			t.Fatal(err)
		}
		env := envMap(job.Spec.Template.Spec.Containers[0].Env)
		// What the test's containers have in other places than the pod.
		delete(env, "POD_IP")
		delete(env, "HOME")
		delete(env, "BLOODRAVEN_MYSQL_CREDS_DIR")
		maps.Copy(env, map[string]string{"MYSQL_USER": "root", "MYSQL_PASSWORD": lagNativePassword, "BLOODRAVEN_MYSQL_HOST": n.target.alias + ":3306",
			"BLOODRAVEN_INPUT_URL": "/work/dump", "BLOODRAVEN_PITR_MODE": "latest", "BLOODRAVEN_PITR_LOCAL_DIR": "/work/pitr", "BLOODRAVEN_TERMINATION_LOG": "/tmp/termination-log",
			// The operator adds it when it creates the Job.
			restoreTargetServerUUIDEnvName: n.target.query("SELECT @@server_uuid")})
		// The staged dump is local, and the plan replays to the archive's end.
		for _, name := range []string{"BLOODRAVEN_PITR_STOP_DATETIME", "BLOODRAVEN_PITR_EXPECTED_SOURCE_UID", "BLOODRAVEN_S3_BUCKET",
			"BLOODRAVEN_S3_ENDPOINT_OVERRIDE", "AWS_REGION", "BLOODRAVEN_AWS_CREDS_DIR"} {
			delete(env, name)
		}
		j := &settingsNativeJob{n: n, name: n.env.network + "-job-" + label, done: make(chan error, 1)}
		args := []string{"run", "--name", j.name, "--network", n.env.network, "-v", n.work + ":/work:ro", "-v", tools + ":" + pitrToolsMountPath + ":ro",
			"-v", filepath.Join(n.work, "restore.py") + ":" + backupScriptsMountPath + "/restore.py:ro"}
		if certs != "" {
			args = append(args, "-v", certs+":"+mysqlTLSMountPath+":ro")
		}
		for name, value := range env {
			args = append(args, "-e", name+"="+value)
		}
		// The downward API's part.
		const podIP = `while read -r ip name; do case "$name" in *"$HOSTNAME"*) export POD_IP=$ip;; esac; done </etc/hosts; exec "$@"`
		args = append(args, "--entrypoint", "bash", n.env.image, "-c", podIP, "--")
		j.cmd = exec.Command(n.env.docker, append(args, mysqlshScriptCommand("restore.py")...)...)
		j.cmd.Stdout, j.cmd.Stderr = &j.out, &j.out
		t.Cleanup(func() { _ = exec.Command(n.env.docker, "rm", "-f", "-v", j.name).Run() })
		if err := j.cmd.Start(); err != nil {
			t.Fatal(err)
		}
		go func() { j.done <- j.cmd.Wait() }()
		return j
	}
	restored := func(j *settingsNativeJob, parallel bool) {
		t.Helper()
		out, err := j.wait()
		if err != nil || !strings.Contains(out, "BLOODRAVEN_PITR_RESULT") || !strings.Contains(out, "BLOODRAVEN_RESTORE_COMPLETE") ||
			strings.Contains(out, "BLOODRAVEN_PITR_PARALLEL_DONE") != parallel || strings.Contains(out, "BLOODRAVEN_PITR_SERIAL") == parallel {
			t.Fatalf("the restore (parallel: %v): %v\n%s", parallel, err, out)
		}
		if got := n.content(n.target); !slices.Equal(want, got) {
			t.Errorf("the target differs from the source.\nsource:\n%s\ntarget:\n%s", strings.Join(want, "\n"), strings.Join(got, "\n"))
		}
		if got := n.target.query("SELECT @@global.gtid_executed"); got != wantGTIDs {
			t.Errorf("gtid_executed = %s, the source has %s", got, wantGTIDs)
		}
		if got := n.values(); got != configured {
			t.Errorf("after the restore the server has %+v, want %+v", got, configured)
		}
		if got := n.target.query(channelRows); got != "0" {
			t.Errorf("%s replay channels left", got)
		}
	}
	// atGate waits until the replay is held, and proves that the channel's
	// workers do it.
	atGate := func(j *settingsNativeJob, ca string) {
		t.Helper()
		n.waitReplayBlocked(j)
		if got := n.target.query(channelRows + " AND SSL_ALLOWED = 'YES' AND SSL_CA_FILE = '" + ca + "'"); got != "1" {
			t.Fatalf("%s replay channels with the CA file %q:\n%s", got, ca, j.out.String())
		}
		lagNativeWait(t, "several workers to hold a transaction", settingsNativeStuck, func() bool {
			busy, err := strconv.Atoi(n.target.query(workersBusy))
			return err == nil && busy >= 2
		})
		if rs, err := n.target.checker.ShowReplicaStatus(context.Background()); err != nil || rs != nil {
			t.Fatalf("the operator reads the replay as replication: %+v, %v", rs, err)
		}
	}

	// Serial by the annotation.
	n.fg.Annotations = map[string]string{v1beta1.PITRReplayModeAnnotation: v1beta1.PITRReplayModeSerial}
	n.freshTarget()
	open := n.closeGate()
	job := start("serial", "")
	n.waitReplayBlocked(job)
	if got := n.target.query(channelRows); got != "0" {
		t.Fatal("the annotation did not make the replay serial")
	}
	open()
	restored(job, false)
	n.fg.Annotations = nil

	// Parallel.
	n.freshTarget()
	open = n.closeGate()
	job = start("parallel", "")
	atGate(job, "")
	open()
	restored(job, true)

	// A Job killed mid-replay.
	n.freshTarget()
	open = n.closeGate()
	job = start("killed", "")
	atGate(job, "")
	job.kill()
	if got := n.target.query(channelRows); got != "1" || n.values().syncBinlog != "0" {
		t.Fatalf("the killed Job left %s channels and %+v", got, n.values())
	}
	job = start("beside-orphan", "")
	if out, err := job.wait(); err == nil || !strings.Contains(out, "BLOODRAVEN_PITR_FAILED: the target has the replication channel") || n.target.query(channelRows) != "1" {
		t.Fatalf("a restore beside the channel: %v\n%s", err, out)
	}
	n.fg.Status.Restore = &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhaseFailed, JobName: "killed", JobUID: "killed", TargetSite: "iad",
		TargetServerUUID: n.target.query("SELECT @@server_uuid"), CompletionTime: ptrTime(time.Now())}
	open()
	for deadline := time.Now().Add(replayChannelRemoveTimeout); n.r.cleanUpFailedInitRestore(context.Background(), n.fg) != 0; retryCleanup(n.r, n.fg) {
		if time.Now().After(deadline) {
			t.Fatal("the operator did not clean the target up")
		}
		time.Sleep(time.Second)
	}
	if got := n.values(); got != configured || n.target.query(channelRows) != "0" {
		t.Fatalf("after the cleanup the server has %+v and %s channels", got, n.target.query(channelRows))
	}

	// The retry, now with TLS.
	certs := parallelNativeCerts(t, n.target.alias)
	n.dockerRun("exec", n.target.name, "mkdir", "-p", mysqlTLSMountPath)
	n.dockerRun("cp", certs+"/.", n.target.name+":"+mysqlTLSMountPath)
	n.target.exec("SET GLOBAL ssl_ca = '" + mysqlTLSMountPath + "/ca.crt'")
	n.target.exec("SET GLOBAL ssl_cert = '" + mysqlTLSMountPath + "/tls.crt'")
	n.target.exec("SET GLOBAL ssl_key = '" + mysqlTLSMountPath + "/tls.key'")
	n.target.exec("ALTER INSTANCE RELOAD TLS")
	n.fg.Spec.TLS = &v1beta1.TLSSpec{SecretName: "lion-tls"}
	n.freshTarget()
	open = n.closeGate()
	job = start("tls", certs)
	atGate(job, mysqlTLSMountPath+"/ca.crt")
	open()
	restored(job, true)
}

// parallelNativeCerts writes a CA and a certificate for host as the Secret of
// spec.tls holds them.
func parallelNativeCerts(t *testing.T, host string) string {
	t.Helper()
	dir := t.TempDir()
	write := func(name, kind string, der []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	certificate := func(serial int64, name string, ca bool, parent *x509.Certificate, signer *ecdsa.PrivateKey) ([]byte, *x509.Certificate, *ecdsa.PrivateKey) {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name}, DNSNames: []string{name},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour), IsCA: ca, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature}
		if ca {
			tmpl.KeyUsage |= x509.KeyUsageCertSign
			parent, signer = tmpl, key
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return der, cert, key
	}
	caDER, ca, caKey := certificate(1, "test CA", true, nil, nil)
	der, _, key := certificate(2, host, false, ca, caKey)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	write("ca.crt", "CERTIFICATE", caDER)
	write("tls.crt", "CERTIFICATE", der)
	write("tls.key", "PRIVATE KEY", keyDER)
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}
