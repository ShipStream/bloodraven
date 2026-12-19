package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
	pgmysql "github.com/shipstream/bloodraven/internal/playground/mysql"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

// Issue #393: the operator, not the replica's sidecar, rotates the
// replica's InnoDB master key, so the rotation completes whatever the
// sidecar's safety net does. Scenario 48 pins it three ways: the replica
// is seen fenced (super_read_only=1) while its rotation is pending
// (sampled during the unseal roll, before the operator's rotation
// statement starts: the operator lifts super_read_only for the statement,
// and neither it nor the sidecar fences a read-only server while a
// rotation runs, because the fence would wait behind it for the global
// read lock), the sidecar is restarted alone once the unseal roll is ready (its safety net then
// fences a running mysqld, the exact failure of #393), and after the
// re-seal the new escrow holds a key of the replica's own identity that
// the pre-rotation escrow lacks, the replica is fenced, and its
// gtid_executed is a subset of the primary's (the rotation wrote no
// GTID).

// s48EscrowInnoDBKeys reads the InnoDB master key data_ids escrow Secret
// name holds.
func s48EscrowInnoDBKeys(ctx context.Context, env *runner.Env, name string) ([]string, error) {
	sec, err := env.Kube.GetSecret(ctx, env.Namespace, name)
	if err != nil {
		return nil, fmt.Errorf("read escrow Secret %s: %w", name, err)
	}
	ids, ok := internalmysql.KeyringDocumentInnoDBKeys(sec.Data[v1beta1.KeyringDataFileName])
	if !ok {
		return nil, fmt.Errorf("escrow Secret %s does not hold a keyring document", name)
	}
	return ids, nil
}

func s48AllContainersReady(pod *corev1.Pod) bool {
	if len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if !cs.Ready {
			return false
		}
	}
	return true
}

// s48SidecarRestarts returns the restart count of pod's sidecar container.
func s48SidecarRestarts(pod *corev1.Pod) int32 {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == "sidecar" {
			return cs.RestartCount
		}
	}
	return -1
}

// s48SidecarKillScript kills the sidecar's process from the mysql
// container: the pod shares one process namespace (the sidecar must see
// mysqld's), and the sidecar image has no shell. It needs the mysql
// container to run as root (the image default, the playground's).
//
// SIGKILL, not SIGTERM: a sidecar that receives SIGTERM keeps serving and
// fencing for up to 30 seconds while mysqld runs (its termination path),
// long enough for a small replica to rotate, escrow and start its seal
// roll first. The injection is a sidecar that restarts at once, its
// safety net fencing a running mysqld.
const s48SidecarKillScript = `killed=0
for p in /proc/[0-9]*; do
  cmd=$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null) || continue
  case "$cmd" in
    /sidecar*) kill -KILL "${p#/proc/}" && killed=1 ;;
  esac
done
[ "$killed" = 1 ] || { echo "no /sidecar process found" >&2; exit 1; }`

// s48InjectionAttempts is how many rotations scenario 48 runs, at most,
// to land the sidecar-only restart before the operator's rotation starts.
// One is enough unless the operator was quicker than the injection.
const s48InjectionAttempts = 3

// s48ContainerRunning reports whether pod's container name is running.
func s48ContainerRunning(pod *corev1.Pod, name string) bool {
	cs := s48ContainerStatus(pod, name)
	return cs != nil && cs.State.Running != nil
}

// s48ContainerStatus returns pod's status of container name, or nil.
func s48ContainerStatus(pod *corev1.Pod, name string) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == name {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

// s48IsWritablePod reports whether pod is the unseal roll's pod: not the
// sealed pod the rotation started from (previous, by UID), not
// terminating, and mounting the writable keyring (the keyring volume an
// emptyDir; a sealed pod projects it from a Secret).
func s48IsWritablePod(pod *corev1.Pod, previous string) bool {
	if string(pod.UID) == previous || pod.DeletionTimestamp != nil {
		return false
	}
	for _, v := range pod.Spec.Volumes {
		if v.Name == "keyring" {
			return v.EmptyDir != nil
		}
	}
	return false
}

// s48SidecarRestartConfirmed compares the injected pod as it was just
// before its sidecar was killed (before) with how it is now (after):
// confirmed once the same pod's sidecar restarted and every container is
// ready again; mysqldRestarted when its mysql container restarted or was
// replaced meanwhile (the injection is the sidecar alone, so the mysqld
// that was killed under must be the same one).
func s48SidecarRestartConfirmed(before, after *corev1.Pod) (confirmed, mysqldRestarted bool) {
	if after.UID != before.UID {
		return false, false
	}
	mb, ma := s48ContainerStatus(before, "mysql"), s48ContainerStatus(after, "mysql")
	if mb == nil || ma == nil || ma.RestartCount != mb.RestartCount || ma.ContainerID != mb.ContainerID {
		return false, true
	}
	return s48SidecarRestarts(after) > s48SidecarRestarts(before) && s48AllContainersReady(after), false
}

// s48NewOwnKeys returns the server's own InnoDB master keys (ownKeys)
// that baseline lacks. A rotation stores its key when it starts.
func s48NewOwnKeys(ownKeys, baseline []string) []string {
	return internalmysql.InnoDBMasterKeysNotIn(ownKeys, "", baseline)
}

// s48OwnKeysQuery lists the server's own InnoDB master keys, one row each
// (a GROUP_CONCAT would be cut at group_concat_max_len, 1024 bytes by
// default, without an error).
const s48OwnKeysQuery = "SELECT KEY_ID FROM performance_schema.keyring_keys WHERE KEY_ID LIKE CONCAT('INNODBKey-', @@server_uuid, '-%')"

// s48KeyRows is what s48ScanKeys reads: *sql.Rows.
type s48KeyRows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
}

// s48ScanKeys collects the KEY_ID column of rows.
func s48ScanKeys(rows s48KeyRows) ([]string, error) {
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// s48OwnKeys reads the server's own InnoDB master keys over db.
func s48OwnKeys(ctx context.Context, db *pgmysql.SiteClient) ([]string, error) {
	if db == nil {
		return nil, fmt.Errorf("no connection")
	}
	rows, err := db.DB.QueryContext(ctx, s48OwnKeysQuery)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s48ScanKeys(rows)
}

// s48RotationPastUnsealed reports whether site's rotation has moved past
// Unsealed: Escrowed, or Sealed again on a version after sealedVersion.
func s48RotationPastUnsealed(m *v1beta1.MysqlFailoverGroup, site string, sealedVersion int32) bool {
	s := m.Status.EncryptionAtRest.SiteEncryptionStatusByName(site)
	switch {
	case s == nil:
		return false
	case s.Phase == v1beta1.KeyringPhaseEscrowed && s.UnsealReason == v1beta1.UnsealReasonRotation:
		return true
	case s.Phase == v1beta1.KeyringPhaseSealed && s.KeyringVersion > sealedVersion:
		return true
	}
	return false
}

// s48WaitWritablePodServing waits for the unseal roll's pod
// (s48IsWritablePod) to run its mysql and sidecar containers and its
// mysqld to accept SQL, over a connection bound to that pod, and returns
// both. outran is true, with no pod, when the rotation moved past Unsealed
// first (a fast rotation's seal roll can replace the writable pod before
// it is reached): the caller rotates again. Transient lookup failures are
// retried.
func s48WaitWritablePodServing(ctx context.Context, env *runner.Env, state *s48RunState, previous string) (pod *corev1.Pod, db *pgmysql.SiteClient, outran bool, err error) {
	site := state.replicaSite
	deadline := time.Now().Add(10 * time.Minute)
	var last error
	for {
		if m, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG); err == nil && s48RotationPastUnsealed(m, site, state.sealedVersion) {
			return nil, nil, true, nil
		}
		pods, err := env.Kube.ListMysqlPods(ctx, env.Namespace, env.FG, site)
		if err != nil {
			last = err
		} else {
			for i := range pods.Items {
				pod := &pods.Items[i]
				if !s48IsWritablePod(pod, previous) || !s48ContainerRunning(pod, "mysql") || !s48ContainerRunning(pod, "sidecar") {
					continue
				}
				db, err := pgmysql.OpenPod(ctx, env.Kube, env.Namespace, pod.Name, site, env.Creds)
				if err != nil {
					last = err
					continue
				}
				return pod, db, false, nil
			}
		}
		if time.Now().After(deadline) {
			return nil, nil, false, fmt.Errorf("the unseal roll of %s did not bring up a writable pod whose mysqld accepts SQL (last error: %v)", site, last)
		}
		select {
		case <-ctx.Done():
			return nil, nil, false, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// s48PodGone reports whether pod is no longer one of site's pods, or is
// terminating.
func s48PodGone(ctx context.Context, env *runner.Env, site string, pod *corev1.Pod) bool {
	pods, err := env.Kube.ListMysqlPods(ctx, env.Namespace, env.FG, site)
	if err != nil {
		return false
	}
	for i := range pods.Items {
		if pods.Items[i].UID == pod.UID {
			return pods.Items[i].DeletionTimestamp != nil
		}
	}
	return true
}

// s48KillSidecar kills the sidecar process of pod from its mysql container
// (s48SidecarKillScript).
func s48KillSidecar(ctx context.Context, env *runner.Env, pod string) error {
	req := env.Kube.Kubernetes.CoreV1().RESTClient().Post().Namespace(env.Namespace).
		Resource("pods").Name(pod).SubResource("exec").VersionedParams(&corev1.PodExecOptions{
		Container: "mysql", Command: []string{"bash", "-c", s48SidecarKillScript}, Stderr: true,
	}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(env.Kube.Config, http.MethodPost, req.URL())
	if err != nil {
		return fmt.Errorf("create exec client for %s: %w", pod, err)
	}
	execCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var stderr bytes.Buffer
	if err := executor.StreamWithContext(execCtx, remotecommand.StreamOptions{Stderr: &stderr}); err != nil {
		return fmt.Errorf("kill the sidecar of %s (the mysql container must run as root): %w (%s)", pod, err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// s48Inject restarts the sidecar of pod, the unseal roll's pod whose
// mysqld the sampler reaches, and reports whether that landed before the
// operator's rotation. The restarted sidecar's safety net fences the
// running mysqld, which made the sidecar's own rotation fail before #393.
// It requires the same pod's sidecar to be seen restarting with the same
// mysqld (mysql container ID and restart count unchanged), and the
// server's own keys outside the baseline, read once that restart is seen,
// to be none: the rotation had not started by then (a rotation stores its
// key when it starts). injected false (the operator was quicker, the pod
// was replaced, the keys could not be read) lets the caller rotate again;
// a mysqld restarted by the injection fails the scenario.
func s48Inject(ctx context.Context, env *runner.Env, state *s48RunState, pod *corev1.Pod, sampler *s48FenceSampler) (bool, error) {
	site := state.replicaSite
	outran := func(why string, args ...any) (bool, error) {
		env.Logger.Warn(why+"; another rotation injects it", append([]any{"site", site, "pod", pod.Name}, args...)...)
		return false, nil
	}
	if err := s48KillSidecar(ctx, env, pod.Name); err != nil {
		if s48PodGone(ctx, env, site, pod) {
			return outran("the pod was replaced before its sidecar could be killed", "error", err)
		}
		return false, err
	}
	deadline := time.Now().Add(3 * time.Minute)
	for {
		sampler.ensure(ctx, env, site)
		sampler.sample(ctx)
		pods, err := env.Kube.ListMysqlPods(ctx, env.Namespace, env.FG, site)
		if err == nil {
			found := false
			for i := range pods.Items {
				after := &pods.Items[i]
				if after.UID != pod.UID {
					continue
				}
				found = true
				confirmed, mysqldRestarted := s48SidecarRestartConfirmed(pod, after)
				if mysqldRestarted {
					return false, fmt.Errorf("the mysql container of %s restarted while only its sidecar was killed", pod.Name)
				}
				if !confirmed {
					continue
				}
				sampler.ensure(ctx, env, site)
				keys, err := s48OwnKeys(ctx, sampler.db)
				if err != nil {
					return outran("cannot tell whether the sidecar restart preceded the operator's rotation", "error", err)
				}
				if started := s48NewOwnKeys(keys, state.baselineKeys); len(started) > 0 {
					return outran("the operator's rotation started before the sidecar restart was seen", "newKeys", started)
				}
				env.Logger.Info("sidecar restarted alone before the operator's rotation", "site", site, "pod", pod.Name,
					"restarts", s48SidecarRestarts(after))
				return true, nil
			}
			if !found {
				return outran("the pod was replaced before its sidecar restart was seen")
			}
		}
		if time.Now().After(deadline) {
			return false, fmt.Errorf("the sidecar of %s did not restart and become ready (last error: %v)", pod.Name, err)
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// s48FenceSampler samples a site's @@super_read_only, best effort, while
// a rotation is in flight. A sample that fails (the seal roll replaces
// the pod) is skipped. A nil sampler samples nothing.
type s48FenceSampler struct {
	// pod is the pod sampled, the unseal roll's; db reaches its mysqld.
	pod     *corev1.Pod
	db      *pgmysql.SiteClient
	samples int
	fenced  int
	lastErr error
}

// ensure reopens the sampler's connection to its pod when the connection
// failed (a port-forward that dropped), only while that pod is still the
// site's: samples are never taken from another pod.
func (s *s48FenceSampler) ensure(ctx context.Context, env *runner.Env, site string) {
	if s == nil || s.pod == nil || s.db != nil {
		return
	}
	pods, err := env.Kube.ListMysqlPods(ctx, env.Namespace, env.FG, site)
	if err != nil {
		s.lastErr = err
		return
	}
	for i := range pods.Items {
		if pods.Items[i].UID == s.pod.UID && pods.Items[i].DeletionTimestamp == nil {
			db, err := pgmysql.OpenPod(ctx, env.Kube, env.Namespace, s.pod.Name, site, env.Creds)
			if err != nil {
				s.lastErr = err
				return
			}
			s.db = db
		}
	}
}

// verdict is the scenario's fence assertion: the replica must have read
// super_read_only=1 at least once while it was rotating, and a sampler
// that never got a sample proves nothing, so it fails too.
func (s *s48FenceSampler) verdict(site string) error {
	switch {
	case s.samples == 0:
		return fmt.Errorf("replica %s was never sampled while it was rotating (last connection error: %v); the fence assertion has no evidence", site, s.lastErr)
	case s.fenced == 0:
		return fmt.Errorf("replica %s never read super_read_only=1 while it was rotating (%d samples)", site, s.samples)
	}
	return nil
}

func (s *s48FenceSampler) sample(ctx context.Context) {
	if s == nil || s.db == nil {
		return
	}
	v, err := s.db.ScalarInt(ctx, "SELECT @@global.super_read_only")
	if err != nil {
		// Reopened by ensure while the pod is still the site's.
		s.lastErr = err
		_ = s.db.Close()
		s.db = nil
		return
	}
	s.samples++
	if v == 1 {
		s.fenced++
	}
}

func (s *s48FenceSampler) close() {
	if s != nil && s.db != nil {
		s.db.Close()
	}
}

// s48VerifyOperatorRotation checks, after the re-seal, what the operator's
// rotation must leave: a key of the replica's own identity in the new
// escrow that the pre-rotation escrow lacks, super_read_only=1, and no
// GTID of the replica's own outside the primary's set.
func s48VerifyOperatorRotation(ctx context.Context, env *runner.Env, state *s48RunState, newEscrow string) error {
	after, err := s48EscrowInnoDBKeys(ctx, env, newEscrow)
	if err != nil {
		return err
	}
	replica, err := pgmysql.Open(ctx, env.Kube, env.Namespace, env.FG, state.replicaSite, env.Creds)
	if err != nil {
		return fmt.Errorf("open mysql on %s after the re-seal: %w", state.replicaSite, err)
	}
	defer replica.Close()
	uuid, err := replica.ScalarString(ctx, "SELECT @@server_uuid")
	if err != nil {
		return fmt.Errorf("read the server_uuid of %s: %w", state.replicaSite, err)
	}
	proof := internalmysql.InnoDBMasterKeysNotIn(after, strings.TrimSpace(uuid), state.baselineKeys)
	if len(proof) == 0 {
		return fmt.Errorf("escrow %s holds no InnoDB master key of %s (%s) that the pre-rotation escrow %s lacks: keys %v, baseline %v",
			newEscrow, state.replicaSite, uuid, state.sealedSecret, after, state.baselineKeys)
	}
	sro, err := replica.ScalarInt(ctx, "SELECT @@global.super_read_only")
	if err != nil {
		return fmt.Errorf("read super_read_only of %s: %w", state.replicaSite, err)
	}
	if sro != 1 {
		return fmt.Errorf("replica %s ended the rotation at super_read_only=%d, want 1", state.replicaSite, sro)
	}
	primary, err := pgmysql.Open(ctx, env.Kube, env.Namespace, env.FG, state.activeSite, env.Creds)
	if err != nil {
		return fmt.Errorf("open mysql on %s: %w", state.activeSite, err)
	}
	defer primary.Close()
	// Read the replica first: everything it has applied, the primary
	// still has when it is read afterwards.
	replicaSet, err := replica.GtidExecuted(ctx)
	if err != nil {
		return err
	}
	primarySet, err := primary.GtidExecuted(ctx)
	if err != nil {
		return err
	}
	subset, err := primary.ScalarInt(ctx, "SELECT GTID_SUBSET(?, ?)", replicaSet, primarySet)
	if err != nil {
		return fmt.Errorf("compare gtid sets: %w", err)
	}
	if subset != 1 {
		return fmt.Errorf("replica %s holds transactions the primary lacks after the rotation (an errant GTID): replica %s, primary %s",
			state.replicaSite, replicaSet, primarySet)
	}
	env.Logger.Info("operator rotation verified", "site", state.replicaSite, "newKeys", proof)
	return nil
}
