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
// is seen fenced (super_read_only=1) while it is rotating, the sidecar is
// restarted alone once the unseal roll is ready (its safety net then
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

// s48NewOwnKeys returns the server's own InnoDB master keys (ownKeys, the
// comma-separated KEY_IDs of performance_schema.keyring_keys of its own
// identity) that baseline lacks. A rotation stores its key when it starts.
func s48NewOwnKeys(ownKeys string, baseline []string) []string {
	if ownKeys == "" || ownKeys == "NULL" {
		return nil
	}
	return internalmysql.InnoDBMasterKeysNotIn(strings.Split(ownKeys, ","), "", baseline)
}

// s48OwnKeysQuery lists the server's own InnoDB master keys.
const s48OwnKeysQuery = "SELECT IFNULL(GROUP_CONCAT(KEY_ID ORDER BY KEY_ID), '') FROM performance_schema.keyring_keys " +
	"WHERE KEY_ID LIKE CONCAT('INNODBKey-', @@server_uuid, '-%')"

// s48WaitWritablePodServing waits for the unseal roll's pod
// (s48IsWritablePod) to run its mysql and sidecar containers and its
// mysqld to accept SQL, over a connection bound to that pod, and returns
// both. Transient lookup failures are retried.
func s48WaitWritablePodServing(ctx context.Context, env *runner.Env, site, previous string) (*corev1.Pod, *pgmysql.SiteClient, error) {
	deadline := time.Now().Add(10 * time.Minute)
	var last error
	for {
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
				return pod, db, nil
			}
		}
		if time.Now().After(deadline) {
			return nil, nil, fmt.Errorf("the unseal roll of %s did not bring up a writable pod whose mysqld accepts SQL (last error: %v)", site, last)
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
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
// mysqld accepts SQL over db, and reports whether that landed before the
// operator's rotation: the server's own keys outside the baseline, read
// right after the kill, are none, so the rotation had not started when
// the sidecar died (a rotation stores its key when it starts). The
// restarted sidecar's safety net then fences the running mysqld, which
// made the sidecar's own rotation fail before #393. It then requires the
// same pod's sidecar to be seen restarting with the same mysqld (mysql
// container ID and restart count unchanged). injected false (the operator
// was quicker, or the seal roll replaced the pod before the restart was
// seen) lets the caller rotate again; a mysqld restarted by the injection
// fails the scenario.
func s48Inject(ctx context.Context, env *runner.Env, state *s48RunState, pod *corev1.Pod, db *pgmysql.SiteClient, sampler *s48FenceSampler) (bool, error) {
	site := state.replicaSite
	if err := s48KillSidecar(ctx, env, pod.Name); err != nil {
		return false, err
	}
	keys, err := db.ScalarString(ctx, s48OwnKeysQuery)
	if err != nil {
		env.Logger.Warn("cannot tell whether the sidecar restart preceded the operator's rotation", "site", site, "error", err)
		return false, nil
	}
	if started := s48NewOwnKeys(keys, state.baselineKeys); len(started) > 0 {
		env.Logger.Warn("the operator's rotation started before the sidecar was killed; another rotation injects it",
			"site", site, "pod", pod.Name, "newKeys", started)
		return false, nil
	}
	env.Logger.Info("killed the sidecar of the unseal roll's pod before the operator's rotation", "site", site, "pod", pod.Name)
	deadline := time.Now().Add(3 * time.Minute)
	for {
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
				switch {
				case mysqldRestarted:
					return false, fmt.Errorf("the mysql container of %s restarted while only its sidecar was killed", pod.Name)
				case confirmed:
					env.Logger.Info("sidecar restarted alone", "site", site, "pod", pod.Name, "restarts", s48SidecarRestarts(after))
					return true, nil
				}
			}
			if !found {
				env.Logger.Warn("the pod was replaced before its sidecar restart was seen; another rotation injects it", "site", site, "pod", pod.Name)
				return false, nil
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
