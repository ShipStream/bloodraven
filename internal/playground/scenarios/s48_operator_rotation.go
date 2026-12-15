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

// s48RotationPastUnsealed reports whether site's rotation has moved past
// Unsealed: Escrowed, or Sealed again on a version after sealedVersion.
// Its seal roll then replaces the pod, which is the rotation succeeding.
func s48RotationPastUnsealed(m *v1beta1.MysqlFailoverGroup, site string, sealedVersion int32) (bool, string) {
	s := m.Status.EncryptionAtRest.SiteEncryptionStatusByName(site)
	switch {
	case s == nil:
		return false, ""
	case s.Phase == v1beta1.KeyringPhaseEscrowed && s.UnsealReason == v1beta1.UnsealReasonRotation:
		return true, string(s.Phase)
	case s.Phase == v1beta1.KeyringPhaseSealed && s.KeyringVersion > sealedVersion:
		return true, fmt.Sprintf("%s v%d", s.Phase, s.KeyringVersion)
	}
	return false, string(s.Phase)
}

// s48InjectionAttempts is how many rotations scenario 48 runs, at most,
// to inject the sidecar-only restart before the operator's rotation can
// run. One is enough unless the pod became Ready before the injection.
const s48InjectionAttempts = 3

// s48ContainerRunning reports whether pod's container name is running.
func s48ContainerRunning(pod *corev1.Pod, name string) bool {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == name && cs.State.Running != nil {
			return true
		}
	}
	return false
}

// s48PodReady reports pod's Ready condition.
func s48PodReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// s48InjectBeforeReady waits for the unseal roll's pod (a pod other than
// previous, by UID) to run both its mysql and sidecar containers, and
// kills the sidecar while that pod is not Ready yet. The operator asks
// for the replica's rotation only once the Deployment is ready on the
// writable rendering (ReadyReplicas >= 1, and the mysql Deployment
// recreates its pod), so a sidecar killed before the pod is Ready restarts
// before the operator's rotation can begin: its safety net then fences a
// running mysqld, which made the sidecar's own rotation fail before #393,
// and the operator must rotate anyway. injected is false when the pod was
// already Ready (the window was missed); the caller runs another rotation
// then. Transient lookup failures (no pod between the old pod's deletion
// and the new one's creation) are retried.
func s48InjectBeforeReady(ctx context.Context, env *runner.Env, site, previous string) (pod *corev1.Pod, injected bool, err error) {
	deadline := time.Now().Add(10 * time.Minute)
	for {
		p, lookupErr := env.Kube.GetSiteMysqlPod(ctx, env.Namespace, env.FG, site)
		if lookupErr == nil && string(p.UID) != previous && p.DeletionTimestamp == nil {
			if s48PodReady(p) {
				env.Logger.Warn("the unseal roll's pod was Ready before the sidecar could be killed; another rotation injects it",
					"site", site, "pod", p.Name)
				return p, false, nil
			}
			if s48ContainerRunning(p, "mysql") && s48ContainerRunning(p, "sidecar") {
				if err := s48KillSidecar(ctx, env, p.Name); err != nil {
					return nil, false, err
				}
				env.Logger.Info("killed the sidecar of the unseal roll's pod before it was Ready", "site", site, "pod", p.Name,
					"restarts", s48SidecarRestarts(p))
				return p, true, nil
			}
		}
		if time.Now().After(deadline) {
			return nil, false, fmt.Errorf("the unseal roll of %s did not start its containers (last error: %v)", site, lookupErr)
		}
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-time.After(200 * time.Millisecond):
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

// s48WaitSidecarRestarted waits until pod's sidecar restart count moved
// past restarts and every container is ready, sampling the replica's
// fence meanwhile. Transient lookup failures are retried. A seal roll that
// replaces the pod first is the rotation completing (pastUnsealed);
// anything else that replaces it fails the scenario.
func s48WaitSidecarRestarted(ctx context.Context, env *runner.Env, state *s48RunState, pod *corev1.Pod, sampler *s48FenceSampler) error {
	site := state.replicaSite
	deadline := time.Now().Add(3 * time.Minute)
	for {
		sampler.ensure(ctx, env, site)
		sampler.sample(ctx)
		p, err := env.Kube.GetSiteMysqlPod(ctx, env.Namespace, env.FG, site)
		switch {
		case err == nil && p.UID == pod.UID && s48SidecarRestarts(p) > s48SidecarRestarts(pod) && s48AllContainersReady(p):
			env.Logger.Info("sidecar restarted alone", "site", site, "pod", p.Name, "restarts", s48SidecarRestarts(p))
			return nil
		case err == nil && p.UID != pod.UID:
			m, mErr := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if mErr == nil {
				if past, phase := s48RotationPastUnsealed(m, site, state.sealedVersion); past {
					env.Logger.Info("the seal roll replaced the pod while its sidecar restarted: the rotation completed", "site", site, "phase", phase)
					return nil
				}
			}
			return fmt.Errorf("pod %s was replaced while only its sidecar was restarted, and the rotation has not moved past Unsealed", pod.Name)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the sidecar of %s did not restart and become ready (last error: %v)", pod.Name, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// s48FenceSampler samples a site's @@super_read_only, best effort, while
// a rotation is in flight. A sample that fails (the seal roll replaces
// the pod) is skipped. A nil sampler samples nothing.
type s48FenceSampler struct {
	db      *pgmysql.SiteClient
	samples int
	fenced  int
	lastErr error
}

// ensure opens the sampler's connection to site when it has none yet,
// best effort: a replica whose mysqld does not accept connections yet is
// asked again on the next call.
func (s *s48FenceSampler) ensure(ctx context.Context, env *runner.Env, site string) {
	if s == nil || s.db != nil {
		return
	}
	db, err := pgmysql.Open(ctx, env.Kube, env.Namespace, env.FG, site, env.Creds)
	if err != nil {
		s.lastErr = err
		return
	}
	s.db = db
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
