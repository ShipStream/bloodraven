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

// s48WaitRolledPod waits until site's MySQL pod is a pod other than
// previous (by UID) with every container ready, and returns its name.
func s48WaitRolledPod(ctx context.Context, env *runner.Env, site, previous string) (string, error) {
	deadline := time.Now().Add(10 * time.Minute)
	for {
		pod, err := env.Kube.GetSiteMysqlPod(ctx, env.Namespace, env.FG, site)
		if err == nil && string(pod.UID) != previous && s48AllContainersReady(pod) {
			return pod.Name, nil
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("the unseal roll of %s did not produce a ready pod (last error: %v)", site, err)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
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

// s48RestartSidecarOnly restarts only the sidecar container of pod: its
// process is killed, and the kubelet restarts that container alone. It
// waits until the restart count moved and the container is ready again,
// sampling the replica's fence meanwhile. A rotation that has already
// moved past Unsealed (it can be that quick on a small replica) is not
// injected into, and a seal roll that replaces the pod while the sidecar
// restarts is the rotation completing, not a failure: restarted is false
// then.
func s48RestartSidecarOnly(ctx context.Context, env *runner.Env, state *s48RunState, pod string, sampler *s48FenceSampler) (restarted bool, err error) {
	site := state.replicaSite
	pastUnsealed := func() (bool, string) {
		m, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
		if err != nil {
			return false, ""
		}
		return s48RotationPastUnsealed(m, site, state.sealedVersion)
	}
	if past, phase := pastUnsealed(); past {
		env.Logger.Warn("the rotation moved past Unsealed before the sidecar restart; not injecting", "site", site, "phase", phase)
		return false, nil
	}
	before, err := env.Kube.GetSiteMysqlPod(ctx, env.Namespace, env.FG, site)
	if err != nil {
		return false, err
	}
	restarts := s48SidecarRestarts(before)
	req := env.Kube.Kubernetes.CoreV1().RESTClient().Post().Namespace(env.Namespace).
		Resource("pods").Name(pod).SubResource("exec").VersionedParams(&corev1.PodExecOptions{
		Container: "mysql", Command: []string{"bash", "-c", s48SidecarKillScript}, Stderr: true,
	}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(env.Kube.Config, http.MethodPost, req.URL())
	if err != nil {
		return false, fmt.Errorf("create exec client for %s: %w", pod, err)
	}
	execCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var stderr bytes.Buffer
	if err := executor.StreamWithContext(execCtx, remotecommand.StreamOptions{Stderr: &stderr}); err != nil {
		if past, phase := pastUnsealed(); past {
			env.Logger.Warn("the seal roll replaced the pod before its sidecar could be killed", "site", site, "phase", phase, "error", err)
			return false, nil
		}
		return false, fmt.Errorf("kill the sidecar of %s (the mysql container must run as root): %w (%s)", pod, err, strings.TrimSpace(stderr.String()))
	}
	deadline := time.Now().Add(3 * time.Minute)
	for {
		sampler.sample(ctx)
		p, err := env.Kube.GetSiteMysqlPod(ctx, env.Namespace, env.FG, site)
		if err == nil && p.Name == pod && s48SidecarRestarts(p) > restarts && s48AllContainersReady(p) {
			env.Logger.Info("sidecar restarted alone", "site", site, "pod", pod, "restarts", s48SidecarRestarts(p))
			return true, nil
		}
		if err == nil && p.Name != pod {
			if past, phase := pastUnsealed(); past {
				env.Logger.Info("the seal roll replaced the pod while its sidecar restarted: the rotation completed", "site", site, "phase", phase)
				return false, nil
			}
			return false, fmt.Errorf("pod %s was replaced while only its sidecar was restarted, and the rotation has not moved past Unsealed", pod)
		}
		if time.Now().After(deadline) {
			return false, fmt.Errorf("the sidecar of %s did not restart and become ready (last error: %v)", pod, err)
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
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
