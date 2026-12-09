package scenarios

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func init() {
	runner.Register(scenario83ClaimOnReadOnlyNode())
}

const (
	s83ID       = "83-claim-on-read-only-node"
	s83Claim    = "s83-read-only-node-claim"
	s83Consumer = "s83-read-only-node-consumer"
	s83Wait     = 90 * time.Second
)

// scenario83ClaimOnReadOnlyNode checks what setup.sh and the reset do for the
// local-path provisioner (#294): a claim first consumed on a node that
// carries the operator's NoExecute db-readonly taint is provisioned, and its
// volume is deleted again, while the taint stays on the node. Both are done
// by a helper pod on that node, which the taint evicts unless the helper pod
// template tolerates it. setup.sh's PVC wait strips the taints and the reset
// binds manual volumes, so nothing else in the smoke profile provisions on a
// tainted node.
func scenario83ClaimOnReadOnlyNode() runner.Scenario {
	return runner.Scenario{
		ID:    s83ID,
		Title: "A claim on a read-only site's tainted node is provisioned and deleted",
		Hypothesis: "A playground-fast claim whose consumer is pinned to the replica's node, which carries the " +
			"operator's `<namespace>.db-readonly.bloodraven.shipstream.io/<group>:NoExecute` taint, binds to a volume on " +
			"that node within 90 s, and its volume is deleted within 90 s of the claim, with the taint in place throughout.",
		Risk:     "low",
		DocLink:  "playground/chaos-scenarios.md#83-claim-on-read-only-node",
		Timeout:  5 * time.Minute,
		Precheck: AssertHealthyBaseline,
		Steps: []runner.Step{
			s83ProvisionOnReadOnlyNode(),
			s83VerifyBoundOnTaintedNode(),
			s83VerifyVolumeDeleted(),
		},
		Cleanup: s83Cleanup,
	}
}

func s83ProvisionOnReadOnlyNode() runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "create a claim and a consumer pinned to the replica's tainted node",
		Do: func(ctx context.Context, env *runner.Env) error {
			_, replica, err := activeAndReplica(ctx, env)
			if err != nil {
				return err
			}
			pod, err := env.Kube.GetSiteMysqlPod(ctx, env.Namespace, env.FG, replica)
			if err != nil {
				return err
			}
			node := pod.Spec.NodeName
			if node == "" {
				return fmt.Errorf("replica %s pod %s has no node", replica, pod.Name)
			}
			taint := v1beta1.ReadOnlyTaintKey(env.Namespace, env.FG)
			if err := s83RequireTaint(ctx, env, node, taint); err != nil {
				return err
			}
			if err := ctxStash(ctx, env, "node", node); err != nil {
				return err
			}
			env.Capture.Note(fmt.Sprintf("replica=%s node=%s taint=%s", replica, node, taint))

			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			labels := map[string]string{
				"playground.bloodraven.shipstream.io/scenario":       s83ID,
				"playground.bloodraven.shipstream.io/created-by-e2e": "true",
			}
			storageClass := "playground-fast"
			claim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: s83Claim, Namespace: env.Namespace, Labels: labels},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					StorageClassName: &storageClass,
					Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{
						corev1.ResourceStorage: resource.MustParse("16Mi"),
					}},
				},
			}
			if _, err := env.Kube.Kubernetes.CoreV1().PersistentVolumeClaims(env.Namespace).Create(ctx, claim, metav1.CreateOptions{}); err != nil {
				return fmt.Errorf("create claim %s: %w", s83Claim, err)
			}
			deadlineSeconds := int64(600)
			consumer := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: s83Consumer, Namespace: env.Namespace, Labels: labels},
				Spec: corev1.PodSpec{
					RestartPolicy:         corev1.RestartPolicyNever,
					ActiveDeadlineSeconds: &deadlineSeconds,
					// Scheduled, not nodeName: a WaitForFirstConsumer claim is
					// only provisioned for a pod the scheduler places.
					NodeSelector:     map[string]string{corev1.LabelHostname: node},
					ImagePullSecrets: mfg.Spec.ImagePullSecrets,
					Tolerations: []corev1.Toleration{{
						Key: taint, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute,
					}},
					Containers: []corev1.Container{{
						Name: "consumer", Image: mfg.Spec.Image, ImagePullPolicy: corev1.PullIfNotPresent,
						Command:      []string{"sleep", "600"},
						VolumeMounts: []corev1.VolumeMount{{Name: "claim", MountPath: "/claim"}},
					}},
					Volumes: []corev1.Volume{{Name: "claim", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: s83Claim},
					}}},
				},
			}
			if _, err := env.Kube.Kubernetes.CoreV1().Pods(env.Namespace).Create(ctx, consumer, metav1.CreateOptions{}); err != nil {
				return fmt.Errorf("create consumer %s: %w", s83Consumer, err)
			}
			return nil
		},
	}
}

func s83VerifyBoundOnTaintedNode() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  "the claim binds to a volume on the tainted node",
		Do: func(ctx context.Context, env *runner.Env) error {
			node := stashGet(env, "node")
			pvcs := env.Kube.Kubernetes.CoreV1().PersistentVolumeClaims(env.Namespace)
			var last string
			deadline := time.Now().Add(s83Wait)
			for {
				pvc, err := pvcs.Get(ctx, s83Claim, metav1.GetOptions{})
				if err != nil {
					return err
				}
				if pvc.Status.Phase == corev1.ClaimBound {
					pv, err := env.Kube.Kubernetes.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
					if err != nil {
						return err
					}
					if got := s83VolumeNode(pv); got != "" && got != node {
						return fmt.Errorf("volume %s is on node %q, want %q", pv.Name, got, node)
					}
					if err := ctxStash(ctx, env, "volume", pv.Name); err != nil {
						return err
					}
					env.Capture.Note(fmt.Sprintf("claim %s bound to %s on %s", s83Claim, pv.Name, node))
					return s83RequireTaint(ctx, env, node, v1beta1.ReadOnlyTaintKey(env.Namespace, env.FG))
				}
				last = fmt.Sprintf("phase=%s %s", pvc.Status.Phase, s83ClaimEvents(ctx, env))
				if time.Now().After(deadline) {
					return fmt.Errorf("claim %s not bound within %s on tainted node %s (%s); a helper pod that does not tolerate the db-readonly taint is evicted there: run ./playground/reset-mysql.sh or ./playground/setup.sh", s83Claim, s83Wait, node, last)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(2 * time.Second):
				}
			}
		},
	}
}

func s83VerifyVolumeDeleted() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  "the claim's volume is deleted from the tainted node",
		Do: func(ctx context.Context, env *runner.Env) error {
			node, volume := stashGet(env, "node"), stashGet(env, "volume")
			if err := s83DeleteObjects(ctx, env); err != nil {
				return err
			}
			deadline := time.Now().Add(s83Wait)
			for {
				pv, err := env.Kube.Kubernetes.CoreV1().PersistentVolumes().Get(ctx, volume, metav1.GetOptions{})
				if apierrors.IsNotFound(err) {
					env.Capture.Note(fmt.Sprintf("volume %s deleted", volume))
					return s83RequireTaint(ctx, env, node, v1beta1.ReadOnlyTaintKey(env.Namespace, env.FG))
				}
				if err != nil {
					return err
				}
				if time.Now().After(deadline) {
					return fmt.Errorf("volume %s not deleted within %s of its claim (phase=%s) on tainted node %s; the local-path helper pod that removes it is evicted there unless it tolerates the db-readonly taint", volume, s83Wait, pv.Status.Phase, node)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(2 * time.Second):
				}
			}
		},
	}
}

func s83Cleanup(ctx context.Context, env *runner.Env) error {
	return s83DeleteObjects(ctx, env)
}

func s83DeleteObjects(ctx context.Context, env *runner.Env) error {
	grace := int64(0)
	if err := env.Kube.Kubernetes.CoreV1().Pods(env.Namespace).Delete(ctx, s83Consumer, metav1.DeleteOptions{GracePeriodSeconds: &grace}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete %s: %w", s83Consumer, err)
	}
	if err := env.Kube.Kubernetes.CoreV1().PersistentVolumeClaims(env.Namespace).Delete(ctx, s83Claim, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete %s: %w", s83Claim, err)
	}
	return nil
}

func s83RequireTaint(ctx context.Context, env *runner.Env, node, key string) error {
	n, err := env.Kube.Kubernetes.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{})
	if err != nil {
		return err
	}
	for _, t := range n.Spec.Taints {
		if t.Key == key && t.Effect == corev1.TaintEffectNoExecute {
			return nil
		}
	}
	return fmt.Errorf("node %s does not carry %s:NoExecute; the check needs a read-only site's tainted node", node, key)
}

// s83VolumeNode returns the node a local volume's node affinity names, or ""
// when it names none (a provisioner that is not node-local).
func s83VolumeNode(pv *corev1.PersistentVolume) string {
	if pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil {
		return ""
	}
	for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == corev1.LabelHostname && expr.Operator == corev1.NodeSelectorOpIn && len(expr.Values) == 1 {
				return expr.Values[0]
			}
		}
	}
	return ""
}

func s83ClaimEvents(ctx context.Context, env *runner.Env) string {
	events, err := env.Kube.Kubernetes.CoreV1().Events(env.Namespace).List(ctx, metav1.ListOptions{
		FieldSelector: "involvedObject.kind=PersistentVolumeClaim,involvedObject.name=" + s83Claim,
	})
	if err != nil || len(events.Items) == 0 {
		return "no events"
	}
	last := events.Items[len(events.Items)-1]
	return fmt.Sprintf("last event %s: %s", last.Reason, last.Message)
}
