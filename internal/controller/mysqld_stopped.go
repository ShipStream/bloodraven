package controller

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// nodeLeaseNamespace holds each node's kubelet heartbeat Lease, named after
// the node.
const nodeLeaseNamespace = "kube-node-lease"

// kubeletStatusSettle is how long after it last wrote a pod's status the
// kubelet must have renewed its node Lease before the operator takes that
// status as current. The kubelet reconciles every pod's status with the
// API server at least every 10 seconds (its status manager's sync period),
// so a kubelet that kept renewing its Lease for this long after the last
// write would have written a container start in between.
const kubeletStatusSettle = 15 * time.Second

// deploymentMySQLMayRun returns the pods of deploy for which there is no
// positive evidence that no mysqld runs in them, each with why. The ordered
// update rolls a clone recipient whose MySQL does not answer only when it is
// empty (cloneRecipientWriteGate): such a server cannot be fenced, and a
// pod that is not Ready is no evidence (the -internal Service publishes
// not-ready addresses). Unknown or possibly stale runtime state counts as
// running. A pod is proven to run no mysqld when:
//
//   - it is not bound to a node: no container of it has run; or
//   - its Node object no longer exists: the assertion that the machine is
//     gone, on which Kubernetes' pod garbage collector deletes the pod; or
//   - its mysql container is reported Waiting or Terminated, its Node is
//     Ready (the node lifecycle controller turns Ready to Unknown once it
//     stops hearing from the kubelet), and the kubelet renewed its node
//     Lease at least kubeletStatusSettle after the pod's status was last
//     written. Both times are the API server's (managedFields), so the
//     comparison does not depend on the kubelet's clock or the operator's.
//
// A pod that no longer exists is not listed: it was deleted after the
// kubelet confirmed its containers stopped, or force-deleted, which is an
// administrator's or the garbage collector's assertion of the same. Pods
// that Succeeded or Failed have stopped for good.
//
// What the evidence cannot exclude is a mysqld that started after the
// kubelet's last status sync before its last Lease renewal, at most about
// 10 seconds plus the node controller's grace period (40 seconds by
// default) before the read. Such a server has just booted with read_only
// (mysqlLauncher) and stays fenced unless the operator names its site
// active, which it does not for a clone recipient.
func deploymentMySQLMayRun(ctx context.Context, reader client.Reader, deploy *appsv1.Deployment) ([]string, error) {
	selector, err := metav1.LabelSelectorAsSelector(deploy.Spec.Selector)
	if err != nil {
		return nil, fmt.Errorf("deployment %s selector: %w", deploy.Name, err)
	}
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(deploy.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, fmt.Errorf("list pods of deployment %s: %w", deploy.Name, err)
	}
	var mayRun []string
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		why, err := mysqldNotProvenStopped(ctx, reader, pod)
		if err != nil {
			return nil, err
		}
		if why != "" {
			mayRun = append(mayRun, pod.Name+" ("+why+")")
		}
	}
	return mayRun, nil
}

// mysqldNotProvenStopped returns why pod may run a mysqld, or "" when the
// evidence deploymentMySQLMayRun requires shows it does not.
func mysqldNotProvenStopped(ctx context.Context, reader client.Reader, pod *corev1.Pod) (string, error) {
	var mysqlStatus *corev1.ContainerStatus
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == "mysql" {
			mysqlStatus = &pod.Status.ContainerStatuses[i]
		}
	}
	if mysqlStatus != nil && mysqlStatus.State.Running != nil {
		return "its mysql container is running", nil
	}
	if pod.Spec.NodeName == "" {
		return "", nil
	}
	var node corev1.Node
	switch err := reader.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, &node); {
	case apierrors.IsNotFound(err):
		return "", nil
	case err != nil:
		return "", fmt.Errorf("get node %s of pod %s: %w", pod.Spec.NodeName, pod.Name, err)
	}
	switch {
	case mysqlStatus == nil:
		return "the kubelet has not reported its mysql container", nil
	case mysqlStatus.State.Waiting == nil && mysqlStatus.State.Terminated == nil:
		return "its mysql container's state is unknown", nil
	}
	if !nodeReady(&node) {
		return fmt.Sprintf("its node %s is not Ready, so its kubelet's last report may be stale", node.Name), nil
	}
	statusAt := lastWrite(pod.ManagedFields, "status")
	if statusAt.IsZero() {
		return "when its status was last written is unknown", nil
	}
	var lease coordinationv1.Lease
	switch err := reader.Get(ctx, types.NamespacedName{Namespace: nodeLeaseNamespace, Name: node.Name}, &lease); {
	case apierrors.IsNotFound(err):
		return fmt.Sprintf("its node %s has no heartbeat Lease", node.Name), nil
	case err != nil:
		return "", fmt.Errorf("get the heartbeat Lease of node %s: %w", node.Name, err)
	}
	renewedAt := lastWrite(lease.ManagedFields, "")
	if renewedAt.Before(statusAt.Add(kubeletStatusSettle)) {
		return fmt.Sprintf("its kubelet has not renewed its node Lease %s after it last reported the pod (status written %s, Lease renewed %s)",
			kubeletStatusSettle, statusAt.UTC().Format(time.RFC3339), renewedAt.UTC().Format(time.RFC3339)), nil
	}
	return "", nil
}

// nodeReady reports whether node's Ready condition is True.
func nodeReady(node *corev1.Node) bool {
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// lastWrite is the latest time the API server recorded a write in fields
// to subresource ("" for the object itself), or the zero time.
func lastWrite(fields []metav1.ManagedFieldsEntry, subresource string) time.Time {
	var at time.Time
	for _, f := range fields {
		if f.Subresource == subresource && f.Time != nil && f.Time.After(at) {
			at = f.Time.Time
		}
	}
	return at
}
