package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// An unreachable clone recipient (its MySQL does not answer) cannot be
// fenced, and nothing the operator can read proves its mysqld stopped: pod
// status and node heartbeats are reports an isolated host can outlive,
// and a host can keep serving after its Node object is deleted. The
// ordered update therefore never rolls such a recipient: it holds the roll
// and reports it with what Kubernetes says about the site's pods, for an
// administrator to act on outside the operator (cloneRecipientWriteGate,
// doctor playbook 55).

// CloneUnsealRollState reads, without changing anything, whether site's pod
// must still roll before a clone into it can start, and the site's pods.
// See CloneUnsealInspector. Reads are uncached.
func (r *MysqlFailoverGroupReconciler) CloneUnsealRollState(
	ctx context.Context, nn types.NamespacedName, site string,
) (CloneUnsealRollState, error) {
	var st CloneUnsealRollState
	reader := r.authorityReader()
	var fg v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &fg); err != nil {
		return st, fmt.Errorf("get failover group: %w", err)
	}
	if !fg.Spec.EncryptionEnabled() || fg.Status.EncryptionAtRest == nil {
		return st, nil
	}
	s := fg.Status.EncryptionAtRest.SiteEncryptionStatusByName(site)
	if s == nil || s.Phase != v1beta1.KeyringPhaseUnsealed || s.UnsealReason != v1beta1.UnsealReasonClone {
		return st, nil
	}
	var deploy appsv1.Deployment
	if err := reader.Get(ctx, types.NamespacedName{Namespace: nn.Namespace, Name: resourceName(nn.Name, site)}, &deploy); err != nil {
		if apierrors.IsNotFound(err) {
			return st, nil
		}
		return st, fmt.Errorf("get deployment of %s: %w", site, err)
	}
	if deploymentRendersUnsealedKeyring(&deploy) {
		return st, nil
	}
	st.AwaitingRoll = true
	pods, err := recipientPods(ctx, reader, &deploy)
	if err != nil {
		return st, err
	}
	for i := range pods {
		st.PodUIDs = append(st.PodUIDs, string(pods[i].UID))
		st.Diagnostics = append(st.Diagnostics, recipientPodDiagnostic(ctx, reader, &pods[i]))
	}
	return st, nil
}

// recipientPods returns the pods of deploy that may hold a mysqld: every
// pod its selector matches, of any ReplicaSet and terminating ones
// included, except those that Succeeded or Failed (stopped for good).
func recipientPods(ctx context.Context, reader client.Reader, deploy *appsv1.Deployment) ([]corev1.Pod, error) {
	selector, err := metav1.LabelSelectorAsSelector(deploy.Spec.Selector)
	if err != nil {
		return nil, fmt.Errorf("deployment %s selector: %w", deploy.Name, err)
	}
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(deploy.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, fmt.Errorf("list pods of deployment %s: %w", deploy.Name, err)
	}
	out := pods.Items[:0]
	for _, pod := range pods.Items {
		if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			out = append(out, pod)
		}
	}
	slices.SortFunc(out, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// recipientPodDiagnostic describes what Kubernetes reports about pod's
// mysqld, for the administrator who decides what to do about a held
// roll. It is never taken as proof: these are reports an isolated host can
// outlive.
func recipientPodDiagnostic(ctx context.Context, reader client.Reader, pod *corev1.Pod) string {
	state := "not reported"
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != "mysql" {
			continue
		}
		switch {
		case cs.State.Running != nil:
			state = "running"
		case cs.State.Waiting != nil:
			state = "waiting (" + cs.State.Waiting.Reason + ")"
		case cs.State.Terminated != nil:
			state = fmt.Sprintf("terminated (exit code %d)", cs.State.Terminated.ExitCode)
		}
	}
	node := "not scheduled"
	if pod.Spec.NodeName != "" {
		var n corev1.Node
		switch err := reader.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, &n); {
		case apierrors.IsNotFound(err):
			node = "node " + pod.Spec.NodeName + " (Node object deleted)"
		case err != nil:
			node = "node " + pod.Spec.NodeName + " (unreadable: " + err.Error() + ")"
		case nodeReady(&n):
			node = "node " + pod.Spec.NodeName + " (Ready)"
		default:
			node = "node " + pod.Spec.NodeName + " (not Ready)"
		}
	}
	terminating := ""
	if pod.DeletionTimestamp != nil {
		terminating = ", terminating"
	}
	return fmt.Sprintf("pod %s uid=%s on %s%s: mysql container last reported %s", pod.Name, pod.UID, node, terminating, state)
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

// ReportCloneRecipientHeld records that the roll of the clone recipient
// site waits because its MySQL does not answer, with what the operator
// can see of its pods.
func (r *MysqlFailoverGroupReconciler) ReportCloneRecipientHeld(
	ctx context.Context, nn types.NamespacedName, site string, st CloneUnsealRollState, why string,
) {
	if r.Recorder == nil {
		return
	}
	var fg v1beta1.MysqlFailoverGroup
	if err := r.Get(ctx, nn, &fg); err != nil {
		return
	}
	r.Recorder.Eventf(&fg, corev1.EventTypeWarning, v1beta1.EventCloneRecipientRollHeld, "%s", cloneRecipientHeldMessage(site, st, why))
}

// cloneRecipientHeldMessage is the CloneRecipientRollHeld text.
func cloneRecipientHeldMessage(site string, st CloneUnsealRollState, why string) string {
	pods := "no pods"
	if len(st.Diagnostics) > 0 {
		pods = strings.Join(st.Diagnostics, "; ")
	}
	return fmt.Sprintf("site %s: the clone into it waits for its pod to roll onto the writable keyring, and the roll is held: %s. "+
		"A recipient whose MySQL does not answer cannot be fenced and is never rolled automatically; the roll goes ahead once it answers. "+
		"Pods (as Kubernetes last reported them, not proof that mysqld stopped): %s. See doctor playbook 55.",
		site, why, pods)
}

// The reconciler is the topology manager's clone gate; a missing method
// would silently turn the clone-recipient roll off (the runner finds the
// interfaces by type assertion).
var (
	_ KeyringGate          = (*MysqlFailoverGroupReconciler)(nil)
	_ CloneUnsealInspector = (*MysqlFailoverGroupReconciler)(nil)
)
