package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// An unreachable clone recipient (its MySQL does not answer) cannot be
// fenced, and nothing the operator can read proves its mysqld stopped: pod
// status and node heartbeats are reports that an isolated host can outlive,
// and a host can keep serving after its Node object is deleted. The
// ordered update therefore never rolls such a recipient on its own. An
// administrator who has verified, outside Kubernetes, that the host is
// powered off or fenced says so with ConfirmRecipientStoppedAnnotation,
// naming the clone request waiting now and the site's pods by UID; the
// update rolls the site once on it and removes it
// (cloneRecipientWriteGate, judgeStopConfirmation).

// errRecipientStoppedConfirmationChanged reports that the annotation no
// longer holds the value the update was about to use.
var errRecipientStoppedConfirmationChanged = errors.New("the confirm-recipient-stopped annotation changed")

// recipientStoppedConfirmationFormat is the annotation's value format.
const recipientStoppedConfirmationFormat = "<site>:request=<request>:uid=<pod UID>[,<pod UID>...]"

// parseRecipientStoppedConfirmation parses
// `<site>:request=<request>:uid=<uid>[,<uid>...]`. site is returned
// whenever the value has one, also with an error.
func parseRecipientStoppedConfirmation(v string) (site, request string, uids []string, err error) {
	parts := strings.Split(strings.TrimSpace(v), ":")
	site = parts[0]
	bad := fmt.Errorf("%q is not %s", v, recipientStoppedConfirmationFormat)
	if site == "" || len(parts) != 3 {
		return site, "", nil, bad
	}
	request, ok := strings.CutPrefix(parts[1], "request=")
	if !ok || request == "" {
		return site, "", nil, bad
	}
	list, ok := strings.CutPrefix(parts[2], "uid=")
	if !ok {
		return site, "", nil, bad
	}
	for _, u := range strings.Split(list, ",") {
		if u = strings.TrimSpace(u); u != "" && !slices.Contains(uids, u) {
			uids = append(uids, u)
		}
	}
	if len(uids) == 0 {
		return site, "", nil, fmt.Errorf("%q names no pod UID", v)
	}
	return site, request, uids, nil
}

// CloneUnsealRollState reads, without changing anything, whether site's pod
// must still roll before a clone into it can start, the site's pods, and
// the administrator's confirmation that they are stopped, if any. See
// CloneUnsealInspector. Reads are uncached.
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
	value := fg.Annotations[v1beta1.ConfirmRecipientStoppedAnnotation]
	if value == "" {
		return st, nil
	}
	named, request, uids, perr := parseRecipientStoppedConfirmation(value)
	if named != site {
		return st, nil
	}
	st.StopConfirmation = value
	if perr != nil {
		st.StopConfirmationProblem = perr.Error()
		return st, nil
	}
	// Whether it applies (the request waiting now, exactly these pods) is
	// the topology manager's to judge: only it knows the request
	// (judgeStopConfirmation).
	st.StopConfirmationRequest, st.StopConfirmationUIDs = request, uids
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
// mysqld, for the administrator who decides whether to confirm it stopped.
// It is never taken as proof: these are reports an isolated host can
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

// ResolveRecipientStoppedConfirmation removes the
// ConfirmRecipientStoppedAnnotation from the group if it still reads value,
// and records why: used (the update is about to roll the site on it) or
// rejected for why. Using a value that is no longer there fails with
// errRecipientStoppedConfirmationChanged, so a confirmation is used at most
// once and never after it was changed or withdrawn; rejecting one that is
// gone succeeds.
func (r *MysqlFailoverGroupReconciler) ResolveRecipientStoppedConfirmation(
	ctx context.Context, nn types.NamespacedName, site, value string, used bool, why string,
) error {
	reader := r.authorityReader()
	removed := false
	err := k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fg v1beta1.MysqlFailoverGroup
		if err := reader.Get(ctx, nn, &fg); err != nil {
			return err
		}
		if fg.Annotations[v1beta1.ConfirmRecipientStoppedAnnotation] != value {
			return nil
		}
		base := fg.DeepCopy()
		delete(fg.Annotations, v1beta1.ConfirmRecipientStoppedAnnotation)
		if err := r.Patch(ctx, &fg, metadataPatch(base)); err != nil {
			return err
		}
		removed = true
		if r.Recorder != nil {
			if used {
				r.Recorder.Eventf(&fg, corev1.EventTypeNormal, v1beta1.EventRecipientStoppedConfirmationUsed,
					"site %s: rolling the unreachable clone recipient on the administrator's confirmation that its pods (%s) are stopped",
					site, value)
			} else {
				r.Recorder.Eventf(&fg, corev1.EventTypeWarning, v1beta1.EventRecipientStoppedConfirmationRejected,
					"site %s: removed %s=%s without using it: %s", site, v1beta1.ConfirmRecipientStoppedAnnotation, value, why)
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("remove the confirm-recipient-stopped annotation: %w", err)
	}
	if used && !removed {
		return errRecipientStoppedConfirmationChanged
	}
	return nil
}

// ReportCloneRecipientHeld records that the roll of the clone recipient
// site waits because its MySQL does not answer, with what the operator
// can see of its pods and the annotation that would let it go ahead.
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
	r.Recorder.Eventf(&fg, corev1.EventTypeWarning, v1beta1.EventCloneRecipientRollHeld, "%s", cloneRecipientHeldMessage(&fg, site, st, why))
}

// cloneRecipientHeldMessage is the CloneRecipientRollHeld text.
func cloneRecipientHeldMessage(fg *v1beta1.MysqlFailoverGroup, site string, st CloneUnsealRollState, why string) string {
	pods := "no pods"
	if len(st.Diagnostics) > 0 {
		pods = strings.Join(st.Diagnostics, "; ")
	}
	msg := fmt.Sprintf("site %s: the clone into it waits for its pod to roll onto the writable keyring, and the roll is held: %s. "+
		"A recipient whose MySQL does not answer cannot be fenced and is never rolled automatically. Pods: %s.",
		site, why, pods)
	if len(st.PodUIDs) == 0 || st.RequestID == "" {
		return msg + " The site has no pod yet: wait for its Deployment to create one; this Event then names it."
	}
	return msg + fmt.Sprintf(" Only after verifying that the host is powered off or fenced at the infrastructure level: "+
		"kubectl annotate mfg %s -n %s %s=%s:request=%s:uid=%s "+
		"(request %s is this clone's wait; it changes when the request is withdrawn or finishes, the operator restarts, or the site answers)",
		fg.Name, fg.Namespace, v1beta1.ConfirmRecipientStoppedAnnotation, site, st.RequestID, strings.Join(st.PodUIDs, ","), st.RequestID)
}

// sweepRecipientStoppedConfirmation removes a confirm-recipient-stopped
// annotation that cannot apply: it does not parse, or no clone waits for
// the site it names (not an encrypted site Unsealed for a clone). Left in
// place, a confirmation would outlive the outage it was given for and
// could let a later clone roll a host that came back.
func (r *MysqlFailoverGroupReconciler) sweepRecipientStoppedConfirmation(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	value := fg.Annotations[v1beta1.ConfirmRecipientStoppedAnnotation]
	if value == "" {
		return nil
	}
	site, _, _, err := parseRecipientStoppedConfirmation(value)
	why := ""
	switch {
	case err != nil:
		why = err.Error()
	case fg.Spec.SiteByName(site) == nil:
		why = fmt.Sprintf("the group has no site %q", site)
	case !fg.Spec.EncryptionEnabled() || fg.Status.EncryptionAtRest == nil:
		why = "no clone waits for the site's pod to roll (encryption at rest is off)"
	default:
		s := fg.Status.EncryptionAtRest.SiteEncryptionStatusByName(site)
		if s == nil || s.Phase != v1beta1.KeyringPhaseUnsealed || s.UnsealReason != v1beta1.UnsealReasonClone {
			why = "no clone waits for the site's pod to roll"
		}
	}
	if why == "" {
		return nil
	}
	return r.ResolveRecipientStoppedConfirmation(ctx, client.ObjectKeyFromObject(fg), site, value, false, why)
}
