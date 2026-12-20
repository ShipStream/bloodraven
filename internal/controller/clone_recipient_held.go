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
// doctor playbook 55). The one exception is a recipient whose every pod
// proves that its last start found no data a mysqld wrote and ran no
// mysqld (podRefusedSealedFirstBoot), and whose MySQL gave no answer in
// the attempt: a sealed site that lost its data volume. Those pods are read
// uncached right before the write.

// CloneUnsealRollState reads, without changing anything, whether site's pod
// must still roll before a clone into it can start, and the site's pods,
// or whether its seal roll is due after an abandoned clone hold
// (ResealDue). See CloneUnsealInspector. Reads are uncached.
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
	if s == nil {
		return st, nil
	}
	cloneHeld := s.Phase == v1beta1.KeyringPhaseUnsealed && s.UnsealReason == v1beta1.UnsealReasonClone
	resealing := s.Phase == v1beta1.KeyringPhaseEscrowed && s.UnsealReason == v1beta1.UnsealReasonCloneAbandoned
	if !cloneHeld && !resealing {
		return st, nil
	}
	st.Held = cloneHeld
	var deploy appsv1.Deployment
	if err := reader.Get(ctx, types.NamespacedName{Namespace: nn.Namespace, Name: resourceName(nn.Name, site)}, &deploy); err != nil {
		if apierrors.IsNotFound(err) {
			return st, nil
		}
		return st, fmt.Errorf("get deployment of %s: %w", site, err)
	}
	st.Rolling = deploymentRolling(&deploy)
	if resealing {
		// Escrowed after an abandoned clone hold, its pod still on the
		// writable keyring: the seal roll is due.
		st.ResealDue = deploymentRendersUnsealedKeyring(&deploy)
		return st, nil
	}
	if deploymentRendersUnsealedKeyring(&deploy) {
		return st, nil
	}
	st.AwaitingRoll = true
	pods, err := recipientPods(ctx, reader, &deploy)
	if err != nil {
		return st, err
	}
	st.NeverInitialized = len(pods) > 0
	for i := range pods {
		st.PodUIDs = append(st.PodUIDs, string(pods[i].UID))
		st.Diagnostics = append(st.Diagnostics, recipientPodDiagnostic(ctx, reader, &pods[i]))
		if !podRefusedSealedFirstBoot(&pods[i]) {
			st.NeverInitialized = false
		}
	}
	return st, nil
}

// SealedSiteNeverInitialized reports whether site lost its data volume
// while sealed and waits to be cloned into: its keyring is not Failed, its
// Deployment still renders the sealed keyring, and every pod of it (at
// least one) is a sealed pod whose mysql container refused to initialize
// an empty data directory (podRefusedSealedFirstBoot).
//
// It only selects the site for the clone that unseals it. The ordered
// update proves the pods again, uncached, before it rolls the site
// (CloneUnsealRollState.NeverInitialized). Once the Deployment renders the
// writable keyring it reports false, read uncached, so a stale cached pod
// never vouches for the rolled one: the rolled pod is cloned into only
// once it answers and detectEmptySite finds it empty.
//
// A site whose keyring is Failed is not taken: its escrow is missing or
// does not match its record, and the writable pod would be seeded from it.
// Nor is a site of a group that updates with Recreate: the ordered update's
// write gate, which proves the pods again right before the write, does not
// run there, and the reconciler would apply the unseal on this read alone.
// Both need an administrator's reclone (doctor playbook 58).
func (r *MysqlFailoverGroupReconciler) SealedSiteNeverInitialized(ctx context.Context, nn types.NamespacedName, site string) (bool, error) {
	reader := r.authorityReader()
	var fg v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &fg); err != nil {
		return false, fmt.Errorf("get failover group: %w", err)
	}
	if !fg.Spec.EncryptionEnabled() || fg.Spec.UpdateStrategy.EffectiveType() == v1beta1.UpdateStrategyRecreate {
		return false, nil
	}
	if fg.Status.EncryptionAtRest != nil {
		if s := fg.Status.EncryptionAtRest.SiteEncryptionStatusByName(site); s != nil && s.Phase == v1beta1.KeyringPhaseFailed {
			return false, nil
		}
	}
	var deploy appsv1.Deployment
	if err := reader.Get(ctx, types.NamespacedName{Namespace: nn.Namespace, Name: resourceName(nn.Name, site)}, &deploy); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("get deployment of %s: %w", site, err)
	}
	if deploymentRendersUnsealedKeyring(&deploy) {
		return false, nil
	}
	pods, err := recipientPods(ctx, r.Client, &deploy)
	if err != nil || len(pods) == 0 {
		return false, err
	}
	for i := range pods {
		if !podRefusedSealedFirstBoot(&pods[i]) {
			return false, nil
		}
	}
	return true, nil
}

// podRefusedSealedFirstBoot reports whether pod proves that it never ran a
// mysqld: it renders the sealed keyring (a Secret volume, mounted
// read-only into the mysql container), its mysql container is not running
// and last ended with the launcher's refusal to initialize a data
// directory it proved empty on that keyring (sealedFirstBootGuardScript:
// exit code and the termination message's reason), and no container but
// the operator's own mounts the data volume.
//
// What it proves is that start: the launcher found mysqld's datadir with
// nothing a mysqld writes in it. A pod's volumes cannot change, so every
// later start of the same pod finds the keyring read-only and refuses
// again, until something other than a mysqld writes into the volume, which
// the operator's containers never do on an uninitialized directory (the
// config init container writes there only into an initialized one). A
// container of spec.extraContainers or spec.extraInitContainers, or an
// ephemeral container, could, so a pod with one that mounts the data
// volume is never taken. The rest is assumed of the volume: that it does
// not change under the pod by other means (another pod sharing it is
// covered, since every pod of the site must pass). A container caught
// running is not taken, even though it can only be on its way to refusing
// again.
func podRefusedSealedFirstBoot(pod *corev1.Pod) bool {
	sealed := false
	for _, v := range pod.Spec.Volumes {
		if v.Name == keyringVolumeName {
			sealed = v.Secret != nil
		}
	}
	if !sealed {
		return false
	}
	mounted := false
	for _, c := range pod.Spec.Containers {
		if c.Name != "mysql" {
			continue
		}
		for _, m := range c.VolumeMounts {
			if m.Name == keyringVolumeName {
				if !m.ReadOnly {
					return false
				}
				mounted = true
			}
		}
	}
	if !mounted || foreignDataVolumeMount(pod) {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != "mysql" {
			continue
		}
		if cs.State.Running != nil {
			return false
		}
		last := cs.State.Terminated
		if last == nil {
			last = cs.LastTerminationState.Terminated
		}
		return last != nil && last.ExitCode == mysqlSealedUninitializedExitCode &&
			strings.HasPrefix(last.Message, mysqlSealedUninitializedReason+":")
	}
	return false
}

// operatorDataVolumeContainers are the containers of a site's pod that the
// operator renders with the data volume mounted: mysql, the sidecar, and
// the config init container.
var operatorDataVolumeContainers = map[string]bool{"mysql": true, "sidecar": true, "init": true}

// foreignDataVolumeMount reports whether a container the operator does not
// render (an extra, extra init or ephemeral container) mounts pod's data
// volume.
func foreignDataVolumeMount(pod *corev1.Pod) bool {
	mountsData := func(mounts []corev1.VolumeMount) bool {
		for _, m := range mounts {
			if m.Name == mysqlDataVolumeName {
				return true
			}
		}
		return false
	}
	for _, list := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for _, c := range list {
			if !operatorDataVolumeContainers[c.Name] && mountsData(c.VolumeMounts) {
				return true
			}
		}
	}
	for _, c := range pod.Spec.EphemeralContainers {
		if mountsData(c.VolumeMounts) {
			return true
		}
	}
	return false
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
	if podRefusedSealedFirstBoot(pod) {
		state += ", after refusing to initialize an empty data directory on the sealed keyring"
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
		"A recipient whose MySQL does not answer cannot be fenced and is not rolled; the roll goes ahead once it answers, "+
		"or once every pod of it shows the sealed first-boot refusal (exit code 78, %s: a sealed site that lost its data volume, see doctor playbook 58). "+
		"Pods (as Kubernetes last reported them, not proof that mysqld stopped): %s. See doctor playbook 55.",
		site, why, mysqlSealedUninitializedReason, pods)
}

// errAbandonedCloneHoldKept reports that ReleaseAbandonedCloneHold left the
// hold in place on purpose: the site cannot be sealed again from what it
// has.
var errAbandonedCloneHoldKept = errors.New("clone keyring hold kept")

// ReleaseAbandonedCloneHold releases the Clone keyring hold of site, whose
// clone was dropped before it started or whose bootstrap did not complete
// (CloneHoldAbandoner). A site that is not held for a clone is left alone.
//
// A site whose Deployment does not render the writable keyring never rolled
// for the clone: its pod still runs the sealed rendering, projected
// read-only from the escrow the status records, and nothing was written to
// its keyring. It goes straight back to Sealed against that escrow, once
// the escrow Secret is confirmed to hold the recorded digest; the sealed
// drift check then confirms it against MySQL. One whose escrow is missing
// or changed (a reclone asked for after the keyring was lost) cannot be
// sealed again, and keeps its hold (errAbandonedCloneHoldKept).
//
// A site whose pod did roll onto the writable, memory-backed keyring goes
// back to Unsealed with UnsealReason=CloneAbandoned: its running keyring is
// escrowed and recorded, and the ordered update then reseals it, after
// fencing it, also when it is not a direct replica (UpdateTarget.Reseal),
// as a divergent recipient is not.
func (r *MysqlFailoverGroupReconciler) ReleaseAbandonedCloneHold(ctx context.Context, nn types.NamespacedName, site string) error {
	reader := r.authorityReader()
	var kept error
	var from, to v1beta1.SiteKeyringPhase
	var fgSeen *v1beta1.MysqlFailoverGroup
	err := r.mutateSiteEncryption(ctx, nn, site, func(fg *v1beta1.MysqlFailoverGroup, s *v1beta1.SiteEncryptionStatus) (bool, error) {
		kept, fgSeen = nil, fg
		if !fg.Spec.EncryptionEnabled() || s == nil || s.UnsealReason != v1beta1.UnsealReasonClone {
			return false, nil
		}
		var deploy appsv1.Deployment
		rolled := false
		switch err := reader.Get(ctx, types.NamespacedName{Namespace: nn.Namespace, Name: resourceName(nn.Name, site)}, &deploy); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return false, fmt.Errorf("get deployment of %s: %w", site, err)
		default:
			rolled = deploymentRendersUnsealedKeyring(&deploy)
		}
		from = s.Phase
		now := metav1.Now()
		if rolled {
			s.Phase = v1beta1.KeyringPhaseUnsealed
			s.UnsealReason = v1beta1.UnsealReasonCloneAbandoned
			s.UnsealTime = &now
			s.Message = "the clone that unsealed it did not complete; escrowing the running keyring to seal again"
			to = s.Phase
			return true, nil
		}
		if s.KeyringSecret == "" || s.KeyringDigest == "" {
			kept = fmt.Errorf("%w: site %s has no recorded escrow to seal against", errAbandonedCloneHoldKept, site)
			return false, nil
		}
		got, err := keyringSourceDigest(ctx, reader, nn.Namespace, s.KeyringSecret)
		switch {
		case apierrors.IsNotFound(err):
			kept = fmt.Errorf("%w: escrow Secret %s of site %s is missing", errAbandonedCloneHoldKept, s.KeyringSecret, site)
			return false, nil
		case err != nil:
			return false, fmt.Errorf("read escrow Secret %s of %s: %w", s.KeyringSecret, site, err)
		case got != s.KeyringDigest:
			kept = fmt.Errorf("%w: escrow Secret %s of site %s no longer matches its recorded digest", errAbandonedCloneHoldKept, s.KeyringSecret, site)
			return false, nil
		}
		s.Phase = v1beta1.KeyringPhaseSealed
		s.UnsealReason = ""
		s.UnsealTime = nil
		s.Message = fmt.Sprintf("the clone that unsealed it did not start before its pod rolled; sealed against %s", s.KeyringSecret)
		to = s.Phase
		return true, nil
	})
	if err != nil {
		return err
	}
	if kept != nil {
		return kept
	}
	if to != "" && to != from && r.Recorder != nil && fgSeen != nil {
		r.Recorder.Eventf(fgSeen, corev1.EventTypeNormal, v1beta1.EventKeyringPhaseChanged,
			"site %s keyring %s -> %s (the clone that unsealed it did not complete)", site, from, to)
	}
	return nil
}

// The reconciler is the topology manager's clone gate; a missing method
// would silently turn the clone-recipient roll off (the runner finds the
// interfaces by type assertion).
var (
	_ KeyringGate                   = (*MysqlFailoverGroupReconciler)(nil)
	_ CloneUnsealInspector          = (*MysqlFailoverGroupReconciler)(nil)
	_ CloneHoldAbandoner            = (*MysqlFailoverGroupReconciler)(nil)
	_ NeverInitializedSiteInspector = (*MysqlFailoverGroupReconciler)(nil)
)

// deploymentRolling reports CloneUnsealRollState.Rolling for d. A rollout
// of the observed generation that has passed its progress deadline
// (Progressing=False, ProgressDeadlineExceeded) is stalled, not rolling,
// whatever its replica counts: its new pods never became available and
// the old ones may linger.
func deploymentRolling(d *appsv1.Deployment) bool {
	s := d.Status
	if s.ObservedGeneration < d.Generation {
		return true
	}
	var progressing *appsv1.DeploymentCondition
	for i := range s.Conditions {
		if s.Conditions[i].Type == appsv1.DeploymentProgressing {
			progressing = &s.Conditions[i]
		}
	}
	if progressing != nil && progressing.Reason == "ProgressDeadlineExceeded" {
		return false
	}
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	if s.UpdatedReplicas < want || s.Replicas > want {
		return true
	}
	if progressing != nil {
		return progressing.Reason != "NewReplicaSetAvailable"
	}
	return s.ReadyReplicas < want
}

// cloneHeldSites returns the sites fg's status shows held Unsealed for a
// clone (UnsealReason=Clone), for TopologyManager.SetCloneHeldSites.
func cloneHeldSites(fg *v1beta1.MysqlFailoverGroup) []string {
	return sitesWithUnsealReason(fg, v1beta1.UnsealReasonClone, v1beta1.KeyringPhaseUnsealed)
}

// resealSites returns the sites fg's status shows escrowed after an
// abandoned clone hold, for TopologyManager.SetResealSites.
func resealSites(fg *v1beta1.MysqlFailoverGroup) []string {
	return sitesWithUnsealReason(fg, v1beta1.UnsealReasonCloneAbandoned, v1beta1.KeyringPhaseEscrowed)
}

func sitesWithUnsealReason(fg *v1beta1.MysqlFailoverGroup, reason v1beta1.KeyringUnsealReason, phase v1beta1.SiteKeyringPhase) []string {
	if fg == nil || !fg.Spec.EncryptionEnabled() || fg.Status.EncryptionAtRest == nil {
		return nil
	}
	var out []string
	for _, s := range fg.Status.EncryptionAtRest.Sites {
		if s.UnsealReason == reason && s.Phase == phase {
			out = append(out, s.Name)
		}
	}
	slices.Sort(out)
	return out
}
