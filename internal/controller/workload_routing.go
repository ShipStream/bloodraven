package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

const (
	// workloadRoutingRetryInterval is the bounded requeue delay used when
	// best-effort workload routing label sync encounters a transient error.
	workloadRoutingRetryInterval = 2 * time.Second

	// workloadRoutingPatchConcurrency bounds concurrent pod label patches so
	// large application fleets cut over without blocking the reconcile loop
	// on serial API round trips or overwhelming the apiserver.
	workloadRoutingPatchConcurrency = 8

	// workloadRoutingConflictRetries bounds optimistic-lock conflict retries
	// for a single pod patch.
	workloadRoutingConflictRetries = 3
)

// workloadRoutingMemo records the last synced workload-routing state for a
// group so high-frequency passes (such as 100ms planned-failover polling or
// unrelated early returns) skip redundant pod scans when neither the routing
// decision nor any watched workload pod has changed.
type workloadRoutingMemo struct {
	initialized   bool
	enabled       bool
	namespacesKey string
	activeSite    string
	dirty         bool
}

// primaryRoutingAuthority computes the group's primary routing decision from
// status and active fencing gates. Both syncPodLabels (mysql-<group>-primary)
// and workloadRoutingActiveSite (bloodraven.shipstream.io/workload-role) use
// this helper so database and application traffic share one authority decision.
//
// cloningReaderSite, when non-empty, names a non-promotable ReadOnly reader
// currently undergoing an operator-controlled CLONE (whose mysqld restart
// briefly answers writable before super_read_only is reapplied). Mirroring
// TopologyManager.activeSiteLocked, that reader is exempted from the unique
// writable count so unrelated reader repairs do not drop active traffic.
//
// authorityValid reports whether status names a unique, promotable writable
// primary (used for reader Service health as well as primary routing).
// primarySite is that active site unless fenced by an in-place restore or a
// planned failover (including Publishing and SourceLeftFenced markers).
func primaryRoutingAuthority(fg *v1beta1.MysqlFailoverGroup, cloningReaderSite string) (authorityValid bool, primarySite string, statusByName map[string]v1beta1.SiteStatus) {
	statusByName = make(map[string]v1beta1.SiteStatus, len(fg.Status.Sites))
	for _, s := range fg.Status.Sites {
		statusByName[s.Name] = s
	}
	statusComplete := len(statusByName) >= len(fg.Spec.Sites)
	writableSites := 0
	for _, site := range fg.Spec.Sites {
		st, found := statusByName[site.Name]
		if !found {
			statusComplete = false
			continue
		}
		if site.IsReadOnlyReader() && cloningReaderSite != "" && site.Name == cloningReaderSite {
			continue
		}
		if st.State == v1beta1.SiteStateWritable {
			writableSites++
		}
	}
	if !restoreInFlight(fg) && statusComplete && fg.Status.ActiveSite != "" && writableSites == 1 {
		for _, site := range fg.Spec.Sites {
			if site.Name == fg.Status.ActiveSite && site.IsPromotable() && statusByName[site.Name].State == v1beta1.SiteStateWritable {
				authorityValid = true
				break
			}
		}
	}
	if !authorityValid {
		return false, "", statusByName
	}
	primarySite = fg.Status.ActiveSite
	if inPlaceRestoreFencesPrimaryService(fg) {
		primarySite = ""
	}
	if fenced := plannedFailoverRoutingFencedSite(fg); fenced != "" && fenced == primarySite {
		primarySite = ""
	}
	return true, primarySite, statusByName
}

// workloadRoutingActiveSite returns the site name whose opt-in warm-standby
// application pods should carry bloodraven.shipstream.io/workload-role=active,
// or "" when no site has unique, unfenced write authority.
func workloadRoutingActiveSite(fg *v1beta1.MysqlFailoverGroup, cloningReaderSite string) string {
	_, primarySite, _ := primaryRoutingAuthority(fg, cloningReaderSite)
	return primarySite
}

func (r *MysqlFailoverGroupReconciler) cloningReaderSiteFor(fg *v1beta1.MysqlFailoverGroup) string {
	if r.Runner == nil || fg == nil {
		return ""
	}
	return r.Runner.CloningReaderSite(client.ObjectKeyFromObject(fg))
}

func workloadNamespacesKey(namespaces []string) string {
	if len(namespaces) == 0 {
		return ""
	}
	cp := make([]string, len(namespaces))
	copy(cp, namespaces)
	sort.Strings(cp)
	return strings.Join(cp, ",")
}

func (r *MysqlFailoverGroupReconciler) markWorkloadRoutingDirty(nn types.NamespacedName) {
	r.workloadRoutingMu.Lock()
	defer r.workloadRoutingMu.Unlock()
	if r.workloadRoutingState == nil {
		r.workloadRoutingState = make(map[types.NamespacedName]workloadRoutingMemo)
	}
	m := r.workloadRoutingState[nn]
	m.dirty = true
	r.workloadRoutingState[nn] = m
}

func (r *MysqlFailoverGroupReconciler) forgetWorkloadRoutingMemo(nn types.NamespacedName) {
	r.workloadRoutingMu.Lock()
	defer r.workloadRoutingMu.Unlock()
	delete(r.workloadRoutingState, nn)
}

// syncWorkloadPodLabelsBestEffort runs syncWorkloadPodLabels without letting
// user-namespace application pod failures abort MySQL/Dragonfly reconciliation
// or turn planned-failover requeues into exponential controller backoff.
//
// When skipIfClean is true and neither the group's workloadRouting config,
// computed active site, nor any watched pod has changed since the last clean
// pass, the call returns 0 immediately without scanning pods.
func (r *MysqlFailoverGroupReconciler) syncWorkloadPodLabelsBestEffort(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, skipIfClean bool) time.Duration {
	if fg == nil || r.Client == nil {
		return 0
	}
	nn := client.ObjectKeyFromObject(fg)
	enabled := fg.Spec.WorkloadRouting != nil && fg.Spec.WorkloadRouting.Enabled
	var nsKey string
	if enabled {
		nsKey = workloadNamespacesKey(fg.Spec.WorkloadRouting.Namespaces)
	}
	activeSite := ""
	if enabled {
		activeSite = workloadRoutingActiveSite(fg, r.cloningReaderSiteFor(fg))
	}

	if skipIfClean {
		r.workloadRoutingMu.Lock()
		m := r.workloadRoutingState[nn]
		r.workloadRoutingMu.Unlock()
		if m.initialized && !m.dirty && m.enabled == enabled && m.namespacesKey == nsKey && m.activeSite == activeSite {
			return 0
		}
	}

	if err := r.syncWorkloadPodLabels(ctx, fg); err != nil {
		log.FromContext(ctx).Error(err, "workload routing pod label sync failed; will retry", "fg", nn.String())
		if r.Recorder != nil {
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventWorkloadRoutingSyncFailed,
				"failed to sync opt-in workload routing pod labels: %v", err)
		}
		r.workloadRoutingMu.Lock()
		if r.workloadRoutingState == nil {
			r.workloadRoutingState = make(map[types.NamespacedName]workloadRoutingMemo)
		}
		m := r.workloadRoutingState[nn]
		m.dirty = true
		r.workloadRoutingState[nn] = m
		r.workloadRoutingMu.Unlock()
		return workloadRoutingRetryInterval
	}

	r.workloadRoutingMu.Lock()
	if r.workloadRoutingState == nil {
		r.workloadRoutingState = make(map[types.NamespacedName]workloadRoutingMemo)
	}
	r.workloadRoutingState[nn] = workloadRoutingMemo{
		initialized:   true,
		enabled:       enabled,
		namespacesKey: nsKey,
		activeSite:    activeSite,
		dirty:         false,
	}
	r.workloadRoutingMu.Unlock()
	return 0
}

// cleanupWorkloadPodLabelsOnDelete strips operator-owned workload-role labels
// from any live pods still marked active for fg when the MysqlFailoverGroup is
// deleted. Best-effort: errors are logged so deletion is never wedged by an
// unpatchable application namespace.
func (r *MysqlFailoverGroupReconciler) cleanupWorkloadPodLabelsOnDelete(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) {
	if fg == nil || r.Client == nil {
		return
	}
	if err := r.stripActiveWorkloadPods(ctx, fg, nil); err != nil {
		log.FromContext(ctx).Error(err, "failed to strip workload routing labels during group deletion",
			"fg", fg.Namespace+"/"+fg.Name)
	}
}

type workloadPatchOp struct {
	pod    *corev1.Pod
	remove bool   // true removes WorkloadRoleLabel; false sets it to role
	role   string // WorkloadRoleStandby or WorkloadRoleActive
}

// syncWorkloadPodLabels maintains bloodraven.shipstream.io/workload-role
// ("active" or "standby") on opt-in warm-standby application pods when
// spec.workloadRouting.enabled is true, and strips stale active labels when
// routing is disabled, narrowed, or a pod removes its opt-in labels.
//
// Standby demotions and stale-label removals always complete before active
// promotions begin. Any non-NotFound demotion failure withholds promotions in
// that pass so shared application Services never expose two sites at once.
func (r *MysqlFailoverGroupReconciler) syncWorkloadPodLabels(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	if fg.Spec.WorkloadRouting == nil || !fg.Spec.WorkloadRouting.Enabled {
		return r.stripActiveWorkloadPods(ctx, fg, nil)
	}

	activeSite := workloadRoutingActiveSite(fg, r.cloningReaderSiteFor(fg))
	selector := client.MatchingLabels{
		v1beta1.WorkloadGroupLabel:          fg.Name,
		v1beta1.WorkloadGroupNamespaceLabel: fg.Namespace,
	}

	var allowedNS map[string]struct{}
	if len(fg.Spec.WorkloadRouting.Namespaces) > 0 {
		allowedNS = make(map[string]struct{}, len(fg.Spec.WorkloadRouting.Namespaces))
		for _, ns := range fg.Spec.WorkloadRouting.Namespaces {
			if ns != "" {
				allowedNS[ns] = struct{}{}
			}
		}
	}

	var allPods []corev1.Pod
	var listErrs []error
	if allowedNS == nil {
		var list corev1.PodList
		if err := r.List(ctx, &list, selector); err != nil {
			return fmt.Errorf("list opt-in workload pods: %w", err)
		}
		allPods = list.Items
	} else {
		for ns := range allowedNS {
			var list corev1.PodList
			if err := r.List(ctx, &list, client.InNamespace(ns), selector); err != nil {
				listErrs = append(listErrs, fmt.Errorf("list opt-in workload pods in namespace %s: %w", ns, err))
				continue
			}
			allPods = append(allPods, list.Items...)
		}
	}

	seen := make(map[types.NamespacedName]struct{}, len(allPods))
	var demoteOps, promoteOps []workloadPatchOp

	for i := range allPods {
		pod := &allPods[i]
		seen[client.ObjectKeyFromObject(pod)] = struct{}{}
		curRole := pod.Labels[v1beta1.WorkloadRoleLabel]
		site := pod.Labels[v1beta1.SiteLabel]
		if site == "" {
			// Pod lost its site opt-in label while still carrying an
			// operator-owned active role: withdraw the active label.
			if curRole == v1beta1.WorkloadRoleActive {
				demoteOps = append(demoteOps, workloadPatchOp{pod: pod, remove: true})
			}
			continue
		}

		desired := v1beta1.WorkloadRoleStandby
		if activeSite != "" && site == activeSite {
			desired = v1beta1.WorkloadRoleActive
		}

		// Never promote a terminating pod, but DO demote a terminating pod
		// that is still labeled active so it stops receiving requests during
		// its termination grace period.
		if !pod.DeletionTimestamp.IsZero() {
			if desired == v1beta1.WorkloadRoleStandby && curRole == v1beta1.WorkloadRoleActive {
				demoteOps = append(demoteOps, workloadPatchOp{pod: pod, role: v1beta1.WorkloadRoleStandby})
			}
			continue
		}

		if curRole == desired {
			continue
		}
		if desired == v1beta1.WorkloadRoleStandby {
			demoteOps = append(demoteOps, workloadPatchOp{pod: pod, role: v1beta1.WorkloadRoleStandby})
		} else {
			promoteOps = append(promoteOps, workloadPatchOp{pod: pod, role: v1beta1.WorkloadRoleActive})
		}
	}

	// Withdraw stale active labels on pods that belong to this group in
	// namespaces removed from spec.workloadRouting.namespaces.
	if allowedNS != nil {
		var activeList corev1.PodList
		if err := r.List(ctx, &activeList, client.MatchingLabels{
			v1beta1.WorkloadGroupLabel:          fg.Name,
			v1beta1.WorkloadGroupNamespaceLabel: fg.Namespace,
			v1beta1.WorkloadRoleLabel:           v1beta1.WorkloadRoleActive,
		}); err != nil {
			listErrs = append(listErrs, fmt.Errorf("list stale active workload pods: %w", err))
		} else {
			for i := range activeList.Items {
				pod := &activeList.Items[i]
				if _, ok := allowedNS[pod.Namespace]; ok {
					continue
				}
				if _, already := seen[client.ObjectKeyFromObject(pod)]; already {
					continue
				}
				demoteOps = append(demoteOps, workloadPatchOp{pod: pod, remove: true})
			}
		}
	}

	// Withdraw orphaned active labels on live pods that stripped their
	// workload-group or workload-group-namespace opt-in labels.
	var orphanList corev1.PodList
	if err := r.List(ctx, &orphanList, client.MatchingLabels{
		v1beta1.WorkloadRoleLabel: v1beta1.WorkloadRoleActive,
	}); err == nil {
		for i := range orphanList.Items {
			pod := &orphanList.Items[i]
			if pod.Labels[v1beta1.WorkloadGroupLabel] != "" && pod.Labels[v1beta1.WorkloadGroupNamespaceLabel] != "" {
				continue
			}
			demoteOps = append(demoteOps, workloadPatchOp{pod: pod, remove: true})
		}
	}

	// Phase 1: demote outgoing pods and strip stale active labels first.
	// Continue past individual pod errors so one unpatchable pod/namespace
	// cannot block demoting other namespaces, but withhold promotions if any
	// demotion or list failed so two sites are never active simultaneously.
	demoteErrs := r.applyWorkloadPatchOps(ctx, fg, allowedNS, activeSite, demoteOps)
	if len(listErrs) > 0 || len(demoteErrs) > 0 {
		return errors.Join(append(listErrs, demoteErrs...)...)
	}

	// Barrier against informer cache lag: before promoting incoming pods,
	// verify via uncached APIReader (when configured) that no live pod
	// outside activeSite still carries workload-role=active.
	if len(promoteOps) > 0 && r.APIReader != nil {
		var liveActive corev1.PodList
		if err := r.APIReader.List(ctx, &liveActive, client.MatchingLabels{
			v1beta1.WorkloadGroupLabel:          fg.Name,
			v1beta1.WorkloadGroupNamespaceLabel: fg.Namespace,
			v1beta1.WorkloadRoleLabel:           v1beta1.WorkloadRoleActive,
		}); err != nil {
			return fmt.Errorf("confirm no outgoing active workload pods via uncached read: %w", err)
		}
		var lateDemotes []workloadPatchOp
		for i := range liveActive.Items {
			pod := &liveActive.Items[i]
			if allowedNS != nil {
				if _, ok := allowedNS[pod.Namespace]; !ok {
					lateDemotes = append(lateDemotes, workloadPatchOp{pod: pod, remove: true})
					continue
				}
			}
			site := pod.Labels[v1beta1.SiteLabel]
			if site == "" {
				lateDemotes = append(lateDemotes, workloadPatchOp{pod: pod, remove: true})
				continue
			}
			if site != activeSite {
				lateDemotes = append(lateDemotes, workloadPatchOp{pod: pod, role: v1beta1.WorkloadRoleStandby})
			}
		}
		if len(lateDemotes) > 0 {
			if lateErrs := r.applyWorkloadPatchOps(ctx, fg, allowedNS, activeSite, lateDemotes); len(lateErrs) > 0 {
				return errors.Join(lateErrs...)
			}
		}
	}

	// Phase 2: promote active-site pods. Continue past individual pod errors
	// so one failing tenant namespace never blocks independent namespaces.
	if promoteErrs := r.applyWorkloadPatchOps(ctx, fg, allowedNS, activeSite, promoteOps); len(promoteErrs) > 0 {
		return errors.Join(promoteErrs...)
	}
	return nil
}

// stripActiveWorkloadPods removes WorkloadRoleLabel from any pod carrying
// workload-role=active for fg (optionally excluding namespaces in keepNS).
func (r *MysqlFailoverGroupReconciler) stripActiveWorkloadPods(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, keepNS map[string]struct{}) error {
	var list corev1.PodList
	if err := r.List(ctx, &list, client.MatchingLabels{
		v1beta1.WorkloadGroupLabel:          fg.Name,
		v1beta1.WorkloadGroupNamespaceLabel: fg.Namespace,
		v1beta1.WorkloadRoleLabel:           v1beta1.WorkloadRoleActive,
	}); err != nil {
		return fmt.Errorf("list active workload pods for cleanup: %w", err)
	}
	var ops []workloadPatchOp
	for i := range list.Items {
		pod := &list.Items[i]
		if keepNS != nil {
			if _, ok := keepNS[pod.Namespace]; ok {
				continue
			}
		}
		ops = append(ops, workloadPatchOp{pod: pod, remove: true})
	}
	if len(ops) == 0 {
		return nil
	}
	errs := r.applyWorkloadPatchOps(ctx, fg, keepNS, "", ops)
	return errors.Join(errs...)
}

func (r *MysqlFailoverGroupReconciler) applyWorkloadPatchOps(
	ctx context.Context,
	fg *v1beta1.MysqlFailoverGroup,
	allowedNS map[string]struct{},
	activeSite string,
	ops []workloadPatchOp,
) []error {
	if len(ops) == 0 {
		return nil
	}
	workers := workloadRoutingPatchConcurrency
	if len(ops) < workers {
		workers = len(ops)
	}
	if workers <= 1 {
		var errs []error
		for _, op := range ops {
			if err := r.patchWorkloadPodRole(ctx, fg, allowedNS, activeSite, op); err != nil {
				errs = append(errs, err)
			}
		}
		return errs
	}

	jobs := make(chan workloadPatchOp, len(ops))
	for _, op := range ops {
		jobs <- op
	}
	close(jobs)

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for op := range jobs {
				if err := r.patchWorkloadPodRole(ctx, fg, allowedNS, activeSite, op); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	return errs
}

// patchWorkloadPodRole patches WorkloadRoleLabel on a single pod with
// optimistic locking (ResourceVersion precondition). NotFound is ignored.
// On 409 Conflict, the pod is re-fetched and verified against its original
// UID and current opt-in labels before retrying so a concurrently relabeled
// or recreated pod never receives a stale role.
func (r *MysqlFailoverGroupReconciler) patchWorkloadPodRole(
	ctx context.Context,
	fg *v1beta1.MysqlFailoverGroup,
	allowedNS map[string]struct{},
	activeSite string,
	op workloadPatchOp,
) error {
	logger := log.FromContext(ctx)
	cur := op.pod.DeepCopy()
	origUID := cur.UID
	key := client.ObjectKeyFromObject(cur)
	remove := op.remove
	role := op.role

	for attempt := range workloadRoutingConflictRetries {
		base := cur.DeepCopy()
		if cur.Labels == nil {
			cur.Labels = make(map[string]string)
		}
		if remove {
			if _, exists := cur.Labels[v1beta1.WorkloadRoleLabel]; !exists {
				return nil
			}
			delete(cur.Labels, v1beta1.WorkloadRoleLabel)
			logger.Info("removing workload routing pod label",
				"pod", cur.Namespace+"/"+cur.Name,
				"site", cur.Labels[v1beta1.SiteLabel])
		} else {
			if cur.Labels[v1beta1.WorkloadRoleLabel] == role {
				return nil
			}
			cur.Labels[v1beta1.WorkloadRoleLabel] = role
			logger.Info("updating workload routing pod label",
				"pod", cur.Namespace+"/"+cur.Name,
				"site", cur.Labels[v1beta1.SiteLabel],
				"workloadRole", role)
		}

		err := r.Patch(ctx, cur, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
		if err == nil || apierrors.IsNotFound(err) {
			return nil
		}
		if !apierrors.IsConflict(err) || attempt == workloadRoutingConflictRetries-1 {
			return fmt.Errorf("patch workload routing label on pod %s/%s: %w", cur.Namespace, cur.Name, err)
		}

		// Re-fetch and verify identity + opt-in labels before retrying.
		var fresh corev1.Pod
		if gerr := r.Get(ctx, key, &fresh); gerr != nil {
			if apierrors.IsNotFound(gerr) {
				return nil
			}
			return fmt.Errorf("re-fetch pod %s/%s after conflict: %w", key.Namespace, key.Name, gerr)
		}
		if origUID != "" && fresh.UID != origUID {
			// Same-name pod was recreated; leave it to the watch event.
			return nil
		}

		// Recompute desired action from the fresh pod's labels.
		grp := fresh.Labels[v1beta1.WorkloadGroupLabel]
		grpNS := fresh.Labels[v1beta1.WorkloadGroupNamespaceLabel]
		site := fresh.Labels[v1beta1.SiteLabel]
		enabled := fg.Spec.WorkloadRouting != nil && fg.Spec.WorkloadRouting.Enabled
		inAllowedNS := allowedNS == nil
		if !inAllowedNS {
			_, inAllowedNS = allowedNS[fresh.Namespace]
		}
		switch {
		case grp == "" || grpNS == "":
			// Orphaned pod with active label: strip it; otherwise done.
			if fresh.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleActive {
				return nil
			}
			remove, role = true, ""
		case grp != fg.Name || grpNS != fg.Namespace:
			// Pod was reassigned to another group; do not touch it.
			return nil
		case !enabled || !inAllowedNS || site == "":
			if fresh.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleActive {
				return nil
			}
			remove, role = true, ""
		default:
			remove = false
			if activeSite != "" && site == activeSite && fresh.DeletionTimestamp.IsZero() {
				role = v1beta1.WorkloadRoleActive
			} else {
				role = v1beta1.WorkloadRoleStandby
				if !fresh.DeletionTimestamp.IsZero() && fresh.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleActive {
					return nil
				}
			}
		}
		cur = &fresh
	}
	return nil
}

func isWorkloadRoutingPod(obj client.Object) bool {
	if obj == nil {
		return false
	}
	lbls := obj.GetLabels()
	return lbls[v1beta1.WorkloadGroupLabel] != "" &&
		lbls[v1beta1.WorkloadGroupNamespaceLabel] != "" &&
		lbls[v1beta1.SiteLabel] != ""
}

// workloadPodPredicate limits the Pod watch to opt-in workload-routing pods
// and live pods that lose their opt-in labels while still carrying an active
// role, ignoring unrelated pod churn (status/condition updates, non-opted-in
// pods).
func workloadPodPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return isWorkloadRoutingPod(e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldOpt := isWorkloadRoutingPod(e.ObjectOld)
			newOpt := isWorkloadRoutingPod(e.ObjectNew)
			oldLbls := e.ObjectOld.GetLabels()
			newLbls := e.ObjectNew.GetLabels()
			if !newOpt {
				// Pod dropped one of its opt-in labels while still carrying
				// active role: enqueue so Bloodraven strips workload-role.
				return oldOpt && newLbls[v1beta1.WorkloadRoleLabel] == v1beta1.WorkloadRoleActive
			}
			return oldLbls[v1beta1.WorkloadGroupLabel] != newLbls[v1beta1.WorkloadGroupLabel] ||
				oldLbls[v1beta1.WorkloadGroupNamespaceLabel] != newLbls[v1beta1.WorkloadGroupNamespaceLabel] ||
				oldLbls[v1beta1.SiteLabel] != newLbls[v1beta1.SiteLabel] ||
				oldLbls[v1beta1.WorkloadRoleLabel] != newLbls[v1beta1.WorkloadRoleLabel]
		},
		DeleteFunc: func(event.DeleteEvent) bool {
			return false
		},
		GenericFunc: func(e event.GenericEvent) bool {
			return isWorkloadRoutingPod(e.Object)
		},
	}
}

func (r *MysqlFailoverGroupReconciler) mapWorkloadPodToGroup(ctx context.Context, obj client.Object) []reconcile.Request {
	if obj == nil || r.Client == nil {
		return nil
	}
	lbls := obj.GetLabels()
	grp := lbls[v1beta1.WorkloadGroupLabel]
	grpNS := lbls[v1beta1.WorkloadGroupNamespaceLabel]
	hasActiveRole := lbls[v1beta1.WorkloadRoleLabel] == v1beta1.WorkloadRoleActive

	// If a live pod stripped workload-group/workload-group-namespace while
	// still carrying workload-role=active, enqueue one enabled group so its
	// orphan cleanup strips the stale active label.
	if grp == "" || grpNS == "" {
		if !hasActiveRole {
			return nil
		}
		var groups v1beta1.MysqlFailoverGroupList
		if err := r.List(ctx, &groups); err != nil {
			return nil
		}
		for i := range groups.Items {
			fg := &groups.Items[i]
			if fg.Spec.WorkloadRouting != nil && fg.Spec.WorkloadRouting.Enabled {
				nn := client.ObjectKeyFromObject(fg)
				r.markWorkloadRoutingDirty(nn)
				return []reconcile.Request{{NamespacedName: nn}}
			}
		}
		return nil
	}

	if lbls[v1beta1.SiteLabel] == "" && !hasActiveRole {
		return nil
	}

	nn := types.NamespacedName{Namespace: grpNS, Name: grp}
	var fg v1beta1.MysqlFailoverGroup
	if err := r.Get(ctx, nn, &fg); err != nil {
		return nil
	}

	enabled := fg.Spec.WorkloadRouting != nil && fg.Spec.WorkloadRouting.Enabled
	if !enabled {
		// Only enqueue a disabled group when the pod still carries a stale
		// active role that must be withdrawn.
		if !hasActiveRole {
			return nil
		}
		r.markWorkloadRoutingDirty(nn)
		return []reconcile.Request{{NamespacedName: nn}}
	}

	if len(fg.Spec.WorkloadRouting.Namespaces) > 0 {
		allowed := false
		for _, ns := range fg.Spec.WorkloadRouting.Namespaces {
			if ns == obj.GetNamespace() {
				allowed = true
				break
			}
		}
		if !allowed && !hasActiveRole {
			return nil
		}
	}

	r.markWorkloadRoutingDirty(nn)
	return []reconcile.Request{{NamespacedName: nn}}
}
