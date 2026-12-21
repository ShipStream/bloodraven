package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// workloadRoutingActiveSite returns the site name whose opt-in warm-standby
// application pods should carry bloodraven.shipstream.io/workload-role=active,
// or "" when no site has unique, unfenced write authority. It mirrors the
// authority and fencing gates used by syncPodLabels for mysql-<group>-primary.
func workloadRoutingActiveSite(fg *v1beta1.MysqlFailoverGroup) string {
	if restoreInFlight(fg) || inPlaceRestoreFencesPrimaryService(fg) {
		return ""
	}
	if fg.Status.ActiveSite == "" {
		return ""
	}
	if fenced := plannedFailoverFencedSite(fg); fenced != "" && fenced == fg.Status.ActiveSite {
		return ""
	}
	statusByName := make(map[string]v1beta1.SiteStatus, len(fg.Status.Sites))
	for _, s := range fg.Status.Sites {
		statusByName[s.Name] = s
	}
	writableSites := 0
	activeValid := false
	for _, site := range fg.Spec.Sites {
		st, found := statusByName[site.Name]
		if !found {
			return ""
		}
		if st.State == v1beta1.SiteStateWritable {
			writableSites++
		}
		if site.Name == fg.Status.ActiveSite && site.IsPromotable() && st.State == v1beta1.SiteStateWritable {
			activeValid = true
		}
	}
	if !activeValid || writableSites != 1 {
		return ""
	}
	return fg.Status.ActiveSite
}

// syncWorkloadPodLabels maintains bloodraven.shipstream.io/workload-role
// ("active" or "standby") on opt-in warm-standby application pods when
// spec.workloadRouting.enabled is true. Standby demotions are patched before
// active promotions so shared application Services never expose two sites at
// once.
func (r *MysqlFailoverGroupReconciler) syncWorkloadPodLabels(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	if fg.Spec.WorkloadRouting == nil || !fg.Spec.WorkloadRouting.Enabled {
		return nil
	}
	logger := log.FromContext(ctx)
	activeSite := workloadRoutingActiveSite(fg)

	selector := client.MatchingLabels{
		v1beta1.WorkloadGroupLabel:          fg.Name,
		v1beta1.WorkloadGroupNamespaceLabel: fg.Namespace,
	}

	var allPods []corev1.Pod
	if len(fg.Spec.WorkloadRouting.Namespaces) == 0 {
		var list corev1.PodList
		if err := r.List(ctx, &list, selector); err != nil {
			return fmt.Errorf("list opt-in workload pods: %w", err)
		}
		allPods = list.Items
	} else {
		for _, ns := range fg.Spec.WorkloadRouting.Namespaces {
			if ns == "" {
				continue
			}
			var list corev1.PodList
			if err := r.List(ctx, &list, client.InNamespace(ns), selector); err != nil {
				return fmt.Errorf("list opt-in workload pods in namespace %s: %w", ns, err)
			}
			allPods = append(allPods, list.Items...)
		}
	}

	var toStandby, toActive []*corev1.Pod
	for i := range allPods {
		pod := &allPods[i]
		if !pod.DeletionTimestamp.IsZero() {
			continue
		}
		site := pod.Labels[v1beta1.SiteLabel]
		if site == "" {
			continue
		}
		desired := v1beta1.WorkloadRoleStandby
		if activeSite != "" && site == activeSite {
			desired = v1beta1.WorkloadRoleActive
		}
		if pod.Labels[v1beta1.WorkloadRoleLabel] == desired {
			continue
		}
		if desired == v1beta1.WorkloadRoleStandby {
			toStandby = append(toStandby, pod)
		} else {
			toActive = append(toActive, pod)
		}
	}

	patchRole := func(pods []*corev1.Pod, role string) error {
		for _, pod := range pods {
			base := pod.DeepCopy()
			if pod.Labels == nil {
				pod.Labels = make(map[string]string)
			}
			pod.Labels[v1beta1.WorkloadRoleLabel] = role
			logger.Info("updating workload routing pod label",
				"pod", pod.Namespace+"/"+pod.Name,
				"site", pod.Labels[v1beta1.SiteLabel],
				"workloadRole", role)
			if err := r.Patch(ctx, pod, client.MergeFrom(base)); err != nil {
				return fmt.Errorf("patch workload routing label on pod %s/%s: %w", pod.Namespace, pod.Name, err)
			}
		}
		return nil
	}

	// Demote outgoing/standby pods before promoting the new active site so
	// shared Services never carry endpoints from two sites simultaneously.
	if err := patchRole(toStandby, v1beta1.WorkloadRoleStandby); err != nil {
		return err
	}
	return patchRole(toActive, v1beta1.WorkloadRoleActive)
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

// workloadPodPredicate limits the Pod watch to opt-in workload-routing pods,
// ignoring unrelated pod churn (status/condition updates, non-opted-in pods).
func workloadPodPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return isWorkloadRoutingPod(e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !isWorkloadRoutingPod(e.ObjectNew) {
				return false
			}
			oldLbls := e.ObjectOld.GetLabels()
			newLbls := e.ObjectNew.GetLabels()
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

func (r *MysqlFailoverGroupReconciler) mapWorkloadPodToGroup(_ context.Context, obj client.Object) []reconcile.Request {
	if !isWorkloadRoutingPod(obj) {
		return nil
	}
	lbls := obj.GetLabels()
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{
			Namespace: lbls[v1beta1.WorkloadGroupNamespaceLabel],
			Name:      lbls[v1beta1.WorkloadGroupLabel],
		},
	}}
}
