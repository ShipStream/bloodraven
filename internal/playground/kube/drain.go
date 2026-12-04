package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
)

// ChaosCordonAnnotation marks a node that a chaos scenario cordoned. Only
// nodes carrying it are uncordoned by the scenario's revert and by the
// global recover, so a node an administrator cordoned is never touched.
const ChaosCordonAnnotation = "playground.bloodraven.shipstream.io/cordoned-by-chaos"

// mirrorPodAnnotation marks a static (kubelet-managed) pod's API mirror;
// the Eviction API cannot remove it.
const mirrorPodAnnotation = "kubernetes.io/config.mirror"

// CordonNode marks the node unschedulable and stamps ChaosCordonAnnotation
// on it. It reports false, and changes nothing, when the node is already
// unschedulable: someone else cordoned it, and the chaos revert must leave
// it cordoned.
func (c *Client) CordonNode(ctx context.Context, name string) (bool, error) {
	node, err := c.GetNode(ctx, name)
	if err != nil {
		return false, fmt.Errorf("get node %s: %w", name, err)
	}
	if node.Spec.Unschedulable {
		return false, nil
	}
	return true, c.patchNodeSchedulable(ctx, name, true)
}

// UncordonChaosNode makes the node schedulable again if (and only if) a
// chaos scenario cordoned it.
func (c *Client) UncordonChaosNode(ctx context.Context, name string) error {
	node, err := c.GetNode(ctx, name)
	if err != nil {
		return fmt.Errorf("get node %s: %w", name, err)
	}
	if _, ok := node.Annotations[ChaosCordonAnnotation]; !ok {
		return nil
	}
	return c.patchNodeSchedulable(ctx, name, false)
}

// ChaosCordonedNodes lists the nodes that carry ChaosCordonAnnotation.
func (c *Client) ChaosCordonedNodes(ctx context.Context) ([]string, error) {
	nodes, err := c.ListNodes(ctx)
	if err != nil {
		return nil, err
	}
	var out []string
	for i := range nodes.Items {
		if _, ok := nodes.Items[i].Annotations[ChaosCordonAnnotation]; ok {
			out = append(out, nodes.Items[i].Name)
		}
	}
	sort.Strings(out)
	return out, nil
}

func (c *Client) patchNodeSchedulable(ctx context.Context, name string, cordon bool) error {
	var annotation any // JSON null removes the key (RFC 7396)
	if cordon {
		annotation = "true"
	}
	patch := map[string]any{
		"metadata": map[string]any{"annotations": map[string]any{ChaosCordonAnnotation: annotation}},
		"spec":     map[string]any{"unschedulable": cordon},
	}
	body, err := json.Marshal(patch)
	if err != nil {
		return fmt.Errorf("marshal cordon patch: %w", err)
	}
	if _, err := c.Kubernetes.CoreV1().Nodes().Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("patch node %s unschedulable=%v: %w", name, cordon, err)
	}
	return nil
}

// PodsOnNode lists every pod bound to the node, in every namespace.
func (c *Client) PodsOnNode(ctx context.Context, node string) ([]corev1.Pod, error) {
	list, err := c.Kubernetes.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", node).String(),
	})
	if err != nil {
		return nil, fmt.Errorf("list pods on node %s: %w", node, err)
	}
	return list.Items, nil
}

// DrainablePods is what `kubectl drain --ignore-daemonsets
// --delete-emptydir-data --force` evicts from a node: every pod except
// DaemonSet pods (the DaemonSet controller would put them back at once),
// static pods' mirrors (the Eviction API cannot remove them), and pods that
// have already finished or are already being deleted.
func DrainablePods(pods []corev1.Pod) []corev1.Pod {
	var out []corev1.Pod
	for _, p := range pods {
		if p.DeletionTimestamp != nil {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if _, ok := p.Annotations[mirrorPodAnnotation]; ok {
			continue
		}
		if ctrl := metav1.GetControllerOf(&p); ctrl != nil && ctrl.Kind == "DaemonSet" {
			continue
		}
		out = append(out, p)
	}
	return out
}

// EvictPod asks the Eviction API to remove the pod, so PodDisruptionBudgets
// are honoured. A 429 (the budget allows no disruption now) comes back as an
// error the caller retries.
func (c *Client) EvictPod(ctx context.Context, namespace, name string) error {
	return c.Kubernetes.CoreV1().Pods(namespace).EvictV1(ctx, &policyv1.Eviction{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
	})
}
