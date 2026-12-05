package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/yaml"
)

const (
	// LocalPathConfigMap is the local-path provisioner's configuration
	// (kube-system on k3s, local-path-storage on kind and minikube's
	// storage-provisioner-rancher addon).
	LocalPathConfigMap = "local-path-config"
	// LocalPathProvisionerDeployment runs the provisioner beside its ConfigMap.
	LocalPathProvisionerDeployment = "local-path-provisioner"

	localPathHelperPodKey = "helperPod.yaml"
)

// localPathHelperTolerations is the toleration list the playground gives the
// local-path helper pod: one toleration that matches every taint. The
// operator taints the nodes of read-only sites with
// `<namespace>.db-readonly.bloodraven.shipstream.io/<fg>:NoExecute`, whose key
// names the group, and scenarios create groups of their own. The helper pod
// is pinned to the volume's node and lives seconds, so it has no reason to be
// kept off or evicted from a node by any taint (#294).
var localPathHelperTolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}

// TolerateAllTaintsInHelperPod returns the local-path helperPod.yaml with its
// spec.tolerations replaced by one toleration for every taint, and whether
// that changed it. Every other field is kept as it was.
func TolerateAllTaintsInHelperPod(helperPodYAML string) (string, bool, error) {
	var pod map[string]any
	if err := yaml.Unmarshal([]byte(helperPodYAML), &pod); err != nil {
		return "", false, fmt.Errorf("parse %s: %w", localPathHelperPodKey, err)
	}
	if pod == nil {
		return "", false, fmt.Errorf("%s is empty", localPathHelperPodKey)
	}
	spec, ok := pod["spec"].(map[string]any)
	if !ok {
		return "", false, fmt.Errorf("%s has no spec", localPathHelperPodKey)
	}
	if current, ok := spec["tolerations"]; ok {
		raw, err := json.Marshal(current)
		if err != nil {
			return "", false, fmt.Errorf("read %s tolerations: %w", localPathHelperPodKey, err)
		}
		var tolerations []corev1.Toleration
		if err := json.Unmarshal(raw, &tolerations); err == nil && reflect.DeepEqual(tolerations, localPathHelperTolerations) {
			return helperPodYAML, false, nil
		}
	}
	spec["tolerations"] = localPathHelperTolerations
	out, err := yaml.Marshal(pod)
	if err != nil {
		return "", false, fmt.Errorf("write %s: %w", localPathHelperPodKey, err)
	}
	return string(out), true, nil
}

// LocalPathProvisionerNamespaces returns the namespaces that hold a
// local-path provisioner configuration. It is empty on a cluster whose
// storage is not local-path (minikube's default hostpath provisioner).
func (c *Client) LocalPathProvisionerNamespaces(ctx context.Context) ([]string, error) {
	cms, err := c.Kubernetes.CoreV1().ConfigMaps(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("metadata.name", LocalPathConfigMap).String(),
	})
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", LocalPathConfigMap, err)
	}
	namespaces := make([]string, 0, len(cms.Items))
	for _, cm := range cms.Items {
		namespaces = append(namespaces, cm.Namespace)
	}
	return namespaces, nil
}

// EnsureLocalPathHelperToleratesTaints makes the helper pod of the local-path
// provisioner in namespace tolerate every taint. It reports whether the
// ConfigMap changed; the provisioner reads helperPod.yaml when it starts, so
// a caller that sees a change restarts it.
func (c *Client) EnsureLocalPathHelperToleratesTaints(ctx context.Context, namespace string) (bool, error) {
	cm, err := c.Kubernetes.CoreV1().ConfigMaps(namespace).Get(ctx, LocalPathConfigMap, metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("get %s/%s: %w", namespace, LocalPathConfigMap, err)
	}
	current, ok := cm.Data[localPathHelperPodKey]
	if !ok {
		return false, fmt.Errorf("%s/%s has no %s", namespace, LocalPathConfigMap, localPathHelperPodKey)
	}
	updated, changed, err := TolerateAllTaintsInHelperPod(current)
	if err != nil || !changed {
		return false, err
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"resourceVersion": cm.ResourceVersion},
		"data":     map[string]string{localPathHelperPodKey: updated},
	})
	if err != nil {
		return false, err
	}
	if _, err := c.Kubernetes.CoreV1().ConfigMaps(namespace).Patch(ctx, LocalPathConfigMap, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return false, fmt.Errorf("patch %s/%s: %w", namespace, LocalPathConfigMap, err)
	}
	return true, nil
}
