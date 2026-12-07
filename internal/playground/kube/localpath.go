package kube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/yaml"
)

const (
	// LocalPathConfigMap is the local-path provisioner's configuration
	// (kube-system on k3s, local-path-storage on kind and minikube's
	// storage-provisioner-rancher addon).
	LocalPathConfigMap = "local-path-config"
	// LocalPathProvisionerDeployment runs the provisioner beside its ConfigMap.
	LocalPathProvisionerDeployment = "local-path-provisioner"

	// LocalPathHelperDigestAnnotation is set on the provisioner's pod
	// template to the SHA-256 of the helperPod.yaml it was started with.
	// The provisioner reads the template when it starts, so a digest that
	// differs from the ConfigMap's means the running pods have not loaded
	// it yet; changing the annotation rolls them. setup.sh computes the same
	// digest over the same bytes.
	LocalPathHelperDigestAnnotation = "playground.bloodraven.shipstream.io/helper-pod-sha256"

	// LocalPathHelperPodKey holds the helper pod template in LocalPathConfigMap.
	LocalPathHelperPodKey = "helperPod.yaml"
)

// ErrHelperPodTemplateUnusable reports a local-path-config whose
// helperPod.yaml is missing or is not a Pod with a spec. setup.sh leaves
// such a ConfigMap alone, and so does the reset.
var ErrHelperPodTemplateUnusable = errors.New("unusable local-path helperPod.yaml")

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
		return "", false, fmt.Errorf("%w: parse %s: %v", ErrHelperPodTemplateUnusable, LocalPathHelperPodKey, err)
	}
	if pod == nil {
		return "", false, fmt.Errorf("%w: %s is empty", ErrHelperPodTemplateUnusable, LocalPathHelperPodKey)
	}
	spec, ok := pod["spec"].(map[string]any)
	if !ok {
		return "", false, fmt.Errorf("%w: %s has no spec", ErrHelperPodTemplateUnusable, LocalPathHelperPodKey)
	}
	if current, ok := spec["tolerations"]; ok {
		raw, err := json.Marshal(current)
		if err != nil {
			return "", false, fmt.Errorf("read %s tolerations: %w", LocalPathHelperPodKey, err)
		}
		var tolerations []corev1.Toleration
		if err := json.Unmarshal(raw, &tolerations); err == nil && reflect.DeepEqual(tolerations, localPathHelperTolerations) {
			return helperPodYAML, false, nil
		}
	}
	spec["tolerations"] = localPathHelperTolerations
	out, err := yaml.Marshal(pod)
	if err != nil {
		return "", false, fmt.Errorf("write %s: %w", LocalPathHelperPodKey, err)
	}
	return string(out), true, nil
}

// HelperPodDigest is the value of LocalPathHelperDigestAnnotation for a
// helperPod.yaml: the hex SHA-256 of its exact bytes.
func HelperPodDigest(helperPodYAML string) string {
	sum := sha256.Sum256([]byte(helperPodYAML))
	return hex.EncodeToString(sum[:])
}

// LocalPathProvisionerNamespaces returns the namespaces that hold a
// local-path provisioner configuration. It is empty on a cluster whose
// storage is not local-path (minikube's default hostpath provisioner). A
// namespace in the list may still have no provisioner Deployment.
func (c *Client) LocalPathProvisionerNamespaces(ctx context.Context) ([]string, error) {
	cms, err := c.Kubernetes.CoreV1().ConfigMaps(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("metadata.name", LocalPathConfigMap).String(),
	})
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", LocalPathConfigMap, err)
	}
	namespaces := make([]string, 0, len(cms.Items))
	for _, cm := range cms.Items {
		// The API server applies the field selector; checking the name
		// again keeps a client that ignores it from touching others.
		if cm.Name == LocalPathConfigMap {
			namespaces = append(namespaces, cm.Namespace)
		}
	}
	return namespaces, nil
}

// EnsureLocalPathHelperToleratesTaints makes the helper pod of the local-path
// provisioner in namespace tolerate every taint. It returns the digest
// (HelperPodDigest) of the helperPod.yaml the ConfigMap holds afterwards and
// whether it changed it. An error wrapping ErrHelperPodTemplateUnusable
// means the template was left as it was. A write that loses a race with
// another writer is retried on a fresh read.
func (c *Client) EnsureLocalPathHelperToleratesTaints(ctx context.Context, namespace string) (string, bool, error) {
	var digest string
	var changed bool
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		digest, changed = "", false
		cm, err := c.Kubernetes.CoreV1().ConfigMaps(namespace).Get(ctx, LocalPathConfigMap, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get %s/%s: %w", namespace, LocalPathConfigMap, err)
		}
		current, ok := cm.Data[LocalPathHelperPodKey]
		if !ok {
			return fmt.Errorf("%w: %s/%s has no %s", ErrHelperPodTemplateUnusable, namespace, LocalPathConfigMap, LocalPathHelperPodKey)
		}
		updated, needed, err := TolerateAllTaintsInHelperPod(current)
		if err != nil {
			return fmt.Errorf("%s/%s: %w", namespace, LocalPathConfigMap, err)
		}
		if !needed {
			digest = HelperPodDigest(current)
			return nil
		}
		patch, err := json.Marshal(map[string]any{
			"metadata": map[string]any{"resourceVersion": cm.ResourceVersion},
			"data":     map[string]string{LocalPathHelperPodKey: updated},
		})
		if err != nil {
			return err
		}
		if _, err := c.Kubernetes.CoreV1().ConfigMaps(namespace).Patch(ctx, LocalPathConfigMap, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			return fmt.Errorf("patch %s/%s: %w", namespace, LocalPathConfigMap, err)
		}
		digest, changed = HelperPodDigest(updated), true
		return nil
	})
	if err != nil {
		return "", false, err
	}
	return digest, changed, nil
}
