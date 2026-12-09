package kube

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"
)

// kindHelperPod is the helperPod.yaml kind ships; k3s ships one without
// priorityClassName and tolerations.
const kindHelperPod = `apiVersion: v1
kind: Pod
metadata:
  name: helper-pod
spec:
  priorityClassName: system-node-critical
  tolerations:
    - key: node.kubernetes.io/disk-pressure
      operator: Exists
      effect: NoSchedule
  containers:
  - name: helper-pod
    image: docker.io/kindest/local-path-helper:v20230510-486859a6
    imagePullPolicy: IfNotPresent
`

const k3sHelperPod = `apiVersion: v1
kind: Pod
metadata:
  name: helper-pod
spec:
  containers:
  - name: helper-pod
    image: "rancher/mirrored-library-busybox:1.36.1"
    imagePullPolicy: IfNotPresent
`

func TestTolerateAllTaintsInHelperPod(t *testing.T) {
	readOnlyTaint := corev1.Taint{
		Key:    "bloodraven-playground.db-readonly.bloodraven.shipstream.io/playground",
		Value:  "true",
		Effect: corev1.TaintEffectNoExecute,
	}
	otherGroupTaint := corev1.Taint{
		Key:    "bloodraven-playground.db-readonly.bloodraven.shipstream.io/inventory",
		Effect: corev1.TaintEffectNoExecute,
	}
	diskPressure := corev1.Taint{Key: "node.kubernetes.io/disk-pressure", Effect: corev1.TaintEffectNoSchedule}

	for _, tc := range []struct {
		name        string
		in          string
		wantChanged bool
		wantImage   string
	}{
		{name: "kind", in: kindHelperPod, wantChanged: true, wantImage: "docker.io/kindest/local-path-helper:v20230510-486859a6"},
		{name: "k3s", in: k3sHelperPod, wantChanged: true, wantImage: "rancher/mirrored-library-busybox:1.36.1"},
		{name: "already tolerates every taint", in: k3sHelperPod + "  tolerations:\n  - operator: Exists\n", wantChanged: false, wantImage: "rancher/mirrored-library-busybox:1.36.1"},
		{name: "one key only", in: k3sHelperPod + "  tolerations:\n  - key: a\n    operator: Exists\n", wantChanged: true, wantImage: "rancher/mirrored-library-busybox:1.36.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, changed, err := TolerateAllTaintsInHelperPod(tc.in)
			if err != nil {
				t.Fatal(err)
			}
			if changed != tc.wantChanged {
				t.Fatalf("changed = %v, want %v", changed, tc.wantChanged)
			}
			if !changed && out != tc.in {
				t.Fatalf("unchanged template was rewritten:\n%s", out)
			}
			var pod corev1.Pod
			if err := yaml.UnmarshalStrict([]byte(out), &pod); err != nil {
				t.Fatalf("output is not a Pod: %v\n%s", err, out)
			}
			if len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Image != tc.wantImage || pod.Name != "helper-pod" {
				t.Fatalf("template fields not kept: %+v", pod)
			}
			for _, taint := range []corev1.Taint{readOnlyTaint, otherGroupTaint, diskPressure} {
				tolerated := false
				for _, tol := range pod.Spec.Tolerations {
					// An Exists toleration matches a taint when its key and
					// effect are empty or equal to the taint's.
					if tol.Operator == corev1.TolerationOpExists &&
						(tol.Key == "" || tol.Key == taint.Key) &&
						(tol.Effect == "" || tol.Effect == taint.Effect) {
						tolerated = true
					}
				}
				if !tolerated {
					t.Errorf("taint %s:%s not tolerated by %+v", taint.Key, taint.Effect, pod.Spec.Tolerations)
				}
			}
			again, changedAgain, err := TolerateAllTaintsInHelperPod(out)
			if err != nil || changedAgain || again != out {
				t.Fatalf("second pass changed the template (changed=%v err=%v)", changedAgain, err)
			}
		})
	}
}

func TestTolerateAllTaintsInHelperPodRejectsInvalid(t *testing.T) {
	for _, in := range []string{"", "apiVersion: v1\nkind: Pod\n", "spec: [\n"} {
		if _, _, err := TolerateAllTaintsInHelperPod(in); !errors.Is(err, ErrHelperPodTemplateUnusable) {
			t.Errorf("%q: err = %v, want ErrHelperPodTemplateUnusable", in, err)
		}
	}
}

func TestEnsureLocalPathHelperToleratesTaints(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: LocalPathConfigMap, Namespace: "local-path-storage"},
		Data:       map[string]string{"config.json": "{}", LocalPathHelperPodKey: kindHelperPod},
	}
	c := &Client{Kubernetes: fake.NewSimpleClientset(cm)}
	ctx := context.Background()

	digest, changed, err := c.EnsureLocalPathHelperToleratesTaints(ctx, "local-path-storage")
	if err != nil || !changed {
		t.Fatalf("first pass: changed=%v err=%v", changed, err)
	}
	got, err := c.Kubernetes.CoreV1().ConfigMaps("local-path-storage").Get(ctx, LocalPathConfigMap, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Data["config.json"] != "{}" {
		t.Errorf("config.json changed: %q", got.Data["config.json"])
	}
	var pod corev1.Pod
	if err := yaml.Unmarshal([]byte(got.Data[LocalPathHelperPodKey]), &pod); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(pod.Spec.Tolerations, localPathHelperTolerations) {
		t.Errorf("tolerations = %+v", pod.Spec.Tolerations)
	}
	if want := HelperPodDigest(got.Data[LocalPathHelperPodKey]); digest != want {
		t.Errorf("digest = %s, want the digest of the stored template %s", digest, want)
	}

	again, changed, err := c.EnsureLocalPathHelperToleratesTaints(ctx, "local-path-storage")
	if err != nil || changed || again != digest {
		t.Fatalf("second pass: changed=%v digest=%s (want %s) err=%v", changed, again, digest, err)
	}

	if _, _, err := c.EnsureLocalPathHelperToleratesTaints(ctx, "kube-system"); err == nil || !strings.Contains(err.Error(), LocalPathConfigMap) || errors.Is(err, ErrHelperPodTemplateUnusable) {
		t.Errorf("missing ConfigMap: err = %v", err)
	}
}

func TestEnsureLocalPathHelperToleratesTaintsUnusableTemplate(t *testing.T) {
	for name, data := range map[string]map[string]string{
		"no helperPod.yaml": {"config.json": "{}"},
		"not a pod":         {LocalPathHelperPodKey: "spec: [\n"},
	} {
		t.Run(name, func(t *testing.T) {
			cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: LocalPathConfigMap, Namespace: "kube-system"}, Data: data}
			c := &Client{Kubernetes: fake.NewSimpleClientset(cm)}
			_, changed, err := c.EnsureLocalPathHelperToleratesTaints(context.Background(), "kube-system")
			if !errors.Is(err, ErrHelperPodTemplateUnusable) || changed {
				t.Fatalf("changed=%v err=%v, want ErrHelperPodTemplateUnusable", changed, err)
			}
			got, _ := c.Kubernetes.CoreV1().ConfigMaps("kube-system").Get(context.Background(), LocalPathConfigMap, metav1.GetOptions{})
			if !reflect.DeepEqual(got.Data, data) {
				t.Errorf("ConfigMap changed: %v", got.Data)
			}
		})
	}
}

// A write that races another writer of the ConfigMap is retried on a fresh
// read, so the other writer's change is kept.
func TestEnsureLocalPathHelperToleratesTaintsRetriesConflict(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: LocalPathConfigMap, Namespace: "local-path-storage"},
		Data:       map[string]string{LocalPathHelperPodKey: kindHelperPod},
	}
	cs := fake.NewSimpleClientset(cm)
	conflicts := 0
	cs.PrependReactor("patch", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		if conflicts > 0 {
			return false, nil, nil
		}
		conflicts++
		// Another writer changes the helper image first.
		other := cm.DeepCopy()
		other.Data[LocalPathHelperPodKey] = strings.Replace(kindHelperPod, "v20230510-486859a6", "v2", 1)
		if err := cs.Tracker().Update(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, other, other.Namespace); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, LocalPathConfigMap, errors.New("changed"))
	})
	c := &Client{Kubernetes: cs}
	_, changed, err := c.EnsureLocalPathHelperToleratesTaints(context.Background(), "local-path-storage")
	if err != nil || !changed || conflicts != 1 {
		t.Fatalf("changed=%v conflicts=%d err=%v", changed, conflicts, err)
	}
	got, _ := cs.CoreV1().ConfigMaps("local-path-storage").Get(context.Background(), LocalPathConfigMap, metav1.GetOptions{})
	var pod corev1.Pod
	if err := yaml.Unmarshal([]byte(got.Data[LocalPathHelperPodKey]), &pod); err != nil {
		t.Fatal(err)
	}
	if pod.Spec.Containers[0].Image != "docker.io/kindest/local-path-helper:v2" {
		t.Errorf("the other writer's image was lost: %s", pod.Spec.Containers[0].Image)
	}
	if !reflect.DeepEqual(pod.Spec.Tolerations, localPathHelperTolerations) {
		t.Errorf("tolerations = %+v", pod.Spec.Tolerations)
	}
}

func TestLocalPathProvisionerNamespacesMatchesTheNameOnly(t *testing.T) {
	cs := fake.NewSimpleClientset(
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: LocalPathConfigMap, Namespace: "kube-system"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: LocalPathConfigMap, Namespace: "local-path-storage"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "coredns", Namespace: "kube-system"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "local-path-config-backup", Namespace: "default"}},
	)
	var selector string
	cs.PrependReactor("list", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		selector = action.(k8stesting.ListAction).GetListRestrictions().Fields.String()
		return false, nil, nil
	})
	c := &Client{Kubernetes: cs}
	got, err := c.LocalPathProvisionerNamespaces(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if want := []string{"kube-system", "local-path-storage"}; !reflect.DeepEqual(got, want) {
		t.Errorf("namespaces = %v, want %v", got, want)
	}
	if selector != "metadata.name="+LocalPathConfigMap {
		t.Errorf("field selector = %q", selector)
	}
}
