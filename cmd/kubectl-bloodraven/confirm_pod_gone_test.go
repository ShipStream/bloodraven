package main

import (
	"bytes"
	"context"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func TestConfirmPodGone(t *testing.T) {
	const (
		known   = `{"v":1,"groupUID":"u1","generation":4,"site":"pdx","pods":[{"pod":"orders-pdx-a"}]}`
		unknown = `{"v":1,"groupUID":"u1","generation":4,"site":"pdx","pods":[{"pod":""}]}`
	)
	pod := func(name, node string, deleted bool) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "orders",
			Labels: map[string]string{"app.kubernetes.io/name": "mysql", "app.kubernetes.io/instance": "orders", v1beta1.SiteLabel: "pdx"}},
			Spec: corev1.PodSpec{NodeName: node}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
		if deleted {
			now := metav1.NewTime(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
			p.DeletionTimestamp, p.Finalizers = &now, []string{"test/hold"}
		}
		return p
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}, Status: corev1.NodeStatus{
		Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown}}}}
	old, replacement := pod("orders-pdx-a", "n1", true), pod("orders-pdx-b", "n2", false)
	cache := pod("orders-dragonfly-pdx-0", "n2", false)
	cache.Labels["app.kubernetes.io/name"] = "dragonfly"
	for _, tc := range []struct {
		name, record, active string
		pods                 []client.Object
		o                    confirmPodGoneOptions
		want                 string // the annotation written
		errText, outText     string
	}{
		{name: "empty grant origin", record: `{"v":1,"groupUID":"u1","site":"pdx","pods":[{"pod":"orders-pdx-b"}],"grants":[{"site":"iad","pod":""}]}`,
			o: confirmPodGoneOptions{site: "iad", pod: "lost"}, errText: "nothing written", outText: "Unrecorded write grant for site iad, pod (unidentified)\n"},
		{name: "active site sibling under unnamed grant", active: "pdx", record: `{"v":1,"groupUID":"u1","site":"pdx","pods":[{"pod":"orders-pdx-b"}],"grants":[{"site":"pdx","pod":""}]}`,
			pods: []client.Object{old, replacement}, o: confirmPodGoneOptions{site: "pdx", pod: "orders-pdx-a", yes: true}, want: "pdx:pod=orders-pdx-a:id=*:confirm=orders:uid=u1", outText: "Unrecorded write grant for site pdx, pod (unidentified)\n"},
		{name: "active survivor under unnamed grant", active: "pdx", record: `{"v":1,"groupUID":"u1","generation":4,"site":"pdx","pods":[{"pod":"orders-pdx-b"}],"grants":[{"site":"pdx","pod":"orders-pdx-b","previousPods":[""]}]}`,
			pods: []client.Object{replacement}, o: confirmPodGoneOptions{unknown: true, survivor: "orders-pdx-b", yes: true},
			want: "pdx:survivor=orders-pdx-b:record=4:id=*:confirm=orders:uid=u1"},
		{name: "grant on another site", record: `{"v":1,"groupUID":"u1","site":"pdx","pods":[{"pod":"orders-pdx-a"}],"grants":[{"site":"iad","pod":"orders-iad-b","by":"planned:r"}]}`,
			o: confirmPodGoneOptions{site: "iad", pod: "orders-iad-b"}, errText: "nothing written", outText: "Unrecorded write grant for site iad, pod orders-iad-b (planned:r)"},
		{name: "without --yes nothing is written", record: known, pods: []client.Object{old, replacement}, o: confirmPodGoneOptions{pod: "orders-pdx-a"},
			errText: "nothing written", outText: "orders-pdx-a: Terminating since 2026-12-01T00:00:00Z, node n1 (NotReady"},
		{name: "confirmed", record: known, pods: []client.Object{old, replacement}, o: confirmPodGoneOptions{pod: "orders-pdx-a", yes: true},
			want: "pdx:pod=orders-pdx-a:id=*:confirm=orders:uid=u1", outText: "PodConfirmedGone"},
		{name: "a pod the API no longer has", record: known, pods: []client.Object{replacement}, o: confirmPodGoneOptions{pod: "orders-pdx-a", yes: true},
			want: "pdx:pod=orders-pdx-a:id=*:confirm=orders:uid=u1", outText: "that alone does not prove that its mysqld stopped"},
		{name: "the API still runs it", record: known, pods: []client.Object{pod("orders-pdx-a", "n1", false), replacement},
			o: confirmPodGoneOptions{pod: "orders-pdx-a", yes: true}, errText: "kubectl delete pod orders-pdx-a -n orders --wait=false", outText: "orders-pdx-a: Running, node n1 (NotReady"},
		{name: "the site is active", record: known, active: "pdx", o: confirmPodGoneOptions{pod: "orders-pdx-a", yes: true}, errText: "is the active site"},
		{name: "another cluster", record: known, pods: []client.Object{old, replacement}, o: confirmPodGoneOptions{pod: "orders-pdx-a", cluster: " --context prod"},
			errText: "kubectl bloodraven confirm-pod-gone --context prod orders -n orders --site pdx --pod orders-pdx-a --yes"},
		{name: "a pod that could not fence", record: known, pods: []client.Object{replacement}, o: confirmPodGoneOptions{site: "iad", pod: "orders-iad-a"},
			errText: "nothing written", outText: "Pod orders-iad-a reported that it could not fence"},
		{name: "no such site", record: known, o: confirmPodGoneOptions{site: "ord", pod: "orders-pdx-a", yes: true}, errText: "not defined in spec.sites"},
		{name: "an unidentified pod, without --yes", record: unknown, pods: []client.Object{old, replacement, cache}, o: confirmPodGoneOptions{unknown: true},
			errText: "kubectl bloodraven confirm-pod-gone orders -n orders --site pdx --unknown-pod --survivor orders-pdx-b --yes"},
		{name: "an unidentified pod", record: unknown, pods: []client.Object{old, replacement, cache}, o: confirmPodGoneOptions{unknown: true, survivor: "orders-pdx-b", yes: true},
			want: "pdx:survivor=orders-pdx-b:record=4:id=*:confirm=orders:uid=u1"},
		{name: "an unidentified pod, two run", record: unknown, pods: []client.Object{replacement, pod("orders-pdx-c", "n1", false)},
			o: confirmPodGoneOptions{unknown: true}, errText: "2 running pods", outText: "orders-pdx-c: Running"},
		{name: "an unidentified pod, another one runs", record: unknown, pods: []client.Object{replacement, pod("orders-pdx-c", "n1", false)},
			o: confirmPodGoneOptions{unknown: true, survivor: "orders-pdx-b", yes: true}, errText: "still runs pod orders-pdx-c"},
		{name: "every pod is identified: the operator may know of another", record: known, pods: []client.Object{replacement},
			o:    confirmPodGoneOptions{unknown: true, survivor: "orders-pdx-b", yes: true},
			want: "pdx:survivor=orders-pdx-b:record=4:id=*:confirm=orders:uid=u1", outText: "No unidentified pod of site pdx is recorded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := k8sruntime.NewScheme()
			for _, add := range []func(*k8sruntime.Scheme) error{v1beta1.AddToScheme, corev1.AddToScheme} {
				if err := add(scheme); err != nil {
					t.Fatal(err)
				}
			}
			fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: "orders", UID: "u1",
				Annotations: map[string]string{v1beta1.LastWriterAnnotation: tc.record}}}
			fg.Spec.Sites = []v1beta1.SiteSpec{{Name: "iad"}, {Name: "pdx"}}
			fg.Status.ActiveSite = tc.active
			fg.Status.FenceGate = &v1beta1.FenceGateStatus{UnresolvedFenceFailures: []v1beta1.PodFenceFailure{{Site: "iad", Pod: "orders-iad-a"}}}
			objs := []client.Object{fg, node}
			for _, p := range tc.pods {
				objs = append(objs, p.DeepCopyObject().(client.Object))
			}
			cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
			var out bytes.Buffer
			err := confirmPodGone(context.Background(), cl, &out, "orders", "orders", tc.o)
			if (err == nil) != (tc.errText == "") || (err != nil && !strings.Contains(err.Error(), tc.errText)) {
				t.Fatalf("err = %v, want one containing %q", err, tc.errText)
			}
			if !strings.Contains(out.String(), tc.outText) {
				t.Errorf("output %q, want it to contain %q", out.String(), tc.outText)
			}
			var got v1beta1.MysqlFailoverGroup
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(fg), &got); err != nil {
				t.Fatal(err)
			}
			if v := regexp.MustCompile(":id=[^:]+").ReplaceAllString(got.Annotations[v1beta1.ConfirmPodGoneAnnotation], ":id=*"); v != tc.want {
				t.Errorf("annotation %q, want %q", v, tc.want)
			}
		})
	}
}

func TestConfirmPodGoneArguments(t *testing.T) {
	devnull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer devnull.Close()
	for _, args := range [][]string{
		{"confirm-pod-gone"},
		{"confirm-pod-gone", "orders"},
		{"confirm-pod-gone", "orders", "--pod", "a", "--unknown-pod"},
		{"confirm-pod-gone", "orders", "--pod", "a", "--survivor", "b"},
		{"confirm-pod-gone", "orders", "--unknown-pod", "--yes"},
		{"confirm-pod-gone", "orders", "extra", "--pod", "a"},
	} {
		if err := run(args, devnull, devnull); err == nil || strings.Contains(err.Error(), "kubeconfig") {
			t.Errorf("run(%q) = %v, want the arguments refused", args, err)
		}
	}
}
