package kube

import (
	"context"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestDrainablePods(t *testing.T) {
	yes := true
	owned := func(kind string) []metav1.OwnerReference {
		return []metav1.OwnerReference{{Kind: kind, Name: "x", Controller: &yes}}
	}
	now := metav1.Now()
	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "mysql", OwnerReferences: owned("ReplicaSet")}},
		{ObjectMeta: metav1.ObjectMeta{Name: "bare"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "csi-node", OwnerReferences: owned("DaemonSet")}},
		{ObjectMeta: metav1.ObjectMeta{Name: "static", Annotations: map[string]string{mirrorPodAnnotation: "x"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "done"}, Status: corev1.PodStatus{Phase: corev1.PodSucceeded}},
		{ObjectMeta: metav1.ObjectMeta{Name: "failed"}, Status: corev1.PodStatus{Phase: corev1.PodFailed}},
		{ObjectMeta: metav1.ObjectMeta{Name: "leaving", DeletionTimestamp: &now}},
	}
	var got []string
	for _, p := range DrainablePods(pods) {
		got = append(got, p.Name)
	}
	if want := []string{"mysql", "bare"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("DrainablePods = %v, want %v", got, want)
	}
}

func TestCordonOnlyUncordonsWhatChaosCordoned(t *testing.T) {
	ctx := context.Background()
	c := &Client{Kubernetes: fake.NewSimpleClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "a"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "admin"}, Spec: corev1.NodeSpec{Unschedulable: true}},
	)}

	cordoned, err := c.CordonNode(ctx, "a")
	if err != nil || !cordoned {
		t.Fatalf("CordonNode(a) = %v, %v; want true", cordoned, err)
	}
	cordoned, err = c.CordonNode(ctx, "admin")
	if err != nil || cordoned {
		t.Fatalf("CordonNode(admin) = %v, %v; want false for a node someone else cordoned", cordoned, err)
	}
	nodes, err := c.ChaosCordonedNodes(ctx)
	if err != nil || !reflect.DeepEqual(nodes, []string{"a"}) {
		t.Fatalf("ChaosCordonedNodes = %v, %v; want [a]", nodes, err)
	}

	for _, n := range []string{"a", "admin"} {
		if err := c.UncordonChaosNode(ctx, n); err != nil {
			t.Fatalf("UncordonChaosNode(%s): %v", n, err)
		}
	}
	a, _ := c.GetNode(ctx, "a")
	if a.Spec.Unschedulable {
		t.Fatal("node a is still cordoned")
	}
	if _, ok := a.Annotations[ChaosCordonAnnotation]; ok {
		t.Fatal("node a still carries the chaos cordon annotation")
	}
	admin, _ := c.GetNode(ctx, "admin")
	if !admin.Spec.Unschedulable {
		t.Fatal("the administrator's cordon was removed")
	}
	if nodes, _ := c.ChaosCordonedNodes(ctx); len(nodes) != 0 {
		t.Fatalf("ChaosCordonedNodes after uncordon = %v, want none", nodes)
	}
}
