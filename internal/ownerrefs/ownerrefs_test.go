package ownerrefs

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	metadatafake "k8s.io/client-go/metadata/fake"
	clienttesting "k8s.io/client-go/testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

var old = v1beta1.DeprecatedGroupVersion.String()

func ref(apiVersion, kind string, uid types.UID) metav1.OwnerReference {
	controller := true
	return metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: "lion", UID: uid, Controller: &controller, BlockOwnerDeletion: &controller}
}

func TestStale(t *testing.T) {
	tests := []struct {
		name  string
		refs  []metav1.OwnerReference
		owner types.UID
		want  []int
	}{
		{name: "current", refs: []metav1.OwnerReference{ref(Target, "MysqlFailoverGroup", "a")}},
		{name: "v1alpha1", refs: []metav1.OwnerReference{ref(old, "MysqlFailoverGroup", "a")}, want: []int{0}},
		{name: "every Bloodraven kind", refs: []metav1.OwnerReference{ref(old, "MysqlFailoverGroup", "a"), ref(old, "MysqlDatabase", "b"),
			ref(old, "MysqlBackup", "c"), ref(old, "MysqlBackupVerification", "d"), ref(old, "MysqlStandbyCluster", "e")}, want: []int{0, 1, 2, 3, 4}},
		// Not Bloodraven's to rewrite: Target may not serve the kind, and a
		// newer version must not be moved back.
		{name: "a newer version", refs: []metav1.OwnerReference{ref("shipstream.io/v2", "MysqlBackup", "a"), ref("shipstream.io/v1", "MysqlFailoverGroup", "b")}},
		{name: "another kind of the group", refs: []metav1.OwnerReference{ref(old, "Tenant", "a")}},
		{name: "another group", refs: []metav1.OwnerReference{ref("apps/v1", "ReplicaSet", "a"), ref("example.com/v1alpha1", "Thing", "b")}},
		{name: "core group", refs: []metav1.OwnerReference{ref("v1", "ConfigMap", "a")}},
		{name: "unparsable", refs: []metav1.OwnerReference{ref("a/b/c", "X", "a")}},
		{name: "mixed", refs: []metav1.OwnerReference{ref(Target, "MysqlFailoverGroup", "a"), ref(old, "MysqlBackup", "b"), ref(old, "MysqlFailoverGroup", "c")}, want: []int{1, 2}},
		{name: "one owner only", refs: []metav1.OwnerReference{ref(old, "MysqlBackup", "b"), ref(old, "MysqlFailoverGroup", "c")}, owner: "c", want: []int{1}},
		{name: "owner without stale reference", refs: []metav1.OwnerReference{ref(old, "MysqlBackup", "b")}, owner: "c"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Stale(tt.refs, tt.owner); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Stale = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPatch(t *testing.T) {
	refs := []metav1.OwnerReference{ref(Target, "MysqlFailoverGroup", "a"), ref(old, "MysqlBackup", "b")}
	raw, err := Patch(refs, []int{1})
	if err != nil {
		t.Fatal(err)
	}
	var ops []map[string]any
	if err := json.Unmarshal(raw, &ops); err != nil {
		t.Fatal(err)
	}
	want := []map[string]any{
		{"op": "test", "path": "/metadata/ownerReferences/1/uid", "value": "b"},
		{"op": "test", "path": "/metadata/ownerReferences/1/apiVersion", "value": old},
		{"op": "replace", "path": "/metadata/ownerReferences/1/apiVersion", "value": Target},
	}
	if !reflect.DeepEqual(ops, want) {
		t.Errorf("Patch = %s", raw)
	}
	if _, err := Patch(refs, nil); err == nil {
		t.Error("an empty patch was built")
	}
	if _, err := Patch(refs, []int{2}); err == nil {
		t.Error("a patch for an index out of range was built")
	}
}

func object(gvk schema.GroupVersionKind, ns, name string, refs ...metav1.OwnerReference) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta:   metav1.TypeMeta{APIVersion: gvk.GroupVersion().String(), Kind: gvk.Kind},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, OwnerReferences: refs},
	}
}

func resourceOf(t *testing.T, kind string) Resource {
	t.Helper()
	for _, r := range Dependents {
		if r.Kind == kind {
			return r
		}
	}
	t.Fatalf("%s is not a dependent", kind)
	return Resource{}
}

func fakeMetadata(t *testing.T, objs ...runtime.Object) *metadatafake.FakeMetadataClient {
	t.Helper()
	scheme := metadatafake.NewTestScheme()
	for _, r := range Dependents {
		gvk := r.GVK()
		scheme.AddKnownTypeWithName(gvk, &metav1.PartialObjectMetadata{})
		scheme.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &metav1.PartialObjectMetadataList{})
	}
	return metadatafake.NewSimpleMetadataClient(scheme, objs...)
}

func TestFindAndRewrite(t *testing.T) {
	job, secret, cm := resourceOf(t, "Job"), resourceOf(t, "Secret"), resourceOf(t, "ConfigMap")
	mc := fakeMetadata(t,
		object(job.GVK(), "orders", "dump", ref(old, "MysqlBackup", "b")),
		object(secret.GVK(), "orders", "key", ref(Target, "MysqlBackup", "b")),
		object(cm.GVK(), "orders", "config", ref("v1", "ConfigMap", "x"), ref(old, "MysqlFailoverGroup", "g")),
		object(cm.GVK(), "billing", "config", ref(old, "MysqlFailoverGroup", "h")),
	)
	scan, err := Find(context.Background(), mc, "")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, d := range scan.Stale {
		got = append(got, d.String())
	}
	want := []string{
		"ConfigMap billing/config, owned by MysqlFailoverGroup lion (shipstream.io/v1alpha1)",
		"ConfigMap orders/config, owned by MysqlFailoverGroup lion (shipstream.io/v1alpha1)",
		"Job orders/dump, owned by MysqlBackup lion (shipstream.io/v1alpha1)",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Find = %q, want %q", got, want)
	}
	if scan.Checked["ConfigMap"] != 2 || scan.Checked["Secret"] != 1 || len(scan.Unchecked) != 0 {
		t.Errorf("Checked = %v, Unchecked = %v", scan.Checked, scan.Unchecked)
	}
	if got := ByKind(scan.Stale); got != "ConfigMap=2, Job=1" {
		t.Errorf("ByKind = %q", got)
	}

	inNamespace, err := Find(context.Background(), mc, "orders")
	if err != nil {
		t.Fatal(err)
	}
	if len(inNamespace.Stale) != 2 {
		t.Errorf("Find in one namespace = %d dependents, want 2", len(inNamespace.Stale))
	}

	for _, d := range scan.Stale {
		if err := Rewrite(context.Background(), mc, d); err != nil {
			t.Fatalf("Rewrite %s: %v", d, err)
		}
	}
	after, err := Find(context.Background(), mc, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Stale) != 0 {
		t.Fatalf("after the rewrite: %v", after.Stale)
	}
	got2, err := mc.Resource(cm.GVR()).Namespace("orders").Get(context.Background(), "config", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	refs := got2.GetOwnerReferences()
	if refs[0].APIVersion != "v1" || refs[1].APIVersion != Target || refs[1].UID != "g" || refs[1].Controller == nil || !*refs[1].Controller {
		t.Errorf("references after the rewrite = %+v", refs)
	}
}

// A dependent whose references moved since they were read is not
// rewritten: the test operations of the patch fail.
func TestRewriteGuardsOnTheReadReferences(t *testing.T) {
	cm := resourceOf(t, "ConfigMap")
	mc := fakeMetadata(t, object(cm.GVK(), "orders", "config", ref(Target, "MysqlFailoverGroup", "new-owner")))
	d := Dependent{Resource: cm, Namespace: "orders", Name: "config",
		Refs: []metav1.OwnerReference{ref(old, "MysqlFailoverGroup", "old-owner")}, Stale: []int{0}}
	if err := Rewrite(context.Background(), mc, d); err == nil {
		t.Fatal("a patch built from references that changed since was applied")
	}
	got, err := mc.Resource(cm.GVR()).Namespace("orders").Get(context.Background(), "config", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if r := got.GetOwnerReferences()[0]; r.UID != "new-owner" || r.APIVersion != Target {
		t.Errorf("the reference was changed to %+v", r)
	}

	// A dependent deleted since it was read is not an error.
	gone := Dependent{Resource: cm, Namespace: "orders", Name: "gone", Refs: d.Refs, Stale: d.Stale}
	if err := Rewrite(context.Background(), mc, gone); err != nil {
		t.Errorf("Rewrite of a deleted dependent = %v", err)
	}
}

// A kind the API server does not serve is reported as such, a kind that
// cannot be listed is reported unchecked, and the other kinds are read.
func TestFindReportsKindsItCannotRead(t *testing.T) {
	mc := fakeMetadata(t, object(resourceOf(t, "Job").GVK(), "orders", "dump", ref(old, "MysqlBackup", "b")))
	mc.PrependReactor("list", "dnsendpoints", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "externaldns.k8s.io", Resource: "dnsendpoints"}, "")
	})
	mc.PrependReactor("list", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "", errors.New("no"))
	})
	scan, err := Find(context.Background(), mc, "")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(scan.NotServed, ",") != "DNSEndpoint" {
		t.Errorf("NotServed = %v", scan.NotServed)
	}
	if _, ok := scan.Unchecked["Secret"]; !ok || len(scan.Unchecked) != 1 {
		t.Errorf("Unchecked = %v", scan.Unchecked)
	}
	if len(scan.Stale) != 1 {
		t.Errorf("Stale = %v", scan.Stale)
	}
}

// The stale references read before a failure are returned: those of the
// pages before a failed page, with the kind reported unchecked, and those
// of the kinds before a cancellation, with the context's error.
func TestFindKeepsWhatItReadBeforeAFailure(t *testing.T) {
	cm := resourceOf(t, "ConfigMap")
	mc := fakeMetadata(t, object(resourceOf(t, "Service").GVK(), "orders", "svc", ref(old, "MysqlFailoverGroup", "g")))
	pages := 0
	mc.PrependReactor("list", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		pages++
		if pages == 1 {
			// The fake metadata client takes a metav1.List from a reactor.
			list := &metav1.List{Items: []runtime.RawExtension{{Object: object(cm.GVK(), "orders", "first", ref(old, "MysqlFailoverGroup", "g"))}}}
			list.Continue = "next"
			return true, list, nil
		}
		return true, nil, apierrors.NewResourceExpired("the continue token expired")
	})
	scan, err := Find(context.Background(), mc, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := scan.Unchecked["ConfigMap"]; !ok {
		t.Errorf("Unchecked = %v, want ConfigMap", scan.Unchecked)
	}
	if got := ByKind(scan.Stale); got != "ConfigMap=1, Service=1" {
		t.Errorf("Stale = %s, want the first page's ConfigMap and the Service", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	mc = fakeMetadata(t, object(resourceOf(t, "Service").GVK(), "orders", "svc", ref(old, "MysqlFailoverGroup", "g")))
	mc.PrependReactor("list", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		cancel()
		return true, nil, context.Canceled
	})
	scan, err = Find(ctx, mc, "")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Find = %v, want the context's error", err)
	}
	if got := ByKind(scan.Stale); got != "Service=1" {
		t.Errorf("Stale = %s, want the Service read before the cancellation", got)
	}
	if _, ok := scan.Unchecked["Secret"]; !ok {
		t.Errorf("Unchecked = %v, want Secret", scan.Unchecked)
	}
}
