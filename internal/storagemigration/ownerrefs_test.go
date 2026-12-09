package storagemigration

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	metadatafake "k8s.io/client-go/metadata/fake"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/shipstream/bloodraven/internal/crdcompat"
	"github.com/shipstream/bloodraven/internal/ownerrefs"
)

func dependentOf(t *testing.T, kind, name, ownerAPIVersion string, uid types.UID) *metav1.PartialObjectMetadata {
	t.Helper()
	for _, r := range ownerrefs.Dependents {
		if r.Kind != kind {
			continue
		}
		controller := true
		return &metav1.PartialObjectMetadata{
			TypeMeta: metav1.TypeMeta{APIVersion: r.GVK().GroupVersion().String(), Kind: kind},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "orders", OwnerReferences: []metav1.OwnerReference{{
				APIVersion: ownerAPIVersion, Kind: "MysqlFailoverGroup", Name: "lion", UID: uid, Controller: &controller, BlockOwnerDeletion: &controller,
			}}},
		}
	}
	t.Fatalf("%s is not a dependent", kind)
	return nil
}

func ownerAPIVersion(t *testing.T, md *metadatafake.FakeMetadataClient, kind, name string) string {
	t.Helper()
	for _, r := range ownerrefs.Dependents {
		if r.Kind == kind {
			obj, err := md.Resource(r.GVR()).Namespace("orders").Get(context.Background(), name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			return obj.GetOwnerReferences()[0].APIVersion
		}
	}
	t.Fatalf("%s is not a dependent", kind)
	return ""
}

func markMigrated(t *testing.T, c client.Client) {
	t.Helper()
	for _, r := range crdcompat.Resources {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := c.Get(context.Background(), client.ObjectKey{Name: r.CRDName()}, crd); err != nil {
			t.Fatal(err)
		}
		crd.Status.StoredVersions = []string{crdcompat.StorageVersion}
		if err := c.Status().Update(context.Background(), crd); err != nil {
			t.Fatal(err)
		}
	}
}

func patches(md *metadatafake.FakeMetadataClient) int {
	n := 0
	for _, a := range md.Actions() {
		if a.GetVerb() == "patch" {
			n++
		}
	}
	return n
}

var deprecated = crdcompat.Group + "/" + crdcompat.DeprecatedVersion

// Step 6: the dependents the operator created before the upgrade are
// rewritten to name their owner through the storage version, beside the
// objects' own migration.
func TestRun_RewritesOwnerReferences(t *testing.T) {
	c, dyn, md := fakeCluster(t,
		dependentOf(t, "Job", "dump", deprecated, "fg"),
		dependentOf(t, "StatefulSet", "lion-dragonfly", deprecated, "fg"),
		dependentOf(t, "Secret", "current", ownerrefs.Target, "fg"),
	)
	var out bytes.Buffer
	if err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, Out: &out}); err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	for _, kind := range []string{"Job", "StatefulSet"} {
		name := map[string]string{"Job": "dump", "StatefulSet": "lion-dragonfly"}[kind]
		if got := ownerAPIVersion(t, md, kind, name); got != ownerrefs.Target {
			t.Errorf("%s %s names %s after the migration", kind, name, got)
		}
	}
	if patches(md) != 2 {
		t.Errorf("%d patches, want one per stale dependent", patches(md))
	}
	report := out.String()
	for _, want := range []string{"1 rewritten to shipstream.io/v1beta1", "Every owner reference to a Bloodraven object, on the kinds the operator creates, names shipstream.io/v1beta1.",
		"Done. Every Bloodraven object is stored as shipstream.io/v1beta1."} {
		if !strings.Contains(report, want) {
			t.Errorf("the report lacks %q:\n%s", want, report)
		}
	}
}

// A cluster whose objects were migrated by an earlier plugin still gets
// its owner references rewritten, and a run after that has nothing to do.
func TestRun_RewritesOwnerReferencesAfterTheObjectsWereMigrated(t *testing.T) {
	c, dyn, md := fakeCluster(t, dependentOf(t, "PersistentVolumeClaim", "data", deprecated, "fg"))
	markMigrated(t, c)
	var out bytes.Buffer
	if err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, Out: &out}); err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	if got := ownerAPIVersion(t, md, "PersistentVolumeClaim", "data"); got != ownerrefs.Target {
		t.Fatalf("the claim names %s:\n%s", got, out.String())
	}
	if strings.Contains(out.String(), "Nothing to do") {
		t.Errorf("a run that rewrote a reference says there was nothing to do:\n%s", out.String())
	}
	out.Reset()
	if err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, Out: &out}); err != nil || !strings.Contains(out.String(), "Nothing to do") {
		t.Fatalf("second run = %v:\n%s", err, out.String())
	}
	if patches(md) != 1 {
		t.Errorf("%d patches over both runs, want 1", patches(md))
	}
}

func TestRun_DryRunReportsOwnerReferences(t *testing.T) {
	c, dyn, md := fakeCluster(t, dependentOf(t, "Job", "dump", deprecated, "fg"))
	var out bytes.Buffer
	if err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, DryRun: true, Out: &out}); err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	if patches(md) != 0 {
		t.Error("a dry run patched a dependent")
	}
	for _, want := range []string{"1 would be rewritten", "would rewrite: Job orders/dump, owned by MysqlFailoverGroup lion (shipstream.io/v1alpha1)", "Dry run: nothing was changed."} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the report lacks %q:\n%s", want, out.String())
		}
	}
}

// A reference the API server refuses to rewrite fails the run, without
// holding back the trim of status.storedVersions: the two are independent.
func TestRun_OwnerReferenceRefusedIsReported(t *testing.T) {
	c, dyn, md := fakeCluster(t, dependentOf(t, "Secret", "key", deprecated, "fg"))
	md.PrependReactor("patch", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "key", errors.New("cannot set an ownerRef on a resource you can't delete"))
	})
	var out bytes.Buffer
	err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, Out: &out, conflictRetries: 2, conflictBackoff: time.Millisecond})
	var refusal *Refusal
	if !errors.As(err, &refusal) || !strings.Contains(out.String(), "Secret orders/key") || !strings.Contains(out.String(), "can't delete") {
		t.Fatalf("Run = %v, want the refused rewrite reported:\n%s", err, out.String())
	}
	if patches(md) != 1 {
		t.Errorf("%d patches: a refusal whose references did not move is not retried", patches(md))
	}
	for _, r := range crdcompat.Resources {
		if got := storedVersions(t, c, r.CRDName()); got != crdcompat.StorageVersion {
			t.Errorf("%s storedVersions = [%s]", r.CRDName(), got)
		}
	}
}

// A dependent whose references changed between the scan and the patch is
// read again and rewritten from what it holds now.
func TestRun_OwnerReferencesThatMovedAreReadAgain(t *testing.T) {
	c, dyn, md := fakeCluster(t, dependentOf(t, "ConfigMap", "config", deprecated, "fg"))
	moved := false
	md.PrependReactor("patch", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		if moved {
			return false, nil, nil
		}
		moved = true
		// Another writer adds a reference before the first patch lands.
		obj := dependentOf(t, "ConfigMap", "config", deprecated, "fg")
		obj.OwnerReferences = append([]metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "x", UID: "x"}}, obj.OwnerReferences...)
		gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
		if err := md.Tracker().Update(gvr, obj, "orders"); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, "config", nil)
	})
	var out bytes.Buffer
	if err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, Out: &out, conflictBackoff: time.Millisecond}); err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	obj, err := md.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("orders").Get(context.Background(), "config", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	refs := obj.GetOwnerReferences()
	if len(refs) != 2 || refs[0].APIVersion != "v1" || refs[1].APIVersion != ownerrefs.Target {
		t.Errorf("references = %+v", refs)
	}
}

// denying answers the access reviews of c with "not allowed" for every
// permission deny matches.
func denying(t *testing.T, c client.Client, deny func(authorizationv1.ResourceAttributes) bool) client.Client {
	t.Helper()
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if review, ok := obj.(*authorizationv1.SelfSubjectAccessReview); ok {
				review.Status.Allowed = !deny(*review.Spec.ResourceAttributes)
				return nil
			}
			return c.Create(ctx, obj, opts...)
		},
	})
}

// An account bound to the storage role alone migrates the objects; step 6
// is skipped and says so, with what is missing, and nothing of the
// operator's dependents is read or written.
func TestRun_OwnerReferencesSkippedWithoutTheirPermissions(t *testing.T) {
	c, dyn, md := fakeCluster(t, dependentOf(t, "Job", "dump", deprecated, "fg"))
	c = denying(t, c, func(a authorizationv1.ResourceAttributes) bool {
		return a.Group != crdcompat.Group && a.Group != apiextensionsv1.GroupName
	})
	var out bytes.Buffer
	if err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, Out: &out}); err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	if len(md.Actions()) != 0 {
		t.Errorf("step 6 read or wrote without its permissions: %v", md.Actions())
	}
	report := out.String()
	for _, want := range []string{"Owner references to Bloodraven objects: not checked. The account lacks:", "list secrets in the core group",
		"bloodraven-owner-reference-migrator", "Done. Every Bloodraven object is stored as shipstream.io/v1beta1."} {
		if !strings.Contains(report, want) {
			t.Errorf("the report lacks %q:\n%s", want, report)
		}
	}
	if strings.Contains(report, "Every owner reference") {
		t.Errorf("a skipped step 6 reports the owner references as current:\n%s", report)
	}
	for _, r := range crdcompat.Resources {
		if got := storedVersions(t, c, r.CRDName()); got != crdcompat.StorageVersion {
			t.Errorf("%s storedVersions = [%s]", r.CRDName(), got)
		}
	}
}

// DNSEndpoint is asked for only where the cluster serves it.
func TestOwnerReferencePermissionsDropKindsNotServed(t *testing.T) {
	has := func(perms []Permission) bool {
		for _, p := range perms {
			if p.Resource == "dnsendpoints" {
				return true
			}
		}
		return false
	}
	if !has(OwnerReferencePermissions(nil)) || !has(OwnerReferencePermissions(func(ownerrefs.Resource) bool { return true })) {
		t.Error("DNSEndpoint is not asked for where it is served")
	}
	if has(OwnerReferencePermissions(func(r ownerrefs.Resource) bool { return !r.Optional })) {
		t.Error("DNSEndpoint is asked for where it is not served")
	}
	// The fake cluster's discovery has no externaldns.k8s.io: a denied
	// grant on it does not stop step 6.
	c, dyn, md := fakeCluster(t, dependentOf(t, "Job", "dump", deprecated, "fg"))
	c = denying(t, c, func(a authorizationv1.ResourceAttributes) bool { return a.Group == "externaldns.k8s.io" })
	var out bytes.Buffer
	if err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, Out: &out}); err != nil || strings.Contains(out.String(), "not checked") {
		t.Fatalf("Run = %v:\n%s", err, out.String())
	}
}

// A dry run whose checks were incomplete does not pass: the run would
// refuse for the same kind.
func TestRun_DryRunRefusesWhenAKindCannotBeChecked(t *testing.T) {
	c, dyn, md := fakeCluster(t, dependentOf(t, "Job", "dump", deprecated, "fg"))
	md.PrependReactor("list", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("a webhook is down")
	})
	var out bytes.Buffer
	err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, DryRun: true, Out: &out})
	var refusal *Refusal
	if !errors.As(err, &refusal) {
		t.Fatalf("Run = %v, want a refusal:\n%s", err, out.String())
	}
	for _, want := range []string{"Secret: could not be listed", "Dry run: nothing was changed, and the checks above are incomplete."} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the report lacks %q:\n%s", want, out.String())
		}
	}
	if patches(md) != 0 {
		t.Error("a dry run patched a dependent")
	}
}

// A kind that cannot be listed fails the real run under the owner
// references, while the storage migration is reported done.
func TestRun_KindThatCannotBeListedIsReported(t *testing.T) {
	c, dyn, md := fakeCluster(t, dependentOf(t, "Job", "dump", deprecated, "fg"))
	md.PrependReactor("list", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("unavailable")
	})
	var out bytes.Buffer
	err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, Out: &out})
	var refusal *Refusal
	if !errors.As(err, &refusal) {
		t.Fatalf("Run = %v, want a refusal:\n%s", err, out.String())
	}
	report := out.String()
	for _, want := range []string{"Lease                    not checked", "Owner references not finished:", "Lease: could not be listed",
		"Done. Every Bloodraven object is stored as shipstream.io/v1beta1."} {
		if !strings.Contains(report, want) {
			t.Errorf("the report lacks %q:\n%s", want, report)
		}
	}
	if strings.Contains(report, "status.storedVersions was left alone") || strings.Contains(report, "Every owner reference") {
		t.Errorf("the report blames the storage migration or claims the references are current:\n%s", report)
	}
	if got := ownerAPIVersion(t, md, "Job", "dump"); got != ownerrefs.Target {
		t.Errorf("the Job names %s: a failed list of another kind held it back", got)
	}
}

// A patch that fails for a reason that may heal is retried although the
// references did not move.
func TestRun_TransientOwnerReferenceFailureIsRetried(t *testing.T) {
	c, dyn, md := fakeCluster(t, dependentOf(t, "Secret", "key", deprecated, "fg"))
	fails := 2
	md.PrependReactor("patch", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		if fails > 0 {
			fails--
			return true, nil, apierrors.NewServiceUnavailable("etcd leader change")
		}
		return false, nil, nil
	})
	var out bytes.Buffer
	if err := Run(context.Background(), Options{Client: c, Dynamic: dyn, Metadata: md, Out: &out, conflictBackoff: time.Millisecond}); err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	if got := ownerAPIVersion(t, md, "Secret", "key"); got != ownerrefs.Target {
		t.Errorf("the Secret names %s after transient failures", got)
	}
	if patches(md) != 3 {
		t.Errorf("%d patches, want 2 failures and a success", patches(md))
	}
}
