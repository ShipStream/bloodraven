// Package ownerrefs finds and rewrites owner references that name a
// Bloodraven object through the deprecated API version shipstream.io/v1alpha1
// instead of the one the operator talks (issue #300).
//
// An owner reference records the apiVersion of its owner. Objects the
// operator created before v1.8.0 name shipstream.io/v1alpha1. The garbage
// collector resolves an owner through that version, so once a release
// removes v1alpha1 from the CRDs it can no longer resolve those owners:
// deleting a group would leave its workloads and volumes behind. Only the
// apiVersion of such a reference has to change; the owner's UID, kind and
// name stay what they are.
//
// Three callers share this package: the operator, which rewrites the
// references to each owner it reconciles; `kubectl bloodraven
// migrate-storage`, which rewrites them in every namespace; and the
// operator's check at start, which warns while any remain.
package ownerrefs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/metadata"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/crdcompat"
)

// Target is the apiVersion a reference to a Bloodraven object must name.
var Target = v1beta1.GroupVersion.String()

// Resource is one kind of object the operator creates with an owner
// reference to a Bloodraven object.
type Resource struct {
	Group, Version, Resource, Kind string
	// Optional kinds are served only where an add-on is installed
	// (external-dns's DNSEndpoint).
	Optional bool
}

// GVR returns the resource's GroupVersionResource.
func (r Resource) GVR() schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: r.Group, Version: r.Version, Resource: r.Resource}
}

// GVK returns the resource's GroupVersionKind.
func (r Resource) GVK() schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: r.Group, Version: r.Version, Kind: r.Kind}
}

// Dependents are the kinds the operator creates with an owner reference to
// a MysqlFailoverGroup, a MysqlBackup or a MysqlBackupVerification. A kind
// the operator starts to own must be added here, and to the operator's
// sources (internal/controller/owner_refs.go), which a test compares.
var Dependents = []Resource{
	{Group: "apps", Version: "v1", Resource: "deployments", Kind: "Deployment"},
	{Group: "apps", Version: "v1", Resource: "statefulsets", Kind: "StatefulSet"},
	{Group: "", Version: "v1", Resource: "services", Kind: "Service"},
	{Group: "", Version: "v1", Resource: "configmaps", Kind: "ConfigMap"},
	{Group: "", Version: "v1", Resource: "secrets", Kind: "Secret"},
	{Group: "", Version: "v1", Resource: "persistentvolumeclaims", Kind: "PersistentVolumeClaim"},
	{Group: "", Version: "v1", Resource: "serviceaccounts", Kind: "ServiceAccount"},
	{Group: "policy", Version: "v1", Resource: "poddisruptionbudgets", Kind: "PodDisruptionBudget"},
	{Group: "batch", Version: "v1", Resource: "jobs", Kind: "Job"},
	{Group: "batch", Version: "v1", Resource: "cronjobs", Kind: "CronJob"},
	{Group: "coordination.k8s.io", Version: "v1", Resource: "leases", Kind: "Lease"},
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles", Kind: "Role"},
	{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings", Kind: "RoleBinding"},
	{Group: "externaldns.k8s.io", Version: "v1alpha1", Resource: "dnsendpoints", Kind: "DNSEndpoint", Optional: true},
	{Group: v1beta1.GroupVersion.Group, Version: v1beta1.GroupVersion.Version, Resource: "mysqlbackups", Kind: "MysqlBackup"},
	{Group: v1beta1.GroupVersion.Group, Version: v1beta1.GroupVersion.Version, Resource: "mysqlbackupverifications", Kind: "MysqlBackupVerification"},
}

// Old is the apiVersion a stale reference names: the deprecated version the
// CRDs serve beside Target.
var Old = v1beta1.DeprecatedGroupVersion.String()

// IsStale reports whether ref names one of the Bloodraven kinds through Old.
// A reference to another kind of the shipstream.io group, or through any
// other version, is not Bloodraven's to rewrite: Target may not serve that
// kind, and a newer version must not be moved back.
func IsStale(ref metav1.OwnerReference) bool {
	if ref.APIVersion != Old {
		return false
	}
	for _, r := range crdcompat.Resources {
		if r.Kind == ref.Kind {
			return true
		}
	}
	return false
}

// Stale returns the indexes of the references in refs that are stale. A
// non-empty owner limits them to references to that UID.
func Stale(refs []metav1.OwnerReference, owner types.UID) []int {
	var out []int
	for i, ref := range refs {
		if owner != "" && ref.UID != owner {
			continue
		}
		if IsStale(ref) {
			out = append(out, i)
		}
	}
	return out
}

type jsonPatchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value"`
}

// Patch returns a JSON patch that sets the apiVersion of refs[i], for each
// i in stale, to Target and changes nothing else. Each change is guarded by
// test operations on the reference's UID and old apiVersion, so the patch
// needs no resourceVersion: it applies to whatever the API server holds,
// and fails without writing when the references moved since refs was read.
// Other writers of the object are never overwritten.
func Patch(refs []metav1.OwnerReference, stale []int) ([]byte, error) {
	if len(stale) == 0 {
		return nil, errors.New("no owner reference to rewrite")
	}
	ops := make([]jsonPatchOp, 0, 3*len(stale))
	for _, i := range stale {
		if i < 0 || i >= len(refs) {
			return nil, fmt.Errorf("owner reference %d out of range", i)
		}
		base := "/metadata/ownerReferences/" + strconv.Itoa(i)
		ops = append(ops,
			jsonPatchOp{Op: "test", Path: base + "/uid", Value: string(refs[i].UID)},
			jsonPatchOp{Op: "test", Path: base + "/apiVersion", Value: refs[i].APIVersion},
			jsonPatchOp{Op: "replace", Path: base + "/apiVersion", Value: Target},
		)
	}
	return json.Marshal(ops)
}

// Dependent is one object with stale owner references.
type Dependent struct {
	Resource  Resource
	Namespace string
	Name      string
	// UID is the object's own UID.
	UID types.UID
	// Refs are the object's owner references as they were read.
	Refs []metav1.OwnerReference
	// Stale are the indexes in Refs to rewrite.
	Stale []int
}

func (d Dependent) String() string {
	var owners []string
	for _, i := range d.Stale {
		r := d.Refs[i]
		owners = append(owners, fmt.Sprintf("%s %s (%s)", r.Kind, r.Name, r.APIVersion))
	}
	return fmt.Sprintf("%s %s/%s, owned by %s", d.Resource.Kind, d.Namespace, d.Name, strings.Join(owners, ", "))
}

// Scan is the result of Find.
type Scan struct {
	// Stale are the objects with stale owner references.
	Stale []Dependent
	// Checked counts the objects read, by kind.
	Checked map[string]int
	// NotServed are the kinds the API server does not serve (the
	// DNSEndpoint CRD of external-dns is optional).
	NotServed []string
	// Unchecked are the kinds that could not be listed, with the reason.
	Unchecked map[string]error
}

// listPageSize bounds each list request.
const listPageSize = 500

// Find lists the metadata of every object of Dependents in namespace (all
// namespaces when it is empty) and returns those with stale owner
// references. A kind that cannot be listed is recorded in Unchecked and the
// others are still read; only a cancelled context ends the scan early. The
// stale references found before a failure are returned in either case: a
// cancelled scan returns them with the context's error, and the kinds it
// did not reach are in none of Checked, NotServed and Unchecked.
func Find(ctx context.Context, mc metadata.Interface, namespace string) (Scan, error) {
	scan := Scan{Checked: map[string]int{}, Unchecked: map[string]error{}}
	for _, r := range Dependents {
		res := mc.Resource(r.GVR())
		var lister metadata.ResourceInterface = res
		if namespace != "" {
			lister = res.Namespace(namespace)
		}
		opts := metav1.ListOptions{Limit: listPageSize}
		var found []Dependent
		n := 0
		var listErr error
		for {
			list, err := lister.List(ctx, opts)
			if err != nil {
				listErr = err
				break
			}
			for i := range list.Items {
				n++
				if d, ok := Collect(r, &list.Items[i], ""); ok {
					found = append(found, d)
				}
			}
			if list.Continue == "" {
				break
			}
			opts.Continue = list.Continue
		}
		// The pages read before a failed one hold stale references too:
		// they are kept, and the kind is still reported as not checked.
		scan.Stale = append(scan.Stale, found...)
		switch {
		case listErr == nil:
			scan.Checked[r.Kind] = n
		case ctx.Err() != nil:
			scan.Unchecked[r.Kind] = ctx.Err()
			sortDependents(scan.Stale)
			return scan, ctx.Err()
		case apierrors.IsNotFound(listErr) && n == 0:
			scan.NotServed = append(scan.NotServed, r.Kind)
		default:
			scan.Unchecked[r.Kind] = listErr
		}
	}
	sortDependents(scan.Stale)
	return scan, nil
}

// Collect returns obj as a Dependent of kind r when it has stale
// references, limited to those to owner when owner is not empty. The
// references are copied, so obj may be an object of an informer cache.
func Collect(r Resource, obj metav1.Object, owner types.UID) (Dependent, bool) {
	refs := obj.GetOwnerReferences()
	stale := Stale(refs, owner)
	if len(stale) == 0 {
		return Dependent{}, false
	}
	return Dependent{Resource: r, Namespace: obj.GetNamespace(), Name: obj.GetName(), UID: obj.GetUID(),
		Refs: append([]metav1.OwnerReference(nil), refs...), Stale: stale}, true
}

func sortDependents(deps []Dependent) {
	sort.SliceStable(deps, func(i, j int) bool {
		a, b := deps[i], deps[j]
		if a.Resource.Kind != b.Resource.Kind {
			return a.Resource.Kind < b.Resource.Kind
		}
		if a.Namespace != b.Namespace {
			return a.Namespace < b.Namespace
		}
		return a.Name < b.Name
	})
}

// ByKind counts dependents by kind, as "Job=2, Secret=1".
func ByKind(deps []Dependent) string {
	counts := map[string]int{}
	for _, d := range deps {
		counts[d.Resource.Kind]++
	}
	kinds := make([]string, 0, len(counts))
	for k := range counts {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	out := make([]string, 0, len(kinds))
	for _, k := range kinds {
		out = append(out, fmt.Sprintf("%s=%d", k, counts[k]))
	}
	return strings.Join(out, ", ")
}

// Retryable reports whether a failed list or patch may succeed when tried
// again without a change to RBAC or admission: a conflict, throttling, a
// timeout or an unavailable API server.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	if apierrors.IsConflict(err) || apierrors.IsTooManyRequests(err) || apierrors.IsServerTimeout(err) ||
		apierrors.IsTimeout(err) || apierrors.IsInternalError(err) || apierrors.IsServiceUnavailable(err) ||
		apierrors.IsUnexpectedServerError(err) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// Rewrite sets the stale references of d to Target with the patch of
// Patch. A dependent deleted since it was read is not an error. A failed
// test operation (the references changed since they were read) is returned
// as an error; reading the object again and retrying settles it.
func Rewrite(ctx context.Context, mc metadata.Interface, d Dependent) error {
	patch, err := Patch(d.Refs, d.Stale)
	if err != nil {
		return err
	}
	_, err = mc.Resource(d.Resource.GVR()).Namespace(d.Namespace).Patch(ctx, d.Name, types.JSONPatchType, patch, metav1.PatchOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
