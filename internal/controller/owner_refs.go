package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/shipstream/bloodraven/internal/ownerrefs"
)

// Owner references to shipstream.io/v1alpha1 (issue #300). An object the
// operator created before v1.8.0 names its owner through v1alpha1, and the
// garbage collector cannot resolve such an owner once a release stops
// serving that version. CreateOrUpdate and SetControllerReference rewrite
// the reference of an object the operator updates, but not of one it only
// creates (a PVC, a finished Job, a Secret) or no longer touches. Each
// reconciler therefore rewrites the references to the owner it reconciles,
// matched by the owner's UID, changing only their apiVersion.
//
// The kinds listed from the manager's cache are the ones the reconcilers
// already watch, so the list costs no API request. The others are read
// through the API server, which lists them in the owner's namespace only:
// the operator does not watch them cluster-wide for a handful of objects
// per group.

// ownerRefSweepInterval is how often the references to one owner are
// checked again after a check that left none stale. Nothing the operator
// writes names v1alpha1, so the second check finds something only when
// another writer (a restore of the objects from a backup, an older operator
// that ran in between) put a stale reference back.
const ownerRefSweepInterval = time.Hour

// ownerRefSource is one kind of dependent and where it is listed from.
type ownerRefSource struct {
	resource ownerrefs.Resource
	// cached lists from the manager's cache; otherwise the metadata is
	// listed through the API server.
	cached bool
}

// uncachedOwnerRefKinds are the dependents the manager does not cache.
var uncachedOwnerRefKinds = map[string]bool{
	"ServiceAccount": true,
	"Role":           true,
	"RoleBinding":    true,
	"Lease":          true,
	"DNSEndpoint":    true,
}

func ownerRefSources(kinds ...string) []ownerRefSource {
	var out []ownerRefSource
	for _, r := range ownerrefs.Dependents {
		for _, k := range kinds {
			if r.Kind == k {
				out = append(out, ownerRefSource{resource: r, cached: !uncachedOwnerRefKinds[r.Kind]})
			}
		}
	}
	return out
}

func allOwnerRefSources() []ownerRefSource {
	out := make([]ownerRefSource, 0, len(ownerrefs.Dependents))
	for _, r := range ownerrefs.Dependents {
		out = append(out, ownerRefSource{resource: r, cached: !uncachedOwnerRefKinds[r.Kind]})
	}
	return out
}

var (
	// A group owns every kind of ownerrefs.Dependents.
	groupOwnerRefSources = allOwnerRefSources()
	// A MysqlBackup owns its Jobs (the dump and the artifact cleanup) and
	// their Secrets; a MysqlBackupVerification its Jobs, Secrets and
	// scratch claims.
	backupOwnerRefSources       = ownerRefSources("Job", "Secret", "PersistentVolumeClaim")
	verificationOwnerRefSources = ownerRefSources("Job", "Secret", "PersistentVolumeClaim")
)

// ownerRefRewriter remembers when the references to each owner were last
// found clean. Its zero value is ready to use.
type ownerRefRewriter struct {
	mu   sync.Mutex
	last map[types.UID]time.Time
}

func (w *ownerRefRewriter) due(uid types.UID, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	at, ok := w.last[uid]
	return !ok || now.Sub(at) >= ownerRefSweepInterval
}

func (w *ownerRefRewriter) markClean(uid types.UID, now time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.last == nil {
		w.last = map[types.UID]time.Time{}
	}
	// Entries that are due again would be checked anyway; dropping them
	// keeps owners that were deleted from piling up.
	for k, at := range w.last {
		if now.Sub(at) >= ownerRefSweepInterval {
			delete(w.last, k)
		}
	}
	w.last[uid] = now
}

// run rewrites the stale references to owner among the dependents of
// sources, at most once per ownerRefSweepInterval once none is left. It
// never fails the reconcile: a dependent it could not rewrite is logged and
// tried again on the next reconcile of the owner.
func (w *ownerRefRewriter) run(ctx context.Context, c client.Client, reader client.Reader, owner client.Object, sources []ownerRefSource) {
	now := time.Now()
	if owner.GetUID() == "" || !w.due(owner.GetUID(), now) {
		return
	}
	logger := log.FromContext(ctx)
	rewritten, errs := rewriteOwnerRefs(ctx, c, reader, owner, sources)
	for _, d := range rewritten {
		logger.Info("rewrote an owner reference to the API version the operator uses",
			"dependent", d, "apiVersion", ownerrefs.Target)
	}
	if len(errs) == 0 {
		w.markClean(owner.GetUID(), now)
		return
	}
	if ctx.Err() != nil {
		return
	}
	// A refusal by RBAC or admission does not heal by retrying on every
	// reconcile (RBAC maintained by hand without the list rule, or the
	// OwnerReferencesPermissionEnforcement plugin on a kind the operator
	// may not delete): it is tried again after the interval, and
	// migrate-storage covers it meanwhile.
	retryLater := true
	for _, err := range errs {
		retryLater = retryLater && apierrors.IsForbidden(err)
	}
	if retryLater {
		logger.Info("owner references not rewritten: forbidden; retrying in an hour", "error", errors.Join(errs...).Error())
		w.markClean(owner.GetUID(), now)
		return
	}
	logger.Info("owner references not rewritten; retrying on the next reconcile", "error", errors.Join(errs...).Error())
}

// rewriteOwnerRefs lists the dependents of sources in owner's namespace and
// rewrites every stale reference to owner. It returns the dependents it
// rewrote, as "<Kind> <namespace>/<name>", and the errors of the others.
func rewriteOwnerRefs(ctx context.Context, c client.Client, reader client.Reader, owner client.Object, sources []ownerRefSource) ([]string, []error) {
	if reader == nil {
		reader = c
	}
	var rewritten []string
	var errs []error
	for _, src := range sources {
		stale, err := listStaleDependents(ctx, c, reader, owner, src)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, d := range stale {
			if err := patchOwnerRefs(ctx, c, d); err != nil {
				errs = append(errs, fmt.Errorf("%s %s/%s: %w", d.Resource.Kind, d.Namespace, d.Name, err))
				continue
			}
			rewritten = append(rewritten, fmt.Sprintf("%s %s/%s", d.Resource.Kind, d.Namespace, d.Name))
		}
	}
	return rewritten, errs
}

func listStaleDependents(ctx context.Context, c client.Client, reader client.Reader, owner client.Object, src ownerRefSource) ([]ownerrefs.Dependent, error) {
	gvk := src.resource.GVK()
	listGVK := gvk.GroupVersion().WithKind(gvk.Kind + "List")
	var list client.ObjectList
	opts := []client.ListOption{client.InNamespace(owner.GetNamespace())}
	from := reader
	if src.cached {
		obj, err := c.Scheme().New(listGVK)
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", gvk.Kind, err)
		}
		typed, ok := obj.(client.ObjectList)
		if !ok {
			return nil, fmt.Errorf("list %s: %T is not a list", gvk.Kind, obj)
		}
		list = typed
		from = c
		// Read only: the items are the cache's own objects.
		opts = append(opts, client.UnsafeDisableDeepCopy)
	} else {
		pl := &metav1.PartialObjectMetadataList{}
		pl.SetGroupVersionKind(listGVK)
		list = pl
	}
	if err := from.List(ctx, list, opts...); err != nil {
		if meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err) || apierrors.IsNotFound(err) {
			// The kind is not served: external-dns's DNSEndpoint is
			// optional.
			return nil, nil
		}
		return nil, fmt.Errorf("list %s: %w", gvk.Kind, err)
	}
	var out []ownerrefs.Dependent
	err := meta.EachListItem(list, func(item runtime.Object) error {
		m, err := meta.Accessor(item)
		if err != nil {
			return err
		}
		refs := m.GetOwnerReferences()
		if stale := ownerrefs.Stale(refs, owner.GetUID()); len(stale) > 0 {
			out = append(out, ownerrefs.Dependent{Resource: src.resource, Namespace: m.GetNamespace(), Name: m.GetName(),
				Refs: append([]metav1.OwnerReference(nil), refs...), Stale: stale})
		}
		return nil
	})
	return out, err
}

// patchOwnerRefs applies ownerrefs.Patch to d through the metadata of the
// object, so no typed object is decoded or written.
func patchOwnerRefs(ctx context.Context, c client.Client, d ownerrefs.Dependent) error {
	patch, err := ownerrefs.Patch(d.Refs, d.Stale)
	if err != nil {
		return err
	}
	obj := &metav1.PartialObjectMetadata{}
	obj.SetGroupVersionKind(d.Resource.GVK())
	obj.SetNamespace(d.Namespace)
	obj.SetName(d.Name)
	err = c.Patch(ctx, obj, client.RawPatch(types.JSONPatchType, patch))
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}
