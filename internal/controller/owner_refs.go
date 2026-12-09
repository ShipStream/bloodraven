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
	ctrl "sigs.k8s.io/controller-runtime"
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
// per group. A cached list reads the whole namespace of a kind and keeps
// the owner's references: an owner-UID index would cost memory and work on
// every informer event for the life of the operator, for a check that runs
// once an hour per owner and finds something once.

// ownerRefSweepInterval is how often the references to one owner are
// checked again after a check that left none stale, or that the API server
// refused for good. Nothing the operator writes names v1alpha1, so the
// second check finds something only when another writer (a restore of the
// objects from a backup, an older operator that ran in between) put a stale
// reference back. It is not requeued for: the owner's next reconcile after
// the interval checks again.
const ownerRefSweepInterval = time.Hour

// ownerRefRetryMin is the first wait after a failure that may heal (an
// unavailable API server, a timeout, a conflict); each further failure
// doubles it, up to ownerRefSweepInterval. The owner is requeued for it, so
// a quiet owner (a finished backup) is retried too.
const ownerRefRetryMin = 30 * time.Second

// ownerRefSweepTimeout bounds one sweep. It runs inline in the reconcile,
// so a slow API server or admission webhook must not hold the rest of the
// reconcile; what is left is retried after the backoff.
const ownerRefSweepTimeout = 20 * time.Second

// ownerRefSettleDelay is the requeue after a sweep that patched something.
// The patches moved the dependents' resourceVersion, and the rest of the
// reconcile reads them from the cache: it runs once the cache has the
// patched objects instead of failing their updates with a conflict.
const ownerRefSettleDelay = time.Second

// ownerRefSource is one kind of dependent and where it is listed from.
type ownerRefSource struct {
	resource ownerrefs.Resource
	// cached lists from the manager's cache; otherwise the metadata is
	// listed through the API server.
	cached bool
}

// cachedOwnerRefKinds are the dependents the manager already watches
// (SetupWithManager of the group, backup and verification reconcilers),
// listed from its cache. Any other kind is listed through the API server: a
// list of an unwatched kind from the cache would start a cluster-wide
// informer for it, so a new dependent kind is uncached unless it is added
// here together with its watch.
var cachedOwnerRefKinds = map[string]bool{
	"Deployment":              true,
	"StatefulSet":             true,
	"Service":                 true,
	"ConfigMap":               true,
	"Secret":                  true,
	"PersistentVolumeClaim":   true,
	"PodDisruptionBudget":     true,
	"Job":                     true,
	"CronJob":                 true,
	"MysqlBackup":             true,
	"MysqlBackupVerification": true,
}

func ownerRefSources(kinds ...string) []ownerRefSource {
	var out []ownerRefSource
	for _, r := range ownerrefs.Dependents {
		for _, k := range kinds {
			if r.Kind == k {
				out = append(out, ownerRefSource{resource: r, cached: cachedOwnerRefKinds[r.Kind]})
			}
		}
	}
	return out
}

func allOwnerRefSources() []ownerRefSource {
	out := make([]ownerRefSource, 0, len(ownerrefs.Dependents))
	for _, r := range ownerrefs.Dependents {
		out = append(out, ownerRefSource{resource: r, cached: cachedOwnerRefKinds[r.Kind]})
	}
	return out
}

var (
	// A group owns every kind of ownerrefs.Dependents.
	groupOwnerRefSources = allOwnerRefSources()
	// A MysqlBackup owns its Jobs (the dump and the artifact cleanup) and
	// their Secrets.
	backupOwnerRefSources = ownerRefSources("Job", "Secret")
	// A MysqlBackupVerification owns its Jobs and Secrets, and before
	// v0.5.2 its scratch claims, which a verification kept since then
	// still owns.
	verificationOwnerRefSources = ownerRefSources("Job", "Secret", "PersistentVolumeClaim")
)

// ownerRefState is when the references to one owner are next checked, and
// how many checks in a row failed.
type ownerRefState struct {
	next     time.Time
	failures int
}

// ownerRefRewriter remembers when the references to each owner are next
// checked. Its zero value is ready to use.
type ownerRefRewriter struct {
	mu    sync.Mutex
	state map[types.UID]ownerRefState
}

func (w *ownerRefRewriter) due(uid types.UID, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	st, ok := w.state[uid]
	return !ok || !now.Before(st.next)
}

// record stores the outcome of a check of uid at now: clean (or refused
// for good) waits for ownerRefSweepInterval, a failure that may heal for a
// backoff, which it returns.
func (w *ownerRefRewriter) record(uid types.UID, now time.Time, retryable bool) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state == nil {
		w.state = map[types.UID]ownerRefState{}
	}
	// Entries that are due again would be checked anyway; dropping them
	// keeps owners that were deleted from piling up.
	for k, st := range w.state {
		if !now.Before(st.next) {
			delete(w.state, k)
		}
	}
	if !retryable {
		w.state[uid] = ownerRefState{next: now.Add(ownerRefSweepInterval)}
		return 0
	}
	failures := w.state[uid].failures + 1
	wait := ownerRefRetryMin
	for i := 1; i < failures && wait < ownerRefSweepInterval; i++ {
		wait *= 2
	}
	wait = min(wait, ownerRefSweepInterval)
	w.state[uid] = ownerRefState{next: now.Add(wait), failures: failures}
	return wait
}

// ownerRefSweep is the outcome of run for the reconcile that called it.
type ownerRefSweep struct {
	// patched says that a dependent was rewritten: the reconcile ends and
	// is requeued after ownerRefSettleDelay.
	patched bool
	// retryAfter, when positive, is when the owner must be reconciled
	// again for a failed rewrite to be retried.
	retryAfter time.Duration
}

// result merges the sweep into the reconcile's result: a failure that may
// heal makes sure the owner is reconciled again by then.
func (s ownerRefSweep) result(res ctrl.Result, err error) ctrl.Result {
	if s.retryAfter <= 0 || err != nil {
		return res
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > s.retryAfter {
		res.RequeueAfter = s.retryAfter
	}
	return res
}

// run rewrites the stale references to owner among the dependents of
// sources, unless the owner is not due: it is checked again
// ownerRefSweepInterval after a clean check, and after a check every
// failure of which the API server will repeat (Forbidden by RBAC or
// OwnerReferencesPermissionEnforcement, a denial by admission), which
// migrate-storage covers meanwhile. After any other failure it is retried
// with a backoff that the returned retryAfter asks the reconcile to requeue
// for. It never fails the reconcile, and is bounded by ownerRefSweepTimeout.
func (w *ownerRefRewriter) run(ctx context.Context, c client.Client, reader client.Reader, owner client.Object, sources []ownerRefSource) ownerRefSweep {
	now := time.Now()
	if owner.GetUID() == "" || !w.due(owner.GetUID(), now) {
		return ownerRefSweep{}
	}
	if ctx.Err() != nil {
		return ownerRefSweep{}
	}
	logger := log.FromContext(ctx)
	sweepCtx, cancel := context.WithTimeout(ctx, ownerRefSweepTimeout)
	defer cancel()
	rewritten, errs := rewriteOwnerRefs(sweepCtx, c, reader, owner, sources)
	for _, d := range rewritten {
		logger.Info("rewrote an owner reference to the API version the operator uses",
			"dependent", d, "apiVersion", ownerrefs.Target)
	}
	sweep := ownerRefSweep{patched: len(rewritten) > 0}
	if len(errs) == 0 {
		w.record(owner.GetUID(), now, false)
		return sweep
	}
	if ctx.Err() != nil {
		// The reconcile itself was cancelled: nothing is recorded.
		return sweep
	}
	refused := true
	for _, err := range errs {
		refused = refused && ownerRefRefusal(err)
	}
	if refused {
		w.record(owner.GetUID(), now, false)
		logger.Info("owner references not rewritten: refused; retrying in an hour", "error", errors.Join(errs...).Error())
		return sweep
	}
	sweep.retryAfter = w.record(owner.GetUID(), now, true)
	logger.Info("owner references not rewritten; retrying", "retryAfter", sweep.retryAfter.String(), "error", errors.Join(errs...).Error())
	return sweep
}

// ownerRefRefusal reports whether err is an answer the API server repeats
// until someone changes RBAC or an admission policy.
func ownerRefRefusal(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) || apierrors.IsInvalid(err) ||
		apierrors.IsBadRequest(err) || apierrors.IsMethodNotSupported(err)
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
		if d, ok := ownerrefs.Collect(src.resource, m, owner.GetUID()); ok {
			out = append(out, d)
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
