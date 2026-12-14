package controller

import (
	"context"
	"slices"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// mdbPeerHandler is the peer MysqlDatabase watch: when one CR's claims
// change, it wakes the siblings whose arbitration verdict the change can
// move, and no others.
//
// Arbitration (ownershipConflict, usersClaimConflict and the drop guards)
// reads four facts about a sibling: its database name (DB), its owner Secret
// (OS), the usernames its status records (R) and the usernames its
// spec.grants[] names (G). A sibling's change can therefore only affect a CR
// that shares one of those keys with it, and the handler looks the affected
// CRs up through the same indexes arbitration reads:
//
//   - Create and Delete: DB-hits, OS-hits, peers that record or grant-
//     reference a name in R, peers that record a name in G, the CRs on
//     the group without a recorded owner that this CR outranks (the
//     intentions pass), and every arbitration-blocked CR. Creates from the
//     informer's initial list wake
//     nothing: the primary watch reconciles every CR at startup anyway, and
//     fanning out there was N^2 enqueues and N index reads.
//   - Update: nothing unless the generation or R changed (status churn of
//     phase, message and conditions does not move any verdict). Otherwise
//     only the deltas: for a name entering or leaving R, peers that record
//     or grant-reference it; for a name entering or leaving G, peers that
//     record it (never grants[] -> grants[]: 500 tenants sharing one
//     grants[] principal must not wake each other); for a changed owner
//     Secret, its hits under both names; and every arbitration-blocked CR.
//   - A name entering R that a sibling also records wakes the CR itself
//     too: of a simultaneous first claim, whichever stamps second wakes
//     both, and the pair settles on the older CR.
//   - A CR whose own status turns arbitration-blocked wakes itself once,
//     never deferred: a release that landed before its verdict reached
//     the cache could not select it (it was not in the blocked index yet),
//     and every later release does. Staying blocked wakes nothing.
//
// Deferral guard. A failing tenant flips its write-ahead records on every
// attempt (stamped, then withdrawn when MySQL refuses the account), and
// with two such tenants referencing each other's names (A owns alice and
// grants bob, B owns bob and grants alice) each attempt wakes the other: a
// real delta cycle no narrowing can break, which would bypass the 60 s
// failure backoff. So a peer-originated wake of a CR whose last reconcile
// ended Failed, or Pending for a reason other than arbitration, is deferred
// to that reconcile's own retry time (never dropped: the worst case is the
// backoff it already had). Wakes that may release an arbitration-blocked CR
// and collision self-wakes are never deferred; the CR's own spec, Secret and
// group events do not pass through here at all. A wake that arrives while
// its CR is being reconciled is held and flushed when that reconcile ends,
// deferred to the retry time it set (if any), so peer events landing while a
// tenant is Applying cannot bypass the backoff its failure is about to set.
type mdbPeerHandler struct {
	reader client.Reader
	now    func() time.Time

	mu    sync.Mutex
	queue workqueue.TypedRateLimitingInterface[reconcile.Request]
	// retryAt is the retry time of each CR whose last reconcile ended
	// Failed or Pending for a non-arbitration reason.
	retryAt map[types.NamespacedName]time.Time
	// inFlight is the set of CRs being reconciled; pendingWake holds peer
	// wakes that arrived for them meanwhile.
	inFlight    map[types.NamespacedName]bool
	pendingWake map[types.NamespacedName]bool

	// receipt is called when a CR's status.verifiedEpoch changes, and
	// deleted when a CR is gone: the reconciler's sweep bookkeeping (see
	// SetupWithManager). nil in tests that do not need them.
	receipt func(ctx context.Context, m *v1beta1.MysqlDatabase)
	deleted func(ctx context.Context, m *v1beta1.MysqlDatabase)
}

var _ handler.TypedEventHandler[client.Object, reconcile.Request] = (*mdbPeerHandler)(nil)

func newMdbPeerHandler(reader client.Reader) *mdbPeerHandler {
	return &mdbPeerHandler{
		reader:      reader,
		now:         time.Now,
		retryAt:     map[types.NamespacedName]time.Time{},
		inFlight:    map[types.NamespacedName]bool{},
		pendingWake: map[types.NamespacedName]bool{},
	}
}

// mdbPeerKeys is the arbitration-relevant view of one CR.
type mdbPeerKeys struct {
	obj                              *v1beta1.MysqlDatabase
	ns, name, group, db, ownerSecret string
	recorded, grants                 []string
}

func peerKeysOf(m *v1beta1.MysqlDatabase) mdbPeerKeys {
	return mdbPeerKeys{
		obj: m, ns: m.Namespace, name: m.Name, group: m.Spec.FailoverGroupRef.Name,
		db: m.Spec.DatabaseName, ownerSecret: m.Spec.Owner.SecretName,
		recorded: recordedUsernames(&m.Status), grants: mdbGrantUsernames(m),
	}
}

// symmetricDifference of two sorted, de-duplicated sets.
func symmetricDifference(a, b []string) []string {
	var out []string
	for _, x := range a {
		if !slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	for _, x := range b {
		if !slices.Contains(a, x) {
			out = append(out, x)
		}
	}
	return out
}

// peerWakes collects the CRs one event wakes. exempt marks wakes the
// deferral guard must not defer.
type peerWakes struct {
	ns     string
	self   string
	group  string
	reader client.Reader
	ctx    context.Context
	wake   map[string]bool // name -> exempt
	err    error
}

func (w *peerWakes) add(name string, exempt bool) {
	if prev, ok := w.wake[name]; !ok || (exempt && !prev) {
		w.wake[name] = exempt
	}
}

// lookup wakes every CR other than self whose index entry matches.
func (w *peerWakes) lookup(index, value string, exempt bool) []string {
	return w.lookupWhere(index, value, exempt, nil)
}

// lookupWhere is lookup restricted to the CRs keep accepts.
func (w *peerWakes) lookupWhere(index, value string, exempt bool, keep func(*v1beta1.MysqlDatabase) bool) []string {
	if w.err != nil {
		return nil
	}
	var list v1beta1.MysqlDatabaseList
	if err := w.reader.List(w.ctx, &list, client.InNamespace(w.ns), client.MatchingFields{index: value}); err != nil {
		w.err = err
		return nil
	}
	var names []string
	for i := range list.Items {
		name := list.Items[i].Name
		if name == w.self || (keep != nil && !keep(&list.Items[i])) {
			continue
		}
		names = append(names, name)
		w.add(name, exempt)
	}
	return names
}

func (w *peerWakes) recordersOf(group string, names []string) {
	for _, n := range names {
		w.lookup(mdbGroupRecordedUsernameIndex, mdbIndexKey(group, n), false)
	}
}

func (w *peerWakes) referrersOf(group string, names []string) {
	for _, n := range names {
		w.lookup(mdbGroupRecordedUsernameIndex, mdbIndexKey(group, n), false)
		w.lookup(mdbGroupGrantUsernameIndex, mdbIndexKey(group, n), false)
	}
}

func (w *peerWakes) blocked(group string) {
	w.lookup(mdbGroupArbitrationBlockedIndex, group, true)
}

// presence is the fan-out of a CR appearing or leaving.
func (w *peerWakes) presence(k mdbPeerKeys) {
	w.lookup(mdbGroupDatabaseNameIndex, mdbIndexKey(k.group, k.db), false)
	w.lookup(mdbGroupOwnerSecretIndex, mdbIndexKey(k.group, k.ownerSecret), false)
	w.referrersOf(k.group, k.recorded)
	w.recordersOf(k.group, k.grants)
	// The intentions pass judges an unrecorded CR only against unrecorded
	// siblings that outrank it, so only the CRs this one outranks can see
	// their verdict move. A new CR is the youngest, which makes this empty
	// but for a same-second creation tie: without the rank filter a bulk
	// create of failing (hence unrecorded) tenants woke all of them on
	// every create.
	w.lookupWhere(mdbGroupUnrecordedOwnerIndex, k.group, false, func(p *v1beta1.MysqlDatabase) bool {
		return mdbOutranks(k.obj, p)
	})
	w.blocked(k.group)
}

// change is the fan-out of an update from o to n of the same CR.
func (w *peerWakes) change(o, n mdbPeerKeys) {
	w.referrersOf(o.group, symmetricDifference(o.recorded, n.recorded))
	w.recordersOf(o.group, symmetricDifference(o.grants, n.grants))
	if o.ownerSecret != n.ownerSecret {
		w.lookup(mdbGroupOwnerSecretIndex, mdbIndexKey(o.group, o.ownerSecret), false)
		w.lookup(mdbGroupOwnerSecretIndex, mdbIndexKey(n.group, n.ownerSecret), false)
	}
	if o.db != n.db {
		// Immutable in the API; handled for completeness.
		w.lookup(mdbGroupDatabaseNameIndex, mdbIndexKey(o.group, o.db), false)
		w.lookup(mdbGroupDatabaseNameIndex, mdbIndexKey(n.group, n.db), false)
	}
	w.blocked(n.group)
	// Collision self-wake: a name this CR just recorded that a sibling
	// records too.
	for _, name := range n.recorded {
		if slices.Contains(o.recorded, name) {
			continue
		}
		if len(w.lookup(mdbGroupRecordedUsernameIndex, mdbIndexKey(n.group, name), false)) > 0 {
			w.add(n.name, true)
		}
	}
}

func (h *mdbPeerHandler) newWakes(ctx context.Context, m *v1beta1.MysqlDatabase) *peerWakes {
	return &peerWakes{ctx: ctx, ns: m.Namespace, self: m.Name, group: m.Spec.FailoverGroupRef.Name, reader: h.reader, wake: map[string]bool{}}
}

// Create implements handler.TypedEventHandler.
func (h *mdbPeerHandler) Create(ctx context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	h.capture(q)
	m, ok := e.Object.(*v1beta1.MysqlDatabase)
	if !ok || e.IsInInitialList {
		return
	}
	w := h.newWakes(ctx, m)
	w.presence(peerKeysOf(m))
	h.dispatch(ctx, q, w)
}

// Update implements handler.TypedEventHandler.
func (h *mdbPeerHandler) Update(ctx context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	h.capture(q)
	o, okOld := e.ObjectOld.(*v1beta1.MysqlDatabase)
	n, okNew := e.ObjectNew.(*v1beta1.MysqlDatabase)
	if !okOld || !okNew {
		return
	}
	if h.receipt != nil && n.Status.VerifiedEpoch != "" && n.Status.VerifiedEpoch != o.Status.VerifiedEpoch && !h.reconciling(client.ObjectKeyFromObject(n)) {
		// A receipt that lands while its tenant is being reconciled was
		// written by that reconcile, which resolves the tenant itself with
		// the right outcome (repaired, inconclusive) and announces a
		// repair; resolving it here first would count it as verified and
		// drop the repair's findings.
		h.receipt(ctx, n)
	}
	w := h.newWakes(ctx, n)
	ok, nk := peerKeysOf(o), peerKeysOf(n)
	switch {
	case o.DeletionTimestamp.IsZero() && !n.DeletionTimestamp.IsZero():
		// A terminating CR no longer claims anything in arbitration:
		// it is leaving.
		w.presence(ok)
	case ok.group != nk.group:
		// Immutable in the API; handled for completeness.
		w.presence(ok)
		w.presence(nk)
	case o.Generation != n.Generation || !slices.Equal(ok.recorded, nk.recorded):
		w.change(ok, nk)
	case !mdbArbitrationBlocked(o) && mdbArbitrationBlocked(n):
		// Handled below: the CR's own verdict landed.
	default:
		return
	}
	if !mdbArbitrationBlocked(o) && mdbArbitrationBlocked(n) {
		// The CR's arbitration verdict has just reached the cache. A
		// sibling's release that landed before it did not select this CR
		// (it was not in the blocked index yet), and the verdict may rest
		// on the claims as they stood before that release. Re-check once,
		// now: the cache holds every write ordered before this status, and
		// any later release finds the CR in the blocked index. A blocked CR
		// that stays blocked does not wake itself again.
		w.add(n.Name, true)
	}
	h.dispatch(ctx, q, w)
}

// Delete implements handler.TypedEventHandler.
func (h *mdbPeerHandler) Delete(ctx context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	h.capture(q)
	m, ok := e.Object.(*v1beta1.MysqlDatabase)
	if !ok {
		return
	}
	key := client.ObjectKeyFromObject(m)
	h.mu.Lock()
	if !h.inFlight[key] {
		delete(h.retryAt, key)
		delete(h.pendingWake, key)
	}
	h.mu.Unlock()
	if h.deleted != nil {
		h.deleted(ctx, m)
	}
	w := h.newWakes(ctx, m)
	w.presence(peerKeysOf(m))
	h.dispatch(ctx, q, w)
}

// Generic implements handler.TypedEventHandler; the peer watch has no
// generic events.
func (h *mdbPeerHandler) Generic(context.Context, event.TypedGenericEvent[client.Object], workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

// capture keeps the controller's queue for the end-of-reconcile flush.
func (h *mdbPeerHandler) capture(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	h.mu.Lock()
	if h.queue == nil {
		h.queue = q
	}
	h.mu.Unlock()
}

func (h *mdbPeerHandler) dispatch(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request], w *peerWakes) {
	if w.err != nil {
		// A cache index read failed: fall back to waking the whole group,
		// as the watch did before it was narrowed, rather than lose a
		// release. Every wake here is still subject to the guard. If even
		// the group's List fails, the namespace is the last resort.
		log.FromContext(ctx).Error(w.err, "peer watch index lookup failed; waking the group", "namespace", w.ns)
		var list v1beta1.MysqlDatabaseList
		if err := h.reader.List(ctx, &list, client.InNamespace(w.ns), client.MatchingFields{mdbFailoverGroupRefIndex: w.group}); err != nil {
			log.FromContext(ctx).Error(err, "list mysqldatabases for peer watch fallback", "namespace", w.ns)
			list = v1beta1.MysqlDatabaseList{}
			if err := h.reader.List(ctx, &list, client.InNamespace(w.ns)); err != nil {
				log.FromContext(ctx).Error(err, "list mysqldatabases for peer watch fallback", "namespace", w.ns)
				return
			}
		}
		for i := range list.Items {
			if list.Items[i].Name != w.self {
				w.add(list.Items[i].Name, false)
			}
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.now()
	for name, exempt := range w.wake {
		key := types.NamespacedName{Namespace: w.ns, Name: name}
		req := reconcile.Request{NamespacedName: key}
		if h.inFlight[key] && !exempt {
			h.pendingWake[key] = true
			continue
		}
		if !exempt {
			if at, ok := h.retryAt[key]; ok && at.After(now) {
				log.FromContext(ctx).V(1).Info("deferred peer wake to the tenant's retry time",
					"mysqldatabase", key, "after", at.Sub(now).Round(time.Millisecond))
				metrics.MysqlDatabasePeerWakesDeferredTotal.WithLabelValues(w.ns, w.group).Inc()
				q.AddAfter(req, at.Sub(now))
				continue
			}
		}
		q.Add(req)
	}
}

// reconciling reports whether key is being reconciled now.
func (h *mdbPeerHandler) reconciling(key types.NamespacedName) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.inFlight[key]
}

// begin marks key in flight. The Reconcile wrapper calls it on entry.
func (h *mdbPeerHandler) begin(key types.NamespacedName) {
	h.mu.Lock()
	h.inFlight[key] = true
	h.mu.Unlock()
}

// end records the outcome of key's reconcile and flushes a peer wake that
// arrived meanwhile.
func (h *mdbPeerHandler) end(key types.NamespacedName, o *mdbOutcome, res ctrl.Result, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.inFlight, key)
	now := h.now()
	if err == nil && res.RequeueAfter > 0 && o.deferrable() {
		h.retryAt[key] = now.Add(res.RequeueAfter)
	} else {
		delete(h.retryAt, key)
	}
	if !h.pendingWake[key] {
		return
	}
	delete(h.pendingWake, key)
	if h.queue == nil {
		return
	}
	req := reconcile.Request{NamespacedName: key}
	if at, ok := h.retryAt[key]; ok {
		h.queue.AddAfter(req, at.Sub(now))
		return
	}
	h.queue.Add(req)
}

// mdbOutcome is how a reconcile ended, recorded by pending and fail.
type mdbOutcome struct {
	phase  v1beta1.MysqlDatabasePhase
	reason string
}

// deferrable reports an outcome whose retry time peer wakes must respect:
// Failed or Pending for a reason other than arbitration.
func (o *mdbOutcome) deferrable() bool {
	if o == nil {
		return false
	}
	return (o.phase == v1beta1.MysqlDatabasePhaseFailed || o.phase == v1beta1.MysqlDatabasePhasePending) &&
		!isArbitrationReason(o.reason)
}

type mdbOutcomeKey struct{}

// noteOutcome records the phase and reason a reconcile is ending with, for
// the Reconcile wrapper's deferral guard.
func noteOutcome(ctx context.Context, phase v1beta1.MysqlDatabasePhase, reason string) {
	if o, ok := ctx.Value(mdbOutcomeKey{}).(*mdbOutcome); ok {
		o.phase, o.reason = phase, reason
	}
}

// Reconcile is the controller entry point. It brackets reconcileTenant for
// the peer watch's deferral guard: the CR is in flight while it runs, and
// the outcome sets or clears its tracked retry time.
func (r *MysqlDatabaseReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.peers == nil {
		return r.reconcileTenant(ctx, req)
	}
	o := &mdbOutcome{}
	r.peers.begin(req.NamespacedName)
	res, err := r.reconcileTenant(context.WithValue(ctx, mdbOutcomeKey{}, o), req)
	r.peers.end(req.NamespacedName, o, res, err)
	return res, err
}
