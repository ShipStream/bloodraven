package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// mdbVerifyState is the reconciler's in-memory verification state: the
// group snapshots, this process's first sight of each epoch and the wait
// counters, the unverified sets, and which tenants were already told
// their password cannot be verified on an epoch. It is this process's
// view: a new leader starts empty, which the D3 rules account for.
type mdbVerifyState struct {
	snapshots *tenantSnapshotCache
	clock     *tenantVerifyClock
	books     *tenantBooks

	// stop ends the lifetime of the snapshot reads (shutdown).
	stop context.CancelFunc

	mu           sync.Mutex
	unverifiable map[types.UID]string
}

func (r *MysqlDatabaseReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *MysqlDatabaseReconciler) state() *mdbVerifyState {
	r.verifyOnce.Do(func() {
		snapshots := newTenantSnapshotCache(r.now)
		life, stop := context.WithCancel(context.Background())
		snapshots.life = life
		r.verify = &mdbVerifyState{
			stop:         stop,
			snapshots:    snapshots,
			clock:        newTenantVerifyClock(),
			books:        newTenantBooks(r.now, snapshots.evict),
			unverifiable: make(map[types.UID]string),
		}
	})
	return r.verify
}

// firstPasswordUnverifiable reports whether the tenant has not yet been
// told on this epoch that its password cannot be verified.
func (s *mdbVerifyState) firstPasswordUnverifiable(tenant types.UID, epoch string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unverifiable[tenant] == epoch {
		return false
	}
	s.unverifiable[tenant] = epoch
	return true
}

// shutdown cancels the snapshot reads in flight and zeroes every snapshot:
// the manager is stopping.
func (s *mdbVerifyState) shutdown() {
	s.stop()
	s.snapshots.evictAll()
}

// forgetTenant drops a deleted tenant from every in-memory map: its sweep
// entry (counted in no column), its password-unverifiable mark, its wait
// counter and its mutation record.
func (s *mdbVerifyState) forgetTenant(log logr.Logger, m *v1beta1.MysqlDatabase) {
	tenant := m.UID
	s.books.gone(log, m.Namespace, m.Spec.FailoverGroupRef.Name, tenant)
	s.clock.clearWait(tenant)
	s.snapshots.forgetTenant(tenant)
	s.mu.Lock()
	delete(s.unverifiable, tenant)
	s.mu.Unlock()
}

// forgetGroup drops a deleted group's sweep, snapshot (zeroed), cached
// failures, epoch records and every tenant-sweep metric series. A zero
// group UID (the group was found missing by name) matches the sweep by
// namespace and name; the snapshot and epoch records are keyed by UID and
// then expire on their own.
func (s *mdbVerifyState) forgetGroup(namespace, name string, group types.UID) {
	s.books.forget(namespace, name, group)
	if group != "" {
		s.snapshots.forgetGroup(group)
	}
	metrics.DeleteMysqlDatabaseGroup(namespace, name)
}

// tenantSkipOutcome is the three-way skip of a reconcile (plan 4.2).
type tenantSkipOutcome int

const (
	// skipApply: today's full path (new tenant, spec, Secret or
	// arbitration change, or a tenant that is not Ready).
	skipApply tenantSkipOutcome = iota
	// skipCurrent: Ready, inputs unchanged, receipt for the current epoch.
	// No SQL and no write.
	skipCurrent
	// skipVerify: inputs unchanged (or a legacy v5 hash), receipt stale:
	// verify against the group snapshot.
	skipVerify
)

// tenantSkip decides the outcome. A tenant parked Pending by the
// verification bound stays verify-eligible, so it recovers through the
// cheap path when the primary answers again.
func tenantSkip(st *v1beta1.MysqlDatabaseStatus, generation int64, contested bool, hash string, legacy bool, a tenantAuthority) tenantSkipOutcome {
	if st.ObservedGeneration != generation || contested || !tenantAwaitsVerification(st) {
		return skipApply
	}
	if st.Phase == v1beta1.MysqlDatabasePhaseReady && st.LastAppliedHash == hash && a.epoch != "" && st.VerifiedEpoch == a.epoch {
		return skipCurrent
	}
	if st.LastAppliedHash == hash || legacy {
		return skipVerify
	}
	return skipApply
}

// fullPathMode is how the full path was entered.
type fullPathMode int

const (
	// fullPathApply: the apply outcome of the skip (today's lifecycle).
	fullPathApply fullPathMode = iota
	// fullPathDrift: verification proved drift; the repair is honest
	// (Ready goes to Applying).
	fullPathDrift
	// fullPathInconclusive: verification could not judge; the re-apply
	// keeps Ready (write-ahead skipped when it is presentation only, and
	// transient failures are waits).
	fullPathInconclusive
)

func (m fullPathMode) fromVerify() bool { return m != fullPathApply }

// verifyInputs are what the verify path needs from the reconcile.
type verifyInputs struct {
	hash       string
	legacy     bool
	legacySite string
	desired    tenantDesired
}

// verifyStep is the verify path's result: done with res/err, or the full
// path in mode with the findings that sent it there.
type verifyStep struct {
	done     bool
	res      ctrl.Result
	err      error
	mode     fullPathMode
	findings []string
	// enabler: this caller's read found partial_revokes OFF and its full
	// path enables it; the reconcile ends the cache's hold (enablerKey,
	// enablerAttempt) when it ends.
	enabler        bool
	enablerKey     tenantSnapshotKey
	enablerAttempt uint64
}

func verifyDone(res ctrl.Result, err error) verifyStep {
	return verifyStep{done: true, res: res, err: err}
}

// verifyPath is outcome 2 of the skip: check the tenant against the group
// snapshot and stamp the receipt with no SQL, or send it to the full path.
// pause is the message of a planned write pause (groupPlannedWritePause), empty
// without one: the tenant then waits, Ready kept, whatever the authority.
func (r *MysqlDatabaseReconciler) verifyPath(ctx context.Context, mdb *v1beta1.MysqlDatabase, fg *v1beta1.MysqlFailoverGroup, a tenantAuthority, pause string, in verifyInputs) verifyStep {
	logger := log.FromContext(ctx)
	st := r.state()
	count := func(result string) {
		metrics.MysqlDatabaseVerificationsTotal.WithLabelValues(fg.Namespace, fg.Name, result).Inc()
	}
	if a.epoch != "" {
		// Every tenant that needs verification on the epoch is unverified
		// until it is resolved, whether or not a snapshot gets read: one
		// waiting on an unsettled authority is counted too.
		st.books.seed(logger, fg.Namespace, fg.Name, fg.UID, newAuthorityToken(fg, a.epoch), mdb.UID)
	}
	if !a.settled || pause != "" {
		cause := a.why
		if pause != "" {
			cause = pause
		}
		count("wait")
		return r.verifyWait(ctx, mdb, fg, a, in, cause)
	}
	if !st.snapshots.noteAuthority(fg.UID, newAuthorityToken(fg, a.epoch)) {
		count("wait")
		return r.verifyWait(ctx, mdb, fg, a, in, "the group's authority moved since this reconcile read it")
	}

	key := tenantSnapshotKey{group: fg.UID, epoch: a.epoch, serverUUID: a.serverUUID}
	// A tenant whose own full path wrote recently (a repair whose receipt
	// did not advance, retried seconds later) needs a read that started
	// after that write: a cached older one cannot certify it, and
	// re-applying on its strength would repeat statements a password-reuse
	// policy can refuse.
	snap, ran, err := st.snapshots.getAfter(ctx, key, st.snapshots.mutatedAt(mdb.UID), func(fctx context.Context) (*tenantSnapshot, error) {
		return r.readGroupSnapshot(fctx, fg, a, r.now, func(c *tenantSnapshotCohort) {
			st.books.seed(logger, fg.Namespace, fg.Name, fg.UID, newAuthorityToken(fg, a.epoch), c.stale...)
		})
	})
	switch {
	case errors.Is(err, errSnapshotTooLarge):
		count("inconclusive")
		return verifyStep{mode: fullPathInconclusive, findings: []string{"cohort (inconclusive): the group snapshot exceeds its size limits"}}
	case errors.Is(err, errSnapshotPartialRevokesOff) && ran:
		// This caller read it: its full path's requirePartialRevokes
		// enables the setting, and the next snapshot sees ON.
		count("inconclusive")
		step := verifyStep{mode: fullPathInconclusive, findings: []string{"partialRevokes (inconclusive): partial_revokes is OFF on the primary"}}
		step.enablerAttempt, step.enabler = st.snapshots.partialRevokesHold(key)
		step.enablerKey = key
		return step
	case err != nil:
		count("wait")
		return r.verifyWait(ctx, mdb, fg, a, in, err.Error())
	}
	if !st.snapshots.usableFor(snap, mdb.UID) {
		// The read was already in flight when this tenant's last full path
		// wrote (getAfter joined it). Wait for a newer one rather than
		// re-apply on evidence that predates the tenant's own write.
		count("wait")
		return r.verifyWait(ctx, mdb, fg, a, in, "the group snapshot started before this tenant's last apply")
	}
	if !snap.acquire() {
		count("wait")
		return r.verifyWait(ctx, mdb, fg, a, in, "the group snapshot was evicted")
	}
	res, verr := verifyTenant(ctx, snap, in.desired)
	snap.release()
	if verr != nil {
		count("wait")
		return r.verifyWait(ctx, mdb, fg, a, in, verr.Error())
	}
	if res.verdict != verdictVerified {
		count(res.verdict.String())
	}
	if len(res.passwordUnverifiable) > 0 && st.firstPasswordUnverifiable(mdb.UID, a.epoch) {
		r.eventTenantPasswordUnverifiable(mdb, res.passwordUnverifiable)
	}
	switch res.verdict {
	case verdictDrift:
		logger.Info("tenant drifted from its declared state on the new primary; re-applying",
			"database", mdb.Spec.DatabaseName, "group", fg.Name, "site", a.site, "findings", res.findings)
		// Remembered until the repair succeeds, so a repair that hits
		// weather first is still announced (and counted) when it lands.
		st.books.markDrift(logger, fg.Namespace, fg.Name, fg.UID, newAuthorityToken(fg, a.epoch), mdb.UID, res.findings)
		return verifyStep{mode: fullPathDrift, findings: res.findings}
	case verdictInconclusive:
		logger.V(1).Info("tenant verification inconclusive; re-applying",
			"database", mdb.Spec.DatabaseName, "group", fg.Name, "site", a.site, "findings", res.findings)
		return verifyStep{mode: fullPathInconclusive, findings: res.findings}
	}

	// Verified. Bind the receipt to the authority as the cache sees the
	// group now: a promotion that landed during the verification makes
	// this a no-op and the next reconcile verifies against it.
	// The verified result is counted once the receipt is stamped: a
	// moved authority or a write conflict re-evaluates (wait), an API
	// error is an error.
	var fresh v1beta1.MysqlFailoverGroup
	if err := r.Get(ctx, client.ObjectKeyFromObject(fg), &fresh); err != nil {
		count("error")
		return verifyDone(ctrl.Result{}, fmt.Errorf("re-read failover group: %w", err))
	}
	if fa := computeTenantAuthority(&fresh, r.now()); !fa.settled || fa.epoch != a.epoch {
		count("wait")
		return verifyDone(ctrl.Result{RequeueAfter: tenantVerifyWaitMin}, nil)
	}
	if err := r.stampVerified(ctx, mdb, a, in.hash); err != nil {
		if apierrors.IsConflict(err) {
			// Someone wrote the CR since it was read: re-evaluate from
			// scratch rather than stamp over it.
			count("wait")
			return verifyDone(ctrl.Result{Requeue: true}, nil)
		}
		count("error")
		return verifyDone(ctrl.Result{}, err)
	}
	count("verified")
	st.clock.clearWait(mdb.UID)
	st.books.resolve(logger, fg.UID, a.epoch, mdb.UID, sweepVerified)
	logger.V(1).Info("tenant verified", "database", mdb.Spec.DatabaseName, "group", fg.Name, "site", a.site, "epoch", a.epoch)
	return verifyDone(ctrl.Result{}, nil)
}

// recheckAfterVerification re-reads the group and the tenant after a
// verdict that sends the tenant to the full path (drift or inconclusive).
// The full path may run only when the group's authority is still the
// settled one the verdict was reached under (no planned write pause or
// restore fence entered, no promotion published meanwhile) and the
// tenant's generation and applied hash did not move: the snapshot can take
// tenantSnapshotDeadline, and the full path's own server_uuid check does
// not see a fence on the same server. A moved authority is a verification
// wait under the fresh authority (no write, no SQL). A group that started
// terminating, a moved tenant, or moved inputs (inputsMoved: the group's
// reserved usernames or the tenant's Secrets, which every gate before the
// skip resolved from the reads before the snapshot) is a plain requeue:
// the next reconcile re-runs those gates. It returns the fresh group for
// the rest of the reconcile.
func (r *MysqlDatabaseReconciler) recheckAfterVerification(ctx context.Context, mdb *v1beta1.MysqlDatabase, fg *v1beta1.MysqlFailoverGroup, a tenantAuthority, in verifyInputs,
	inputsMoved func(fresh *v1beta1.MysqlFailoverGroup) (bool, error)) (*v1beta1.MysqlFailoverGroup, ctrl.Result, bool, error) {
	var fresh v1beta1.MysqlFailoverGroup
	if err := r.Get(ctx, client.ObjectKeyFromObject(fg), &fresh); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, ctrl.Result{Requeue: true}, true, nil
		}
		return nil, ctrl.Result{}, true, fmt.Errorf("re-read failover group: %w", err)
	}
	if !fresh.DeletionTimestamp.IsZero() {
		return nil, ctrl.Result{Requeue: true}, true, nil
	}
	if fa := computeTenantAuthority(&fresh, r.now()); !fa.settled || fa.epoch != a.epoch {
		cause := "the group changed during verification"
		if fa.why != "" {
			cause += ": " + fa.why
		}
		// Wait under the authority as it is now: the bound, the sweep and
		// the message belong to the current epoch, not the one the
		// snapshot was read for.
		step := r.verifyWait(ctx, mdb, &fresh, fa, in, cause)
		return nil, step.res, true, step.err
	}
	var current v1beta1.MysqlDatabase
	if err := r.Get(ctx, client.ObjectKeyFromObject(mdb), &current); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, ctrl.Result{}, true, nil
		}
		return nil, ctrl.Result{}, true, fmt.Errorf("re-read mysqldatabase: %w", err)
	}
	if current.Generation != mdb.Generation || current.Status.LastAppliedHash != mdb.Status.LastAppliedHash ||
		!current.DeletionTimestamp.IsZero() {
		return nil, ctrl.Result{Requeue: true}, true, nil
	}
	if moved, err := inputsMoved(&fresh); err != nil {
		return nil, ctrl.Result{}, true, err
	} else if moved {
		return nil, ctrl.Result{Requeue: true}, true, nil
	}
	return &fresh, ctrl.Result{}, false, nil
}

// stampVerified writes the receipt of a verified tenant in one
// optimistic-lock patch: Ready, the site, the epoch, the time, the
// new-format inputs hash (which is also the legacy migration).
func (r *MysqlDatabaseReconciler) stampVerified(ctx context.Context, mdb *v1beta1.MysqlDatabase, a tenantAuthority, hash string) error {
	patch := client.MergeFromWithOptions(mdb.DeepCopy(), client.MergeFromWithOptimisticLock{})
	now := metav1.NewTime(r.now())
	message := fmt.Sprintf("database %s verified on site %s", mdb.Spec.DatabaseName, a.site)
	st := &mdb.Status
	st.Phase = v1beta1.MysqlDatabasePhaseReady
	st.ObservedGeneration = mdb.Generation
	st.ActiveSite = a.site
	st.VerifiedEpoch = a.epoch
	st.VerifiedTime = &now
	st.LastAppliedHash = hash
	st.Message = message
	setCondition(&st.Conditions, metav1.Condition{
		Type:               v1beta1.ConditionReady,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: mdb.Generation,
		LastTransitionTime: now,
		Reason:             v1beta1.ReasonDatabaseReconciled,
		Message:            message,
	})
	if err := r.Status().Patch(ctx, mdb, patch); err != nil {
		return fmt.Errorf("stamp verified receipt: %w", err)
	}
	return nil
}

// verifyWait handles a wait-class condition of a verify-outcome tenant: no
// write, a jittered requeue that backs off, until the D3 bound or ceiling
// says the tenant must report Pending/PrimaryNotVerified.
func (r *MysqlDatabaseReconciler) verifyWait(ctx context.Context, mdb *v1beta1.MysqlDatabase, fg *v1beta1.MysqlFailoverGroup, a tenantAuthority, in verifyInputs, cause string) verifyStep {
	st := r.state()
	now := r.now()
	tok := newAuthorityToken(fg, a.epoch)
	var firstSeen time.Time
	if a.epoch == "" {
		// A planned write pause (the only wait without an epoch).
		firstSeen = st.books.pauseFirstSeen(fg.Namespace, fg.Name, fg.UID, pauseKey(fg), tok)
	} else {
		firstSeen = st.books.firstSeen(log.FromContext(ctx), fg.Namespace, fg.Name, fg.UID, tok)
	}
	anchor := tenantVerificationAnchor(&mdb.Status, a, in.legacy, in.legacySite, firstSeen)
	overdue, byCeiling := tenantVerificationOverdue(now, anchor, firstSeen, st.snapshots.snapshotAttempted(fg.UID, a.epoch))
	wait := st.clock.nextWait(mdb.UID)
	c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady)
	parked := mdb.Status.Phase == v1beta1.MysqlDatabasePhasePending && c != nil && c.Reason == v1beta1.ReasonPrimaryNotVerified
	if parked {
		// The tenant ends this reconcile Pending/PrimaryNotVerified as it
		// began it, retrying at wait: the peer watch's deferral guard must
		// see that retry time, as it does when pending() first parks it.
		noteOutcome(ctx, v1beta1.MysqlDatabasePhasePending, v1beta1.ReasonPrimaryNotVerified)
	}
	if !overdue {
		log.FromContext(ctx).V(1).Info("tenant verification waiting", "database", mdb.Spec.DatabaseName,
			"group", fg.Name, "after", wait, "cause", cause)
		return verifyDone(ctrl.Result{RequeueAfter: wait}, nil)
	}
	st.books.resolve(log.FromContext(ctx), fg.UID, a.epoch, mdb.UID, sweepNotVerified)
	if parked {
		// Already reported: keep the message (and the status) as it is
		// rather than rewrite it for every new cause.
		return verifyDone(ctrl.Result{RequeueAfter: wait}, nil)
	}
	limit := "bound"
	if byCeiling {
		limit = "ceiling"
	}
	log.FromContext(ctx).Info("tenant not verified within the verification "+limit, "database", mdb.Spec.DatabaseName,
		"group", fg.Name, "site", a.site, "cause", cause)
	res, err := r.pending(ctx, mdb, v1beta1.ReasonPrimaryNotVerified,
		primaryNotVerifiedMessage(mdb.Spec.DatabaseName, fg.Name, a.site, anchor.at, cause))
	if err == nil {
		res = ctrl.Result{RequeueAfter: wait}
	}
	return verifyDone(res, err)
}

// readTenantServerUUID reads @@server_uuid on the pinned session of the full path.
func readTenantServerUUID(ctx context.Context, q sqlQuerier) (string, error) {
	var uuid string
	if err := q.QueryRowContext(ctx, tenantServerIdentityQuery).Scan(&uuid); err != nil {
		return "", fmt.Errorf("read server_uuid: %w", err)
	}
	return uuid, nil
}
