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
	sweeps    *tenantSweepTracker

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
		r.verify = &mdbVerifyState{
			snapshots:    snapshots,
			clock:        newTenantVerifyClock(),
			sweeps:       newTenantSweepTracker(r.now, snapshots.evict),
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
}

func verifyDone(res ctrl.Result, err error) verifyStep {
	return verifyStep{done: true, res: res, err: err}
}

// verifyPath is outcome 2 of the skip: check the tenant against the group
// snapshot and stamp the receipt with no SQL, or send it to the full path.
func (r *MysqlDatabaseReconciler) verifyPath(ctx context.Context, mdb *v1beta1.MysqlDatabase, fg *v1beta1.MysqlFailoverGroup, a tenantAuthority, planned bool, in verifyInputs) verifyStep {
	logger := log.FromContext(ctx)
	st := r.state()
	count := func(result string) {
		metrics.MysqlDatabaseVerificationsTotal.WithLabelValues(fg.Namespace, fg.Name, result).Inc()
	}
	if !a.settled || planned {
		cause := a.why
		if cause == "" {
			cause = "the group is fenced by a planned failover"
		}
		count("wait")
		return r.verifyWait(ctx, mdb, fg, a, in, cause)
	}
	st.snapshots.forgetOtherEpochs(fg.UID, a.epoch)

	key := tenantSnapshotKey{group: fg.UID, epoch: a.epoch, serverUUID: a.serverUUID}
	snap, ran, err := st.snapshots.get(ctx, key, func(fctx context.Context) (*tenantSnapshot, error) {
		return r.readGroupSnapshot(fctx, fg, a, r.now, func(c *tenantSnapshotCohort) {
			st.sweeps.seed(logger, fg.Namespace, fg.Name, fg.UID, a.epoch, c.stale)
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
		return verifyStep{mode: fullPathInconclusive, findings: []string{"partialRevokes (inconclusive): partial_revokes is OFF on the primary"}}
	case err != nil:
		count("wait")
		return r.verifyWait(ctx, mdb, fg, a, in, err.Error())
	}
	if !st.snapshots.usableFor(snap, mdb.UID) {
		count("inconclusive")
		return verifyStep{mode: fullPathInconclusive, findings: []string{"cohort (inconclusive): the tenant was re-applied during the group snapshot"}}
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
	st.sweeps.resolve(logger, fg.UID, a.epoch, mdb.UID, sweepVerified)
	logger.V(1).Info("tenant verified", "database", mdb.Spec.DatabaseName, "group", fg.Name, "site", a.site, "epoch", a.epoch)
	return verifyDone(ctrl.Result{}, nil)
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
	firstSeen := st.clock.epochFirstSeen(fg.UID, a.epoch, now)
	anchor := tenantVerificationAnchor(&mdb.Status, a, in.legacy, in.legacySite, firstSeen)
	overdue, byCeiling := tenantVerificationOverdue(now, anchor, firstSeen, st.snapshots.snapshotAttempted(fg.UID, a.epoch))
	wait := st.clock.nextWait(mdb.UID)
	if !overdue {
		log.FromContext(ctx).V(1).Info("tenant verification waiting", "database", mdb.Spec.DatabaseName,
			"group", fg.Name, "after", wait, "cause", cause)
		return verifyDone(ctrl.Result{RequeueAfter: wait}, nil)
	}
	st.sweeps.resolve(log.FromContext(ctx), fg.UID, a.epoch, mdb.UID, sweepNotVerified)
	if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); mdb.Status.Phase == v1beta1.MysqlDatabasePhasePending &&
		c != nil && c.Reason == v1beta1.ReasonPrimaryNotVerified {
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
