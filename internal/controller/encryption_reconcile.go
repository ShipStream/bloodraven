package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/metrics/labels"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// encryptionRequeue is how often the reconciler re-checks a site that is
// mid-lifecycle. Sealing waits on a pod roll and on the sidecar's escrow
// push, neither of which produces a watch event on the MysqlFailoverGroup.
const encryptionRequeue = 10 * time.Second

// keyringStatusFetcher reads the live keyring view from a site's
// sidecar. Injected so tests can drive the state machine without a
// cluster.
type keyringStatusFetcher func(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) (*mysql.KeyringStatus, error)

// defaultKeyringStatusFetcher talks to the site's internal Service.
func defaultKeyringStatusFetcher(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) (*mysql.KeyringStatus, error) {
	host := internalSiteServiceHost(fg.Name, site, fg.Namespace)
	c := mysql.NewSidecarClient(fmt.Sprintf("http://%s:%d", host, sidecarPort))
	return c.GetKeyringStatus(ctx)
}

// reconcileEncryptionAtRest drives the per-site keyring lifecycle.
//
// The state machine is deliberately conservative in one direction only:
// it will happily leave a site unsealed forever if it cannot prove the
// keyring is durably escrowed, but it will never seal a site against a
// Secret whose contents it has not read back and matched against the
// live keyring digest the sidecar reports. Sealing a site against the
// wrong keyring would make that site unrecoverable on its next restart.
//
// Returns the requeue interval the caller should honour (0 = no
// encryption work pending).
func (r *MysqlFailoverGroupReconciler) reconcileEncryptionAtRest(
	ctx context.Context, fg *v1beta1.MysqlFailoverGroup,
) (time.Duration, error) {
	logger := log.FromContext(ctx)

	if !fg.Spec.EncryptionEnabled() {
		// Defensive: admission refuses turning encryption off, so a
		// disabled group with status.encryptionAtRest is only an object
		// stored before that rule. Nothing is decrypted, so this is only
		// a status cleanup. The escrow Secrets stay: deleting them would
		// strand any data still encrypted on disk.
		if fg.Status.EncryptionAtRest != nil {
			for i := range fg.Status.EncryptionAtRest.Sites {
				metrics.DeleteKeyringSiteMetrics(fg.Namespace, fg.Name, fg.Status.EncryptionAtRest.Sites[i].Name)
			}
			fg.Status.EncryptionAtRest = nil
			// Unconditional: encryption is off, whatever the lifecycle
			// reached meanwhile.
			if _, err := r.patchEncryptionStatus(ctx, fg, nil, true); err != nil {
				return 0, err
			}
		}
		if r.Runner != nil {
			nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
			r.Runner.PublishKeyringRotationBlocked(nn, fg.UID, nil)
			r.Runner.SetFollowerKeyRequests(nn, fg.UID, nil)
		}
		return 0, nil
	}

	// Adoption guard. Turning encryption on for a group that is already
	// serving means the existing tablespaces stay plaintext: MySQL
	// encrypts what is created after the fact, it does not rewrite what
	// is already on disk. Silently accepting the flag would hand the
	// admin a cluster that reports "encrypted" while most of the data on
	// the PVC is not, so spec.encryptionAtRest.existingData defaults to
	// Refuse and points at the supported procedure.
	if fg.Status.EncryptionAtRest == nil && fg.Status.ActiveSite != "" &&
		fg.Spec.EncryptionAtRest.ExistingData != v1beta1.EncryptionExistingDataLeavePlaintext {
		logger.Info("refusing to enable encryption at rest on a live failover group",
			"activeSite", fg.Status.ActiveSite)
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventEncryptionAdoptionRefused,
			"spec.encryptionAtRest.enabled was turned on for a group that is already serving from site %q. "+
				"Existing tablespaces stay plaintext: MySQL only encrypts data written after the fact. "+
				"spec.encryptionAtRest.enabled cannot be turned back off. Supported path: restore a backup into a new "+
				"encrypted group and move the applications to it, or accept partial coverage with "+
				"spec.encryptionAtRest.existingData: LeavePlaintext.",
			fg.Status.ActiveSite)
		setEncryptionRefusedCondition(fg)
		if _, err := r.patchEncryptionStatus(ctx, fg, nil, false); err != nil {
			if errors.Is(err, errEncryptionStatusMoved) {
				return encryptionMovedRequeue, err
			}
			return 0, err
		}
		return 0, nil
	}

	// baseline is the persisted lifecycle this pass decides from. The
	// status write is conditioned on it: if another write moved it
	// meanwhile, this pass's decisions are stale and are recomputed rather
	// than copied over the newer state (see patchEncryptionStatus).
	baseline := fg.Status.EncryptionAtRest.DeepCopy()

	if fg.Status.EncryptionAtRest == nil {
		fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{}
	}
	st := fg.Status.EncryptionAtRest
	st.ObservedGeneration = fg.Generation

	// Reconcile the site list so a site added to spec.sites gets an
	// entry (and a removed one stops being reported).
	activeSites := make(map[string]struct{}, len(fg.Spec.Sites))
	for _, name := range fg.Spec.SiteNames() {
		activeSites[name] = struct{}{}
	}
	for i := range st.Sites {
		if _, ok := activeSites[st.Sites[i].Name]; !ok {
			metrics.DeleteKeyringSiteMetrics(fg.Namespace, fg.Name, st.Sites[i].Name)
		}
	}
	st.Sites = alignSiteEncryptionStatus(st.Sites, fg.Spec.SiteNames())

	rotateTarget := strings.TrimSpace(fg.Annotations[v1beta1.RotateKeyringAnnotation])
	store := &keyringEscrowStore{client: r.Client, scheme: r.Scheme}
	fetch := r.keyringStatus
	if fetch == nil {
		fetch = defaultKeyringStatusFetcher
	}

	requeue := time.Duration(0)
	// rotation records what this pass did with the rotate-keyring request.
	// The annotation is removed only when the request was consumed: the
	// rotation completed, or it was refused for good. Anything else, a
	// deferral, a site that recovered from Failed without rotating, keeps
	// it for a later pass.
	var rotation rotationRequestOutcome

	// A rotation admitted this pass holds a reservation that blocks its
	// promotion until an authoritative view of the status lacks it. A pass
	// that ends without a successful status write settles every held
	// reservation against an uncached read (settleKeyringRotationReservations).
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	persisted := false
	defer func() {
		if !persisted {
			r.settleKeyringRotationReservations(ctx, nn)
		}
	}()

	// pass collects the follower key requests: followers the seal gate
	// holds for a missing InnoDB master key, and replicas being rotated.
	// The topology manager serves them.
	var pass keyringPass
	// The phase each site had when the pass read it. Transitions are
	// announced (log, Event, gauges) only from what the status write
	// commits: a pass whose write is refused (an admission withdrawn
	// because its request was removed, a status that moved) announces
	// nothing.
	phaseBefore := make(map[string]v1beta1.SiteKeyringPhase, len(st.Sites))
	for i := range st.Sites {
		site := &st.Sites[i]
		phaseBefore[site.Name] = site.Phase

		wantRequeue, err := r.reconcileSiteKeyring(ctx, fg, site, store, fetch, rotateTarget, &rotation, &pass)
		// A rotation consumes its request once it is proven settled, on
		// the move to Escrowed, and on every pass after that until the
		// annotation is gone: the site is not sealed while the request
		// still names it (advanceEscrowedSite), so a request and a Sealed
		// site never stand together after a rotation, and no crash or
		// stale cache can start a second one.
		if site.Name == rotateTarget && site.Phase == v1beta1.KeyringPhaseEscrowed &&
			site.UnsealReason == v1beta1.UnsealReasonRotation {
			rotation.consumed = true
		}
		if err != nil {
			return 0, err
		}
		if wantRequeue {
			requeue = encryptionRequeue
		}
	}
	// The full set, every pass: a site that got its key, whose rotation
	// is settled, that was sealed or left the spec is withdrawn. A pass
	// that returned early above keeps the previous set, which costs at
	// most a no-op check per poll: a creation and a rotation both read the
	// server's evidence first and do nothing when the work is done.
	if r.Runner != nil {
		r.Runner.SetFollowerKeyRequests(nn, fg.UID, pass.followerKeyRequests)
	}

	// The persisted condition, before this pass: the report below is
	// raised when the note first reaches the API server, whoever wrote it.
	noted := encryptionConditionNotesPlainArchive(fg)
	setEncryptionCondition(fg, pitrArchivePlainNote(fg))
	written, err := r.patchEncryptionStatus(ctx, fg, baseline, false)
	if errors.Is(err, errEncryptionStatusMoved) {
		// Not persisted: the deferred settle publishes what is.
		logger.V(1).Info("encryption status changed since this pass read it; recomputing")
		return encryptionMovedRequeue, err
	}
	if err != nil {
		return 0, err
	}
	persisted = true
	fg.Status.EncryptionAtRest = written
	var committed []v1beta1.SiteEncryptionStatus
	if written != nil {
		committed = written.Sites
	}
	for i := range committed {
		site := &committed[i]
		if from, ok := phaseBefore[site.Name]; ok && from != site.Phase {
			logger.Info("keyring phase transition",
				"site", site.Name, "from", from, "to", site.Phase,
				"reason", site.UnsealReason, "version", site.KeyringVersion)
			r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventKeyringPhaseChanged,
				"site %s keyring %s -> %s (%s)", site.Name, from, site.Phase, site.Message)
		}
		publishKeyringMetrics(fg.Namespace, fg.Name, site)
	}
	if note := pitrArchivePlainNote(fg); note != "" && !noted {
		// After the write: a pass that is discarded raises nothing, and
		// the next one still finds the condition without the note.
		logger.Info("PITR archive of an encrypted group has no client-side encryption", "profile", fg.Spec.Backup.PITR.ProfileName)
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventPITRArchiveNotEncrypted,
			"encryption at rest is on%s", note)
	}
	// Push immediately so the topology manager does not wait for the
	// 30s runner sync before refusing (or unblocking) promotion. This is
	// the persisted result, so it is authoritative for what it carries.
	//
	// Releasing a hold it lacks needs more. A write whose response was
	// lost on an earlier pass may still be in flight, and this write does
	// not necessarily invalidate it: an Update that changes nothing
	// succeeds without moving the resourceVersion, so a stale write
	// conditioned on that version can still commit afterwards. Holds are
	// therefore only ever ended by settlement, which fences such writes
	// before it publishes. It costs a read and a metadata write each time
	// a hold ends, once per rotation.
	if r.Runner != nil {
		blocked := rotationBlockedSites(fg)
		held := r.Runner.PendingKeyringRotationReservations(nn)
		if slices.ContainsFunc(held, func(s string) bool { return !slices.Contains(blocked, s) }) {
			// Nothing else may reconcile this group again soon (every
			// site Sealed means no requeue), so a hold settlement could
			// not end is retried here.
			if !r.settleKeyringRotationReservations(ctx, nn) {
				requeue = minPositiveDuration(requeue, encryptionRequeue)
			}
		} else {
			r.Runner.PublishKeyringRotationBlocked(nn, fg.UID, blocked)
		}
	}

	// Clear a consumed rotation request once what consumed it is
	// persisted: a refusal for good leaves the site Sealed, a rotation
	// leaves it Escrowed (it is sealed only once the request is gone). The
	// admin can then trigger the next rotation without removing the
	// annotation by hand. Only a request that still names the site is
	// removed: one changed meanwhile is the admin's next request.
	if rotateTarget != "" && rotation.consumed && !rotation.deferred {
		if s := written.SiteEncryptionStatusByName(rotateTarget); s != nil &&
			((s.Phase == v1beta1.KeyringPhaseSealed && s.UnsealReason == "") ||
				(s.Phase == v1beta1.KeyringPhaseEscrowed && s.UnsealReason == v1beta1.UnsealReasonRotation)) {
			if err := r.clearRotateAnnotation(ctx, fg, rotateTarget); err != nil {
				logger.Error(err, "failed to clear rotate-keyring annotation")
			}
			if s.Phase == v1beta1.KeyringPhaseEscrowed {
				// The seal waits for the clear to be observed.
				requeue = minPositiveDuration(requeue, encryptionRequeue)
			}
		}
	}
	return requeue, nil
}

// settleKeyringRotationReservations resolves the reservations the runner
// holds for the group. It runs when a pass ends without a successful status
// write: nothing written, a rejected write, or one whose outcome is unknown
// (a timeout may have committed). Which of these happened does not matter.
// It also runs after a successful write that would end a hold, since that
// write need not have invalidated an earlier one still in flight. A
// reservation is never dropped on the strength of this pass's own failure,
// because the same site may hold an earlier, possibly persisted stamp; an
// uncached read decides, published as the authoritative view. If that read
// fails, everything stays held (fail closed) and the requeued pass retries.
//
// A read that lacks a stamp only proves the stamp has not landed yet: a
// write that failed in transport may still be in flight and commit later.
// Every encryption status write is conditioned on the resourceVersion it
// read (patchEncryptionStatus), so before any hold ends the object is moved
// past the version just read (fenceEncryptionStatusWrites); from then on no
// such write can commit, and the read is final. If the fence fails, the
// holds stay. It returns false when the read or the fence failed, so the
// caller can make sure a later pass retries.
func (r *MysqlFailoverGroupReconciler) settleKeyringRotationReservations(ctx context.Context, nn types.NamespacedName) bool {
	if r.Runner == nil {
		return true
	}
	held := r.Runner.PendingKeyringRotationReservations(nn)
	if len(held) == 0 {
		return true
	}
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var latest v1beta1.MysqlFailoverGroup
	if err := r.authorityReader().Get(readCtx, nn, &latest); err != nil {
		log.FromContext(ctx).Error(err, "keyring rotation: cannot confirm whether held rotation stamps were persisted; keeping the promotion block",
			"fg", nn, "sites", held)
		return false
	}
	persisted := rotationBlockedSites(&latest)
	ending := slices.DeleteFunc(slices.Clone(held), func(s string) bool { return slices.Contains(persisted, s) })
	if len(ending) > 0 {
		if err := r.fenceEncryptionStatusWrites(readCtx, &latest); err != nil {
			log.FromContext(ctx).Error(err, "keyring rotation: cannot rule out a rotation stamp still in flight; keeping the promotion block",
				"fg", nn, "sites", ending)
			return false
		}
	}
	r.Runner.PublishKeyringRotationBlocked(nn, latest.UID, persisted)
	return true
}

// fenceEncryptionStatusWrites advances read's resourceVersion with a
// conditioned, byte-changing metadata write and verifies that resourceVersion
// moved. Once it succeeds, a status write conditioned on that or any older
// version, such as one whose response was lost, can no longer commit.
func (r *MysqlFailoverGroupReconciler) fenceEncryptionStatusWrites(ctx context.Context, read *v1beta1.MysqlFailoverGroup) error {
	return fenceStatusWrites(ctx, r.Client, read, v1beta1.EncryptionStatusFenceAnnotation, r.encryptionNow().Time, nil)
}

// reconcileSiteKeyring advances one site. Returns true when the site is
// mid-lifecycle and the caller should requeue.
func (r *MysqlFailoverGroupReconciler) reconcileSiteKeyring(
	ctx context.Context,
	fg *v1beta1.MysqlFailoverGroup,
	site *v1beta1.SiteEncryptionStatus,
	store *keyringEscrowStore,
	fetch keyringStatusFetcher,
	rotateTarget string,
	rotation *rotationRequestOutcome,
	pass *keyringPass,
) (bool, error) {
	now := metav1.Now()

	if site.Phase == "" {
		site.Phase = v1beta1.KeyringPhasePending
		site.UnsealReason = v1beta1.UnsealReasonBootstrap
		site.UnsealTime = &now
		site.Message = "awaiting initial keyring creation"
	}

	// A site that is not sealed needs a live escrow token; a sealed one
	// must not have one mounted, but the Secret itself is kept so a
	// later unseal does not have to wait a reconcile for minting.
	if err := r.ensureEscrowToken(ctx, fg, site.Name); err != nil {
		return false, err
	}

	// An admin-requested rotation on a site that is currently sealed is
	// the only transition that moves backwards out of Sealed.
	if site.Phase == v1beta1.KeyringPhaseSealed && rotateTarget == site.Name {
		ok, why, retry := r.rotationAllowed(fg, site.Name)
		// A rotation never starts without its baseline: the InnoDB master
		// keys of the escrow the site is sealed against. A key of the
		// server's own identity outside it is what proves the rotation.
		var baseline *v1beta1.KeyringRotationBaseline
		if ok {
			b, size, readable, err := r.readRotationBaseline(ctx, fg.Namespace, site.KeyringSecret)
			if err != nil {
				return false, err
			}
			switch fits, tooBig := rotationEscrowFits(fg, site.Name, size); {
			case !readable:
				ok, why, retry = false, rotationRefusedEscrowUnreadable, true
			case !fits:
				// For good: the keyring only grows.
				ok, why, retry = false, tooBig, false
			default:
				baseline, ok, why, retry = r.boundRotationBaseline(ctx, fg, site.Name, b, nil, fetch)
			}
		}
		if ok && r.Runner != nil {
			// status.updatePhase reaches the CR only through the topology
			// snapshot, so an update that has just started is invisible
			// above. The reservation is decided live against the update's
			// claim and blocks promotion of the site from here on. Every
			// live refusal clears on its own except one for the primary
			// the manager observes, which is consumed like the status one.
			ok, why = r.Runner.ReserveKeyringRotation(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, fg.UID, site.Name)
			retry = !ok && why != rotationRefusedActivePrimary
		}
		if !ok && !retry {
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringRotationRejected,
				"refusing to rotate keyring on site %s: %s", site.Name, why)
			site.Message = why + missingMasterKeySuffix(site.Message)
			if rotation != nil {
				rotation.consumed = true
			}
			return false, nil
		}
		if !ok {
			// A retryable refusal keeps the request: the annotation stays
			// and the rotation is retried on the encryption requeue, since
			// what clears it (an update, failover or manager restart
			// ending) need not wake the reconciler. The site is still
			// Sealed, so its drift check runs as on any other pass: a
			// deferred rotation must not silence a missing or diverged
			// escrow. One event per reason.
			if rotation != nil {
				rotation.deferred = true
			}
			deferred := rotationDeferredNote + why
			if !strings.Contains(site.Message, deferred) {
				r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringRotationRejected,
					"refusing to rotate keyring on site %s: %s", site.Name, why)
			}
			if _, err := r.verifySealedSite(ctx, fg, site, store, fetch); err != nil {
				return true, err
			}
			if site.Phase == v1beta1.KeyringPhaseSealed {
				site.Message = fmt.Sprintf("sealed against %s; %s", site.KeyringSecret, deferred) + missingMasterKeySuffix(site.Message)
			}
			return true, nil
		}
		site.Phase = v1beta1.KeyringPhaseUnsealed
		site.UnsealReason = v1beta1.UnsealReasonRotation
		site.UnsealTime = &now
		site.RotationBaseline = baseline
		site.Message = "unsealing for admin-triggered master key rotation"
		return true, nil
	}

	switch site.Phase {
	case v1beta1.KeyringPhaseFailed:
		// A site that failed while sealed keeps the sealed rendering
		// (see SiteKeyringSealed), so it cannot make progress down the
		// unsealed path — its Deployment will never roll onto a writable
		// keyring and the site would sit at "waiting for the Deployment to
		// roll" forever. Re-run the sealed drift check instead so the
		// documented recovery (restore the escrow Secret from the live
		// keyring while the pod is still up) actually converges.
		if fg.SiteKeyringSealed(site.Name) {
			return r.verifySealedSite(ctx, fg, site, store, fetch)
		}
		return r.advanceUnsealedSite(ctx, fg, site, store, fetch, pass)

	case v1beta1.KeyringPhasePending, v1beta1.KeyringPhaseUnsealed:
		return r.advanceUnsealedSite(ctx, fg, site, store, fetch, pass)

	case v1beta1.KeyringPhaseEscrowed:
		return r.advanceEscrowedSite(ctx, fg, site, fetch, pass)

	case v1beta1.KeyringPhaseSealed:
		requeue, err := r.verifySealedSite(ctx, fg, site, store, fetch)
		// No rotation is deferred on this pass (the request is gone or was
		// admitted elsewhere), so a deferral note from an earlier pass is
		// stale; clearing it also lets a later refusal for the same reason
		// raise its event again.
		if err == nil && site.Phase == v1beta1.KeyringPhaseSealed && strings.Contains(site.Message, rotationDeferredNote) {
			site.Message = fmt.Sprintf("sealed against %s", site.KeyringSecret) + missingMasterKeySuffix(site.Message)
		}
		return requeue, err
	}
	return false, nil
}

// advanceUnsealedSite waits for the sidecar to escrow the live keyring
// and for the operator to independently confirm the stored bytes.
func (r *MysqlFailoverGroupReconciler) advanceUnsealedSite(
	ctx context.Context,
	fg *v1beta1.MysqlFailoverGroup,
	site *v1beta1.SiteEncryptionStatus,
	store *keyringEscrowStore,
	fetch keyringStatusFetcher,
	pass *keyringPass,
) (bool, error) {
	now := metav1.Now()
	// The message as the last pass left it: escrowDeadline reports a
	// timeout once.
	prior := site.Message
	if site.Phase != v1beta1.KeyringPhaseUnsealed && site.Phase != v1beta1.KeyringPhaseFailed {
		site.Phase = v1beta1.KeyringPhaseUnsealed
		if site.UnsealTime == nil {
			site.UnsealTime = &now
		}
	}
	ready, err := r.deploymentReadyWithUnsealedKeyring(ctx, fg, site.Name)
	if err != nil {
		return false, err
	}
	if !ready {
		site.Message = "waiting for the Deployment to roll onto the writable keyring rendering"
		keepEscrowTimeout(site, prior)
		return true, nil
	}

	live, err := fetch(ctx, fg, site.Name)
	if err != nil {
		site.Message = fmt.Sprintf("waiting for sidecar: %v", err)
		keepEscrowTimeout(site, prior)
		return true, nil
	}
	if !live.Enabled {
		site.Message = "sidecar reports encryption disabled; waiting for the pod to roll onto the encrypted rendering"
		keepEscrowTimeout(site, prior)
		return true, nil
	}
	// An admin rotation of a replica: the operator rotates its InnoDB
	// master key (follower_key_rotation.go), and the request stands until
	// the rotation is proven in the verified escrow and settled on the
	// server (below). Unsealed and Failed alike: a rotation past
	// keyring.escrowTimeout still completes.
	rotating := site.UnsealReason == v1beta1.UnsealReasonRotation
	if rotating {
		if site.RotationBaseline == nil {
			// Admitted by an operator that predates the baseline, or
			// written without it. KeyringSecret is still the escrow the
			// rotation started from: an unsealed rotation never records a
			// new one before it is proven.
			b, _, readable, err := r.readRotationBaseline(ctx, fg.Namespace, site.KeyringSecret)
			if err != nil {
				return false, err
			}
			if !readable {
				site.Message = fmt.Sprintf("keyring rotation: the escrow it started from (%s) cannot be read as a keyring document, so a new master key cannot be proven", site.KeyringSecret)
				return r.escrowDeadline(fg, site, prior), nil
			}
			bounded, ok, why, _ := r.boundRotationBaseline(ctx, fg, site.Name, b, live, fetch)
			if !ok {
				// Admitted already: the site stays promotion-blocked and
				// waits; escrowDeadline reports a wait that does not end.
				site.Message = "keyring rotation: " + why
				return r.escrowDeadline(fg, site, prior), nil
			}
			site.RotationBaseline = bounded
		} else if b := site.RotationBaseline; b.ServerUUID != "" && live.ServerUUID != "" && live.ServerUUID != b.ServerUUID {
			// A baseline that lists only one identity's keys proves nothing
			// about another: keys the new identity already held in the
			// escrow the rotation started from would count as new. It is
			// derived again, for the identity the server has now, from that
			// escrow, before anything is requested or proven.
			full, _, readable, err := r.readRotationBaseline(ctx, fg.Namespace, b.EscrowSecret)
			if err != nil {
				return false, err
			}
			if !readable {
				site.Message = fmt.Sprintf("keyring rotation: the server's identity changed from %s to %s, and the escrow the rotation started from (%s) cannot be read to derive its baseline again",
					b.ServerUUID, live.ServerUUID, b.EscrowSecret)
				return r.escrowDeadline(fg, site, prior), nil
			}
			rebound, ok, why, _ := r.boundRotationBaseline(ctx, fg, site.Name, full, live, fetch)
			if !ok {
				site.Message = "keyring rotation: " + why
				return r.escrowDeadline(fg, site, prior), nil
			}
			site.RotationBaseline = rebound
			// Nothing is proven in the pass that rebinds: the manager has
			// not checked the server against this baseline yet. The pass
			// persists it and publishes its request; a later pass proves
			// against it, with the manager's check of that request.
			pass.requestFollowerRotation(site.Name, site.RotationBaseline)
			site.Message = fmt.Sprintf("keyring rotation: the server's identity changed from %s to %s; its baseline was derived again from %s; %s",
				b.ServerUUID, live.ServerUUID, b.EscrowSecret, FollowerRotationWaitMarker)
			return r.escrowDeadline(fg, site, prior), nil
		}
		pass.requestFollowerRotation(site.Name, site.RotationBaseline)
	}
	if live.Digest == "" {
		site.Message = withSidecarError("waiting for MySQL to create the keyring", live.LastError)
		// An empty keyring is never escrowed, so the seal gate below
		// never sees it. A follower whose coverage writes no key at
		// start (redo, undo, binary log and system tablespace
		// encryption off) stays empty until something stores one: the
		// operator's follower key creation does, or its rotation.
		switch {
		case rotating:
			site.Message += "; " + r.followerRotationRequestState(fg, site.Name, FollowerRotationWaitMarker)
		case knownKeyless(live) && site.Name != fg.Status.ActiveSite:
			pass.requestFollowerKey(site.Name)
			site.Message += "; it has no InnoDB master key (" + r.followerKeyRequestState(fg, site.Name) + ")"
		}
		return r.escrowDeadline(fg, site, prior), nil
	}

	// The operator does not take the sidecar's word for it: re-read the
	// escrow Secret and hash its contents. This is what turns "the
	// sidecar said it pushed" into "the bytes MySQL is using are in a
	// Secret I just read".
	current, ok, err := store.current(ctx, fg, site.Name)
	if err != nil {
		return false, err
	}
	if !ok {
		site.Message = withSidecarError("waiting for the sidecar to escrow the keyring", live.LastError)
		return r.escrowDeadline(fg, site, prior), nil
	}
	if current.Digest != live.Digest {
		site.Message = withSidecarError(fmt.Sprintf(
			"escrowed keyring (v%d) does not match the live keyring; waiting for a fresh escrow",
			current.Version), live.LastError)
		return r.escrowDeadline(fg, site, prior), nil
	}

	// A rotation is proven by an InnoDB master key of the server's own
	// identity that the verified escrow holds and its baseline lacks. That
	// key is stored when MySQL starts the rotation, before it re-wraps the
	// tablespace keys, so the site is sealed (its pod rolled) only once
	// the topology manager also reports the rotation settled: its last
	// check of the server found no rotation running and super_read_only
	// ON. Either actor's rotation proves it, the operator's or a sidecar
	// of an older release.
	if rotating {
		proof := rotationProof(current.Bytes, live.ServerUUID, site.RotationBaseline)
		switch {
		case len(proof) == 0:
			site.Message = fmt.Sprintf("keyring escrowed (v%d); %s", current.Version, r.followerRotationRequestState(fg, site.Name, FollowerRotationWaitMarker))
			return r.escrowDeadline(fg, site, prior), nil
		case !r.followerRotationSettled(fg, site.Name, site.RotationBaseline):
			site.Message = fmt.Sprintf("keyring escrowed (v%d); %s", current.Version, r.followerRotationRequestState(fg, site.Name, followerRotationSettledWaitMarker))
			return r.escrowDeadline(fg, site, prior), nil
		}
		// Proven and settled: the manager has nothing left to do here.
		pass.dropFollowerKey(site.Name)
	}

	// Clone is sticky: the recipient must keep a writable keyring until
	// bootstrap finishes (CLONE INSTANCE, the post-clone mysqld restart,
	// and replication setup). Advancing to Escrowed here re-renders the
	// sealed Secret projection and the pod rolls, which is the #144
	// livelock.
	if site.UnsealReason == v1beta1.UnsealReasonClone {
		site.Message = "keyring verified; holding unsealed until clone bootstrap finishes"
		return true, nil
	}

	// A sealed keyring can never gain a key: a site sealed without a
	// usable InnoDB master key fails its first encrypted DDL (issue
	// #175). The site stays on the writable rendering, escrowed, until it
	// has one. CloneAbandoned is exempt: the ordered update reseals it,
	// and the sealed check reports it if it lacks a key. A follower of
	// either kind is still asked for its key.
	if ok, why := innodbMasterKeyGate(live, current.Bytes); !ok {
		if site.Name != fg.Status.ActiveSite {
			pass.requestFollowerKey(site.Name)
		}
		if site.UnsealReason != v1beta1.UnsealReasonCloneAbandoned {
			site.Message = r.masterKeyGateMessage(fg, site.Name, current.Version, why)
			// A sidecar that predates the verdict cannot create the
			// primary's key when its keyring is not empty, and only the
			// operator upgrade's roll brings one that can. Recording the
			// verified escrow lets that roll proceed: the next writable
			// rendering is seeded from it, so the roll guard
			// (keyringRollRefusal) no longer refuses it. The phase stays
			// Unsealed, so nothing renders sealed (checkEscrowDeadline
			// keeps a site with a recorded escrow and no reason out of
			// Failed). A rotation compares against its previous escrow
			// and must keep it.
			if !live.InnoDBMasterKeyReported && site.UnsealReason != v1beta1.UnsealReasonRotation &&
				(site.KeyringSecret != current.Name || site.KeyringDigest != current.Digest) {
				site.KeyringSecret = current.Name
				site.KeyringVersion = current.Version
				site.KeyringDigest = current.Digest
				site.LastEscrowTime = &now
			}
			return r.escrowDeadline(fg, site, prior), nil
		}
	}

	site.Phase = v1beta1.KeyringPhaseEscrowed
	site.KeyringSecret = current.Name
	site.KeyringVersion = current.Version
	site.KeyringDigest = current.Digest
	site.LastEscrowTime = &now
	site.Message = "keyring escrowed and verified; sealing"

	if err := store.prune(ctx, fg, site.Name, current.Name); err != nil {
		// Retention is housekeeping — never let it block sealing.
		log.FromContext(ctx).Error(err, "keyring retention prune failed", "site", site.Name)
	}
	return true, nil
}

// maxSidecarErrorInStatus caps how much of the sidecar's error text is
// copied into status.  Long enough for the actionable part of an x509 or
// dial error, short enough to keep the status field readable.
const maxSidecarErrorInStatus = 200

// withSidecarError appends the sidecar's own last error to a waiting
// message. Escrow HTTP failures contain only the status code: the sidecar
// deliberately strips response bodies before LastError crosses this status
// boundary because an upstream error page may contain sensitive material.
//
// A stalled escrow is otherwise indistinguishable from a slow one: the
// operator polls /keyring/status, which already carries the reason the
// push is failing (escrow listener not enabled, CA that does not trust
// its issuer, unreadable token), but the state machine used to drop it.
// The result was a group sitting at "waiting for the sidecar to escrow
// the keyring" with the actual cause only in sidecar logs.
func withSidecarError(msg, lastError string) string {
	lastError = strings.TrimSpace(lastError)
	if lastError == "" {
		return msg
	}
	if len(lastError) > maxSidecarErrorInStatus {
		lastError = lastError[:maxSidecarErrorInStatus] + "…"
	}
	return msg + "; sidecar reports: " + lastError
}

// advanceEscrowedSite waits for the Deployment to actually be running
// the sealed rendering before declaring the site sealed.
func (r *MysqlFailoverGroupReconciler) advanceEscrowedSite(
	ctx context.Context,
	fg *v1beta1.MysqlFailoverGroup,
	site *v1beta1.SiteEncryptionStatus,
	fetch keyringStatusFetcher,
	pass *keyringPass,
) (bool, error) {
	var deploy appsv1.Deployment
	key := types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, site.Name)}
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}
	if err := reader.Get(ctx, key, &deploy); err != nil {
		if apierrors.IsNotFound(err) {
			// A Deployment created from here on renders the sealed
			// keyring at once, with no pod to probe first: the recorded
			// escrow is judged on its bytes, as for a sidecar that
			// predates the verdict, with the same exemptions as the
			// rewind below.
			if site.UnsealReason != v1beta1.UnsealReasonRotation && site.UnsealReason != v1beta1.UnsealReasonCloneAbandoned {
				escrowed, err := r.escrowedKeyringBytes(ctx, fg.Namespace, site.KeyringSecret)
				if err != nil {
					return false, err
				}
				if ok, why := innodbMasterKeyGate(&mysql.KeyringStatus{}, escrowed); !ok {
					rewindEscrowedForMasterKey(site, why)
					return true, nil
				}
			}
			site.Message = "waiting for the site Deployment to be created"
			return true, nil
		}
		return false, fmt.Errorf("get deployment for keyring seal %s: %w", site.Name, err)
	}

	if !deploymentRendersSealedKeyring(&deploy) {
		// The seal roll has not happened, so the pod still runs the
		// writable keyring this escrow was taken from. A key MySQL stored
		// since (a restart stores the binary log key of a new server_uuid)
		// is in no escrow, and the escrow handler refuses pushes from an
		// Escrowed site. Sealing against this version would start the
		// sealed pod without that key, and the roll guard
		// (keyringRollRefusal) would rightly hold the roll forever: go
		// back to Unsealed, so the running keyring is escrowed and
		// recorded and the seal roll projects that.
		if deploymentRendersUnsealedKeyring(&deploy) {
			live, err := fetch(ctx, fg, site.Name)
			if err == nil && live.Enabled && live.Digest != "" && live.Digest != site.KeyringDigest {
				now := metav1.Now()
				site.Phase = v1beta1.KeyringPhaseUnsealed
				site.UnsealTime = &now
				site.Message = fmt.Sprintf("the running keyring changed after it was escrowed as %s; waiting for it to be escrowed again", site.KeyringSecret)
				return true, nil
			}
			// A site escrowed before the seal gate existed (an operator
			// upgrade between escrow and seal roll) is held back the same
			// way, by the same gate against the escrow it would be
			// sealed with: sealing it now would strand it without a key.
			// A CloneAbandoned site is resealed by the ordered update
			// whatever it holds; a follower among them is still given
			// its key first when it lacks one (the new key changes the
			// running keyring, which the check above then re-escrows).
			// A rotation is left alone: it reached Escrowed only proven
			// against its baseline (a key of the server's own identity
			// that the escrow it started from lacks) and settled on the
			// server, so its escrow holds a usable key. A rewind above
			// keeps its baseline, so the next pass finds the proof in the
			// new escrow and asks for no second rotation.
			// Without a sidecar to ask (no live pod, a probe that
			// fails), the recorded escrow is judged on its bytes alone,
			// as for a sidecar that predates the verdict: sealing must
			// not wait for a probe to be skipped.
			if site.UnsealReason != v1beta1.UnsealReasonRotation {
				gateLive := live
				if err != nil || !live.Enabled {
					gateLive = &mysql.KeyringStatus{}
				}
				escrowed, err := r.escrowedKeyringBytes(ctx, fg.Namespace, site.KeyringSecret)
				if err != nil {
					return false, err
				}
				if ok, why := innodbMasterKeyGate(gateLive, escrowed); !ok {
					if site.Name != fg.Status.ActiveSite {
						pass.requestFollowerKey(site.Name)
					}
					if site.UnsealReason != v1beta1.UnsealReasonCloneAbandoned {
						rewindEscrowedForMasterKey(site, why)
						return true, nil
					}
				}
			}
		}
		site.Message = "waiting for the Deployment to roll onto the sealed keyring rendering"
		return true, nil
	}
	if deploy.Status.ObservedGeneration < deploy.Generation || deploy.Status.ReadyReplicas < 1 {
		site.Message = "waiting for the sealed pod to become ready"
		return true, nil
	}

	// Final confirmation from MySQL itself: the keyring component must
	// report Read_only, which shows that mysqld loaded the sealed
	// component config (a wrong plugin dir or a stale ConfigMap would
	// not). It is not what keeps the keyring from changing: MySQL stores
	// keys in a writable file whatever that setting says. The Secret
	// projection checked above (deploymentRendersSealedKeyring), mounted
	// read-only, is.
	live, err := fetch(ctx, fg, site.Name)
	if err != nil {
		site.Message = fmt.Sprintf("waiting for sidecar to confirm the seal: %v", err)
		return true, nil
	}
	if live.Component == nil || !live.Component.ReadOnly {
		site.Message = "MySQL does not report a read-only keyring yet"
		return true, nil
	}
	if live.Digest != "" && live.Digest != site.KeyringDigest {
		site.Phase = v1beta1.KeyringPhaseFailed
		site.Message = fmt.Sprintf(
			"sealed pod is running a keyring that does not match escrow %s; refusing to declare it sealed",
			site.KeyringSecret)
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringDigestMismatch,
			"site %s: live keyring digest does not match escrow %s", site.Name, site.KeyringSecret)
		return true, nil
	}

	// A rotation is sealed only once its request is gone: a Sealed site
	// that the rotate-keyring annotation still names would be rotated
	// again. The reconcile pass that consumed the request clears it, and
	// retries the clear on every pass until then.
	if site.UnsealReason == v1beta1.UnsealReasonRotation &&
		strings.TrimSpace(fg.Annotations[v1beta1.RotateKeyringAnnotation]) == site.Name {
		site.Message = fmt.Sprintf("rotation escrowed as %s; waiting for the rotate-keyring request to be cleared before sealing", site.KeyringSecret)
		return true, nil
	}

	site.Phase = v1beta1.KeyringPhaseSealed
	site.UnsealReason = ""
	site.UnsealTime = nil
	site.RotationBaseline = nil
	site.Message = fmt.Sprintf("sealed against %s", site.KeyringSecret)
	applyCoverage(site, live, r.encryptionNow())
	return false, nil
}

// verifySealedSite is the steady-state drift check.
func (r *MysqlFailoverGroupReconciler) verifySealedSite(
	ctx context.Context,
	fg *v1beta1.MysqlFailoverGroup,
	site *v1beta1.SiteEncryptionStatus,
	store *keyringEscrowStore,
	fetch keyringStatusFetcher,
) (bool, error) {
	// The missing-key note outlives every rewrite of the message here
	// (a Failed detour and the recovery back to Sealed), so the
	// KeyringMissingInnoDBMasterKey Event stays one per transition and
	// the gauge keeps reading it; reportSealedMissingMasterKey alone
	// sets and clears it.
	note := missingMasterKeySuffix(site.Message)
	// The escrow Secret is the site's only copy of its keys. If it has
	// gone missing the site is one pod restart away from being
	// unrecoverable, so this is a loud failure rather than a quiet one.
	var sec corev1.Secret
	err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: site.KeyringSecret}, &sec)
	if apierrors.IsNotFound(err) {
		site.Phase = v1beta1.KeyringPhaseFailed
		site.Message = fmt.Sprintf("escrow Secret %s is missing", site.KeyringSecret) + note
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringEscrowMissing,
			"site %s: escrow Secret %s no longer exists; this site cannot restart", site.Name, site.KeyringSecret)
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("get escrow secret %s: %w", site.KeyringSecret, err)
	}
	if got := keyringDigest(sec.Data[v1beta1.KeyringDataFileName]); got != site.KeyringDigest {
		site.Phase = v1beta1.KeyringPhaseFailed
		site.Message = fmt.Sprintf("escrow Secret %s no longer matches the recorded digest", site.KeyringSecret) + note
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringEscrowCorrupt,
			"site %s: escrow Secret %s digest changed", site.Name, site.KeyringSecret)
		return true, nil
	}

	// Sample coverage opportunistically. A sidecar that is briefly
	// unreachable must not knock a healthy site out of Sealed.
	//
	// confirmed records that MySQL itself vouched for the escrow this
	// reconcile: the component is read-only AND the keyring it has open
	// hashes to the version the operator recorded. Only that combination
	// is strong enough to bring a Failed site back to Sealed.
	confirmed := false
	var observed *mysql.KeyringStatus
	if live, err := fetch(ctx, fg, site.Name); err == nil && live.Enabled {
		observed = live
		applyCoverage(site, live, r.encryptionNow())
		if live.Component != nil && !live.Component.ReadOnly {
			site.Phase = v1beta1.KeyringPhaseFailed
			site.Message = "MySQL reports a writable keyring on a site the operator considers sealed" + note
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringNotReadOnly,
				"site %s: keyring component is writable but the site is marked sealed", site.Name)
			return true, nil
		}
		// A sealed pod running a keyring that is not the escrowed one is
		// the stale-projection failure: the Deployment was rolled back
		// onto a superseded version, or status advanced without the pod
		// following. Tablespaces rewrapped under the newer master key
		// will not decrypt, so this has to be loud rather than silently
		// tolerated by the steady-state check.
		if live.Digest != "" && live.Digest != site.KeyringDigest {
			site.Phase = v1beta1.KeyringPhaseFailed
			site.Message = fmt.Sprintf(
				"the running keyring does not match escrow %s; the pod may be projecting a superseded version",
				site.KeyringSecret) + note
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringDigestMismatch,
				"site %s: live keyring digest does not match escrow %s", site.Name, site.KeyringSecret)
			return true, nil
		}
		confirmed = live.Component != nil && live.Component.ReadOnly &&
			live.Digest != "" && live.Digest == site.KeyringDigest
	}

	// Recovery from Failed. Reaching here means the escrow Secret exists
	// again and still hashes to the recorded digest; requiring MySQL to
	// confirm the same bytes as well is what keeps "restore the Secret"
	// from silently re-blessing a site whose keys have since diverged.
	if site.Phase == v1beta1.KeyringPhaseFailed {
		if !confirmed {
			site.Message = fmt.Sprintf(
				"escrow %s is present again; waiting for MySQL to confirm it is running that keyring",
				site.KeyringSecret) + note
			return true, nil
		}
		site.Phase = v1beta1.KeyringPhaseSealed
		site.UnsealReason = ""
		site.UnsealTime = nil
		site.RotationBaseline = nil
		site.Message = fmt.Sprintf("sealed against %s", site.KeyringSecret) + note
		r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventKeyringRecovered,
			"site %s recovered to Sealed against escrow %s", site.Name, site.KeyringSecret)
	}

	r.reportSealedMissingMasterKey(fg, site, sec.Data[v1beta1.KeyringDataFileName], observed)

	// Housekeeping only — safe to ignore failures.
	_ = store.prune(ctx, fg, site.Name, site.KeyringSecret)
	return false, nil
}

// rewindEscrowedForMasterKey sends an Escrowed site whose recorded escrow
// fails the seal gate (innodbMasterKeyGate, why) back to Unsealed, so it
// keeps the writable rendering until it has a usable InnoDB master key.
func rewindEscrowedForMasterKey(site *v1beta1.SiteEncryptionStatus, why string) {
	now := metav1.Now()
	site.Phase = v1beta1.KeyringPhaseUnsealed
	site.UnsealTime = &now
	site.Message = fmt.Sprintf("escrowed as %s, but %s; %s", site.KeyringSecret, why, masterKeyGateMarker)
}

// escrowedKeyringBytes reads the keyring document escrow Secret name
// holds, uncached. A missing Secret is nil bytes, which the seal gate
// refuses as unreadable.
func (r *MysqlFailoverGroupReconciler) escrowedKeyringBytes(ctx context.Context, namespace, name string) ([]byte, error) {
	if name == "" {
		return nil, nil
	}
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}
	var sec corev1.Secret
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &sec); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get escrow secret %s: %w", name, err)
	}
	return sec.Data[v1beta1.KeyringDataFileName], nil
}

// escrowTimedOutPrefix starts the message of a site past
// keyring.escrowTimeout (checkEscrowDeadline).
const escrowTimedOutPrefix = "keyring not escrowed within "

// keepEscrowTimeout keeps the timeout marker on a site the deadline kept
// Unsealed (checkEscrowDeadline) through a waiting message that does not
// check the deadline (a Deployment rolling, a sidecar briefly
// unreachable): escrowDeadline dedupes its Warning on that marker, so
// losing it for one pass would raise the same timeout again.
func keepEscrowTimeout(site *v1beta1.SiteEncryptionStatus, prior string) {
	marker := escrowTimeoutMarker(prior)
	if site.Phase == v1beta1.KeyringPhaseFailed || marker == "" || strings.HasPrefix(site.Message, escrowTimedOutPrefix) {
		return
	}
	site.Message = marker + site.Message
}

// escrowTimeoutMarker returns the timeout marker msg starts with,
// verbatim ("keyring not escrowed within <timeout>: "), or "".
func escrowTimeoutMarker(msg string) string {
	if !strings.HasPrefix(msg, escrowTimedOutPrefix) {
		return ""
	}
	i := strings.Index(msg[len(escrowTimedOutPrefix):], ": ")
	if i < 0 {
		return ""
	}
	return msg[:len(escrowTimedOutPrefix)+i+2]
}

// escrowDeadline applies checkEscrowDeadline and records the Warning
// KeyringEscrowTimedOut once per timeout: when it flips the site to
// Failed (the KeyringPhaseChanged Event that follows is Normal), or, for a
// site it keeps Unsealed, when the timeout first reaches its message.
// prior is the site's message before this pass rewrote it.
func (r *MysqlFailoverGroupReconciler) escrowDeadline(fg *v1beta1.MysqlFailoverGroup, site *v1beta1.SiteEncryptionStatus, prior string) bool {
	// An unseal attempt the deadline already kept Unsealed stays timed out
	// for as long as the attempt lasts (until the site leaves Unsealed or
	// a rewind starts a new one), with the marker it timed out with: a
	// keyring.escrowTimeout changed since is not evaluated again, so the
	// attempt neither loses the marker nor raises the Warning twice.
	if site.Phase != v1beta1.KeyringPhaseFailed {
		if marker := escrowTimeoutMarker(prior); marker != "" {
			if !strings.HasPrefix(site.Message, escrowTimedOutPrefix) {
				site.Message = marker + site.Message
			}
			return true
		}
	}
	was := site.Phase
	requeue := checkEscrowDeadline(fg, site)
	failed := was != v1beta1.KeyringPhaseFailed && site.Phase == v1beta1.KeyringPhaseFailed
	timedOutUnsealed := site.Phase != v1beta1.KeyringPhaseFailed &&
		strings.HasPrefix(site.Message, escrowTimedOutPrefix) && !strings.HasPrefix(prior, escrowTimedOutPrefix)
	if failed || timedOutUnsealed {
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringEscrowTimedOut,
			"site %s: %s", site.Name, site.Message)
	}
	return requeue
}

// checkEscrowDeadline reports a stuck site once keyring.escrowTimeout has
// elapsed: its message says so and, normally, it goes Failed.
//
// This is a reporting decision, not a safety one. The site stays
// unsealed either way and the operator keeps retrying — the point is to
// make a site that silently never escrows show up as a loud condition
// and a firing alert instead of sitting in Unsealed forever.
//
// A site that records an escrow and has no unseal reason keeps its
// phase: Failed with a KeyringSecret and no reason renders the sealed
// keyring (SiteKeyringSealed), which would seal it against that recorded
// escrow, possibly without the keys or the InnoDB master key its running
// keyring has. A clone recipient after NotifyCloneComplete is in that
// state (its pre-clone escrow and no reason), and so is a site the seal
// gate holds after an Escrowed rewind. Its message still carries the
// timeout, and escrowDeadline raises the Warning once.
func checkEscrowDeadline(fg *v1beta1.MysqlFailoverGroup, site *v1beta1.SiteEncryptionStatus) bool {
	// A Clone hold is waiting on bootstrap, not escrow. The clone has
	// its own timeout; flipping Failed here would strand the clone.
	if site.UnsealReason == v1beta1.UnsealReasonClone {
		return true
	}
	if site.UnsealTime == nil {
		now := metav1.Now()
		site.UnsealTime = &now
		return true
	}
	if time.Since(site.UnsealTime.Time) > fg.Spec.EscrowTimeout() {
		site.Message = fmt.Sprintf(
			escrowTimedOutPrefix+"%s: %s", fg.Spec.EscrowTimeout(), site.Message)
		if site.KeyringSecret != "" && site.UnsealReason == "" {
			return true
		}
		site.Phase = v1beta1.KeyringPhaseFailed
	}
	return true
}

// rotationAllowed refuses to rotate the active primary's keyring.
//
// Rotation is the one operation that writes a new master key while real
// data already depends on it, so it is the one operation with a window
// where losing the pod before escrow completes would strand data. On a
// replica that window is harmless — the site is re-cloneable from the
// primary. On the primary it is not. The supported procedure is to
// rotate the replicas, run a planned failover, then rotate the ex-primary.
//
// retry marks a refusal that clears on its own (an update or failover
// ending, the topology settling): the request is kept and retried. Only a
// request for the active primary is consumed, because it needs an admin's
// planned failover first.
func (r *MysqlFailoverGroupReconciler) rotationAllowed(fg *v1beta1.MysqlFailoverGroup, site string) (ok bool, why string, retry bool) {
	if fg.Status.ActiveSite == site {
		return false, "site is the active primary; rotate replicas first, then run a planned failover and rotate this site once it is a replica", false
	}
	if fg.Status.ActiveSite == "" {
		return false, "no active primary is known; refusing to rotate while the topology is unsettled", true
	}
	if fg.Status.UpdatePhase != "" {
		return false, "an ordered update is in progress", true
	}
	if plannedFailoverActive(fg) {
		return false, "a planned failover is in progress", true
	}
	return true, "", false
}

// RequestKeyringUnseal marks a site as needing a writable keyring before
// a CLONE INSTANCE can run against it. A clone recipient re-encrypts the
// donor's tablespace keys under its own new master key, which a
// read-only keyring cannot accept — MySQL fails the clone rather than
// silently producing an unreadable data directory.
//
// Returns true when the site is already unsealed for clone and the
// Deployment is running the writable rendering. Callers that get false
// must retry after the pod has rolled. A first stamp of UnsealReason=Clone
// always returns false so the encryption reconciler observes the hold
// before the clone starts.
//
// The group is read uncached, and a true answer is a hold this clone
// acquired (acquireCloneHold): the informer cache can still show a Clone
// hold that a release has already turned into CloneAbandoned, and a clone
// started on such a hold would run while the encryption reconciler escrows
// and reseals the site.
func (r *MysqlFailoverGroupReconciler) RequestKeyringUnseal(
	ctx context.Context, nn types.NamespacedName, site string,
) (bool, error) {
	var fg v1beta1.MysqlFailoverGroup
	if err := r.authorityReader().Get(ctx, nn, &fg); err != nil {
		return false, fmt.Errorf("get failover group for keyring unseal: %w", err)
	}
	if !fg.Spec.EncryptionEnabled() {
		return true, nil
	}
	if fg.Status.EncryptionAtRest == nil {
		return false, nil
	}
	s := fg.Status.EncryptionAtRest.SiteEncryptionStatusByName(site)
	if s == nil {
		return false, nil
	}
	if s.UnsealReason == v1beta1.UnsealReasonRotation {
		return false, nil
	}
	switch s.Phase {
	case v1beta1.KeyringPhaseUnsealed, v1beta1.KeyringPhasePending:
		if s.UnsealReason == v1beta1.UnsealReasonClone {
			ready, err := r.deploymentReadyWithUnsealedKeyring(ctx, &fg, site)
			if err != nil || !ready {
				return false, err
			}
			return r.acquireCloneHold(ctx, &fg, site)
		}
		if err := r.stampCloneUnseal(ctx, nn, site); err != nil {
			return false, err
		}
		return false, nil
	}

	if err := r.unsealSiteForClone(ctx, nn, site); err != nil {
		return false, err
	}
	r.Recorder.Eventf(&fg, corev1.EventTypeNormal, v1beta1.EventKeyringUnsealed,
		"site %s unsealed for clone", site)
	return false, nil
}

// cloneHoldAcquiredMessage is the site message a clone writes when it
// acquires the site's Clone hold (acquireCloneHold).
const cloneHoldAcquiredMessage = "unsealed for the clone that is starting; CLONE INSTANCE rewraps tablespace keys under a new master key"

// acquireCloneHold re-establishes site's Clone hold for the clone about to
// start, with a status write of fg (read uncached, held for a clone)
// guarded by fg's resourceVersion. A write to the group
// since that read (a release of the hold, a reseal step) makes it a
// conflict: it reports false, and the next admission decides again from a
// fresh read. Once it succeeds, the hold this clone starts on is the one
// the API server holds: a release must read it after this write, and
// every release checks first that no clone is being admitted or in flight.
func (r *MysqlFailoverGroupReconciler) acquireCloneHold(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) (bool, error) {
	latest := fg.DeepCopy()
	s := latest.Status.EncryptionAtRest.SiteEncryptionStatusByName(site)
	if s == nil || s.UnsealReason != v1beta1.UnsealReasonClone {
		return false, nil
	}
	s.Message = cloneHoldAcquiredMessage
	if err := r.updateEncryptionStatus(ctx, latest); err != nil {
		if apierrors.IsConflict(err) {
			return false, nil
		}
		return false, fmt.Errorf("acquire the clone keyring hold of %s: %w", site, err)
	}
	return true, nil
}

// NotifyCloneComplete releases a Clone hold so the encryption reconciler
// can escrow and reseal. Idempotent when encryption is off or the site
// is not held for clone. Forces Phase=Unsealed so a Failed/Clone site
// cannot become SiteKeyringSealed by clearing the reason alone.
func (r *MysqlFailoverGroupReconciler) NotifyCloneComplete(
	ctx context.Context, nn types.NamespacedName, site string,
) error {
	return r.mutateSiteEncryption(ctx, nn, site, func(fg *v1beta1.MysqlFailoverGroup, s *v1beta1.SiteEncryptionStatus) (bool, error) {
		if !fg.Spec.EncryptionEnabled() || s == nil {
			return false, nil
		}
		if s.UnsealReason != v1beta1.UnsealReasonClone {
			return false, nil
		}
		now := metav1.Now()
		s.Phase = v1beta1.KeyringPhaseUnsealed
		s.UnsealReason = ""
		s.UnsealTime = &now
		s.Message = "clone bootstrap finished; resealing"
		return true, nil
	})
}

func (r *MysqlFailoverGroupReconciler) stampCloneUnseal(ctx context.Context, nn types.NamespacedName, site string) error {
	return r.mutateSiteEncryption(ctx, nn, site, func(_ *v1beta1.MysqlFailoverGroup, s *v1beta1.SiteEncryptionStatus) (bool, error) {
		if s == nil || s.UnsealReason == v1beta1.UnsealReasonClone {
			return false, nil
		}
		if s.UnsealReason == v1beta1.UnsealReasonRotation {
			return false, nil
		}
		now := metav1.Now()
		s.UnsealReason = v1beta1.UnsealReasonClone
		s.UnsealTime = &now
		s.Message = "unsealed so CLONE INSTANCE can rewrap tablespace keys under a new master key"
		return true, nil
	})
}

func (r *MysqlFailoverGroupReconciler) unsealSiteForClone(ctx context.Context, nn types.NamespacedName, site string) error {
	return r.mutateSiteEncryption(ctx, nn, site, func(fg *v1beta1.MysqlFailoverGroup, s *v1beta1.SiteEncryptionStatus) (bool, error) {
		if s == nil {
			return false, nil
		}
		if s.Phase == v1beta1.KeyringPhaseUnsealed && s.UnsealReason == v1beta1.UnsealReasonClone {
			return false, nil
		}
		if s.KeyringSecret != "" {
			var seed corev1.Secret
			err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: s.KeyringSecret}, &seed)
			switch {
			case apierrors.IsNotFound(err):
				// An explicitly confirmed reclone is the recovery path after the
				// old keyring is irretrievably lost. Do not render the missing
				// Secret as a seed; the replacement PVC starts with a fresh
				// keyring and CLONE INSTANCE rewraps the donor's tablespace keys.
				s.KeyringSecret = ""
				s.KeyringVersion = 0
				s.KeyringDigest = ""
				s.LastEscrowTime = nil
			case err != nil:
				return false, fmt.Errorf("check keyring seed before clone unseal: %w", err)
			}
		}
		now := metav1.Now()
		s.Phase = v1beta1.KeyringPhaseUnsealed
		s.UnsealReason = v1beta1.UnsealReasonClone
		s.UnsealTime = &now
		s.Message = "unsealed so CLONE INSTANCE can rewrap tablespace keys under a new master key"
		return true, nil
	})
}

// mutateSiteEncryption applies a point mutation to one site's encryption
// status inside RetryOnConflict. It re-reads the object on every attempt
// so a concurrent peer-site transition is not overwritten by a stale
// snapshot. The write is still a full status Update of the freshly-read
// object.
func (r *MysqlFailoverGroupReconciler) mutateSiteEncryption(
	ctx context.Context,
	nn types.NamespacedName,
	site string,
	fn func(fg *v1beta1.MysqlFailoverGroup, s *v1beta1.SiteEncryptionStatus) (bool, error),
) error {
	return k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var latest v1beta1.MysqlFailoverGroup
		if err := r.Get(ctx, nn, &latest); err != nil {
			return err
		}
		var s *v1beta1.SiteEncryptionStatus
		if latest.Status.EncryptionAtRest != nil {
			s = latest.Status.EncryptionAtRest.SiteEncryptionStatusByName(site)
		}
		write, err := fn(&latest, s)
		if err != nil || !write {
			return err
		}
		return r.updateEncryptionStatus(ctx, &latest)
	})
}

// updateEncryptionStatus writes fg's status, guarded by its
// resourceVersion, with the encryption condition recomputed from its
// sites.
func (r *MysqlFailoverGroupReconciler) updateEncryptionStatus(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	if fg.Status.EncryptionAtRest != nil {
		// This writer keeps the archive note as it finds it: the
		// reconcile pass adds it, with its Event.
		note := ""
		if encryptionConditionNotesPlainArchive(fg) {
			note = pitrArchivePlainNote(fg)
		}
		setEncryptionCondition(fg, note)
	}
	return r.Status().Update(ctx, fg)
}

func (r *MysqlFailoverGroupReconciler) deploymentReadyWithUnsealedKeyring(
	ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string,
) (bool, error) {
	var deploy appsv1.Deployment
	key := types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, site)}
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}
	if err := reader.Get(ctx, key, &deploy); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("get deployment for keyring unseal %s: %w", site, err)
	}
	if !deploymentRendersUnsealedKeyring(&deploy) {
		return false, nil
	}
	return deploy.Status.ObservedGeneration >= deploy.Generation &&
		deploy.Status.UpdatedReplicas >= 1 && deploy.Status.ReadyReplicas >= 1, nil
}

// -------------------------------------------------------------------
// helpers
// -------------------------------------------------------------------

// alignSiteEncryptionStatus keeps the status list in sync with
// spec.sites, preserving existing entries and dropping removed sites.
func alignSiteEncryptionStatus(existing []v1beta1.SiteEncryptionStatus, names []string) []v1beta1.SiteEncryptionStatus {
	byName := make(map[string]v1beta1.SiteEncryptionStatus, len(existing))
	for _, s := range existing {
		byName[s.Name] = s
	}
	out := make([]v1beta1.SiteEncryptionStatus, 0, len(names))
	for _, n := range names {
		if s, ok := byName[n]; ok {
			out = append(out, s)
			continue
		}
		out = append(out, v1beta1.SiteEncryptionStatus{Name: n})
	}
	return out
}

// encryptionNow is the time stamped on encryption status (the coverage
// check time): encryptionClock when a test sets one, else the reconciler's
// clock (r.now: Now when a test pins it, else the wall clock).
func (r *MysqlFailoverGroupReconciler) encryptionNow() metav1.Time {
	if r.encryptionClock != nil {
		return metav1.NewTime(r.encryptionClock.Now())
	}
	return metav1.NewTime(r.now())
}

// applyCoverage records the live coverage sample on site, stamping
// LastCheckTime with now (encryptionNow, so tests can pin it).
func applyCoverage(site *v1beta1.SiteEncryptionStatus, live *mysql.KeyringStatus, now metav1.Time) {
	if live == nil || (live.Component == nil && live.Coverage == nil) {
		return
	}
	cov := site.Coverage
	if cov == nil {
		cov = &v1beta1.SiteEncryptionCoverage{}
	}
	if live.Component != nil {
		readOnly := live.Component.ReadOnly
		cov.KeyringComponent = live.Component.Name
		cov.KeyringReadOnly = &readOnly
	}
	if live.Coverage != nil {
		// A flag the sidecar did not report stays unset: an unknown
		// value is never recorded as false.
		cov.SystemTablespaceEncrypted = copyBool(live.Coverage.SystemTablespaceEncrypted)
		cov.UnencryptedTablespaces = live.Coverage.UnencryptedTablespaces
		cov.RedoLogEncrypted = copyBool(live.Coverage.RedoLogEncrypted)
		cov.UndoLogEncrypted = copyBool(live.Coverage.UndoLogEncrypted)
		cov.BinlogEncrypted = copyBool(live.Coverage.BinlogEncrypted)
		cov.LastCheckTime = &now
	}
	site.Coverage = cov
}

// copyBool copies an optional observation, so status never aliases the
// probe's value.
func copyBool(b *bool) *bool {
	if b == nil {
		return nil
	}
	v := *b
	return &v
}

func publishKeyringMetrics(namespace, group string, site *v1beta1.SiteEncryptionStatus) {
	phase := ""
	if site.Phase != "" {
		phase = labels.KeyringPhase(site.Phase)
	}
	for _, p := range labels.KeyringPhases {
		v := 0.0
		if p == phase {
			v = 1
		}
		metrics.KeyringPhase.WithLabelValues(namespace, group, site.Name, p).Set(v)
	}
	metrics.KeyringEscrowVersion.WithLabelValues(namespace, group, site.Name).Set(float64(site.KeyringVersion))
	missing := 0.0
	if siteMissingInnoDBMasterKey(site) {
		missing = 1
	}
	metrics.KeyringInnoDBMasterKeyMissing.WithLabelValues(namespace, group, site.Name).Set(missing)
	if c := site.Coverage; c != nil {
		metrics.EncryptionCoverageGaps.WithLabelValues(namespace, group, site.Name).Set(float64(c.UnencryptedTablespaces))
		for aspect, on := range map[string]*bool{
			"system_tablespace": c.SystemTablespaceEncrypted,
			"redo_log":          c.RedoLogEncrypted,
			"undo_log":          c.UndoLogEncrypted,
			"binlog":            c.BinlogEncrypted,
			"keyring_read_only": c.KeyringReadOnly,
		} {
			if on == nil {
				// Not reported: no series rather than a false 0.
				metrics.EncryptionCoverageFlag.DeleteLabelValues(namespace, group, site.Name, aspect)
				continue
			}
			v := 0.0
			if *on {
				v = 1
			}
			metrics.EncryptionCoverageFlag.WithLabelValues(namespace, group, site.Name, aspect).Set(v)
		}
	}
}

// setEncryptionRefusedCondition reports a refused adoption. Admission
// refuses turning spec.encryptionAtRest.enabled back off (A-24), so the
// condition stays False until the admin sets
// spec.encryptionAtRest.existingData: LeavePlaintext; the other way out is
// a new encrypted group restored from a backup.
func setEncryptionRefusedCondition(fg *v1beta1.MysqlFailoverGroup) {
	setCondition(&fg.Status.Conditions, metav1.Condition{
		Type:               v1beta1.ConditionEncryptionAtRestReady,
		Status:             metav1.ConditionFalse,
		Reason:             v1beta1.ReasonAdoptionRefused,
		ObservedGeneration: fg.Generation,
		LastTransitionTime: metav1.Now(),
		Message: "encryption at rest cannot be enabled on a group that is already serving; " +
			"existing tablespaces would stay plaintext, and spec.encryptionAtRest.enabled cannot be turned back off. " +
			"Set spec.encryptionAtRest.existingData: LeavePlaintext to accept partial coverage, " +
			"or restore a backup into a new encrypted group.",
	})
}

// encryptionConditionNotesPlainArchive reports whether fg's
// EncryptionAtRestReady condition carries pitrArchivePlainNote.
func encryptionConditionNotesPlainArchive(fg *v1beta1.MysqlFailoverGroup) bool {
	c := apiMeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionEncryptionAtRestReady)
	return c != nil && strings.Contains(c.Message, pitrArchivePlainMarker)
}

// setEncryptionCondition summarizes the subsystem on .status.conditions.
// archiveNote is appended to the message (pitrArchivePlainNote, or "").
func setEncryptionCondition(fg *v1beta1.MysqlFailoverGroup, archiveNote string) {
	if !fg.Spec.EncryptionEnabled() {
		return
	}
	st := fg.Status.EncryptionAtRest
	if st == nil {
		return
	}

	var pending, failed []string
	for _, s := range st.Sites {
		switch s.Phase {
		case v1beta1.KeyringPhaseSealed:
		case v1beta1.KeyringPhaseFailed:
			failed = append(failed, fmt.Sprintf("%s (%s)", s.Name, s.Message))
		default:
			pending = append(pending, fmt.Sprintf("%s (%s)", s.Name, s.Message))
		}
	}

	cond := metav1.Condition{
		Type:               v1beta1.ConditionEncryptionAtRestReady,
		ObservedGeneration: fg.Generation,
		LastTransitionTime: metav1.Now(),
	}
	switch {
	case len(failed) > 0:
		cond.Status = metav1.ConditionFalse
		cond.Reason = v1beta1.ReasonKeyringFailed
		cond.Message = "keyring lifecycle failed on: " + strings.Join(failed, "; ")
	case len(pending) > 0:
		cond.Status = metav1.ConditionFalse
		cond.Reason = v1beta1.ReasonKeyringNotSealed
		cond.Message = "sites not yet sealed: " + strings.Join(pending, "; ")
	default:
		cond.Status = metav1.ConditionTrue
		cond.Reason = v1beta1.ReasonAllSitesSealed
		cond.Message = "every site is sealed against an escrowed keyring"
	}
	cond.Message += archiveNote
	setCondition(&fg.Status.Conditions, cond)
}

// pitrArchivePlainMarker is the fixed part of pitrArchivePlainNote.
const pitrArchivePlainMarker = "has no encryption of its own"

// pitrArchivePlainNote is the sentence EncryptionAtRestReady carries, and
// the PITRArchiveNotEncrypted Event repeats, while the group archives
// binary logs through a backup profile without client-side encryption, or
// "". The sidecar archives the plaintext of the binary logs (it decrypts
// what MySQL encrypted with binlog_encryption), so every row change leaves
// the encrypted volume for the archive, where only the profile's
// encryption or the store's protects it. The API allows relying on the
// store (bucket SSE, an encrypted volume), which the operator cannot see:
// this is reported, never refused.
func pitrArchivePlainNote(fg *v1beta1.MysqlFailoverGroup) string {
	if !fg.Spec.EncryptionEnabled() || !pitrEnabled(fg) {
		return ""
	}
	profile := findProfile(fg, fg.Spec.Backup.PITR.ProfileName)
	if profile == nil || profile.Encryption != nil {
		return ""
	}
	return fmt.Sprintf("; the PITR archive (backup profile %q) %s: archived binary logs are protected only by what the store provides (archive through a profile that has spec.backup.profiles[].encryption, or encrypt the bucket or volume)",
		profile.Name, pitrArchivePlainMarker)
}

// errEncryptionStatusMoved means the persisted encryption lifecycle
// changed after the reconcile read its baseline, by a write other than the
// clone gate's: the pass's decisions are stale and must be recomputed from
// the new state, never copied over it. reconcileEncryptionAtRest returns it
// with its requeue, and Reconcile must stop before rendering anything: the
// ConfigMaps and Deployments are driven by the discarded keyring state.
var errEncryptionStatusMoved = errors.New("encryption status changed since this reconcile read it")

// rotationRequestOutcome is what a reconcile pass did with the
// rotate-keyring request: deferred it (kept, retried), or consumed it
// (rotation completed, or refused for good: the annotation is removed).
type rotationRequestOutcome struct {
	deferred bool
	consumed bool
}

// rotationDeferredNote prefixes the reason in a Sealed site's message while
// its requested rotation waits.
const rotationDeferredNote = "rotation deferred: "

// encryptionMovedRequeue is how soon a pass whose baseline moved retries.
const encryptionMovedRequeue = 2 * time.Second

// patchEncryptionStatus writes fg's encryption status and returns what was
// persisted. Unless unconditional, the write is conditioned on baseline,
// the encryption status the pass read: the Update carries the
// resourceVersion of the object it re-read, so it cannot land over a newer
// version, and that re-read must still show baseline's lifecycle, apart
// from the clone gate's holds and releases, which are merged. Anything
// else returns errEncryptionStatusMoved without writing: a pass that read
// a cache older than a rotation stamp must not write Sealed over it.
func (r *MysqlFailoverGroupReconciler) patchEncryptionStatus(
	ctx context.Context, fg *v1beta1.MysqlFailoverGroup, baseline *v1beta1.EncryptionAtRestStatus, unconditional bool,
) (*v1beta1.EncryptionAtRestStatus, error) {
	desired := fg.Status.EncryptionAtRest.DeepCopy()
	var desiredCond *metav1.Condition
	for i := range fg.Status.Conditions {
		if fg.Status.Conditions[i].Type == v1beta1.ConditionEncryptionAtRestReady {
			c := fg.Status.Conditions[i]
			desiredCond = &c
			break
		}
	}

	var written *v1beta1.EncryptionAtRestStatus
	err := k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var latest v1beta1.MysqlFailoverGroup
		if err := r.Get(ctx, types.NamespacedName{
			Namespace: fg.Namespace, Name: fg.Name,
		}, &latest); err != nil {
			return err
		}
		if !unconditional && encryptionStatusMoved(baseline, latest.Status.EncryptionAtRest) {
			return errEncryptionStatusMoved
		}
		if !unconditional && admitsWithdrawnRotation(baseline, desired, latest.Annotations) {
			// The rotate-keyring request was removed after the pass read
			// the object that admitted it: the admission is withdrawn
			// with it. The pass ends unwritten, and the deferred
			// settlement ends its reservation.
			return errEncryptionStatusMoved
		}
		if !unconditional && sealsRequestedRotation(baseline, desired, latest.Annotations) {
			// The request was set again after the pass read the object
			// (whose clear it had observed). The rotation in progress
			// consumes it: recomputed, the pass keeps the site Escrowed and
			// clears the request again before sealing.
			return errEncryptionStatusMoved
		}
		latest.Status.EncryptionAtRest = mergeEncryptionStatus(desired, latest.Status.EncryptionAtRest)
		if latest.Spec.EncryptionEnabled() && latest.Status.EncryptionAtRest != nil {
			// The archive note is the calling pass's decision.
			note := ""
			if desiredCond != nil && strings.Contains(desiredCond.Message, pitrArchivePlainMarker) {
				note = pitrArchivePlainNote(&latest)
			}
			setEncryptionCondition(&latest, note)
		} else if desiredCond != nil {
			setCondition(&latest.Status.Conditions, *desiredCond)
		}
		if err := r.Status().Update(ctx, &latest); err != nil {
			return err
		}
		written = latest.Status.EncryptionAtRest.DeepCopy()
		return nil
	})
	return written, err
}

// admitsWithdrawnRotation reports whether desired admits a rotation
// (Sealed to Unsealed with UnsealReason Rotation) of a site that
// annotations, the object's as the write is about to commit, no longer
// request. The pass decided the admission from an object that carried the
// request; an administrator removing it afterwards (to withdraw a
// deferred request before an operator rollback, say) must not see it
// admitted anyway. The write is conditioned on the resourceVersion of the
// object these annotations come from, so the check holds for the object
// it commits to.
func admitsWithdrawnRotation(baseline, desired *v1beta1.EncryptionAtRestStatus, annotations map[string]string) bool {
	target := strings.TrimSpace(annotations[v1beta1.RotateKeyringAnnotation])
	if desired == nil {
		return false
	}
	for i := range desired.Sites {
		after := &desired.Sites[i]
		if after.Phase != v1beta1.KeyringPhaseUnsealed || after.UnsealReason != v1beta1.UnsealReasonRotation {
			continue
		}
		before := baseline.SiteEncryptionStatusByName(after.Name)
		if before != nil && before.Phase == v1beta1.KeyringPhaseSealed && after.Name != target {
			return true
		}
	}
	return false
}

// sealsRequestedRotation reports whether desired moves a rotation from
// Escrowed to Sealed while annotations, the object's as the write is
// about to commit, carry a rotate-keyring request for that site. The pass
// decided the seal from an object without the request (advanceEscrowedSite
// never seals under it), so the request was set again since. Committing
// the seal would leave Sealed and a request standing together, and the
// next pass would start a second rotation instead of the rotation in
// progress consuming the request.
func sealsRequestedRotation(baseline, desired *v1beta1.EncryptionAtRestStatus, annotations map[string]string) bool {
	target := strings.TrimSpace(annotations[v1beta1.RotateKeyringAnnotation])
	if target == "" {
		return false
	}
	before, after := baseline.SiteEncryptionStatusByName(target), desired.SiteEncryptionStatusByName(target)
	return before != nil && after != nil &&
		before.Phase == v1beta1.KeyringPhaseEscrowed && before.UnsealReason == v1beta1.UnsealReasonRotation &&
		after.Phase == v1beta1.KeyringPhaseSealed
}

// sameSiteEncryptionStatus compares two site states as the API server
// stores them: a baseline that never round-tripped carries sub-second
// timestamps the stored copy has already lost.
func sameSiteEncryptionStatus(a, b v1beta1.SiteEncryptionStatus) bool {
	aj, aerr := json.Marshal(a)
	bj, berr := json.Marshal(b)
	if aerr != nil || berr != nil {
		return reflect.DeepEqual(a, b)
	}
	return bytes.Equal(aj, bj)
}

// encryptionStatusMoved reports whether latest's per-site lifecycle differs
// from baseline in any way other than a clone-gate hold or release.
func encryptionStatusMoved(baseline, latest *v1beta1.EncryptionAtRestStatus) bool {
	sites := func(st *v1beta1.EncryptionAtRestStatus) []v1beta1.SiteEncryptionStatus {
		if st == nil {
			return nil
		}
		return st.Sites
	}
	b, l := sites(baseline), sites(latest)
	if len(b) != len(l) {
		return true
	}
	for i := range b {
		live := latest.SiteEncryptionStatusByName(b[i].Name)
		if live == nil {
			return true
		}
		if sameSiteEncryptionStatus(b[i], *live) {
			continue
		}
		// The clone gate writes these through mutateSiteEncryption;
		// mergeEncryptionStatus keeps the live side.
		if (b[i].UnsealReason == v1beta1.UnsealReasonClone) != (live.UnsealReason == v1beta1.UnsealReasonClone) {
			continue
		}
		return true
	}
	return false
}

// mergeEncryptionStatus applies a reconciler snapshot without undoing a
// concurrent Clone hold or release written by the topology gate.
func mergeEncryptionStatus(desired, latest *v1beta1.EncryptionAtRestStatus) *v1beta1.EncryptionAtRestStatus {
	if desired == nil {
		return nil
	}
	out := desired.DeepCopy()
	if latest == nil {
		return out
	}
	for i := range out.Sites {
		live := latest.SiteEncryptionStatusByName(out.Sites[i].Name)
		if live == nil {
			continue
		}
		// A live Clone hold wins over any stale snapshot that never
		// observed it (Bootstrap, Failed, Escrowed, Sealed, …).
		if live.UnsealReason == v1beta1.UnsealReasonClone &&
			out.Sites[i].UnsealReason != v1beta1.UnsealReasonClone {
			out.Sites[i] = *live.DeepCopy()
			continue
		}
		// A live non-Clone state wins over a stale Clone hold, including
		// a release that has already advanced to Escrowed/Sealed.
		if live.UnsealReason != v1beta1.UnsealReasonClone &&
			out.Sites[i].UnsealReason == v1beta1.UnsealReasonClone {
			out.Sites[i] = *live.DeepCopy()
			continue
		}
	}
	return out
}

// ClearRotateAnnotationForTest removes the group's rotate-keyring
// annotation the way a handled rotation request does. Not for production
// use.
func (r *MysqlFailoverGroupReconciler) ClearRotateAnnotationForTest(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	return r.clearRotateAnnotation(ctx, fg, strings.TrimSpace(fg.Annotations[v1beta1.RotateKeyringAnnotation]))
}

// clearRotateAnnotation removes the rotate-keyring annotation when it
// still names expected, with a patch conditioned on the resourceVersion it
// read: a request changed meanwhile is another one, and stays.
func (r *MysqlFailoverGroupReconciler) clearRotateAnnotation(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, expected string) error {
	return k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var latest v1beta1.MysqlFailoverGroup
		if err := r.Get(ctx, types.NamespacedName{
			Namespace: fg.Namespace, Name: fg.Name,
		}, &latest); err != nil {
			return err
		}
		got, ok := latest.Annotations[v1beta1.RotateKeyringAnnotation]
		if !ok || strings.TrimSpace(got) != expected {
			return nil
		}
		base := latest.DeepCopy()
		delete(latest.Annotations, v1beta1.RotateKeyringAnnotation)
		return r.Patch(ctx, &latest, metadataPatch(base))
	})
}
