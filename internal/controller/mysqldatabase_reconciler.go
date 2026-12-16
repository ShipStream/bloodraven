package controller

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

const (
	mysqlDatabasePendingRequeue = 30 * time.Second
	mysqlDatabaseFailedRequeue  = 60 * time.Second
)

// mysqlDatabaseReconcileBudget bounds the MySQL work of a single reconcile.
// A maximally-sized CR (64 grants) is ~200 serial round-trips, each bounded
// only by the driver's per-statement timeout; without an overall budget one
// slow-but-responsive primary could occupy a reconcile worker for a quarter
// of an hour and stall every other tenant's rotation and finalizer. Hitting
// the budget is classified transient — the work simply continues next time.
const mysqlDatabaseReconcileBudget = 60 * time.Second

// mysqlDatabaseMaxConcurrentReconciles lets distinct tenant CRs reconcile in
// parallel. Reconciles of different CRs are independent: ownershipConflict
// arbitrates same-database authority deterministically by rank, and
// controller-runtime already deduplicates the same key.
const mysqlDatabaseMaxConcurrentReconciles = 4

// errGrantUserMissing reports a spec.grants[] entry naming a MySQL user that
// does not exist at host '%'. It is a distinct type because the response is
// specific: fail the CR loudly with reason GrantUserMissing and, above all,
// do not create the user. A MysqlDatabase that could conjure arbitrary MySQL
// principals would be a privilege-escalation primitive.
type errGrantUserMissing struct {
	username string
}

func (e *errGrantUserMissing) Error() string {
	return fmt.Sprintf("MySQL user %q does not exist at host '%%' (grants[] matches host '%%' only, same as every account Bloodraven creates); spec.grants[] never creates users", e.username)
}

// errDatabasePreExists reports a spec.databaseName that already exists on
// the group without this CR's status.databaseCreated stamp. Adopting it
// would grant tenant principals onto a schema Bloodraven does not own and
// could later authorize a DROP of someone else's data, so the CR fails
// closed instead.
type errDatabasePreExists struct {
	database string
}

func (e *errDatabasePreExists) Error() string {
	return fmt.Sprintf("database %q already exists on the group and this CR did not create it (status.databaseCreated is false); refusing to adopt a schema Bloodraven does not own", e.database)
}

// errPreExistingOwnerUser reports an owner account (one user@host) that
// already exists in MySQL without being attributed to this CR by any of its
// pre-reconcile records for that exact host. CREATE USER IF NOT EXISTS +
// ALTER USER would otherwise reset the password of an account some other
// system created — and a later deletionPolicy: Delete would drop it.
type errPreExistingOwnerUser struct {
	username string
	host     string
}

func (e *errPreExistingOwnerUser) Error() string {
	return fmt.Sprintf("MySQL account '%s'@'%s' already exists and is not recorded as this CR's account (status.ownerUser/pendingOwnerUser/appliedUsers with that host); refusing to manage an account Bloodraven did not create", e.username, e.host)
}

// errPreExistingUser is errPreExistingOwnerUser for a spec.users[] entry: the
// account exists in MySQL but none of this CR's pre-reconcile records
// attributes that user@host to it, so CREATE USER IF NOT EXISTS + ALTER USER
// would reset the password of an account something else created — including
// a sibling CR's owner or users[] principal.
type errPreExistingUser struct {
	secretName string
	username   string
	host       string
}

func (e *errPreExistingUser) Error() string {
	return fmt.Sprintf("MySQL account '%s'@'%s' already exists and is not attributed to this CR by its status records (ownerUser/pendingOwnerUser/appliedUsers with that host); refusing to manage an account Bloodraven did not create for spec.users[] entry %q", e.username, e.host, e.secretName)
}

// tenantUserInput pairs a spec.users[] entry with the credential its Secret
// currently carries. Constructed only after every users[] Secret resolved —
// a missing or incomplete Secret parks the whole CR Pending first, mirroring
// the owner Secret (one lagging ESO sync therefore delays unrelated spec
// changes on the same CR; that is the documented trade for never applying a
// partial users[] list).
type tenantUserInput struct {
	entry    v1beta1.MysqlDatabaseUser
	username string
	password string
	hosts    []string
	secret   *corev1.Secret
}

// managedPrincipal is a username over the hosts its accounts may exist on —
// the unit the delete path drops.
type managedPrincipal struct {
	username string
	hosts    []string
}

func principalNames(ps []managedPrincipal) []string {
	out := make([]string, 0, len(ps))
	for _, p := range ps {
		out = append(out, p.username)
	}
	return out
}

// transientSQLError distinguishes connectivity weather from a MySQL verdict.
// It exists because an unplanned failover can land between the dial and the
// exec: the group watch re-enqueues every tenant the moment ActiveSite moves,
// which can be up to 30s (longer with a pollInterval over 10s) before the
// promoted site is actually writable (pendingPromotionTTL). DDL against that primary fails with 1290;
// a connection killed mid-promotion surfaces as a driver/net error. Neither
// is a fact about the CR, so neither may latch Phase=Failed — a healthy
// tenant must not go red for every ordinary failover. The reconcile budget
// expiring is weather too: the MySQL work simply did not finish in time.
func transientSQLError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var myErr *mysqldriver.MySQLError
	if errors.As(err, &myErr) {
		// 1290: ER_OPTION_PREVENTS_STATEMENT (super_read_only primary,
		// i.e. promotion not finished). 1836: ER_READ_ONLY_MODE.
		return myErr.Number == 1290 || myErr.Number == 1836
	}
	var netErr net.Error
	return errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, mysqldriver.ErrInvalidConn) ||
		errors.Is(err, io.EOF) ||
		errors.As(err, &netErr)
}

// MysqlDatabaseReconciler reconciles MysqlDatabase resources: one tenant
// database, its owning user, and grant-only entries for principals that
// already exist.
//
// The security property this controller exists to provide: a caller holding
// only RBAC on mysqldatabases in one namespace can provision a tenant
// database while holding no MySQL credential and no Secret access. Any change
// here that would require the caller to hold either is the wrong change.
type MysqlDatabaseReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder

	// OpenDB overrides the MySQL dialer. Production leaves it nil, which
	// selects openMySQL — the same dialer reconcileCredentials uses.
	// Component tests substitute an in-memory MySQL model so they exercise
	// the real reconciler against fake SQL rather than a fake reconciler.
	OpenDB openMySQLFunc

	// MaxConcurrentReconciles is the number of tenant CRs reconciled in
	// parallel (--mysqldatabase-max-concurrent-reconciles). Zero selects
	// mysqlDatabaseMaxConcurrentReconciles.
	MaxConcurrentReconciles int

	// peers is the peer MysqlDatabase watch and its deferral guard (see
	// mdbPeerHandler). SetupWithManager sets it; nil (tests that call
	// Reconcile directly) skips the guard's bookkeeping.
	peers *mdbPeerHandler

	// Now is the reconciler's clock (verification receipts, the
	// verification bound and ceiling); nil means time.Now. Tests inject it.
	Now func() time.Time

	// verify is the in-memory verification state (group snapshots, the
	// unverified sets, first sight of each epoch); see state().
	verifyOnce sync.Once
	verify     *mdbVerifyState

	// SnapshotMemoryBudget is the byte budget of the tenant verification
	// snapshots this reconciler holds at once
	// (--tenant-snapshot-memory-budget, resolved by cmd/bloodraven). Zero
	// sets no budget (tests).
	SnapshotMemoryBudget int64
	budgetOnce           sync.Once
	budget               *tenantSnapshotBudget
}

// snapshotBudget is the process's snapshot budget, made from
// SnapshotMemoryBudget on first use (nil without one).
func (r *MysqlDatabaseReconciler) snapshotBudget() *tenantSnapshotBudget {
	r.budgetOnce.Do(func() { r.budget = newTenantSnapshotBudget(r.SnapshotMemoryBudget) })
	return r.budget
}

// The operator gets no create and no delete on mysqldatabases: it never
// invents tenant databases, only reconciles ones a caller declared. Callers
// get create/delete through a separate namespaced Role that confers no
// Secret access and no MySQL credential — see
// config/rbac/mysqldatabase_caller_role.yaml.
//
// +kubebuilder:rbac:groups=shipstream.io,resources=mysqldatabases,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=shipstream.io,resources=mysqldatabases/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=shipstream.io,resources=mysqldatabases/finalizers,verbs=update

// reconcileTenant is one reconcile of a MysqlDatabase; Reconcile wraps it
// for the peer watch's deferral guard.
func (r *MysqlDatabaseReconciler) reconcileTenant(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("mysqldatabase", req.NamespacedName)

	var mdb v1beta1.MysqlDatabase
	if err := r.Get(ctx, req.NamespacedName, &mdb); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !mdb.DeletionTimestamp.IsZero() {
		r.state().forgetTenant(logger, &mdb)
		return r.reconcileDelete(ctx, &mdb)
	}

	if !controllerutil.ContainsFinalizer(&mdb, v1beta1.MysqlDatabaseFinalizer) {
		base := mdb.DeepCopy()
		controllerutil.AddFinalizer(&mdb, v1beta1.MysqlDatabaseFinalizer)
		if err := r.Patch(ctx, &mdb, metadataPatch(base)); err != nil {
			return ctrl.Result{}, fmt.Errorf("add finalizer: %w", err)
		}
		return ctrl.Result{Requeue: true}, nil
	}

	// Resolve the group. A MysqlDatabase applied before its group is a
	// normal ordering, not a fault, so this is Pending rather than Failed.
	var fg v1beta1.MysqlFailoverGroup
	fgKey := types.NamespacedName{Namespace: mdb.Namespace, Name: mdb.Spec.FailoverGroupRef.Name}
	if err := r.Get(ctx, fgKey, &fg); err != nil {
		if apierrors.IsNotFound(err) {
			r.state().forgetGroup(fgKey.Namespace, fgKey.Name, "")
			return r.pending(ctx, &mdb, v1beta1.ReasonGroupNotYetCreated,
				fmt.Sprintf("MysqlFailoverGroup %q not found in namespace %s", fgKey.Name, mdb.Namespace))
		}
		return ctrl.Result{}, fmt.Errorf("get failover group: %w", err)
	}

	// A terminating group is about to lose its primary; starting new tenant
	// DDL on it would create state the teardown then has to reason about.
	// Wait — the group disappearing entirely is handled by GroupNotYetCreated.
	if !fg.DeletionTimestamp.IsZero() {
		return r.pending(ctx, &mdb, v1beta1.ReasonGroupTerminating,
			fmt.Sprintf("MysqlFailoverGroup %q is being deleted; not applying new tenant DDL", fg.Name))
	}

	// Gate on an active site, mirroring reconcileCredentials. A planned
	// write pause (a planned failover holding the sites, or an ordered
	// update's maintenance handoff) publishes no active site either, but it
	// is bounded maintenance the operator ends itself: like the planned
	// fence it only gates SQL (plannedReason below), so a Ready tenant
	// keeps Ready through it rather than going Pending/NoActiveSite and
	// taking the full apply afterwards.
	plannedReason, plannedMsg, planned := groupPlannedWritePause(&fg)
	if fg.Status.ActiveSite == "" && !planned {
		return r.pending(ctx, &mdb, v1beta1.ReasonNoActiveSite,
			fmt.Sprintf("MysqlFailoverGroup %q has no active site yet", fg.Name))
	}

	// An initFromBackup or in-place restore fences the primary: its dataset
	// is being replaced, so nothing is applied or verified. Backing off to
	// Pending is deliberate: erroring here would surface a red CR for a
	// maintenance window that is working as designed. The planned-failover
	// fence and the planned write pause are checked after the skip below:
	// they only gate SQL, so a tenant that is current, or only needs
	// verification, stays Ready through them.
	if reason, msg, fenced := groupRestoreFenced(&fg); fenced {
		return r.pending(ctx, &mdb, reason, msg)
	}

	// The owner Secret is written by the caller (in ShipStream's case,
	// rendered by ESO from OpenBao). Its absence is another ordering
	// problem, not a spec error.
	var ownerSecret corev1.Secret
	secretKey := types.NamespacedName{Namespace: mdb.Namespace, Name: mdb.Spec.Owner.SecretName}
	if err := r.Get(ctx, secretKey, &ownerSecret); err != nil {
		if apierrors.IsNotFound(err) {
			return r.pending(ctx, &mdb, v1beta1.ReasonOwnerSecretMissing,
				fmt.Sprintf("Secret %q not found in namespace %s", secretKey.Name, mdb.Namespace))
		}
		return ctrl.Result{}, fmt.Errorf("get owner secret: %w", err)
	}
	ownerUser := string(ownerSecret.Data["username"])
	ownerPass := string(ownerSecret.Data["password"])
	ownerHosts := mdb.Spec.Owner.EffectiveHosts()
	if ownerUser == "" || ownerPass == "" {
		return r.pending(ctx, &mdb, v1beta1.ReasonOwnerSecretIncomplete,
			fmt.Sprintf("Secret %q must carry non-empty username and password keys", secretKey.Name))
	}

	// The users[] Secrets follow the exact contract of the owner Secret,
	// including the ordering tolerance: all of them are read before any SQL
	// is considered, and any missing or incomplete one parks the whole CR
	// Pending (KV write → ESO render → CR apply self-heals; a partial
	// users[] list is never applied).
	users := make([]tenantUserInput, 0, len(mdb.Spec.Users))
	userUsernames := make(map[string]string, len(mdb.Spec.Users))
	for _, entry := range mdb.Spec.Users {
		var userSecret corev1.Secret
		userKey := types.NamespacedName{Namespace: mdb.Namespace, Name: entry.SecretName}
		if err := r.Get(ctx, userKey, &userSecret); err != nil {
			if apierrors.IsNotFound(err) {
				return r.pending(ctx, &mdb, v1beta1.ReasonUserSecretMissing,
					fmt.Sprintf("spec.users[] Secret %q not found in namespace %s", entry.SecretName, mdb.Namespace))
			}
			return ctrl.Result{}, fmt.Errorf("get users[] secret %q: %w", entry.SecretName, err)
		}
		username := string(userSecret.Data["username"])
		password := string(userSecret.Data["password"])
		if username == "" || password == "" {
			return r.pending(ctx, &mdb, v1beta1.ReasonUserSecretIncomplete,
				fmt.Sprintf("spec.users[] Secret %q must carry non-empty username and password keys", entry.SecretName))
		}
		users = append(users, tenantUserInput{entry: entry, username: username, password: password, hosts: entry.EffectiveHosts(), secret: &userSecret})
		userUsernames[entry.SecretName] = username
	}

	// Validate everything that ends up in SQL before anything is rendered.
	// The owner and users[] usernames in particular cannot be validated by
	// the API server, because they arrive from Secrets.
	if err := mdb.Spec.Validate(ownerUser, userUsernames); err != nil {
		return r.fail(ctx, &mdb, v1beta1.ReasonInvalidSpec, err.Error())
	}

	// Refuse to adopt a group-level principal as a tenant owner. Both this
	// gate and the ownership arbitration below run BEFORE the hash
	// short-circuit: a Ready CR whose world changed underneath it (a new
	// higher-ranked peer appeared, a group Secret rotated into its
	// username) must be re-arbitrated on every reconcile, not skipped
	// because its inputs hash the same. The reads are cache-local; the
	// correctness of the custody model is worth more than the skip.
	//
	// The check fails closed: a group Secret that is mid-rotation
	// (NotFound) parks the tenant in Pending, and any other read error
	// fails the reconcile — never proceed on a partial reserved set. See
	// reservedGroupUsernames.
	reserved, err := reservedGroupUsernames(ctx, r.Client, &fg)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return r.pending(ctx, &mdb, v1beta1.ReasonGroupSecretMissing,
				fmt.Sprintf("cannot resolve group %q's reserved usernames: %v", fg.Name, err))
		}
		return ctrl.Result{}, fmt.Errorf("resolve reserved group usernames: %w", err)
	}
	if reserved[ownerUser] {
		return r.fail(ctx, &mdb, v1beta1.ReasonOwnerUserReserved, fmt.Sprintf(
			"Secret %q names owner user %q, which is a credential of MysqlFailoverGroup %q; "+
				"a MysqlDatabase owns only its own tenant user and must not set the password of a group-level principal",
			secretKey.Name, ownerUser, fg.Name))
	}
	// The same gate for every users[] entry, for the same reason, in the
	// same pre-hash position: without it, a caller-controlled Secret naming
	// `replicator` would ALTER USER the group's replication credential from
	// a tenant CR — the one way users[] could become the escalation
	// primitive this CRD exists not to be.
	for _, u := range users {
		if reserved[u.username] {
			return r.fail(ctx, &mdb, v1beta1.ReasonUserReserved, fmt.Sprintf(
				"spec.users[] Secret %q names user %q, which is a credential of MysqlFailoverGroup %q; "+
					"a MysqlDatabase manages only its own tenant principals and must not set the password of a group-level principal",
				u.entry.SecretName, u.username, fg.Name))
		}
	}

	// Refuse to fight another CR over the same database or the same owner
	// principal. Without this, deleting a duplicate CR that carries
	// deletionPolicy: Delete would DROP the survivor's live database, and two
	// CRs sharing an owner Secret would take turns resetting each other's
	// password. A name a sibling has already recorded wins; otherwise the
	// older CR wins (see ownershipConflict). The loser fails loudly.
	conflict, err := r.ownershipConflict(ctx, &mdb, ownerUser)
	if err != nil {
		return ctrl.Result{}, err
	}
	switch {
	case conflict.failReason != "":
		if conflict.siblingRecord {
			// Retiring opens MySQL and drops: never inside the planned
			// failover's fence (the fence used to gate this branch by
			// running first).
			if planned && hasAbandonedTargets(&mdb.Status, ownerUser, users) {
				return r.pending(ctx, &mdb, plannedReason, plannedMsg)
			}
			if res, done, err := r.retireAbandonedTargets(ctx, &mdb, &fg, reserved, ownerUser, users); done {
				return res, err
			}
		}
		return r.fail(ctx, &mdb, conflict.failReason, conflict.message)
	case conflict.pendingReason != "":
		return r.pending(ctx, &mdb, conflict.pendingReason, conflict.message)
	}

	// users[] ownership arbitration: a username this CR has not yet
	// recorded is refused when a live sibling on the group already claims
	// it — as its owner, through its spec.grants[], or through its own
	// ledger. The MySQL existence check below is not an ownership lock: a
	// sibling that stamped its write-ahead and then crashed (or is mid-
	// reconcile) has a persisted claim on an account that does not exist
	// yet, and without this gate both CRs would create it, record it, and
	// take turns resetting its password. The claim is read before this
	// CR's own write-ahead stamp, so the first persisted record wins and
	// the loser runs no SQL. A name both CRs have recorded (a simultaneous
	// first claim inside the cache window, or state from an older
	// operator) goes to the older CR, the owner check's tie-break, so
	// exactly one CR of the pair fails whichever surfaces they recorded it
	// on. Like the owner check, this runs before the hash short-circuit: a
	// Ready CR that a sibling's record now contests must be re-arbitrated.
	// The CR that keeps a contested name re-applies instead of trusting its
	// hash, because the one that yields may have set its password last.
	contested := conflict.contested
	if len(users) > 0 {
		verdict, err := r.usersClaimConflict(ctx, &mdb, users)
		if err != nil {
			return ctrl.Result{}, err
		}
		if verdict.failMessage != "" {
			return r.fail(ctx, &mdb, v1beta1.ReasonUserClaimedBySibling, verdict.failMessage)
		}
		contested = contested || verdict.contested
	}

	currentHash, err := computeDatabaseHash(&mdb, &ownerSecret, users, &fg)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("compute database hash: %w", err)
	}

	// The three-way skip. The inputs hash says whether anything an apply
	// depends on changed; the receipt (status.verifiedEpoch) says whether
	// the applied state was applied or verified on the group's current
	// primary incarnation (tenantAuthority). Unchanged inputs and a
	// current receipt: nothing to do. Unchanged inputs and a stale receipt
	// (a failover, a reclone, a restore, an upgrade from a release without
	// receipts): verify against the group snapshot, read-only when nothing
	// drifted. Anything else: the full apply.
	authority := computeTenantAuthority(&fg, r.now())
	legacySite, legacy, err := legacyHashMatch(&mdb, &ownerSecret, users, &fg)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("compute legacy database hash: %w", err)
	}
	mode := fullPathApply
	var verifyFindings []string
	switch tenantSkip(&mdb.Status, mdb.Generation, contested, currentHash, legacy, authority) {
	case skipCurrent:
		// A tenant seeded into the epoch's sweep from a cohort List that
		// predates its own receipt resolves here (a no-op otherwise).
		r.state().books.resolve(logger, fg.UID, authority.epoch, mdb.UID, sweepVerified)
		return ctrl.Result{}, nil
	case skipVerify:
		step := r.verifyPath(ctx, &mdb, &fg, authority, plannedMsg, verifyInputs{
			hash: currentHash, legacy: legacy, legacySite: legacySite,
			desired: newTenantDesired(&mdb, ownerUser, ownerPass, ownerHosts, users),
		})
		if step.done {
			return step.res, step.err
		}
		mode, verifyFindings = step.mode, step.findings
		if step.enabler {
			// Other tenants wait on this reconcile while it enables
			// partial_revokes; whatever happens, release them when it ends.
			defer r.state().snapshots.partialRevokesEnablerDone(step.enablerKey, step.enablerAttempt)
		}
		// The verdict sends the tenant to the full path, which writes. The
		// group and the tenant were read before the snapshot, which can
		// take up to tenantSnapshotDeadline for the caller that runs it: a
		// planned failover or an in-place restore that entered its fence
		// meanwhile keeps the server_uuid the session check below compares,
		// so only a fresh read of the group can see it. Re-read both, and
		// write nothing unless the authority is still the settled one the
		// verdict was reached under and the tenant's inputs did not move.
		inputsMoved := func(fresh *v1beta1.MysqlFailoverGroup) (bool, error) {
			freshReserved, err := reservedGroupUsernames(ctx, r.Client, fresh)
			if apierrors.IsNotFound(err) {
				return true, nil
			} else if err != nil {
				return false, fmt.Errorf("re-resolve reserved group usernames: %w", err)
			}
			if !maps.Equal(freshReserved, reserved) {
				return true, nil
			}
			secrets := []*corev1.Secret{&ownerSecret}
			for _, u := range users {
				secrets = append(secrets, u.secret)
			}
			for _, before := range secrets {
				var now corev1.Secret
				if err := r.Get(ctx, client.ObjectKeyFromObject(before), &now); apierrors.IsNotFound(err) {
					return true, nil
				} else if err != nil {
					return false, fmt.Errorf("re-read secret %q: %w", before.Name, err)
				}
				if now.UID != before.UID || now.ResourceVersion != before.ResourceVersion {
					return true, nil
				}
			}
			return false, nil
		}
		freshFG, res, done, err := r.recheckAfterVerification(ctx, &mdb, &fg, authority, verifyInputs{legacy: legacy, legacySite: legacySite}, inputsMoved)
		if done {
			return res, err
		}
		fg = *freshFG
	default:
		// A tenant whose repair of a proven drift failed transiently comes
		// back through the apply path; it is still unrepaired.
		r.state().books.leaveUnlessDrifted(log.FromContext(ctx), mdb.UID)
		if planned {
			return r.pending(ctx, &mdb, plannedReason, plannedMsg)
		}
	}
	// A verify-outcome tenant whose full path cannot run for weather keeps
	// Ready and waits under the verification bound, like any other wait.
	// Only a tenant whose re-apply is presentation only (inconclusive) does
	// so; a drift repair reports its weather as today.
	waitInstead := func(cause string) (ctrl.Result, error) {
		step := r.verifyWait(ctx, &mdb, &fg, authority, verifyInputs{legacy: legacy, legacySite: legacySite}, cause)
		return step.res, step.err
	}

	// Snapshot the write-ahead record as it stood before this reconcile.
	// Attribution judges "did this CR create that account" by what was
	// recorded before this run, so prior stays the untouched pre-reconcile
	// snapshot — the only exceptions are dropStaleRotationTargets forgetting
	// records whose accounts it dropped or vetoed, and
	// withdrawRemovedLedgerEntries forgetting records the preflight proved
	// name no account at all.
	prior := mdb.Status.DeepCopy()

	// Budget every MySQL interaction: one slow primary must not be able to
	// occupy the worker indefinitely (see mysqlDatabaseReconcileBudget).
	sqlCtx, cancel := context.WithTimeout(ctx, mysqlDatabaseReconcileBudget)
	defer cancel()

	adminDB, err := openAdminConnection(sqlCtx, r.Client, &fg, r.dialer())
	if err != nil {
		// Connectivity is transient by nature; stay Pending and let the
		// controller back off rather than declaring the tenant broken.
		logger.V(1).Info("admin connection unavailable", "error", err)
		if mode == fullPathInconclusive {
			return waitInstead(fmt.Sprintf("cannot reach the primary: %v", err))
		}
		return r.pending(ctx, &mdb, v1beta1.ReasonPrimaryUnavailable,
			fmt.Sprintf("cannot reach the primary of group %q: %v", fg.Name, err))
	}
	defer adminDB.Close()
	// Every statement of this reconcile runs on one session, so the
	// server_uuid read before the first statement and before the Ready
	// stamp names the server that executed all of them.
	db, err := adminDB.Conn(sqlCtx)
	if err != nil {
		logger.V(1).Info("admin session unavailable", "error", err)
		if mode == fullPathInconclusive {
			return waitInstead(fmt.Sprintf("cannot reach the primary: %v", err))
		}
		return r.pending(ctx, &mdb, v1beta1.ReasonPrimaryUnavailable,
			fmt.Sprintf("cannot reach the primary of group %q: %v", fg.Name, err))
	}
	defer db.Close()

	// Bind the apply to the authority: with a settled authority the
	// session must reach the server the group reports for its active site.
	// Entered from verification, a mismatch is a wait; from the apply
	// outcome it is PrimaryUnavailable, as a dial failure is. With an
	// unsettled authority the apply proceeds as it always has (the active
	// site is set) and stamps Ready without a receipt; once the authority
	// settles, the next reconcile is a cheap verification.
	bound := authority.settled
	authorityKey := tenantSnapshotKey{group: fg.UID, epoch: authority.epoch, serverUUID: authority.serverUUID}
	if bound {
		startUUID, err := readTenantServerUUID(sqlCtx, db)
		if err == nil && startUUID != authority.serverUUID {
			err = fmt.Errorf("the primary answers as server %s, not the server %s the group reports for site %s", startUUID, authority.serverUUID, authority.site)
			// The primary contradicts the snapshot of this authority: no
			// other tenant may be certified from it, and they wait (a
			// short cached failure) rather than read it again at once.
			r.state().snapshots.contradicted(authorityKey,
				snapshotWait(snapshotOutcomeServerUUIDMismatch, true, "%s", err.Error()))
		}
		if err != nil {
			if mode.fromVerify() {
				return waitInstead(err.Error())
			}
			return r.pending(ctx, &mdb, v1beta1.ReasonPrimaryUnavailable,
				fmt.Sprintf("cannot bind the apply to the primary of group %q: %v", fg.Name, err))
		}
	}

	// Any statement this path issues from here on (successful or not)
	// invalidates every group snapshot that started before it, for this
	// tenant. Not earlier: a reconcile that stops at the server_uuid check
	// above wrote nothing, and must not cost the tenant its cheap
	// verification on the next attempt. requirePartialRevokes can write
	// (SET GLOBAL), so it is after the mark.
	defer func() { r.state().snapshots.noteMutation(mdb.UID, r.now()) }()

	if err := requirePartialRevokes(sqlCtx, db); err != nil {
		if transientSQLError(err) {
			if mode == fullPathInconclusive {
				return waitInstead(fmt.Sprintf("transient MySQL error checking partial_revokes: %v", err))
			}
			return r.pending(ctx, &mdb, v1beta1.ReasonPrimaryUnavailable,
				fmt.Sprintf("transient MySQL error checking partial_revokes on the primary of group %q: %v", fg.Name, err))
		}
		if bound {
			// partial_revokes is OFF (or unreadable) and cannot be enabled
			// on the authority's server: the snapshot that saw it ON
			// certifies nobody any more; the next read finds it OFF.
			r.state().snapshots.contradicted(authorityKey, nil)
		}
		message := fmt.Sprintf("cannot confirm partial_revokes=ON on the primary of group %q; tenant changes are deferred: %v", fg.Name, err)
		r.Recorder.Event(&mdb, corev1.EventTypeWarning, v1beta1.ReasonPartialRevokesOff, message)
		return r.pending(ctx, &mdb, v1beta1.ReasonPartialRevokesOff, message)
	}
	if bound {
		r.state().snapshots.partialRevokesConfirmed(authorityKey)
	}
	r.repairTenantRestrictions(sqlCtx, db, &mdb)

	// Every username this CR's current spec declares, and on which surface.
	// Every drop below consults it: a name that is still desired — even on
	// a different surface than the record being retired — is never dropped.
	claims := currentPrincipalClaims(ownerUser, mdb.Spec.Grants, users)

	// Rotation targets the ledger still records as pending but the Secrets
	// no longer name are dropped now, before this reconcile's write-ahead
	// overwrites those records — see dropStaleRotationTargets.
	if res, done, err := r.dropStaleRotationTargets(ctx, sqlCtx, db, &mdb, &fg, reserved, claims, ownerUser, users, prior); done {
		return res, err
	}

	// Every adoption gate runs before anything is written ahead. A record
	// may name user@host only if that exact account was verified absent
	// here or was already attributed to this CR — so a refusal, or a query
	// that fails, leaves no speculative record behind for a later reconcile
	// to trust.
	verified, err := preflightAdoption(sqlCtx, db, &mdb, ownerUser, ownerHosts, users, prior)
	if err != nil {
		if mode == fullPathInconclusive && transientSQLError(err) {
			return waitInstead(err.Error())
		}
		return r.applyFailed(ctx, &mdb, &fg, err)
	}

	// The single write-ahead stamp: DatabaseCreated, the owner record and
	// the users[] ledger are committed after the preflight and before any
	// SQL executes, so a partially-applied CR still knows what it may have
	// touched when deletionPolicy: Delete needs to clean up. During a
	// username rotation the previous name stays recorded until its account
	// is actually dropped; the new one is recorded as pending, each with
	// its own hosts.
	writeAhead := func(st *v1beta1.MysqlDatabaseStatus) {
		st.Phase = v1beta1.MysqlDatabasePhaseApplying
		st.ObservedGeneration = mdb.Generation
		st.DatabaseCreated = true
		if !verified.dbExists {
			// The schema the recorded time described is gone (dropped
			// by hand, or a restore of a dump without it): the time is
			// unknown until this apply re-creates it.
			st.DatabaseCreatedTime = nil
		}
		materializeLegacyPendingHosts(st)
		withdrawRemovedLedgerEntries(st, &mdb.Spec, verified)
		carried := replacedPendingHosts(st, ownerUser, users)
		stampOwnerWriteAhead(st, ownerUser, ownerHosts, carried)
		stampUsersWriteAhead(st, users, carried)
		st.Message = fmt.Sprintf("applying database %s on site %s", mdb.Spec.DatabaseName, fg.Status.ActiveSite)
		setCondition(&st.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionReady,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: mdb.Generation,
			LastTransitionTime: metav1.Now(),
			Reason:             v1beta1.ReasonApplying,
			Message:            st.Message,
		})
	}
	// An inconclusive verification re-applies a tenant whose records
	// already cover every account and the schema the apply touches. When
	// the preflight found every one of them present and the stamp would
	// change only how the tenant is presented (phase, message,
	// observedGeneration, the Ready condition), it is skipped so the
	// tenant stays Ready through the re-apply. Crash safety: the receipt
	// has not advanced, so a crash mid-apply is verified again on the next
	// reconcile. Any record change is stamped ahead, as always. A recorded
	// account the preflight proved absent (or a missing schema) is not
	// presentation: the apply is about to create it, and a transient
	// failure before it does must withdraw the record (withdrawUnexecuted)
	// rather than leave the status attributing an account that does not
	// exist. Such a tenant takes the ordinary stamp; Applying is honest
	// then, because something is missing.
	writeAheadSkipped := false
	if mode == fullPathInconclusive && verified.dbExists && len(verified.absent) == 0 {
		probe := mdb.Status.DeepCopy()
		writeAhead(probe)
		writeAheadSkipped = writeAheadIsPresentationOnly(&mdb.Status, probe)
	}
	if !writeAheadSkipped {
		if err := r.stampStatus(ctx, &mdb, writeAhead); err != nil {
			return ctrl.Result{}, err
		}
	}
	// Mirror the stamp's withdrawal into the snapshot: the removal path
	// below drops what prior.appliedUsers names, and a record the stamp
	// just retracted must not be one of them.
	withdrawRemovedLedgerEntries(prior, &mdb.Spec, verified)

	appliedGrants, progress, err := applyDatabase(sqlCtx, db, &mdb, ownerUser, ownerPass, ownerHosts, users, prior, verified.dbExists)
	if err != nil && writeAheadSkipped && transientSQLError(err) {
		// The status still says Ready and records nothing new: wait for
		// the primary under the verification bound.
		return waitInstead(err.Error())
	}
	if err != nil {
		// Records written ahead for a principal none of whose statements
		// executed describe nothing this CR touched: withdraw them, or the
		// next reconcile would trust them to adopt (or Delete to drop) an
		// account created in the meantime by someone else. The withdrawal
		// rides the same status patch as the Pending/Failed phase; if that
		// patch fails the error requeues the reconcile, which re-verifies
		// before trusting anything (see the known gaps for the window).
		return r.applyFailed(ctx, &mdb, &fg, err, func(st *v1beta1.MysqlDatabaseStatus) {
			withdrawUnexecuted(st, prior, progress, verified, users)
		}, recordSchemaCreated(progress))
	}
	// A schema this apply created is recorded at once: the retirement
	// steps below can end the reconcile before the Ready stamp, and the
	// next apply finds the schema in place and could no longer date it.
	if progress.schemaCreatedAt != nil {
		if err := r.stampStatus(ctx, &mdb, recordSchemaCreated(progress)); err != nil {
			return ctrl.Result{}, err
		}
	}

	// A rotated owner username means the previously-recorded account is
	// obsolete desired state. The drop happens now — after the new owner is
	// created, granted, and applied — so rotation is create-before-drop: a
	// failure mid-handover leaves both accounts alive and retried, never a
	// window in which the tenant has no owner at all. status kept the old
	// name through the apply, so a transient failure here retries rather
	// than leaking the account. It loses its rights on this database first
	// (even when the drop is vetoed), and it is dropped only on the hosts
	// recorded for that name.
	if prev := prior.OwnerUser; prev != "" && prev != ownerUser {
		if c, ok := claims[prev]; ok && c.managed {
			logger.V(1).Info("previous owner user is now declared by this MysqlDatabase; not dropping",
				"previousOwner", prev, "claimedBy", c.surface)
		} else if res, done, err := r.retirePrincipal(ctx, sqlCtx, db, &mdb, &fg, reserved, claims, retirement{
			kind:     principalKindOwner,
			username: prev,
			hosts:    recordedOwnerHosts(prior),
			revoke:   true,
			why:      fmt.Sprintf("during rotation to %q", ownerUser),
			what:     "previous owner user",
			dropped: func() {
				r.Recorder.Eventf(&mdb, corev1.EventTypeNormal, v1beta1.EventOwnerUserRotated,
					"created and granted new owner user %q, then dropped previous owner user %q", ownerUser, prev)
			},
		}); done {
			return res, err
		}
	}

	// Rotated users[] entries follow the owner's create-before-drop
	// contract: every name the ledger records for the entry other than the
	// current one is obsolete desired state — unless a current surface of
	// this CR declares it, it became reserved, or a sibling claims it.
	for _, u := range users {
		prevState := findAppliedUserIn(prior.AppliedUsers, u.entry.SecretName)
		if prevState == nil {
			continue
		}
		for _, prev := range ledgerUsernames(*prevState) {
			if prev == u.username {
				continue
			}
			if c, ok := claims[prev]; ok && c.managed {
				// Another current surface took the name this entry
				// rotated away from; applyDatabase just re-applied it
				// there. Dropping it would destroy live desired state.
				logger.V(1).Info("previous users[] principal is now claimed by another entry; not dropping",
					"previousUsername", prev, "fromSecret", u.entry.SecretName, "toSecret", c.surface)
				continue
			}
			secretName, current := u.entry.SecretName, u.username
			prevName := prev
			if res, done, err := r.retirePrincipal(ctx, sqlCtx, db, &mdb, &fg, reserved, claims, retirement{
				kind:     principalKindUser,
				username: prev,
				hosts:    ledgerHostsForName(*prevState, prev),
				revoke:   true,
				why:      fmt.Sprintf("during rotation of spec.users[] entry %q to %q", secretName, current),
				what:     "previous users[] principal",
				dropped: func() {
					r.Recorder.Eventf(&mdb, corev1.EventTypeNormal, v1beta1.EventUserRotated,
						"created and granted users[] principal %q (secret %q), then dropped previous principal %q",
						current, secretName, prevName)
				},
			}); done {
				return res, err
			}
		}
	}

	// Ledger entries whose secretName has left spec.users[] are removed
	// from MySQL: users[] is desired state on the way out as well as on the
	// way in — no surveyed operator drops list-removed users, and that
	// orphaning is exactly wrong for a per-tenant support credential. The
	// revoke always runs (a vetoed drop must still lose its rights on this
	// database); the drop itself is vetted like every other drop. The
	// ledger record — not the Secret, which may already be gone — is what
	// names the account.
	for i := range prior.AppliedUsers {
		state := prior.AppliedUsers[i]
		if specHasUserSecret(&mdb.Spec, state.SecretName) {
			continue
		}
		for _, name := range ledgerUsernames(state) {
			hosts := ledgerHostsForName(state, name)
			if c, claimed := claims[name]; claimed {
				// The entry left spec but its account did not: a current
				// surface declares the same username (a Secret rename, or a
				// move to the owner or to grants[]). applyDatabase re-applied
				// it there, so neither the revoke nor the drop may run on
				// the accounts that surface manages. Surface the handover so
				// an operator can see why no UserRemoved fired.
				if c.managed {
					hosts = nil
				} else {
					hosts = withoutHost(hosts, tenantUserHost)
				}
				if len(hosts) == 0 {
					r.Recorder.Eventf(&mdb, corev1.EventTypeNormal, v1beta1.EventUserTransferred,
						"spec.users[] entry %q was removed but principal %q is now declared by %s; kept the account",
						state.SecretName, name, c.surface)
					continue
				}
			}
			secretName, removed := state.SecretName, name
			if res, done, err := r.retirePrincipal(ctx, sqlCtx, db, &mdb, &fg, reserved, claims, retirement{
				kind:     principalKindUser,
				username: name,
				hosts:    hosts,
				revoke:   true,
				why:      fmt.Sprintf("after removal of spec.users[] entry %q", secretName),
				what:     "removed users[] principal",
				dropped: func() {
					r.Recorder.Eventf(&mdb, corev1.EventTypeNormal, v1beta1.EventUserRemoved,
						"spec.users[] entry %q was removed: revoked and dropped principal %q", secretName, removed)
				},
			}); done {
				return res, err
			}
		}
	}

	// Hosts no longer declared for a principal that stays: every host any
	// pre-reconcile record attributes to the current owner or users[]
	// username (its settled hosts, an in-flight rotation target's hosts, or
	// a record transferred from another surface) but the spec no longer
	// lists is obsolete desired state, dropped on exactly those hosts —
	// otherwise the Ready stamp would settle the record and orphan them.
	if res, done, err := r.dropUndeclaredHosts(ctx, sqlCtx, db, &mdb, &fg, reserved, principalKindOwner, ownerUser, ownerHosts, prior, func(removed []string) {
		r.Recorder.Eventf(&mdb, corev1.EventTypeNormal, v1beta1.EventOwnerHostsRemoved,
			"dropped owner user %q on hosts no longer declared: %s", ownerUser, strings.Join(removed, ", "))
	}); done {
		return res, err
	}
	for _, u := range users {
		if res, done, err := r.dropUndeclaredHosts(ctx, sqlCtx, db, &mdb, &fg, reserved, principalKindUser, u.username, u.hosts, prior, func(removed []string) {
			r.Recorder.Eventf(&mdb, corev1.EventTypeNormal, v1beta1.EventUserHostsRemoved,
				"dropped users[] principal %q (secret %q) on hosts no longer declared: %s",
				u.username, u.entry.SecretName, strings.Join(removed, ", "))
		}); done {
			return res, err
		}
	}

	// The receipt advances only when the session that executed this
	// reconcile still answers as the authority's server and the group's
	// authority has not moved meanwhile. Otherwise the tenant is stamped
	// Ready without a receipt and the next reconcile verifies it: a moved
	// authority wakes it through the group watch, and a failed read (the
	// end server_uuid, the group re-read) is retried by the requeue below,
	// since nothing else would wake a Ready tenant.
	advance := false
	if bound {
		endUUID, err := readTenantServerUUID(sqlCtx, db)
		var fresh v1beta1.MysqlFailoverGroup
		if err == nil && endUUID == authority.serverUUID && r.Get(ctx, fgKey, &fresh) == nil {
			fa := computeTenantAuthority(&fresh, r.now())
			advance = fa.settled && fa.epoch == authority.epoch
		}
	}
	stampedAt := metav1.NewTime(r.now())

	message := fmt.Sprintf("database %s ready on site %s", mdb.Spec.DatabaseName, fg.Status.ActiveSite)
	if err := r.stampStatus(ctx, &mdb, func(st *v1beta1.MysqlDatabaseStatus) {
		st.Phase = v1beta1.MysqlDatabasePhaseReady
		st.ObservedGeneration = mdb.Generation
		stampReadyRecords(st, ownerUser, ownerHosts, appliedGrants, readyAppliedUsers(users))
		st.ActiveSite = fg.Status.ActiveSite
		st.LastAppliedHash = currentHash
		if advance {
			st.VerifiedEpoch = authority.epoch
			st.VerifiedTime = &stampedAt
		} else {
			st.VerifiedEpoch = ""
			st.VerifiedTime = nil
		}
		st.Message = message
		setCondition(&st.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionReady,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: mdb.Generation,
			LastTransitionTime: metav1.Now(),
			Reason:             v1beta1.ReasonDatabaseReconciled,
			Message:            message,
		})
	}); err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("reconciled tenant database",
		"database", mdb.Spec.DatabaseName, "group", fg.Name, "site", fg.Status.ActiveSite)
	st := r.state()
	// A proven drift is announced by the apply that repaired it, once: in
	// this reconcile when it was entered from the drift verdict, or in a
	// later one when the first repair attempt hit weather.
	findings, repaired := st.books.announceDrift(fg.UID, authority.epoch, mdb.UID)
	if !repaired && mode == fullPathDrift {
		findings, repaired = verifyFindings, true
	}
	if repaired {
		r.eventTenantRepairedAfterFailover(&mdb, fg.Status.ActiveSite, findings)
	}
	if bound && !advance {
		// Applied but not bound to the authority: no receipt. The next
		// reconcile is a verification (the inputs hash matches, the
		// receipt is stale), which resolves the tenant's sweep entry; until
		// then it stays unverified. Back off like any verification wait.
		return ctrl.Result{RequeueAfter: st.clock.nextWait(mdb.UID)}, nil
	}
	st.clock.clearWait(mdb.UID)
	// The receipt for the epoch is stamped: the tenant's outcome on it is
	// final whatever the mode, also for an ordinary apply (a spec or
	// Secret change) that a cohort List from before its departure may have
	// put back into the sweep.
	switch {
	case !bound:
	case repaired:
		st.books.resolve(logger, fg.UID, authority.epoch, mdb.UID, sweepRepaired)
	case mode == fullPathInconclusive:
		st.books.resolve(logger, fg.UID, authority.epoch, mdb.UID, sweepInconclusive)
	default:
		st.books.resolve(logger, fg.UID, authority.epoch, mdb.UID, sweepApplied)
	}
	return ctrl.Result{}, nil
}

// applyFailed maps an adoption refusal or apply error to the CR's phase:
// the refusals and GrantUserMissing are verdicts about the CR, connectivity
// and read-only errors are weather (Pending), anything else is a MySQL
// verdict about the CR's own statements. also mutates status in the same
// patch that records the phase.
func (r *MysqlDatabaseReconciler) applyFailed(ctx context.Context, mdb *v1beta1.MysqlDatabase, fg *v1beta1.MysqlFailoverGroup, err error, also ...func(*v1beta1.MysqlDatabaseStatus)) (ctrl.Result, error) {
	var preExists *errDatabasePreExists
	if errors.As(err, &preExists) {
		return r.fail(ctx, mdb, v1beta1.ReasonDatabasePreExists, err.Error(), also...)
	}
	var preUser *errPreExistingOwnerUser
	if errors.As(err, &preUser) {
		return r.fail(ctx, mdb, v1beta1.ReasonPreExistingOwnerUser, err.Error(), also...)
	}
	var preTenantUser *errPreExistingUser
	if errors.As(err, &preTenantUser) {
		return r.fail(ctx, mdb, v1beta1.ReasonPreExistingUser, err.Error(), also...)
	}
	var missing *errGrantUserMissing
	if errors.As(err, &missing) {
		return r.fail(ctx, mdb, v1beta1.ReasonGrantUserMissing, err.Error(), also...)
	}
	if transientSQLError(err) {
		log.FromContext(ctx).WithValues("mysqldatabase", client.ObjectKeyFromObject(mdb)).V(1).Info("transient MySQL error, staying pending", "error", err)
		return r.pending(ctx, mdb, v1beta1.ReasonPrimaryUnavailable,
			fmt.Sprintf("transient MySQL error on group %q: %v", fg.Name, err), also...)
	}
	return r.fail(ctx, mdb, v1beta1.ReasonMySQLError, err.Error(), also...)
}

// reconcileDelete releases the finalizer, dropping MySQL state only under an
// explicit deletionPolicy: Delete.
func (r *MysqlDatabaseReconciler) reconcileDelete(ctx context.Context, mdb *v1beta1.MysqlDatabase) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(mdb, v1beta1.MysqlDatabaseFinalizer) {
		return ctrl.Result{}, nil
	}

	// Retain is the default, and the default is the whole point: a CR
	// garbage-collected by a GitOps prune, a namespace delete or a bad
	// selector must not take a live tenant database with it.
	if mdb.Spec.EffectiveDeletionPolicy() == v1beta1.DeletionPolicyRetain {
		r.Recorder.Eventf(mdb, corev1.EventTypeNormal, v1beta1.EventDatabaseRetained,
			"deletionPolicy=Retain: database %q and user %q left untouched in MySQL",
			mdb.Spec.DatabaseName, mdb.Status.OwnerUser)
		return ctrl.Result{}, r.removeFinalizer(ctx, mdb)
	}

	// DatabaseCreated is the write-ahead record from the apply path: it is
	// stamped once the adoption preflight passed, before the first statement
	// executes, and withdrawn again when MySQL refused every schema
	// statement. A CR without it (invalid spec, reserved owner, ownership
	// conflict, unreachable primary, a refused adoption — all fail before
	// SQL) has nothing of its own in MySQL, and must not drop a database
	// that some other CR or system created under the same name.
	if !mdb.Status.DatabaseCreated {
		r.Recorder.Eventf(mdb, corev1.EventTypeNormal, v1beta1.EventDatabaseDropSkipped,
			"deletionPolicy=Delete: this CR never applied any DDL for database %q; nothing to drop", mdb.Spec.DatabaseName)
		return ctrl.Result{}, r.removeFinalizer(ctx, mdb)
	}

	logger := log.FromContext(ctx)

	if mdb.Status.Phase != v1beta1.MysqlDatabasePhaseDeleting {
		if err := r.stampStatus(ctx, mdb, func(st *v1beta1.MysqlDatabaseStatus) {
			st.Phase = v1beta1.MysqlDatabasePhaseDeleting
			st.Message = fmt.Sprintf("dropping database %s", mdb.Spec.DatabaseName)
			setCondition(&st.Conditions, metav1.Condition{
				Type:               v1beta1.ConditionReady,
				Status:             metav1.ConditionFalse,
				ObservedGeneration: mdb.Generation,
				LastTransitionTime: metav1.Now(),
				Reason:             v1beta1.ReasonDeleting,
				Message:            st.Message,
			})
		}); err != nil {
			return ctrl.Result{}, err
		}
	}

	var fg v1beta1.MysqlFailoverGroup
	fgKey := types.NamespacedName{Namespace: mdb.Namespace, Name: mdb.Spec.FailoverGroupRef.Name}
	if err := r.Get(ctx, fgKey, &fg); err != nil {
		if apierrors.IsNotFound(err) {
			// Nothing to connect to. Mirrors the backup reconciler's
			// ArtifactCleanupSkipped: release rather than wedge the CR.
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventDatabaseCleanupSkipped,
				"MysqlFailoverGroup %q is gone; cannot drop database %q", fgKey.Name, mdb.Spec.DatabaseName)
			return ctrl.Result{}, r.removeFinalizer(ctx, mdb)
		}
		return ctrl.Result{}, fmt.Errorf("get failover group: %w", err)
	}

	if fg.Status.ActiveSite == "" {
		// A requested DROP is not silently skipped. The CR waits. The
		// escape hatch is to patch spec.deletionPolicy to Retain, which
		// is a deliberate human decision rather than a default.
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventDatabaseDropDeferred,
			"group %q has no active site; deferring DROP of database %q", fg.Name, mdb.Spec.DatabaseName)
		return ctrl.Result{RequeueAfter: pendingRequeueDelay()}, nil
	}

	// The apply path backs off while the primary is fenced; injecting a
	// DROP DATABASE into an in-place restore or a planned failover's drain
	// window would be strictly worse than injecting a CREATE.
	if _, msg, fenced := groupFenced(&fg); fenced {
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventDatabaseDropDeferred,
			"%s; deferring DROP of database %q", msg, mdb.Spec.DatabaseName)
		return ctrl.Result{RequeueAfter: pendingRequeueDelay()}, nil
	}

	// The apply path refuses to drop an owner that has since become a
	// group-level principal; the delete path must refuse identically, or a
	// group credential created after the CR's last apply would be dropped
	// when the CR goes away. Same fail-closed contract as the apply path:
	// an unreadable group Secret defers the DROP rather than proceeding on
	// a partial reserved set.
	reserved, err := reservedGroupUsernames(ctx, r.Client, &fg)
	if err != nil {
		if apierrors.IsNotFound(err) {
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventDatabaseDropDeferred,
				"cannot resolve group %q's reserved usernames: %v; deferring DROP of database %q",
				fg.Name, err, mdb.Spec.DatabaseName)
			return ctrl.Result{RequeueAfter: pendingRequeueDelay()}, nil
		}
		return ctrl.Result{}, fmt.Errorf("resolve reserved group usernames: %w", err)
	}

	// Scope the drop to what is exclusively ours. Another live CR declaring
	// the same database (a conflict that predates its own failure, or a
	// mid-migration duplicate) means the schema is not ours to drop; another
	// live CR claiming the same owner principal means the user is not.
	dropDB, dropOwners, err := r.deleteScope(ctx, mdb, reserved)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !dropDB && len(dropOwners) == 0 {
		return ctrl.Result{}, r.removeFinalizer(ctx, mdb)
	}

	// Budget the MySQL work exactly like the apply path.
	sqlCtx, cancel := context.WithTimeout(ctx, mysqlDatabaseReconcileBudget)
	defer cancel()

	db, err := openAdminConnection(sqlCtx, r.Client, &fg, r.dialer())
	if err != nil {
		// Never a hard error: a CR wedged in Deleting with no breadcrumb is
		// worse than one that visibly waits. The DROP is still requested —
		// the CR simply retries on the pending interval.
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventDatabaseDropDeferred,
			"cannot reach the primary of group %q: %v; deferring DROP of database %q",
			fg.Name, err, mdb.Spec.DatabaseName)
		if serr := r.stampStatus(ctx, mdb, func(st *v1beta1.MysqlDatabaseStatus) {
			st.Message = fmt.Sprintf("dropping database %s: waiting for the primary of group %q to become reachable", mdb.Spec.DatabaseName, fg.Name)
		}); serr != nil {
			return ctrl.Result{}, serr
		}
		return ctrl.Result{RequeueAfter: pendingRequeueDelay()}, nil
	}
	defer db.Close()

	if dropDB {
		r.repairTenantRestrictions(sqlCtx, db, mdb)
	}
	if err := dropDatabase(sqlCtx, db, mdb, dropDB, dropOwners); err != nil {
		if transientSQLError(err) {
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventDatabaseDropDeferred,
				"transient MySQL error dropping database %q on group %q: %v; retrying", mdb.Spec.DatabaseName, fg.Name, err)
			if serr := r.stampStatus(ctx, mdb, func(st *v1beta1.MysqlDatabaseStatus) {
				st.Message = fmt.Sprintf("dropping database %s: transient MySQL error, retrying", mdb.Spec.DatabaseName)
			}); serr != nil {
				return ctrl.Result{}, serr
			}
			return ctrl.Result{RequeueAfter: pendingRequeueDelay()}, nil
		}
		return ctrl.Result{}, fmt.Errorf("drop tenant database: %w", err)
	}

	// The DROP went to the primary we snapshotted. If the group moved or
	// became fenced while we were executing, the statement may have hit a
	// stale primary: keep the finalizer and re-verify instead of finalizing
	// on an assumption. (DDL replicates, so an intact group converges; the
	// recheck catches the failover-mid-DROP race, not normal replication.)
	var refreshed v1beta1.MysqlFailoverGroup
	if err := r.Get(ctx, fgKey, &refreshed); err != nil {
		if apierrors.IsNotFound(err) {
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventDatabaseCleanupSkipped,
				"MysqlFailoverGroup %q disappeared during the DROP of database %q; releasing the finalizer",
				fgKey.Name, mdb.Spec.DatabaseName)
			return ctrl.Result{}, r.removeFinalizer(ctx, mdb)
		}
		return ctrl.Result{}, fmt.Errorf("re-get failover group after drop: %w", err)
	}
	if refreshed.Status.ActiveSite != fg.Status.ActiveSite {
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventDatabaseDropDeferred,
			"group %q's active site moved from %s to %s during the DROP; re-verifying before releasing the finalizer",
			fg.Name, fg.Status.ActiveSite, refreshed.Status.ActiveSite)
		return ctrl.Result{RequeueAfter: pendingRequeueDelay()}, nil
	}

	switch {
	case dropDB && len(dropOwners) > 0:
		r.Recorder.Eventf(mdb, corev1.EventTypeNormal, v1beta1.EventDatabaseDropped,
			"deletionPolicy=Delete: dropped database %q and user(s) %q on site %s",
			mdb.Spec.DatabaseName, strings.Join(principalNames(dropOwners), ", "), fg.Status.ActiveSite)
	case dropDB:
		r.Recorder.Eventf(mdb, corev1.EventTypeNormal, v1beta1.EventDatabaseDropped,
			"deletionPolicy=Delete: dropped database %q on site %s (owner user left untouched)",
			mdb.Spec.DatabaseName, fg.Status.ActiveSite)
	default:
		r.Recorder.Eventf(mdb, corev1.EventTypeNormal, v1beta1.EventDatabaseDropped,
			"deletionPolicy=Delete: dropped user(s) %q on site %s (database left untouched)",
			strings.Join(principalNames(dropOwners), ", "), fg.Status.ActiveSite)
	}
	logger.Info("dropped tenant database", "database", mdb.Spec.DatabaseName, "group", fg.Name)

	return ctrl.Result{}, r.removeFinalizer(ctx, mdb)
}

// deleteScope decides which MySQL objects the deleting CR may remove: the
// database (unless another live CR on the same group still declares it), the
// owner user(s), and the spec.users[] principals recorded in the
// status.appliedUsers ledger — each unless the username is reserved, this or
// another live CR lists the user in spec.grants[], or another live CR shares
// the Secret or the username. It returns the usernames that may be dropped; the
// owner is plural on purpose: a rotation that crashed after creating the new
// account but before status caught up leaves the new username in the
// status.pendingOwnerUser write-ahead record, and Delete must clean up both
// or leak a privileged user. The Secret itself is deliberately NOT a source
// of drop candidates: it names whatever the caller wrote last, which after a
// refused rotation (PreExistingOwnerUser) is a foreign account.
// CRs that are themselves being deleted don't count as claims — of two CRs
// deleted together, the first to reconcile drops, and the second's
// statements are IF EXISTS no-ops.
func (r *MysqlDatabaseReconciler) deleteScope(ctx context.Context, mdb *v1beta1.MysqlDatabase, reserved map[string]bool) (dropDB bool, dropOwners []managedPrincipal, err error) {
	dropDB = true

	// Candidate owner usernames: the recorded one and the rotation
	// write-ahead record. Both are stamped before the SQL that creates the
	// account they name, so together they cover every owner account this
	// CR can have created; nothing else is consulted. Each is dropped on
	// exactly the hosts recorded for that name — not the spec's current
	// hosts, because a host no write-ahead recorded was never created by
	// this CR, and the two names' host lists can differ mid-rotation.
	candidates := []managedPrincipal{}
	if mdb.Status.OwnerUser != "" {
		candidates = append(candidates, managedPrincipal{username: mdb.Status.OwnerUser, hosts: recordedOwnerHosts(&mdb.Status)})
	}
	// The rotation write-ahead record names an account that may exist in
	// MySQL even though status.ownerUser never advanced to it.
	if p := mdb.Status.PendingOwnerUser; p != "" {
		if p == mdb.Status.OwnerUser {
			candidates[0].hosts = unionHosts(candidates[0].hosts, pendingOwnerHosts(&mdb.Status))
		} else {
			candidates = append(candidates, managedPrincipal{username: p, hosts: pendingOwnerHosts(&mdb.Status)})
		}
	}

	// The delete path resolves claims across the whole group: it runs once
	// per deletion, so a group-indexed List costs O(group) only then.
	// Siblings are visited in rank order so the events name the same
	// claimant whatever order the cache lists them in.
	var list v1beta1.MysqlDatabaseList
	if err := r.List(ctx, &list, client.InNamespace(mdb.Namespace),
		client.MatchingFields{mdbFailoverGroupRefIndex: mdb.Spec.FailoverGroupRef.Name}); err != nil {
		return false, nil, fmt.Errorf("list mysqldatabases for delete guard: %w", err)
	}
	siblings := make([]*v1beta1.MysqlDatabase, 0, len(list.Items))
	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == mdb.Name || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != mdb.Spec.FailoverGroupRef.Name {
			continue
		}
		siblings = append(siblings, other)
		if other.Spec.DatabaseName == mdb.Spec.DatabaseName {
			dropDB = false
		}
	}
	sortByRank(siblings)
	if !dropDB {
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventDatabaseDropRefused,
			"another MysqlDatabase still declares database %q; not dropping it", mdb.Spec.DatabaseName)
	}

	// The deleting CR's own spec.grants[] is a claim too. A grants[] entry
	// declares a shared principal this CRD did not create and manages
	// exactly username@'%', so a recorded name that has since moved onto
	// this CR's grants[] keeps that account — the same vetting
	// retirePrincipal applies on the apply path, and what dropDatabase's
	// never-drop-a-grants[]-user contract means. Hosts other than '%' are
	// still this CR's to drop: grants[] never touches them.
	ownGrants := make(map[string]bool, len(mdb.Spec.Grants))
	for _, g := range mdb.Spec.Grants {
		ownGrants[g.Username] = true
	}
	keepOwnGrantAccount := func(username string, hosts []string) ([]string, bool) {
		if !ownGrants[username] {
			return hosts, true
		}
		hosts = withoutHost(hosts, tenantUserHost)
		return hosts, len(hosts) > 0
	}

	for _, c := range candidates {
		candidate := c.username
		hosts, keep := keepOwnGrantAccount(candidate, c.hosts)
		if !keep {
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventOwnerUserDropSkipped,
				"owner user %q is declared in this MysqlDatabase's spec.grants[]; not dropping it", candidate)
			continue
		}
		c.hosts = hosts
		if reserved[candidate] {
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventOwnerUserReservedSkipped,
				"owner user %q is a group-level principal of %q; not dropping it", candidate, mdb.Spec.FailoverGroupRef.Name)
			continue
		}
		if referrer, claimed := siblingGrantsClaimIn(siblings, mdb.Name, mdb.Spec.FailoverGroupRef.Name, candidate); claimed {
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventOwnerUserDropSkipped,
				"owner user %q is listed in MysqlDatabase %q's spec.grants[]; not dropping it", candidate, referrer)
			continue
		}
		// A sibling's recorded owner, pending owner or users[] ledger name.
		// A sibling whose owner Secret merely names the account (shared or
		// resolving to the same username) without a record does not keep it:
		// that sibling could never adopt an account it did not record
		// (PreExistingOwnerUser), so keeping the account would only strand
		// it and park the sibling. Dropped, the name is free for the sibling
		// to create.
		if referrer, how, claimed := siblingPrincipalClaimIn(siblings, mdb.Name, mdb.Spec.FailoverGroupRef.Name, candidate); claimed {
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventOwnerUserDropSkipped,
				"owner user %q is still claimed by MysqlDatabase %q (%s); not dropping it", candidate, referrer, how)
			continue
		}
		dropOwners = append(dropOwners, c)
	}

	// users[] ledger candidates: every account a users[] entry recorded —
	// including a pending rotation target that never became current —
	// vetted through the same reserved and sibling-claim gates. The ledger
	// is the authority; the entries' Secrets may be long gone. A username
	// already on the list (the owner's, or another ledger record's) has
	// this record's hosts merged into it: the accounts differ by host, and
	// a drop that only covered the first candidate's hosts would orphan
	// the rest.
	dropped := make(map[string]int, len(dropOwners))
	for i, c := range dropOwners {
		dropped[c.username] = i
	}
	for _, state := range mdb.Status.AppliedUsers {
		for _, name := range ledgerUsernames(state) {
			hosts, keep := keepOwnGrantAccount(name, ledgerHostsForName(state, name))
			if !keep {
				r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventUserDropSkipped,
					"users[] principal %q is declared in this MysqlDatabase's spec.grants[]; not dropping it", name)
				continue
			}
			if i, ok := dropped[name]; ok {
				dropOwners[i].hosts = unionHosts(dropOwners[i].hosts, hosts)
				continue
			}
			if reserved[name] {
				r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventUserReservedSkipped,
					"users[] principal %q is a group-level principal of %q; not dropping it", name, mdb.Spec.FailoverGroupRef.Name)
				continue
			}
			if referrer, how, claimed := siblingPrincipalClaimIn(siblings, mdb.Name, mdb.Spec.FailoverGroupRef.Name, name); claimed {
				r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventUserDropSkipped,
					"users[] principal %q is still claimed by MysqlDatabase %q (%s); not dropping it", name, referrer, how)
				continue
			}
			dropped[name] = len(dropOwners)
			dropOwners = append(dropOwners, managedPrincipal{username: name, hosts: hosts})
		}
	}
	return dropDB, dropOwners, nil
}

// siblingGrantsClaimIn reports whether any live CR on groupName — other than
// selfName, and excluding CRs being deleted — lists username in
// spec.grants[], returning the first referrer's name.
func siblingGrantsClaimIn(list []*v1beta1.MysqlDatabase, selfName, groupName, username string) (string, bool) {
	for _, other := range list {
		if other.Name == selfName || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != groupName {
			continue
		}
		for _, g := range other.Spec.Grants {
			if g.Username == username {
				return other.Name, true
			}
		}
	}
	return "", false
}

// ownerUsernameFromSecret resolves the username a MysqlDatabase's owner
// Secret currently names. NotFound and read errors are returned to the
// caller — arbitration treats them differently than a resolved name.
func (r *MysqlDatabaseReconciler) ownerUsernameFromSecret(ctx context.Context, mdb *v1beta1.MysqlDatabase) (string, error) {
	var secret corev1.Secret
	if err := r.Get(ctx, types.NamespacedName{Namespace: mdb.Namespace, Name: mdb.Spec.Owner.SecretName}, &secret); err != nil {
		return "", err
	}
	return string(secret.Data["username"]), nil
}

// mdbOutranks reports whether a wins an ownership conflict against b: the
// older CR wins, name as the deterministic tie-break. Both sides compute the
// same answer, so exactly one CR of a conflicting pair goes Failed.
func mdbOutranks(a, b *v1beta1.MysqlDatabase) bool {
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

// ownershipVerdict is the result of ownershipConflict: no reason is no
// conflict; failReason is a terminal conflict the CR must report (a
// Warning Event and Failed); pendingReason is an arbitration that cannot
// complete yet (a higher-ranked peer whose Secret is absent) and must wait
// rather than guess. The two reasons are separate fields so each reaches
// only its own writer.
type ownershipVerdict struct {
	failReason, pendingReason, message string
	// siblingRecord marks a conflict with a name a sibling has recorded in
	// its status. Two CRs can block each other this way (each waiting on
	// the other's abandoned rotation target), so the caller still lets this
	// CR retire its own abandoned targets before it reports the conflict.
	siblingRecord bool
	// contested marks no conflict for this CR, but a lower-ranked sibling
	// has recorded this CR's owner name too. That sibling yields, but it
	// may have applied its own password last, so this CR must re-apply
	// rather than trust its hash.
	contested bool
}

// ownershipConflict reports whether a live MysqlDatabase on the same group
// already claims this CR's database name or owner principal.
//
// A name a sibling has recorded in its status — as its owner, its pending
// rotation target, or a users[] ledger entry — is a persisted claim, and the
// first persisted claim wins whatever the two CRs' ages: until this CR has
// recorded the owner name itself, any sibling's record of it is a conflict.
// This is the users[] claim guard's rule applied to the owner. Without it a
// sibling that stamped its write-ahead record and has not created the
// account yet, or that is mid-rotation to the name, would see this CR create
// the account, adopt it as its own, and the two would take turns resetting
// its password.
//
// When both CRs have recorded the name, age decides (the older CR wins).
// When neither has, age decides too: a higher-ranked peer that shares this
// CR's owner Secret, or whose owner Secret resolves to the same username,
// wins. The peer's Secret is read only when the peer has no recorded owner:
// status alone has a blind spot for peers that have not reconciled yet, and
// arbitration must not depend on whether the other CR happened to run
// first. When the peer's Secret cannot be read, the verdict is pending —
// failing open here would let two CRs share one MySQL account until the
// peer's first reconcile. A peer's Secret, shared or not, does not outrank a
// name this CR has already recorded: the peer would only hit
// PreExistingOwnerUser on the account, and failing this CR over a
// newcomer's intention would park a working tenant.
//
// The verdict does not depend on the order the cache lists CRs in: siblings
// are visited by rank, and every definite conflict is looked for before a
// pending verdict is returned, so one sibling's missing Secret cannot hide
// another sibling's recorded claim.
func (r *MysqlDatabaseReconciler) ownershipConflict(ctx context.Context, mdb *v1beta1.MysqlDatabase, ownerUser string) (ownershipVerdict, error) {
	group := mdb.Spec.FailoverGroupRef.Name
	selfRecorded := ownNameRecorded(&mdb.Status, ownerUser)
	// Only a sibling sharing the database name, the owner Secret or a
	// record of the owner name can trip the first pass; the second pass
	// (intentions) judges the siblings without a recorded owner.
	//
	// A CR that has recorded its owner (every tenant of a sweep) needs
	// only the first pass, served from three exact-match index lookups.
	// One that has not runs both passes, and both must read one view of
	// the group: from two Lists, a sibling whose write-ahead record lands
	// (or is withdrawn) between them moves from one class to the other and
	// is missed by both passes. So it reads the group's tenants once and
	// splits them with the predicates the indexes express. That costs one
	// group List per reconcile of a new or failing tenant (what every
	// reconcile cost before the indexes).
	var siblings, unrecorded []*v1beta1.MysqlDatabase
	if selfRecorded {
		var err error
		siblings, err = r.lookupSiblings(ctx, mdb,
			mdbIndexLookup{mdbGroupDatabaseNameIndex, mdbIndexKey(group, mdb.Spec.DatabaseName)},
			mdbIndexLookup{mdbGroupOwnerSecretIndex, mdbIndexKey(group, mdb.Spec.Owner.SecretName)},
			recordedClaimLookup(group, ownerUser))
		if err != nil {
			return ownershipVerdict{}, fmt.Errorf("conflict check: %w", err)
		}
	} else {
		all, err := r.lookupSiblings(ctx, mdb, mdbIndexLookup{mdbFailoverGroupRefIndex, group})
		if err != nil {
			return ownershipVerdict{}, fmt.Errorf("conflict check: %w", err)
		}
		for _, other := range all {
			if other.Spec.DatabaseName == mdb.Spec.DatabaseName || other.Spec.Owner.SecretName == mdb.Spec.Owner.SecretName ||
				slices.Contains(recordedUsernames(&other.Status), ownerUser) {
				siblings = append(siblings, other)
			}
			if other.Status.OwnerUser == "" {
				unrecorded = append(unrecorded, other)
			}
		}
	}

	contested := false
	for _, other := range siblings {
		outranked := mdbOutranks(other, mdb)
		if outranked && other.Spec.DatabaseName == mdb.Spec.DatabaseName {
			return ownershipVerdict{failReason: v1beta1.ReasonDatabaseNameConflict, message: fmt.Sprintf(
				"MysqlDatabase %q already declares database %q on group %q; two CRs must not manage one database (deletionPolicy: Delete on either would drop the other's data)",
				other.Name, mdb.Spec.DatabaseName, group)}, nil
		}
		if outranked && !selfRecorded && other.Spec.Owner.SecretName == mdb.Spec.Owner.SecretName {
			return ownershipVerdict{failReason: v1beta1.ReasonOwnerConflict, message: fmt.Sprintf(
				"MysqlDatabase %q already shares owner Secret %q on group %q; each MysqlDatabase must own a distinct user (deleting one CR would drop the other's credential)",
				other.Name, mdb.Spec.Owner.SecretName, group)}, nil
		}
		if how, pendingOnly, claimed := recordedPrincipalClaim(&other.Status, ownerUser); claimed && (!selfRecorded || outranked) {
			message := fmt.Sprintf(
				"MysqlDatabase %q already claims MySQL user %q (%s) on group %q; each MysqlDatabase must own a distinct user (deleting one CR would drop the other's credential)",
				other.Name, ownerUser, how, group)
			if pendingOnly {
				message += fmt.Sprintf("; the claim is %q's write-ahead record of a rotation in progress, and if that rotation is abandoned the record is released and this CR is re-checked", other.Name)
			}
			return ownershipVerdict{failReason: v1beta1.ReasonOwnerConflict, siblingRecord: true, message: message}, nil
		} else if claimed {
			contested = true
		}
	}
	if selfRecorded {
		return ownershipVerdict{contested: contested}, nil
	}

	// Intentions: a higher-ranked peer that has not recorded an owner yet
	// is judged by the username its Secret resolves to.
	var pending ownershipVerdict
	for _, other := range unrecorded {
		if !mdbOutranks(other, mdb) || other.Status.OwnerUser != "" {
			continue
		}
		peerUser, err := r.ownerUsernameFromSecret(ctx, other)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return ownershipVerdict{}, fmt.Errorf("read owner secret of MysqlDatabase %q: %w", other.Name, err)
			}
			if pending.pendingReason == "" {
				pending = ownershipVerdict{pendingReason: v1beta1.ReasonPeerOwnerSecretMissing, message: fmt.Sprintf(
					"higher-ranked MysqlDatabase %q's owner Secret %q cannot be read; deferring until the ownership check against it can be complete",
					other.Name, other.Spec.Owner.SecretName)}
			}
			continue
		}
		if peerUser == ownerUser {
			return ownershipVerdict{failReason: v1beta1.ReasonOwnerConflict, message: fmt.Sprintf(
				"MysqlDatabase %q already owns MySQL user %q on group %q; each MysqlDatabase must own a distinct user (deleting one CR would drop the other's credential)",
				other.Name, ownerUser, group)}, nil
		}
	}
	return pending, nil
}

// findAppliedUser returns a pointer into states for secretName, or nil.
func findAppliedUser(states []v1beta1.MysqlDatabaseUserState, secretName string) *v1beta1.MysqlDatabaseUserState {
	for i := range states {
		if states[i].SecretName == secretName {
			return &states[i]
		}
	}
	return nil
}

// findAppliedUserIn is findAppliedUser over a value slice (the prior
// snapshot), returning a copy so callers cannot mutate the snapshot.
func findAppliedUserIn(states []v1beta1.MysqlDatabaseUserState, secretName string) *v1beta1.MysqlDatabaseUserState {
	for i := range states {
		if states[i].SecretName == secretName {
			s := *states[i].DeepCopy()
			return &s
		}
	}
	return nil
}

// replacedPendingHosts returns, per username, the hosts of pending records
// the write-ahead stamp is about to overwrite. A pending record survives
// dropStaleRotationTargets only when a current surface of this CR declares
// its name, so the receiving surface's stamp unions these hosts in: the
// accounts stay on record — under their new surface — until the post-apply
// cleanup has dropped the hosts that surface does not declare.
func replacedPendingHosts(st *v1beta1.MysqlDatabaseStatus, ownerUser string, users []tenantUserInput) map[string][]string {
	out := map[string][]string{}
	if p := st.PendingOwnerUser; p != "" && st.OwnerUser != "" && st.OwnerUser != ownerUser && p != ownerUser {
		out[p] = unionHosts(out[p], pendingOwnerHosts(st))
	}
	for _, u := range users {
		e := findAppliedUser(st.AppliedUsers, u.entry.SecretName)
		if e == nil {
			continue
		}
		if p := e.PendingUsername; p != "" && e.Username != "" && e.Username != u.username && p != u.username {
			out[p] = unionHosts(out[p], ledgerPendingHosts(*e))
		}
	}
	return out
}

// materializeLegacyPendingHosts pins the hosts of a legacy rotation target —
// a pending name an older operator recorded without pending hosts, which
// borrows the shared ownerHosts/hosts list — to their current value. It must
// run before any mutation of a shared list: growing ownerHosts would
// otherwise silently attribute the new host to the pending name too, and a
// later cleanup would drop a same-named account on that host that this CR
// never created.
func materializeLegacyPendingHosts(st *v1beta1.MysqlDatabaseStatus) {
	if st.PendingOwnerUser != "" && len(st.PendingOwnerHosts) == 0 {
		st.PendingOwnerHosts = unionHosts(nil, pendingOwnerHosts(st))
	}
	for i := range st.AppliedUsers {
		e := &st.AppliedUsers[i]
		if e.PendingUsername != "" && len(e.PendingHosts) == 0 {
			e.PendingHosts = unionHosts(nil, ledgerPendingHosts(*e))
		}
	}
}

// stampOwnerWriteAhead records the owner account(s) this reconcile is about
// to create or re-apply. Hosts are tracked per recorded name: a first apply
// or a re-apply of the recorded owner grows OwnerHosts; a rotation records
// the target in PendingOwnerUser with its own PendingOwnerHosts, grown when
// retrying the same target and replaced when the target changed (the
// previous target was dropped, forgotten, or carried to the surface that now
// declares it). Unions run over the legacy-defaulted helper values so a
// pre-hosts record keeps its implied '%'.
func stampOwnerWriteAhead(st *v1beta1.MysqlDatabaseStatus, ownerUser string, ownerHosts []string, carried map[string][]string) {
	switch {
	case st.OwnerUser == "":
		st.OwnerUser = ownerUser
		st.OwnerHosts = unionHosts(unionHosts(nil, ownerHosts), carried[ownerUser])
	case st.OwnerUser == ownerUser:
		st.OwnerHosts = unionHosts(unionHosts(recordedOwnerHosts(st), ownerHosts), carried[ownerUser])
	case st.PendingOwnerUser == ownerUser:
		st.PendingOwnerHosts = unionHosts(unionHosts(pendingOwnerHosts(st), ownerHosts), carried[ownerUser])
	default:
		st.PendingOwnerUser = ownerUser
		st.PendingOwnerHosts = unionHosts(unionHosts(nil, ownerHosts), carried[ownerUser])
	}
}

// stampUsersWriteAhead is stampOwnerWriteAhead for the users[] ledger: a
// missing entry is appended with its username (the first-apply write-ahead),
// and an entry whose Secret now names a different account records it as
// pendingUsername with its own pendingHosts (the rotation write-ahead).
func stampUsersWriteAhead(st *v1beta1.MysqlDatabaseStatus, users []tenantUserInput, carried map[string][]string) {
	for _, u := range users {
		e := findAppliedUser(st.AppliedUsers, u.entry.SecretName)
		if e == nil {
			st.AppliedUsers = append(st.AppliedUsers, v1beta1.MysqlDatabaseUserState{
				SecretName: u.entry.SecretName,
				Username:   u.username,
				Hosts:      unionHosts(unionHosts(nil, u.hosts), carried[u.username]),
			})
			continue
		}
		switch {
		case e.Username == "":
			e.Username = u.username
			e.Hosts = unionHosts(unionHosts(e.Hosts, u.hosts), carried[u.username])
		case e.Username == u.username:
			e.Hosts = unionHosts(unionHosts(ledgerHosts(*e), u.hosts), carried[u.username])
		case e.PendingUsername == u.username:
			e.PendingHosts = unionHosts(unionHosts(ledgerPendingHosts(*e), u.hosts), carried[u.username])
		default:
			e.PendingUsername = u.username
			e.PendingHosts = unionHosts(unionHosts(nil, u.hosts), carried[u.username])
		}
	}
}

// applyProgress records which principals had at least one statement
// execute (or possibly execute) during applyDatabase.
type applyProgress struct {
	schema bool
	// schemaCreatedAt is set when this apply's CREATE DATABASE IF NOT
	// EXISTS of a schema verified absent returned success: the time it
	// returned, rounded up to a whole second (see schemaCreatedTime). It
	// is a time by which the schema existed. A concurrent creator can win
	// between the check and the statement, which then succeeds without
	// creating anything, so it is not proof that this apply created it.
	schemaCreatedAt *metav1.Time
	owner           bool
	users           map[string]bool // by secretName
}

// schemaCreatedTime is status.databaseCreatedTime for a CREATE DATABASE
// that returned success at now. metav1.Time serializes whole seconds and
// would truncate, so the time is rounded up instead: on the operator's
// clock the recorded time is never before the schema existed. Rounding
// covers the serialization only, not the difference between this clock and
// any other (a backup's start is read on other clocks).
func schemaCreatedTime(now time.Time) *metav1.Time {
	t := now.UTC()
	if r := t.Truncate(time.Second); !r.Equal(t) {
		t = r.Add(time.Second)
	}
	mt := metav1.NewTime(t)
	return &mt
}

// recordSchemaCreated carries an apply's schema creation into status. It
// is applied to every status write after the apply, so a creation survives
// an apply that then failed on a later statement.
func recordSchemaCreated(progress applyProgress) func(*v1beta1.MysqlDatabaseStatus) {
	return func(st *v1beta1.MysqlDatabaseStatus) {
		if progress.schemaCreatedAt != nil {
			st.DatabaseCreatedTime = progress.schemaCreatedAt.DeepCopy()
		}
	}
}

// statementExecuted reports whether a statement that returned err may have
// taken effect. A *mysql.MySQLError is the server's verdict on the
// statement, and MySQL 8 account and schema DDL is atomic, so it did not run;
// a connection, timeout or driver error is ambiguous and must be assumed to
// have run.
func statementExecuted(err error) bool {
	if err == nil {
		return true
	}
	var myErr *mysqldriver.MySQLError
	return !errors.As(err, &myErr)
}

// withdrawUnexecuted narrows the write-ahead records of every principal none
// of whose statements executed. A user@host survives only if the
// pre-reconcile snapshot already attributed it to this CR AND this
// reconcile's preflight did not find it absent: what remains is the part of
// the prior record (plus any record carried over from another surface) that
// may name a live account. Every account that was only verified absent — and
// never created — is withdrawn, including one a previous reconcile recorded
// but never created (its withdrawal patch failed, or it crashed after the
// stamp), so an account someone else creates later is refused rather than
// adopted. Principals that did execute keep their stamp: their accounts may
// exist. The schema record follows the same rule, but only once no account
// record is left for deletion to cover.
func withdrawUnexecuted(st *v1beta1.MysqlDatabaseStatus, prior *v1beta1.MysqlDatabaseStatus, progress applyProgress, verified preflightResult, users []tenantUserInput) {
	materializeLegacyPendingHosts(st)
	keep := func(username string, hosts []string) []string {
		var out []string
		for _, h := range attributedHosts(prior, username, hosts) {
			if !verified.absent[mysqlAccount{user: username, host: h}] {
				out = append(out, h)
			}
		}
		return out
	}
	if !progress.owner {
		if hosts := keep(st.OwnerUser, recordedOwnerHosts(st)); len(hosts) > 0 {
			st.OwnerHosts = hosts
		} else {
			st.OwnerUser, st.OwnerHosts = "", nil
		}
		if hosts := keep(st.PendingOwnerUser, pendingOwnerHosts(st)); len(hosts) > 0 {
			st.PendingOwnerHosts = hosts
		} else {
			st.PendingOwnerUser, st.PendingOwnerHosts = "", nil
		}
	}
	for _, u := range users {
		if progress.users[u.entry.SecretName] {
			continue
		}
		e := findAppliedUser(st.AppliedUsers, u.entry.SecretName)
		if e == nil {
			continue
		}
		if hosts := keep(e.Username, ledgerHosts(*e)); len(hosts) > 0 {
			e.Hosts = hosts
		} else {
			e.Username, e.Hosts = "", nil
		}
		if hosts := keep(e.PendingUsername, ledgerPendingHosts(*e)); len(hosts) > 0 {
			e.PendingHosts = hosts
		} else {
			e.PendingUsername, e.PendingHosts = "", nil
		}
		if e.Username == "" && e.PendingUsername == "" {
			kept := st.AppliedUsers[:0]
			for _, other := range st.AppliedUsers {
				if other.SecretName != u.entry.SecretName {
					kept = append(kept, other)
				}
			}
			st.AppliedUsers = kept
		}
	}
	if !progress.schema {
		st.DatabaseCreated = prior.DatabaseCreated
		// DatabaseCreated also gates every drop on deletion, so it is only
		// withdrawn for a schema verified absent when no account record is
		// left that deletion would still have to clean up.
		if !verified.dbExists && st.OwnerUser == "" && st.PendingOwnerUser == "" && len(st.AppliedUsers) == 0 {
			st.DatabaseCreated = false
		}
	}
}

// attributedHosts filters hosts down to those on which prior attributes
// username to this CR.
func attributedHosts(prior *v1beta1.MysqlDatabaseStatus, username string, hosts []string) []string {
	if username == "" {
		return nil
	}
	own := ownHostsFor(prior, username)
	var out []string
	for _, h := range hosts {
		if slices.Contains(own, h) {
			out = append(out, h)
		}
	}
	return out
}

// ownHostsFor is every host on which any of this CR's records names
// username: the recorded owner, the owner rotation target, and every users[]
// ledger entry's username and rotation target, each with its own hosts.
//
// This is the adoption memory, and it is deliberately per user@host and
// CR-wide. Per host, because a record for username@H1 says nothing about a
// same-named account on H2 that someone else created. CR-wide rather than
// per surface, because the records answer "did this CR create that
// account": a secretName rename, or a name moving between the owner and a
// users[] entry, must transfer the account rather than wedge on a refusal
// for an account this CR itself created.
func ownHostsFor(st *v1beta1.MysqlDatabaseStatus, username string) []string {
	if username == "" {
		return nil
	}
	var out []string
	if st.OwnerUser == username {
		out = unionHosts(out, recordedOwnerHosts(st))
	}
	if st.PendingOwnerUser == username {
		out = unionHosts(out, pendingOwnerHosts(st))
	}
	for _, e := range st.AppliedUsers {
		out = unionHosts(out, ledgerHostsForName(e, username))
	}
	return out
}

// ownAccountAttributed reports whether the pre-reconcile records attribute
// the exact account username@host to this CR.
func ownAccountAttributed(prior *v1beta1.MysqlDatabaseStatus, username, host string) bool {
	return slices.Contains(ownHostsFor(prior, username), host)
}

// ownNameRecorded reports whether any of this CR's records names username on
// any host. Both claim arbitrations use this username-level view — the owner
// check in ownershipConflict and the users[] sibling-claim guard — because
// they decide who may claim a name, not whether an account may be adopted
// (that stays per user@host, in ownAccountAttributed). Narrowing it for one
// caller changes the other.
func ownNameRecorded(prior *v1beta1.MysqlDatabaseStatus, username string) bool {
	return len(ownHostsFor(prior, username)) > 0
}

// principalClaim is one surface of the current spec declaring a username.
type principalClaim struct {
	// surface names the declaring surface for events and logs.
	surface string
	// managed is true for the owner and users[] entries, whose accounts
	// this CR creates on their declared hosts; false for grants[], which
	// only grants onto a '%' account created elsewhere.
	managed bool
}

// currentPrincipalClaims maps every username the current spec declares —
// owner, grants[] and resolved users[] — to its surface. Validate guarantees
// the surfaces do not overlap. Every drop path consults it, so a name that
// has moved between surfaces or entries is never dropped as "previous",
// "stale" or "removed" state: it is current desired state elsewhere.
func currentPrincipalClaims(ownerUser string, grants []v1beta1.MysqlDatabaseGrant, users []tenantUserInput) map[string]principalClaim {
	out := make(map[string]principalClaim, len(grants)+len(users)+1)
	out[ownerUser] = principalClaim{surface: "spec.owner", managed: true}
	for _, g := range grants {
		out[g.Username] = principalClaim{surface: "spec.grants[]"}
	}
	for _, u := range users {
		out[u.username] = principalClaim{surface: fmt.Sprintf("spec.users[] entry %q", u.entry.SecretName), managed: true}
	}
	return out
}

// specHasUserSecret reports whether spec.users[] still declares secretName.
func specHasUserSecret(spec *v1beta1.MysqlDatabaseSpec, secretName string) bool {
	for _, u := range spec.Users {
		if u.SecretName == secretName {
			return true
		}
	}
	return false
}

// ledgerUsernames returns the distinct non-empty account names a ledger
// entry may have created: the recorded username plus a pending rotation
// target that never became current.
func ledgerUsernames(state v1beta1.MysqlDatabaseUserState) []string {
	var out []string
	if state.Username != "" {
		out = append(out, state.Username)
	}
	if state.PendingUsername != "" && state.PendingUsername != state.Username {
		out = append(out, state.PendingUsername)
	}
	return out
}

// readyAppliedUsers is the ledger a successful apply leaves behind: exactly
// the current spec entries, pendings resolved.
func readyAppliedUsers(users []tenantUserInput) []v1beta1.MysqlDatabaseUserState {
	if len(users) == 0 {
		return nil
	}
	out := make([]v1beta1.MysqlDatabaseUserState, len(users))
	for i, u := range users {
		out[i] = readyUserState(u.entry.SecretName, u.username, u.hosts)
	}
	return out
}

// readyUserState is the ledger entry a Ready stamp records for one users[]
// entry. Verification's settled-records check builds its expectation with
// it too, so the two cannot drift apart.
func readyUserState(secretName, username string, hosts []string) v1beta1.MysqlDatabaseUserState {
	return v1beta1.MysqlDatabaseUserState{SecretName: secretName, Username: username, Hosts: unionHosts(nil, hosts)}
}

// stampReadyRecords sets the records a successful apply's Ready stamp
// leaves: the schema, the owner on its declared hosts with no rotation in
// flight, the applied grants (appliedGrantsFor) and the users[] ledger
// (readyAppliedUsers). tenantRecordsUnsettled compares against the same
// helpers.
func stampReadyRecords(st *v1beta1.MysqlDatabaseStatus, ownerUser string, ownerHosts []string, appliedGrants []string, users []v1beta1.MysqlDatabaseUserState) {
	st.DatabaseCreated = true
	st.OwnerUser = ownerUser
	st.OwnerHosts = unionHosts(nil, ownerHosts)
	st.PendingOwnerUser = ""
	st.PendingOwnerHosts = nil
	st.AppliedGrants = appliedGrants
	st.AppliedUsers = users
}

// appliedGrantsFor is status.appliedGrants after a successful apply: the
// owner first, then every spec.grants[] username in order.
func appliedGrantsFor(ownerUser string, grants []v1beta1.MysqlDatabaseGrant) []string {
	out := make([]string, 0, len(grants)+1)
	out = append(out, ownerUser)
	for _, g := range grants {
		out = append(out, g.Username)
	}
	return out
}

// dropStaleRotationTargets drops rotation targets the records still hold as
// pending but the Secrets no longer name — BEFORE this reconcile's
// write-ahead overwrites those records. A rotation A→B whose drop of A
// failed transiently leaves {username: A, pending: B}; if the Secret then
// moves on to C, stamping pending=C first would make B unnameable: an
// account with tenant privileges that no later reconcile (or Delete) can
// find. Dropping B here — on exactly the hosts recorded for B, vetted like
// any other drop — keeps the invariant that every account this CR created
// stays on record until it is gone. A stale target that another current
// owner or users[] surface of this CR declares is left alone and keeps its
// record: the write-ahead re-records it under that surface in the same
// patch. One that became reserved, that a sibling claims, or that this CR's
// own grants[] now names is vetoed with the usual event and forgotten.
// Every clear of a pending name clears its pending hosts too. done reports
// that the reconcile must end with res/err.
func (r *MysqlDatabaseReconciler) dropStaleRotationTargets(ctx, sqlCtx context.Context, db sqlQuerier, mdb *v1beta1.MysqlDatabase, fg *v1beta1.MysqlFailoverGroup,
	reserved map[string]bool, claims map[string]principalClaim, ownerUser string, users []tenantUserInput, prior *v1beta1.MysqlDatabaseStatus) (res ctrl.Result, done bool, err error) {
	logger := log.FromContext(ctx)

	if stale := prior.PendingOwnerUser; stale != "" && stale != prior.OwnerUser && stale != ownerUser {
		if c, ok := claims[stale]; ok && c.managed {
			logger.V(1).Info("abandoned owner rotation target is now declared by this MysqlDatabase; not dropping",
				"pendingOwner", stale, "claimedBy", c.surface)
		} else {
			if res, done, err := r.retirePrincipal(ctx, sqlCtx, db, mdb, fg, reserved, claims, retirement{
				kind:     principalKindOwner,
				username: stale,
				hosts:    pendingOwnerHosts(prior),
				revoke:   true,
				why:      fmt.Sprintf("as the abandoned owner rotation target before rotating to %q", ownerUser),
				what:     "abandoned owner rotation target",
				dropped: func() {
					r.Recorder.Eventf(mdb, corev1.EventTypeNormal, v1beta1.EventOwnerUserRotated,
						"dropped abandoned owner rotation target %q before rotating to %q", stale, ownerUser)
				},
			}); done {
				return res, true, err
			}
			if serr := r.stampStatus(ctx, mdb, func(st *v1beta1.MysqlDatabaseStatus) {
				if st.PendingOwnerUser == stale {
					st.PendingOwnerUser, st.PendingOwnerHosts = "", nil
				}
			}); serr != nil {
				return ctrl.Result{}, true, serr
			}
			prior.PendingOwnerUser, prior.PendingOwnerHosts = "", nil
		}
	}

	for _, u := range users {
		prev := findAppliedUserIn(prior.AppliedUsers, u.entry.SecretName)
		if prev == nil {
			continue
		}
		stale := prev.PendingUsername
		if stale == "" || stale == prev.Username || stale == u.username {
			continue
		}
		if c, ok := claims[stale]; ok && c.managed {
			continue
		}
		secretName, current := u.entry.SecretName, u.username
		if res, done, err := r.retirePrincipal(ctx, sqlCtx, db, mdb, fg, reserved, claims, retirement{
			kind:     principalKindUser,
			username: stale,
			hosts:    ledgerPendingHosts(*prev),
			revoke:   true,
			why:      fmt.Sprintf("as the abandoned rotation target of spec.users[] entry %q", secretName),
			what:     "abandoned users[] rotation target",
			dropped: func() {
				r.Recorder.Eventf(mdb, corev1.EventTypeNormal, v1beta1.EventUserRotated,
					"dropped abandoned rotation target %q of users[] entry %q before rotating to %q", stale, secretName, current)
			},
		}); done {
			return res, true, err
		}
		if serr := r.stampStatus(ctx, mdb, func(st *v1beta1.MysqlDatabaseStatus) {
			if e := findAppliedUser(st.AppliedUsers, secretName); e != nil && e.PendingUsername == stale {
				e.PendingUsername, e.PendingHosts = "", nil
			}
		}); serr != nil {
			return ctrl.Result{}, true, serr
		}
		if e := findAppliedUser(prior.AppliedUsers, secretName); e != nil {
			e.PendingUsername, e.PendingHosts = "", nil
		}
	}
	return ctrl.Result{}, false, nil
}

// hasAbandonedTargets reports whether the records hold a rotation target the
// Secrets no longer name: the work dropStaleRotationTargets would do.
func hasAbandonedTargets(st *v1beta1.MysqlDatabaseStatus, ownerUser string, users []tenantUserInput) bool {
	if p := st.PendingOwnerUser; p != "" && p != st.OwnerUser && p != ownerUser {
		return true
	}
	for _, u := range users {
		if prev := findAppliedUserIn(st.AppliedUsers, u.entry.SecretName); prev != nil &&
			prev.PendingUsername != "" && prev.PendingUsername != prev.Username && prev.PendingUsername != u.username {
			return true
		}
	}
	return false
}

// retireAbandonedTargets runs dropStaleRotationTargets for a CR whose new
// owner name is refused because a sibling has recorded it. Retiring this
// CR's own abandoned rotation targets claims nothing new, and without it two
// CRs can block each other for good: A holds an abandoned pending target x
// and now wants y, B holds an abandoned y and now wants x, and each waits on
// the other's record. Every drop goes through the usual retirement vetoes
// (reserved names, sibling claims, this CR's own surfaces). When the primary
// cannot be reached or partial_revokes is not confirmed, nothing is retired
// and the conflict is reported as usual; the next attempt retries. done
// reports that the reconcile must end with res/err (a retirement that
// itself failed).
func (r *MysqlDatabaseReconciler) retireAbandonedTargets(ctx context.Context, mdb *v1beta1.MysqlDatabase, fg *v1beta1.MysqlFailoverGroup,
	reserved map[string]bool, ownerUser string, users []tenantUserInput) (ctrl.Result, bool, error) {
	if !hasAbandonedTargets(&mdb.Status, ownerUser, users) {
		return ctrl.Result{}, false, nil
	}
	logger := log.FromContext(ctx)
	sqlCtx, cancel := context.WithTimeout(ctx, mysqlDatabaseReconcileBudget)
	defer cancel()
	db, err := openAdminConnection(sqlCtx, r.Client, fg, r.dialer())
	if err != nil {
		logger.V(1).Info("admin connection unavailable; abandoned rotation targets not retired", "error", err)
		return ctrl.Result{}, false, nil
	}
	defer db.Close()
	if err := requirePartialRevokes(sqlCtx, db); err != nil {
		logger.V(1).Info("partial_revokes not confirmed; abandoned rotation targets not retired", "error", err)
		return ctrl.Result{}, false, nil
	}
	prior := mdb.Status.DeepCopy()
	claims := currentPrincipalClaims(ownerUser, mdb.Spec.Grants, users)
	return r.dropStaleRotationTargets(ctx, sqlCtx, db, mdb, fg, reserved, claims, ownerUser, users, prior)
}

// principalKind selects the event reasons a retirement's vetoes emit.
type principalKind int

const (
	principalKindOwner principalKind = iota
	principalKindUser
)

// retirement describes one no-longer-desired account name of this CR to
// revoke and drop on exactly the hosts recorded for that name.
type retirement struct {
	kind     principalKind
	username string
	hosts    []string
	// revoke strips the name's rights on this database first; the revoke
	// runs even when the drop is vetoed.
	revoke bool
	// why suffixes veto events; what names the account in errors.
	why  string
	what string
	// dropped emits the success event.
	dropped func()
}

// retirePrincipal revokes (optionally) and drops a retired account name of
// this CR. The caller has already excluded names another owner or users[]
// surface of this CR declares. The name's '%' account is excluded when this
// CR's own spec.grants[] declares it (grants[] manages exactly that account);
// the drop is vetoed when the name is now a group-level principal or a live
// sibling claims it. done reports that the reconcile must end with res/err.
func (r *MysqlDatabaseReconciler) retirePrincipal(ctx, sqlCtx context.Context, db sqlQuerier, mdb *v1beta1.MysqlDatabase, fg *v1beta1.MysqlFailoverGroup,
	reserved map[string]bool, claims map[string]principalClaim, rt retirement) (ctrl.Result, bool, error) {
	logger := log.FromContext(ctx)
	end := func(res ctrl.Result, err error) (ctrl.Result, bool, error) { return res, true, err }

	noun, skipReason, reservedReason := "owner user", v1beta1.EventOwnerUserDropSkipped, v1beta1.EventOwnerUserReservedSkipped
	if rt.kind == principalKindUser {
		noun, skipReason, reservedReason = "users[] principal", v1beta1.EventUserDropSkipped, v1beta1.EventUserReservedSkipped
	}

	hosts := rt.hosts
	if c, ok := claims[rt.username]; ok {
		if c.managed {
			return ctrl.Result{}, false, nil
		}
		hosts = withoutHost(hosts, tenantUserHost)
		if len(hosts) == 0 {
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, skipReason,
				"%s %q is declared in this MysqlDatabase's %s; not dropping it %s", noun, rt.username, c.surface, rt.why)
			return ctrl.Result{}, false, nil
		}
	}
	if len(hosts) == 0 {
		return ctrl.Result{}, false, nil
	}

	if rt.revoke {
		rerr, xerr := revokeAllOnDatabase(sqlCtx, db, "status record username", mdb.Spec.DatabaseName, rt.username, hosts)
		if rerr != nil {
			// A status value that no longer renders is unreachable via any
			// input we accept; log and move on rather than wedging the CR.
			logger.Error(rerr, "cannot render revoke for retired principal; skipping", "username", rt.username)
			return ctrl.Result{}, false, nil
		}
		if xerr != nil {
			if transientSQLError(xerr) {
				return end(r.pending(ctx, mdb, v1beta1.ReasonPrimaryUnavailable,
					fmt.Sprintf("transient MySQL error revoking %s on group %q: %v", rt.what, fg.Name, xerr)))
			}
			return end(r.fail(ctx, mdb, v1beta1.ReasonMySQLError, fmt.Sprintf("revoke %s %q: %v", rt.what, rt.username, xerr)))
		}
	}

	if reserved[rt.username] {
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, reservedReason,
			"%s %q is a group-level principal of %q; not dropping it %s", noun, rt.username, fg.Name, rt.why)
		return ctrl.Result{}, false, nil
	}
	referrer, how, claimed, err := r.siblingPrincipalClaim(ctx, mdb, rt.username)
	if err != nil {
		return end(ctrl.Result{}, fmt.Errorf("drop guard: %w", err))
	}
	if claimed {
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, skipReason,
			"%s %q is still claimed by MysqlDatabase %q (%s); not dropping it %s", noun, rt.username, referrer, how, rt.why)
		return ctrl.Result{}, false, nil
	}

	dropStmt, derr := renderDropUser("status record username", rt.username, hosts)
	if derr != nil {
		logger.Error(derr, "cannot render drop for retired principal; skipping", "username", rt.username)
		return ctrl.Result{}, false, nil
	}
	if _, xerr := db.ExecContext(sqlCtx, dropStmt); xerr != nil {
		if transientSQLError(xerr) {
			return end(r.pending(ctx, mdb, v1beta1.ReasonPrimaryUnavailable,
				fmt.Sprintf("transient MySQL error dropping %s on group %q: %v", rt.what, fg.Name, xerr)))
		}
		return end(r.fail(ctx, mdb, v1beta1.ReasonMySQLError, fmt.Sprintf("drop %s %q: %v", rt.what, rt.username, xerr)))
	}
	rt.dropped()
	return ctrl.Result{}, false, nil
}

// dropUndeclaredHosts drops a current owner or users[] username on every host
// the pre-reconcile records attribute to it but the spec no longer declares.
// The accounts lose their rights on this database first; the drop itself is
// vetted like every other drop, because a sibling may have created and
// recorded a same-named account on that host since this CR's record was
// written (a Ready stamp that failed after an earlier host removal, say).
func (r *MysqlDatabaseReconciler) dropUndeclaredHosts(ctx, sqlCtx context.Context, db sqlQuerier, mdb *v1beta1.MysqlDatabase, fg *v1beta1.MysqlFailoverGroup,
	reserved map[string]bool, kind principalKind, username string, desired []string, prior *v1beta1.MysqlDatabaseStatus, dropped func(removed []string)) (ctrl.Result, bool, error) {
	removed := diffHosts(ownHostsFor(prior, username), desired)
	if len(removed) == 0 {
		return ctrl.Result{}, false, nil
	}
	noun, skipReason, reservedReason := "owner user", v1beta1.EventOwnerUserDropSkipped, v1beta1.EventOwnerUserReservedSkipped
	if kind == principalKindUser {
		noun, skipReason, reservedReason = "users[] principal", v1beta1.EventUserDropSkipped, v1beta1.EventUserReservedSkipped
	}
	logger := log.FromContext(ctx)
	end := func(res ctrl.Result, err error) (ctrl.Result, bool, error) { return res, true, err }

	rerr, xerr := revokeAllOnDatabase(sqlCtx, db, "status record username", mdb.Spec.DatabaseName, username, removed)
	if rerr != nil {
		logger.Error(rerr, "cannot render revoke for removed hosts; skipping", "username", username, "hosts", removed)
		return ctrl.Result{}, false, nil
	}
	if xerr != nil {
		if transientSQLError(xerr) {
			return end(r.pending(ctx, mdb, v1beta1.ReasonPrimaryUnavailable,
				fmt.Sprintf("transient MySQL error revoking removed hosts of %q on group %q: %v", username, fg.Name, xerr)))
		}
		return end(r.fail(ctx, mdb, v1beta1.ReasonMySQLError,
			fmt.Sprintf("revoke %q on removed hosts %v: %v", username, removed, xerr)))
	}

	why := fmt.Sprintf("on hosts no longer declared (%s)", strings.Join(removed, ", "))
	if reserved[username] {
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, reservedReason,
			"%s %q is a group-level principal of %q; not dropping it %s", noun, username, fg.Name, why)
		return ctrl.Result{}, false, nil
	}
	referrer, how, claimed, err := r.siblingPrincipalClaim(ctx, mdb, username)
	if err != nil {
		return end(ctrl.Result{}, fmt.Errorf("drop guard: %w", err))
	}
	if claimed {
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, skipReason,
			"%s %q is still claimed by MysqlDatabase %q (%s); not dropping it %s", noun, username, referrer, how, why)
		return ctrl.Result{}, false, nil
	}

	dropStmt, derr := renderDropUser("status record username", username, removed)
	if derr != nil {
		logger.Error(derr, "cannot render drop for removed hosts; skipping", "username", username, "hosts", removed)
		return ctrl.Result{}, false, nil
	}
	if _, xerr := db.ExecContext(sqlCtx, dropStmt); xerr != nil {
		if transientSQLError(xerr) {
			return end(r.pending(ctx, mdb, v1beta1.ReasonPrimaryUnavailable,
				fmt.Sprintf("transient MySQL error dropping removed hosts of %q on group %q: %v", username, fg.Name, xerr)))
		}
		return end(r.fail(ctx, mdb, v1beta1.ReasonMySQLError,
			fmt.Sprintf("drop %q on removed hosts %v: %v", username, removed, xerr)))
	}
	dropped(removed)
	return ctrl.Result{}, false, nil
}

// siblingPrincipalClaimIn reports whether any live sibling CR on groupName
// claims username through any of its principal surfaces: recorded or pending
// owner, a spec.grants[] entry, or a users[] ledger record. It is the
// union-of-claims check every apply-path drop shares; the delete path's owner
// candidates additionally resolve sibling owner Secrets (claimedBySibling).
func siblingPrincipalClaimIn(list []*v1beta1.MysqlDatabase, selfName, groupName, username string) (referrer, how string, claimed bool) {
	for _, other := range list {
		if other.Name == selfName || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != groupName {
			continue
		}
		if how, _, ok := recordedPrincipalClaim(&other.Status, username); ok {
			return other.Name, how, true
		}
		for _, g := range other.Spec.Grants {
			if g.Username == username {
				return other.Name, "spec.grants[]", true
			}
		}
	}
	return "", "", false
}

// recordedPrincipalClaim reports whether a CR's status records username as a
// principal it manages: its owner or pending owner, or a users[] ledger
// entry's current or pending name. These are the persisted claims; how names
// the surface for events and messages. pendingOnly reports that every record
// of the name is a rotation target (pendingOwnerUser or a ledger entry's
// pendingUsername): a write-ahead record that its CR releases if it abandons
// the rotation.
func recordedPrincipalClaim(st *v1beta1.MysqlDatabaseStatus, username string) (how string, pendingOnly, claimed bool) {
	if username == "" {
		return "", false, false
	}
	pendingOnly = true
	if st.OwnerUser == username || st.PendingOwnerUser == username {
		how, claimed = "owner", true
		pendingOnly = st.OwnerUser != username
	}
	for _, s := range st.AppliedUsers {
		if s.Username == username || s.PendingUsername == username {
			if !claimed {
				how, claimed = "status.appliedUsers", true
			}
			if s.Username == username {
				pendingOnly = false
			}
		}
	}
	if !claimed {
		return "", false, false
	}
	return how, pendingOnly, true
}

// siblingRecordedClaimIn reports a live sibling on self's group, of any rank,
// that has recorded username in its status.
func siblingRecordedClaimIn(list []*v1beta1.MysqlDatabase, self *v1beta1.MysqlDatabase, username string) (referrer, how string, claimed bool) {
	for _, other := range list {
		if other.Name == self.Name || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != self.Spec.FailoverGroupRef.Name {
			continue
		}
		if h, _, ok := recordedPrincipalClaim(&other.Status, username); ok {
			return other.Name, h, true
		}
	}
	return "", "", false
}

// outrankingRecordedClaimIn reports the highest-ranked live sibling on self's
// group that outranks self and has recorded username in its status. It is
// the tie-break for a name both CRs have recorded (a cache race on a first
// claim, or state written by an older operator): the older CR keeps it.
func outrankingRecordedClaimIn(list []*v1beta1.MysqlDatabase, self *v1beta1.MysqlDatabase, username string) (referrer, how string, claimed bool) {
	var best *v1beta1.MysqlDatabase
	for _, other := range list {
		if other.Name == self.Name || !other.DeletionTimestamp.IsZero() ||
			other.Spec.FailoverGroupRef.Name != self.Spec.FailoverGroupRef.Name ||
			!mdbOutranks(other, self) {
			continue
		}
		h, _, ok := recordedPrincipalClaim(&other.Status, username)
		if !ok || (best != nil && !mdbOutranks(other, best)) {
			continue
		}
		best, how = other, h
	}
	if best == nil {
		return "", "", false
	}
	return best.Name, how, true
}

// preflightResult is what the adoption preflight observed.
type preflightResult struct {
	dbExists bool
	// absent holds every owner and users[] account the preflight found not
	// to exist.
	absent map[mysqlAccount]bool
}

// preflightAdoption runs every adoption gate — read-only queries only —
// before anything is written ahead: the schema, and every owner and users[]
// user@host. An existing object is this CR's to manage only when the
// pre-reconcile records attribute it: status.databaseCreated for the schema,
// and a record naming that exact user on that exact host for an account.
// Stopping at the first refusal is safe because nothing has been stamped.
// The result tells the apply whether the schema exists, and the withdrawal
// which accounts were verified absent.
func preflightAdoption(ctx context.Context, db sqlQuerier, mdb *v1beta1.MysqlDatabase, ownerUser string, ownerHosts []string, users []tenantUserInput, prior *v1beta1.MysqlDatabaseStatus) (preflightResult, error) {
	res := preflightResult{absent: map[mysqlAccount]bool{}}
	dbExists, err := schemaExists(ctx, db, mdb.Spec.DatabaseName)
	if err != nil {
		return res, fmt.Errorf("check schema existence: %w", err)
	}
	if dbExists && !prior.DatabaseCreated {
		return res, &errDatabasePreExists{database: mdb.Spec.DatabaseName}
	}
	res.dbExists = dbExists
	for _, h := range ownerHosts {
		exists, err := mysqlAccountExists(ctx, db, ownerUser, h)
		if err != nil {
			return res, fmt.Errorf("check owner user existence: %w", err)
		}
		if !exists {
			res.absent[mysqlAccount{user: ownerUser, host: h}] = true
		} else if !ownAccountAttributed(prior, ownerUser, h) {
			return res, &errPreExistingOwnerUser{username: ownerUser, host: h}
		}
	}
	for i, u := range users {
		for _, h := range u.hosts {
			exists, err := mysqlAccountExists(ctx, db, u.username, h)
			if err != nil {
				return res, fmt.Errorf("check spec.users[%d] user: %w", i, err)
			}
			if !exists {
				res.absent[mysqlAccount{user: u.username, host: h}] = true
			} else if !ownAccountAttributed(prior, u.username, h) {
				return res, &errPreExistingUser{secretName: u.entry.SecretName, username: u.username, host: h}
			}
		}
	}
	// Ledger entries whose Secret has left spec.users[] are not part of
	// this apply, but the removal path still drops the accounts they name,
	// and so does deletionPolicy: Delete. Nothing else re-checks them:
	// withdrawUnexecuted walks the current users[] slice, so a write-ahead
	// record whose withdrawal patch failed would otherwise stay trusted
	// forever. Probe them here so the write-ahead stamp can withdraw the
	// ones that were never created. There is no refusal to make — the
	// record already attributes the name — only an absence to learn.
	for _, state := range prior.AppliedUsers {
		if specHasUserSecret(&mdb.Spec, state.SecretName) {
			continue
		}
		for _, name := range ledgerUsernames(state) {
			for _, h := range ledgerHostsForName(state, name) {
				exists, err := mysqlAccountExists(ctx, db, name, h)
				if err != nil {
					return res, fmt.Errorf("check removed spec.users[] entry %q user: %w", state.SecretName, err)
				}
				if !exists {
					res.absent[mysqlAccount{user: name, host: h}] = true
				}
			}
		}
	}
	return res, nil
}

// withdrawRemovedLedgerEntries narrows the records of ledger entries whose
// Secret has left spec.users[] down to the accounts that actually exist.
// Such an entry gets no write-ahead stamp of its own, so a record naming an
// account the preflight has just found absent describes nothing: either the
// account was written ahead and never created (its withdrawal patch failed,
// or the reconcile crashed after the stamp), or it was already dropped and
// the Ready stamp failed. Keeping it would let the removal path — and a
// later deletionPolicy: Delete — DROP USER an account someone else creates
// under that name. Records of accounts that do exist stay: dropping those is
// exactly what removing a users[] entry means.
func withdrawRemovedLedgerEntries(st *v1beta1.MysqlDatabaseStatus, spec *v1beta1.MysqlDatabaseSpec, verified preflightResult) {
	keep := func(username string, hosts []string) []string {
		if username == "" {
			return nil
		}
		var out []string
		for _, h := range hosts {
			if !verified.absent[mysqlAccount{user: username, host: h}] {
				out = append(out, h)
			}
		}
		return out
	}
	kept := st.AppliedUsers[:0]
	for _, state := range st.AppliedUsers {
		if specHasUserSecret(spec, state.SecretName) {
			kept = append(kept, state)
			continue
		}
		if hosts := keep(state.Username, ledgerHosts(state)); len(hosts) > 0 {
			state.Hosts = hosts
		} else {
			state.Username, state.Hosts = "", nil
		}
		if hosts := keep(state.PendingUsername, ledgerPendingHosts(state)); len(hosts) > 0 {
			state.PendingHosts = hosts
		} else {
			state.PendingUsername, state.PendingHosts = "", nil
		}
		if state.Username == "" && state.PendingUsername == "" {
			continue
		}
		kept = append(kept, state)
	}
	st.AppliedUsers = kept
}

// revokeAllOnDatabase revokes username's explicit schema grants on database
// over hosts, in every grantDatabaseSpellings spelling. renderErr reports a
// value that does not render, before any revoke ran; err a MySQL failure.
func revokeAllOnDatabase(ctx context.Context, db sqlQuerier, kind, database, username string, hosts []string) (renderErr, err error) {
	forms := grantDatabaseSpellings(database)
	plans, rerr := planSchemaRevokes(kind, forms, username, hosts, nil)
	if rerr != nil {
		return rerr, nil
	}
	for _, plan := range plans {
		if err := plan.run(ctx, db, func(stmt string) error {
			_, err := db.ExecContext(ctx, stmt)
			return err
		}); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

// applyDatabase runs the idempotent apply sequence on an open admin
// connection and returns the usernames granted, owner first, plus which
// principals had a statement execute (see withdrawUnexecuted).
//
// Every identifier and desired privilege set is validated before SQL executes.
// The actual privileges to revoke are read after GRANT, per account and on
// each retry, so revocation never substitutes for a missing explicit row.
// The adoption gates ran in preflightAdoption, before the write-ahead stamp;
// the one deliberately interleaved check left is each spec.grants[] check
// immediately before that user's GRANT, which must abort rather than fall
// through to a CREATE USER.
//
// Privilege application is grant-then-revoke: the desired set is GRANTed
// first and only the surplus revoked afterwards, so a failure mid-sequence
// leaves the principal over-granted for one requeue interval rather than
// with zero privileges on its own live database.
func applyDatabase(ctx context.Context, db sqlQuerier, mdb *v1beta1.MysqlDatabase, ownerUser, ownerPass string, ownerHosts []string, users []tenantUserInput, prior *v1beta1.MysqlDatabaseStatus, dbExists bool) ([]string, applyProgress, error) {
	spec := &mdb.Spec
	progress := applyProgress{users: make(map[string]bool, len(users))}

	createDB, err := renderCreateDatabase(spec.DatabaseName, spec.EffectiveCharacterSet(), spec.Collation)
	if err != nil {
		return nil, progress, err
	}
	alterDB, err := renderAlterDatabase(spec.DatabaseName, spec.EffectiveCharacterSet(), spec.Collation)
	if err != nil {
		return nil, progress, err
	}
	ownerStmts, err := renderOwnerUserStatements(ownerUser, ownerPass, ownerHosts)
	if err != nil {
		return nil, progress, err
	}
	// GRANT and the surplus REVOKE name the schema by forms[0]; any
	// further form is a stale spelling of the grant row, revoked outright.
	forms := grantDatabaseSpellings(spec.DatabaseName)
	grantDB := forms[0]
	planRevokes := func(kind string, privs []v1beta1.MysqlPrivilege, username string, hosts []string) ([]schemaRevokePlan, error) {
		return planSchemaRevokes(kind, forms, username, hosts, privs)
	}
	ownerPrivs := spec.EffectiveOwnerPrivileges()
	ownerGrant, err := renderGrant("spec.owner.privileges", ownerPrivs, grantDB, ownerUser, ownerHosts)
	if err != nil {
		return nil, progress, err
	}
	ownerSurplus, err := planRevokes("spec.owner secret username", ownerPrivs, ownerUser, ownerHosts)
	if err != nil {
		return nil, progress, err
	}
	type renderedTenantUser struct {
		stmts   []string
		grant   string
		surplus []schemaRevokePlan
	}
	renderedUsers := make([]renderedTenantUser, len(users))
	for i, u := range users {
		kind := fmt.Sprintf("spec.users[%d] secret username", i)
		stmts, err := renderTenantUserStatements(kind, u.username, u.password, u.hosts, u.entry.ResourceLimits)
		if err != nil {
			return nil, progress, err
		}
		grant, err := renderGrant(fmt.Sprintf("spec.users[%d].privileges", i), u.entry.Privileges, grantDB, u.username, u.hosts)
		if err != nil {
			return nil, progress, err
		}
		surplus, err := planRevokes(kind, u.entry.Privileges, u.username, u.hosts)
		if err != nil {
			return nil, progress, err
		}
		renderedUsers[i] = renderedTenantUser{stmts: stmts, grant: grant, surplus: surplus}
	}
	grantStmts := make([]string, len(spec.Grants))
	grantSurplus := make([][]schemaRevokePlan, len(spec.Grants))
	for i, g := range spec.Grants {
		stmt, err := renderGrant(fmt.Sprintf("spec.grants[%d].privileges", i), g.Privileges, grantDB, g.Username, defaultHosts)
		if err != nil {
			return nil, progress, err
		}
		grantStmts[i] = stmt
		surplus, err := planRevokes(fmt.Sprintf("spec.grants[%d].username", i), g.Privileges, g.Username, defaultHosts)
		if err != nil {
			return nil, progress, err
		}
		grantSurplus[i] = surplus
	}
	// Entries removed from spec.grants[] since the last successful apply
	// get revoked: grants[] is desired state on the way out as well as on
	// the way in. The usernames come from status.appliedGrants, which is
	// exactly why that field exists. A grants[] entry manages exactly
	// user@'%', so the revoke is skipped only when something else still
	// manages that same account: a current grants[] entry, a current owner
	// or users[] principal declared on '%', or a record of this CR on '%'
	// (whose retirement or host-removal path revokes or drops it). A name
	// that moved to users[] or the owner on other hosts is a different
	// account and does not keep the '%' account's grant alive.
	percentCovered := make(map[string]bool, len(spec.Grants)+len(users)+1)
	for _, g := range spec.Grants {
		percentCovered[g.Username] = true
	}
	if slices.Contains(ownerHosts, tenantUserHost) {
		percentCovered[ownerUser] = true
	}
	for _, u := range users {
		if slices.Contains(u.hosts, tenantUserHost) {
			percentCovered[u.username] = true
		}
	}
	var removedRevokes []schemaRevokePlan
	for _, user := range prior.AppliedGrants {
		// The previously recorded owner is appliedGrants[0], not a grants[]
		// entry: its accounts live on its recorded hosts, and the owner
		// rotation retires it there — never on a '%' account it may not
		// own.
		if user == prior.OwnerUser || percentCovered[user] || ownAccountAttributed(prior, user, tenantUserHost) {
			continue
		}
		plans, err := planSchemaRevokes("status.appliedGrants entry", forms, user, defaultHosts, nil)
		if err != nil {
			return nil, progress, err
		}
		removedRevokes = append(removedRevokes, plans...)
	}

	// exec runs one statement and marks its principal's step as executed
	// unless MySQL refused the statement outright.
	exec := func(executed *bool, stmt string) error {
		_, err := db.ExecContext(ctx, stmt)
		if executed != nil && statementExecuted(err) {
			*executed = true
		}
		if err != nil {
			return fmt.Errorf("exec %s: %w", credentialStatementErrorLabel(mdb.Name, stmt), err)
		}
		return nil
	}

	// The schema adoption gate ran in the preflight: an existing schema
	// reaching this point is this CR's (status.databaseCreated).
	if !dbExists {
		if err := exec(&progress.schema, createDB); err != nil {
			return nil, progress, err
		}
		progress.schemaCreatedAt = schemaCreatedTime(time.Now())
	}
	// characterSet/collation are mutable desired state; CREATE DATABASE IF
	// NOT EXISTS would never apply an edit to an existing schema, so the
	// ALTER runs on every apply. It only changes schema defaults.
	if err := exec(&progress.schema, alterDB); err != nil {
		return nil, progress, err
	}

	for _, stmt := range ownerStmts {
		if err := exec(&progress.owner, stmt); err != nil {
			return nil, progress, err
		}
	}
	if err := exec(&progress.owner, ownerGrant); err != nil {
		return nil, progress, err
	}
	for _, plan := range ownerSurplus {
		if err := plan.run(ctx, db, func(stmt string) error { return exec(&progress.owner, stmt) }); err != nil {
			return nil, progress, err
		}
	}

	for i, u := range users {
		var executed bool
		run := func(stmt string) error {
			err := exec(&executed, stmt)
			progress.users[u.entry.SecretName] = executed
			return err
		}
		for _, stmt := range renderedUsers[i].stmts {
			if err := run(stmt); err != nil {
				return nil, progress, err
			}
		}
		if err := run(renderedUsers[i].grant); err != nil {
			return nil, progress, err
		}
		for _, plan := range renderedUsers[i].surplus {
			if err := plan.run(ctx, db, run); err != nil {
				return nil, progress, err
			}
		}
	}

	for i, g := range spec.Grants {
		exists, err := mysqlAccountExists(ctx, db, g.Username, tenantUserHost)
		if err != nil {
			return nil, progress, fmt.Errorf("check spec.grants[%d] user: %w", i, err)
		}
		if !exists {
			return nil, progress, &errGrantUserMissing{username: g.Username}
		}
		if err := exec(nil, grantStmts[i]); err != nil {
			return nil, progress, err
		}
		for _, plan := range grantSurplus[i] {
			if err := plan.run(ctx, db, func(stmt string) error { return exec(nil, stmt) }); err != nil {
				return nil, progress, err
			}
		}
	}

	for _, plan := range removedRevokes {
		if err := plan.run(ctx, db, func(stmt string) error { return exec(nil, stmt) }); err != nil {
			return nil, progress, err
		}
	}

	return appliedGrantsFor(ownerUser, spec.Grants), progress, nil
}

// dropDatabase is the deletionPolicy: Delete path. It revokes before it
// drops, because MySQL leaves schema-level grant rows behind when a schema
// disappears, and it never drops a spec.grants[] user: those principals are
// shared and this CRD did not create them. dropDB and dropOwners come from
// deleteScope — the schema drop is suppressed when another live CR still
// declares the database, and each owner username is individually vetted.
func dropDatabase(ctx context.Context, db sqlQuerier, mdb *v1beta1.MysqlDatabase, dropDB bool, dropOwners []managedPrincipal) error {
	spec := &mdb.Spec

	stmts := make([]string, 0, len(dropOwners)+1)
	var revokes []schemaRevokePlan
	if dropDB {
		// Revoke the union of the grants currently declared and the ones
		// recorded by earlier applies: an entry removed from spec.grants[]
		// must not survive the delete as a lingering mysql.db row that
		// reactivates if the schema name is ever recreated.
		forms := grantDatabaseSpellings(spec.DatabaseName)
		revoked := make(map[mysqlAccount]bool)
		revokeFor := func(kind, username string, hosts []string) error {
			var pending []string
			for _, h := range hosts {
				a := mysqlAccount{user: username, host: h}
				if revoked[a] {
					continue
				}
				revoked[a] = true
				pending = append(pending, h)
			}
			if len(pending) == 0 {
				return nil
			}
			plans, err := planSchemaRevokes(kind, forms, username, pending, nil)
			if err != nil {
				return err
			}
			revokes = append(revokes, plans...)
			return nil
		}
		for i, g := range spec.Grants {
			if err := revokeFor(fmt.Sprintf("spec.grants[%d].username", i), g.Username, defaultHosts); err != nil {
				return err
			}
		}
		// appliedGrants is owner-first; the owner's accounts live on the
		// hosts recorded for that name, grants[] principals on '%'.
		for _, username := range mdb.Status.AppliedGrants {
			hosts := defaultHosts
			if username == mdb.Status.OwnerUser {
				hosts = recordedOwnerHosts(&mdb.Status)
			}
			if err := revokeFor("status.appliedGrants entry", username, hosts); err != nil {
				return err
			}
		}
		// The owner rotation target and the users[] ledger principals lose
		// their rights on this database even when their drop was vetoed:
		// a sibling-claimed principal survives as an account, but its
		// mysql.db rows for this schema must not linger past the DROP and
		// reactivate on a recreated name.
		if p := mdb.Status.PendingOwnerUser; p != "" {
			if err := revokeFor("status.pendingOwnerUser", p, pendingOwnerHosts(&mdb.Status)); err != nil {
				return err
			}
		}
		for _, state := range mdb.Status.AppliedUsers {
			for _, username := range ledgerUsernames(state) {
				if err := revokeFor("status.appliedUsers entry", username, ledgerHostsForName(state, username)); err != nil {
					return err
				}
			}
		}
		dropDBStmt, err := renderDropDatabase(spec.DatabaseName)
		if err != nil {
			return err
		}
		stmts = append(stmts, dropDBStmt)
	}

	// The owner users are only dropped when deleteScope vetted them: the
	// apply path records status.ownerUser before the first statement runs,
	// so even a partially-applied owner is covered, and the pending record
	// covers a rotation that crashed mid-handover.
	for _, p := range dropOwners {
		dropUser, err := renderDropUser("managed principal username", p.username, p.hosts)
		if err != nil {
			return err
		}
		stmts = append(stmts, dropUser)
	}

	for _, plan := range revokes {
		if err := plan.run(ctx, db, func(stmt string) error {
			_, err := db.ExecContext(ctx, stmt)
			return err
		}); err != nil {
			return fmt.Errorf("revoke tenant schema grants: %w", err)
		}
	}

	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("exec %s: %w", credentialStatementErrorLabel(mdb.Name, stmt), err)
		}
	}
	return nil
}

// mysqlAccountExists answers the existence checks with a parameterized
// query — user and host are compared, never rendered.
func mysqlAccountExists(ctx context.Context, db sqlQuerier, username, host string) (bool, error) {
	var one int
	err := db.QueryRowContext(ctx, grantUserExistsQuery, username, host).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// unionHosts returns a ∪ b preserving first-seen order.
func unionHosts(a, b []string) []string {
	seen := make(map[string]bool, len(a)+len(b))
	var out []string
	for _, list := range [][]string{a, b} {
		for _, h := range list {
			if h == "" || seen[h] {
				continue
			}
			seen[h] = true
			out = append(out, h)
		}
	}
	return out
}

// diffHosts returns the hosts in prior that are not in current.
func diffHosts(prior, current []string) []string {
	keep := make(map[string]bool, len(current))
	for _, h := range current {
		keep[h] = true
	}
	var out []string
	for _, h := range prior {
		if !keep[h] {
			out = append(out, h)
		}
	}
	return out
}

// withoutHost returns hosts minus host.
func withoutHost(hosts []string, host string) []string {
	return diffHosts(hosts, []string{host})
}

// recordedOwnerHosts is the hosts of status.ownerUser with the pre-hosts
// default applied: a CR that recorded an owner before the field existed
// created it on '%'. A CR with no recorded owner has no hosts.
func recordedOwnerHosts(st *v1beta1.MysqlDatabaseStatus) []string {
	if st.OwnerUser == "" {
		return nil
	}
	if len(st.OwnerHosts) > 0 {
		return st.OwnerHosts
	}
	return defaultHosts
}

// pendingOwnerHosts is the hosts of status.pendingOwnerUser. An older
// operator kept one host union shared by both owner names and never wrote
// pendingOwnerHosts; that shape falls back to the shared record so an
// in-flight rotation straddling the upgrade still covers its accounts.
func pendingOwnerHosts(st *v1beta1.MysqlDatabaseStatus) []string {
	if st.PendingOwnerUser == "" {
		return nil
	}
	if len(st.PendingOwnerHosts) > 0 {
		return st.PendingOwnerHosts
	}
	if len(st.OwnerHosts) > 0 {
		return st.OwnerHosts
	}
	return defaultHosts
}

// ledgerHosts is a users[] ledger entry's recorded-username hosts with the
// pre-hosts default applied.
func ledgerHosts(state v1beta1.MysqlDatabaseUserState) []string {
	if len(state.Hosts) > 0 {
		return state.Hosts
	}
	return defaultHosts
}

// ledgerPendingHosts is pendingOwnerHosts for a users[] ledger entry: the
// hosts of its pendingUsername, falling back to the shared hosts record an
// older operator wrote.
func ledgerPendingHosts(state v1beta1.MysqlDatabaseUserState) []string {
	if state.PendingUsername == "" {
		return nil
	}
	if len(state.PendingHosts) > 0 {
		return state.PendingHosts
	}
	return ledgerHosts(state)
}

// ledgerHostsForName is every host a ledger entry records for username,
// whether as its username, its rotation target, or both.
func ledgerHostsForName(state v1beta1.MysqlDatabaseUserState, username string) []string {
	if username == "" {
		return nil
	}
	var out []string
	if state.Username == username {
		out = unionHosts(out, ledgerHosts(state))
	}
	if state.PendingUsername == username {
		out = unionHosts(out, ledgerPendingHosts(state))
	}
	return out
}

// schemaExists answers the adoption gate with a parameterized query — the
// schema name is compared, never rendered.
func schemaExists(ctx context.Context, db sqlQuerier, database string) (bool, error) {
	var one int
	err := db.QueryRowContext(ctx, schemaExistsQuery, database).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// groupFenced reports whether the group's primary is currently fenced by an
// initFromBackup restore that has not succeeded, an in-place restore or a
// planned failover, in which case a MysqlDatabase backs off to Pending
// instead of erroring.
//
// It delegates to restoreInFlight, inPlaceRestoreInFlight and
// plannedFailoverOwnsSites — the canonical classifiers, the first two the
// same ones the topology manager freezes on — rather than keeping a private
// copy of which phases count as active. A private copy would drift the
// first time a phase is added, and its disagreement with the canonical
// helpers would be exactly the window where a tenant runs DDL against a
// primary the operator considers fenced. A planned-failover request that is
// only waiting (or a provisional grant) leaves the source writable, so it
// does not fence.
func groupFenced(fg *v1beta1.MysqlFailoverGroup) (reason, message string, fenced bool) {
	if reason, message, fenced := groupRestoreFenced(fg); fenced {
		return reason, message, true
	}
	return plannedFailoverFenced(fg)
}

// databaseRenderVersion is mixed into the inputs hash so a change to the
// rendered grant/revoke SQL re-applies every Ready MysqlDatabase once after
// an operator upgrade. Bump it whenever that SQL changes.
const databaseRenderVersion = "5"

// computeDatabaseHash is status.lastAppliedHash for the current inputs: see
// computeTenantInputsHash. It no longer covers the active site; the
// receipt (status.verifiedEpoch) says which primary the state is on.
func computeDatabaseHash(mdb *v1beta1.MysqlDatabase, ownerSecret *corev1.Secret, users []tenantUserInput, fg *v1beta1.MysqlFailoverGroup) (string, error) {
	return computeTenantInputsHash(mdb, ownerSecret, users, fg)
}

func (r *MysqlDatabaseReconciler) dialer() openMySQLContextFunc {
	if r.OpenDB != nil {
		return r.OpenDB.withContext()
	}
	return openMySQL
}

// pending records a dependency that is not ready yet and requeues. Pending is
// never an error: the CR is fine, the world is not ready. also runs inside the
// same status patch, so a caller's record changes land atomically with the
// phase.
func (r *MysqlDatabaseReconciler) pending(ctx context.Context, mdb *v1beta1.MysqlDatabase, reason, message string, also ...func(*v1beta1.MysqlDatabaseStatus)) (ctrl.Result, error) {
	if err := r.stampStatus(ctx, mdb, func(st *v1beta1.MysqlDatabaseStatus) {
		for _, f := range also {
			f(st)
		}
		st.Phase = v1beta1.MysqlDatabasePhasePending
		st.ObservedGeneration = mdb.Generation
		st.Message = message
		setCondition(&st.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionReady,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: mdb.Generation,
			LastTransitionTime: metav1.Now(),
			Reason:             reason,
			Message:            message,
		})
	}); err != nil {
		return ctrl.Result{}, err
	}
	noteOutcome(ctx, v1beta1.MysqlDatabasePhasePending, reason)
	switch reason {
	case v1beta1.ReasonPrimaryNotVerified:
		// Still unverified: stays in the sweep.
	case v1beta1.ReasonPrimaryUnavailable:
		// Weather: a drift repair that hit it is still owed.
		r.state().books.leaveUnlessDrifted(log.FromContext(ctx), mdb.UID)
	default:
		r.state().books.leave(log.FromContext(ctx), mdb.UID)
	}
	return ctrl.Result{RequeueAfter: pendingRequeueDelay()}, nil
}

// pendingRequeueDelay spreads Pending retries over [15s, 45s) instead of a
// fixed 30s. A failover re-enqueues every tenant on the group at once; a
// fixed interval would bring the whole wave back in lockstep, retrying
// against a primary that may still be read-only, over and over, on the same
// beat. Jitter costs at most half a requeue interval of convergence
// latency and removes the lockstep.
func pendingRequeueDelay() time.Duration {
	return mysqlDatabasePendingRequeue/2 + time.Duration(rand.Int64N(int64(mysqlDatabasePendingRequeue)))
}

// fail records a problem that will not resolve on its own. It returns no
// error so the CR does not hot-loop through exponential backoff while a human
// reads the message; the slow requeue still lets it self-heal if the fix
// happened outside Kubernetes (a missing grant user being created, say).
// Every failure reason emits a Warning event, so `kubectl describe` tells
// the same story for all of them rather than only the hand-picked few. also
// runs inside the same status patch, as for pending.
func (r *MysqlDatabaseReconciler) fail(ctx context.Context, mdb *v1beta1.MysqlDatabase, reason, message string, also ...func(*v1beta1.MysqlDatabaseStatus)) (ctrl.Result, error) {
	r.Recorder.Event(mdb, corev1.EventTypeWarning, reason, message)
	if err := r.stampStatus(ctx, mdb, func(st *v1beta1.MysqlDatabaseStatus) {
		for _, f := range also {
			f(st)
		}
		st.Phase = v1beta1.MysqlDatabasePhaseFailed
		st.ObservedGeneration = mdb.Generation
		st.Message = message
		setCondition(&st.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionReady,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: mdb.Generation,
			LastTransitionTime: metav1.Now(),
			Reason:             reason,
			Message:            message,
		})
	}); err != nil {
		return ctrl.Result{}, err
	}
	noteOutcome(ctx, v1beta1.MysqlDatabasePhaseFailed, reason)
	r.state().books.leave(log.FromContext(ctx), mdb.UID)
	return ctrl.Result{RequeueAfter: mysqlDatabaseFailedRequeue}, nil
}

func (r *MysqlDatabaseReconciler) stampStatus(ctx context.Context, mdb *v1beta1.MysqlDatabase, mutate func(*v1beta1.MysqlDatabaseStatus)) error {
	patch := client.MergeFrom(mdb.DeepCopy())
	before := mdb.Status.DeepCopy()
	mutate(&mdb.Status)
	// Parked CRs re-run pending()/fail() on every requeue; a status that
	// did not actually change must not cost a status-subresource write per
	// interval. setCondition preserves LastTransitionTime when the status
	// is unchanged, so a true no-op compares equal.
	if reflect.DeepEqual(*before, mdb.Status) {
		return nil
	}
	if err := r.Status().Patch(ctx, mdb, patch); err != nil {
		return fmt.Errorf("update mysqldatabase status: %w", err)
	}
	return nil
}

func (r *MysqlDatabaseReconciler) removeFinalizer(ctx context.Context, mdb *v1beta1.MysqlDatabase) error {
	base := mdb.DeepCopy()
	controllerutil.RemoveFinalizer(mdb, v1beta1.MysqlDatabaseFinalizer)
	if err := r.Patch(ctx, mdb, metadataPatch(base)); err != nil {
		return fmt.Errorf("remove finalizer: %w", err)
	}
	return nil
}

// mdbSecretNames is the mdbSecretNamesIndex extractor: every Secret a CR
// references — the owner's and each users[] entry's. Shared with the tests'
// fake-client index so a change here cannot leave the fake indexing a stale
// field set while the mapping tests still pass.
func mdbSecretNames(o client.Object) []string {
	mdb := o.(*v1beta1.MysqlDatabase)
	names := make([]string, 0, len(mdb.Spec.Users)+1)
	names = append(names, mdb.Spec.Owner.SecretName)
	for _, u := range mdb.Spec.Users {
		names = append(names, u.SecretName)
	}
	return names
}

// SetupWithManager registers the reconciler with the manager.
//
// The three Watches are not conveniences:
//
//   - The MysqlFailoverGroup watch is what makes a MysqlDatabase correct
//     across a failover. Grants replicate, but a CR must not report Ready
//     against a stale primary, so every matching CR is re-enqueued when the
//     group's active site (or its fenced state) changes.
//   - The Secret watch is what makes "rotation is a Secret write and nothing
//     else" true. Without it, a rotated password would sit unapplied until
//     something else poked the CR.
//   - The peer MysqlDatabase watch is what makes ownership arbitration
//     converge: a peer appearing, leaving, changing its spec, or changing
//     the usernames its status records must re-run the arbitration of every
//     other CR whose verdict that change can move, including ones already
//     Ready. Recorded names decide arbitration whatever the CRs' ranks, so a
//     peer's status write that records or releases one wakes the siblings
//     that share the name; its other status writes (phase, message,
//     conditions) do not. This is also what heals a simultaneous first
//     claim: the second write-ahead stamp wakes both CRs, which then see
//     both records and yield to the older CR. mdbPeerHandler holds the
//     fan-out rules and the deferral guard that keeps failing peers from
//     waking each other past their backoff.
func (r *MysqlDatabaseReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Index CRs by every Secret they reference — the owner's and each
	// users[] entry's — so the Secret watch maps with an O(1) cache lookup.
	// Secrets are the churniest resource in most clusters (Helm releases,
	// cert renewals, token rotation); the map func runs for every one of
	// those events and must not List-and-scan each time. The multi-value
	// index is also what makes users[] rotation a Secret write and nothing
	// else. The failoverGroupRef index maps the group watch to exactly the
	// matching tenants, and the group-scoped arbitration indexes serve
	// ownership arbitration and the peer watch (see mysqldatabase_indexes.go).
	if err := RegisterMysqlDatabaseIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return err
	}
	r.peers = newMdbPeerHandler(r.Client)
	// Sweep bookkeeping the tenant's own reconcile cannot do: a receipt
	// patch does not reconcile its tenant (mysqlDatabaseChangedPredicate),
	// and a deleted tenant has no reconcile left.
	r.peers.receipt = r.observeReceipt
	r.peers.deleted = r.tenantGone
	// The snapshot budget's limit is published from the start, not at the
	// first snapshot read.
	r.snapshotBudget()
	// Group snapshots hold salted password hashes: zero them when the
	// manager stops (they are also evicted on TTL and when a sweep drains),
	// and cancel a read in flight, which runs detached from the reconcile
	// that started it.
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		<-ctx.Done()
		r.state().shutdown()
		return nil
	})); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{MaxConcurrentReconciles: r.maxConcurrentReconciles()}).
		For(&v1beta1.MysqlDatabase{}, builder.WithPredicates(mysqlDatabaseChangedPredicate())).
		Watches(&v1beta1.MysqlFailoverGroup{},
			handler.EnqueueRequestsFromMapFunc(r.mapGroupToDatabases),
			builder.WithPredicates(r.groupWatchPredicate())).
		Watches(&corev1.Secret{},
			handler.EnqueueRequestsFromMapFunc(r.mapSecretToDatabases),
			builder.WithPredicates(secretDataChangedPredicate())).
		Watches(&v1beta1.MysqlDatabase{}, r.peers).
		Complete(r)
}

// observeReceipt is the peer watch's receipt hook (see mdbPeerHandler). It
// runs on the informer's goroutine, whose logger does not carry the
// tenant's namespace the way a reconcile's does, so a sweep summary logged
// from here adds it (the log schema documents `namespace` on it).
func (r *MysqlDatabaseReconciler) observeReceipt(ctx context.Context, m *v1beta1.MysqlDatabase) {
	logger := log.FromContext(ctx).WithValues("namespace", m.Namespace)
	r.state().books.observeReceipt(logger, m.Namespace, m.Spec.FailoverGroupRef.Name, m.UID, m.Status.VerifiedEpoch)
}

// tenantGone is the peer watch's deletion hook; see observeReceipt for the
// logger.
func (r *MysqlDatabaseReconciler) tenantGone(ctx context.Context, m *v1beta1.MysqlDatabase) {
	r.state().forgetTenant(log.FromContext(ctx).WithValues("namespace", m.Namespace), m)
}

const mdbReservedSecretsIndex = ".mysqldatabase.reservedSecrets"

func mdbReservedSecrets(o client.Object) []string {
	return reservedSecretNames(o.(*v1beta1.MysqlFailoverGroup))
}

// mdbSecretNamesIndex is the cache index key for every Secret a
// MysqlDatabase references: spec.owner.secretName plus each
// spec.users[].secretName.
const mdbSecretNamesIndex = ".mysqldatabase.secretNames"

// mdbFailoverGroupRefIndex is the cache index key for spec.failoverGroupRef.name.
const mdbFailoverGroupRefIndex = ".spec.failoverGroupRef.name"

// mysqlDatabaseChangedPredicate drops the CR's own status-only updates. Every
// status write the reconciler makes is an update event on the CR; without
// this filter a failure whose status differs between attempts (a dial error,
// or a write-ahead stamp to Applying followed by Failed) re-runs the
// reconcile as soon as it is written, and the Pending and Failed requeue
// intervals never apply. Spec edits and deletion move metadata.generation;
// annotation and label edits pass too, so a manual poke still wakes the CR.
// Creates and deletes always pass. Two more updates pass:
//
//   - The informer's periodic resync (old and new are the same object, same
//     resourceVersion). A Ready CR has no requeue, and the resync is the
//     backstop that re-runs the gates ahead of the hash skip,
//     including the reserved username check if a watch event was missed.
//   - Any update of a live CR that lacks the finalizer, so a finalizer
//     stripped by hand or by a client that replaced metadata is restored
//     before a later delete could skip the deletionPolicy cleanup.
func mysqlDatabaseChangedPredicate() predicate.Predicate {
	return predicate.Or[client.Object](
		predicate.GenerationChangedPredicate{},
		predicate.AnnotationChangedPredicate{},
		predicate.LabelChangedPredicate{},
		predicate.Funcs{
			CreateFunc:  func(event.CreateEvent) bool { return false },
			DeleteFunc:  func(event.DeleteEvent) bool { return false },
			GenericFunc: func(event.GenericEvent) bool { return false },
			UpdateFunc: func(e event.UpdateEvent) bool {
				if e.ObjectOld == nil || e.ObjectNew == nil {
					return false
				}
				if e.ObjectOld.GetResourceVersion() == e.ObjectNew.GetResourceVersion() {
					return true // periodic resync
				}
				return e.ObjectNew.GetDeletionTimestamp().IsZero() &&
					!controllerutil.ContainsFinalizer(e.ObjectNew, v1beta1.MysqlDatabaseFinalizer)
			},
		},
	)
}

// recordedUsernames is the sorted, de-duplicated set of usernames a CR's
// status records: the claims recordedPrincipalClaim matches against.
func recordedUsernames(st *v1beta1.MysqlDatabaseStatus) []string {
	var out []string
	add := func(name string) {
		if name != "" {
			out = append(out, name)
		}
	}
	add(st.OwnerUser)
	add(st.PendingOwnerUser)
	for _, s := range st.AppliedUsers {
		add(s.Username)
		add(s.PendingUsername)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// secretDataChangedPredicate drops Secret update events whose Data did not
// change. ESO and friends re-apply Secrets on their refresh interval whether
// or not the value rotated; without this, every no-op re-apply of an owner
// Secret would enqueue a full reconcile for its tenant. Creates and deletes
// pass through (the zero predicate.Funcs returns true), because a Secret
// appearing is exactly what un-parks an OwnerSecretMissing tenant.
func secretDataChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSecret, okOld := e.ObjectOld.(*corev1.Secret)
			newSecret, okNew := e.ObjectNew.(*corev1.Secret)
			if !okOld || !okNew {
				return false
			}
			return !reflect.DeepEqual(oldSecret.Data, newSecret.Data)
		},
	}
}

// mapGroupToDatabases resolves the group watch through the failoverGroupRef index:
// a failover fans out to exactly the tenants on that group.
func (r *MysqlDatabaseReconciler) mapGroupToDatabases(ctx context.Context, obj client.Object) []reconcile.Request {
	var list v1beta1.MysqlDatabaseList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace()),
		client.MatchingFields{mdbFailoverGroupRefIndex: obj.GetName()}); err != nil {
		log.FromContext(ctx).Error(err, "list mysqldatabases for group watch mapping", "namespace", obj.GetNamespace())
		return nil
	}
	var reqs []reconcile.Request
	for i := range list.Items {
		reqs = append(reqs, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: list.Items[i].Namespace, Name: list.Items[i].Name},
		})
	}
	return reqs
}

func (r *MysqlDatabaseReconciler) mapSecretToDatabases(ctx context.Context, obj client.Object) []reconcile.Request {
	var list v1beta1.MysqlDatabaseList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace()),
		client.MatchingFields{mdbSecretNamesIndex: obj.GetName()}); err != nil {
		log.FromContext(ctx).Error(err, "list mysqldatabases for secret watch mapping", "namespace", obj.GetNamespace())
		return nil
	}
	var reqs []reconcile.Request
	for i := range list.Items {
		reqs = append(reqs, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: list.Items[i].Namespace, Name: list.Items[i].Name},
		})
	}
	// Ready tenants have no scheduled retry. Recheck their claims when a
	// group credential changes, even if their own Secrets are unchanged.
	var groups v1beta1.MysqlFailoverGroupList
	if err := r.List(ctx, &groups, client.InNamespace(obj.GetNamespace()), client.MatchingFields{mdbReservedSecretsIndex: obj.GetName()}); err != nil {
		log.FromContext(ctx).Error(err, "list groups for credential watch mapping", "namespace", obj.GetNamespace())
		return reqs
	}
	for i := range groups.Items {
		reqs = append(reqs, r.mapGroupToDatabases(ctx, &groups.Items[i])...)
	}
	return reqs
}
