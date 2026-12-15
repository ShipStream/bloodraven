package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// The group snapshot: once per group per authority epoch, one short-lived
// admin session reads, in bulk and read-only, everything a tenant's apply
// establishes (schemas, managed accounts, explicit schema privileges, the
// operator account's restrictions and the server settings the apply
// depends on). Each tenant's reconcile then checks its declared state
// against it (verifyTenant) instead of re-applying.
//
// A snapshot is positive evidence only. It can certify a tenant; it never
// authorizes adoption, a revoke or a drop. Anything it cannot certify goes
// to the full path, which reads live state before every write.
const (
	// tenantSnapshotTTL bounds how long a snapshot certifies tenants,
	// measured from the start of its read. Why a read stays sound that
	// long: the only operator writers of a tenant's rows are its own
	// reconcile (serialized, and covered by the overlapping-mutation
	// rule), Secret rotations (which change the inputs hash, so the
	// tenant is not verified), and other tenants' repairs (which touch
	// only their own schema and managed accounts).
	tenantSnapshotTTL = 60 * time.Second
	// tenantSnapshotErrorTTL caches a wait-class failure (dial, read-only,
	// server_uuid mismatch) so 5,000 tenants do not each dial a primary
	// that just refused one of them. A read that broke mid-stream is
	// cached for it too, doubled per consecutive such failure of the group
	// up to tenantVerifyWaitMax: a primary that cannot serve the bulk read
	// in time is retried by one caller at a time, ever less often, rather
	// than by every requeue (the tenants reach the verification bound).
	tenantSnapshotErrorTTL = 2 * time.Second
	// tenantSnapshotDeadline bounds one whole snapshot read, independent of
	// the caller that started it.
	tenantSnapshotDeadline = 45 * time.Second
	// tenantSnapshotQueryDeadline bounds each statement of the read.
	tenantSnapshotQueryDeadline = 20 * time.Second
	// tenantSnapshotUserChunk is the number of usernames per mysql.user
	// read.
	tenantSnapshotUserChunk = 500
)

// tenantSnapshotLimits are the snapshot's caps on the work of one read (about
// 3-6 MB is retained at 5,000 tenants). Past any of them the read fails with
// errSnapshotTooLarge, which verification treats as inconclusive: the
// tenants take today's full apply. Memory is bounded by bytes, by the
// process's snapshot budget (mysqldatabase_snapshot_budget.go), not by
// these. restrictionColumnBytes bounds one restriction column the read
// decodes (tenantSnapshotRestrictionColumnCap). A variable only so tests can
// lower it.
var tenantSnapshotLimits = struct {
	accounts, privilegeKeys, schemas, scannedPrivilegeRows int
	restrictionColumnBytes                                 int
}{
	accounts:               100_000,
	privilegeKeys:          200_000,
	schemas:                200_000,
	scannedPrivilegeRows:   3_000_000,
	restrictionColumnBytes: tenantSnapshotRestrictionColumnCap,
}

// Snapshot outcomes, as logged in `tenant verification snapshot` and used
// as error classes.
const (
	snapshotOutcomeOK                 = "ok"
	snapshotOutcomeReadOnly           = "readOnly"
	snapshotOutcomeServerUUIDMismatch = "serverUUIDMismatch"
	snapshotOutcomeTooLarge           = "tooLarge"
	snapshotOutcomePartialRevokesOff  = "partialRevokesOff"
	snapshotOutcomeError              = "error"
)

var (
	// errSnapshotAuthorityMoved: the caller's authority is older than one
	// the cache has already been asked about. A wait.
	errSnapshotAuthorityMoved = &snapshotWaitError{outcome: snapshotOutcomeError, err: errors.New("the group's authority moved; re-reading the group")}
	// errSnapshotTooLarge: the group exceeds a retention cap. Verification
	// treats it as inconclusive. It is deterministic for the epoch, so it
	// is cached for tenantSnapshotTTL like a snapshot: the group is read
	// once per TTL, not once per tenant.
	errSnapshotTooLarge = errors.New("tenant verification snapshot exceeds its size limits")
	// errSnapshotPartialRevokesOff: the primary has partial_revokes=0. No
	// snapshot is kept: the caller whose read saw it takes the full path,
	// whose requirePartialRevokes enables the setting; callers that shared
	// the result wait. The error alone is then held while that one tenant's
	// reconcile runs (bounded by mysqlDatabaseReconcileBudget), so the
	// callers of later flights wait too instead of each flight sending one
	// more tenant down the full path: it is dropped as soon as the enabling
	// reconcile has confirmed partial_revokes=ON, and cut to
	// tenantSnapshotErrorTTL when that reconcile ends without doing so.
	errSnapshotPartialRevokesOff = errors.New("partial_revokes is OFF on the primary")
)

// snapshotWaitError is a wait-class snapshot failure: the primary cannot be
// read as the authority requires right now. It is never negative evidence.
// cached reports whether it is held for tenantSnapshotErrorTTL (dial
// failures, read-only and server_uuid mismatches are); a read that broke
// mid-stream is not, and is held for the group's back-off instead
// (tenantSnapshotCache.store).
type snapshotWaitError struct {
	outcome string
	cached  bool
	err     error
}

func (e *snapshotWaitError) Error() string { return e.err.Error() }
func (e *snapshotWaitError) Unwrap() error { return e.err }

func snapshotWait(outcome string, cached bool, format string, args ...any) error {
	return &snapshotWaitError{outcome: outcome, cached: cached, err: fmt.Errorf(format, args...)}
}

// snapshotOutcome classifies a snapshot read's result for the log line and
// the caches.
func snapshotOutcome(err error) string {
	var wait *snapshotWaitError
	switch {
	case err == nil:
		return snapshotOutcomeOK
	case errors.Is(err, errSnapshotTooLarge):
		return snapshotOutcomeTooLarge
	case errors.Is(err, errSnapshotPartialRevokesOff):
		return snapshotOutcomePartialRevokesOff
	case errors.As(err, &wait):
		return wait.outcome
	default:
		return snapshotOutcomeError
	}
}

// tenantSnapshotCohort is what one group-indexed List of the group's
// tenants says the snapshot must cover. A tenant, schema or username that
// is not in it is inconclusive for verification, never "absent".
type tenantSnapshotCohort struct {
	// schemas are spec.databaseName values.
	schemas map[string]bool
	// managed are the owner and users[] usernames the tenants record
	// (status): accounts whose password the snapshot reads.
	managed map[string]bool
	// granted are spec.grants[] usernames. A granted name that no tenant
	// manages is read for existence and restrictions only: no auth
	// material for shared principals.
	granted map[string]bool
	// tenants maps each tenant's UID to its lastAppliedHash when the
	// cohort was built.
	tenants map[types.UID]string
	// stale are the live tenants that are Ready, or Pending for
	// PrimaryNotVerified, with a receipt for another epoch: the tenants
	// the sweep of this epoch has to verify (the unverified set's seed).
	stale []types.UID
}

func buildTenantSnapshotCohort(items []v1beta1.MysqlDatabase, epoch string) *tenantSnapshotCohort {
	c := &tenantSnapshotCohort{
		schemas: make(map[string]bool, len(items)),
		managed: make(map[string]bool, len(items)),
		granted: make(map[string]bool),
		tenants: make(map[types.UID]string, len(items)),
	}
	for i := range items {
		mdb := &items[i]
		c.tenants[mdb.UID] = mdb.Status.LastAppliedHash
		if mdb.DeletionTimestamp.IsZero() && mdb.Status.VerifiedEpoch != epoch && tenantAwaitsVerification(&mdb.Status) {
			c.stale = append(c.stale, mdb.UID)
		}
		if mdb.Spec.DatabaseName != "" {
			c.schemas[mdb.Spec.DatabaseName] = true
		}
		for _, name := range recordedUsernames(&mdb.Status) {
			c.managed[name] = true
		}
		for _, g := range mdb.Spec.Grants {
			if g.Username != "" {
				c.granted[g.Username] = true
			}
		}
	}
	return c
}

// tenantAwaitsVerification reports whether a tenant's phase makes it a
// candidate for verification: Ready, or parked Pending by the
// verification bound.
func tenantAwaitsVerification(st *v1beta1.MysqlDatabaseStatus) bool {
	switch st.Phase {
	case v1beta1.MysqlDatabasePhaseReady:
		return true
	case v1beta1.MysqlDatabasePhasePending:
		c := meta.FindStatusCondition(st.Conditions, v1beta1.ConditionReady)
		return c != nil && c.Reason == v1beta1.ReasonPrimaryNotVerified
	}
	return false
}

// snapshotAccount is one mysql.user row of a cohort username.
type snapshotAccount struct {
	// managed: read by the managed-account query, so the auth fields
	// below are valid. A grants[]-only row carries only existence and
	// restrictions.
	managed bool

	plugin string
	// authString is mysql.user.authentication_string as bytes (the salt is
	// binary, never text). Zeroed when the snapshot is evicted. Never
	// logged, never in an error, event, metric or status.
	authString       []byte
	passwordExpired  string
	passwordLifetime int64 // valid when passwordLifetimeSet
	// passwordLifetimeSet is false when mysql.user.password_lifetime is
	// NULL: the account follows @@default_password_lifetime.
	passwordLifetimeSet bool
	lastChanged         int64 // unix seconds, valid when lastChangedKnown
	lastChangedKnown    bool
	maxUserConnections  int64
	maxQuestions        int64

	// restrictions is the account's partial-revoke list, decoded as
	// repairTenantRestrictions decodes it, keeping only the entries on a
	// cohort schema spelling, indexed by restrictionKey (each key's entries
	// in column order): the only entries decide does not ignore for any
	// cohort tenant. restrictionsUndecodable when the JSON did not decode
	// (the repair then skips the account); restrictionsOversized when the
	// column exceeds tenantSnapshotLimits.restrictionColumnBytes and was not
	// decoded (the account is inconclusive: the repair decodes it itself).
	restrictions            map[string][]tenantRestriction
	restrictionsUndecodable bool
	restrictionsOversized   bool
}

// snapshotSchema is one SCHEMATA row of a cohort schema.
type snapshotSchema struct {
	characterSet string
	collation    string
}

// tenantSnapshot is the group's state as one read saw it. Privileges are
// stored compactly: accounts and schema spellings are interned to int32
// ids, and each (account, spelling) pair holds a schemaPrivilegeSet.
type tenantSnapshot struct {
	group     types.UID
	epoch     string
	startedAt time.Time

	serverUUID              string
	lowerCaseTableNames     int
	defaultCollationUTF8MB4 string
	defaultPasswordLifetime int64
	// serverNow is UNIX_TIMESTAMP() on the server, for password age. It is
	// read by Q0, the read's first statement, so it is the server's time at
	// startedAt (passwordAgeNow carries it forward).
	serverNow int64
	// now is the local clock passwordAgeNow measures the snapshot's age
	// with; nil means time.Now. readGroupSnapshot sets the reconciler's.
	now func() time.Time

	charsetDefaults map[string]string
	// schemas is keyed by schemaKey (folded on lower_case_table_names
	// servers).
	schemas map[string]snapshotSchema
	// accounts is keyed by user and lowercased host.
	accounts map[mysqlAccount]*snapshotAccount

	grantor mysqlAccount
	// grantorRestrictions are the operator account's own restrictions,
	// filtered and indexed as snapshotAccount.restrictions are.
	grantorRestrictions            map[string][]tenantRestriction
	grantorRestrictionsUndecodable bool
	grantorRestrictionsOversized   bool

	granteeIDs  map[string]int32
	schemaIDs   map[string]int32
	privileges  map[[2]int32]schemaPrivilegeSet
	unsupported map[[2]int32]string

	cohort *tenantSnapshotCohort

	stats tenantSnapshotStats

	// mu guards evicted and authString contents: verification holds the
	// read lock while it uses the snapshot, eviction takes the write lock
	// to zero the auth bytes, so a verification in flight never sees them
	// half-zeroed.
	mu      sync.RWMutex
	evicted bool

	// res is the snapshot's share of the process's snapshot budget. zero
	// releases it, after the last verification using the snapshot let go:
	// exactly once whichever way the snapshot ends (a failed read, an
	// eviction, a result the cache declined, the cache closing).
	res *snapshotReservation
	// cohortKeys is, during the read only, every cohort schema spelling as
	// a restriction key (restrictionKey, which folds exactly as grantRowKey
	// matches SCHEMA_PRIVILEGES rows): the restriction entries and the
	// privilege rows the read keeps. Charged transiently (cohortKeysBytes)
	// and dropped when the read ends.
	cohortKeys      map[string]bool
	cohortKeysBytes int64
}

type tenantSnapshotStats struct {
	schemas       int
	accounts      int
	privilegeRows int
	scanned       int
}

// acquire takes the snapshot for one verification; false means it was
// evicted (its auth bytes are zeroed) and must not be used: the caller
// fetches a fresh one or waits. Every true acquire is paired with release.
func (s *tenantSnapshot) acquire() bool {
	s.mu.RLock()
	if s.evicted {
		s.mu.RUnlock()
		return false
	}
	return true
}

func (s *tenantSnapshot) release() { s.mu.RUnlock() }

// zero overwrites every authentication_string held and marks the snapshot
// evicted. Best effort: copies the database driver made while reading are
// outside the operator's control.
func (s *tenantSnapshot) zero() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.evicted {
		return
	}
	s.evicted = true
	for _, a := range s.accounts {
		clear(a.authString)
		a.authString = nil
	}
	s.res.release()
}

// fold reports whether the server folds schema names
// (lower_case_table_names != 0).
func (s *tenantSnapshot) fold() bool { return s.lowerCaseTableNames != 0 }

// charge accounts n bytes to the snapshot's reservation before what they
// estimate is retained; a refusal is returned as the read's error
// (budgetError).
func (s *tenantSnapshot) charge(n int64) error {
	if err := s.res.charge(n); err != nil {
		return budgetError(err, s.res.b)
	}
	return nil
}

// passwordAgeNow is the server time a password's age is judged at: the
// server's clock at the read plus the time since (rounded up), plus one
// snapshot TTL of margin. A snapshot certifies tenants for up to a TTL
// after its read, so judging every password at the read's own instant would
// certify one that reaches its lifetime in that window instead of letting
// the apply renew it; the margin errs toward a repair.
func (s *tenantSnapshot) passwordAgeNow() int64 {
	now := time.Now
	if s.now != nil {
		now = s.now
	}
	elapsed := now().Sub(s.startedAt)
	if elapsed < 0 {
		elapsed = 0
	}
	return s.serverNow + int64(math.Ceil(elapsed.Seconds())) + int64(tenantSnapshotTTL/time.Second)
}

func (s *tenantSnapshot) schemaKey(name string) string {
	if s.lowerCaseTableNames != 0 {
		return strings.ToLower(name)
	}
	return name
}

func (s *tenantSnapshot) account(user, host string) *snapshotAccount {
	return s.accounts[mysqlAccount{user: user, host: strings.ToLower(host)}]
}

// heldPrivileges is the snapshot's heldPrivilegesFunc: the privileges the
// read saw for account on one schema spelling, looked up with grantRowKey
// exactly as schemaGrantPrivilegesQuery matches rows. A row with a
// privilege outside the allowlist is an error, as it is for the live read.
func (s *tenantSnapshot) heldPrivileges(_ context.Context, database string, account mysqlAccount) ([]string, error) {
	grantee, schema := grantRowKey(account, database, s.lowerCaseTableNames)
	aid, ok := s.granteeIDs[grantee]
	if !ok {
		return nil, nil
	}
	sid, ok := s.schemaIDs[schema]
	if !ok {
		return nil, nil
	}
	key := [2]int32{aid, sid}
	if p, bad := s.unsupported[key]; bad {
		return nil, fmt.Errorf("unsupported schema privilege %q for %s", p, account)
	}
	return s.privileges[key].names(), nil
}

// Snapshot statements. Q3 and Q3g are completed with one placeholder per
// username of a chunk.
const (
	snapshotServerQuery = "SELECT @@server_uuid, @@GLOBAL.super_read_only, @@GLOBAL.read_only, @@GLOBAL.partial_revokes, " +
		"@@GLOBAL.lower_case_table_names, @@GLOBAL.default_collation_for_utf8mb4, " +
		"@@GLOBAL.default_password_lifetime, UNIX_TIMESTAMP()"
	snapshotCharsetsQuery         = "SELECT CHARACTER_SET_NAME, DEFAULT_COLLATE_NAME FROM information_schema.CHARACTER_SETS"
	snapshotSchemataQuery         = "SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA"
	snapshotManagedAccountsPrefix = "SELECT User, Host, plugin, authentication_string, password_expired, " +
		"password_lifetime, UNIX_TIMESTAMP(password_last_changed), " +
		"max_user_connections, max_questions, " +
		"COALESCE(JSON_EXTRACT(User_attributes, '$.Restrictions'), JSON_ARRAY()) " +
		"FROM mysql.user WHERE User IN ("
	// The grants[]-only shape reads existence and restrictions, never auth
	// material. Restrictions are read because repairTenantRestrictions
	// covers grants[] principals' '%' accounts too (recordedTenantAccounts).
	snapshotGrantedAccountsPrefix = "SELECT User, Host, " +
		"COALESCE(JSON_EXTRACT(User_attributes, '$.Restrictions'), JSON_ARRAY()) " +
		"FROM mysql.user WHERE User IN ("
	// snapshotPrivilegesQuery is bounded on the server: one row past the
	// scan cap is enough to know the cap tripped, and a capped read must
	// not stream (or drain on close) millions of rows it will not keep.
	snapshotPrivilegesQuery = "SELECT GRANTEE, TABLE_SCHEMA, PRIVILEGE_TYPE FROM information_schema.SCHEMA_PRIVILEGES LIMIT ?"
)

// readTenantSnapshot reads the group's snapshot over q, which must be one
// pinned session (a *sql.Conn). wantUUID is the authority's server_uuid: a
// server that answers with another identity, or is still read-only, is a
// wait. startedAt is when the read began, which the TTL runs from.
func readTenantSnapshot(ctx context.Context, q sqlQuerier, cohort *tenantSnapshotCohort, group types.UID, epoch, wantUUID string, startedAt time.Time) (*tenantSnapshot, error) {
	return readTenantSnapshotCharged(ctx, q, cohort, group, epoch, wantUUID, startedAt, nil)
}

// readTenantSnapshotCharged is readTenantSnapshot charging every retained
// byte to res (nil: no budget). The snapshot owns res from here on: a
// failed read releases it at once, a successful one when the snapshot is
// zeroed.
func readTenantSnapshotCharged(ctx context.Context, q sqlQuerier, cohort *tenantSnapshotCohort, group types.UID, epoch, wantUUID string, startedAt time.Time, res *snapshotReservation) (*tenantSnapshot, error) {
	s := &tenantSnapshot{
		group:     group,
		epoch:     epoch,
		startedAt: startedAt,
		cohort:    cohort,
		accounts:  make(map[mysqlAccount]*snapshotAccount),
		schemas:   make(map[string]snapshotSchema),
		res:       res,
	}
	ok := false
	defer func() {
		if !ok {
			s.zero()
		}
	}()

	// The snapshot itself and the cohort it retains, before the first
	// statement.
	if err := s.charge(sizeofTenantSnapshot + snapshotFixedBytes + estimateCohort(cohort)); err != nil {
		return nil, err
	}
	if err := s.readServer(ctx, q, wantUUID); err != nil {
		return nil, err
	}
	if err := s.readCharsets(ctx, q); err != nil {
		return nil, err
	}
	if err := s.buildCohortKeys(); err != nil {
		return nil, err
	}
	if err := s.readGrantor(ctx, q); err != nil {
		return nil, err
	}
	if err := s.readSchemata(ctx, q); err != nil {
		return nil, err
	}
	if err := s.readAccounts(ctx, q); err != nil {
		return nil, err
	}
	if err := s.readPrivileges(ctx, q); err != nil {
		return nil, err
	}
	s.cohortKeys = nil
	s.res.uncharge(s.cohortKeysBytes)
	s.cohortKeysBytes = 0
	ok = true
	return s, nil
}

// buildCohortKeys computes cohortKeys: restrictionKey of every
// grantDatabaseSpellings form of every cohort schema. readServer has run,
// so the server's folding is known.
func (s *tenantSnapshot) buildCohortKeys() error {
	s.cohortKeys = make(map[string]bool, 2*len(s.cohort.schemas))
	for name := range s.cohort.schemas {
		for _, form := range grantDatabaseSpellings(name) {
			key := restrictionKey(s.fold(), form)
			if s.cohortKeys[key] {
				continue
			}
			n := estimateStringKeyEntry(key, 1)
			if err := s.charge(n); err != nil {
				return err
			}
			s.cohortKeysBytes += n
			s.cohortKeys[key] = true
		}
	}
	return nil
}

// keepRestriction is decodeCohortRestrictions' filter: a restriction on a
// cohort schema spelling.
func (s *tenantSnapshot) keepRestriction(key string) bool { return s.cohortKeys[key] }

// decodeRestrictions decodes one restriction column for the snapshot,
// filtered to cohort keys. A column within the per-column limit is charged
// transiently while it is decoded (so a large one cannot pass unseen):
// charged reports that, and the caller returns len(raw) with uncharge once
// it has charged what it retains besides the index. The index itself is
// charged while it is decoded, entry by entry, before each is kept
// (decodeCohortRestrictions): a refusal stops the decode there.
func (s *tenantSnapshot) decodeRestrictions(raw []byte) (byKey map[string][]tenantRestriction, undecodable, oversized, charged bool, err error) {
	if len(raw) > tenantSnapshotLimits.restrictionColumnBytes {
		return nil, false, true, false, nil
	}
	if err := s.charge(int64(len(raw))); err != nil {
		return nil, false, false, false, err
	}
	byKey, undecodable, oversized, err = decodeCohortRestrictions(raw, s.fold(), s.keepRestriction, tenantSnapshotLimits.restrictionColumnBytes, s.res)
	if err != nil {
		return nil, false, false, false, budgetError(err, s.res.b)
	}
	return byKey, undecodable, oversized, true, nil
}

func snapshotQueryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, tenantSnapshotQueryDeadline)
}

func (s *tenantSnapshot) readServer(ctx context.Context, q sqlQuerier, wantUUID string) error {
	qctx, cancel := snapshotQueryContext(ctx)
	defer cancel()
	var superReadOnly, readOnly, partialRevokes int
	var serverNow sql.NullString
	if err := q.QueryRowContext(qctx, snapshotServerQuery).Scan(&s.serverUUID, &superReadOnly, &readOnly, &partialRevokes,
		&s.lowerCaseTableNames, &s.defaultCollationUTF8MB4, &s.defaultPasswordLifetime, &serverNow); err != nil {
		return fmt.Errorf("read server settings: %w", err)
	}
	if s.serverUUID != wantUUID {
		return snapshotWait(snapshotOutcomeServerUUIDMismatch, true,
			"the primary answers as server %s, not the server %s the group reports for its active site", s.serverUUID, wantUUID)
	}
	if superReadOnly != 0 || readOnly != 0 {
		return snapshotWait(snapshotOutcomeReadOnly, true, "the primary is still read-only")
	}
	if partialRevokes == 0 {
		return errSnapshotPartialRevokesOff
	}
	now, known := parseUnixSeconds(serverNow)
	if !known {
		return fmt.Errorf("read server settings: UNIX_TIMESTAMP() returned no value")
	}
	s.serverNow = now
	return nil
}

func (s *tenantSnapshot) readCharsets(ctx context.Context, q sqlQuerier) error {
	qctx, cancel := snapshotQueryContext(ctx)
	defer cancel()
	rows, err := q.QueryContext(qctx, snapshotCharsetsQuery)
	if err != nil {
		return fmt.Errorf("read character sets: %w", err)
	}
	defer rows.Close()
	s.charsetDefaults = make(map[string]string)
	for rows.Next() {
		var name, collation string
		if err := rows.Scan(&name, &collation); err != nil {
			return fmt.Errorf("read character sets: %w", err)
		}
		if err := s.charge(estimateStringKeyEntry(name, sizeofString) + estimateBytes(len(collation))); err != nil {
			return budgetStop(cancel, err)
		}
		s.charsetDefaults[name] = collation
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read character sets: %w", err)
	}
	return nil
}

// readGrantor reads the operator account's own restrictions with the very
// query repairTenantRestrictions uses, keeping those on cohort schema
// spellings (the only ones newTenantRestrictionScope looks at for a cohort
// tenant). A JSON that does not decode makes the repair skip every lift, so
// it is recorded, not an error; so is a column over the per-column limit,
// which makes the restriction check inconclusive for every tenant.
func (s *tenantSnapshot) readGrantor(ctx context.Context, q sqlQuerier) error {
	qctx, cancel := snapshotQueryContext(ctx)
	defer cancel()
	var raw []byte
	if err := q.QueryRowContext(qctx, tenantGrantorRestrictionsQuery).Scan(&s.grantor.user, &s.grantor.host, &raw); err != nil {
		return fmt.Errorf("read grantor restrictions: %w", err)
	}
	byKey, undecodable, oversized, charged, err := s.decodeRestrictions(raw)
	if err != nil {
		return err
	}
	if charged {
		defer s.res.uncharge(int64(len(raw)))
	}
	// The index was charged while it was decoded.
	if err := s.charge(estimateBytes(len(s.grantor.user)) + estimateBytes(len(s.grantor.host))); err != nil {
		return err
	}
	s.grantorRestrictions, s.grantorRestrictionsUndecodable, s.grantorRestrictionsOversized = byKey, undecodable, oversized
	return nil
}

func (s *tenantSnapshot) readSchemata(ctx context.Context, q sqlQuerier) error {
	// want is transient: charged for the statement, returned after it.
	var wantBytes int64
	for name := range s.cohort.schemas {
		wantBytes += estimateStringKeyEntry(s.schemaKey(name), 1)
	}
	if err := s.charge(wantBytes); err != nil {
		return err
	}
	defer s.res.uncharge(wantBytes)
	want := make(map[string]bool, len(s.cohort.schemas))
	for name := range s.cohort.schemas {
		want[s.schemaKey(name)] = true
	}
	qctx, cancel := snapshotQueryContext(ctx)
	defer cancel()
	rows, err := q.QueryContext(qctx, snapshotSchemataQuery)
	if err != nil {
		return fmt.Errorf("read schemata: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, charset, collation string
		if err := rows.Scan(&name, &charset, &collation); err != nil {
			return fmt.Errorf("read schemata: %w", err)
		}
		key := s.schemaKey(name)
		if !want[key] {
			continue
		}
		if len(s.schemas) >= tenantSnapshotLimits.schemas {
			return tooLarge(cancel)
		}
		sc := snapshotSchema{characterSet: charset, collation: collation}
		if err := s.charge(estimateSchema(key, sc)); err != nil {
			return budgetStop(cancel, err)
		}
		s.schemas[key] = sc
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read schemata: %w", err)
	}
	s.stats.schemas = len(s.schemas)
	return nil
}

func (s *tenantSnapshot) readAccounts(ctx context.Context, q sqlQuerier) error {
	managed := sortedSetKeys(s.cohort.managed)
	var grantedOnly []string
	for _, name := range sortedSetKeys(s.cohort.granted) {
		if !s.cohort.managed[name] {
			grantedOnly = append(grantedOnly, name)
		}
	}
	for chunk := range slices.Chunk(managed, tenantSnapshotUserChunk) {
		if err := s.readAccountChunk(ctx, q, snapshotManagedAccountsPrefix, chunk, true); err != nil {
			return err
		}
	}
	for chunk := range slices.Chunk(grantedOnly, tenantSnapshotUserChunk) {
		if err := s.readAccountChunk(ctx, q, snapshotGrantedAccountsPrefix, chunk, false); err != nil {
			return err
		}
	}
	s.stats.accounts = len(s.accounts)
	return nil
}

func (s *tenantSnapshot) readAccountChunk(ctx context.Context, q sqlQuerier, prefix string, users []string, managed bool) error {
	args := make([]any, len(users))
	for i, u := range users {
		args[i] = u
	}
	query := prefix + strings.TrimSuffix(strings.Repeat("?, ", len(users)), ", ") + ")"
	qctx, cancel := snapshotQueryContext(ctx)
	defer cancel()
	rows, err := q.QueryContext(qctx, query, args...)
	if err != nil {
		return fmt.Errorf("read tenant accounts: %w", err)
	}
	defer rows.Close()
	// RawBytes: a restriction column can be megabytes, and only the cohort
	// entries decoded from it are retained.
	var restrictions sql.RawBytes
	for rows.Next() {
		a := &snapshotAccount{managed: managed}
		var user, host string
		if managed {
			var lifetime, lastChanged sql.NullString
			if err := rows.Scan(&user, &host, &a.plugin, &a.authString, &a.passwordExpired, &lifetime, &lastChanged,
				&a.maxUserConnections, &a.maxQuestions, &restrictions); err != nil {
				clear(a.authString)
				return fmt.Errorf("read tenant accounts: %w", err)
			}
			if lifetime.Valid {
				n, err := strconv.ParseInt(lifetime.String, 10, 64)
				if err != nil {
					clear(a.authString)
					return fmt.Errorf("read tenant accounts: password_lifetime of %s@%s is not an integer", user, host)
				}
				a.passwordLifetime, a.passwordLifetimeSet = n, true
			}
			a.lastChanged, a.lastChangedKnown = parseUnixSeconds(lastChanged)
		} else if err := rows.Scan(&user, &host, &restrictions); err != nil {
			return fmt.Errorf("read tenant accounts: %w", err)
		}
		var charged bool
		var err error
		a.restrictions, a.restrictionsUndecodable, a.restrictionsOversized, charged, err = s.decodeRestrictions(restrictions)
		if err != nil {
			clear(a.authString)
			return budgetStop(cancel, err)
		}
		key := mysqlAccount{user: user, host: strings.ToLower(host)}
		if prev := s.accounts[key]; prev != nil {
			// Two rows for one account cannot come from mysql.user; keep
			// neither verdict ambiguous.
			clear(prev.authString)
			clear(a.authString)
			return fmt.Errorf("read tenant accounts: duplicate row for %s", key)
		}
		if len(s.accounts) >= tenantSnapshotLimits.accounts {
			clear(a.authString)
			return tooLarge(cancel)
		}
		// The restriction index was charged while it was decoded.
		err = s.charge(estimateAccount(key, a))
		if charged {
			s.res.uncharge(int64(len(restrictions)))
		}
		if err != nil {
			clear(a.authString)
			return budgetStop(cancel, err)
		}
		s.accounts[key] = a
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read tenant accounts: %w", err)
	}
	return nil
}

// readPrivileges streams SCHEMA_PRIVILEGES and keeps only the rows of
// cohort accounts that exist on cohort schema spellings (every
// grantDatabaseSpellings form, folded as the server folds). Other rows are
// counted and dropped without retention.
func (s *tenantSnapshot) readPrivileges(ctx context.Context, q sqlQuerier) error {
	s.granteeIDs = make(map[string]int32, len(s.accounts))
	for key := range s.accounts {
		grantee, _ := grantRowKey(key, "", 0)
		if err := s.charge(estimateStringKeyEntry(grantee, sizeofInt32)); err != nil {
			return err
		}
		s.granteeIDs[grantee] = int32(len(s.granteeIDs))
	}
	// The cohort's schema spellings as SCHEMA_PRIVILEGES stores them:
	// grantRowKey folds a schema exactly as restrictionKey does, so they
	// are the cohort keys.
	spellings := s.cohortKeys
	s.schemaIDs = make(map[string]int32)
	s.privileges = make(map[[2]int32]schemaPrivilegeSet)
	s.unsupported = make(map[[2]int32]string)

	qctx, cancel := snapshotQueryContext(ctx)
	defer cancel()
	rows, err := q.QueryContext(qctx, snapshotPrivilegesQuery, tenantSnapshotLimits.scannedPrivilegeRows+1)
	if err != nil {
		return fmt.Errorf("read schema privileges: %w", err)
	}
	defer rows.Close()
	// RawBytes: up to millions of rows stream through here, and only cohort
	// rows are retained (copied by the string conversions below).
	var grantee, schema, privilege sql.RawBytes
	for rows.Next() {
		if err := rows.Scan(&grantee, &schema, &privilege); err != nil {
			return fmt.Errorf("read schema privileges: %w", err)
		}
		s.stats.scanned++
		if s.stats.scanned > tenantSnapshotLimits.scannedPrivilegeRows {
			return tooLarge(cancel)
		}
		aid, ok := s.granteeIDs[string(grantee)]
		if !ok || !spellings[string(schema)] {
			continue
		}
		sid, ok := s.schemaIDs[string(schema)]
		if !ok {
			if err := s.charge(estimateStringKeyEntry(string(schema), sizeofInt32)); err != nil {
				return budgetStop(cancel, err)
			}
			sid = int32(len(s.schemaIDs))
			s.schemaIDs[string(schema)] = sid
		}
		key := [2]int32{aid, sid}
		_, seen := s.privileges[key]
		if !seen && len(s.privileges) >= tenantSnapshotLimits.privilegeKeys {
			return tooLarge(cancel)
		}
		if !seen {
			if err := s.charge(estimateMapEntry(sizeofPrivilegeKey, sizeofPrivilegeSet)); err != nil {
				return budgetStop(cancel, err)
			}
		}
		held := s.privileges[key]
		if err := collectSchemaPrivilege(&held, string(privilege)); err != nil {
			if _, dup := s.unsupported[key]; !dup {
				if err := s.charge(estimateMapEntry(sizeofPrivilegeKey, sizeofString) + estimateBytes(len(privilege))); err != nil {
					return budgetStop(cancel, err)
				}
			}
			s.unsupported[key] = string(privilege)
		}
		s.privileges[key] = held
		s.stats.privilegeRows++
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read schema privileges: %w", err)
	}
	return nil
}

// tooLarge ends a read loop on a cap: it cancels the statement's context
// before the deferred rows.Close runs (defers run last-in first-out, so
// Close would otherwise come first), because closing an unfinished result
// set makes the driver read the rest of it, which is exactly the volume the
// cap exists to avoid. Cancelling makes the driver abandon the session
// instead; the snapshot's session is not reused after a failed read.
func tooLarge(cancel context.CancelFunc) error {
	cancel()
	return errSnapshotTooLarge
}

// parseUnixSeconds reads a UNIX_TIMESTAMP() value, which MySQL returns as
// an integer or, for an expression with fractional seconds, a decimal.
// Fractions are truncated. NULL is unknown.
func parseUnixSeconds(v sql.NullString) (int64, bool) {
	if !v.Valid || v.String == "" {
		return 0, false
	}
	if n, err := strconv.ParseInt(v.String, 10, 64); err == nil {
		return n, true
	}
	f, err := strconv.ParseFloat(v.String, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return int64(f), true
}

// tenantSnapshotKey identifies what a snapshot may certify: tenants of one
// group, against one authority epoch, on one server.
type tenantSnapshotKey struct {
	group      types.UID
	epoch      string
	serverUUID string
}

func (k tenantSnapshotKey) flight() string {
	return string(k.group) + "/" + k.epoch + "/" + k.serverUUID
}

type tenantSnapshotEntry struct {
	key  tenantSnapshotKey
	snap *tenantSnapshot
	stop func() bool
}

type tenantSnapshotFailure struct {
	key tenantSnapshotKey
	err error
	at  time.Time
	// ttl is how long the failure is held from at.
	ttl time.Duration
	// attempt identifies a held errSnapshotPartialRevokesOff's enabling
	// attempt: only that attempt may end the hold.
	attempt uint64
}

// tenantSnapshotStreak counts a group's consecutive mid-stream read
// failures for one key, for the back-off.
type tenantSnapshotStreak struct {
	key tenantSnapshotKey
	n   int
}

type tenantEpochKey struct {
	group types.UID
	epoch string
}

// tenantSnapshotCache holds at most one snapshot per group, filled through
// singleflight so the tenants of a group that reconcile together share one
// read. The read runs in the first caller's goroutine (a reconcile
// worker), so nothing outlives the controller.
type tenantSnapshotCache struct {
	ttl       time.Duration
	errTTL    time.Duration
	now       func() time.Time
	afterFunc func(time.Duration, func()) func() bool
	// life is the reconciler's lifetime: a read in flight is cancelled
	// when it ends (the manager is stopping), so a slow read does not hold
	// a worker, and the leader lease, past the graceful-shutdown budget.
	life context.Context

	flights singleflight.Group

	mu        sync.Mutex
	entries   map[types.UID]*tenantSnapshotEntry
	failures  map[types.UID]tenantSnapshotFailure
	attempts  uint64
	streaks   map[types.UID]tenantSnapshotStreak
	attempted map[tenantEpochKey]bool
	// current is, per group, the newest authority a verification asked
	// about (noteAuthority). A key of another epoch is a late caller's: it
	// reads nothing, and its store, eviction or failure cannot touch the
	// current epoch's snapshot or partial_revokes hold.
	current map[types.UID]authorityToken
	// lastMutation is when a full apply last issued a statement for a
	// tenant (successful or not). A snapshot that started before it is not
	// used for that tenant.
	lastMutation map[types.UID]time.Time
	// nextPrune is when noteMutation may next scan lastMutation for
	// expired entries; prunes counts the scans (tests).
	nextPrune time.Time
	prunes    int

	// lastCharge is, per group, the budget its last successful read
	// needed at its peak: the headroom precheck (admitRead) refuses a read
	// that would not fit before it sends any SQL.
	lastCharge map[types.UID]int64
	// jitter spreads an overBudget back-off (overBudgetJitter); tests
	// replace it.
	jitter func(time.Duration) time.Duration
	// closed: the manager stopped (evictAll). A read that finishes later
	// is zeroed by store instead of cached.
	closed bool
	// incarnations is, per group, the identity of the group's state in the
	// cache since it was last forgotten (forgetGroup): a fill records it
	// before it reads, and store keeps the result only while it is still
	// the group's. A fill that was in flight when the group was deleted
	// finishes later; without this its store would find no authority
	// (forgetGroup dropped it, and an absent one counts as current) and
	// re-create the deleted group's snapshot, budget charge, charge history
	// and attempt records. forgetGroup drops the entry instead of keeping a
	// tombstone, so the map is bounded by the live groups.
	incarnations    map[types.UID]uint64
	lastIncarnation uint64
}

func newTenantSnapshotCache(now func() time.Time) *tenantSnapshotCache {
	if now == nil {
		now = time.Now
	}
	return &tenantSnapshotCache{
		ttl:    tenantSnapshotTTL,
		errTTL: tenantSnapshotErrorTTL,
		now:    now,
		afterFunc: func(d time.Duration, f func()) func() bool {
			return time.AfterFunc(d, f).Stop
		},
		life:         context.Background(),
		entries:      make(map[types.UID]*tenantSnapshotEntry),
		failures:     make(map[types.UID]tenantSnapshotFailure),
		streaks:      make(map[types.UID]tenantSnapshotStreak),
		attempted:    make(map[tenantEpochKey]bool),
		current:      make(map[types.UID]authorityToken),
		lastMutation: make(map[types.UID]time.Time),
		lastCharge:   make(map[types.UID]int64),
		jitter:       overBudgetJitter,
		incarnations: make(map[types.UID]uint64),
	}
}

// incarnationLocked returns the group's incarnation, starting one for a
// group the cache holds none for. Called with c.mu held.
func (c *tenantSnapshotCache) incarnationLocked(group types.UID) uint64 {
	inc, ok := c.incarnations[group]
	if !ok {
		c.lastIncarnation++
		inc = c.lastIncarnation
		c.incarnations[group] = inc
	}
	return inc
}

// admitRead is the headroom precheck of a group's read, before any SQL: a
// group whose last successful read needed more than the budget has free
// now is refused at once (overBudget, a wait on the group's back-off)
// rather than read until its charge fails. A group with no history, or no
// budget, always starts.
func (c *tenantSnapshotCache) admitRead(group types.UID, b *tenantSnapshotBudget) error {
	if b == nil {
		return nil
	}
	c.mu.Lock()
	need, ok := c.lastCharge[group]
	c.mu.Unlock()
	if !ok {
		return nil
	}
	if free := b.headroom(); need > free {
		limit, used, _ := b.stats()
		return &snapshotWaitError{outcome: snapshotOutcomeOverBudget, err: fmt.Errorf(
			"%w: the group's last snapshot needed %d bytes and %d of %d are in use; retrying on the group's back-off",
			errBudgetContention, need, used, limit)}
	}
	return nil
}

// get returns the group's snapshot for key, reading it with fill when no
// usable one is cached. ran reports whether this caller's fill produced
// the result: only that caller acts on errSnapshotPartialRevokesOff by
// taking the full path; the callers that shared it wait.
//
// fill runs with context.WithoutCancel(ctx) bounded by
// tenantSnapshotDeadline, so one caller's cancellation cannot fail the
// others that share the read; it keeps ctx's values (the reconcile's
// logger). It is cancelled when the cache's lifetime ends.
func (c *tenantSnapshotCache) get(ctx context.Context, key tenantSnapshotKey, fill func(context.Context) (*tenantSnapshot, error)) (snap *tenantSnapshot, ran bool, err error) {
	return c.getAfter(ctx, key, time.Time{}, fill)
}

// getAfter is get for a caller that needs a snapshot whose read started
// after notBefore (zero: any): a tenant whose own full path wrote at
// notBefore cannot be certified by an older read (usableFor), so a cached
// one is not used for it and a fresh read is started instead. The cached
// entry stays for the other tenants until the fresh read replaces it.
func (c *tenantSnapshotCache) getAfter(ctx context.Context, key tenantSnapshotKey, notBefore time.Time, fill func(context.Context) (*tenantSnapshot, error)) (snap *tenantSnapshot, ran bool, err error) {
	if snap, err, ok := c.lookup(key, notBefore); ok {
		return snap, false, err
	}
	v, err, _ := c.flights.Do(key.flight(), func() (any, error) {
		if snap, err, ok := c.lookup(key, notBefore); ok {
			return snap, err
		}
		ran = true
		c.mu.Lock()
		inc := c.incarnationLocked(key.group)
		c.mu.Unlock()
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tenantSnapshotDeadline)
		defer cancel()
		stop := context.AfterFunc(c.life, cancel)
		defer stop()
		snap, err := fill(fctx)
		c.storeFill(key, inc, snap, err)
		return snap, err
	})
	snap, _ = v.(*tenantSnapshot)
	return snap, ran, err
}

// lookup returns a cached snapshot (one whose read started after
// notBefore, when that is set), or a cached failure (wait-class, or
// errSnapshotTooLarge) for key. A cached entry for another epoch or server
// of the group is evicted: it can certify nothing any more.
func (c *tenantSnapshotCache) lookup(key tenantSnapshotKey, notBefore time.Time) (*tenantSnapshot, error, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.staleLocked(key) {
		// A late caller of an older epoch: it reads nothing (and evicts
		// nothing) and waits; its next reconcile sees the current group.
		return nil, errSnapshotAuthorityMoved, true
	}
	now := c.now()
	if e := c.entries[key.group]; e != nil {
		switch {
		case e.key != key || now.Sub(e.snap.startedAt) >= c.ttl:
			c.evictLocked(key.group)
		case !notBefore.IsZero() && !e.snap.startedAt.After(notBefore):
			// Too old for this caller; still good for the others.
		default:
			return e.snap, nil, true
		}
	}
	if f, ok := c.failures[key.group]; ok {
		if f.key == key && now.Sub(f.at) < f.ttl {
			return nil, f.err, true
		}
		delete(c.failures, key.group)
	}
	return nil, nil, false
}

// store records a read's result. A snapshot it does not cache (a stale
// epoch, already past its TTL, a closed cache, or returned with an error)
// is zeroed here, which releases its budget: the callers that shared the
// read then find it evicted and wait (acquire fails) instead of using
// evidence that certifies nothing for the current epoch. (The TTL case
// cannot occur in practice: the read's deadline is shorter than the TTL.)
//
// store records under the group's current incarnation (a result its
// caller read for the group as it is now); getAfter's fills use storeFill.
func (c *tenantSnapshotCache) store(key tenantSnapshotKey, snap *tenantSnapshot, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.storeLocked(key, c.incarnationLocked(key.group), snap, err)
}

// storeFill is store for a fill that began under the group's incarnation
// inc. If the group was forgotten since (it was deleted while the read was
// in flight), the result is zeroed, releasing its budget, and nothing is
// recorded: no snapshot, failure, back-off, attempt or charge history of a
// group that no longer exists.
func (c *tenantSnapshotCache) storeFill(key tenantSnapshotKey, inc uint64, snap *tenantSnapshot, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.storeLocked(key, inc, snap, err)
}

func (c *tenantSnapshotCache) storeLocked(key tenantSnapshotKey, inc uint64, snap *tenantSnapshot, err error) {
	if snap != nil && (err != nil || c.closed) {
		snap.zero()
		snap = nil
	}
	if cur, ok := c.incarnations[key.group]; !ok || cur != inc {
		// The group was forgotten while the read was in flight.
		if snap != nil {
			snap.zero()
		}
		return
	}
	if c.staleLocked(key) {
		// A read for an epoch the group has moved past finished late: it
		// may not replace, evict or fail the current epoch's state.
		if snap != nil {
			snap.zero()
		}
		return
	}
	if c.closed {
		return
	}
	now := c.now()
	c.attempted[tenantEpochKey{group: key.group, epoch: key.epoch}] = true
	if err != nil {
		// A read that failed, or found the server contradicting what the
		// cached snapshot was read under (another server_uuid, read-only,
		// partial_revokes OFF), leaves no older positive evidence usable
		// for anyone: the snapshot of the same key (group, epoch, server)
		// is evicted with it, so no tenant is certified from it after a
		// newer read said otherwise. (A failure of another key, a late
		// read of an older epoch, contradicts nothing it certifies.)
		if e := c.entries[key.group]; e != nil && e.key == key {
			c.evictLocked(key.group)
		}
		var wait *snapshotWaitError
		switch {
		case errors.Is(err, errSnapshotTooLarge):
			// Deterministic for the epoch: held as long as a snapshot
			// would be. No partial snapshot and no auth bytes are kept.
			c.failures[key.group] = tenantSnapshotFailure{key: key, err: err, at: now, ttl: c.ttl}
		case errors.Is(err, errSnapshotPartialRevokesOff):
			// Held for the callers of later flights, who get it with
			// ran == false and wait (see errSnapshotPartialRevokesOff),
			// for as long as the enabling reconcile can run: it ends the
			// hold itself (partialRevokesConfirmed, partialRevokesEnablerDone).
			c.attempts++
			c.failures[key.group] = tenantSnapshotFailure{key: key, err: err, at: now, ttl: mysqlDatabaseReconcileBudget, attempt: c.attempts}
		case errors.As(err, &wait) && wait.cached:
			c.failures[key.group] = tenantSnapshotFailure{key: key, err: err, at: now, ttl: c.errTTL}
		case errors.As(err, &wait):
			// Broke mid-stream: never negative evidence, but a primary that
			// cannot serve the read in time is not read again by every
			// caller. Back off per group: errTTL, doubled per consecutive
			// failure, capped at tenantVerifyWaitMax.
			streak := c.streaks[key.group]
			if streak.key != key {
				streak = tenantSnapshotStreak{key: key}
			}
			streak.n++
			c.streaks[key.group] = streak
			ttl := c.errTTL
			for range streak.n - 1 {
				if ttl *= 2; ttl >= tenantVerifyWaitMax {
					ttl = tenantVerifyWaitMax
					break
				}
			}
			if wait.outcome == snapshotOutcomeOverBudget {
				// Groups refused together (a site loss) must not retry
				// in lockstep.
				ttl = c.jitter(ttl)
			}
			c.failures[key.group] = tenantSnapshotFailure{key: key, err: err, at: now, ttl: ttl}
		}
		return
	}
	delete(c.streaks, key.group)
	if snap == nil {
		return
	}
	remaining := c.ttl - now.Sub(snap.startedAt)
	if remaining <= 0 {
		// Already too old to certify anything.
		snap.zero()
		return
	}
	if peak := snap.res.peakBytes(); peak > 0 {
		c.lastCharge[key.group] = peak
	}
	c.evictLocked(key.group)
	entry := &tenantSnapshotEntry{key: key, snap: snap}
	entry.stop = c.afterFunc(remaining, func() { c.evictEntry(key.group, entry) })
	c.entries[key.group] = entry
	delete(c.failures, key.group)
}

func (c *tenantSnapshotCache) evictEntry(group types.UID, entry *tenantSnapshotEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries[group] == entry {
		c.evictLocked(group)
	}
}

func (c *tenantSnapshotCache) evictLocked(group types.UID) {
	e := c.entries[group]
	if e == nil {
		return
	}
	delete(c.entries, group)
	if e.stop != nil {
		e.stop()
	}
	// Zero outside the cache lock's critical path would be nicer, but zero
	// waits only for verifications already holding the snapshot, which
	// never take the cache lock.
	e.snap.zero()
}

// evict drops the group's snapshot and zeroes its auth bytes: the sweep of
// the group drained, or the group is gone.
func (c *tenantSnapshotCache) evict(group types.UID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evictLocked(group)
	delete(c.failures, group)
	delete(c.streaks, group)
}

// partialRevokesConfirmed drops a held errSnapshotPartialRevokesOff of the
// group: a reconcile has just confirmed (or enabled) partial_revokes=ON on
// its primary, so the next caller reads again at once.
//
// Only a confirmation on the hold's own key (group, epoch, server) counts:
// a reconcile bound to an older authority says nothing about the server a
// newer hold is about.
func (c *tenantSnapshotCache) partialRevokesConfirmed(key tenantSnapshotKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if f, ok := c.failures[key.group]; ok && f.key == key && errors.Is(f.err, errSnapshotPartialRevokesOff) {
		delete(c.failures, key.group)
	}
}

// partialRevokesHold returns the enabling attempt of the hold on key: the
// caller whose read stored it (ran) asks right after its read, and passes
// it to partialRevokesEnablerDone. No other read of key can run while the
// hold stands, and a newer key's hold replaces it (then there is none).
func (c *tenantSnapshotCache) partialRevokesHold(key tenantSnapshotKey) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if f, ok := c.failures[key.group]; ok && f.key == key && errors.Is(f.err, errSnapshotPartialRevokesOff) {
		return f.attempt, true
	}
	return 0, false
}

// partialRevokesEnablerDone ends the enabling reconcile's hold. Whatever
// it achieved, the error is then held only for errTTL from now: a primary
// that refuses SET GLOBAL partial_revokes is retried by one tenant per
// errTTL, not one per flight; a confirmed ON has dropped the hold already.
// Only the attempt that holds it can end it: an older enabler finishing
// late does not shorten a newer hold.
func (c *tenantSnapshotCache) partialRevokesEnablerDone(key tenantSnapshotKey, attempt uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if f, ok := c.failures[key.group]; ok && f.key == key && f.attempt == attempt && errors.Is(f.err, errSnapshotPartialRevokesOff) {
		f.at, f.ttl = c.now(), c.errTTL
		c.failures[key.group] = f
	}
}

// forgetGroup drops everything held for a deleted group: its snapshot
// (zeroed), cached failures, back-off and per-epoch attempt records, its
// charge history, and its incarnation, so that a read still in flight for
// it is zeroed when it finishes instead of stored (storeFill).
func (c *tenantSnapshotCache) forgetGroup(group types.UID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.incarnations, group)
	c.evictLocked(group)
	delete(c.failures, group)
	delete(c.streaks, group)
	delete(c.current, group)
	delete(c.lastCharge, group)
	for k := range c.attempted {
		if k.group == group {
			delete(c.attempted, k)
		}
	}
}

// forgetTenant drops a deleted tenant's mutation record.
func (c *tenantSnapshotCache) forgetTenant(tenant types.UID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.lastMutation, tenant)
}

// evictAll closes the cache: the manager is shutting down. Every snapshot
// is evicted (zeroed, its budget released), and a read still in flight
// (its context is cancelled with the cache's lifetime) is zeroed by store
// when it returns instead of repopulating a stopped cache.
func (c *tenantSnapshotCache) evictAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for group := range c.entries {
		c.evictLocked(group)
	}
	clear(c.failures)
	clear(c.streaks)
}

// snapshotAttempted reports whether this process completed at least one
// snapshot read (success or error) for the group's epoch: the condition of
// the verification ceiling.
func (c *tenantSnapshotCache) snapshotAttempted(group types.UID, epoch string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.attempted[tenantEpochKey{group: group, epoch: epoch}]
}

// noteMutation records that a full apply of the tenant issued a statement
// at t. Entries older than twice the TTL can no longer veto any snapshot
// and are pruned, at most once per TTL: during a repair wave every entry is
// young, and scanning the whole map on each call would cost O(N^2) under
// the cache lock.
func (c *tenantSnapshotCache) noteMutation(tenant types.UID, t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastMutation[tenant] = t
	now := c.now()
	if len(c.lastMutation) > 1024 && !now.Before(c.nextPrune) {
		c.nextPrune = now.Add(c.ttl)
		c.prunes++
		cutoff := now.Add(-2 * c.ttl)
		for uid, at := range c.lastMutation {
			if at.Before(cutoff) {
				delete(c.lastMutation, uid)
			}
		}
	}
}

// mutatedAt is when a full apply of the tenant last issued a statement, zero
// when none is remembered.
func (c *tenantSnapshotCache) mutatedAt(tenant types.UID) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastMutation[tenant]
}

// usableFor reports whether snap may certify the tenant: no full apply of
// the tenant issued a statement at or after the snapshot's start.
func (c *tenantSnapshotCache) usableFor(snap *tenantSnapshot, tenant types.UID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	at, ok := c.lastMutation[tenant]
	return !ok || at.Before(snap.startedAt)
}

// noteAuthority admits tok as the group's current authority unless the
// cache has seen a newer one (by the group revision, as the books order
// authorities), and reports whether tok's epoch is current. Admitting a
// new epoch drops the other epochs' attempt records, so that map stays
// bounded by the number of groups.
func (c *tenantSnapshotCache) noteAuthority(group types.UID, tok authorityToken) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	cur, ok := c.current[group]
	switch {
	case ok && cur.epoch == tok.epoch:
		if tok.ordered && cur.ordered && tok.rv > cur.rv {
			c.current[group] = tok
		}
		return true
	case ok && !tok.newerThan(cur):
		return false
	}
	c.current[group] = tok
	for k := range c.attempted {
		if k.group == group && k.epoch != tok.epoch {
			delete(c.attempted, k)
		}
	}
	return true
}

// staleLocked reports a key of another epoch than the group's current one.
// Called with c.mu held.
func (c *tenantSnapshotCache) staleLocked(key tenantSnapshotKey) bool {
	cur, ok := c.current[key.group]
	return ok && cur.epoch != key.epoch
}

// contradicted records that a full path bound to key found its server
// contradicting the authority (another server_uuid, or partial_revokes OFF
// and not enableable): the cached snapshot of key is evicted, and wait,
// when set, is held for errTTL so other tenants wait instead of reading
// at once. A stale key touches nothing.
func (c *tenantSnapshotCache) contradicted(key tenantSnapshotKey, wait error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.staleLocked(key) {
		return
	}
	if e := c.entries[key.group]; e != nil && e.key == key {
		c.evictLocked(key.group)
	}
	if wait != nil {
		c.failures[key.group] = tenantSnapshotFailure{key: key, err: wait, at: c.now(), ttl: c.errTTL}
	}
}

func sortedSetKeys(m map[string]bool) []string {
	return slices.Sorted(maps.Keys(m))
}

// bulkDialer is the snapshot's dialer: OpenDB in tests (the same seam the
// full path uses), otherwise openMySQL with bulk-read timeouts. Credentials
// still come only from openAdminConnection.
func (r *MysqlDatabaseReconciler) bulkDialer() openMySQLContextFunc {
	if r.OpenDB != nil {
		return r.OpenDB.withContext()
	}
	return openMySQLWith(bulkReadDialOptions)
}

// readGroupSnapshot is the cache's fill for one group: it lists the group's
// tenants (one group-indexed List) for the cohort, opens one admin session
// with the bulk dialer, pins it, reads, and logs `tenant verification
// snapshot`. ctx carries the snapshot deadline.
//
// onCohort, when set, receives the cohort as soon as it is listed, also
// when the read then fails: the sweep tracker seeds its unverified set
// from it.
func (r *MysqlDatabaseReconciler) readGroupSnapshot(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, a tenantAuthority, now func() time.Time, onCohort func(*tenantSnapshotCohort)) (snap *tenantSnapshot, err error) {
	if now == nil {
		now = time.Now
	}
	startedAt := now()
	logger := log.FromContext(ctx)
	budget := r.snapshotBudget()
	res := budget.reserve(fg.UID)
	defer func() {
		outcome := snapshotOutcome(err)
		var stats tenantSnapshotStats
		if snap != nil {
			stats = snap.stats
		} else {
			// No snapshot holds the reservation: the read failed before
			// readTenantSnapshotCharged (which releases on failure), or
			// never charged.
			res.release()
		}
		elapsed := now().Sub(startedAt)
		metrics.MysqlDatabaseSnapshotDurationSeconds.WithLabelValues(fg.Namespace, fg.Name).Observe(elapsed.Seconds())
		if snap != nil {
			metrics.SetMysqlDatabaseSnapshotRows(fg.Namespace, fg.Name, stats.schemas, stats.accounts, stats.privilegeRows, stats.scanned)
		}
		switch {
		case errors.Is(err, errBudgetContention):
			metrics.MysqlDatabaseSnapshotBudgetRefusalsTotal.WithLabelValues(fg.Namespace, fg.Name, metrics.SnapshotBudgetRefusalContention).Inc()
		case errors.Is(err, errBudgetIntrinsic):
			metrics.MysqlDatabaseSnapshotBudgetRefusalsTotal.WithLabelValues(fg.Namespace, fg.Name, metrics.SnapshotBudgetRefusalIntrinsic).Inc()
		}
		// The reconcile's logger already carries the namespace (and the
		// tenant whose reconcile ran the read).
		kv := []any{
			"group", fg.Name, "site", a.site, "epoch", a.epoch,
			"outcome", outcome, "schemas", stats.schemas, "accounts", stats.accounts,
			"privilegeRows", stats.privilegeRows, "bytes", res.peakBytes(), "durationMs", elapsed.Milliseconds(),
		}
		if outcome == snapshotOutcomeError {
			kv = append(kv, "error", err.Error())
		}
		logger.Info("tenant verification snapshot", kv...)
	}()

	var list v1beta1.MysqlDatabaseList
	if err := r.List(ctx, &list, client.InNamespace(fg.Namespace), client.MatchingFields{mdbFailoverGroupRefIndex: fg.Name}); err != nil {
		return nil, fmt.Errorf("list the group's tenants: %w", err)
	}
	cohort := buildTenantSnapshotCohort(list.Items, a.epoch)
	if onCohort != nil {
		onCohort(cohort)
	}
	// The headroom precheck, before any SQL.
	if err := r.state().snapshots.admitRead(fg.UID, budget); err != nil {
		return nil, err
	}

	db, err := openAdminConnection(ctx, r.Client, fg, r.bulkDialer())
	if err != nil {
		return nil, snapshotWait(snapshotOutcomeError, true, "connect to the primary of group %q: %w", fg.Name, err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, snapshotWait(snapshotOutcomeError, true, "connect to the primary of group %q: %w", fg.Name, err)
	}
	defer conn.Close()
	snap, err = readTenantSnapshotCharged(ctx, conn, cohort, fg.UID, a.epoch, a.serverUUID, startedAt, res)
	if snap != nil {
		snap.now = now
	}
	if err != nil && snapshotOutcome(err) == snapshotOutcomeError {
		// A read that broke mid-stream is weather, like a dial failure,
		// but it is not cached: the next caller retries.
		err = &snapshotWaitError{outcome: snapshotOutcomeError, err: err}
	}
	return snap, err
}
