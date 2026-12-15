package controller

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// SCHEMA_PRIVILEGES describes explicit mysql.db rows, not effective global
// or role access. Compare the stored spelling exactly, folding database
// names only on servers that do so themselves.
const schemaGrantPrivilegesQuery = "SELECT PRIVILEGE_TYPE FROM information_schema.SCHEMA_PRIVILEGES WHERE CAST(GRANTEE AS BINARY) = CAST(? AS BINARY) AND CAST(TABLE_SCHEMA AS BINARY) = CAST(IF(@@GLOBAL.lower_case_table_names = 0, ?, LOWER(?)) AS BINARY)"

var schemaPrivilegeNames = []string{
	"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "CREATE TEMPORARY TABLES", "CREATE VIEW",
	"DROP", "ALTER", "INDEX", "REFERENCES", "LOCK TABLES", "SHOW VIEW", "TRIGGER", "EVENT",
	"EXECUTE", "CREATE ROUTINE", "ALTER ROUTINE",
}

// schemaPrivilegeSet is a set of schemaPrivilegeNames as a bitmask: bit i
// is schemaPrivilegeNames[i]. The group snapshot stores privileges this way
// so an account holding ALL PRIVILEGES costs one word, not 18 strings.
type schemaPrivilegeSet uint32

// allSchemaPrivileges is every schema privilege: what GRANT ALL PRIVILEGES
// ON db.* leaves in SCHEMA_PRIVILEGES.
const allSchemaPrivileges schemaPrivilegeSet = 1<<18 - 1

var schemaPrivilegeBits = func() map[string]schemaPrivilegeSet {
	bits := make(map[string]schemaPrivilegeSet, len(schemaPrivilegeNames))
	for i, name := range schemaPrivilegeNames {
		bits[name] = 1 << i
	}
	return bits
}()

// names returns the set's privileges in schemaPrivilegeNames order, nil
// when it is empty.
func (s schemaPrivilegeSet) names() []string {
	var out []string
	for i, name := range schemaPrivilegeNames {
		if s&(1<<i) != 0 {
			out = append(out, name)
		}
	}
	return out
}

// collectSchemaPrivilege adds one SCHEMA_PRIVILEGES.PRIVILEGE_TYPE value to
// held. It is the one parser of that column: the live per-account read and
// the group snapshot both use it, so they cannot disagree about a row. A row
// holding only independently managed GRANT OPTION is USAGE and adds nothing;
// any privilege outside schemaPrivilegeNames is an error, never ignored.
func collectSchemaPrivilege(held *schemaPrivilegeSet, privilege string) error {
	if privilege == "USAGE" {
		return nil
	}
	bit, ok := schemaPrivilegeBits[privilege]
	if !ok {
		return fmt.Errorf("unsupported schema privilege %q", privilege)
	}
	*held |= bit
	return nil
}

// grantRowKey is how a SCHEMA_PRIVILEGES row is looked up for an account
// and a schema spelling: the GRANTEE is the account with its host in
// lowercase (MySQL stores host names in lowercase; usernames remain
// case-sensitive), and the schema is folded to lowercase only on servers
// that fold names themselves (lower_case_table_names != 0). Rows are
// compared byte for byte. schemaGrantPrivilegesQuery applies the same rule
// in SQL; the group snapshot applies it in Go through this function.
func grantRowKey(account mysqlAccount, database string, lowerCaseTableNames int) (grantee, schema string) {
	account.host = strings.ToLower(account.host)
	if lowerCaseTableNames != 0 {
		database = strings.ToLower(database)
	}
	return account.String(), database
}

// sqlQuerier is what the tenant SQL helpers need from a connection. Both
// *sql.DB and *sql.Conn satisfy it, so a caller can pin a whole sequence of
// statements to one session.
type sqlQuerier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func schemaGrantPrivileges(ctx context.Context, db sqlQuerier, database string, account mysqlAccount) ([]string, error) {
	// MySQL stores host names in lowercase; usernames remain case-sensitive.
	account.host = strings.ToLower(account.host)
	grantee, _ := grantRowKey(account, database, 0)
	rows, err := db.QueryContext(ctx, schemaGrantPrivilegesQuery, grantee, database, database)
	if err != nil {
		return nil, fmt.Errorf("read schema grants for %s on %q: %w", account, database, err)
	}
	defer rows.Close()
	var held schemaPrivilegeSet
	for rows.Next() {
		var privilege string
		if err := rows.Scan(&privilege); err != nil {
			return nil, err
		}
		if err := collectSchemaPrivilege(&held, privilege); err != nil {
			return nil, fmt.Errorf("%w for %s", err, account)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return held.names(), nil
}

// heldPrivilegesFunc returns the explicit schema privileges account holds
// on one spelling of the schema, in schemaPrivilegeNames order. The apply
// reads them live (liveHeldPrivileges); the verifier reads them from the
// group snapshot. schemaRevokePlan.runWith takes either, so the apply's
// revoke planning and the verifier's check are one piece of code.
type heldPrivilegesFunc func(ctx context.Context, database string, account mysqlAccount) ([]string, error)

// liveHeldPrivileges reads held privileges from the server, one query per
// account and spelling, at the moment of the call.
func liveHeldPrivileges(db sqlQuerier) heldPrivilegesFunc {
	return func(ctx context.Context, database string, account mysqlAccount) ([]string, error) {
		return schemaGrantPrivileges(ctx, db, database, account)
	}
}

type schemaRevokePlan struct {
	kind, database, username string
	hosts                    []string
	desired                  []string
}

// planSchemaRevokes validates every identifier before the apply executes
// SQL. Privileges to revoke are read at execution time, after GRANT and on
// every retry: a stale or absent grant must never become a partial revoke
// of a privilege the account holds globally.
func planSchemaRevokes(kind string, forms []string, username string, hosts []string, desired []v1beta1.MysqlPrivilege) ([]schemaRevokePlan, error) {
	if _, err := quoteAccountList(kind, username, hosts); err != nil {
		return nil, err
	}
	var keep []string
	if len(desired) > 0 {
		var err error
		keep, err = v1beta1.CanonicalPrivileges(kind, desired)
		if err != nil {
			return nil, err
		}
	}
	plans := make([]schemaRevokePlan, 0, len(forms))
	for i, form := range forms {
		if _, err := quoteGrantDatabase(form); err != nil {
			return nil, err
		}
		plan := schemaRevokePlan{kind: kind, database: form, username: username, hosts: hosts}
		if i == 0 {
			plan.desired = keep
		}
		plans = append(plans, plan)
	}
	return plans, nil
}

// run plans and executes the surplus revokes against the live server:
// privileges are read through db at execution time, after GRANT.
func (p schemaRevokePlan) run(ctx context.Context, db sqlQuerier, exec func(string) error) error {
	return p.runWith(ctx, liveHeldPrivileges(db), exec)
}

// runWith is run with the source of held privileges supplied by the
// caller. The apply passes liveHeldPrivileges; the verifier passes the
// group snapshot and an exec that records instead of executing, so a
// recorded statement is exactly a revoke the apply would issue.
func (p schemaRevokePlan) runWith(ctx context.Context, heldPrivileges heldPrivilegesFunc, exec func(string) error) error {
	if slices.Contains(p.desired, "ALL PRIVILEGES") {
		return nil
	}
	for _, host := range p.hosts {
		held, err := heldPrivileges(ctx, p.database, mysqlAccount{user: p.username, host: host})
		if err != nil {
			return err
		}
		surplus := slices.DeleteFunc(held, func(privilege string) bool { return slices.Contains(p.desired, privilege) })
		if len(surplus) == 0 {
			continue
		}
		stmt, err := renderSchemaRevoke(p.kind, surplus, p.database, p.username, []string{host})
		if err != nil {
			return err
		}
		if err := exec(stmt); err != nil {
			return err
		}
	}
	return nil
}

// missing returns the desired privileges held does not contain, in
// schemaPrivilegeNames order. ALL PRIVILEGES stands for every schema
// privilege, which is what GRANT ALL leaves in SCHEMA_PRIVILEGES. The
// revoke plan short-circuits ALL and the apply GRANTs unconditionally, so
// the verifier needs this second half of the post-condition: desired is a
// subset of held on the plan's spelling. A plan for a legacy spelling
// desires nothing and so misses nothing.
func (p schemaRevokePlan) missing(held []string) []string {
	want := p.desired
	if slices.Contains(want, "ALL PRIVILEGES") {
		want = schemaPrivilegeNames
	}
	var out []string
	for _, name := range schemaPrivilegeNames {
		if slices.Contains(want, name) && !slices.Contains(held, name) {
			out = append(out, name)
		}
	}
	return out
}

func renderSchemaRevoke(kind string, privileges []string, database, username string, hosts []string) (string, error) {
	dbIdent, err := quoteGrantDatabase(database)
	if err != nil {
		return "", err
	}
	accounts, err := quoteAccountList(kind, username, hosts)
	if err != nil {
		return "", err
	}
	if len(privileges) == 0 {
		return "", fmt.Errorf("cannot render an empty schema revoke")
	}
	if err := validateSchemaPrivileges(privileges); err != nil {
		return "", err
	}
	return fmt.Sprintf("REVOKE IF EXISTS %s ON %s.* FROM %s IGNORE UNKNOWN USER", strings.Join(privileges, ", "), dbIdent, accounts), nil
}

func validateSchemaPrivileges(privileges []string) error {
	for _, privilege := range privileges {
		if !slices.Contains(schemaPrivilegeNames, privilege) {
			return fmt.Errorf("unsupported schema privilege %q", privilege)
		}
	}
	return nil
}

const tenantGrantorRestrictionsQuery = "SELECT User, Host, COALESCE(JSON_EXTRACT(User_attributes, '$.Restrictions'), JSON_ARRAY()) FROM mysql.user WHERE CONCAT(User, '@', Host) = CURRENT_USER()"

const tenantRestrictionsQuery = "SELECT COALESCE(JSON_EXTRACT(User_attributes, '$.Restrictions'), JSON_ARRAY()), CONCAT(User, '@', Host) = CURRENT_USER() FROM mysql.user WHERE User = ? AND Host = ?"

type tenantRestriction struct {
	Database   string
	Privileges []string
}

func recordedTenantAccounts(st *v1beta1.MysqlDatabaseStatus) []mysqlAccount {
	var accounts []mysqlAccount
	add := func(username string, hosts []string) {
		if username == "" {
			return
		}
		for _, host := range hosts {
			a := mysqlAccount{user: username, host: strings.ToLower(host)}
			if !slices.Contains(accounts, a) {
				accounts = append(accounts, a)
			}
		}
	}
	add(st.OwnerUser, recordedOwnerHosts(st))
	add(st.PendingOwnerUser, pendingOwnerHosts(st))
	for _, state := range st.AppliedUsers {
		for _, username := range ledgerUsernames(state) {
			add(username, ledgerHostsForName(state, username))
		}
	}
	for _, username := range st.AppliedGrants {
		if username != st.OwnerUser {
			add(username, defaultHosts)
		}
	}
	return accounts
}

// tenantRestrictionScope is what the legacy restriction repair decides from
// the grantor's own restrictions, before it looks at any tenant account:
// the tenant's schema spellings, the server's name folding, and the
// spellings the grantor itself is restricted on (blocked: no repair runs
// there for any account). repairTenantRestrictions and the verifier both
// build it with newTenantRestrictionScope and judge every restriction with
// decide, so the verifier's "would the repair lift this" cannot diverge
// from the repair.
type tenantRestrictionScope struct {
	forms   []string
	fold    bool
	blocked map[string]bool
}

// grantorRestrictionNote is one grantor restriction the repair reports: on
// the real schema (realSchema) or on a legacy spelling it then skips.
type grantorRestrictionNote struct {
	database   string
	realSchema bool
}

func newTenantRestrictionScope(databaseName string, grantorRestrictions []tenantRestriction, lowerCaseTableNames int) (tenantRestrictionScope, []grantorRestrictionNote) {
	s := tenantRestrictionScope{
		forms:   grantDatabaseSpellings(databaseName),
		fold:    lowerCaseTableNames != 0,
		blocked: make(map[string]bool),
	}
	var notes []grantorRestrictionNote
	for _, restriction := range grantorRestrictions {
		name := s.key(restriction.Database)
		i := s.formIndex(restriction.Database)
		if i < 0 || len(restriction.Privileges) == 0 || s.blocked[name] {
			continue
		}
		if i == 0 {
			notes = append(notes, grantorRestrictionNote{database: restriction.Database, realSchema: true})
			continue
		}
		s.blocked[name] = true
		notes = append(notes, grantorRestrictionNote{database: restriction.Database})
	}
	return s, notes
}

func (s tenantRestrictionScope) key(database string) string {
	return restrictionKey(s.fold, database)
}

// restrictionKey is how a restriction's database is compared with a
// tenant's schema spellings: folded to lowercase on servers that fold names
// (lower_case_table_names != 0), byte for byte otherwise. The repair's
// scope and the group snapshot's restriction index both key by it, so the
// snapshot cannot keep (or index) a restriction under another name than
// the one the repair would match it by.
func restrictionKey(fold bool, database string) string {
	if fold {
		return strings.ToLower(database)
	}
	return database
}

func (s tenantRestrictionScope) formIndex(database string) int {
	return slices.IndexFunc(s.forms, func(form string) bool { return s.key(form) == s.key(database) })
}

// restrictionAction is what the repair does with one tenant restriction.
type restrictionAction int

const (
	// restrictionIgnored: not a spelling of this tenant's schema, no
	// privileges, or a spelling the grantor is blocked on.
	restrictionIgnored restrictionAction = iota
	// restrictionReview: on the real schema, or the account is the
	// operator's own; the repair only warns.
	restrictionReview
	// restrictionLift: a legacy escaped-spelling restriction the repair
	// lifts with stmt, or reports err for when it cannot render it.
	restrictionLift
)

type restrictionDecision struct {
	action    restrictionAction
	formIndex int
	stmt      string
	err       error
}

func (s tenantRestrictionScope) decide(account mysqlAccount, restriction tenantRestriction, self bool) restrictionDecision {
	i := s.formIndex(restriction.Database)
	if i < 0 || len(restriction.Privileges) == 0 || s.blocked[s.key(restriction.Database)] {
		return restrictionDecision{action: restrictionIgnored, formIndex: i}
	}
	if i == 0 || self {
		return restrictionDecision{action: restrictionReview, formIndex: i}
	}
	d := restrictionDecision{action: restrictionLift, formIndex: i}
	if err := validateSchemaPrivileges(restriction.Privileges); err != nil {
		d.err = err
		return d
	}
	database, err := quoteGrantDatabase(s.forms[i])
	if err != nil {
		d.err = err
		return d
	}
	d.stmt = fmt.Sprintf("GRANT %s ON %s.* TO %s", strings.Join(restriction.Privileges, ", "), database, account)
	return d
}

// tenantAccountRepairable reports whether the repair reads account's
// restrictions at all: never the grantor's own account, never an account
// that fails validation (the repair warns about it instead).
func tenantAccountRepairable(grantor, account mysqlAccount) error {
	if account == grantor {
		return errRestrictionAccountIsGrantor
	}
	_, err := quoteAccount("recorded tenant account", account.user, account.host)
	return err
}

var errRestrictionAccountIsGrantor = errors.New("the account is the operator's own")

// liftableRestrictions returns the GRANT statements repairTenantRestrictions
// would execute for account: the restrictions on a legacy escaped spelling
// of the tenant's schema that the grantor is not itself restricted on, on
// an account other than the operator's own, that render. Restrictions the
// repair only warns about (real schema, the operator's own account,
// grantor-blocked spellings, privileges outside the allowlist) are not
// returned: the repair would change nothing there.
func liftableRestrictions(scope tenantRestrictionScope, grantor, account mysqlAccount, restrictions []tenantRestriction, self bool) []string {
	if tenantAccountRepairable(grantor, account) != nil {
		return nil
	}
	var stmts []string
	for _, restriction := range restrictions {
		if d := scope.decide(account, restriction, self); d.action == restrictionLift && d.err == nil {
			stmts = append(stmts, d.stmt)
		}
	}
	return stmts
}

// Only impossible escaped schema names identify legacy renderer artifacts.
// Their repair is best-effort: inert artifacts must never gate tenant access
// or deletion. Real-schema restrictions have no provenance and are left to
// their privilege owner beyond the normal desired GRANT.
func (r *MysqlDatabaseReconciler) repairTenantRestrictions(ctx context.Context, db sqlQuerier, mdb *v1beta1.MysqlDatabase) {
	if !mdb.Status.DatabaseCreated {
		return
	}
	warn := func(err error) {
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventTenantPrivilegeRestriction,
			"legacy tenant restriction repair incomplete: %v; continuing tenant reconciliation; see bloodraven-doctor playbook 10", err)
	}
	var grantor mysqlAccount
	var raw []byte
	if err := db.QueryRowContext(ctx, tenantGrantorRestrictionsQuery).Scan(&grantor.user, &grantor.host, &raw); err != nil {
		warn(fmt.Errorf("read current grantor restrictions: %w", err))
		return
	}
	var grantorRestrictions []tenantRestriction
	if err := json.Unmarshal(raw, &grantorRestrictions); err != nil {
		warn(fmt.Errorf("decode current grantor restrictions: %w", err))
		return
	}
	var foldNames int
	if err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.lower_case_table_names").Scan(&foldNames); err != nil {
		warn(err)
		return
	}
	scope, notes := newTenantRestrictionScope(mdb.Spec.DatabaseName, grantorRestrictions, foldNames)
	for _, note := range notes {
		if note.realSchema {
			r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventTenantPrivilegeRestriction,
				"grantor %s has a restriction on real schema %q; normal tenant SQL may be denied; use an unrestricted administrator (bloodraven-doctor playbook 10)", grantor, note.database)
			continue
		}
		r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventTenantPrivilegeRestriction,
			"grantor %s is restricted on %q; skipping legacy repairs there for every account; use an unrestricted administrator (bloodraven-doctor playbook 10)", grantor, note.database)
	}
	for _, account := range recordedTenantAccounts(&mdb.Status) {
		if err := tenantAccountRepairable(grantor, account); err != nil {
			if !errors.Is(err, errRestrictionAccountIsGrantor) {
				warn(err)
			}
			continue
		}
		var self bool
		err := db.QueryRowContext(ctx, tenantRestrictionsQuery, account.user, account.host).Scan(&raw, &self)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			warn(fmt.Errorf("read tenant restrictions for %s: %w", account, err))
			continue
		}
		var restrictions []tenantRestriction
		if err := json.Unmarshal(raw, &restrictions); err != nil {
			warn(fmt.Errorf("decode tenant restrictions for %s: %w", account, err))
			continue
		}
		for _, restriction := range restrictions {
			d := scope.decide(account, restriction, self)
			switch {
			case d.action == restrictionIgnored:
				continue
			case d.action == restrictionReview:
				r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventTenantPrivilegeRestriction,
					"%s has a restriction on %q; desired tenant grants may lift their own privileges, but other restrictions require review by the privilege owner (bloodraven-doctor playbook 10)", account, restriction.Database)
				continue
			case d.err != nil:
				warn(d.err)
				continue
			}
			if _, err := db.ExecContext(ctx, d.stmt); err != nil {
				warn(fmt.Errorf("lift legacy escaped restriction for %s: %w", account, err))
				continue
			}
			r.Recorder.Eventf(mdb, corev1.EventTypeNormal, v1beta1.EventPartialRevokeLifted, "removed legacy escaped-schema restriction on %q for %s", scope.forms[d.formIndex], account)
		}
	}
}
