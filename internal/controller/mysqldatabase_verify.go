package controller

import (
	"context"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql/cachingsha2"
)

// Tenant verification: a tenant's declared state checked against the group
// snapshot, read-only. The verdict is one of
//   - verified: every post-condition the apply establishes holds; the
//     tenant's receipt may advance with no SQL;
//   - drift: a post-condition provably does not hold; the full apply
//     repairs it (Ready goes to Applying, honestly);
//   - inconclusive: the snapshot cannot judge it (an unknown plugin, odd
//     hash rounds, unknown password age, a cohort miss, records that are
//     not settled, a privilege outside the allowlist); the full apply runs
//     and Ready is kept.
//
// The one dangerous outcome is a false verified. The checks therefore
// mirror the apply exactly and claim nothing more: the privilege check is
// schemaRevokePlan.runWith (the apply's own revoke planning) plus
// schemaRevokePlan.missing, the restriction check is the repair's own
// tenantRestrictionScope.decide, and every statement shape the apply can
// emit is registered in tenantVerifierChecks against the check that proves
// its post-condition. Anything in doubt is inconclusive, never verified.

// tenantVerdict is the outcome of verifyTenant.
type tenantVerdict int

const (
	verdictVerified tenantVerdict = iota
	verdictDrift
	verdictInconclusive
)

func (v tenantVerdict) String() string {
	switch v {
	case verdictVerified:
		return "verified"
	case verdictDrift:
		return "drift"
	default:
		return "inconclusive"
	}
}

// tenantVerifierCheck names one post-condition the verifier proves.
type tenantVerifierCheck string

const (
	checkSchemaPresent        tenantVerifierCheck = "schema"
	checkSchemaCharacterSet   tenantVerifierCheck = "characterSet"
	checkSchemaCollation      tenantVerifierCheck = "collation"
	checkAccountPresent       tenantVerifierCheck = "account"
	checkAccountPlugin        tenantVerifierCheck = "plugin"
	checkPassword             tenantVerifierCheck = "password"
	checkPasswordNotExpired   tenantVerifierCheck = "passwordExpired"
	checkPasswordAge          tenantVerifierCheck = "passwordAge"
	checkUserLimits           tenantVerifierCheck = "limits"
	checkRestrictions         tenantVerifierCheck = "restriction"
	checkGrantPrincipal       tenantVerifierCheck = "grantPrincipal"
	checkPrivilegesMissing    tenantVerifierCheck = "privilegesMissing"
	checkPrivilegesSurplus    tenantVerifierCheck = "privilegesSurplus"
	checkPartialRevokes       tenantVerifierCheck = "partialRevokes"
	checkRecordsSettled       tenantVerifierCheck = "records"
	checkReadOnlyStatement    tenantVerifierCheck = "readOnly"
	checkCohort               tenantVerifierCheck = "cohort"
	checkPasswordUnverifiable tenantVerifierCheck = "passwordUnverifiable"
)

// tenantStatementShape is the normalised shape of one statement the tenant
// apply path (preflight, restriction repair, apply, retirements) emits.
type tenantStatementShape string

const (
	shapeCreateDatabase        tenantStatementShape = "CREATE DATABASE"
	shapeAlterDatabase         tenantStatementShape = "ALTER DATABASE"
	shapeCreateUser            tenantStatementShape = "CREATE USER IF NOT EXISTS ... IDENTIFIED BY"
	shapeAlterUserPassword     tenantStatementShape = "ALTER USER ... IDENTIFIED BY"
	shapeAlterUserLimits       tenantStatementShape = "ALTER USER ... IDENTIFIED BY ... WITH MAX_USER_CONNECTIONS ... MAX_QUERIES_PER_HOUR"
	shapeGrantSchema           tenantStatementShape = "GRANT ... ON db.*"
	shapeLiftRestriction       tenantStatementShape = "GRANT ... ON legacy spelling (restriction lift)"
	shapeRevokeSchema          tenantStatementShape = "REVOKE IF EXISTS ... ON db.*"
	shapeEnablePartialRevokes  tenantStatementShape = "SET GLOBAL partial_revokes = ON"
	shapeDropUser              tenantStatementShape = "DROP USER IF EXISTS"
	shapeAccountExists         tenantStatementShape = "account existence SELECT"
	shapeSchemaExists          tenantStatementShape = "schema existence SELECT"
	shapeReadSchemaPrivileges  tenantStatementShape = "SCHEMA_PRIVILEGES SELECT"
	shapeReadPartialRevokes    tenantStatementShape = "partial_revokes SELECT"
	shapeReadGrantorRestrict   tenantStatementShape = "grantor restrictions SELECT"
	shapeReadTenantRestrict    tenantStatementShape = "tenant restrictions SELECT"
	shapeReadLowerCaseNames    tenantStatementShape = "lower_case_table_names SELECT"
	shapeReadServerIdentityRow tenantStatementShape = "server_uuid SELECT"
)

// tenantVerifierChecks is the coverage registry: every statement shape the
// apply can emit, mapped to the checks that prove its post-condition on a
// verified tenant. TestApplyStatementsCoveredByVerifier (component) runs
// full applies over a fixture matrix and fails on any statement that
// classifyTenantStatement cannot map here, so a new kind of statement in
// the apply cannot ship without a decision about what the verifier proves
// for it. Reads establish nothing and map to checkReadOnlyStatement.
// Retirement drops map to checkRecordsSettled: a tenant is verified only
// when its records leave nothing to retire.
var tenantVerifierChecks = map[tenantStatementShape][]tenantVerifierCheck{
	shapeCreateDatabase:        {checkSchemaPresent, checkSchemaCharacterSet, checkSchemaCollation},
	shapeAlterDatabase:         {checkSchemaCharacterSet, checkSchemaCollation},
	shapeCreateUser:            {checkAccountPresent, checkAccountPlugin, checkPassword},
	shapeAlterUserPassword:     {checkPassword, checkPasswordNotExpired, checkPasswordAge, checkPasswordUnverifiable},
	shapeAlterUserLimits:       {checkPassword, checkPasswordNotExpired, checkPasswordAge, checkPasswordUnverifiable, checkUserLimits},
	shapeGrantSchema:           {checkPrivilegesMissing},
	shapeLiftRestriction:       {checkRestrictions},
	shapeRevokeSchema:          {checkPrivilegesSurplus},
	shapeEnablePartialRevokes:  {checkPartialRevokes},
	shapeDropUser:              {checkRecordsSettled},
	shapeAccountExists:         {checkAccountPresent, checkGrantPrincipal},
	shapeSchemaExists:          {checkReadOnlyStatement},
	shapeReadSchemaPrivileges:  {checkReadOnlyStatement},
	shapeReadPartialRevokes:    {checkReadOnlyStatement},
	shapeReadGrantorRestrict:   {checkReadOnlyStatement},
	shapeReadTenantRestrict:    {checkReadOnlyStatement},
	shapeReadLowerCaseNames:    {checkReadOnlyStatement},
	shapeReadServerIdentityRow: {checkReadOnlyStatement},
}

// tenantServerIdentityQuery is what the full path reads before its first
// statement and again before the Ready stamp, to bind the receipt to the
// server that executed the apply.
const tenantServerIdentityQuery = "SELECT @@server_uuid"

// The statement grammars of the apply's writes, anchored on both ends and
// built from the renderers' own quoting: an account is
// escapeSingleQuotes'd user and host in single quotes, a literal is an
// escapeSingleQuotes'd password, an identifier is a backticked
// [A-Za-z0-9_] name (a legacy grant spelling adds backslashes), and a
// privilege list holds only names the renderers accept. A statement that
// adds anything (REQUIRE SSL, PASSWORD EXPIRE NEVER, ACCOUNT UNLOCK, WITH
// GRANT OPTION, another clause) matches no grammar and is unmapped, so a
// renderer change cannot keep a registered shape while establishing a
// post-condition the verifier does not check.
var tenantStatementGrammars = func() []struct {
	shape tenantStatementShape
	re    *regexp.Regexp
} {
	const (
		quoted  = `'(?:[^'\\]|''|\\\\)*'`
		ident   = "`[A-Za-z0-9_]{1,64}`"
		grantDB = "`[A-Za-z0-9_\\\\]{1,128}`"
		name    = `[A-Za-z0-9_]{1,64}`
	)
	account := quoted + `@` + quoted
	accounts := account + `(?:, ` + account + `)*`
	identified := account + ` IDENTIFIED BY ` + quoted
	identifiedList := identified + `(?:, ` + identified + `)*`
	privNames := append([]string{"ALL PRIVILEGES"}, schemaPrivilegeNames...)
	// Longest first, so a name that prefixes another is tried last.
	slices.SortStableFunc(privNames, func(a, b string) int { return len(b) - len(a) })
	priv := `(?:` + strings.Join(privNames, `|`) + `)`
	privs := priv + `(?:, ` + priv + `)*`
	options := `CHARACTER SET ` + name + `(?: COLLATE ` + name + `)?`
	g := func(shape tenantStatementShape, expr string) struct {
		shape tenantStatementShape
		re    *regexp.Regexp
	} {
		return struct {
			shape tenantStatementShape
			re    *regexp.Regexp
		}{shape, regexp.MustCompile(`^` + expr + `$`)}
	}
	return []struct {
		shape tenantStatementShape
		re    *regexp.Regexp
	}{
		g(shapeCreateDatabase, `CREATE DATABASE IF NOT EXISTS `+ident+` `+options),
		g(shapeAlterDatabase, `ALTER DATABASE `+ident+` `+options),
		g(shapeCreateUser, `CREATE USER IF NOT EXISTS `+identifiedList),
		// A limits statement ends in digits and a password statement in a
		// literal's closing quote, so a password that spells the limits
		// clause cannot make one look like the other.
		g(shapeAlterUserLimits, `ALTER USER `+identifiedList+` WITH MAX_USER_CONNECTIONS [0-9]+ MAX_QUERIES_PER_HOUR [0-9]+`),
		g(shapeAlterUserPassword, `ALTER USER `+identifiedList),
		// forms[0] never contains a backslash (identifiers are
		// [A-Za-z0-9_]); only a legacy escaped spelling does, and only the
		// restriction repair GRANTs on it, to one account.
		g(shapeGrantSchema, `GRANT `+privs+` ON `+ident+`\.\* TO `+accounts),
		g(shapeLiftRestriction, `GRANT `+privs+` ON `+"`[A-Za-z0-9_]*\\\\[A-Za-z0-9_\\\\]*`"+`\.\* TO `+account),
		g(shapeRevokeSchema, `REVOKE IF EXISTS `+privs+` ON `+grantDB+`\.\* FROM `+accounts+` IGNORE UNKNOWN USER`),
		g(shapeDropUser, `DROP USER IF EXISTS `+accounts),
	}
}()

// classifyTenantStatement maps one statement of the tenant apply path to
// its shape. Reads are matched exactly against the queries the code
// issues, so a new read is a deliberate registry entry too; writes must
// match one of tenantStatementGrammars in full.
func classifyTenantStatement(stmt string) (tenantStatementShape, bool) {
	s := strings.TrimSpace(stmt)
	switch s {
	case grantUserExistsQuery:
		return shapeAccountExists, true
	case schemaExistsQuery:
		return shapeSchemaExists, true
	case schemaGrantPrivilegesQuery:
		return shapeReadSchemaPrivileges, true
	case partialRevokesQuery:
		return shapeReadPartialRevokes, true
	case tenantGrantorRestrictionsQuery:
		return shapeReadGrantorRestrict, true
	case tenantRestrictionsQuery:
		return shapeReadTenantRestrict, true
	case "SELECT @@GLOBAL.lower_case_table_names":
		return shapeReadLowerCaseNames, true
	case tenantServerIdentityQuery:
		return shapeReadServerIdentityRow, true
	case "SET GLOBAL partial_revokes = ON":
		return shapeEnablePartialRevokes, true
	}
	for _, g := range tenantStatementGrammars {
		if g.re.MatchString(s) {
			return g.shape, true
		}
	}
	return "", false
}

// tenantHashConcurrency caps concurrent SHA-256-crypt computations process
// wide, so four (or 64) tenant workers cannot saturate the chart's 500m CPU
// limit with password hashing: one core-equivalent at most.
const tenantHashConcurrency = 1

var tenantHashSlots = make(chan struct{}, tenantHashConcurrency)

// withHashSlot runs f while holding one of the tenantHashConcurrency slots.
func withHashSlot(ctx context.Context, f func()) error {
	select {
	case tenantHashSlots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-tenantHashSlots }()
	f()
	return nil
}

// tenantPasswordVerifier checks a password against a stored
// caching_sha2_password authentication_string. A variable for tests that
// count or fail verifications; production never replaces it.
var tenantPasswordVerifier = cachingsha2.Verify

// tenantMaxVerifiedRounds bounds the hash rounds the operator computes per
// account. Accounts stored with more are inconclusive: a re-apply costs
// what today's sweep costs, and an operator with a 500m limit does not
// spend seconds per account.
const tenantMaxVerifiedRounds = 50_000

// tenantMaxVerifiedPasswordLen bounds the password length the operator
// hashes: SHA-256-crypt's cost grows with the square of it, under the one
// process-wide hash slot. MySQL's caching_sha2_password refuses longer
// passwords (CACHING_SHA2_PASSWORD_MAX_PASSWORD_LENGTH), so a longer one
// cannot be what the server stored; it is inconclusive (the apply reports
// MySQL's own error) rather than hashed.
const tenantMaxVerifiedPasswordLen = 256

// tenantDesiredPrincipal is one owner or users[] principal as the apply
// renders it. It never prints its password.
type tenantDesiredPrincipal struct {
	// kind is the label the apply passes to planSchemaRevokes for it.
	kind       string
	username   string
	password   string
	hosts      []string
	privileges []v1beta1.MysqlPrivilege
	// limits are managed for users[] entries only (the owner's are not).
	limitsManaged bool
	limits        *v1beta1.MysqlUserResourceLimits
	secretName    string
}

func (p tenantDesiredPrincipal) String() string   { return p.username }
func (p tenantDesiredPrincipal) GoString() string { return p.username }

// tenantDesired is what verifyTenant checks: built from the same values
// applyDatabase renders from.
type tenantDesired struct {
	uid          types.UID
	status       *v1beta1.MysqlDatabaseStatus
	databaseName string
	characterSet string
	collation    string
	owner        tenantDesiredPrincipal
	users        []tenantDesiredPrincipal
	grants       []v1beta1.MysqlDatabaseGrant
}

func newTenantDesired(mdb *v1beta1.MysqlDatabase, ownerUser, ownerPass string, ownerHosts []string, users []tenantUserInput) tenantDesired {
	spec := &mdb.Spec
	in := tenantDesired{
		uid:          mdb.UID,
		status:       &mdb.Status,
		databaseName: spec.DatabaseName,
		characterSet: spec.EffectiveCharacterSet(),
		collation:    spec.Collation,
		owner: tenantDesiredPrincipal{
			kind:       "spec.owner secret username",
			username:   ownerUser,
			password:   ownerPass,
			hosts:      ownerHosts,
			privileges: spec.EffectiveOwnerPrivileges(),
		},
		grants: spec.Grants,
	}
	for i, u := range users {
		in.users = append(in.users, tenantDesiredPrincipal{
			kind:          fmt.Sprintf("spec.users[%d] secret username", i),
			username:      u.username,
			password:      u.password,
			hosts:         u.hosts,
			privileges:    u.entry.Privileges,
			limitsManaged: true,
			limits:        u.entry.ResourceLimits,
			secretName:    u.entry.SecretName,
		})
	}
	return in
}

// verifyResult is a verdict and the post-conditions behind it. Findings
// name a check and an account or schema, never a value: no password, hash,
// salt or privilege text from the server.
type verifyResult struct {
	verdict  tenantVerdict
	findings []string
	// passwordUnverifiable names the accounts whose password contains a
	// backslash under NO_BACKSLASH_ESCAPES (TenantPasswordUnverifiable).
	passwordUnverifiable []string
}

type verification struct {
	snap      *tenantSnapshot
	in        tenantDesired
	drift     bool
	unsure    bool
	findings  []string
	backslash []string
}

func (v *verification) driftf(check tenantVerifierCheck, format string, args ...any) {
	v.drift = true
	v.findings = append(v.findings, string(check)+": "+fmt.Sprintf(format, args...))
}

func (v *verification) unsuref(check tenantVerifierCheck, format string, args ...any) {
	v.unsure = true
	v.findings = append(v.findings, string(check)+" (inconclusive): "+fmt.Sprintf(format, args...))
}

func (v *verification) result() verifyResult {
	r := verifyResult{findings: v.findings, passwordUnverifiable: v.backslash}
	switch {
	case v.drift:
		r.verdict = verdictDrift
	case v.unsure:
		r.verdict = verdictInconclusive
	default:
		r.verdict = verdictVerified
	}
	return r
}

// verifyTenant checks in against snap. The caller holds snap (acquire) for
// the duration. An error is returned only when ctx ends while waiting for a
// hash slot; the caller treats it as a wait.
func verifyTenant(ctx context.Context, snap *tenantSnapshot, in tenantDesired) (verifyResult, error) {
	v := &verification{snap: snap, in: in}
	if !v.inCohort() {
		return v.result(), nil
	}
	if why := tenantRecordsUnsettled(in); why != "" {
		v.unsuref(checkRecordsSettled, "%s", why)
		return v.result(), nil
	}
	v.checkSchema()
	if err := v.checkPrincipal(ctx, in.owner); err != nil {
		return verifyResult{}, err
	}
	for _, u := range in.users {
		if err := v.checkPrincipal(ctx, u); err != nil {
			return verifyResult{}, err
		}
	}
	v.checkGrantPrincipals()
	v.checkRestrictions()
	v.checkPrivileges(ctx)
	return v.result(), nil
}

// inCohort: the snapshot was built for this tenant as it is now. A tenant,
// schema or username the cohort does not cover is inconclusive, never
// "absent": the snapshot did not look for it.
func (v *verification) inCohort() bool {
	c := v.snap.cohort
	hash, ok := c.tenants[v.in.uid]
	switch {
	case !ok:
		v.unsuref(checkCohort, "the tenant is not in the group snapshot")
	case hash != v.in.status.LastAppliedHash:
		v.unsuref(checkCohort, "the tenant was re-applied after the group snapshot was listed")
	case !c.schemas[v.in.databaseName]:
		v.unsuref(checkCohort, "schema %s is not in the group snapshot", v.in.databaseName)
	default:
		for _, p := range append([]tenantDesiredPrincipal{v.in.owner}, v.in.users...) {
			if !c.managed[p.username] {
				v.unsuref(checkCohort, "user %s is not in the group snapshot", p.username)
				return false
			}
		}
		for _, g := range v.in.grants {
			if !c.granted[g.Username] && !c.managed[g.Username] {
				v.unsuref(checkCohort, "grants[] user %s is not in the group snapshot", g.Username)
				return false
			}
		}
		return true
	}
	return false
}

// tenantRecordsUnsettled says why a tenant's records leave work for the
// full path beyond the apply itself (a rotation, removed users[] entries,
// removed hosts, removed grants[] entries, an unrecorded schema), or ""
// when the records are exactly what a successful Ready stamp writes for
// the desired state. Only then do the retirement and removed-grant paths
// issue nothing, so only then can verification speak for the whole
// reconcile. The expectation is built with the Ready stamp's own helpers
// (stampReadyRecords, appliedGrantsFor, readyUserState), so a change to
// what the stamp records cannot leave every such tenant inconclusive (or,
// worse, certified) at each failover; TestReadyStampSettlesRecords pins
// the agreement. Hosts compare as the apply's retirement paths compare
// them: exact strings, order aside.
func tenantRecordsUnsettled(in tenantDesired) string {
	st := in.status
	want := &v1beta1.MysqlDatabaseStatus{}
	users := make([]v1beta1.MysqlDatabaseUserState, 0, len(in.users))
	for _, u := range in.users {
		users = append(users, readyUserState(u.secretName, u.username, u.hosts))
	}
	stampReadyRecords(want, in.owner.username, in.owner.hosts, appliedGrantsFor(in.owner.username, in.grants), users)
	switch {
	case !st.DatabaseCreated:
		return "the schema is not recorded as created by this CR"
	case st.OwnerUser != want.OwnerUser:
		return "the recorded owner is not the declared owner"
	case st.PendingOwnerUser != "" || len(st.PendingOwnerHosts) > 0:
		return "an owner rotation is recorded in flight"
	case !sameHostSet(recordedOwnerHosts(st), want.OwnerHosts):
		return "the recorded owner hosts are not the declared hosts"
	case !slices.Equal(st.AppliedGrants, want.AppliedGrants):
		return "the recorded grants are not the declared grants"
	case len(st.AppliedUsers) != len(want.AppliedUsers):
		return "the users[] ledger is not the declared users[]"
	}
	for i, w := range want.AppliedUsers {
		state := st.AppliedUsers[i]
		if state.SecretName != w.SecretName || state.Username != w.Username ||
			state.PendingUsername != "" || len(state.PendingHosts) > 0 ||
			!sameHostSet(ledgerHosts(state), w.Hosts) {
			return "the users[] ledger is not the declared users[]"
		}
	}
	return ""
}

// sameHostSet compares two host lists as sets of exact strings. MySQL
// matches account hosts case-insensitively, but the apply's attribution
// and retirement compare records exactly, so a record whose case differs
// from the spec is work for the full path, not a verified state.
func sameHostSet(a, b []string) bool {
	norm := func(hs []string) []string {
		out := slices.Clone(hs)
		slices.Sort(out)
		return slices.Compact(out)
	}
	return slices.Equal(norm(a), norm(b))
}

func (v *verification) checkSchema() {
	s := v.snap
	schema, ok := s.schemas[s.schemaKey(v.in.databaseName)]
	if !ok {
		v.driftf(checkSchemaPresent, "schema %s is missing", v.in.databaseName)
		return
	}
	if mysqlCharsetAlias(schema.characterSet) != mysqlCharsetAlias(v.in.characterSet) {
		v.driftf(checkSchemaCharacterSet, "schema %s has another character set", v.in.databaseName)
		return
	}
	want := v.in.collation
	if want == "" {
		cs := mysqlCharsetAlias(v.in.characterSet)
		if cs == "utf8mb4" {
			want = s.defaultCollationUTF8MB4
		} else {
			want = s.charsetDefaults[cs]
		}
		if want == "" {
			v.unsuref(checkSchemaCollation, "the default collation of character set %s is unknown", v.in.characterSet)
			return
		}
	}
	if mysqlCollationAlias(schema.collation) != mysqlCollationAlias(want) {
		v.driftf(checkSchemaCollation, "schema %s has another collation", v.in.databaseName)
	}
}

// mysqlCharsetAlias is the name MySQL 8 and 9 store for a character set
// name, lowercased: the server resolves the deprecated alias utf8 to
// utf8mb3 when it creates or alters a schema, so information_schema
// reports utf8mb3 for a schema declared utf8. Comparing the declared name
// as written would make every such tenant drift at every failover although
// the apply changes nothing (TestTenantVerifyNativeEquivalence's utf8 case
// pins the server behaviour; a server that maps utf8 differently fails it).
func mysqlCharsetAlias(name string) string {
	n := strings.ToLower(name)
	if n == "utf8" {
		return "utf8mb3"
	}
	return n
}

// mysqlCollationAlias is mysqlCharsetAlias for collation names: utf8_* is
// stored as utf8mb3_*.
func mysqlCollationAlias(name string) string {
	n := strings.ToLower(name)
	if rest, ok := strings.CutPrefix(n, "utf8_"); ok {
		return "utf8mb3_" + rest
	}
	return n
}

func (v *verification) checkPrincipal(ctx context.Context, p tenantDesiredPrincipal) error {
	for _, host := range p.hosts {
		name := mysqlAccount{user: p.username, host: strings.ToLower(host)}.String()
		a := v.snap.account(p.username, host)
		if a == nil || !a.managed {
			if a == nil {
				v.driftf(checkAccountPresent, "%s is missing", name)
			} else {
				v.unsuref(checkAccountPresent, "%s was not read as a managed account", name)
			}
			continue
		}
		if err := v.checkPassword(ctx, a, p, name); err != nil {
			return err
		}
		if a.passwordExpired != "N" {
			v.driftf(checkPasswordNotExpired, "%s has an expired password", name)
		}
		v.checkPasswordAge(a, name)
		if p.limitsManaged {
			var conns, queries int64
			if p.limits != nil {
				conns, queries = int64(p.limits.MaxUserConnections), int64(p.limits.MaxQueriesPerHour)
			}
			if a.maxUserConnections != conns || a.maxQuestions != queries {
				v.driftf(checkUserLimits, "%s has other resource limits", name)
			}
		}
	}
	return nil
}

func (v *verification) checkPassword(ctx context.Context, a *snapshotAccount, p tenantDesiredPrincipal, name string) error {
	if a.plugin != "caching_sha2_password" {
		v.unsuref(checkAccountPlugin, "%s uses another authentication plugin", name)
		return nil
	}
	// Under NO_BACKSLASH_ESCAPES the apply's doubled backslashes are
	// stored literally, so the stored password is not the Secret's: a
	// known gap reported as drift at every failover (the safe, visible
	// signal) and as TenantPasswordUnverifiable.
	if strings.Contains(p.password, `\`) && sqlModeHas(v.snap.sessionSQLMode, "NO_BACKSLASH_ESCAPES") {
		v.driftf(checkPasswordUnverifiable, "password with backslash under NO_BACKSLASH_ESCAPES (known gap) for %s", name)
		v.backslash = append(v.backslash, name)
		return nil
	}
	if len(p.password) > tenantMaxVerifiedPasswordLen {
		v.unsuref(checkPassword, "the Secret's password for %s is longer than %d bytes", name, tenantMaxVerifiedPasswordLen)
		return nil
	}
	rounds, err := cachingsha2.Rounds(a.authString)
	if err != nil {
		v.unsuref(checkPassword, "%s has a stored hash the operator does not parse", name)
		return nil
	}
	if rounds > tenantMaxVerifiedRounds {
		v.unsuref(checkPassword, "%s has a stored hash with more than %d rounds", name, tenantMaxVerifiedRounds)
		return nil
	}
	var match bool
	var verr error
	if err := withHashSlot(ctx, func() { match, verr = tenantPasswordVerifier(a.authString, p.password) }); err != nil {
		return err
	}
	switch {
	case verr != nil:
		v.unsuref(checkPassword, "%s has a stored hash the operator does not parse", name)
	case !match:
		v.driftf(checkPassword, "%s does not have the Secret's password", name)
	}
	return nil
}

// checkPasswordAge mirrors what IDENTIFIED BY renews: password_last_changed.
// With an effective lifetime (the account's password_lifetime, else
// @@default_password_lifetime) above zero, a password at or past it is
// drift (the re-apply would renew it) and an unknown age is inconclusive.
// "Now" is passwordAgeNow: the read's server time carried forward, with a
// TTL of margin toward drift.
func (v *verification) checkPasswordAge(a *snapshotAccount, name string) {
	lifetime := v.snap.defaultPasswordLifetime
	if a.passwordLifetimeSet {
		lifetime = a.passwordLifetime
	}
	if lifetime <= 0 {
		return
	}
	if !a.lastChangedKnown {
		v.unsuref(checkPasswordAge, "%s has no known password age under a password lifetime", name)
		return
	}
	if v.snap.passwordAgeNow()-a.lastChanged >= lifetime*86400 {
		v.driftf(checkPasswordAge, "%s has a password at or past its lifetime", name)
	}
}

func sqlModeHas(mode, flag string) bool {
	for _, m := range strings.Split(mode, ",") {
		if strings.EqualFold(strings.TrimSpace(m), flag) {
			return true
		}
	}
	return false
}

// checkGrantPrincipals: each grants[] principal exists at '%'. The apply
// never creates one; a missing one makes the full path report
// GrantUserMissing.
func (v *verification) checkGrantPrincipals() {
	for _, g := range v.in.grants {
		if v.snap.account(g.Username, tenantUserHost) == nil {
			v.driftf(checkGrantPrincipal, "grants[] user %s is missing at '%%'", g.Username)
		}
	}
}

// checkRestrictions mirrors repairTenantRestrictions: a restriction the
// repair would lift is drift; everything the repair only warns about, or
// skips, is not.
func (v *verification) checkRestrictions() {
	s := v.snap
	if !v.in.status.DatabaseCreated || s.grantorRestrictionsUndecodable {
		// The repair does nothing in either case.
		return
	}
	scope, _ := newTenantRestrictionScope(v.in.databaseName, s.grantorRestrictions, s.lowerCaseTableNames)
	for _, account := range recordedTenantAccounts(v.in.status) {
		a := s.accounts[account]
		if a == nil || a.restrictionsUndecodable {
			// No row: the repair's read finds none. Undecodable: the repair
			// warns and skips the account.
			continue
		}
		self := account.user == s.grantor.user && account.host == strings.ToLower(s.grantor.host)
		if len(liftableRestrictions(scope, s.grantor, account, a.restrictions, self)) > 0 {
			v.driftf(checkRestrictions, "%s has a legacy escaped-spelling restriction the repair lifts", account)
		}
	}
}

// checkPrivileges runs the apply's own revoke plans against the snapshot
// (any revoke the apply would issue is drift) and checks that the desired
// privileges are held on forms[0] (the apply's unconditional GRANT).
func (v *verification) checkPrivileges(ctx context.Context) {
	forms := grantDatabaseSpellings(v.in.databaseName)
	check := func(kind, username string, hosts []string, privileges []v1beta1.MysqlPrivilege) {
		plans, err := planSchemaRevokes(kind, forms, username, hosts, privileges)
		if err != nil {
			v.unsuref(checkPrivilegesSurplus, "the revoke plan for %s does not render", username)
			return
		}
		for i, plan := range plans {
			var surplus bool
			err := plan.runWith(ctx, v.snap.heldPrivileges, func(string) error {
				surplus = true
				return nil
			})
			if err != nil {
				v.unsuref(checkPrivilegesSurplus, "privileges of %s on %s cannot be judged", username, plan.database)
				continue
			}
			if surplus {
				v.driftf(checkPrivilegesSurplus, "%s holds privileges on %s the apply revokes", username, plan.database)
			}
			if i != 0 {
				continue
			}
			for _, host := range hosts {
				account := mysqlAccount{user: username, host: host}
				held, err := v.snap.heldPrivileges(ctx, plan.database, account)
				if err != nil {
					v.unsuref(checkPrivilegesMissing, "privileges of %s on %s cannot be judged", account, plan.database)
					continue
				}
				if len(plan.missing(held)) > 0 {
					v.driftf(checkPrivilegesMissing, "%s lacks declared privileges on %s", account, plan.database)
				}
			}
		}
	}
	check(v.in.owner.kind, v.in.owner.username, v.in.owner.hosts, v.in.owner.privileges)
	for _, u := range v.in.users {
		check(u.kind, u.username, u.hosts, u.privileges)
	}
	for i, g := range v.in.grants {
		if v.snap.account(g.Username, tenantUserHost) == nil {
			// The full path stops at GrantUserMissing before any GRANT.
			continue
		}
		check(fmt.Sprintf("spec.grants[%d].username", i), g.Username, defaultHosts, g.Privileges)
	}
}

// writeAheadIsPresentationOnly reports whether the full path may skip its
// write-ahead stamp because the stamp would change only how the tenant is
// presented, not what its records say. It is an allowlist: after resets
// Phase, Message, ObservedGeneration and the Ready condition to before's
// values, and anything else that still differs (the ledger, hosts, pending
// names, databaseCreated(Time), withdrawals, or any field added later)
// requires the stamp, as today.
//
// It applies only to a full apply entered from verification with an
// inconclusive verdict whose preflight found the schema and every recorded
// account present (the caller checks that first): the records then cover
// everything the apply will touch, nothing needs withdrawing if the apply
// fails, and the receipt has not advanced, so a crash mid-apply is
// verified again on the next reconcile. Keeping the stamp off keeps the
// tenant Ready through the re-apply.
func writeAheadIsPresentationOnly(before, after *v1beta1.MysqlDatabaseStatus) bool {
	probe := after.DeepCopy()
	probe.Phase = before.Phase
	probe.Message = before.Message
	probe.ObservedGeneration = before.ObservedGeneration
	isReady := func(c metav1.Condition) bool { return c.Type == v1beta1.ConditionReady }
	idx := slices.IndexFunc(probe.Conditions, isReady)
	prior := meta.FindStatusCondition(before.Conditions, v1beta1.ConditionReady)
	switch {
	case prior != nil && idx >= 0:
		probe.Conditions[idx] = *prior.DeepCopy()
	case prior != nil:
		probe.Conditions = append(probe.Conditions, *prior.DeepCopy())
	case idx >= 0:
		probe.Conditions = slices.Delete(probe.Conditions, idx, idx+1)
	}
	return reflect.DeepEqual(normalizeStatusForCompare(probe), normalizeStatusForCompare(before.DeepCopy()))
}

// normalizeStatusForCompare treats nil and empty slices alike, which a
// JSON round trip does.
func normalizeStatusForCompare(st *v1beta1.MysqlDatabaseStatus) *v1beta1.MysqlDatabaseStatus {
	if len(st.Conditions) == 0 {
		st.Conditions = nil
	}
	if len(st.OwnerHosts) == 0 {
		st.OwnerHosts = nil
	}
	if len(st.PendingOwnerHosts) == 0 {
		st.PendingOwnerHosts = nil
	}
	if len(st.AppliedGrants) == 0 {
		st.AppliedGrants = nil
	}
	if len(st.AppliedUsers) == 0 {
		st.AppliedUsers = nil
	}
	return st
}

// eventTenantRepairedAfterFailover records that a drifted tenant was
// repaired by the full apply after a failover. The message names the failed
// post-conditions, never a value.
func (r *MysqlDatabaseReconciler) eventTenantRepairedAfterFailover(mdb *v1beta1.MysqlDatabase, site string, findings []string) {
	r.Recorder.Eventf(mdb, corev1.EventTypeNormal, v1beta1.EventTenantRepairedAfterFailover,
		"database %s did not match its declared state on the primary of site %s and was re-applied: %s",
		mdb.Spec.DatabaseName, site, strings.Join(findings, "; "))
}

// eventTenantPasswordUnverifiable records the backslash password under
// NO_BACKSLASH_ESCAPES case, naming the accounts.
func (r *MysqlDatabaseReconciler) eventTenantPasswordUnverifiable(mdb *v1beta1.MysqlDatabase, accounts []string) {
	r.Recorder.Eventf(mdb, corev1.EventTypeWarning, v1beta1.EventTenantPasswordUnverifiable,
		"the password of %s contains a backslash and the primary's sql_mode includes NO_BACKSLASH_ESCAPES: the stored password differs from the Secret's; remove NO_BACKSLASH_ESCAPES from the global sql_mode or use a password without a backslash",
		strings.Join(accounts, ", "))
}

// TenantStatementCoverage classifies one statement of the tenant apply path
// and returns the verifier checks registered for its shape: the coverage
// registry, exported for TestApplyStatementsCoveredByVerifier in
// test/component, which runs real applies against the fake server and
// fails on any statement without a registered check.
func TenantStatementCoverage(stmt string) (shape string, checks []string, ok bool) {
	s, ok := classifyTenantStatement(stmt)
	if !ok {
		return "", nil, false
	}
	for _, c := range tenantVerifierChecks[s] {
		checks = append(checks, string(c))
	}
	return string(s), checks, len(checks) > 0
}
