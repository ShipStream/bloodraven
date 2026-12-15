package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// The one-time credential encoding check (#398).
//
// Operators before the sql_mode pin rendered every operator-managed
// password with escapeSingleQuotes on a session that kept the server's
// sql_mode. A server whose global sql_mode held NO_BACKSLASH_ESCAPES stored
// such a password with each backslash doubled: the first-boot init script
// for every account it creates, and reconcileRole for the role accounts.
// The pinned sessions now store the Secret's password, which leaves those
// accounts behind: a role account no client can log in to with its Secret,
// and a replication account that works only because CHANGE REPLICATION
// SOURCE and CLONE sent the doubled form too, which the pinned statements no
// longer do.
//
// The check repairs them once per group, from evidence and without a login
// attempt: for every operator-managed account whose Secret password
// contains a backslash it reads plugin and authentication_string from
// mysql.user on the primary and recomputes the caching_sha2_password hash
// of the Secret's password and of its doubled form (verifyStoredPassword).
//
//   - The Secret's password matches: nothing to do. This is every account
//     on a server without NO_BACKSLASH_ESCAPES, and every account already
//     repaired.
//   - The doubled form matches: ALTER USER ... IDENTIFIED BY the Secret's
//     password, then read the hash back and require the Secret's to match.
//     The replication account (whatever replicationCredentials returns,
//     the operator account included) adds RETAIN CURRENT PASSWORD, so the
//     running replication channels, which authenticate with the doubled
//     form, keep working with it as the secondary password while every new
//     pinned CHANGE REPLICATION SOURCE and CLONE uses the Secret's.
//   - Neither matches, or the evidence cannot decide (no account, another
//     plugin, a hash with more rounds than the operator computes, a
//     password longer than MySQL stores), or MySQL refuses the repair: a
//     finding. Nothing is written; a WARN log and a Warning Event name the
//     account and the reason once per check, and the check is not retried
//     until the Secrets or the active site change.
//   - A connection, timeout or read-only error: the reconcile returns it
//     and the check runs again on the credential retry interval.
//
// The Secret's password is compared first, so a check interrupted after a
// repair (the annotation not yet written) finds it done and never issues a
// second RETAIN, which would move the Secret's password into the secondary
// slot and drop the doubled form the running channels use.
//
// The check finishes by recording <credential hash>@<active site> in
// CredentialEncodingCheckedAnnotation. A failover therefore re-runs the
// read-back on the new primary, which redoes a repair that had not
// replicated before the old primary was lost.
//
// No credentialGrantsVersion bump: that would make reconcileRole re-issue
// ALTER USER ... IDENTIFIED BY with the same password for every role of
// every group, which password_history or password_reuse_interval refuse
// (ER 3638), stopping the role pass before it reaches the accounts that
// need the repair. Accounts without a backslash are never touched.

// credentialStoredAuthQuery reads the stored credential of one '%' account,
// and whether failed-login tracking can have locked it temporarily: the
// account is not locked by an administrator (ACCOUNT LOCK) and has
// FAILED_LOGIN_ATTEMPTS set.
const credentialStoredAuthQuery = "SELECT plugin, authentication_string, account_locked = 'N' AND " +
	"COALESCE(CAST(JSON_EXTRACT(User_attributes, '$.Password_locking.failed_login_attempts') AS UNSIGNED), 0) > 0 " +
	"FROM mysql.user WHERE User = ? AND Host = '%'"

// credentialEncodingAccount is one operator-managed account the check
// covers.
type credentialEncodingAccount struct {
	// role names the account in logs and Events: a credentialRole name,
	// "replication" for a dedicated replication account, or both joined
	// with "+" when the operator account replicates.
	role     string
	user     string
	password string
	// replication marks the account replicationCredentials returns: its
	// repair keeps the replaced password as the secondary one.
	replication bool
}

// credentialEncodingAccounts returns the accounts the check covers: each
// resolved role and the replication account, de-duplicated by username,
// only where the Secret password contains a backslash. Roles are in
// buildRoles order; a later role naming the same username replaces the
// earlier password, as reconcileRole's last ALTER USER does.
func credentialEncodingAccounts(roles []credentialRole, operatorData map[string][]byte) []credentialEncodingAccount {
	var out []credentialEncodingAccount
	index := map[string]int{}
	add := func(role, user, password string, replication bool) {
		if user == "" || password == "" {
			return
		}
		if i, ok := index[user]; ok {
			a := &out[i]
			if !slices.Contains(strings.Split(a.role, "+"), role) {
				a.role += "+" + role
			}
			if !replication {
				a.password = password
			}
			a.replication = a.replication || replication
			return
		}
		index[user] = len(out)
		out = append(out, credentialEncodingAccount{role: role, user: user, password: password, replication: replication})
	}
	for _, role := range roles {
		user, password, ok := strings.Cut(role.secretName, "\x00")
		if ok {
			add(role.name, user, password, false)
		}
	}
	if user, password, problem := replicationCredentials(operatorData); problem == "" {
		add("replication", user, password, true)
	}
	return slices.DeleteFunc(out, func(a credentialEncodingAccount) bool { return !strings.Contains(a.password, `\`) })
}

// doubledBackslashes is the form an operator before the sql_mode pin stored
// under NO_BACKSLASH_ESCAPES: escapeSingleQuotes' doubled backslashes, kept
// literally. Doubled single quotes were read as one either way.
func doubledBackslashes(password string) string {
	return strings.ReplaceAll(password, `\`, `\\`)
}

// storedEncoding is what an account's mysql.user row proves.
type storedEncoding int

const (
	// storedAsSecret: the stored password is the Secret's.
	storedAsSecret storedEncoding = iota
	// storedDoubled: the stored password is the Secret's with every
	// backslash doubled.
	storedDoubled
	// storedUndecided: neither, or the evidence cannot decide; the reason
	// says which.
	storedUndecided
)

// storedCredential is what one account's mysql.user row proves.
type storedCredential struct {
	encoding storedEncoding
	// reason says why an undecided row is undecided; it names no value.
	reason string
	// failedLoginTracking: the account has FAILED_LOGIN_ATTEMPTS and is
	// not locked by an administrator.
	failedLoginTracking bool
}

// readStoredEncoding reads a's '%' account and decides which form of its
// Secret password it stores. A non-nil error is a reason to retry (the
// read failed or ctx ended).
func readStoredEncoding(ctx context.Context, db *sql.DB, a credentialEncodingAccount) (storedCredential, error) {
	var plugin string
	var auth []byte
	var st storedCredential
	err := db.QueryRowContext(ctx, credentialStoredAuthQuery, a.user).Scan(&plugin, &auth, &st.failedLoginTracking)
	if errors.Is(err, sql.ErrNoRows) {
		return storedCredential{encoding: storedUndecided, reason: "the account does not exist on '%'"}, nil
	}
	if err != nil {
		return st, fmt.Errorf("read the stored credential of %q: %w", a.user, err)
	}
	match, unsure, err := verifyStoredPassword(ctx, plugin, auth, a.password)
	if err != nil {
		return st, err
	}
	switch {
	case unsure != storedPasswordDecided:
		st.encoding, st.reason = storedUndecided, unsure.String()
		return st, nil
	case match:
		st.encoding = storedAsSecret
		return st, nil
	}
	match, unsure, err = verifyStoredPassword(ctx, plugin, auth, doubledBackslashes(a.password))
	if err != nil {
		return st, err
	}
	// A doubled form longer than MySQL stores cannot be what it stored
	// (storedPasswordTooLong): no match. The plugin and the hash were
	// already accepted above.
	if unsure == storedPasswordDecided && match {
		st.encoding = storedDoubled
		return st, nil
	}
	st.encoding = storedUndecided
	st.reason = "the stored password is neither the Secret's nor the form an older operator stored under NO_BACKSLASH_ESCAPES"
	return st, nil
}

// credentialEncodingRepairStatement sets a's '%' account to its Secret
// password; the replication account keeps the replaced (doubled) password
// as its secondary one.
func credentialEncodingRepairStatement(a credentialEncodingAccount) string {
	stmt := fmt.Sprintf("ALTER USER '%s'@'%%' IDENTIFIED BY '%s'", escapeSingleQuotes(a.user), escapeSingleQuotes(a.password))
	if a.replication {
		stmt += " RETAIN CURRENT PASSWORD"
	}
	return stmt
}

// errCredentialRepairRefused wraps a MySQL refusal of the repair statement:
// a verdict on the statement that a retry does not change.
var errCredentialRepairRefused = errors.New("MySQL refused the repair")

// repairCredentialEncoding sets a's '%' account to its Secret password, on
// a session pinned to mysql.SessionSQLModeExpr, and reads it back.
//
// unlock also clears the account's temporary failed-login lock, for the
// replication account under FAILED_LOGIN_ATTEMPTS. Between the operator's
// upgrade and this repair, a replica re-pointed by the pinned CHANGE
// REPLICATION SOURCE presents the Secret's password to an account that
// stores only the doubled one, and its IO thread's failed attempts lock the
// account (measured on MySQL 9.7: ERROR 3955), which ALTER USER ...
// IDENTIFIED BY does not undo; every channel's next reconnect would then
// fail until the lock time passed. ACCOUNT UNLOCK on an account that is
// not locked by an administrator (failedLoginTracking) resets only that
// temporary state. A connection lost between the two statements leaves the
// lock in place: the next pass finds the Secret's password and does not
// repeat the repair (the credentials page gives the manual unlock).
func repairCredentialEncoding(ctx context.Context, db *sql.DB, a credentialEncodingAccount, unlock bool) error {
	stmts := []string{credentialEncodingRepairStatement(a)}
	if unlock {
		stmts = append(stmts, fmt.Sprintf("ALTER USER '%s'@'%%' ACCOUNT UNLOCK", escapeSingleQuotes(a.user)))
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			var myErr *mysqldriver.MySQLError
			if errors.As(err, &myErr) && !credentialRepairRetryable(err) {
				// The message is MySQL's (a password policy, a missing
				// privilege): it carries no password.
				return fmt.Errorf("%w: error %d: %s", errCredentialRepairRefused, myErr.Number, myErr.Message)
			}
			return fmt.Errorf("exec %s: %w", credentialStatementErrorLabel(a.role, stmt), err)
		}
	}
	got, err := readStoredEncoding(ctx, db, a)
	if err != nil {
		return fmt.Errorf("read back the repaired credential of %q: %w", a.user, err)
	}
	if got.encoding != storedAsSecret {
		// Another writer, or a server that stored something else: retry
		// from the evidence.
		return fmt.Errorf("the repaired credential of %q does not read back as the Secret's (%s)", a.user, got.reason)
	}
	return nil
}

// credentialRepairRetryable reports a repair error that is weather rather
// than MySQL's verdict on the statement: the reconcile's connection or
// deadline, a primary still read-only, a lock wait or deadlock.
func credentialRepairRetryable(err error) bool {
	if transientSQLError(err) {
		return true
	}
	var myErr *mysqldriver.MySQLError
	// 1205: ER_LOCK_WAIT_TIMEOUT. 1213: ER_LOCK_DEADLOCK.
	return errors.As(err, &myErr) && (myErr.Number == 1205 || myErr.Number == 1213)
}

// credentialEncodingFinding is an account the check finished without
// repairing.
type credentialEncodingFinding struct {
	account credentialEncodingAccount
	reason  string
}

// credentialEncodingRun carries one reconcile's check across its passes.
type credentialEncodingRun struct {
	// repaired holds the usernames repaired in this reconcile: the role
	// pass leaves their password alone (it reads back as the Secret's).
	repaired map[string]bool
	findings []credentialEncodingFinding
}

func newCredentialEncodingRun() *credentialEncodingRun {
	return &credentialEncodingRun{repaired: map[string]bool{}}
}

// credentialEncodingCheckpoint is the CredentialEncodingCheckedAnnotation
// value for the current credentials and primary.
func credentialEncodingCheckpoint(credentialHash string, fg *v1beta1.MysqlFailoverGroup) string {
	return credentialHash + "@" + fg.Status.ActiveSite
}

// checkCredentialEncoding runs one pass of the check over accounts.
//
// The pass before a role pass (final false) repairs only what is proven
// doubled, so the role pass, which then leaves the repaired accounts'
// passwords alone, does not replace the replication account's password
// without RETAIN; it defers every other outcome, since a Secret that
// changed is not stored in either form until the role pass ran. The final
// pass decides every account. A returned error means retry.
func (r *MysqlFailoverGroupReconciler) checkCredentialEncoding(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, db *sql.DB, accounts []credentialEncodingAccount, run *credentialEncodingRun, final bool) error {
	logger := r.operationalLogger()
	for _, a := range accounts {
		got, err := readStoredEncoding(ctx, db, a)
		if err != nil {
			return err
		}
		switch got.encoding {
		case storedAsSecret:
			continue
		case storedUndecided:
			if final {
				run.findings = append(run.findings, credentialEncodingFinding{account: a, reason: got.reason})
			}
			continue
		}
		unlock := a.replication && got.failedLoginTracking
		if err := repairCredentialEncoding(ctx, db, a, unlock); err != nil {
			if errors.Is(err, errCredentialRepairRefused) {
				// MySQL's verdict holds in either pass; recorded once, in
				// the final one, so a pass before the role pass only skips.
				if final {
					run.findings = append(run.findings, credentialEncodingFinding{account: a, reason: err.Error()})
				}
				continue
			}
			return err
		}
		run.repaired[a.user] = true
		logger.Info("credential encoding repaired", "fg", fg.Namespace+"/"+fg.Name, "account", a.user, "role", a.role,
			"retainedOldPassword", a.replication, "accountUnlocked", unlock)
	}
	return nil
}

// reportCredentialEncodingFindings logs and records each finding of a
// finished check. It runs once per check, right before the checkpoint is
// written.
func (r *MysqlFailoverGroupReconciler) reportCredentialEncodingFindings(fg *v1beta1.MysqlFailoverGroup, findings []credentialEncodingFinding) {
	logger := r.operationalLogger()
	for _, f := range findings {
		logger.Warn("credential encoding not repaired", "fg", fg.Namespace+"/"+fg.Name, "account", f.account.user,
			"role", f.account.role, "reason", f.reason)
		if r.Recorder != nil {
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventCredentialEncodingNotRepaired,
				"account %q (%s) was not checked or repaired for the NO_BACKSLASH_ESCAPES encoding: %s; the operator wrote nothing to it. Set its password to the Secret's by hand",
				f.account.user, f.account.role, f.reason)
		}
	}
}

// operatorSecretData reads the operator Secret's data for the replication
// account; a missing Secret yields none (the role pass and the topology
// manager report it).
func (r *MysqlFailoverGroupReconciler) operatorSecretData(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (map[string][]byte, error) {
	var s corev1.Secret
	if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: fg.Spec.Credentials.OperatorSecretName}, &s); err != nil {
		return nil, fmt.Errorf("read operator secret for the credential encoding check: %w", err)
	}
	return s.Data, nil
}

// operationalLogger is the operational slog stream, or a discard logger
// for reconcilers built without one (tests).
func (r *MysqlFailoverGroupReconciler) operationalLogger() *slog.Logger {
	if r != nil && r.Logger != nil {
		return r.Logger
	}
	return slog.New(slog.DiscardHandler)
}
