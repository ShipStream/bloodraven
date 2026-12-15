package fakemysql

import (
	"fmt"
	"strings"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// credentialStoredAuthQuery is the controller's read of one '%' account's
// stored credential (credential_encoding.go), repeated here like the
// snapshot statements in verify.go.
const credentialStoredAuthQuery = "SELECT plugin, authentication_string, account_locked = 'N' AND " +
	"COALESCE(CAST(JSON_EXTRACT(User_attributes, '$.Password_locking.failed_login_attempts') AS UNSIGNED), 0) > 0 " +
	"FROM mysql.user WHERE User = ? AND Host = '%'"

// setSession applies a SET SESSION statement to this session. Two forms of
// sql_mode are modelled: the operator's pin (mysql.SetSessionSQLModeStatement,
// recognised by its exact text) and a quoted mode list. Anything else is an
// error, like every statement the model does not know.
func (c *conn) setSession(stmt string) error {
	if stmt == mysql.SetSessionSQLModeStatement {
		c.sqlMode = withoutSQLModeFlag(c.sqlMode, "NO_BACKSLASH_ESCAPES")
		return nil
	}
	if rest, ok := strings.CutPrefix(stmt, "SET SESSION sql_mode = '"); ok {
		if list, ok := strings.CutSuffix(rest, "'"); ok && !strings.Contains(list, "'") {
			c.sqlMode = normalizeSQLMode(list)
			return nil
		}
	}
	return fmt.Errorf("fake mysql: unmodelled session statement %q", stmt)
}

// withoutSQLModeFlag replaces flag in mode by the empty string, as REPLACE
// does, then drops the empty list element that leaves, as MySQL does when it
// stores the result.
func withoutSQLModeFlag(mode, flag string) string {
	return normalizeSQLMode(strings.ReplaceAll(mode, flag, ""))
}

// normalizeSQLMode drops empty elements and spaces from a sql_mode list and
// upper-cases it, as the server reports a mode it accepted.
func normalizeSQLMode(mode string) string {
	var out []string
	for _, m := range strings.Split(mode, ",") {
		if m = strings.ToUpper(strings.TrimSpace(m)); m != "" {
			out = append(out, m)
		}
	}
	return strings.Join(out, ",")
}
