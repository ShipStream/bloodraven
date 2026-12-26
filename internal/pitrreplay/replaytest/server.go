// Package replaytest runs real MySQL servers for the native tests of the
// parallel replay. They use the host's network on the loopback interface, so
// that a server can connect to a replication source in the test process.
package replaytest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql" // the driver sql.Open uses

	"github.com/shipstream/bloodraven/internal/pitrplan"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Password is root's.
const Password = "replay-native-only"

// Server is a mysqld in a container.
type Server struct {
	t    *testing.T
	Name string
	Port int
	DB   *sql.DB
}

// Skip skips a test that was not asked for.
func Skip(t *testing.T) {
	t.Helper()
	if os.Getenv("BLOODRAVEN_PITR_NATIVE_TEST") != "1" {
		t.Skip("set BLOODRAVEN_PITR_NATIVE_TEST=1 (needs docker and the mysql:9.7 image)")
	}
}

// Start runs a server with the replication settings of a site. dockerArgs go
// before the image, flags to mysqld.
func Start(t *testing.T, serverID int, dockerArgs []string, flags ...string) *Server {
	t.Helper()
	Skip(t)
	image := os.Getenv("BLOODRAVEN_PITR_NATIVE_MYSQL_IMAGE")
	if image == "" {
		image = "mysql:9.7"
	}
	s := &Server{t: t, Name: fmt.Sprintf("prr-%d-%d", serverID%1000, time.Now().UnixNano()), Port: FreePort(t)}
	args := append([]string{"run", "-d", "--name", s.Name, "--network", "host", "-e", "MYSQL_ROOT_PASSWORD=" + Password, "-e", "MYSQL_ROOT_HOST=%"}, dockerArgs...)
	args = append(args, image, "--port="+strconv.Itoa(s.Port), "--bind-address=127.0.0.1", "--mysqlx=OFF", "--server-id="+strconv.Itoa(serverID),
		"--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--log-bin=mysql-bin", "--log-replica-updates=ON", "--skip-replica-start=ON",
		"--log-bin-trust-function-creators=ON", "--sync-binlog=0", "--innodb-flush-log-at-trx-commit=2")
	s.Docker(append(args, flags...)...)
	t.Cleanup(func() {
		if t.Failed() {
			// The container goes away, and with it all that explains the
			// failure.
			state, _ := exec.Command("docker", "inspect", "-f", "{{json .State}}", s.Name).CombinedOutput()
			out, _ := exec.Command("docker", "logs", s.Name).CombinedOutput()
			t.Logf("server %d (%s): %s\nits log:\n%s", serverID, s.Name, state, out)
		}
		if s.DB != nil {
			_ = s.DB.Close()
		}
		_ = exec.Command("docker", "rm", "-f", "-v", s.Name).Run()
	})
	return s
}

// WaitUp waits until the server accepts connections. The one that initializes
// the data directory does not listen.
func (s *Server) WaitUp() *Server {
	s.t.Helper()
	db, err := sql.Open("mysql", fmt.Sprintf("root:%s@tcp(127.0.0.1:%d)/?multiStatements=true", Password, s.Port))
	if err != nil {
		s.t.Fatal(err)
	}
	s.DB = db
	Wait(s.t, s.Name+" to accept connections", 3*time.Minute, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return db.PingContext(ctx) == nil
	})
	s.Exec("RESET BINARY LOGS AND GTIDS")
	return s
}

// FreePort returns a port nothing listens on.
func FreePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// Wait polls until done.
func Wait(t *testing.T, what string, limit time.Duration, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(limit); !done(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// Docker runs a docker command.
func (s *Server) Docker(args ...string) string {
	s.t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		s.t.Fatalf("docker %.300q: %v\n%s", args, err, out)
	}
	return string(out)
}

// Exec runs statements in one session, which nothing uses afterwards.
func (s *Server) Exec(statements ...string) {
	s.t.Helper()
	conn, err := s.DB.Conn(context.Background())
	if err != nil {
		s.t.Fatal(err)
	}
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }) }()
	for _, q := range statements {
		if _, err := conn.ExecContext(context.Background(), q); err != nil {
			s.t.Fatalf("%.300s: %v", q, err)
		}
	}
}

// Query returns the rows, with tabs between their columns.
func (s *Server) Query(query string) []string {
	s.t.Helper()
	rows, err := s.DB.Query(query)
	if err != nil {
		s.t.Fatalf("%.300s: %v", query, err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		s.t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		into := make([]any, len(columns))
		for i := range values {
			into[i] = &values[i]
		}
		if err := rows.Scan(into...); err != nil {
			s.t.Fatal(err)
		}
		row := make([]string, len(columns))
		for i, v := range values {
			if row[i] = v.String; !v.Valid {
				row[i] = "NULL"
			}
		}
		out = append(out, strings.Join(row, "\t"))
	}
	if err := rows.Err(); err != nil {
		s.t.Fatal(err)
	}
	return out
}

// Value is the first row of a query.
func (s *Server) Value(query string) string {
	s.t.Helper()
	rows := s.Query(query)
	if len(rows) == 0 {
		return ""
	}
	return rows[0]
}

// Executed is gtid_executed.
func (s *Server) Executed() pitrplan.Set {
	s.t.Helper()
	return pitrplan.MustParseSet(s.Value("SELECT @@GLOBAL.gtid_executed"))
}

// Binlogs closes the current binlog file and copies all closed ones to dir.
// It returns their names, in order.
func (s *Server) Binlogs(dir string) []string {
	s.t.Helper()
	s.Exec("FLUSH BINARY LOGS")
	var names []string
	for _, row := range s.Query("SHOW BINARY LOGS") {
		names = append(names, strings.Split(row, "\t")[0])
	}
	names = names[:len(names)-1]
	for _, name := range names {
		s.Docker("cp", s.Name+":/var/lib/mysql/"+name, filepath.Join(dir, name))
		if err := os.Chmod(filepath.Join(dir, name), 0o644); err != nil {
			s.t.Fatal(err)
		}
	}
	return names
}

// Order lists the transactions of binlog files in their order.
func Order(t *testing.T, dir string, names []string) []string {
	t.Helper()
	var out []string
	for _, name := range names {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		index, err := sidecar.InspectTransactions(f, sidecar.TxIndexOptions{Label: name})
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		for i := range index.Txns {
			out = append(out, index.GTID(i).String())
		}
	}
	return out
}

var autoIncrement = regexp.MustCompile(` AUTO_INCREMENT=\d+`)

// Snapshot is the content of the server: rows, every kind of definition with
// its status, accounts and grants.
func (s *Server) Snapshot() []string {
	s.t.Helper()
	const user = "NOT IN ('mysql', 'sys', 'performance_schema', 'information_schema')"
	var out []string
	add := func(kind string, rows []string) {
		for _, r := range rows {
			out = append(out, kind+" "+autoIncrement.ReplaceAllString(r, ""))
		}
	}
	add("schema", s.Query("SELECT SCHEMA_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME "+user+" ORDER BY 1"))
	for _, table := range s.Query("SELECT CONCAT('`', TABLE_SCHEMA, '`.`', TABLE_NAME, '`') FROM information_schema.TABLES WHERE TABLE_TYPE = 'BASE TABLE' AND TABLE_SCHEMA " + user + " ORDER BY 1") {
		add("table", s.Query("SHOW CREATE TABLE "+table))
		add("rows", s.Query("CHECKSUM TABLE "+table+" EXTENDED"))
	}
	add("view", s.Query("SELECT TABLE_SCHEMA, TABLE_NAME, VIEW_DEFINITION, DEFINER, SECURITY_TYPE FROM information_schema.VIEWS WHERE TABLE_SCHEMA "+user+" ORDER BY 1, 2"))
	add("routine", s.Query("SELECT ROUTINE_SCHEMA, ROUTINE_NAME, ROUTINE_DEFINITION, DEFINER, SQL_MODE FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA "+user+" ORDER BY 1, 2"))
	add("trigger", s.Query("SELECT TRIGGER_SCHEMA, TRIGGER_NAME, ACTION_STATEMENT, ACTION_ORDER, DEFINER, SQL_MODE FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA "+user+" ORDER BY 1, 2"))
	add("event", s.Query("SELECT EVENT_SCHEMA, EVENT_NAME, EVENT_DEFINITION, STATUS, INTERVAL_VALUE, INTERVAL_FIELD, DEFINER FROM information_schema.EVENTS WHERE EVENT_SCHEMA "+user+" ORDER BY 1, 2"))
	add("account", s.Query("SELECT User, Host, plugin, HEX(authentication_string), account_locked FROM mysql.user WHERE User NOT LIKE 'mysql.%' AND User <> 'root' ORDER BY 1, 2"))
	for _, account := range s.Query("SELECT CONCAT(QUOTE(User), '@', QUOTE(Host)) FROM mysql.user WHERE User NOT LIKE 'mysql.%' AND User <> 'root' ORDER BY 1") {
		add("grant", s.Query("SHOW GRANTS FOR "+account))
	}
	return out
}

// Diff is the lines only one of two lists has, or "".
func Diff(a, b []string) string {
	if slices.Equal(a, b) {
		return ""
	}
	var out strings.Builder
	for _, side := range []struct {
		mark        string
		list, other []string
	}{{"-", a, b}, {"+", b, a}} {
		for _, line := range side.list {
			if !slices.Contains(side.other, line) && out.Len() < 4000 {
				fmt.Fprintf(&out, "%s %.400s\n", side.mark, line)
			}
		}
	}
	if out.Len() == 0 {
		for i := range a {
			if a[i] != b[i] {
				end := min(i+12, len(a), len(b))
				return fmt.Sprintf("the order differs from line %d on:\n- %q\n+ %q", i, a[i:end], b[i:end])
			}
		}
	}
	return out.String()
}

const serialDriver = `
import importlib.util, json, os
spec = importlib.util.spec_from_file_location("restore_script", "/tmp/restore_script.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
cov = json.load(open("/tmp/stage/coverage.json"))
for f in cov["files"]:
    f["_path"] = os.path.join("/tmp/stage", f["path"])
m._run_pitr_segments("127.0.0.1", int(os.environ["REPLAY_PORT"]), "root", os.environ["MYSQL_PWD"], cov, m._resolve_mysqlbinlog())
print("SERIAL DONE")
`

// SerialReplay replays a staged plan with restore.py's own serial replay.
func (s *Server) SerialReplay(stage string) {
	s.t.Helper()
	_, self, _, _ := runtime.Caller(0)
	script := filepath.Join(filepath.Dir(self), "../../controller/restore_script.py")
	driver := filepath.Join(s.t.TempDir(), "serial.py")
	if err := os.WriteFile(driver, []byte(serialDriver), 0o644); err != nil {
		s.t.Fatal(err)
	}
	s.Docker("exec", s.Name, "rm", "-rf", "/tmp/stage")
	s.Docker("cp", stage, s.Name+":/tmp/stage")
	s.Docker("cp", script, s.Name+":/tmp/restore_script.py")
	s.Docker("cp", driver, s.Name+":/tmp/serial.py")
	out := s.Docker("exec", "-e", "MYSQL_PWD="+Password, "-e", "REPLAY_PORT="+strconv.Itoa(s.Port), s.Name, "mysqlsh", "--no-defaults", "--no-wizard", "--py", "-f", "/tmp/serial.py")
	if !strings.Contains(out, "SERIAL DONE") {
		s.t.Fatalf("serial replay:\n%s", out)
	}
}
