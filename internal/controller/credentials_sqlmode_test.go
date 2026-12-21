package controller

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// Every admin session runs under mysql.SessionSQLModeExpr: the driver sends
// the DSN parameter on each new connection, and the parameter survives the
// DSN openMySQLWith formats.
func TestAdminDriverConfigPinsSQLMode(t *testing.T) {
	for name, opts := range map[string]mysqlDialOptions{"interactive": interactiveDialOptions, "bulk": bulkReadDialOptions} {
		t.Run(name, func(t *testing.T) {
			cfg := adminDriverConfig(opts, "bloodraven", `a\b'c`, "db:3306", "")
			if !mysql.SQLModePinned(cfg) {
				t.Fatalf("admin driver config params = %v; want the sql_mode pin", cfg.Params)
			}
			parsed, err := mysql.ParseDSN(cfg.FormatDSN())
			if err != nil {
				t.Fatalf("parse the formatted DSN: %v", err)
			}
			if !mysql.SQLModePinned(parsed) {
				t.Fatalf("the pin did not survive the DSN: %v", parsed.Params)
			}
			if parsed.Passwd != `a\b'c` || parsed.ReadTimeout != opts.readTimeout {
				t.Fatal("the DSN lost the session's other settings")
			}
		})
	}
	if got := AdminSessionInitStatements(); !slices.Equal(got, []string{mysql.SetSessionSQLModeStatement}) {
		t.Fatalf("AdminSessionInitStatements() = %q; want the pin only", got)
	}
}

// initScriptRun runs the first-boot script for fg under bash against a stub
// mysql client that writes each invocation's stdin to its own file, with
// the given credential files mounted. It returns the stdin of every
// invocation, in order.
func initScriptRun(t *testing.T, fg *v1beta1.MysqlFailoverGroup, creds map[string]map[string]string) []string {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Fatal("bash is required: the first-boot script is tested by running it")
	}
	base := t.TempDir()
	sock := filepath.Join(base, "s.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Skipf("cannot create unix socket: %v", err)
	}
	defer func() { _ = ln.Close() }()
	write := func(dir string, files map[string]string) {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		for name, v := range files {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	credDir := filepath.Join(base, "creds")
	for role, files := range creds {
		write(filepath.Join(credDir, role), files)
	}
	bin, out := filepath.Join(base, "bin"), filepath.Join(base, "sql")
	write(bin, nil)
	write(out, nil)
	// -Nse is the clone-plugin probe: answer "installed". Every other
	// invocation is a heredoc or an -e statement; record its input.
	stub := "#!/bin/bash\nfor a in \"$@\"; do case \"$a\" in -Nse) echo 1; exit 0;; -e) shift; break;; esac; done\n" +
		"n=$(ls " + out + " | wc -l)\nf=" + out + "/$(printf %03d $n)\n" +
		"for a in \"$@\"; do case \"$prev\" in -e) printf '%s\\n' \"$a\" > \"$f\"; exit 0;; esac; prev=$a; done\n" +
		"cat > \"$f\"\n"
	write(bin, map[string]string{"mysql": stub})
	if err := os.Chmod(filepath.Join(bin, "mysql"), 0o700); err != nil {
		t.Fatal(err)
	}
	script := strings.ReplaceAll(generateInitUsersScript(fg), "/etc/mysql/creds", credDir)
	cmd := exec.Command(bash, "-c", script)
	cmd.Env = append(os.Environ(), "SOCKET="+sock, "PATH="+bin+":"+os.Getenv("PATH"))
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("script failed: %v\n%s", err, output)
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatal(err)
	}
	var inputs []string
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(out, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, string(b))
	}
	return inputs
}

// Every heredoc of the first-boot script that renders a password starts
// by pinning its session's sql_mode, so a global NO_BACKSLASH_ESCAPES does
// not store the escaped form; the password literal is escapeSingleQuotes'.
func TestInitUsersScriptPinsSQLMode(t *testing.T) {
	const pw = `a\b'c`
	creds := map[string]map[string]string{"replication": {"username": "replicator", "password": pw}}
	for _, role := range []string{"operator", "app", "readonly", "monitor", "backup"} {
		creds[role] = map[string]string{"username": role + "_user", "password": pw}
	}
	inputs := initScriptRun(t, credentialsModeGroup(), creds)
	pin := mysql.SetSessionSQLModeStatement + ";"
	var identified int
	for i, in := range inputs {
		if !strings.Contains(in, "IDENTIFIED BY") {
			continue
		}
		identified++
		if first, _, _ := strings.Cut(in, "\n"); first != pin {
			t.Errorf("invocation %d renders a password but starts with %q, not the pin:\n%s", i, first, in)
		}
		if !strings.Contains(in, `IDENTIFIED BY 'a\\b''c'`) {
			t.Errorf("invocation %d does not render the password as escapeSingleQuotes does:\n%s", i, in)
		}
	}
	// operator, replication and the four other roles.
	if identified != 6 {
		t.Fatalf("%d invocations rendered a password; want 6 (operator, replication, app, readonly, monitor, backup):\n%q", identified, inputs)
	}
}

// keyringTenantSpecHashPins are ComputeSpecHash values of specHashPinGroup's
// sites, computed at 7092af85 (before #398) and moved on purpose by
// deployment-pod-render-v10-sidecar-aux-token-group-uid and then
// deployment-pod-render-v11-restart-cost, which ship together and roll
// every group once. The
// first-boot script lives in the init-users ConfigMap, which is not a hash
// input, so its sql_mode pin must leave every value unchanged: a change
// here would roll every site of every group on upgrade.
var keyringTenantSpecHashPins = map[string]string{
	"dc1": "e90e0a4034c6fd70",
	"dc2": "dca259e2d46f4add",
}

func specHashPinGroup() *v1beta1.MysqlFailoverGroup {
	fg := newTestFG()
	fg.Spec.Sidecar.Image = "bloodraven-sidecar:spec-hash-pin"
	fg.Spec.Credentials = credentialsModeGroup().Spec.Credentials
	return fg
}

func TestInitUsersScriptNotAHashInput(t *testing.T) {
	fg := specHashPinGroup()
	if !strings.Contains(generateInitUsersScript(fg), mysql.SetSessionSQLModeStatement) {
		t.Fatal("the init script does not carry the sql_mode pin this test is about")
	}
	for _, site := range fg.Spec.Sites {
		got := ComputeSpecHash(fg, site, "", testPITRRender(fg))
		if want := keyringTenantSpecHashPins[site.Name]; got != want {
			t.Errorf("ComputeSpecHash(%s) = %q; want %q, the value before the init script changed", site.Name, got, want)
		}
	}
}

// operatorSQLOutsideLiterals returns stmt with its single-quoted literals
// and backtick identifiers removed, as MySQL reads them in a session
// without NO_BACKSLASH_ESCAPES: a backslash escapes the next character and
// a doubled quote is one quote.
func operatorSQLOutsideLiterals(t *testing.T, stmt string) string {
	t.Helper()
	var out strings.Builder
	for i := 0; i < len(stmt); i++ {
		switch c := stmt[i]; c {
		case '\'':
			for i++; ; i++ {
				if i >= len(stmt) {
					t.Fatalf("unterminated literal in %q", stmt)
				}
				if stmt[i] == '\\' {
					i++
					continue
				}
				if stmt[i] == '\'' {
					if i+1 < len(stmt) && stmt[i+1] == '\'' {
						i++
						continue
					}
					break
				}
			}
			out.WriteString("''")
		case '`':
			end := strings.IndexByte(stmt[i+1:], '`')
			if end < 0 {
				t.Fatalf("unterminated identifier in %q", stmt)
			}
			i += end + 1
			out.WriteString("``")
		default:
			out.WriteByte(c)
		}
	}
	return out.String()
}

// The pin keeps whatever else the server's sql_mode holds, ANSI_QUOTES and
// PIPES_AS_CONCAT included. The operator's statements must therefore mean
// the same under both: single-quoted literals and backtick identifiers
// only, no double-quoted text and no ||.
func TestOperatorSQLUsesNoDoubleQuotedLiterals(t *testing.T) {
	const pw = `p"w||\x'y`
	var stmts []string
	add := func(s ...string) { stmts = append(stmts, s...) }
	must := func(s string, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	mustAll := func(s []string, err error) []string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	hosts := []string{"%", "10.0.0.1"}
	add(must(renderCreateDatabase("acme_wms", "utf8mb4", "utf8mb4_0900_ai_ci")))
	add(must(renderAlterDatabase("acme_wms", "utf8mb4", "")))
	add(mustAll(renderOwnerUserStatements("acme", pw, hosts))...)
	add(mustAll(renderTenantUserStatements("spec.users[0]", "acme_rw", pw, hosts,
		&v1beta1.MysqlUserResourceLimits{MaxUserConnections: 5, MaxQueriesPerHour: 10}))...)
	add(must(renderGrant("spec.users[0]", []v1beta1.MysqlPrivilege{"SELECT", "INSERT"}, "acme_wms", "acme_rw", hosts)))
	add(must(renderDropDatabase("acme_wms")))
	add(must(renderDropUser("spec.users[0]", "acme_rw", hosts)))

	// The credential reconciler's role statements, captured.
	fg := credentialsModeGroup()
	fg.Namespace = "ns"
	var objs []runtime.Object
	for _, name := range reservedSecretNames(fg) {
		objs = append(objs, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name},
			Data: map[string][]byte{"username": []byte(name + "_user"), "password": []byte(pw)}})
	}
	r := &MysqlFailoverGroupReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme()).WithRuntimeObjects(objs...).Build()}
	roles := r.buildRoles(context.Background(), fg)
	if len(roles) != 5 {
		t.Fatalf("built %d roles; want 5", len(roles))
	}
	for _, role := range roles {
		capture := &credGrantDB{adminPrivs: 1}
		db := sql.OpenDB(capture)
		if err := reconcileRole(context.Background(), db, role); err != nil {
			t.Fatalf("reconcileRole(%s): %v", role.name, err)
		}
		_ = db.Close()
		add(capture.stmts...)
	}
	add(fmt.Sprintf(appSystemSchemaRevoke, escapeSingleQuotes("app_user")))
	add(credentialEncodingRepairStatement(credentialEncodingAccount{user: "repl", password: pw, replication: true}, true))

	if len(stmts) < 20 {
		t.Fatalf("only %d statements rendered", len(stmts))
	}
	// The scanner itself: text inside literals is ignored, text outside
	// is not.
	if got := operatorSQLOutsideLiterals(t, `SELECT 'a\'"||''b', "x" || y`); got != `SELECT '', "x" || y` {
		t.Fatalf("scanner kept %q", got)
	}
	for _, stmt := range stmts {
		outside := operatorSQLOutsideLiterals(t, stmt)
		if strings.Contains(outside, `"`) || strings.Contains(outside, "||") {
			t.Errorf("statement uses a double quote or || outside a literal: %q", stmt)
		}
	}
}
