package controller

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/mysql/cachingsha2"
)

// cachingSHA2VectorFile is internal/mysql/cachingsha2/testdata/vectors.json,
// the committed golden vectors TestCachingSHA2GoldenVectors reads. The field
// names are that test's contract.
type cachingSHA2VectorFile struct {
	Comment      string                    `json:"comment"`
	Image        string                    `json:"image"`
	MySQLVersion string                    `json:"mysqlVersion"`
	Vectors      []cachingSHA2Vector       `json:"vectors"`
	OtherPlugins []cachingSHA2OtherPlugins `json:"otherPlugins"`
}

type cachingSHA2Vector struct {
	Name     string `json:"name"`
	Renderer string `json:"renderer"`
	Host     string `json:"host"`
	Rounds   int    `json:"rounds"`
	Password string `json:"password"`
	// AuthString is mysql.user.authentication_string, base64 (the salt
	// holds arbitrary 7-bit bytes).
	AuthString []byte `json:"authString"`
	// WrongPasswords were refused by a real login to the same account.
	WrongPasswords []string `json:"wrongPasswords"`
}

type cachingSHA2OtherPlugins struct {
	Plugin     string `json:"plugin"`
	AuthString []byte `json:"authString"`
}

// cachingSHA2NativeCase is one account the test creates with the
// operator's renderers.
type cachingSHA2NativeCase struct {
	name     string
	password string
}

func cachingSHA2NativeCases() []cachingSHA2NativeCase {
	b256 := strings.Repeat("0123456789abcdef", 16)
	return []cachingSHA2NativeCase{
		{"plain", "Plain-Password-1"},
		{"one byte", "x"},
		{"256 bytes", b256},
		{"32 bytes", b256[:32]},
		{"33 bytes", b256[:33]},
		{"65 bytes", b256[:65]},
		{"single quotes", `it's 'quoted'' twice`},
		{"double quotes", `say "hi" ""`},
		{"backslashes", `back\slash \\ \' \n end\`},
		{"non-ASCII", "pässwörd-日本語-🔑"},
		{"SQL punctuation", "%_;--#/*`$A$005$"},
		{"spaces", "  leading and trailing  "},
	}
}

// cachingSHA2WrongPasswords are near misses of password: one byte longer,
// one byte shorter, its first byte flipped, and empty. Each stays valid
// UTF-8 so the fixture can hold it.
func cachingSHA2WrongPasswords(password string) []string {
	out := []string{password + "x", ""}
	if len(password) > 1 {
		out = append(out, password[:len(password)-1])
	}
	flipped := []byte(password)
	flipped[0] ^= 0x01
	out = append(out, string(flipped))
	return out
}

// TestTenantVerifyNativeCachingSHA2Vectors is opt-in
// (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker). It creates accounts on the
// default MySQL image with the operator's own renderers
// (renderOwnerUserStatements, renderTenantUserStatements), with two hosts
// each, on a server at 5,000 digest rounds (the minimum) and on one at
// 10,000 (the image's default), and reads mysql.user.authentication_string as bytes. For every
// row, cachingsha2.Verify must accept the Secret's password and refuse the
// near misses, and a real login (over TLS, so a 256-byte password is not
// limited by RSA) must agree on both: the server is the oracle.
//
// With BLOODRAVEN_UPDATE_VECTORS=1 it rewrites
// internal/mysql/cachingsha2/testdata/vectors.json, the golden vectors of
// the package's unit tests (see testdata/README.md there).
func TestTenantVerifyNativeCachingSHA2Vectors(t *testing.T) {
	if os.Getenv("BLOODRAVEN_MYSQL_NATIVE_TEST") != "1" {
		t.Skip("opt-in native caching_sha2_password vector test (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	image := os.Getenv("BLOODRAVEN_MYSQL_NATIVE_IMAGE")
	if image == "" {
		image = defaultMySQLImage
	}
	env := newLagNativeEnv(t, docker, image)
	servers := map[int]*lagNativeServer{
		// The image's default is 10,000 (MySQL 9); 5,000 was the
		// default before and is the minimum.
		5000:  env.start("sha5k", 1, "--caching-sha2-password-digest-rounds=5000"),
		10000: env.start("sha10k", 2, "--caching-sha2-password-digest-rounds=10000"),
	}
	ctx := context.Background()
	out := cachingSHA2VectorFile{
		Comment: "Captured from a real server by TestTenantVerifyNativeCachingSHA2Vectors " +
			"(internal/controller/cachingsha2_vectors_native_test.go). Regenerate, never edit: see README.md.",
		Image: image,
	}
	for _, rounds := range []int{5000, 10000} {
		s := servers[rounds]
		s.waitUp()
		version := s.query("SELECT VERSION()")
		if out.MySQLVersion == "" {
			out.MySQLVersion = version
		}
		if got := s.query("SELECT @@caching_sha2_password_digest_rounds"); got != fmt.Sprint(rounds) {
			t.Fatalf("%s: caching_sha2_password_digest_rounds = %s, want %d", s.name, got, rounds)
		}
		addr := lagNativeAddr(t, s)
		for i, tc := range cachingSHA2NativeCases() {
			renderer := "owner"
			user := fmt.Sprintf("vec_owner_%d", i)
			hosts := []string{"%", "10.%"}
			var stmts []string
			if i%2 == 1 {
				renderer = "users"
				user = fmt.Sprintf("vec_users_%d", i)
				stmts, err = renderTenantUserStatements("spec.users[0]", user, tc.password, hosts, nil)
			} else {
				stmts, err = renderOwnerUserStatements(user, tc.password, hosts)
			}
			if err != nil {
				t.Fatalf("%s: render: %v", tc.name, err)
			}
			for _, q := range stmts {
				if _, err := s.db.ExecContext(ctx, q); err != nil {
					t.Fatalf("%s/%d: the renderer's statement failed: %v", tc.name, rounds, err)
				}
			}
			rows := lagNativeAuthRows(t, s, user)
			if len(rows) != len(hosts) {
				t.Fatalf("%s/%d: %d mysql.user rows for %s, want %d", tc.name, rounds, len(rows), user, len(hosts))
			}
			wrong := cachingSHA2WrongPasswords(tc.password)
			if err := cachingSHA2Login(ctx, addr, user, tc.password); err != nil {
				t.Fatalf("%s/%d: the real login with the right password failed: %v", tc.name, rounds, err)
			}
			for _, w := range wrong {
				if err := cachingSHA2Login(ctx, addr, user, w); !isAccessDenied(err) {
					t.Fatalf("%s/%d: the real login with a wrong password (%d bytes) returned %v, want access denied",
						tc.name, rounds, len(w), err)
				}
			}
			for _, row := range rows {
				if row.plugin != "caching_sha2_password" {
					t.Fatalf("%s/%d: plugin %q", tc.name, rounds, row.plugin)
				}
				if got, err := cachingsha2.Rounds(row.auth); err != nil || got != rounds {
					t.Fatalf("%s/%d@%s: Rounds = %d, %v", tc.name, rounds, row.host, got, err)
				}
				if ok, err := cachingsha2.Verify(row.auth, tc.password); err != nil || !ok {
					t.Fatalf("%s/%d@%s: Verify(right password) = %v, %v; the server accepts it", tc.name, rounds, row.host, ok, err)
				}
				for _, w := range wrong {
					if ok, err := cachingsha2.Verify(row.auth, w); ok || err != nil {
						t.Fatalf("%s/%d@%s: Verify(wrong password, %d bytes) = %v, %v; the server refuses it",
							tc.name, rounds, row.host, len(w), ok, err)
					}
				}
				out.Vectors = append(out.Vectors, cachingSHA2Vector{
					Name: tc.name, Renderer: renderer, Host: row.host, Rounds: rounds,
					Password: tc.password, AuthString: row.auth, WrongPasswords: wrong,
				})
			}
		}
	}
	// Another plugin's string must never parse. sha256_password is
	// deprecated; record it while the image still has it.
	s := servers[5000]
	if _, err := s.db.ExecContext(ctx, "CREATE USER 'vec_sha256'@'%' IDENTIFIED WITH sha256_password BY 'Plain-Password-1'"); err != nil {
		t.Logf("no sha256_password vector: %v", err)
	} else {
		for _, row := range lagNativeAuthRows(t, s, "vec_sha256") {
			if ok, err := cachingsha2.Verify(row.auth, "Plain-Password-1"); ok || !errors.Is(err, cachingsha2.ErrUnsupportedFormat) {
				t.Fatalf("sha256_password string: Verify = %v, %v; want ErrUnsupportedFormat", ok, err)
			}
			out.OtherPlugins = append(out.OtherPlugins, cachingSHA2OtherPlugins{Plugin: row.plugin, AuthString: row.auth})
		}
	}
	t.Logf("%d vectors from %s (%s) agree with real logins", len(out.Vectors), image, out.MySQLVersion)

	if os.Getenv("BLOODRAVEN_UPDATE_VECTORS") != "1" {
		return
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("..", "mysql", "cachingsha2", "testdata", "vectors.json")
	if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %s", path)
}

type lagNativeAuthRow struct {
	host, plugin string
	auth         []byte
}

func lagNativeAuthRows(t *testing.T, s *lagNativeServer, user string) []lagNativeAuthRow {
	t.Helper()
	rows, err := s.db.QueryContext(context.Background(),
		"SELECT host, plugin, authentication_string FROM mysql.user WHERE user = ? ORDER BY host", user)
	if err != nil {
		t.Fatalf("%s: read mysql.user: %v", s.name, err)
	}
	defer rows.Close()
	var out []lagNativeAuthRow
	for rows.Next() {
		var r lagNativeAuthRow
		if err := rows.Scan(&r.host, &r.plugin, &r.auth); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// lagNativeAddr is the server's published address on the loopback
// interface.
func lagNativeAddr(t *testing.T, s *lagNativeServer) string {
	t.Helper()
	raw, err := exec.Command(s.env.docker, "port", s.name, "3306/tcp").Output()
	if err != nil {
		t.Fatalf("docker port %s: %v", s.name, err)
	}
	return strings.TrimSpace(strings.SplitN(string(raw), "\n", 2)[0])
}

// cachingSHA2Login logs in as user with password over TLS, which sends the
// password in clear inside the tunnel: the server then runs the full
// caching_sha2_password check against the stored hash.
func cachingSHA2Login(ctx context.Context, addr, user, password string) error {
	cfg := mysqldriver.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.Addr = user, password, "tcp", addr
	cfg.TLSConfig = "skip-verify"
	connector, err := mysqldriver.NewConnector(cfg)
	if err != nil {
		return err
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	return db.PingContext(ctx)
}

func isAccessDenied(err error) bool {
	var myErr *mysqldriver.MySQLError
	return errors.As(err, &myErr) && myErr.Number == 1045
}
