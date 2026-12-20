package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

const (
	mkUUID      = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	mkOtherUUID = "3e11fa47-71ca-11e1-9e33-c80aa94295ff"
)

func mkDoc(dataIDs ...string) []byte {
	var b strings.Builder
	b.WriteString(`{"version":"1.0","elements":[`)
	for i, id := range dataIDs {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `{"user":"","data_id":%q,"data_type":"AES","data":"00","extension":[]}`, id)
	}
	b.WriteString("]}")
	return []byte(b.String())
}

func TestKeyringDocumentInnoDBKeys(t *testing.T) {
	for _, tc := range []struct {
		name   string
		raw    string
		want   []string
		wantOK bool
	}{
		{name: "not json", raw: "k", wantOK: false},
		{name: "empty file", raw: "", wantOK: false},
		{name: "no elements", raw: `{"version":"1.0"}`, wantOK: false},
		{name: "null elements", raw: `{"version":"1.0","elements":null}`, wantOK: false},
		{name: "elements not a list", raw: `{"version":"1.0","elements":{}}`, wantOK: false},
		{name: "empty document", raw: `{"version":"1.0","elements":[]}`, wantOK: true},
		{name: "binlog keys only", raw: string(mkDoc("MySQLReplicationKey_"+mkUUID, "MySQLReplicationKey_"+mkUUID+"_1")), wantOK: true},
		{
			name:   "innodb and binlog keys",
			raw:    string(mkDoc("MySQLReplicationKey_"+mkUUID, "INNODBKey-"+mkUUID+"-1", "INNODBKey-"+mkOtherUUID+"-2")),
			want:   []string{"INNODBKey-" + mkUUID + "-1", "INNODBKey-" + mkOtherUUID + "-2"},
			wantOK: true,
		},
		// The prefix is case-sensitive, as MySQL writes it.
		{name: "other case", raw: string(mkDoc("innodbkey-" + mkUUID + "-1")), wantOK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := KeyringDocumentInnoDBKeys([]byte(tc.raw))
			if ok != tc.wantOK || !slices.Equal(got, tc.want) {
				t.Fatalf("KeyringDocumentInnoDBKeys = %q, %v; want %q, %v", got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestKeyringDocumentHasInnoDBKey(t *testing.T) {
	doc := mkDoc("MySQLReplicationKey_"+mkUUID, "INNODBKey-"+mkUUID+"-1")
	for _, tc := range []struct {
		name    string
		raw     []byte
		uuid    string
		has, ok bool
	}{
		{"any key", doc, "", true, true},
		{"own uuid", doc, mkUUID, true, true},
		{"other uuid", doc, mkOtherUUID, false, true},
		// A uuid that is a prefix of the key's uuid is another server.
		{"uuid prefix is not a match", doc, mkUUID[:len(mkUUID)-1], false, true},
		{"binlog keys only", mkDoc("MySQLReplicationKey_" + mkUUID), "", false, true},
		{"not a document", []byte("x"), "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			has, ok := KeyringDocumentHasInnoDBKey(tc.raw, tc.uuid)
			if has != tc.has || ok != tc.ok {
				t.Fatalf("KeyringDocumentHasInnoDBKey(%q) = %v, %v; want %v, %v", tc.uuid, has, ok, tc.has, tc.ok)
			}
		})
	}
}

func TestInnoDBMasterKeyUsable(t *testing.T) {
	own := "INNODBKey-" + mkUUID + "-1"
	stale := "INNODBKey-" + mkOtherUUID + "-1"
	binlog := "MySQLReplicationKey_" + mkUUID
	for _, tc := range []struct {
		name          string
		doc           []byte
		uuid          string
		inUse         bool
		usable, known bool
	}{
		{"empty document", mkDoc(), mkUUID, false, false, true},
		{"binlog keys only", mkDoc(binlog), mkUUID, false, false, true},
		// Nothing can be encrypted without an InnoDB key: unknown
		// identity does not matter.
		{"binlog keys only, uuid unknown", mkDoc(binlog), "", false, false, true},
		{"binlog keys only, encryption reported", mkDoc(binlog), mkUUID, true, false, true},
		{"own key", mkDoc(binlog, own), mkUUID, false, true, true},
		// A clone recipient's key of its previous identity: InnoDB does
		// not use it while nothing is encrypted.
		{"previous identity's key only", mkDoc(binlog, stale), mkUUID, false, false, true},
		// ... but does when a tablespace (or log) is encrypted with it.
		{"previous identity's key in use", mkDoc(binlog, stale), mkUUID, true, true, true},
		{"key in use, uuid unknown", mkDoc(stale), "", true, true, true},
		{"key not in use, uuid unknown", mkDoc(stale), "", false, false, false},
		{"not a document", []byte("garbage"), mkUUID, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			usable, known := InnoDBMasterKeyUsable(tc.doc, tc.uuid, tc.inUse)
			if usable != tc.usable || known != tc.known {
				t.Fatalf("InnoDBMasterKeyUsable = %v, %v; want %v, %v", usable, known, tc.usable, tc.known)
			}
		})
	}
}

// mkFixtureMeta is what TestInnoDBMasterKeyNative records next to each
// keyring document it captures.
type mkFixtureMeta struct {
	ServerUUID         string `json:"serverUUID"`
	PreviousServerUUID string `json:"previousServerUUID,omitempty"`
	EncryptionInUse    bool   `json:"encryptionInUse"`
	Usable             bool   `json:"usable"`
}

// The keyring documents in testdata/innodb-master-key are real mysql:9.7
// component_keyring_file documents, captured by TestInnoDBMasterKeyNative
// with what the server said about its master key (regenerate with
// BLOODRAVEN_MYSQL_NATIVE_TEST=1 BLOODRAVEN_UPDATE_KEYRING_FIXTURES=1 go
// test ./internal/controller -run TestInnoDBMasterKeyNative). The parser
// must reach the server's verdict from the bytes alone.
func TestInnoDBMasterKeyUsable_RealKeyringDocuments(t *testing.T) {
	dir := filepath.Join("testdata", "innodb-master-key")
	want := []string{"binlog-only", "default-coverage", "encrypted-donor", "own-key", "stale-identity"}
	for _, name := range want {
		t.Run(name, func(t *testing.T) {
			metaRaw, err := os.ReadFile(filepath.Join(dir, name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			var meta mkFixtureMeta
			if err := json.Unmarshal(metaRaw, &meta); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(filepath.Join(dir, name+".keyring"))
			if err != nil {
				t.Fatal(err)
			}
			usable, known := InnoDBMasterKeyUsable(raw, meta.ServerUUID, meta.EncryptionInUse)
			if !known || usable != meta.Usable {
				t.Fatalf("InnoDBMasterKeyUsable = %v (known %v), the server said %v", usable, known, meta.Usable)
			}
			ids, ok := KeyringDocumentInnoDBKeys(raw)
			if !ok {
				t.Fatal("not parsed as a keyring document")
			}
			switch name {
			case "binlog-only":
				if len(ids) != 0 {
					t.Fatalf("InnoDB keys %q in a binlog-only keyring", ids)
				}
			case "stale-identity":
				// The case a bare prefix check gets wrong.
				if has, _ := KeyringDocumentHasInnoDBKey(raw, ""); !has {
					t.Fatal("no InnoDB key at all")
				}
				if has, _ := KeyringDocumentHasInnoDBKey(raw, meta.PreviousServerUUID); !has {
					t.Fatal("the previous identity's key is missing")
				}
				if has, _ := KeyringDocumentHasInnoDBKey(raw, meta.ServerUUID); has {
					t.Fatal("the recipient already has its own key")
				}
			case "encrypted-donor":
				// Usable without a key of its own.
				if has, _ := KeyringDocumentHasInnoDBKey(raw, meta.ServerUUID); has {
					t.Fatal("the recipient has its own key; the fixture no longer shows the donor key case")
				}
			}
		})
	}
}

// --- a scripted server for the statement-sequence tests --------------

// mkServer is the MySQL state ReadInnoDBMasterKeyEvidence and
// ensureFollowerInnoDBMasterKey read and change. It records every
// statement.
type mkServer struct {
	mu sync.Mutex

	serverUUID      string
	readOnly        bool
	superReadOnly   bool
	keyringReadOnly string // "" means no keyring component row
	redo, undo      string
	// sysTablespace is the `mysql` tablespace's ENCRYPTION ("" means no
	// row); tenantEncrypted counts the tenants' encrypted tablespaces.
	sysTablespace   string
	tenantEncrypted int64
	ownKeys         int64
	sqlLogBin       bool

	// fail injects an error for a statement (nil: run it).
	fail func(stmt string) error
	// failAfter injects an error after the statement took effect, as a
	// statement whose client gave up while the server ran it.
	failAfter func(stmt string) error
	// alive lists the open sessions by id; a KILL ends one unless
	// killIgnored. nextID numbers new sessions from 1.
	alive       map[uint64]bool
	nextID      uint64
	killIgnored bool
	// onExec runs before a statement executes, with its context.
	onExec func(ctx context.Context, stmt string)

	log         []string
	likeArg     any
	connsClosed int
	// rotating lists the sessions PROCESSLIST shows running a rotation
	// (runningKeyRotations); patternArg is the pattern it was asked for.
	rotating   []uint64
	patternArg any
	// rotationAddsNoKey makes a rotation succeed without storing a key.
	rotationAddsNoKey bool
}

func newMKServer() *mkServer {
	return &mkServer{
		serverUUID: mkUUID, readOnly: true, superReadOnly: true,
		keyringReadOnly: "No", redo: "0", undo: "0", sysTablespace: "N", sqlLogBin: true,
	}
}

func (s *mkServer) statements() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

// writes are the statements that change server or session state.
func (s *mkServer) writes() []string {
	var out []string
	for _, st := range s.statements() {
		if !strings.HasPrefix(st, "SELECT") {
			out = append(out, st)
		}
	}
	return out
}

// conn pins one connection on a pool over the scripted server, as
// EnsureFollowerInnoDBMasterKey does.
func (s *mkServer) conn(t *testing.T) (*sql.DB, *sql.Conn) {
	t.Helper()
	db := sql.OpenDB(mkConnector{s})
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return db, conn
}

type mkConnector struct{ s *mkServer }

func (c mkConnector) Connect(context.Context) (driver.Conn, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.nextID++
	if c.s.alive == nil {
		c.s.alive = map[uint64]bool{}
	}
	c.s.alive[c.s.nextID] = true
	return &mkConn{s: c.s, id: c.s.nextID}, nil
}
func (c mkConnector) Driver() driver.Driver { return mkDriver{} }

type mkDriver struct{}

func (mkDriver) Open(string) (driver.Conn, error) { return nil, errors.New("use the connector") }

type mkConn struct {
	s  *mkServer
	id uint64
}

func (c *mkConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unexpected Prepare") }
func (c *mkConn) Begin() (driver.Tx, error)           { return nil, errors.New("unexpected Begin") }
func (c *mkConn) Close() error {
	c.s.mu.Lock()
	c.s.connsClosed++
	delete(c.s.alive, c.id)
	c.s.mu.Unlock()
	return nil
}

func (c *mkConn) begin(ctx context.Context, stmt string) error {
	if c.s.onExec != nil {
		c.s.onExec(ctx, stmt)
	}
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.log = append(c.s.log, stmt)
	if c.s.fail != nil {
		if err := c.s.fail(stmt); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (c *mkConn) ExecContext(ctx context.Context, stmt string, _ []driver.NamedValue) (driver.Result, error) {
	if err := c.begin(ctx, stmt); err != nil {
		return nil, err
	}
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	switch stmt {
	case "SET GLOBAL super_read_only = ON":
		s.superReadOnly, s.readOnly = true, true
	case "SET GLOBAL super_read_only = OFF":
		s.superReadOnly = false
	case mkDisableLogging:
		s.sqlLogBin = false
	case "SET SESSION lock_wait_timeout = 2":
	case "ALTER INSTANCE ROTATE INNODB MASTER KEY", followerKeyRotation.sql:
		if s.superReadOnly {
			return nil, &mysqldriver.MySQLError{Number: 1290, Message: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}
		}
		if s.sqlLogBin {
			return nil, errors.New("test server: the rotation would be binary logged")
		}
		if !s.rotationAddsNoKey {
			s.ownKeys++
		}
	default:
		var id uint64
		if _, err := fmt.Sscanf(stmt, "KILL CONNECTION %d", &id); err == nil {
			if !s.killIgnored {
				delete(s.alive, id)
			}
			break
		}
		return nil, fmt.Errorf("unexpected statement %q", stmt)
	}
	if s.failAfter != nil {
		if err := s.failAfter(stmt); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(0), nil
}

func (c *mkConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if err := c.begin(ctx, q); err != nil {
		return nil, err
	}
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	b := func(v bool) int64 {
		if v {
			return 1
		}
		return 0
	}
	switch {
	case q == "SELECT @@server_uuid, @@global.read_only, @@global.super_read_only":
		return &mkRows{cols: 3, rows: [][]driver.Value{{s.serverUUID, b(s.readOnly), b(s.superReadOnly)}}}, nil
	case q == "SELECT @@global.read_only, @@global.super_read_only":
		return &mkRows{cols: 2, rows: [][]driver.Value{{b(s.readOnly), b(s.superReadOnly)}}}, nil
	case strings.Contains(q, "REGEXP_LIKE(INFO"):
		if len(args) == 1 {
			s.patternArg = args[0].Value
		}
		rows := &mkRows{cols: 1}
		for _, id := range s.rotating {
			rows.rows = append(rows.rows, []driver.Value{int64(id)})
		}
		return rows, nil
	case strings.HasPrefix(q, "SELECT KEY_ID FROM performance_schema.keyring_keys"):
		if len(args) == 1 {
			s.likeArg = args[0].Value
		}
		rows := &mkRows{cols: 1}
		for i := int64(1); i <= s.ownKeys; i++ {
			rows.rows = append(rows.rows, []driver.Value{fmt.Sprintf("INNODBKey-%s-%d", s.serverUUID, i)})
		}
		return rows, nil
	case strings.HasPrefix(q, "SELECT @@server_uuid, @@global.read_only"):
		return &mkRows{cols: 5, rows: [][]driver.Value{{s.serverUUID, b(s.readOnly), b(s.superReadOnly), s.redo, s.undo}}}, nil
	case strings.Contains(q, "keyring_component_status"):
		if s.keyringReadOnly == "" {
			return &mkRows{cols: 1}, nil
		}
		return &mkRows{cols: 1, rows: [][]driver.Value{{s.keyringReadOnly}}}, nil
	case strings.Contains(q, "INNODB_TABLESPACES") && strings.Contains(q, "NAME = 'mysql'"):
		if s.sysTablespace == "" {
			return &mkRows{cols: 1}, nil
		}
		return &mkRows{cols: 1, rows: [][]driver.Value{{s.sysTablespace}}}, nil
	case strings.Contains(q, "INNODB_TABLESPACES") && strings.Contains(q, "COUNT(*)"):
		n := s.tenantEncrypted
		if s.sysTablespace == "Y" {
			n++
		}
		return &mkRows{cols: 1, rows: [][]driver.Value{{n}}}, nil
	case strings.Contains(q, "keyring_keys"):
		if len(args) == 1 {
			s.likeArg = args[0].Value
		}
		return &mkRows{cols: 1, rows: [][]driver.Value{{s.ownKeys}}}, nil
	case q == "SELECT @@super_read_only":
		return &mkRows{cols: 1, rows: [][]driver.Value{{b(s.superReadOnly)}}}, nil
	case q == "SELECT @@server_uuid":
		return &mkRows{cols: 1, rows: [][]driver.Value{{s.serverUUID}}}, nil
	case q == "SELECT CONNECTION_ID()":
		return &mkRows{cols: 1, rows: [][]driver.Value{{int64(c.id)}}}, nil
	case strings.Contains(q, "information_schema.PROCESSLIST"):
		var id uint64
		if len(args) == 1 {
			switch v := args[0].Value.(type) {
			case int64:
				id = uint64(v)
			case uint64:
				id = v
			}
		}
		return &mkRows{cols: 1, rows: [][]driver.Value{{b(s.alive[id])}}}, nil
	}
	return nil, fmt.Errorf("unexpected query %q", q)
}

type mkRows struct {
	cols int
	rows [][]driver.Value
}

func (r *mkRows) Columns() []string { return make([]string, r.cols) }
func (r *mkRows) Close() error      { return nil }
func (r *mkRows) Next(dst []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dst, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

// --- ReadInnoDBMasterKeyEvidence ---------------------------------------

func TestReadInnoDBMasterKeyEvidence(t *testing.T) {
	t.Run("nothing encrypted, no key", func(t *testing.T) {
		s := newMKServer()
		db, _ := s.conn(t)
		ev, err := ReadInnoDBMasterKeyEvidence(context.Background(), db)
		if err != nil {
			t.Fatal(err)
		}
		want := InnoDBMasterKeyEvidence{ServerUUID: mkUUID, ReadOnly: true, SuperReadOnly: true}
		if ev != want || ev.Usable() {
			t.Fatalf("evidence = %+v, want %+v", ev, want)
		}
		// Only this server's keys count.
		if s.likeArg != "INNODBKey-"+mkUUID+"-%" {
			t.Errorf("keyring_keys LIKE %v", s.likeArg)
		}
	})
	t.Run("own key on a sealed keyring", func(t *testing.T) {
		s := newMKServer()
		s.keyringReadOnly, s.ownKeys = "Yes", 1
		db, _ := s.conn(t)
		ev, err := ReadInnoDBMasterKeyEvidence(context.Background(), db)
		if err != nil || !ev.KeyringReadOnly || !ev.OwnKeyInKeyring || !ev.Usable() {
			t.Fatalf("evidence = %+v, %v", ev, err)
		}
	})
	for _, tc := range []struct {
		name   string
		mutate func(*mkServer)
	}{
		{"redo log encrypted", func(s *mkServer) { s.redo = "1" }},
		{"undo log encrypted (ON)", func(s *mkServer) { s.undo = "ON" }},
		{"system tablespace encrypted", func(s *mkServer) { s.sysTablespace = "Y" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			tc.mutate(s)
			db, _ := s.conn(t)
			ev, err := ReadInnoDBMasterKeyEvidence(context.Background(), db)
			if err != nil || !ev.EncryptionInUse || !ev.Usable() {
				t.Fatalf("evidence = %+v, %v; want encryption in use", ev, err)
			}
		})
	}
	// A tenant's encrypted tablespace is not a durable anchor: it can be
	// dropped, and a restart with nothing encrypted looks for a key of the
	// server's own server_uuid (F7).
	t.Run("only a tenant tablespace encrypted", func(t *testing.T) {
		s := newMKServer()
		s.tenantEncrypted = 3
		db, _ := s.conn(t)
		ev, err := ReadInnoDBMasterKeyEvidence(context.Background(), db)
		if err != nil || ev.EncryptionInUse || ev.Usable() {
			t.Fatalf("evidence = %+v, %v; want no durable anchor and no usable key", ev, err)
		}
	})
	t.Run("no mysql tablespace row", func(t *testing.T) {
		s := newMKServer()
		s.sysTablespace = ""
		db, _ := s.conn(t)
		ev, err := ReadInnoDBMasterKeyEvidence(context.Background(), db)
		if err != nil || ev.EncryptionInUse {
			t.Fatalf("evidence = %+v, %v", ev, err)
		}
	})
	t.Run("no keyring component", func(t *testing.T) {
		s := newMKServer()
		s.keyringReadOnly = ""
		db, _ := s.conn(t)
		if _, err := ReadInnoDBMasterKeyEvidence(context.Background(), db); err == nil || !strings.Contains(err.Error(), "no keyring component") {
			t.Fatalf("err = %v", err)
		}
	})
}

// --- ensureFollowerInnoDBMasterKey -------------------------------------

func runEnsure(t *testing.T, s *mkServer, ctx context.Context) (FollowerMasterKeyResult, error, *sql.Conn) {
	t.Helper()
	db, conn := s.conn(t)
	res, err := ensureFollowerInnoDBMasterKey(ctx, conn, db)
	return res, err, conn
}

// connDiscarded closes the pinned connection and reports whether the pool
// discarded it instead of keeping it for reuse.
func connDiscarded(s *mkServer, conn *sql.Conn) bool {
	_ = conn.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connsClosed > 0
}

// The session statements around the key statement: binary logging off
// and a short lock wait, then both restored.
const (
	mkDisableLogging = "SET SESSION sql_log_bin = 0, lock_wait_timeout = 2"
)

// The session is prepared before the fence comes down, the fence is
// restored right after the key statement, and the session is never set
// back: its connection is discarded (R3).
var mkCreateUnderFence = []string{
	mkDisableLogging,
	"SET GLOBAL super_read_only = OFF",
	"ALTER INSTANCE ROTATE INNODB MASTER KEY",
	"SET GLOBAL super_read_only = ON",
}

// The replica case: read_only=ON and super_read_only=ON, which refuses
// the rotation (ERROR 1290). The fence is lifted for the statement only
// and read back ON afterwards.
func TestEnsureFollowerInnoDBMasterKey_LiftsAndRestoresTheFence(t *testing.T) {
	s := newMKServer()
	res, err, conn := runEnsure(t, s, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := FollowerMasterKeyResult{ServerUUID: mkUUID, Created: true, FenceLifted: true, FenceRestored: true, SessionID: 1}
	if res != want {
		t.Fatalf("result = %+v, want %+v", res, want)
	}
	if got := s.writes(); !slices.Equal(got, mkCreateUnderFence) {
		t.Fatalf("statements = %q, want %q", got, mkCreateUnderFence)
	}
	stmts := s.statements()
	if last := stmts[len(stmts)-1]; last != "SELECT @@super_read_only" {
		t.Errorf("the restore was not read back: last statement %q", last)
	}
	if !s.superReadOnly || !s.readOnly || s.ownKeys != 1 {
		t.Errorf("server after: sro=%v ro=%v keys=%d", s.superReadOnly, s.readOnly, s.ownKeys)
	}
	if !connDiscarded(s, conn) {
		t.Error("the session left at sql_log_bin=0 went back to the pool")
	}
}

// mysqld's own boot state for a replica (read_only=ON, super_read_only
// OFF): nothing to lift, so no SET GLOBAL at all.
func TestEnsureFollowerInnoDBMasterKey_NoFenceToLift(t *testing.T) {
	s := newMKServer()
	s.superReadOnly = false
	res, err, _ := runEnsure(t, s, context.Background())
	if err != nil || !res.Created || res.FenceLifted || res.FenceRestored {
		t.Fatalf("result = %+v, %v", res, err)
	}
	want := []string{mkDisableLogging, "ALTER INSTANCE ROTATE INNODB MASTER KEY"}
	if got := s.writes(); !slices.Equal(got, want) {
		t.Fatalf("statements = %q, want %q", got, want)
	}
	if s.superReadOnly {
		t.Error("super_read_only was turned on although it was off")
	}
}

// Nothing is written when the server needs nothing or must not be
// touched.
func TestEnsureFollowerInnoDBMasterKey_WritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*mkServer)
		wantErr error
	}{
		{"own key", func(s *mkServer) { s.ownKeys = 1 }, nil},
		{"system tablespace encrypted", func(s *mkServer) { s.sysTablespace = "Y" }, nil},
		{"redo log encrypted", func(s *mkServer) { s.redo = "1" }, nil},
		// Usable comes first: a sealed site with a key is fine.
		{"own key, sealed keyring", func(s *mkServer) { s.ownKeys, s.keyringReadOnly = 1, "Yes" }, nil},
		{"writable server", func(s *mkServer) { s.readOnly, s.superReadOnly = false, false }, ErrFollowerWritable},
		{"sealed keyring", func(s *mkServer) { s.keyringReadOnly = "Yes" }, ErrKeyringSealed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			tc.mutate(s)
			res, err, _ := runEnsure(t, s, context.Background())
			if !errors.Is(err, tc.wantErr) || (tc.wantErr == nil && err != nil) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if res.Created || res.FenceLifted || res.ServerUUID != mkUUID {
				t.Fatalf("result = %+v", res)
			}
			if got := s.writes(); len(got) != 0 {
				t.Fatalf("statements = %q, want none", got)
			}
		})
	}
}

// A failed rotation still restores the fence.
func TestEnsureFollowerInnoDBMasterKey_RotationFailureRestores(t *testing.T) {
	s := newMKServer()
	s.fail = func(stmt string) error {
		if stmt == "ALTER INSTANCE ROTATE INNODB MASTER KEY" {
			return errors.New("Error 3185")
		}
		return nil
	}
	res, err, conn := runEnsure(t, s, context.Background())
	if err == nil || !strings.Contains(err.Error(), "Error 3185") || errors.Is(err, ErrFenceNotRestored) {
		t.Fatalf("err = %v", err)
	}
	if res.Created || !res.FenceLifted || !res.FenceRestored {
		t.Fatalf("result = %+v", res)
	}
	if got := s.writes(); !slices.Equal(got, mkCreateUnderFence) {
		t.Fatalf("statements = %q", got)
	}
	if !connDiscarded(s, conn) {
		t.Error("the session left at sql_log_bin=0 went back to the pool")
	}
}

// The caller's context ending mid-statement does not skip the restores:
// they run detached from it.
func TestEnsureFollowerInnoDBMasterKey_CancelledContextStillRestores(t *testing.T) {
	s := newMKServer()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.onExec = func(_ context.Context, stmt string) {
		if stmt == "ALTER INSTANCE ROTATE INNODB MASTER KEY" {
			cancel()
		}
	}
	res, err, conn := runEnsure(t, s, ctx)
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrFenceNotRestored) {
		t.Fatalf("err = %v", err)
	}
	if !res.FenceRestored || !s.superReadOnly || !connDiscarded(s, conn) {
		t.Fatalf("result = %+v; server sro=%v", res, s.superReadOnly)
	}
}

// A super_read_only that cannot be confirmed back ON, on the pinned
// connection or on a fresh one, is ErrFenceNotRestored: the caller owes
// the site a fence.
func TestEnsureFollowerInnoDBMasterKey_FenceNotRestored(t *testing.T) {
	s := newMKServer()
	s.fail = func(stmt string) error {
		if stmt == "SET GLOBAL super_read_only = ON" {
			return errors.New("Lost connection")
		}
		return nil
	}
	res, err, _ := runEnsure(t, s, context.Background())
	if !errors.Is(err, ErrFenceNotRestored) {
		t.Fatalf("err = %v, want ErrFenceNotRestored", err)
	}
	if !res.Created || !res.FenceLifted || res.FenceRestored {
		t.Fatalf("result = %+v", res)
	}
	if n := mkCount(s.writes(), "SET GLOBAL super_read_only = ON"); n != 2 {
		t.Fatalf("restore attempts = %d, want 2 (pinned, then fresh)", n)
	}
}

// A pinned connection that broke during the key statement cannot restore
// the fence; a fresh pooled connection can (F3).
func TestEnsureFollowerInnoDBMasterKey_FenceRestoredOnAFreshConnection(t *testing.T) {
	s := newMKServer()
	attempts := 0
	s.fail = func(stmt string) error {
		if stmt == "SET GLOBAL super_read_only = ON" {
			attempts++
			if attempts == 1 {
				return driver.ErrBadConn
			}
		}
		return nil
	}
	res, err, _ := runEnsure(t, s, context.Background())
	if err != nil {
		t.Fatalf("err = %v, want the fence restored on a fresh connection", err)
	}
	if !res.Created || !res.FenceLifted || !res.FenceRestored || !s.superReadOnly {
		t.Fatalf("result = %+v, sro=%v", res, s.superReadOnly)
	}
	if n := mkCount(s.writes(), "SET GLOBAL super_read_only = ON"); n != 2 {
		t.Fatalf("restore attempts = %d, want 2", n)
	}
}

func mkCount(stmts []string, want string) int {
	n := 0
	for _, st := range stmts {
		if st == want {
			n++
		}
	}
	return n
}

// R2: a lift that returned an error may have landed, and may still land
// after a restore read back ON. The lifting session is KILLed from a
// fresh connection and shown gone before super_read_only is set ON and
// read back; no key statement runs.
func TestEnsureFollowerInnoDBMasterKey_UnknownLiftEndsTheSessionFirst(t *testing.T) {
	for _, tc := range []struct {
		name    string
		applied bool
	}{{"the lift never ran", false}, {"the lift ran and the client gave up", true}} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			lift := func(stmt string) error {
				if stmt == "SET GLOBAL super_read_only = OFF" {
					return errors.New("i/o timeout")
				}
				return nil
			}
			if tc.applied {
				s.failAfter = lift
			} else {
				s.fail = lift
			}
			res, err, conn := runEnsure(t, s, context.Background())
			if err == nil || errors.Is(err, ErrFenceNotRestored) {
				t.Fatalf("err = %v, want the lift's error with the fence restored", err)
			}
			if res.Created || !res.FenceLifted || !res.FenceRestored || !s.superReadOnly {
				t.Fatalf("result = %+v, sro=%v", res, s.superReadOnly)
			}
			want := []string{mkDisableLogging, "SET GLOBAL super_read_only = OFF", "KILL CONNECTION 1", "SET GLOBAL super_read_only = ON"}
			if got := s.writes(); !slices.Equal(got, want) {
				t.Fatalf("statements = %q, want %q", got, want)
			}
			stmts := s.statements()
			kill, check, on := slices.Index(stmts, "KILL CONNECTION 1"), -1, slices.Index(stmts, "SET GLOBAL super_read_only = ON")
			for i, st := range stmts {
				if strings.Contains(st, "PROCESSLIST") {
					check = i
				}
			}
			if !(kill < check && check < on) {
				t.Fatalf("statements = %q, want KILL, then the PROCESSLIST check, then ON", stmts)
			}
			if !connDiscarded(s, conn) {
				t.Error("the lifting session went back to the pool")
			}
		})
	}
}

// R2: when the lifting session cannot be shown gone, a restore that reads
// ON is not final: ErrFenceNotRestored keeps the caller's obligation. The
// ON is still attempted.
func TestEnsureFollowerInnoDBMasterKey_UnknownLiftSessionNotGone(t *testing.T) {
	restore := followerFenceRestoreTimeout
	followerFenceRestoreTimeout = 100 * time.Millisecond
	t.Cleanup(func() { followerFenceRestoreTimeout = restore })
	s := newMKServer()
	s.killIgnored = true
	s.failAfter = func(stmt string) error {
		if stmt == "SET GLOBAL super_read_only = OFF" {
			return errors.New("i/o timeout")
		}
		return nil
	}
	res, err, _ := runEnsure(t, s, context.Background())
	if !errors.Is(err, ErrFenceNotRestored) || res.FenceRestored {
		t.Fatalf("result = %+v, err = %v; want ErrFenceNotRestored", res, err)
	}
	if !s.superReadOnly {
		t.Error("super_read_only was not set back ON at all")
	}
}

// R3: the fence is restored right after the key statement and the
// session is not set back, so a server that answers nothing delays the
// caller by its own bound plus two restore attempts at most.
func TestEnsureFollowerInnoDBMasterKey_ElapsedBudget(t *testing.T) {
	const unit = 200 * time.Millisecond
	restore := followerFenceRestoreTimeout
	followerFenceRestoreTimeout = unit
	t.Cleanup(func() { followerFenceRestoreTimeout = restore })
	s := newMKServer()
	s.onExec = func(ctx context.Context, stmt string) {
		if stmt == "ALTER INSTANCE ROTATE INNODB MASTER KEY" || stmt == "SET GLOBAL super_read_only = ON" || strings.HasPrefix(stmt, "SET SESSION") && stmt != mkDisableLogging {
			<-ctx.Done()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), unit)
	defer cancel()
	start := time.Now()
	res, err, _ := runEnsure(t, s, ctx)
	elapsed := time.Since(start)
	if !errors.Is(err, ErrFenceNotRestored) || res.Created {
		t.Fatalf("result = %+v, err = %v", res, err)
	}
	if budget := 3*unit + unit*3/5; elapsed > budget {
		t.Fatalf("took %v, want at most %v (the caller's bound and two restore attempts)", elapsed, budget)
	}
}

// A failure to turn binary logging off leaves the session state unknown:
// the fence is never lowered, the rotation does not run, and the
// connection is discarded.
func TestEnsureFollowerInnoDBMasterKey_SQLLogBinDisableFailure(t *testing.T) {
	s := newMKServer()
	s.fail = func(stmt string) error {
		if stmt == mkDisableLogging {
			return errors.New("timeout")
		}
		return nil
	}
	res, err, conn := runEnsure(t, s, context.Background())
	if err == nil || res.Created || res.FenceLifted || !s.superReadOnly {
		t.Fatalf("result = %+v, err = %v, sro=%v", res, err, s.superReadOnly)
	}
	if got := s.writes(); !slices.Equal(got, []string{mkDisableLogging}) {
		t.Fatalf("statements = %q, want only the failed SET", got)
	}
	if !connDiscarded(s, conn) {
		t.Error("the connection with an unknown sql_log_bin was kept for reuse")
	}
}

// S3: an owed fence is settled only once the session that lowered it is
// shown gone: on the same server it is KILLed and must leave PROCESSLIST
// before super_read_only is set ON and read back; a server with another
// server_uuid restarted, which ended it; one still listed keeps the
// obligation.
func TestRestoreOwedFence(t *testing.T) {
	restore := followerFenceRestoreTimeout
	followerFenceRestoreTimeout = 100 * time.Millisecond
	t.Cleanup(func() { followerFenceRestoreTimeout = restore })
	for _, tc := range []struct {
		name        string
		serverUUID  string
		killIgnored bool
		wantErr     bool
		wantWrites  []string
	}{
		{"same server: killed, then ON", mkUUID, false, false, []string{"KILL CONNECTION 7", "SET GLOBAL super_read_only = ON"}},
		{"restarted server: ON only", mkOtherUUID, false, false, []string{"SET GLOBAL super_read_only = ON"}},
		{"session still listed: obligation kept, ON still set", mkUUID, true, true, []string{"KILL CONNECTION 7", "SET GLOBAL super_read_only = ON"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMKServer()
			s.superReadOnly = false
			s.killIgnored = tc.killIgnored
			db, _ := s.conn(t)
			s.mu.Lock()
			s.alive[7] = true // the lifting session
			s.mu.Unlock()
			err := restoreOwedFence(context.Background(), db, tc.serverUUID, 7)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, want error %v", err, tc.wantErr)
			}
			if got := s.writes(); !slices.Equal(got, tc.wantWrites) {
				t.Fatalf("statements = %q, want %q", got, tc.wantWrites)
			}
			if !tc.wantErr && !s.superReadOnly {
				t.Fatal("super_read_only not restored")
			}
		})
	}
}
