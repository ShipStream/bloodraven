package pitrreplay

import (
	"bytes"
	"crypto/tls"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/sidecar/binlogtest"
)

type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logLines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

func testListener(t *testing.T) (*source, string, *logLines) {
	t.Helper()
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 5, 101, 100)}.MustBytes()), 16<<20)
	log := &logLines{}
	s.logf = log.logf
	certificate, err := selfSigned()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.listen(0, "9.7.0", certificate); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	return s, fmt.Sprintf("127.0.0.1:%d", s.listener.Addr().(*net.TCPAddr).Port), log
}

func connect(t *testing.T, s *source, addr string, change func(*mysqldriver.Config)) *sql.DB {
	t.Helper()
	cfg := mysqldriver.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.Addr = s.user, s.password, "tcp", addr
	cfg.TLS = &tls.Config{InsecureSkipVerify: true}
	cfg.Logger = &mysqldriver.NopLogger{}
	change(cfg)
	connector, err := mysqldriver.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestListenerNeedsTLSAndThePassword(t *testing.T) {
	s, addr, log := testListener(t)
	if len(s.password) != 32 {
		t.Errorf("password of %d characters", len(s.password))
	}
	for name, change := range map[string]func(*mysqldriver.Config){
		"no TLS":         func(c *mysqldriver.Config) { c.TLS = nil },
		"wrong password": func(c *mysqldriver.Config) { c.Passwd = "x" },
		"no password":    func(c *mysqldriver.Config) { c.Passwd = "" },
		"wrong user":     func(c *mysqldriver.Config) { c.User = "root" },
	} {
		if err := connect(t, s, addr, change).Ping(); err == nil {
			t.Errorf("%s: connected", name)
		}
	}
	db := connect(t, s, addr, func(*mysqldriver.Config) {})
	for query, want := range map[string]string{
		"SELECT @@GLOBAL.SERVER_ID": "4294967294", "SELECT @@GLOBAL.GTID_MODE": "ON", "SELECT @@GLOBAL.SERVER_UUID": s.uuid, "SELECT @source_binlog_checksum": "CRC32",
	} {
		var got string
		if err := db.QueryRow(query).Scan(&got); err != nil || got != want {
			t.Errorf("%s: %q, %v", query, got, err)
		}
	}
	var refused *mysqldriver.MySQLError
	if _, err := db.Exec("SELECT @@global.rpl_semi_sync_source_enabled"); !errors.As(err, &refused) || refused.Number != mysql.ER_UNKNOWN_SYSTEM_VARIABLE {
		t.Errorf("semi-sync: %v", err)
	}
	if _, err := db.Exec("DROP DATABASE d"); !errors.As(err, &refused) {
		t.Errorf("another statement: %v", err)
	}
	for _, secret := range []string{s.password} {
		if strings.Contains(log.String(), secret) {
			t.Error("the password is in the log")
		}
	}
	if s.progress().admitted {
		t.Error("a client that did not ask for the stream was taken for the target")
	}
}

// TestListenerRefusesGarbage sends broken packets before and after the TLS
// handshake. None may end the process or keep a slot.
func TestListenerRefusesGarbage(t *testing.T) {
	s, addr, log := testListener(t)
	sslRequest := func() []byte {
		p := make([]byte, 4+sslRequestSize)
		p[0], p[3] = sslRequestSize, 1
		binary.LittleEndian.PutUint32(p[4:], mysql.CLIENT_SSL|mysql.CLIENT_PROTOCOL_41|mysql.CLIENT_SECURE_CONNECTION|mysql.CLIENT_PLUGIN_AUTH|mysql.CLIENT_CONNECT_ATTRS)
		return p
	}
	exchange := func(secure bool, first []byte) {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(time.Second))
		greeting := make([]byte, 4)
		if _, err := io.ReadFull(c, greeting); err != nil {
			t.Fatal(err)
		}
		if _, err := io.CopyN(io.Discard, c, int64(greeting[0])); err != nil {
			t.Fatal(err)
		}
		if secure {
			if _, err := c.Write(sslRequest()); err != nil {
				t.Fatal(err)
			}
			c = tls.Client(c, &tls.Config{InsecureSkipVerify: true})
		}
		_, _ = c.Write(first)
		_, _ = io.Copy(io.Discard, c)
	}
	for _, body := range [][]byte{{}, {0}, bytes.Repeat([]byte{0xff}, 33), bytes.Repeat([]byte{0xff}, 40), append(sslRequest()[4:], "u\x00\xfe\xff\xff\xff\xff\xff\xff\xff\xff"...)} {
		for _, secure := range []bool{false, true} {
			sequence := byte(1)
			if secure {
				sequence = 2
			}
			exchange(secure, append([]byte{byte(len(body)), 0, 0, sequence}, body...))
		}
	}
	// More than the slots, so none was kept.
	if err := connect(t, s, addr, func(*mysqldriver.Config) {}).Ping(); err != nil {
		t.Fatalf("a good client afterwards: %v\n%s", err, log)
	}
}

func TestListenerLimitsUnauthenticatedConnections(t *testing.T) {
	_, addr, _ := testListener(t)
	greeted := 0
	for range maxUnauthenticated + 3 {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.Read(make([]byte, 1)); err == nil {
			greeted++
		}
	}
	if greeted != maxUnauthenticated {
		t.Fatalf("%d connections without a password were greeted, want %d", greeted, maxUnauthenticated)
	}
}

// TestListenerStreams goes through the whole dialogue of a replica, and ends
// it from both sides.
// dump asks for the stream as a target does that has what testSource's base has.
func dump(t *testing.T, s *source, addr string, change func([]byte) []byte) *client.Conn {
	t.Helper()
	p, err := client.Connect(addr, s.user, s.password, "", func(c *client.Conn) error {
		c.SetTLSConfig(&tls.Config{InsecureSkipVerify: true})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	for _, q := range []string{"SET NAMES utf8mb4", "SET @master_heartbeat_period = 1000000000, @source_heartbeat_period = 1000000000", "SET @source_binlog_checksum = @@global.binlog_checksum"} {
		if _, err := p.Execute(q); err != nil {
			t.Fatal(err)
		}
	}
	set := append(binary.LittleEndian.AppendUint64(nil, 1), 0xcc, 0xcc, 0xcc, 0xcc, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3)
	for _, v := range []uint64{1, 1, 10} {
		set = binary.LittleEndian.AppendUint64(set, v)
	}
	b := []byte{0, 0, 0, 0, mysql.COM_BINLOG_DUMP_GTID, binlogDumpHeartbeatV2, 0, 9, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0}
	b = append(binary.LittleEndian.AppendUint32(b, uint32(len(set))), set...)
	p.ResetSequence()
	if err := p.WritePacket(change(b)); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestListenerReplacesABlockedStream: a target that comes back over a new
// connection, while what is written to the old one goes nowhere, does not wait
// until the old one fails by itself.
func TestListenerReplacesABlockedStream(t *testing.T) {
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 60, 101, 1<<20)}.MustBytes()), 1<<30)
	certificate, err := selfSigned()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.listen(0, "9.7.0", certificate); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	addr := fmt.Sprintf("127.0.0.1:%d", s.listener.Addr().(*net.TCPAddr).Port)
	testReplica(t, s, 0) // reports, and gets nothing
	same := func(b []byte) []byte { return b }
	dump(t, s, addr, same) // reads nothing
	var sent int64
	var since time.Time
	waitFor(t, "a write that blocks", func() bool {
		if now := s.progress().sent; now != sent {
			sent, since = now, time.Now()
		}
		return sent > 0 && time.Since(since) > time.Second
	})
	if sent == s.plan.transactions {
		t.Fatal("nothing blocked")
	}
	answer := make(chan string, 1)
	second := dump(t, s, addr, same)
	go func() {
		b, err := second.ReadPacket()
		answer <- fmt.Sprintf("%q, %v", b, err)
	}()
	select {
	case got := <-answer:
		if !strings.Contains(got, "lost inside a transaction") {
			t.Fatal(got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the new connection waits for the old one")
	}
}

func TestListenerStreams(t *testing.T) {
	s, addr, log := testListener(t)
	r := testReplica(t, s, 0)
	first, err := dump(t, s, addr, func(b []byte) []byte { return b[:len(b)-3] }).ReadPacket()
	if err != nil || first[0] != 0xff || !strings.Contains(string(first), "malformed") {
		t.Fatalf("a cut off request: %q, %v", first, err)
	}
	if s.progress().admitted {
		t.Fatal("a malformed request was admitted")
	}
	p := dump(t, s, addr, func(b []byte) []byte { return b })
	for len(r.got()) < 5 {
		b, err := p.ReadPacket()
		if err != nil || b[0] != 0 {
			t.Fatalf("%q, %v\n%s", b, err, log)
		}
		if err := r.write(append(make([]byte, 4), b...)); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the end", func() bool { return s.progress().done })
	_ = p.Close()
	waitFor(t, "the source to notice", func() bool { return !s.progress().done })
	if err := s.progress().err; err != nil {
		t.Fatalf("a lost connection is final: %v", err)
	}
}
