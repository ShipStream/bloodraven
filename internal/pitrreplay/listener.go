package pitrreplay

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
	"github.com/google/uuid"
)

const (
	handshakeTimeout   = 10 * time.Second
	commandTimeout     = 30 * time.Second
	maxUnauthenticated = 4
	// Bytes a peer may send: until it has authenticated, and for the
	// commands after that, whose largest holds the target's gtid_executed.
	maxHandshakeBytes = 64 << 10
	maxCommandBytes   = 64 << 20

	binlogDumpHeartbeatV2 = 0x02
)

// listen opens the source on port for the user and password it makes up.
// certificate is what it serves.
func (s *source) listen(port int, version string, certificate tls.Certificate) error {
	secret := make([]byte, 24)
	if _, err := rand.Read(secret); err != nil {
		return err
	}
	// 32 characters, the longest password a replication channel takes.
	s.password = base64.RawURLEncoding.EncodeToString(secret)
	s.user = "replay_" + strings.ToLower(rand.Text()[:12])
	s.uuid = uuid.NewString()
	// go-mysql would use the TLS key for passwords sent without TLS. There
	// are none here, and it gets a key of no value.
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	s.server = server.NewServer(version, mysql.DEFAULT_COLLATION_ID, mysql.AUTH_CACHING_SHA2_PASSWORD, key,
		&tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12})
	s.conns = map[net.Conn]bool{}
	if s.listener, err = net.Listen("tcp", ":"+strconv.Itoa(port)); err != nil {
		return err
	}
	s.wg.Add(1)
	go s.accept()
	return nil
}

func (s *source) accept() {
	defer s.wg.Done()
	slots := make(chan struct{}, maxUnauthenticated)
	for {
		c, err := s.listener.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return
			}
			time.Sleep(100 * time.Millisecond)
			continue
		}
		select {
		case slots <- struct{}{}:
		default:
			_ = c.Close()
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = c.Close()
			return
		}
		s.conns[c] = true
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			defer func() {
				_ = c.Close()
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
			s.converse(c, func() { <-slots })
		}()
	}
}

// converse handles one connection. authenticated is called once it no longer
// counts as unauthenticated, however it ends.
func (s *source) converse(c net.Conn, authenticated func()) {
	defer func() {
		// go-mysql does not check every length a peer sends.
		if r := recover(); r != nil {
			s.logf("connection from %s: malformed packet (%v)", c.RemoteAddr(), r)
		}
	}()
	guard := &tlsOnlyConn{Conn: c, left: maxHandshakeBytes}
	h := &handler{s: s, raw: c}
	conn, err := func() (*server.Conn, error) {
		defer authenticated()
		if err := c.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
			return nil, err
		}
		return s.server.NewConn(guard, s.user, s.password, h)
	}()
	if err != nil {
		s.logf("connection from %s refused: %v", c.RemoteAddr(), err)
		return
	}
	guard.left = maxCommandBytes
	h.conn = conn
	for !conn.Closed() && !h.over {
		if err := c.SetDeadline(time.Now().Add(commandTimeout)); err != nil {
			return
		}
		if err := conn.HandleCommand(); err != nil {
			return
		}
	}
}

// tlsOnlyConn refuses a client whose first packet is not the request to
// switch to TLS, before anything of it is parsed. go-mysql then does the TLS
// handshake on this connection, so nothing else ever reaches it.
type tlsOnlyConn struct {
	net.Conn
	first []byte // of the first packet, not yet read
	seen  bool
	left  int64
}

// sslRequestSize is capabilities, packet size, character set and filler.
const sslRequestSize = 4 + 4 + 1 + 23

func (c *tlsOnlyConn) Read(p []byte) (int, error) {
	if !c.seen {
		packet := make([]byte, 4+sslRequestSize)
		if _, err := io.ReadFull(c.Conn, packet); err != nil {
			return 0, err
		}
		if packet[0] != sslRequestSize || packet[1] != 0 || packet[2] != 0 || binary.LittleEndian.Uint32(packet[4:])&mysql.CLIENT_SSL == 0 {
			return 0, errors.New("the client did not ask for TLS")
		}
		c.seen, c.first = true, packet
	}
	if len(c.first) > 0 {
		n := copy(p, c.first)
		c.first = c.first[n:]
		return n, nil
	}
	if c.left <= 0 {
		return 0, errors.New("the client sent too much")
	}
	n, err := c.Conn.Read(p[:min(int64(len(p)), c.left)])
	c.left -= int64(n)
	return n, err
}

// handler answers what a MySQL replica asks its source, and nothing else.
type handler struct {
	s         *source
	raw       net.Conn
	conn      *server.Conn
	heartbeat time.Duration
	checksums bool
	over      bool // the dump was answered
}

var heartbeatSetting = regexp.MustCompile(`@source_heartbeat_period\s*=\s*([0-9]{1,18})\b`)

func (h *handler) HandleQuery(query string) (*mysql.Result, error) {
	value := func(name string, v any) (*mysql.Result, error) {
		rs, err := mysql.BuildSimpleResultset([]string{name}, [][]any{{v}}, false)
		if err != nil {
			return nil, err
		}
		return mysql.NewResult(rs), nil
	}
	switch q := strings.ToUpper(strings.TrimSpace(query)); {
	case strings.HasPrefix(q, "SET @"):
		if m := heartbeatSetting.FindStringSubmatch(strings.ToLower(query)); m != nil {
			ns, err := strconv.ParseInt(m[1], 10, 64)
			if err != nil {
				return nil, err
			}
			h.heartbeat = time.Duration(ns)
		}
		h.checksums = h.checksums || strings.Contains(q, "BINLOG_CHECKSUM")
		return &mysql.Result{}, nil
	case strings.HasPrefix(q, "SET NAMES "):
		// The first thing after a lost connection. Nothing sent here depends
		// on it.
		return &mysql.Result{}, nil
	case q == "SELECT UNIX_TIMESTAMP()":
		return value("UNIX_TIMESTAMP()", time.Now().Unix())
	case q == "SELECT @@GLOBAL.SERVER_ID":
		return value("@@GLOBAL.SERVER_ID", int64(h.s.serverID))
	case q == "SELECT @@GLOBAL.SERVER_UUID":
		return value("@@GLOBAL.SERVER_UUID", h.s.uuid)
	case q == "SELECT @@GLOBAL.GTID_MODE":
		return value("@@GLOBAL.GTID_MODE", "ON")
	case strings.HasPrefix(q, "SELECT @SOURCE_BINLOG_CHECKSUM"):
		return value("@source_binlog_checksum", "CRC32")
	case strings.HasPrefix(q, "SELECT @@GLOBAL.RPL_SEMI_SYNC"):
		// Any value would make a replica with the plugin expect
		// semi-synchronous packets.
		return nil, mysql.NewError(mysql.ER_UNKNOWN_SYSTEM_VARIABLE, "Unknown system variable")
	}
	h.s.logf("the target asked something this source has no answer to: %.200q", query)
	return nil, errUnsupported
}

var errUnsupported = mysql.NewError(mysql.ER_UNKNOWN_ERROR, "not supported by the replay source")

func (h *handler) UseDB(string) error { return errUnsupported }
func (h *handler) HandleFieldList(string, string) ([]*mysql.Field, error) {
	return nil, errUnsupported
}
func (h *handler) HandleStmtPrepare(string) (int, int, any, error) { return 0, 0, nil, errUnsupported }
func (h *handler) HandleStmtExecute(any, string, []any) (*mysql.Result, error) {
	return nil, errUnsupported
}
func (h *handler) HandleStmtClose(any) error { return errUnsupported }

func (h *handler) HandleOtherCommand(cmd byte, data []byte) error {
	switch cmd {
	case mysql.COM_REGISTER_SLAVE:
		return nil
	case mysql.COM_BINLOG_DUMP_GTID:
		return h.dump(data)
	}
	return errUnsupported
}

// dump answers with the stream. Its error goes to the target as an error
// packet, with which the channel's receiver stops.
func (h *handler) dump(data []byte) error {
	d := &decoder{data: data}
	flags := d.uint16()
	d.bytes(4)                           // server id
	d.bytes(int(min(d.uint32(), 1<<16))) // file name
	d.bytes(8)                           // position
	encoded := d.bytes(int(min(d.uint32(), maxCommandBytes)))
	if d.err != nil {
		return fatal(fmt.Errorf("malformed COM_BINLOG_DUMP_GTID: %w", d.err))
	}
	have, err := decodeGTIDSet(encoded)
	if err != nil {
		return fatal(fmt.Errorf("COM_BINLOG_DUMP_GTID with an undecodable GTID set: %w", err))
	}
	if flags&binlogDumpHeartbeatV2 == 0 || !h.checksums {
		return fatal(errors.New("the target asks without heartbeat version 2 or checksums"))
	}
	if err := h.raw.SetDeadline(time.Time{}); err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	// The target sends nothing more. The read ends when the connection does.
	h.over = true
	plain := h.conn.Conn.Conn
	h.s.wg.Add(1)
	go func() {
		defer h.s.wg.Done()
		_, err := plain.Read(make([]byte, 1))
		if err == nil {
			err = errors.New("the target ended it")
		}
		cancel(&connectionError{err})
	}()
	// A write that blocks ends with the connection only.
	stop := context.AfterFunc(ctx, func() { _ = h.raw.Close() })
	defer stop()
	err = h.s.serve(ctx, have, h.heartbeat, func(event []byte) error {
		event[headroom-1] = 0 // OK
		return h.conn.WritePacket(event)
	})
	h.s.logf("the stream ended: %v", err)
	var broken *connectionError
	if errors.As(err, &broken) || errors.Is(err, errDraining) || errors.Is(err, errReplaced) {
		_ = h.raw.Close()
	}
	return fatal(err)
}

func fatal(err error) error {
	return mysql.NewError(mysql.ER_MASTER_FATAL_ERROR_READING_BINLOG, "bloodraven pitr-replay: "+err.Error())
}

// selfSigned makes a certificate for a target that does not verify it: a
// group without spec.tls has no CA to do that with.
func selfSigned() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(now.UnixNano()), Subject: pkix.Name{CommonName: "bloodraven-pitr-replay"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.AddDate(1, 0, 0),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}
