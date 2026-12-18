package mysql_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// The statements EndPromotionSessions sends, copied: the tests pin the
// exact text, so a change to it is a deliberate edit here too.
const (
	psTaggedSQL = "SELECT PROCESSLIST_ID FROM performance_schema.session_connect_attrs " +
		"WHERE ATTR_NAME = 'program_name' AND ATTR_VALUE = 'bloodraven-operator-promotion' AND PROCESSLIST_ID <> CONNECTION_ID()"
	psSuperPrefix  = "SET GLOBAL super_read_only = IF(" + pidServerTime + " < "
	psReadPrefix   = "SET GLOBAL read_only = IF(" + pidServerTime + " < "
	psClearingSQL  = "SELECT ID FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID() AND (LEFT(INFO, 99) = '" + psSuperPrefix + "' OR LEFT(INFO, 93) = '" + psReadPrefix + "')"
	psListedPrefix = "SELECT ID FROM information_schema.PROCESSLIST WHERE ID IN ("
	psAttrsSetSQL  = "SELECT @@global.performance_schema, @@global.performance_schema_session_connect_attrs_size"
	psAttrsLostSQL = "SHOW GLOBAL STATUS LIKE 'Performance_schema_session_connect_attrs_lost'"
)

// psServer is a scripted server for EndPromotionSessions: the sessions
// tagged with the promotion's program_name, the sessions running a
// guarded clear, and the process list. A KILL removes a session from all
// three; noAttrs makes performance_schema unreadable.
type psServer struct {
	mu       sync.Mutex
	tagged   []uint64
	clearing []uint64
	others   []uint64
	noAttrs  bool
	attrsErr error
	killed   []uint64
	// stuck sessions stay listed after their KILL (a thread waiting on
	// LOCK_global_system_variables past the caller's bound).
	stuck map[uint64]bool
	// pfsOff, attrsSize0 and attrsLost are the server's attribute
	// settings: performance_schema off (its tables answer empty),
	// performance_schema_session_connect_attrs_size=0, and the sessions
	// whose attributes it truncated since it started.
	pfsOff, attrsSize0 bool
	attrsLost          int
	// onListed, when set, answers the listing of the KILLed sessions in
	// their place (the caller's bound ending during it).
	onListed func() error
}

func (s *psServer) handle(_ int, q string, _ []any) pidResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := func(list []uint64) pidResult {
		r := pidResult{cols: []string{"ID"}}
		for _, id := range list {
			r.rows = append(r.rows, []driver.Value{int64(id)})
		}
		return r
	}
	switch {
	case q == psTaggedSQL:
		if s.attrsErr != nil {
			return pidResult{err: s.attrsErr}
		}
		if s.noAttrs {
			return pidResult{err: pidMySQLErr(1146)}
		}
		if s.pfsOff {
			return ids(nil)
		}
		return ids(s.tagged)
	case q == psAttrsSetSQL:
		enabled, size := int64(1), int64(512)
		if s.pfsOff {
			enabled = 0
		}
		if s.attrsSize0 {
			size = 0
		}
		return pidResult{cols: []string{"pfs", "size"}, rows: [][]driver.Value{{enabled, size}}}
	case q == psAttrsLostSQL:
		return pidResult{cols: []string{"Variable_name", "Value"},
			rows: [][]driver.Value{{"Performance_schema_session_connect_attrs_lost", strconv.Itoa(s.attrsLost)}}}
	case q == psClearingSQL:
		return ids(s.clearing)
	case strings.HasPrefix(q, "KILL "):
		var id uint64
		if _, err := fmt.Sscanf(q, "KILL %d", &id); err != nil {
			return pidResult{err: err}
		}
		s.killed = append(s.killed, id)
		if !s.stuck[id] {
			s.tagged = slices.DeleteFunc(s.tagged, func(x uint64) bool { return x == id })
			s.clearing = slices.DeleteFunc(s.clearing, func(x uint64) bool { return x == id })
			s.others = slices.DeleteFunc(s.others, func(x uint64) bool { return x == id })
		}
		return pidResult{}
	case strings.HasPrefix(q, psListedPrefix):
		if s.onListed != nil {
			return pidResult{err: s.onListed()}
		}
		var listed []uint64
		for _, id := range slices.Concat(s.tagged, s.clearing, s.others) {
			if strings.Contains(q, fmt.Sprintf("(%d,", id)) || strings.Contains(q, fmt.Sprintf(",%d,", id)) ||
				strings.Contains(q, fmt.Sprintf(",%d)", id)) || strings.Contains(q, fmt.Sprintf("(%d)", id)) {
				listed = append(listed, id)
			}
		}
		slices.Sort(listed)
		return ids(slices.Compact(listed))
	}
	return pidResult{err: fmt.Errorf("unscripted statement %q", q)}
}

func (s *psServer) kills() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.killed)
}

func psOpen(t *testing.T, s *psServer) *sql.DB {
	t.Helper()
	db := sql.OpenDB(&pidConnector{handle: s.handle})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestGuardedClearPrefixMatchesTheStatement pins that the statement text
// EndPromotionSessions looks for is the start of every guarded clear the
// operator sends.
func TestGuardedClearPrefixMatchesTheStatement(t *testing.T) {
	var sent []string
	_, c := newPIDChecker(t, func(_ int, q string, _ []any) pidResult {
		sent = append(sent, q)
		return pidResult{}
	})
	s := pidPin(t, c)
	defer s.Close()
	gc, ok := s.(mysql.GuardedClearer)
	if !ok {
		t.Fatal("the pinned session does not implement GuardedClearer")
	}
	if err := gc.ClearSuperReadOnlyBefore(context.Background(), 1234); err != nil {
		t.Fatal(err)
	}
	if err := gc.ClearReadOnlyBefore(context.Background(), 1234); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 2 || !strings.HasPrefix(sent[0], psSuperPrefix) || !strings.HasPrefix(sent[1], psReadPrefix) {
		t.Fatalf("guarded clears sent %q; want prefixes %q and %q", sent, psSuperPrefix, psReadPrefix)
	}
	if len(psSuperPrefix) != 99 || len(psReadPrefix) != 93 {
		t.Fatalf("prefix lengths %d and %d; the pinned statement says 99 and 93", len(psSuperPrefix), len(psReadPrefix))
	}
}

// TestEndPromotionSessions pins whom EndPromotionSessions ends (codex
// verify F2, opus verify F4): every session tagged with the promotion's
// program_name and every session running a guarded clear, whatever its
// attributes, and nobody else, even when performance_schema cannot be
// read. Before fix round 3 a server that kept no attributes
// (performance_schema_session_connect_attrs_size=0) answered the tagged
// list with no row, so a stalled clear was left running and the sidecar
// reported promoEnded; and an unreadable performance_schema ended every
// session, the operator's planned-failover session included.
func TestEndPromotionSessions(t *testing.T) {
	ctx := context.Background()
	t.Run("tagged and clearing sessions are ended, others are not", func(t *testing.T) {
		s := &psServer{tagged: []uint64{7, 9}, clearing: []uint64{9, 12}, others: []uint64{3, 4}}
		got, err := mysql.EndPromotionSessions(ctx, psOpen(t, s))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got.IDs, []uint64{7, 9, 12}) || got.AttributesUnavailable {
			t.Fatalf("ended %+v; want sessions 7, 9 and 12 with the attributes read", got)
		}
		if k := s.kills(); !slices.Equal(k, []uint64{7, 9, 12}) {
			t.Fatalf("KILLs %v; want 7, 9 and 12 only", k)
		}
	})
	for _, c := range []struct {
		name string
		s    *psServer
	}{
		{"attributes not kept", &psServer{attrsSize0: true}},
		{"attributes truncated", &psServer{attrsLost: 2}},
		{"performance_schema off", &psServer{pfsOff: true}},
	} {
		t.Run(c.name+": a stalled clear is found by its statement", func(t *testing.T) {
			s := c.s
			s.clearing, s.others = []uint64{21}, []uint64{3}
			got, err := mysql.EndPromotionSessions(ctx, psOpen(t, s))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got.IDs, []uint64{21}) || !got.AttributesUnavailable {
				t.Fatalf("ended %+v; want session 21, attributes unavailable", got)
			}
			if k := s.kills(); !slices.Equal(k, []uint64{21}) {
				t.Fatalf("KILLs %v; want 21 only", k)
			}
		})
	}
	t.Run("performance_schema unreadable: only clearing sessions are ended", func(t *testing.T) {
		// Session 3 is the operator's planned-failover session on a
		// demoted source, 4 an application's: neither runs a guarded
		// clear, and neither is ended.
		s := &psServer{noAttrs: true, clearing: []uint64{30}, others: []uint64{3, 4}}
		got, err := mysql.EndPromotionSessions(ctx, psOpen(t, s))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got.IDs, []uint64{30}) || !got.AttributesUnavailable {
			t.Fatalf("ended %+v; want session 30 alone, attributes unavailable", got)
		}
		if k := s.kills(); !slices.Equal(k, []uint64{30}) {
			t.Fatalf("KILLs %v; want 30 only", k)
		}
	})
	t.Run("performance_schema unreadable and no clear running: nothing is ended", func(t *testing.T) {
		s := &psServer{noAttrs: true, others: []uint64{3, 4, 5}}
		got, err := mysql.EndPromotionSessions(ctx, psOpen(t, s))
		if err != nil {
			t.Fatal(err)
		}
		if len(got.IDs) != 0 || !got.AttributesUnavailable || len(s.kills()) != 0 {
			t.Fatalf("ended %+v, KILLs %v; want none", got, s.kills())
		}
	})
	t.Run("another error on the attributes is returned", func(t *testing.T) {
		s := &psServer{attrsErr: errors.New("connection reset"), clearing: []uint64{30}}
		if _, err := mysql.EndPromotionSessions(ctx, psOpen(t, s)); err == nil {
			t.Fatal("EndPromotionSessions succeeded on a failed attribute read")
		}
		if len(s.kills()) != 0 {
			t.Fatalf("KILLs %v after a failed read; want none", s.kills())
		}
	})
	t.Run("a session still listed past the bound is an error", func(t *testing.T) {
		s := &psServer{clearing: []uint64{40}, stuck: map[uint64]bool{40: true}}
		cctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_, err := mysql.EndPromotionSessions(cctx, psOpen(t, s))
		if !errors.Is(err, mysql.ErrPromotionSessionsListed) {
			t.Fatalf("err = %v; want ErrPromotionSessionsListed", err)
		}
	})
	t.Run("the bound ending during a listing is the same error", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		s := &psServer{clearing: []uint64{40}, stuck: map[uint64]bool{40: true}, onListed: func() error {
			cancel()
			return context.Canceled
		}}
		_, err := mysql.EndPromotionSessions(cctx, psOpen(t, s))
		if !errors.Is(err, mysql.ErrPromotionSessionsListed) || !strings.Contains(err.Error(), "[40]") {
			t.Fatalf("err = %v; want ErrPromotionSessionsListed naming session 40", err)
		}
	})
	t.Run("a failed listing inside the bound is returned as it is", func(t *testing.T) {
		boom := errors.New("connection reset")
		s := &psServer{clearing: []uint64{40}, onListed: func() error { return boom }}
		_, err := mysql.EndPromotionSessions(ctx, psOpen(t, s))
		if err == nil || errors.Is(err, mysql.ErrPromotionSessionsListed) || !strings.Contains(err.Error(), "connection reset") {
			t.Fatalf("err = %v; want the listing's own error", err)
		}
	})
}
