package mysql_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// The statements promotion_discoverability.go sends, copied: the tests pin
// the exact text, so a change to it is a deliberate edit here too.
const (
	pdOwnTagSQL   = "SELECT ATTR_VALUE FROM performance_schema.session_connect_attrs WHERE PROCESSLIST_ID = CONNECTION_ID() AND ATTR_NAME = 'program_name'"
	pdOwnAttrsSQL = "SELECT ATTR_NAME, ATTR_VALUE FROM performance_schema.session_connect_attrs WHERE PROCESSLIST_ID = CONNECTION_ID()"
)

func pdRows(cols []string, rows ...[]driver.Value) pidResult {
	return pidResult{cols: cols, rows: rows}
}

func pdSettings(pfs, size int64) pidResult { return pidRow(pfs, size) }

func pdLost(n string) pidResult {
	return pidRow("Performance_schema_session_connect_attrs_lost", n)
}

// TestVerifyPromotionTag: the promotion's own session is discoverable only
// when the server lists it as program_name=bloodraven-operator-promotion.
// An empty answer (performance_schema off answers empty, not an error) is
// a refusal, and the settings say why; a failed read is an error, not an
// answer.
func TestVerifyPromotionTag(t *testing.T) {
	noTag := pdRows([]string{"ATTR_VALUE"})
	cases := []struct {
		name    string
		script  map[string]pidResult
		want    mysql.PromotionDiscoverability
		wantErr bool
	}{
		{
			name:   "tagged",
			script: map[string]pidResult{pdOwnTagSQL: pidRow(mysql.ProgramNamePromotion)},
			want:   mysql.PromotionDiscoverability{Discoverable: true, ProgramName: mysql.ProgramNamePromotion},
		},
		{
			name:   "a pool session: the operator's tag",
			script: map[string]pidResult{pdOwnTagSQL: pidRow(mysql.ProgramNameOperator)},
			want:   mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableTagMismatch, ProgramName: mysql.ProgramNameOperator},
		},
		{
			name:   "empty value",
			script: map[string]pidResult{pdOwnTagSQL: pidRow("")},
			want:   mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableTagMissing},
		},
		{
			name:   "performance_schema off: the table answers empty",
			script: map[string]pidResult{pdOwnTagSQL: noTag, psAttrsSetSQL: pdSettings(0, 512), psAttrsLostSQL: pdLost("0")},
			want: mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverablePerformanceSchemaOff,
				SettingsRead: true, ConnectAttrsSize: 512},
		},
		{
			name:   "attributes size 0",
			script: map[string]pidResult{pdOwnTagSQL: noTag, psAttrsSetSQL: pdSettings(1, 0), psAttrsLostSQL: pdLost("7")},
			want: mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableConnectAttrsSize,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsLost: 7},
		},
		{
			name:   "truncated: attributes lost",
			script: map[string]pidResult{pdOwnTagSQL: noTag, psAttrsSetSQL: pdSettings(1, 64), psAttrsLostSQL: pdLost("3")},
			want: mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableConnectAttrsSize,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsSize: 64, ConnectAttrsLost: 3},
		},
		{
			name:   "missing for no reason the settings tell",
			script: map[string]pidResult{pdOwnTagSQL: noTag, psAttrsSetSQL: pdSettings(1, 512), psAttrsLostSQL: pdLost("0")},
			want: mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableTagMissing,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsSize: 512},
		},
		{
			name:   "missing, settings unreadable: still a refusal",
			script: map[string]pidResult{pdOwnTagSQL: noTag, psAttrsSetSQL: {err: errors.New("broken")}, psAttrsLostSQL: {err: errors.New("broken")}},
			want:   mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableTagMissing},
		},
		{
			name:    "a failed read is not an answer",
			script:  map[string]pidResult{pdOwnTagSQL: {err: pidMySQLErr(2013)}},
			wantErr: true,
		},
	}
	for _, code := range pidPerfSchemaCodes {
		cases = append(cases, struct {
			name    string
			script  map[string]pidResult
			want    mysql.PromotionDiscoverability
			wantErr bool
		}{
			name:   fmt.Sprintf("performance_schema unreadable %d", code),
			script: map[string]pidResult{pdOwnTagSQL: {err: pidMySQLErr(code)}},
			want:   mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverablePerformanceSchemaUnreadable},
		})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, checker := newPIDChecker(t, pidScript(c.script))
			sess := pidPin(t, checker)
			defer sess.Close()
			v, ok := sess.(mysql.PromotionTagVerifier)
			if !ok {
				t.Fatal("a pinned session of the production checker does not implement PromotionTagVerifier")
			}
			got, err := v.VerifyPromotionTag(context.Background())
			if c.wantErr {
				if err == nil {
					t.Fatalf("VerifyPromotionTag = %+v, nil; want an error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("VerifyPromotionTag: %v", err)
			}
			if got != c.want {
				t.Fatalf("VerifyPromotionTag = %+v, want %+v", got, c.want)
			}
		})
	}
}

// pdNeed is the encoded size of the attributes pdPoolAttrs lists, with the
// promotion's program_name in place of the operator's.
func pdNeed() int {
	n := 0
	for _, kv := range [][2]string{{"_client_name", "Go-MySQL-Driver"}, {"_pid", "4242"}, {"program_name", mysql.ProgramNamePromotion}} {
		n += 1 + len(kv[0]) + 1 + len(kv[1])
	}
	return n
}

func pdPoolAttrs(program string) pidResult {
	rows := [][]driver.Value{{"_client_name", "Go-MySQL-Driver"}, {"_pid", "4242"}}
	if program != "" {
		rows = append(rows, []driver.Value{"program_name", program})
	}
	return pdRows([]string{"ATTR_NAME", "ATTR_VALUE"}, rows...)
}

// TestProbePromotionDiscoverability: the poll's probe reads the settings
// and the pool session's own attributes, and answers whether the
// promotion's attributes (the pool's with the longer program_name) fit.
func TestProbePromotionDiscoverability(t *testing.T) {
	need := pdNeed()
	cases := []struct {
		name    string
		script  map[string]pidResult
		want    mysql.PromotionDiscoverability
		wantErr bool
	}{
		{
			name:   "kept",
			script: map[string]pidResult{psAttrsSetSQL: pdSettings(1, 512), psAttrsLostSQL: pdLost("0"), pdOwnAttrsSQL: pdPoolAttrs(mysql.ProgramNameOperator)},
			want: mysql.PromotionDiscoverability{Discoverable: true, ProgramName: mysql.ProgramNameOperator,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsSize: 512, ConnectAttrsNeeded: need},
		},
		{
			name:   "exactly fits",
			script: map[string]pidResult{psAttrsSetSQL: pdSettings(1, int64(need)), psAttrsLostSQL: pdLost("0"), pdOwnAttrsSQL: pdPoolAttrs(mysql.ProgramNameOperator)},
			want: mysql.PromotionDiscoverability{Discoverable: true, ProgramName: mysql.ProgramNameOperator,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsSize: int64(need), ConnectAttrsNeeded: need},
		},
		{
			name:   "the pool's fit, the promotion's longer tag does not",
			script: map[string]pidResult{psAttrsSetSQL: pdSettings(1, int64(need-1)), psAttrsLostSQL: pdLost("0"), pdOwnAttrsSQL: pdPoolAttrs(mysql.ProgramNameOperator)},
			want: mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableConnectAttrsSize, ProgramName: mysql.ProgramNameOperator,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsSize: int64(need - 1), ConnectAttrsNeeded: need},
		},
		{
			name:   "autosized (-1): the tag's presence answers",
			script: map[string]pidResult{psAttrsSetSQL: pdSettings(1, -1), psAttrsLostSQL: pdLost("0"), pdOwnAttrsSQL: pdPoolAttrs(mysql.ProgramNameOperator)},
			want: mysql.PromotionDiscoverability{Discoverable: true, ProgramName: mysql.ProgramNameOperator,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsSize: -1, ConnectAttrsNeeded: need},
		},
		{
			name:   "performance_schema off",
			script: map[string]pidResult{psAttrsSetSQL: pdSettings(0, 512), psAttrsLostSQL: pdLost("0")},
			want:   mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverablePerformanceSchemaOff, SettingsRead: true, ConnectAttrsSize: 512},
		},
		{
			name:   "attributes size 0",
			script: map[string]pidResult{psAttrsSetSQL: pdSettings(1, 0), psAttrsLostSQL: pdLost("12")},
			want: mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableConnectAttrsSize,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsLost: 12},
		},
		{
			name:   "the pool's own tag truncated",
			script: map[string]pidResult{psAttrsSetSQL: pdSettings(1, 40), psAttrsLostSQL: pdLost("2"), pdOwnAttrsSQL: pdPoolAttrs("")},
			want: mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableConnectAttrsSize,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsSize: 40, ConnectAttrsLost: 2},
		},
		{
			name:   "no tag, nothing lost",
			script: map[string]pidResult{psAttrsSetSQL: pdSettings(1, 512), psAttrsLostSQL: pdLost("0"), pdOwnAttrsSQL: pdPoolAttrs("")},
			want: mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverableTagMissing,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsSize: 512},
		},
		{
			name:   "performance_schema unreadable",
			script: map[string]pidResult{psAttrsSetSQL: pdSettings(1, 512), psAttrsLostSQL: pdLost("0"), pdOwnAttrsSQL: {err: pidMySQLErr(1142)}},
			want: mysql.PromotionDiscoverability{Reason: mysql.PromotionUndiscoverablePerformanceSchemaUnreadable,
				SettingsRead: true, PerformanceSchema: true, ConnectAttrsSize: 512},
		},
		{
			name:    "settings read fails",
			script:  map[string]pidResult{psAttrsSetSQL: {err: pidMySQLErr(2013)}},
			wantErr: true,
		},
		{
			name:    "attributes read fails",
			script:  map[string]pidResult{psAttrsSetSQL: pdSettings(1, 512), psAttrsLostSQL: pdLost("0"), pdOwnAttrsSQL: {err: errors.New("broken pipe")}},
			wantErr: true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			conn := &pidConnector{handle: pidScript(c.script)}
			checker := mysql.NewCheckerWithPromotion(sql.OpenDB(conn), sql.OpenDB(conn), conn, conn)
			defer checker.Close()
			p, ok := checker.(mysql.PromotionDiscoverabilityProber)
			if !ok {
				t.Fatal("the production checker does not implement PromotionDiscoverabilityProber")
			}
			got, err := p.ProbePromotionDiscoverability(context.Background())
			if c.wantErr {
				if err == nil {
					t.Fatalf("ProbePromotionDiscoverability = %+v, nil; want an error", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ProbePromotionDiscoverability: %v", err)
			}
			if got != c.want {
				t.Fatalf("ProbePromotionDiscoverability = %+v, want %+v", got, c.want)
			}
		})
	}
}

// TestProbePromotionDiscoverabilityWithoutPromotionConnector: a checker
// that pins no tagged promotion session cannot answer for one.
func TestProbePromotionDiscoverabilityWithoutPromotionConnector(t *testing.T) {
	conn, checker := newPIDChecker(t, pidScript(nil))
	_, err := checker.(mysql.PromotionDiscoverabilityProber).ProbePromotionDiscoverability(context.Background())
	if !errors.Is(err, mysql.ErrSessionUnsupported) {
		t.Fatalf("ProbePromotionDiscoverability = %v, want ErrSessionUnsupported", err)
	}
	if q := conn.queries(); len(q) != 0 {
		t.Fatalf("sent %q", q)
	}
}

// TestPromotionSessionVerifiesItsTag: the session PinPromotionSession pins
// reads its own tag on its own connection.
func TestPromotionSessionVerifiesItsTag(t *testing.T) {
	pool := &pidConnector{handle: pidScript(nil)}
	promo := &pidConnector{handle: pidScript(map[string]pidResult{pdOwnTagSQL: pidRow(mysql.ProgramNamePromotion)})}
	checker := mysql.NewCheckerWithPromotion(sql.OpenDB(pool), sql.OpenDB(pool), pool, promo)
	defer checker.Close()
	sess, err := checker.(mysql.PromotionSessionPinner).PinPromotionSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	got, err := sess.(mysql.PromotionTagVerifier).VerifyPromotionTag(context.Background())
	if err != nil || !got.Discoverable {
		t.Fatalf("VerifyPromotionTag = %+v, %v; want discoverable", got, err)
	}
	if q := pool.queries(); len(q) != 0 {
		t.Fatalf("the pool was asked %q", q)
	}
}
