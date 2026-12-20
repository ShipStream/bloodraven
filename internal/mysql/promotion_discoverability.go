package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
)

// A sidecar that must fence ends the operator's emergency promotion
// sessions before it reports its fence (EndPromotionSessions,
// promotion_sessions.go). It finds a session between its statements only
// by its connection attribute program_name=ProgramNamePromotion: the
// statement text finds a guarded clear only while the server runs it. A
// server that keeps no attributes for the session (performance_schema off,
// performance_schema_session_connect_attrs_size 0 or too small for the
// operator's attributes) lists the promotion session without its tag, so
// a sidecar's end of the promotion sessions could miss it, and the
// session's next guarded clear, sent before its deadline, could still
// make the candidate writable after the sidecar reported its fence.
//
// The operator therefore promotes only on a session the server lists with
// its tag: before it changes anything on the candidate, the promotion reads
// its own session's program_name (PromotionTagVerifier), and holds the
// promotion when it is not ProgramNamePromotion. The topology poll reads
// the same settings ahead of time (PromotionDiscoverabilityProber), so a
// group that could not emergency-promote is warned before it needs to.

// PromotionUndiscoverableReason says why a promotion session would not be
// found by its tag. The values are stable: they are logged, raised in
// Events and documented.
type PromotionUndiscoverableReason string

const (
	// PromotionUndiscoverablePerformanceSchemaOff: performance_schema is
	// off, so the server keeps no connection attributes (its tables answer
	// empty).
	PromotionUndiscoverablePerformanceSchemaOff PromotionUndiscoverableReason = "performanceSchemaOff"
	// PromotionUndiscoverableConnectAttrsSize:
	// performance_schema_session_connect_attrs_size is 0, or too small for
	// the operator's attributes, which the server truncates from the end,
	// program_name first.
	PromotionUndiscoverableConnectAttrsSize PromotionUndiscoverableReason = "connectAttrsSizeTooSmall"
	// PromotionUndiscoverableTagMissing: the server lists no program_name
	// for the session, for no reason its settings tell.
	PromotionUndiscoverableTagMissing PromotionUndiscoverableReason = "tagMissing"
	// PromotionUndiscoverableTagMismatch: the session's program_name is
	// not ProgramNamePromotion (a session pinned from the operator's pool).
	PromotionUndiscoverableTagMismatch PromotionUndiscoverableReason = "tagMismatch"
	// PromotionUndiscoverablePerformanceSchemaUnreadable: the operator's
	// account cannot read performance_schema.session_connect_attrs (no
	// table, or no privilege).
	PromotionUndiscoverablePerformanceSchemaUnreadable PromotionUndiscoverableReason = "performanceSchemaUnreadable"
)

// PromotionDiscoverability is whether a sidecar's EndPromotionSessions can
// find a promotion session of this server by its tag, and what the server
// said.
type PromotionDiscoverability struct {
	// Discoverable: the server keeps the promotion's program_name.
	Discoverable bool
	// Reason is why not ("" when Discoverable).
	Reason PromotionUndiscoverableReason
	// ProgramName is the program_name the server lists for the session
	// that read ("" none).
	ProgramName string
	// PerformanceSchema and ConnectAttrsSize are @@global.performance_schema
	// and @@global.performance_schema_session_connect_attrs_size, when read
	// (SettingsRead).
	SettingsRead      bool
	PerformanceSchema bool
	ConnectAttrsSize  int64
	// ConnectAttrsNeeded is how many bytes of attributes a promotion
	// session of this checker sends (ProbePromotionDiscoverability; 0 when
	// unknown).
	ConnectAttrsNeeded int
	// ConnectAttrsLost is Performance_schema_session_connect_attrs_lost:
	// the sessions whose attributes the server truncated since it started.
	// Advisory: it counts every client's sessions.
	ConnectAttrsLost uint64
}

// PromotionTagVerifier is the optional part of a Session that reads
// whether the server lists the session's own program_name as
// ProgramNamePromotion, which is how a sidecar finds it between its
// statements. Every session of the production checker implements it (a
// session pinned from the pool reads its own tag, the operator's, and is
// refused). An error is a read that failed (a broken connection), not an
// answer: a server that keeps no attributes answers an empty table, which
// is a definite PromotionDiscoverability{Discoverable: false}.
type PromotionTagVerifier interface {
	VerifyPromotionTag(ctx context.Context) (PromotionDiscoverability, error)
}

// PromotionDiscoverabilityProber is the optional part of a Checker that
// reads, through its pool, whether a promotion session it pins would be
// discoverable: the server's attribute settings, and the attributes the
// pool's own session carries (the promotion's are the same but for the
// longer program_name). It returns ErrSessionUnsupported for a checker
// that pins no tagged promotion session.
type PromotionDiscoverabilityProber interface {
	ProbePromotionDiscoverability(ctx context.Context) (PromotionDiscoverability, error)
}

// ownProgramNameSQL reads the program_name the server keeps for the
// session that runs it, from the table EndPromotionSessions lists.
const ownProgramNameSQL = "SELECT ATTR_VALUE FROM performance_schema.session_connect_attrs " +
	"WHERE PROCESSLIST_ID = CONNECTION_ID() AND ATTR_NAME = '" + programNameAttr + "'"

// ownConnectAttrsSQL reads every attribute the server keeps for the
// session that runs it.
const ownConnectAttrsSQL = "SELECT ATTR_NAME, ATTR_VALUE FROM performance_schema.session_connect_attrs " +
	"WHERE PROCESSLIST_ID = CONNECTION_ID()"

// verifyPromotionTag reads the session's own program_name on r (a pinned
// connection).
func verifyPromotionTag(ctx context.Context, r sqlRunner) (PromotionDiscoverability, error) {
	var d PromotionDiscoverability
	var v sql.NullString
	err := r.QueryRowContext(ctx, ownProgramNameSQL).Scan(&v)
	switch {
	case err == nil && v.String == ProgramNamePromotion:
		d.Discoverable, d.ProgramName = true, v.String
		return d, nil
	case err == nil:
		d.Reason, d.ProgramName = PromotionUndiscoverableTagMismatch, v.String
		if v.String == "" {
			d.Reason = PromotionUndiscoverableTagMissing
		}
		return d, nil
	case errors.Is(err, sql.ErrNoRows):
		// No tag: the settings say why, when they can be read. The answer
		// is a refusal whatever they say.
		d.Reason = PromotionUndiscoverableTagMissing
		readConnectAttrsSettings(ctx, r, &d)
		switch {
		case d.SettingsRead && !d.PerformanceSchema:
			d.Reason = PromotionUndiscoverablePerformanceSchemaOff
		case d.SettingsRead && d.ConnectAttrsSize == 0, d.ConnectAttrsLost > 0:
			d.Reason = PromotionUndiscoverableConnectAttrsSize
		}
		return d, nil
	case performanceSchemaUnavailable(err):
		d.Reason = PromotionUndiscoverablePerformanceSchemaUnreadable
		return d, nil
	default:
		return d, fmt.Errorf("read the session's program_name: %w", err)
	}
}

// readConnectAttrsSettings reads the attribute settings and the lost
// counter into d, best effort: a failed read leaves them unknown.
func readConnectAttrsSettings(ctx context.Context, r sqlRunner, d *PromotionDiscoverability) {
	var enabled, size int64
	if err := r.QueryRowContext(ctx, connectAttrsSettingsSQL).Scan(&enabled, &size); err == nil {
		d.SettingsRead, d.PerformanceSchema, d.ConnectAttrsSize = true, enabled != 0, size
	}
	var name, lost string
	if err := r.QueryRowContext(ctx, connectAttrsLostSQL).Scan(&name, &lost); err == nil {
		if n, err := strconv.ParseUint(lost, 10, 64); err == nil {
			d.ConnectAttrsLost = n
		}
	}
}

// probePromotionDiscoverability reads, on r (the operator's pool, whose
// sessions carry program_name=ProgramNameOperator), whether a promotion
// session would be discoverable.
//
// The server keeps a session's attributes up to
// performance_schema_session_connect_attrs_size bytes, in the order the
// client sent them, and drops the rest; go-sql-driver sends its own
// attributes first and the DSN's after them, and WithProgramName puts
// program_name last. The pool's session listing its program_name
// therefore kept every attribute, and their encoded size is what it sent;
// a promotion session sends the same attributes with the longer
// ProgramNamePromotion, which must fit too. A size of -1 (autosized, when
// the server reports it so) leaves the tag's presence as the only answer.
func probePromotionDiscoverability(ctx context.Context, r sqlRunner) (PromotionDiscoverability, error) {
	var d PromotionDiscoverability
	var enabled, size int64
	if err := r.QueryRowContext(ctx, connectAttrsSettingsSQL).Scan(&enabled, &size); err != nil {
		return d, fmt.Errorf("read the connection attribute settings: %w", err)
	}
	d.SettingsRead, d.PerformanceSchema, d.ConnectAttrsSize = true, enabled != 0, size
	var name, lost string
	if err := r.QueryRowContext(ctx, connectAttrsLostSQL).Scan(&name, &lost); err == nil {
		if n, err := strconv.ParseUint(lost, 10, 64); err == nil {
			d.ConnectAttrsLost = n
		}
	}
	switch {
	case !d.PerformanceSchema:
		d.Reason = PromotionUndiscoverablePerformanceSchemaOff
		return d, nil
	case size == 0:
		d.Reason = PromotionUndiscoverableConnectAttrsSize
		return d, nil
	}
	attrs, err := readOwnConnectAttrs(ctx, r)
	if err != nil {
		if performanceSchemaUnavailable(err) {
			d.Reason = PromotionUndiscoverablePerformanceSchemaUnreadable
			return d, nil
		}
		return d, err
	}
	program, tagged := "", false
	for _, a := range attrs {
		if a[0] == programNameAttr {
			program, tagged = a[1], true
		}
	}
	d.ProgramName = program
	if !tagged {
		// The pool's own tag was dropped: the server truncated its
		// attributes (counted in the lost counter), or keeps none of them.
		d.Reason = PromotionUndiscoverableTagMissing
		if d.ConnectAttrsLost > 0 {
			d.Reason = PromotionUndiscoverableConnectAttrsSize
		}
		return d, nil
	}
	need := 0
	for _, a := range attrs {
		v := a[1]
		if a[0] == programNameAttr {
			v = ProgramNamePromotion
		}
		need += lengthEncodedStringLen(a[0]) + lengthEncodedStringLen(v)
	}
	d.ConnectAttrsNeeded = need
	if size > 0 && int64(need) > size {
		d.Reason = PromotionUndiscoverableConnectAttrsSize
		return d, nil
	}
	d.Discoverable = true
	return d, nil
}

// readOwnConnectAttrs reads the attributes the server keeps for the
// session that runs the query, as name/value pairs.
func readOwnConnectAttrs(ctx context.Context, r sqlRunner) ([][2]string, error) {
	rows, err := r.QueryContext(ctx, ownConnectAttrsSQL)
	if err != nil {
		return nil, fmt.Errorf("read the session's connection attributes: %w", err)
	}
	defer rows.Close()
	var out [][2]string
	for rows.Next() {
		var name, value sql.NullString
		if err := rows.Scan(&name, &value); err != nil {
			return nil, fmt.Errorf("read the session's connection attributes: %w", err)
		}
		out = append(out, [2]string{name.String, value.String})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the session's connection attributes: %w", err)
	}
	return out, nil
}

// lengthEncodedStringLen is the size of s in the handshake's attribute
// block: a length-encoded integer, then the bytes.
func lengthEncodedStringLen(s string) int {
	n := len(s)
	switch {
	case n < 251:
		return 1 + n
	case n < 1<<16:
		return 3 + n
	case n < 1<<24:
		return 4 + n
	default:
		return 9 + n
	}
}

// VerifyPromotionTag reads whether the server lists this session's
// program_name as ProgramNamePromotion.
func (s *connSession) VerifyPromotionTag(ctx context.Context) (PromotionDiscoverability, error) {
	return verifyPromotionTag(ctx, s.conn)
}

// ProbePromotionDiscoverability reads through the pool whether a session
// PinPromotionSession pins would be discoverable by its tag.
func (m *checker) ProbePromotionDiscoverability(ctx context.Context) (PromotionDiscoverability, error) {
	if m.promotion == nil {
		return PromotionDiscoverability{}, ErrSessionUnsupported
	}
	return probePromotionDiscoverability(ctx, m.db)
}

var (
	_ PromotionTagVerifier           = (*connSession)(nil)
	_ PromotionTagVerifier           = (*promotionSession)(nil)
	_ PromotionDiscoverabilityProber = (*checker)(nil)
)
