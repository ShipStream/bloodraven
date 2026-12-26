package pitrreplay

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/klauspost/compress/zstd"

	"github.com/shipstream/bloodraven/internal/pitrplan"
)

// smallTransaction is the size up to which a transaction's own size is not
// kept: it counts as this many bytes. The sizes then need memory in proportion
// to the staged bytes, not to the number of transactions.
const smallTransaction = 1 << 20

// segment is one replay segment, scanned.
type segment struct {
	path         string
	name         string // for messages
	start        int64
	gtids        pitrplan.Set
	transactions int64

	// What scan found.
	end   int64 // after the last planned transaction
	bytes int64 // of the planned transactions
}

// plan is what the source serves.
type plan struct {
	segments     []segment
	gtids        pitrplan.Set
	transactions int64

	bytes     int64
	largest   int64 // event
	sizes     map[int64]int64
	serverIDs map[uint32]bool
	// tables are those whose rows change, as tableKey, and derives is set
	// when a statement may change a table that has another engine, or give
	// its engine to a table, without naming it.
	tables  map[string]bool
	derives bool
	// bound is the relay log space without which the replay could wait
	// forever: a transaction, and what precedes it in the relay log file
	// MySQL still keeps.
	bound int64
}

// size is what transaction i (from 1) takes in the relay log, or more.
func (p *plan) size(i int64) int64 {
	if n, ok := p.sizes[i]; ok {
		return n
	}
	return smallTransaction
}

func loadPlan(coverageFile, dir string) (*plan, error) {
	data, err := os.ReadFile(coverageFile)
	if err != nil {
		return nil, err
	}
	var c pitrplan.Coverage
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", coverageFile, err)
	}
	if c.Version != pitrplan.CoverageVersion || c.RefusalReason != "" {
		return nil, fmt.Errorf("%s has version %d and refusal %q", coverageFile, c.Version, c.RefusalReason)
	}
	p := &plan{gtids: pitrplan.Set{}, sizes: map[int64]int64{}, serverIDs: map[uint32]bool{}, tables: map[string]bool{}}
	for i, s := range c.Segments {
		if s.File < 0 || s.File >= len(c.Files) {
			return nil, fmt.Errorf("segment %d names file %d of %d", i, s.File, len(c.Files))
		}
		f := c.Files[s.File]
		if !filepath.IsLocal(f.Path) {
			return nil, fmt.Errorf("segment %d: path %q leaves the staging directory", i, f.Path)
		}
		gtids, err := pitrplan.ParseSet(s.GTIDs)
		if err != nil {
			return nil, fmt.Errorf("segment %d: %w", i, err)
		}
		if n := gtids.Count(); n == 0 || n != s.Transactions || s.StartPosition < 4 {
			return nil, fmt.Errorf("segment %d has %d transactions, %d planned, from offset %d", i, n, s.Transactions, s.StartPosition)
		}
		if p.gtids.Overlaps(gtids) {
			return nil, fmt.Errorf("segment %d repeats transactions", i)
		}
		p.gtids = p.gtids.Union(gtids)
		p.transactions += s.Transactions
		p.segments = append(p.segments, segment{
			path: filepath.Join(dir, f.Path), name: f.Site + "/" + f.Name,
			start: s.StartPosition, gtids: gtids, transactions: s.Transactions,
		})
	}
	replay, err := pitrplan.ParseSet(c.Replay)
	if err != nil {
		return nil, fmt.Errorf("replay set: %w", err)
	}
	if len(p.segments) == 0 || !replay.Equal(p.gtids) || p.transactions != c.ReplayedTransactionCount {
		return nil, fmt.Errorf("%d segments with %d transactions do not add up to the plan's %d", len(p.segments), p.transactions, c.ReplayedTransactionCount)
	}
	return p, nil
}

// tableEngine is a table of the target with an engine other than InnoDB, or
// one that could not be read ("").
type tableEngine struct{ schema, table, engine string }

// tableKey ignores case, which matters on some servers only. Taking two tables
// for one costs a serial replay at most.
func tableKey(schema, table string) string { return strings.ToLower(schema + "\x00" + table) }

// checkEngines returns an error when the plan may change a table without
// transactions. A transaction that changes InnoDB tables too ends with an XID,
// so its end does not tell. others are the target's tables that are not
// InnoDB, before the replay. What the plan itself creates is InnoDB, because
// scan refuses the name of another engine and the target's default is InnoDB,
// unless it is made from one of others.
func (p *plan) checkEngines(others []tableEngine) error {
	for _, o := range others {
		engine := o.engine
		if engine == "" {
			engine = "an unknown engine"
		}
		if p.tables[tableKey(o.schema, o.table)] {
			return fmt.Errorf("the plan changes %s.%s, which has %s on the target: only InnoDB's order and locks are safe", o.schema, o.table, engine)
		}
		if p.derives {
			return fmt.Errorf("the plan renames, copies, alters or drops tables, and %s.%s has %s on the target: only InnoDB's order and locks are safe", o.schema, o.table, engine)
		}
	}
	return nil
}

// scan reads every planned transaction once, before anything is started. It
// returns an error for each one the channel cannot replay as the serial replay
// does, and measures what the relay log will hold. chunk is how much of it
// goes into one relay log file.
func (p *plan) scan(ctx context.Context, chunk int64) error {
	var index, previous int64
	for i := range p.segments {
		s := &p.segments[i]
		if err := p.scanSegment(ctx, s, func(size int64) {
			index++
			if size > smallTransaction {
				p.sizes[index] = size
			}
			// A small one counts as it does in the source.
			size = p.size(index)
			p.bound = max(p.bound, max(chunk, previous)+size)
			previous = size
		}); err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
		p.bytes += s.bytes
	}
	return nil
}

func (p *plan) scanSegment(ctx context.Context, s *segment, done func(size int64)) error {
	f, err := openBinlog(s.path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := newEventReader(f, s.start)
	seen := gtidIndex{}
	t := transaction{plan: p, state: complete, queryPostHeader: f.queryPostHeader}
	var found, size int64
	planned := false
	finish := func() error {
		if !planned {
			return nil
		}
		planned = false
		if err := t.finish(); err != nil {
			return err
		}
		s.bytes += size
		done(size)
		return nil
	}
	for {
		kind, err := r.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if isGTIDEvent(kind) || kind == replication.ANONYMOUS_GTID_EVENT {
			if err := finish(); err != nil {
				return err
			}
			if found == s.transactions {
				break
			}
			if kind == replication.ANONYMOUS_GTID_EVENT {
				return fmt.Errorf("anonymous transaction at offset %d", r.offset)
			}
		} else if bookkeeping(kind) {
			// It ends a transaction that needs no terminator.
			if err := finish(); err != nil {
				return err
			}
			continue
		} else if !planned {
			continue
		}
		raw, err := r.raw()
		if err != nil {
			return err
		}
		body, err := f.body(raw)
		if err != nil {
			return fmt.Errorf("offset %d: %w", r.offset, err)
		}
		if isGTIDEvent(kind) {
			g, err := eventGTID(kind, body)
			if err != nil {
				return fmt.Errorf("offset %d: %w", r.offset, err)
			}
			if found == 0 && !s.gtids.Has(g) {
				return fmt.Errorf("the first transaction at offset %d is %s, which is not in the segment", r.offset, g)
			}
			if !s.gtids.Has(g) {
				continue
			}
			if !seen.add(g) {
				return fmt.Errorf("%s is there twice", g)
			}
			found++
			planned, size = true, 0
			t = transaction{plan: p, gtid: g, state: opened, queryPostHeader: f.queryPostHeader}
		} else if err := t.event(kind, body); err != nil {
			return err
		}
		size += r.size
		s.end = r.offset + r.size
		p.largest = max(p.largest, r.size)
		p.serverIDs[binary.LittleEndian.Uint32(raw[serverIDOffset:])] = true
	}
	if err := finish(); err != nil {
		return err
	}
	if found != s.transactions {
		return fmt.Errorf("%d transactions found, %d planned", found, s.transactions)
	}
	return nil
}

// gtidIndex holds sorted, disjoint intervals. Adding in rising order, which is
// the usual one, does not copy anything.
type gtidIndex map[string][]pitrplan.Interval

// add reports whether g is new.
func (x gtidIndex) add(g pitrplan.GTID) bool {
	list := x[g.SID]
	i := sort.Search(len(list), func(i int) bool { return list[i].Start > g.GNO })
	switch {
	case i > 0 && list[i-1].End >= g.GNO:
		return false
	case i > 0 && list[i-1].End == g.GNO-1:
		list[i-1].End = g.GNO
	default:
		x[g.SID] = slices.Insert(list, i, pitrplan.Interval{Start: g.GNO, End: g.GNO})
	}
	return true
}

type transactionState int

const (
	opened    transactionState = iota // after the GTID event
	begun                             // after BEGIN
	statement                         // after a statement without BEGIN; its own rows may follow
	complete
)

// transaction checks that the channel replays a transaction as the serial
// replay does.
type transaction struct {
	plan            *plan
	gtid            pitrplan.GTID
	state           transactionState
	data            bool
	queryPostHeader int
}

func (t *transaction) refuse(format string, args ...any) error {
	return fmt.Errorf("transaction %s "+format, append([]any{t.gtid}, args...)...)
}

func (t *transaction) finish() error {
	if t.state == opened || t.state == begun {
		return t.refuse("is incomplete")
	}
	if !t.data {
		// The planner refuses a later point-in-time restore of the new
		// group whose archive has a replica's copy of such a transaction.
		return t.refuse("is empty")
	}
	return nil
}

func (t *transaction) event(kind replication.EventType, body []byte) error {
	if kind == replication.TRANSACTION_PAYLOAD_EVENT {
		if t.state != opened {
			return t.refuse("has a compressed payload in the middle")
		}
		return t.payload(body)
	}
	return t.step(kind, body)
}

// gap is what may stand between two words: comments, and the end of a version
// comment that was opened.
const gap = `(\s|/\*.*?\*/|\*/|#[^\n]*(\n|$)|--([^\S\n][^\n]*)?(\n|$))+`

var (
	savepointStatement = regexp.MustCompile(`(?is)^\s*(ROLLBACK\s+TO|(RELEASE\s+)?SAVEPOINT)\b`)
	// Every mention of an engine has to be followed by InnoDB. That a column
	// or a comment can also be called engine costs a serial replay at most.
	engineWord   = regexp.MustCompile(`(?i)\bENGINE\b`)
	innoDB       = regexp.MustCompile("(?i)^\\s*=?\\s*['\"`]?INNODB\\b")
	renameOrLike = regexp.MustCompile(`(?i)\b(RENAME|LIKE)\b`)
	// Statements that depend on a table's engine without naming it.
	tableChange    = regexp.MustCompile(`(?is)^(TRUNCATE\b|OPTIMIZE\b|(ALTER|DROP)` + gap + `(TABLES?|DATABASE|SCHEMA)\b|(CREATE|DROP)` + gap + `((UNIQUE|FULLTEXT|SPATIAL)` + gap + `)?INDEX\b)`)
	versionComment = regexp.MustCompile(`/\*!(\d*)(\s?)`)
	leadingComment = regexp.MustCompile(`(?s)^` + gap)
	// A table from a query. In row format the binlog has the table and then
	// its rows. As a statement the target would evaluate the query again,
	// beside a channel that the source did not have. No query begins with
	// TABLE and a quote, but comments of tables end like that.
	createTable = regexp.MustCompile(`(?is)^CREATE` + gap + `TABLE\b`)
	queryWord   = regexp.MustCompile(`(?i)\b(SELECT\b|TABLE\b([^']|$)|VALUES\b)`)
	partition   = regexp.MustCompile(`(?i)^\s+(LESS\s+THAN|IN)\b`)
	// An ALTER fills a new column by itself. A number goes to each row in the
	// order the target has them, and a default is computed by the applier,
	// which is another session than the serial replay's. AUTO_INCREMENT= only
	// sets the next number.
	alter        = regexp.MustCompile(`(?i)^ALTER\b`)
	numbersRows  = regexp.MustCompile(`(?i)\b(AUTO_INCREMENT\b\s*([^\s=]|$)|SERIAL\b)`)
	sessionValue = regexp.MustCompile(`(?is)\b(CURRENT_USER\b|(USER|SESSION_USER|SYSTEM_USER|CURRENT_ROLE|ROLES_GRAPHML)(` + gap + `)?\()`)
	// mysqldump --flush-privileges and the operator log FLUSH PRIVILEGES. A
	// FLUSH of logs could begin a relay log file that the source does not count.
	flushLogs = regexp.MustCompile(`(?is)^FLUSH\b.*\bLOGS\b`)
	// The statements that a binlog in row format has outside BEGIN.
	definition = regexp.MustCompile(`(?i)^(CREATE|ALTER|DROP|RENAME|TRUNCATE|GRANT|REVOKE|SET\s+PASSWORD|SET\s+DEFAULT\s+ROLE|ANALYZE|OPTIMIZE|FLUSH)\b`)
	temporary  = regexp.MustCompile(`(?i)\bTEMPORARY\b`)
	// CREATE TEMPORARY TABLES is a privilege, which the operator grants to
	// tenants.
	privileges   = regexp.MustCompile(`(?i)^(GRANT|REVOKE)\b`)
	createSelect = regexp.MustCompile(`(?is)^\s*CREATE\s+TABLE\b.*\bSTART\s+TRANSACTION\s*$`)
	// A statement that starts with these words creates no event, whatever
	// its columns are called.
	tableStatement = regexp.MustCompile(`(?is)^\s*(CREATE|ALTER)\s+TABLE\b`)
	createOrAlter  = regexp.MustCompile(`(?i)\b(CREATE|ALTER)\b`)
	eventWord      = regexp.MustCompile(`(?i)\bEVENT\b`)
)

func (t *transaction) step(kind replication.EventType, body []byte) error {
	switch t.state {
	case complete:
		return t.refuse("has %s after its end", kind)
	case statement:
		// The rows of a CREATE TABLE … SELECT, closed by an XID.
		if kind == replication.QUERY_EVENT {
			return t.refuse("has a second statement")
		}
		t.state = begun
	}
	switch kind {
	case replication.QUERY_EVENT:
		query, err := queryText(body, t.queryPostHeader)
		if err != nil {
			return t.refuse("has an undecodable statement: %w", err)
		}
		if code := binary.LittleEndian.Uint16(body[9:]); code != 0 {
			return t.refuse("has a statement that ended with error %d where it was logged", code)
		}
		return t.query(query)
	case replication.TABLE_MAP_EVENT, replication.ROWS_QUERY_EVENT, replication.PARTIAL_UPDATE_ROWS_EVENT,
		replication.WRITE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv1,
		replication.WRITE_ROWS_EVENTv2, replication.UPDATE_ROWS_EVENTv2, replication.DELETE_ROWS_EVENTv2:
		if t.state != begun {
			return t.refuse("has rows outside BEGIN")
		}
		t.data = true
		if kind == replication.TABLE_MAP_EVENT {
			return t.table(body)
		}
	case replication.XID_EVENT:
		t.state = complete
	case replication.XA_PREPARE_LOG_EVENT:
		return t.refuse("is an XA transaction")
	case replication.INTVAR_EVENT, replication.RAND_EVENT, replication.USER_VAR_EVENT:
		return t.refuse("is not in row format")
	default:
		return t.refuse("has an event of type %s", kind)
	}
	return nil
}

// table notes the table that a TABLE_MAP event names.
func (t *transaction) table(body []byte) error {
	const names = 6 + 2 // after the table's id and flags
	d := &decoder{data: body}
	d.bytes(names)
	schema := d.bytes(int(d.byte()))
	d.byte()
	table := d.bytes(int(d.byte()))
	if d.err != nil || len(schema) == 0 || len(table) == 0 {
		return t.refuse("has rows of an unreadable table (%v)", d.err)
	}
	t.plan.tables[tableKey(string(schema), string(table))] = true
	return nil
}

func (t *transaction) query(query []byte) error {
	// MySQL takes a vertical tab for a space, and from a client with latin1
	// the byte A0 too, but \s matches neither. No rule needs a letter of
	// UTF-8 that has this byte.
	query = bytes.ReplaceAll(bytes.ReplaceAll(query, []byte("\v"), []byte(" ")), []byte("\xa0"), []byte(" "))
	text := strings.ToUpper(string(bytes.TrimSpace(query[:min(len(query), 64)])))
	switch {
	case strings.HasPrefix(text, "XA "):
		return t.refuse("is an XA transaction")
	case text == "BEGIN":
		if t.state != opened {
			return t.refuse("has a second BEGIN")
		}
		t.state = begun
		return nil
	case text == "COMMIT" || text == "ROLLBACK":
		if t.state != begun {
			return t.refuse("has %s without BEGIN", text)
		}
		if t.data {
			// InnoDB's end with an XID. replica_preserve_commit_order does
			// not hold for the others, and neither does what the logical
			// clock rests on, locks that are kept until the commit.
			return t.refuse("changes a table whose engine has no transactions, such as MyISAM or MEMORY")
		}
		t.state = complete
		return nil
	case savepointStatement.Match(query) && t.state == begun:
		return nil
	}
	t.data = true
	for _, version := range versionComment.FindAllSubmatch(query, -1) {
		if !executed(string(version[1]), len(version[2]) != 0) {
			return t.refuse("has a version comment that not every supported server executes")
		}
	}
	// Comments inside the statement stay, because to tell them from strings
	// takes the sql_mode. The rules below look for words anywhere, or refuse
	// what does not begin as they expect.
	query = leadingComment.ReplaceAll(versionComment.ReplaceAll(query, []byte(" ")), nil)
	for _, at := range engineWord.FindAllIndex(query, -1) {
		if !innoDB.Match(query[at[1]:]) {
			return t.refuse("may name an engine other than InnoDB")
		}
	}
	t.plan.derives = t.plan.derives || renameOrLike.Match(query) || tableChange.Match(query)
	if !tableStatement.Match(query) && createOrAlter.Match(query) && eventWord.Match(query) {
		// The applier stores a scheduled event as disabled on a replica.
		return t.refuse("may create or alter a scheduled event")
	}
	if t.state == begun && !createSelect.Match(query) || t.state == opened && !definition.Match(query) ||
		temporary.Match(query) && !privileges.Match(query) || flushLogs.Match(query) {
		return t.refuse("has a statement that is not in row format, or not one this replay knows")
	}
	if t.state == opened {
		if fromQuery(query) {
			return t.refuse("creates a table from a query, which the target would evaluate again")
		}
		if alter.Match(query) {
			if numbersRows.Match(query) {
				return t.refuse("numbers existing rows, in an order that only the target knows")
			}
			if sessionValue.Match(query) {
				return t.refuse("depends on the session that executes it")
			}
		}
		t.state = statement
	}
	return nil
}

// fromQuery reports whether a statement may create a table from a query.
func fromQuery(statement []byte) bool {
	head := createTable.Find(statement)
	if head == nil {
		return false
	}
	rest := statement[len(head):]
	for _, at := range queryWord.FindAllIndex(rest, -1) {
		if !bytes.EqualFold(rest[at[0]:at[1]], []byte("VALUES")) || !partition.Match(rest[at[1]:]) {
			return true
		}
	}
	return false
}

// oldestServer is the lowest MySQL version that is supported (9.7.0).
const oldestServer = 90700

// executed reports whether every supported server executes what a comment
// "/*!version" has in it. A server skips a version newer than its own. It
// takes five digits for a version, or six before a space, and what is left of
// other numbers for a part of the statement.
func executed(version string, space bool) bool {
	n, err := strconv.Atoi(version)
	return version == "" || err == nil && (len(version) == 5 || len(version) == 6 && space) && n <= oldestServer
}

// queryText is the statement of a QUERY_EVENT.
func queryText(body []byte, postHeader int) ([]byte, error) {
	if postHeader < 13 || len(body) < postHeader {
		return nil, fmt.Errorf("%d bytes with a post-header of %d", len(body), postHeader)
	}
	start := postHeader + int(binary.LittleEndian.Uint16(body[11:])) + int(body[8]) + 1
	if start > len(body) {
		return nil, fmt.Errorf("the statement starts at %d of %d bytes", start, len(body))
	}
	return body[start:], nil
}

// payload checks the events in a TRANSACTION_PAYLOAD_EVENT.
func (t *transaction) payload(body []byte) error {
	const (
		sizeField = iota + 1
		compressionField
		uncompressedField
	)
	d := &decoder{data: body}
	fields := map[uint64]uint64{}
	for {
		field := d.lengthEncoded()
		if d.err != nil || field == 0 {
			break
		}
		value := &decoder{data: d.bytes(int(min(d.lengthEncoded(), maxEventBytes)))}
		fields[field] = value.lengthEncoded()
		if value.err != nil {
			d.err = value.err
		}
	}
	size := fields[uncompressedField]
	if d.err != nil || fields[sizeField] != uint64(len(d.data)) || fields[compressionField] != uint64(replication.ZSTD) || size > maxEventBytes {
		return t.refuse("has a compressed payload with unusable fields %v (%v)", fields, d.err)
	}
	z, err := zstd.NewReader(bytes.NewReader(d.data), zstd.WithDecoderMaxWindow(maxEventBytes), zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
	if err != nil {
		return t.refuse("has an undecodable payload: %w", err)
	}
	defer z.Close()
	// One byte more than declared, to notice it.
	in := io.LimitReader(z, int64(size)+1) //nolint:gosec // at most maxEventBytes
	header := make([]byte, headerSize)
	var read uint64
	for read < size {
		if _, err := io.ReadFull(in, header); err != nil {
			return t.refuse("has an undecodable payload: %w", noEOF(err))
		}
		n := uint64(binary.LittleEndian.Uint32(header[sizeOffset:]))
		if n < headerSize || n > size-read {
			return t.refuse("has a payload with an event of %d bytes", n)
		}
		read += n
		kind := replication.EventType(header[kindOffset])
		var inner []byte
		if kind == replication.QUERY_EVENT || kind == replication.TABLE_MAP_EVENT {
			inner = make([]byte, n-headerSize)
			_, err = io.ReadFull(in, inner)
		} else {
			_, err = io.CopyN(io.Discard, in, int64(n-headerSize)) //nolint:gosec // at most maxEventBytes
		}
		if err != nil {
			return t.refuse("has an undecodable payload: %w", noEOF(err))
		}
		if err := t.step(kind, inner); err != nil {
			return err
		}
	}
	if n, err := in.Read(header[:1]); n != 0 || !errors.Is(err, io.EOF) {
		return t.refuse("has a payload longer than it declares (%v)", err)
	}
	return nil
}
