package pitrreplay

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/klauspost/compress/zstd"

	"github.com/shipstream/bloodraven/internal/pitrplan"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/sidecar/binlogtest"
)

const (
	sidA = "aaaaaaaa-0000-0000-0000-000000000001"
	sidB = "bbbbbbbb-0000-0000-0000-000000000002"
)

func rowTxns(sid string, from, to int64, server uint32, rowBytes int) []binlogtest.Txn {
	var out []binlogtest.Txn
	for n := from; n <= to; n++ {
		out = append(out, binlogtest.Txn{SID: sid, GNO: n, ServerID: server, Commit: time.Unix(1800000000+n, 0), Rows: bytes.Repeat([]byte{byte(n)}, rowBytes)})
	}
	return out
}

// stage writes the files and a coverage.json that replays everything in them
// but excluded, one segment per file.
func stage(t *testing.T, excluded string, files ...[]byte) (coverageFile, dir string) {
	t.Helper()
	dir = t.TempDir()
	return stageIn(t, dir, excluded, files...), dir
}

func stageIn(t *testing.T, dir, excluded string, files ...[]byte) string {
	t.Helper()
	c := pitrplan.Coverage{Mode: pitrplan.ModeLatest, Outcome: pitrplan.OutcomeArchiveHead}
	all, skip := pitrplan.Set{}, pitrplan.MustParseSet(excluded)
	for i, data := range files {
		name := "site/mysql-bin.00000" + string(rune('1'+i))
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		index, err := sidecar.InspectTransactions(bytes.NewReader(data), sidecar.TxIndexOptions{Label: name})
		if err != nil {
			t.Fatal(err)
		}
		c.Files = append(c.Files, pitrplan.CoverageFile{Path: name, Site: "site", Name: filepath.Base(name)})
		set, start := pitrplan.Set{}, int64(0)
		for j, txn := range index.Txns {
			if g := index.GTID(j); !skip.Has(g) && !all.Has(g) {
				if start == 0 {
					start = txn.Pos
				}
				set = set.Union(pitrplan.SetOf(g))
			}
		}
		if set.IsEmpty() {
			continue
		}
		all = all.Union(set)
		c.Segments = append(c.Segments, pitrplan.CoverageSegment{File: i, StartPosition: start, GTIDs: set.String(), Transactions: set.Count()})
	}
	c.Replay, c.ReplayedTransactionCount = all.String(), all.Count()
	data, err := c.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	coverageFile := filepath.Join(dir, "coverage.json")
	if err := os.WriteFile(coverageFile, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return coverageFile
}

func scanned(t *testing.T, excluded string, files ...[]byte) *plan {
	t.Helper()
	p, err := loadPlan(stage(t, excluded, files...))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.scan(context.Background(), 1<<20); err != nil {
		t.Fatal(err)
	}
	return p
}

// rawEvent is an event with a CRC, or an inner event of a payload.
func rawEvent(kind replication.EventType, server uint32, body []byte, inner bool) []byte {
	raw := append(make([]byte, headerSize), body...)
	if !inner {
		raw = append(raw, 0, 0, 0, 0)
	}
	raw[kindOffset] = byte(kind)
	binary.LittleEndian.PutUint32(raw[serverIDOffset:], server)
	binary.LittleEndian.PutUint32(raw[sizeOffset:], uint32(len(raw)))
	if !inner {
		setChecksum(raw)
	}
	return raw
}

func queryBody(query string) []byte {
	return append(make([]byte, 14), query...)
}

// payloadBody compresses inner events as MySQL does.
func payloadBody(t *testing.T, events ...[]byte) []byte {
	t.Helper()
	plain := bytes.Join(events, nil)
	w, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	packed := w.EncodeAll(plain, nil)
	field := func(b []byte, kind byte, v int) []byte {
		b = append(b, kind, 9, 0xfe)
		return binary.LittleEndian.AppendUint64(b, uint64(v))
	}
	b := field(nil, 2, 0)
	b = field(b, 3, len(plain))
	b = field(b, 1, len(packed))
	return append(append(b, 0), packed...)
}

// file builds a binlog file whose only transaction, A:1, has these events.
func file(events ...[]byte) []byte {
	empty := binlogtest.File{ServerID: 101, Txns: []binlogtest.Txn{{SID: sidA, GNO: 1, ServerID: 101, Statement: "X"}}}.MustBytes()
	end := 4
	for {
		kind := replication.EventType(empty[end+kindOffset])
		end += int(binary.LittleEndian.Uint32(empty[end+sizeOffset:]))
		if isGTIDEvent(kind) {
			return append(empty[:end:end], bytes.Join(events, nil)...)
		}
	}
}

func q(text string) []byte { return rawEvent(replication.QUERY_EVENT, 101, queryBody(text), false) }

// scanFile scans what file built.
func scanFile(t *testing.T, data []byte) (*plan, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := openBinlog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for r := newEventReader(f, 4); ; {
		kind, err := r.next()
		if err != nil {
			t.Fatal(err)
		}
		if isGTIDEvent(kind) {
			p := &plan{sizes: map[int64]int64{}, serverIDs: map[uint32]bool{}, tables: map[string]bool{},
				segments: []segment{{path: path, name: "f", start: r.offset, gtids: pitrplan.MustParseSet(sidA + ":1"), transactions: 1}}}
			return p, p.scan(context.Background(), 1<<20)
		}
	}
}

func TestScanTransactions(t *testing.T) {
	event := func(kind replication.EventType) []byte { return rawEvent(kind, 101, make([]byte, 20), false) }
	inner := func(kind replication.EventType, body []byte) []byte { return rawEvent(kind, 101, body, true) }
	rows, xid := event(replication.WRITE_ROWS_EVENTv2), event(replication.XID_EVENT)
	payload := func(events ...[]byte) []byte {
		return rawEvent(replication.TRANSACTION_PAYLOAD_EVENT, 101, payloadBody(t, events...), false)
	}
	innerQuery := func(text string) []byte { return inner(replication.QUERY_EVENT, queryBody(text)) }
	innerRows, innerXID := inner(replication.UPDATE_ROWS_EVENTv2, make([]byte, 300)), inner(replication.XID_EVENT, make([]byte, 8))
	failed := func(text string) []byte {
		body := queryBody(text)
		binary.LittleEndian.PutUint16(body[9:], 1051)
		return body
	}
	badCRC := q("CREATE DATABASE d")
	badCRC[headerSize+3] ^= 1
	oversized := payload(innerQuery("BEGIN"), innerRows, innerXID)
	oversized = rawEvent(replication.TRANSACTION_PAYLOAD_EVENT, 101, bytes.Replace(oversized[headerSize:len(oversized)-4],
		binary.LittleEndian.AppendUint64([]byte{3, 9, 0xfe}, uint64(len(innerQuery("BEGIN"))+len(innerRows)+len(innerXID))),
		binary.LittleEndian.AppendUint64([]byte{3, 9, 0xfe}, 1<<40), 1), false)
	for name, c := range map[string]struct {
		data []byte
		want string // "" replays in parallel
	}{
		"rows":                           {file(q("BEGIN"), rows, xid), ""},
		"rows and COMMIT":                {file(q("BEGIN"), rows, q("COMMIT")), "engine has no transactions"},
		"savepoints":                     {file(q("BEGIN"), rows, q("SAVEPOINT `a`"), rows, q("ROLLBACK TO `a`"), xid), ""},
		"DDL":                            {file(q("ALTER TABLE t ADD c INT")), ""},
		"create with InnoDB":             {file(q("CREATE TABLE t (a INT) /*!50100 PARTITION BY HASH (a) (PARTITION p ENGINE = InnoDB) */ ENGINE=INNODB COMMENT='x'")), ""},
		"NO_ENGINE_SUBSTITUTION":         {file(q("CREATE PROCEDURE p() SET sql_mode = 'NO_ENGINE_SUBSTITUTION'")), ""},
		"create with MyISAM":             {file(q("CREATE TABLE t (a INT) ENGINE=MyISAM")), "engine other than InnoDB"},
		"alter to MEMORY":                {file(q("alter table t engine memory")), "engine other than InnoDB"},
		"quoted engine":                  {file(q("ALTER TABLE t ENGINE = `MyISAM`")), "engine other than InnoDB"},
		"engine in a comment":            {file(q("CREATE TABLE t (a INT) /*!50100 ENGINE=ARCHIVE */")), "engine other than InnoDB"},
		"comment before the engine":      {file(q("ALTER TABLE t ENGINE=/* InnoDB */MyISAM")), "engine other than InnoDB"},
		"second engine":                  {file(q("ALTER TABLE t ENGINE=InnoDB, ENGINE=MyISAM")), "engine other than InnoDB"},
		"create select with MyISAM":      {file(q("BEGIN"), q("CREATE TABLE `t` (\n `a` int\n) ENGINE=MyISAM START TRANSACTION"), rows, xid), "engine other than InnoDB"},
		"compressed MyISAM":              {file(payload(innerQuery("CREATE TABLE t (a INT) ENGINE=MyISAM"))), "engine other than InnoDB"},
		"unreadable table":               {file(q("BEGIN"), rawEvent(replication.TABLE_MAP_EVENT, 101, append(make([]byte, 8), 9, 'f'), false), rows, xid), "unreadable table"},
		"create select":                  {file(q("BEGIN"), q("CREATE TABLE `t` (\n `a` int\n) START TRANSACTION"), rows, xid), ""},
		"old create select":              {file(q("CREATE TABLE t (a INT)"), rows, xid), ""},
		"compressed":                     {file(payload(innerQuery("BEGIN"), innerRows, innerXID)), ""},
		"a column called event":          {file(q("CREATE TABLE audit (event VARCHAR(20))")), ""},
		"alter a column event":           {file(q("alter table audit add event int")), ""},
		"drop event":                     {file(q("DROP EVENT e")), ""},
		"table event_log":                {file(q("CREATE VIEW v AS SELECT * FROM event_log")), ""},
		"empty":                          {file(q("BEGIN"), q("COMMIT")), "is empty"},
		"empty with XID":                 {file(q("BEGIN"), xid), "is empty"},
		"compressed empty":               {file(payload(innerQuery("BEGIN"), innerXID)), "is empty"},
		"statement format":               {file(q("BEGIN"), q("UPDATE t SET a = 1"), xid), "not in row format"},
		"statement without BEGIN":        {file(q("INSERT INTO t VALUES (1)")), "not in row format"},
		"compressed statement":           {file(payload(innerQuery("BEGIN"), innerQuery("DELETE FROM t"), innerXID)), "not in row format"},
		"INSERT_ID":                      {file(q("BEGIN"), event(replication.INTVAR_EVENT)), "not in row format"},
		"temporary table":                {file(q("CREATE TEMPORARY TABLE t (a INT)")), "not in row format"},
		"commented rows":                 {file(q("/* req=42 */ INSERT INTO t VALUES (1)")), "not in row format"},
		"DO":                             {file(q("DO f()")), "not in row format"},
		"commented DO":                   {file(q("-- x\n# y\nDO f()")), "not in row format"},
		"commented temporary table":      {file(q("/* c */ CREATE /* c */ TEMPORARY TABLE t (a INT)")), "not in row format"},
		"version comment":                {file(q("CREATE /*!50000TEMPORARY*/ TABLE t (a INT)")), "not in row format"},
		"drop temporary table":           {file(q("DROP TEMPORARY TABLE IF EXISTS t")), "not in row format"},
		"engine in version comment":      {file(q("CREATE TABLE t (a INT) /*!50000ENGINE=MyISAM*/")), "engine other than InnoDB"},
		"other SET":                      {file(q("SET GLOBAL x = 1")), "not in row format"},
		"commented DDL":                  {file(q(" /* a */ # b\n-- c\n--\n/*!50001 CREATE*/ /*!50001 VIEW v AS SELECT 1*/")), ""},
		"comment opened in a string":     {file(q("CREATE TABLE t (a INT) COMMENT='/*' ENGINE=MyISAM COMMENT='*/'")), "engine other than InnoDB"},
		"accounts":                       {file(q("SET PASSWORD FOR 'a'@'%'='x'")), ""},
		"tenant grant":                   {file(q("GRANT SELECT, CREATE TEMPORARY TABLES ON `a`.* TO `b`@`%`")), ""},
		"default role":                   {file(q("SET DEFAULT ROLE r TO a")), ""},
		"analyze":                        {file(q("ANALYZE TABLE t")), ""},
		"drop":                           {file(q("DROP TABLE `t` /* generated by server */")), ""},
		"failed statement":               {file(rawEvent(replication.QUERY_EVENT, 101, failed("DROP TABLE a, b"), false)), "ended with error 1051"},
		"compressed failed":              {file(payload(inner(replication.QUERY_EVENT, failed("DROP TABLE a, b")))), "ended with error 1051"},
		"newer version hides rows":       {file(q("/*!99999 CREATE */ INSERT INTO t VALUES (1)")), "version comment"},
		"newer version hides event":      {file(q("CREATE /*!99999 TABLE */ EVENT e ON SCHEDULE EVERY 1 DAY DO SET @a=1")), "version comment"},
		"newer version hides engine":     {file(q("CREATE TABLE t (a INT) ENGINE /*!99999 = INNODB */ = MyISAM")), "version comment"},
		"compressed newer version":       {file(payload(innerQuery("/*!99999 CREATE */ INSERT INTO t VALUES (1)"))), "version comment"},
		"six digits, newer":              {file(q("/*!100000 CREATE */ INSERT INTO t VALUES (1)")), "version comment"},
		"last supported version":         {file(q("CREATE TABLE t (a INT) /*!90700 COMMENT='x' */")), ""},
		"first newer version":            {file(q("CREATE TABLE t (a INT) /*!90701 COMMENT='x' */")), "version comment"},
		"six digits":                     {file(q("CREATE TABLE t (a INT) /*!080016 COMMENT='x' */")), ""},
		"too few digits":                 {file(q("CREATE TABLE t (a INT) /*!5000 COMMENT='x' */")), "version comment"},
		"too many digits":                {file(q("CREATE TABLE t (a INT) /*!0800160 COMMENT='x' */")), "version comment"},
		"no digits":                      {file(q("CREATE TABLE t (a INT) /*! COMMENT='x' */")), ""},
		"second comment is newer":        {file(q("/*!50001 CREATE */ /*!99999 TABLE */ EVENT e ON SCHEDULE EVERY 1 DAY DO SET @a=1")), "version comment"},
		"six digits without a space":     {file(q("CREATE TABLE t (a INT) /*!080016COMMENT='x' */")), "version comment"},
		"create from select":             {file(q("CREATE TABLE t AS SELECT * FROM u")), "table from a query"},
		"create from bare select":        {file(q("create table if not exists t (a INT, KEY (a)) ENGINE=InnoDB select a from u")), "table from a query"},
		"create from (select)":           {file(q("CREATE TABLE t (SELECT 1 AS a)")), "table from a query"},
		"create from TABLE":              {file(q("CREATE TABLE t TABLE u")), "table from a query"},
		"create from `table`":            {file(q("CREATE TABLE t TABLE`u`")), "table from a query"},
		"create from VALUES":             {file(q("CREATE TABLE t VALUES ROW(1), ROW(2)")), "table from a query"},
		"create from VALUES/**/":         {file(q("CREATE TABLE t VALUES/* LESS */ROW(1)")), "table from a query"},
		"create from WITH":               {file(q("CREATE TABLE t WITH c AS (SELECT 1 AS a) SELECT * FROM c")), "table from a query"},
		"commented create select":        {file(q("CREATE /* x */ TABLE t SELECT 1 AS a")), "table from a query"},
		"versioned create select":        {file(q("/*!50001 CREATE */ /*!50001 TABLE t */ SELECT 1 AS a")), "table from a query"},
		"line comment create select":     {file(q("CREATE -- x\n# y\nTABLE t SELECT 1 AS a")), "table from a query"},
		"compressed create select":       {file(payload(innerQuery("CREATE TABLE t SELECT 1 AS a"))), "table from a query"},
		"partitions by VALUES":           {file(q("CREATE TABLE t (a INT, `selected` INT COMMENT 'of the table') PARTITION BY LIST (a) (PARTITION p VALUES IN (1), PARTITION r VALUES\n  IN (2)) COMMENT='Order Table'")), ""},
		"partitions by range":            {file(q("CREATE TABLE t (a INT) PARTITION BY RANGE (a) (PARTITION p VALUES LESS THAN (10), PARTITION r values less than maxvalue)")), ""},
		"other definitions with a query": {file(q("CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW INSERT INTO u SELECT NEW.a")), ""},
		"add auto_increment":             {file(q("ALTER TABLE t ADD id INT AUTO_INCREMENT PRIMARY KEY")), "numbers existing rows"},
		"add auto_increment last":        {file(q("alter table t add key (id), modify id int auto_increment")), "numbers existing rows"},
		"add serial":                     {file(q("ALTER TABLE t ADD id SERIAL")), "numbers existing rows"},
		"next auto_increment":            {file(q("ALTER TABLE t AUTO_INCREMENT=5, AUTO_INCREMENT = 6")), ""},
		"create auto_increment":          {file(q("CREATE TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, n SERIAL)")), ""},
		"default CURRENT_USER":           {file(q("ALTER TABLE t ADD c VARCHAR(99) DEFAULT (CURRENT_USER)")), "depends on the session"},
		"default USER()":                 {file(q("ALTER TABLE t ADD c VARCHAR(99) DEFAULT (user ())")), "depends on the session"},
		"default SESSION_USER()":         {file(q("ALTER TABLE t ADD c VARCHAR(99) DEFAULT (SESSION_USER())")), "depends on the session"},
		"default SYSTEM_USER()":          {file(q("ALTER TABLE t ADD c VARCHAR(99) DEFAULT (SYSTEM_USER/* c */())")), "depends on the session"},
		"default CURRENT_ROLE()":         {file(q("ALTER TABLE t ADD c TEXT DEFAULT (CURRENT_ROLE())")), "depends on the session"},
		"default ROLES_GRAPHML()":        {file(q("ALTER TABLE t ADD c TEXT DEFAULT (roles_graphml())")), "depends on the session"},
		"a column called user":           {file(q("ALTER TABLE t ADD user INT, ADD `current` INT")), ""},
		"alter user":                     {file(q("ALTER USER 'a'@'%' IDENTIFIED WITH 'caching_sha2_password' AS 'x'")), ""},
		"flush privileges":               {file(q("FLUSH PRIVILEGES")), ""},
		"flush logs":                     {file(q("FLUSH LOGS")), "not one this replay knows"},
		"flush relay logs":               {file(q("flush /* c */ relay logs for channel ''")), "not one this replay knows"},
		"vertical tab in create":         {file(q("CREATE\vTABLE t SELECT 1 AS a")), "table from a query"},
		"latin1 space in create":         {file(q("CREATE\xa0TABLE t SELECT 1 AS a")), "table from a query"},
		"utf8 with the byte A0":          {file(q("CREATE TABLE `à` (`voilà` INT COMMENT 'à bientôt') ENGINE=InnoDB")), ""},
		"vertical tab first":             {file(q("\v/* c */\vCREATE TABLE t\v(a INT) ENGINE\v=\vInnoDB PARTITION BY LIST (a) (PARTITION p VALUES\vIN (1))")), ""},
		"vertical tab in version":        {file(q("CREATE TABLE t (a INT) /*!080016\vCOMMENT='x' */")), ""},
		"XA":                             {file(q("XA START X'31',X'',1"), rows, event(replication.XA_PREPARE_LOG_EVENT)), "XA transaction"},
		"XA COMMIT":                      {file(q("XA COMMIT X'31',X'',1")), "XA transaction"},
		"create event":                   {file(q("CREATE DEFINER=`root`@`localhost` EVENT e ON SCHEDULE EVERY 1 DAY DO DELETE FROM t")), "scheduled event"},
		"alter event":                    {file(q("alter event e enable")), "scheduled event"},
		"create event in a comment":      {file(q("CREATE /*!50117 DEFINER=`r`@`%`*/ /*!50106 EVENT e ON SCHEDULE EVERY 1 DAY DO SET @a=1 */")), "scheduled event"},
		"compressed create event":        {file(payload(innerQuery("CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO SET @a=1"))), "scheduled event"},
		"incomplete":                     {file(q("BEGIN"), rows), "incomplete"},
		"GTID only":                      {file(), "incomplete"},
		"more after the end":             {file(q("BEGIN"), rows, xid, rows), "after its end"},
		"LOAD DATA":                      {file(q("BEGIN"), event(replication.BEGIN_LOAD_QUERY_EVENT)), "event of type"},
		"incident":                       {file(event(replication.INCIDENT_EVENT)), "event of type"},
		"bad checksum":                   {file(badCRC), "CRC32"},
		"cut off":                        {file(q("BEGIN"), rows, xid)[:len(file(q("BEGIN"), rows, xid))-3], "cut off"},
		"payload larger than it may":     {file(oversized), "unusable fields"},
		"payload of garbage":             {file(rawEvent(replication.TRANSACTION_PAYLOAD_EVENT, 101, []byte{1, 0xff, 7}, false)), "unusable fields"},
		"short query":                    {file(rawEvent(replication.QUERY_EVENT, 101, []byte{1}, false)), "undecodable statement"},
	} {
		t.Run(name, func(t *testing.T) {
			p, err := scanFile(t, c.data)
			if c.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				if p.segments[0].end != int64(len(c.data)) || p.bytes != p.segments[0].end-p.segments[0].start || !p.serverIDs[101] {
					t.Fatalf("scanned %+v of %d bytes", p, len(c.data))
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %v, want %q", err, c.want)
			}
		})
	}
}

// TestScanDump: what the import of a mysqldump file, and statements in the form
// that SHOW CREATE gives them, leave in a binlog stays parallel.
func TestScanDump(t *testing.T) {
	for _, statement := range []string{
		"/*!40000 DROP DATABASE IF EXISTS `s`*/",
		"CREATE DATABASE /*!32312 IF NOT EXISTS*/ `s` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */ /*!80016 DEFAULT ENCRYPTION='N' */",
		"DROP TABLE IF EXISTS `p` /* generated by server */",
		"CREATE TABLE `p` (\n  `id` int NOT NULL,\n  `h` int DEFAULT NULL /*!80023 INVISIBLE */,\n  `g` point DEFAULT NULL /*!80003 SRID 4326 */,\n  PRIMARY KEY (`id`),\n  KEY `k` (`h`) /*!80000 INVISIBLE */,\n" +
			"  FULLTEXT KEY `f` (`c`) /*!50100 WITH PARSER `ngram` */ ,\n  CONSTRAINT `c1` CHECK ((`id` > 0)) /*!80016 NOT ENFORCED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*!80023 AUTOEXTEND_SIZE=4194304 */\n" +
			"/*!50100 PARTITION BY RANGE (`id`)\n(PARTITION a VALUES LESS THAN (10) ENGINE = InnoDB,\n PARTITION b VALUES LESS THAN MAXVALUE ENGINE = InnoDB) */",
		"/*!40000 ALTER TABLE `p` DISABLE KEYS */",
		"/*!40000 ALTER TABLE `p` ENABLE KEYS */",
		"/*!80002 ANALYZE TABLE `p` UPDATE HISTOGRAM ON `h` WITH 100 BUCKETS */",
		"/*!50001 DROP VIEW IF EXISTS `v`*/",
		"/*!50001 CREATE ALGORITHM=UNDEFINED */\n/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */\n/*!50001 VIEW `v` AS select `p`.`id` AS `id` from `p` */",
		"/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`localhost`*/ /*!50003 TRIGGER `tr` BEFORE INSERT ON `p` FOR EACH ROW SET NEW.h = 1 */",
		"/*!50003 DROP PROCEDURE IF EXISTS `pr` */",
		"CREATE DEFINER=`root`@`localhost` PROCEDURE `pr`()\nSELECT 1",
	} {
		if _, err := scanFile(t, file(q(statement))); err != nil {
			t.Errorf("%s: %v", statement, err)
		}
	}
}

// TestEngines: a transaction that changes an InnoDB table and a MyISAM one
// ends with an XID, so nothing in the binlog tells.
func TestEngines(t *testing.T) {
	event := func(inner bool, kind replication.EventType, body []byte) []byte {
		return rawEvent(kind, 101, body, inner)
	}
	mixed := func(inner bool) [][]byte {
		return [][]byte{event(inner, replication.QUERY_EVENT, queryBody("BEGIN")),
			event(inner, replication.TABLE_MAP_EVENT, binlogtest.TableMapBody(1, "app", "orders", 3)), event(inner, replication.WRITE_ROWS_EVENTv2, make([]byte, 20)),
			event(inner, replication.TABLE_MAP_EVENT, binlogtest.TableMapBody(2, "app", "Flat", 3)), event(inner, replication.WRITE_ROWS_EVENTv2, make([]byte, 20)),
			event(inner, replication.XID_EVENT, make([]byte, 8))}
	}
	flat, elsewhere := tableEngine{"app", "flat", "MyISAM"}, tableEngine{"other", "flat", "MyISAM"}
	for name, c := range map[string]struct {
		data   []byte
		others []tableEngine
		want   string
	}{
		"only InnoDB":               {file(mixed(false)...), nil, ""},
		"a table the plan leaves":   {file(mixed(false)...), []tableEngine{elsewhere}, ""},
		"mixed":                     {file(mixed(false)...), []tableEngine{elsewhere, flat}, "app.flat, which has MyISAM"},
		"mixed, compressed":         {file(event(false, replication.TRANSACTION_PAYLOAD_EVENT, payloadBody(t, mixed(true)...))), []tableEngine{flat}, "app.flat, which has MyISAM"},
		"no engine":                 {file(mixed(false)...), []tableEngine{{"app", "orders", ""}}, "app.orders, which has an unknown engine"},
		"rename without others":     {file(q("RENAME TABLE app.a TO app.b")), nil, ""},
		"rename":                    {file(q("RENAME TABLE app.a TO app.b")), []tableEngine{elsewhere}, "renames, copies"},
		"rename with ALTER":         {file(q("ALTER TABLE app.a RENAME app.b")), []tableEngine{elsewhere}, "renames, copies"},
		"like":                      {file(q("CREATE TABLE app.a LIKE other.flat")), []tableEngine{elsewhere}, "renames, copies"},
		"alter":                     {file(q("ALTER TABLE a ADD b INT")), []tableEngine{elsewhere}, "alters"},
		"alter without others":      {file(q("ALTER TABLE a ADD b INT")), nil, ""},
		"truncate":                  {file(q("TRUNCATE a")), []tableEngine{elsewhere}, "alters"},
		"optimize":                  {file(q("OPTIMIZE LOCAL TABLE a")), []tableEngine{elsewhere}, "alters"},
		"drop":                      {file(q("DROP TABLE IF EXISTS a")), []tableEngine{elsewhere}, "alters"},
		"drop tables":               {file(q("DROP TABLES a, b")), []tableEngine{elsewhere}, "alters"},
		"drop with a comment":       {file(q("/*!40000 DROP */ /* x */ TABLE a")), []tableEngine{elsewhere}, "alters"},
		"drop database":             {file(q("DROP DATABASE a")), []tableEngine{elsewhere}, "alters"},
		"create index":              {file(q("CREATE UNIQUE INDEX i ON a (b)")), []tableEngine{elsewhere}, "alters"},
		"drop index":                {file(q("DROP INDEX i ON a")), []tableEngine{elsewhere}, "alters"},
		"drop view":                 {file(q("DROP VIEW v")), []tableEngine{elsewhere}, ""},
		"alter user":                {file(q("ALTER USER 'a' ACCOUNT LOCK")), []tableEngine{elsewhere}, ""},
		"create table":              {file(q("CREATE TABLE a (b INT)")), []tableEngine{elsewhere}, ""},
		"like in a compressed file": {file(event(false, replication.TRANSACTION_PAYLOAD_EVENT, payloadBody(t, event(true, replication.QUERY_EVENT, queryBody("CREATE TABLE a LIKE b"))))), []tableEngine{elsewhere}, "renames, copies"},
	} {
		t.Run(name, func(t *testing.T) {
			p, err := scanFile(t, c.data)
			if err != nil {
				t.Fatalf("the scan alone refuses it: %v", err)
			}
			err = p.checkEngines(c.others)
			if (err == nil) != (c.want == "") || err != nil && !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %v, want %q", err, c.want)
			}
		})
	}
}

func TestScanPlan(t *testing.T) {
	one := binlogtest.File{ServerID: 101, Txns: append(rowTxns(sidA, 1, 4, 101, 100), rowTxns(sidB, 1, 2, 202, 3<<20)...)}.MustBytes()
	two := binlogtest.File{ServerID: 202, Previous: sidA + ":1-4", Txns: rowTxns(sidA, 5, 6, 101, 100)}.MustBytes()
	p := scanned(t, sidA+":2", one, two)
	if p.transactions != 7 || len(p.segments) != 2 || p.segments[1].end >= int64(len(two)) {
		t.Fatalf("plan %+v", p)
	}
	if len(p.sizes) != 2 || p.size(4) <= 3<<20 || p.size(1) != smallTransaction {
		t.Fatalf("sizes %v", p.sizes)
	}
	// The two large transactions follow each other.
	if want := p.size(4) + p.size(5); p.bound != want {
		t.Fatalf("bound %d, want %d", p.bound, want)
	}
	if !p.serverIDs[101] || !p.serverIDs[202] || p.largest <= 3<<20 {
		t.Fatalf("server ids %v, largest %d", p.serverIDs, p.largest)
	}
	id, err := freeServerID(map[uint32]bool{4294967294: true}, []uint32{4294967293, 101})
	if err != nil || id != 4294967292 {
		t.Fatalf("free server id %d, %v", id, err)
	}
}

func TestLoadPlanRefuses(t *testing.T) {
	data := binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 4, 101, 100)}.MustBytes()
	for name, change := range map[string]func(c *pitrplan.Coverage){
		"another version":    func(c *pitrplan.Coverage) { c.Version = 3 },
		"a refusal":          func(c *pitrplan.Coverage) { c.RefusalReason = "no" },
		"a path outside":     func(c *pitrplan.Coverage) { c.Files[0].Path = "../x" },
		"a missing file":     func(c *pitrplan.Coverage) { c.Segments[0].File = 1 },
		"a wrong count":      func(c *pitrplan.Coverage) { c.Segments[0].Transactions = 3 },
		"a repeated segment": func(c *pitrplan.Coverage) { c.Segments = append(c.Segments, c.Segments[0]) },
		"another total":      func(c *pitrplan.Coverage) { c.Replay = sidA + ":1-3" },
		"no segments":        func(c *pitrplan.Coverage) { c.Segments, c.Replay, c.ReplayedTransactionCount = nil, "", 0 },
	} {
		t.Run(name, func(t *testing.T) {
			file, dir := stage(t, "", data)
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var c pitrplan.Coverage
			if err := json.Unmarshal(raw, &c); err != nil {
				t.Fatal(err)
			}
			change(&c)
			if raw, err = json.Marshal(c); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, raw, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := loadPlan(file, dir); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	// The plan does not fit the file.
	for name, change := range map[string]func(s *segment){
		"a transaction that is not there": func(s *segment) { s.gtids, s.transactions = pitrplan.MustParseSet(sidA+":1-5"), 5 },
		"a start inside an event":         func(s *segment) { s.start++ },
		"a start at another transaction":  func(s *segment) { s.gtids, s.transactions = pitrplan.MustParseSet(sidA+":2-4"), 3 },
	} {
		p, err := loadPlan(stage(t, "", data))
		if err != nil {
			t.Fatal(err)
		}
		change(&p.segments[0])
		if err := p.scan(context.Background(), 1<<20); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestDecodeGTIDSet(t *testing.T) {
	uuidA := []byte{0xaa, 0xaa, 0xaa, 0xaa, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}
	u64 := func(vs ...uint64) (b []byte) {
		for _, v := range vs {
			b = binary.LittleEndian.AppendUint64(b, v)
		}
		return b
	}
	plain := append(append(u64(1), uuidA...), u64(2, 1, 4, 7, 8)...)
	tagged := append(append([]byte{1, 1, 0, 0, 0, 0, 0, 1}, uuidA...), append([]byte{3 << 1, 'o', 'p', 's'}, u64(1, 5, 7)...)...)
	for _, c := range []struct {
		data []byte
		want string
	}{{u64(0), ""}, {plain, sidA + ":1-3:7"}, {tagged, sidA + ":ops:5-6"}, {bytes.Replace(tagged, []byte("ops"), []byte("OpS"), 1), sidA + ":ops:5-6"}} {
		got, err := decodeGTIDSet(c.data)
		if err != nil || !got.Equal(pitrplan.MustParseSet(c.want)) {
			t.Errorf("%x: %v, %v, want %s", c.data, got, err, c.want)
		}
	}
	for _, valid := range [][]byte{plain, tagged} {
		for n := range valid {
			if _, err := decodeGTIDSet(valid[:n]); err == nil {
				t.Errorf("%d of %d bytes were accepted", n, len(valid))
			}
		}
		if _, err := decodeGTIDSet(append(valid, 0)); err == nil {
			t.Error("a byte too many was accepted")
		}
	}
	unknown := bytes.Clone(tagged)
	unknown[0] = 2
	if _, err := decodeGTIDSet(unknown); err == nil || !strings.Contains(err.Error(), "format 2") {
		t.Errorf("an unknown format: %v", err)
	}
	huge := append(append(u64(1), uuidA...), u64(1<<62)...)
	if _, err := decodeGTIDSet(huge); err == nil {
		t.Error("2^62 intervals were accepted")
	}
}
