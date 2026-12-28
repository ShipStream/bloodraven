package controller

import (
	"cmp"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// pythonSettingsRun runs restore.py's main() against one modelled server:
// its settings, its start time and its GTID set are shared by every session, and
// log records the order of what changes or proves something. PITR=0 loads
// the dump only. HOOKS (Python) may change the model before main() runs.
const pythonSettingsRun = pythonSettingsRunModel + pythonSettingsRunMain

const pythonSettingsRunModel = `
import mysqlsh
PITR = os.environ.get('PITR', '1') == '1'
d, cov = base_plan()
if not PITR:
    for k in [k for k in os.environ if k.startswith('BLOODRAVEN_PITR_')]: del os.environ[k]
` + pythonFakeReplay + `
MIB = 1048576
class Server:
    vars = {'sync_binlog': 1, 'innodb_flush_log_at_trx_commit': 1, 'innodb_redo_log_capacity': 100 * MIB, 'local_infile': 1}
    now = 5000   # the server's clock
    boot = 1000
    tick = 5000  # the script's monotonic clock
    redo = 'ON'
    schemas = []
    uuid = TARGET
    refuse = {}   # SQL prefix -> how many more times it fails (-1: always)
    ignore = set()  # settings whose SET changes nothing
    opened = 0
    open_fails = set()  # the numbers of the sessions that cannot be opened
    on_sql = None
    stalls = 0  # how many more boot samples take 3 s between their two reads
S = Server
log = []
class ServerSession(Session):
    def run_sql(self, sql, args=None):
        for prefix, left in S.refuse.items():
            if sql.startswith(prefix) and left != 0:
                S.refuse[prefix] = left - 1
                raise RuntimeError('Access denied: ' + prefix)
        if S.on_sql: S.on_sql(sql)
        m = re.match(r'^SELECT @@GLOBAL\.(\w+)$', sql)
        if m: return Result(S.vars[m.group(1)])
        m = re.match(r'^SET GLOBAL (\w+)=(\w+)$', sql)
        if m and m.group(1) == 'local_infile':
            return Result(None)
        if m:
            log.append(m.group(1) + '=' + m.group(2))
            if m.group(1) not in S.ignore:
                S.vars[m.group(1)] = 100 * MIB if m.group(2) == 'DEFAULT' else int(m.group(2))
            return Result(None)
        if sql.startswith('FLUSH '):
            log.append(sql)
            return Result(None)
        if sql == 'SELECT @@server_uuid, UNIX_TIMESTAMP()':
            log.append('boot')
            if S.stalls:
                S.stalls -= 1; S.now += 3; S.tick += 3
            r = Result(None)
            r.fetch_one = lambda: (S.uuid, S.now)
            return r
        if sql == 'SHOW DATABASES':
            r = Result(None)
            r.fetch_all = lambda: [(x,) for x in ['mysql', 'sys', 'information_schema', 'performance_schema'] + S.schemas]
            return r
        m = re.match(r"^SHOW GLOBAL STATUS LIKE '(\w+)'$", sql)
        if m:
            value = {'Uptime': None if S.boot is None else S.now - S.boot, 'Innodb_redo_log_enabled': S.redo}[m.group(1)]
            r = Result(None)
            r.fetch_one = lambda: None if value is None else (m.group(1), str(value))
            return r
        m = re.match(r'^ALTER INSTANCE (ENABLE|DISABLE) INNODB REDO_LOG$', sql)
        if m:
            log.append('redo ' + m.group(1))
            if 'redo' not in S.ignore: S.redo = 'ON' if m.group(1) == 'ENABLE' else 'OFF'
            return Result(None)
        self.executed = S.executed
        return super().run_sql(sql, args)
S.executed = ''
class Shell:
    def connect(self, conn): pass
    def open_session(self, conn):
        S.opened += 1
        if S.opened in S.open_fails: raise RuntimeError('cannot connect')
        return ServerSession()
class Util:
    def load_dump(self, url, opts):
        log.append('load@%d%s' % (S.vars['innodb_redo_log_capacity'] // MIB, ' without redo' if S.redo == 'OFF' else ''))
        if os.environ.get('LOAD_FAILS'): raise RuntimeError('load failed')
        S.executed = cov['baseline']
mysqlsh.globals = types.SimpleNamespace(shell=Shell(), session=ServerSession(), util=Util())
g['_resolve_mysqlbinlog'] = lambda: '/usr/bin/mysqlbinlog'
g['_target_coordinates'] = lambda s: (S.executed, 'mysql-bin.000001', 4)
orig_run, orig_r6 = g['_run_pitr_segments'], g['_verify_pitr_result']
def run(*a):
    log.append('replay@%d/%d' % (S.vars['sync_binlog'], S.vars['innodb_flush_log_at_trx_commit']))
    orig_run(*a)
    S.executed = cov['lineage']
    S.now += 600; S.tick += 600
g['_run_pitr_segments'] = run
g['time'].monotonic = lambda: S.tick
def sleep(s): S.now += s; S.tick += s
g['time'].sleep = sleep
g['_verify_pitr_result'] = lambda *a: (log.append('R6'), orig_r6(*a))[1]
orig_verdict = g['_write_pitr_verdict']
g['_write_pitr_verdict'] = lambda *a: (log.append('verdict'), orig_verdict(*a))
`

const pythonSettingsRunMain = `
os.environ.update({'BLOODRAVEN_MYSQL_HOST': 'db:3306', 'BLOODRAVEN_INPUT_URL': 'src/nightly', 'MYSQL_USER': 'root', 'MYSQL_PASSWORD': 'pw'})
exec(os.environ.get('HOOKS', ''))
try:
    job['main']()
finally:
    print('LOG=' + ' | '.join(log))
    print('REDO=%s' % S.redo)
    print('VARS=%d/%d/%d' % (S.vars['sync_binlog'], S.vars['innodb_flush_log_at_trx_commit'], S.vars['innodb_redo_log_capacity'] // MIB))
`

const (
	flushEngine = "FLUSH NO_WRITE_TO_BINLOG ENGINE LOGS"
	flushBinlog = "FLUSH NO_WRITE_TO_BINLOG BINARY LOGS"
	settingsAll = `{"v":1,"relaxReplaySync":true,"redoCapacityBytes":4294967296,"disableRedoLog":false,"configured":{"sync_binlog":"1","innodb_flush_log_at_trx_commit":"1","innodb_redo_log_capacity":"DEFAULT"}}`
)

func settingsLog(steps ...string) string { return "LOG=" + strings.Join(steps, " | ") + "\n" }

func TestRestoreScriptSettings(t *testing.T) {
	const (
		redoOnly = `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":4294967296,"disableRedoLog":false,"configured":{"sync_binlog":"1","innodb_flush_log_at_trx_commit":"2","innodb_redo_log_capacity":"DEFAULT"}}`
		syncOnly = `{"v":1,"relaxReplaySync":true,"redoCapacityBytes":0,"disableRedoLog":false,"configured":{"sync_binlog":"1","innodb_flush_log_at_trx_commit":"2","innodb_redo_log_capacity":"DEFAULT"}}`
		noRedo   = `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":0,"disableRedoLog":true,"configured":{"sync_binlog":"1","innodb_flush_log_at_trx_commit":"1","innodb_redo_log_capacity":"DEFAULT"}}`
	)
	for _, tc := range []struct {
		name, settings, hooks string
		dumpOnly, loadFails   bool
		segmentFails          bool
		log                   string // the exact order of changes and proofs
		vars                  string // sync_binlog/flush/redo MiB left behind
		term                  string // the failure's termination message; "" = success
		out                   string
		redo                  string // the redo log left behind; "" = ON
		redoLeft              bool   // the redo log is left raised: nothing may claim otherwise
	}{
		{name: "without a document nothing changes", log: settingsLog("load@100", "replay@1/1", "R6", "verdict"), vars: "1/1/100"},
		{name: "replay and load tuned, all put back before the proof", settings: settingsAll,
			log: settingsLog("innodb_redo_log_capacity=4294967296", "load@4096", "boot", flushEngine, flushBinlog, "sync_binlog=0", "innodb_flush_log_at_trx_commit=2",
				"replay@0/2", "sync_binlog=1", "innodb_flush_log_at_trx_commit=1", "innodb_redo_log_capacity=DEFAULT", flushEngine, flushBinlog, "R6", "boot", "verdict"),
			vars: "1/1/100"},
		{name: "a flush setting of 2 is left alone", settings: syncOnly, hooks: `S.vars['innodb_flush_log_at_trx_commit']=2`,
			log:  settingsLog("load@100", "boot", flushEngine, flushBinlog, "sync_binlog=0", "replay@0/2", "sync_binlog=1", flushEngine, flushBinlog, "R6", "boot", "verdict"),
			vars: "1/2/100"},
		{name: "nothing to replay relaxes nothing", settings: syncOnly,
			hooks: `S.vars['innodb_flush_log_at_trx_commit']=2; cov['lineage']=cov['baseline']; cov['replay']=''; cov['segments']=[]; cov['replayedTransactionCount']=0; write_coverage(d, cov)`,
			log:   settingsLog("load@100", "replay@1/2", "R6", "verdict"), vars: "1/2/100"},
		{name: "load only", settings: redoOnly, dumpOnly: true,
			log: settingsLog("innodb_redo_log_capacity=4294967296", "load@4096", "innodb_redo_log_capacity=DEFAULT"), vars: "1/1/100"},
		{name: "a larger redo log is kept", settings: redoOnly, dumpOnly: true, hooks: `S.vars['innodb_redo_log_capacity']=8192*MIB`,
			log: settingsLog("load@8192"), vars: "1/1/8192"},
		{name: "what a killed attempt left is not taken for the configuration", settings: settingsAll,
			hooks: `S.vars.update({'sync_binlog': 0, 'innodb_flush_log_at_trx_commit': 2, 'innodb_redo_log_capacity': 4096*MIB})`,
			log: settingsLog("load@4096", "boot", flushEngine, flushBinlog, "sync_binlog=0", "replay@0/2", "sync_binlog=1", "innodb_flush_log_at_trx_commit=1",
				"innodb_redo_log_capacity=DEFAULT", flushEngine, flushBinlog, "R6", "boot", "verdict"),
			vars: "1/1/100"},
		{name: "a refused raise is a warning", settings: redoOnly, dumpOnly: true, hooks: `S.refuse['SET GLOBAL innodb_redo_log_capacity']=-1`,
			log: settingsLog("load@100"), vars: "1/1/100", out: "BLOODRAVEN_RESTORE_SETTINGS_WARNING: cannot raise the redo log capacity"},
		{name: "a refused relax is a warning", settings: syncOnly, hooks: `S.refuse['SET GLOBAL sync_binlog']=1; S.vars['innodb_flush_log_at_trx_commit']=2`,
			log: settingsLog("load@100", "boot", flushEngine, flushBinlog, "replay@1/2", flushEngine, flushBinlog, "R6", "boot", "verdict"), vars: "1/2/100",
			out: "BLOODRAVEN_RESTORE_SETTINGS_WARNING: cannot relax commit syncing"},
		{name: "no flush privilege: replayed with full syncing", settings: syncOnly, hooks: `S.refuse['FLUSH']=-1; S.vars['innodb_flush_log_at_trx_commit']=2`,
			log: settingsLog("load@100", "boot", "replay@1/2", "R6", "verdict"), vars: "1/2/100", out: "cannot prove a relaxed replay"},
		{name: "no start time: replayed with full syncing", settings: syncOnly, hooks: `S.boot=None; S.vars['innodb_flush_log_at_trx_commit']=2`,
			log: settingsLog("load@100", "boot", "replay@1/2", "R6", "verdict"), vars: "1/2/100", out: "cannot prove a relaxed replay"},
		{name: "a restart during the replay fails", settings: settingsAll, hooks: `S.on_sql = lambda sql: setattr(S, 'boot', 1003) if sql == 'SET GLOBAL sync_binlog=1' else None`,
			log: settingsLog("innodb_redo_log_capacity=4294967296", "load@4096", "boot", flushEngine, flushBinlog, "sync_binlog=0", "innodb_flush_log_at_trx_commit=2",
				"replay@0/2", "sync_binlog=1", "innodb_flush_log_at_trx_commit=1", "innodb_redo_log_capacity=DEFAULT", flushEngine, flushBinlog, "R6", "boot"),
			vars: "1/1/100", term: "BLOODRAVEN_PITR_FAILED: the server restarted during the replay"},
		{name: "another server fails", settings: syncOnly, hooks: `S.on_sql = lambda sql: setattr(S, 'uuid', A) if sql == 'SET GLOBAL sync_binlog=1' else None; S.vars['innodb_flush_log_at_trx_commit']=2`,
			log:  settingsLog("load@100", "boot", flushEngine, flushBinlog, "sync_binlog=0", "replay@0/2", "sync_binlog=1", flushEngine, flushBinlog, "R6", "boot"),
			vars: "1/2/100", term: "BLOODRAVEN_PITR_FAILED: the server restarted during the replay"},
		{name: "clock rounding is no restart", settings: syncOnly, hooks: `S.on_sql = lambda sql: setattr(S, 'boot', 1002) if sql == 'SET GLOBAL sync_binlog=1' else None; S.vars['innodb_flush_log_at_trx_commit']=2`,
			log:  settingsLog("load@100", "boot", flushEngine, flushBinlog, "sync_binlog=0", "replay@0/2", "sync_binlog=1", flushEngine, flushBinlog, "R6", "boot", "verdict"),
			vars: "1/2/100"},
		{name: "a restart a clock step hides fails", settings: syncOnly, hooks: `S.vars['innodb_flush_log_at_trx_commit']=2
def on_sql(sql):
    if sql == 'SET GLOBAL sync_binlog=1': S.now, S.boot = 1008, 1001
S.on_sql = on_sql`,
			vars: "1/2/100", term: "BLOODRAVEN_PITR_FAILED: the server restarted during the replay"},
		{name: "clocks that run at slightly different speeds are no restart", settings: syncOnly, hooks: `S.vars['innodb_flush_log_at_trx_commit']=2
def on_sql(sql):
    if sql == 'SET GLOBAL sync_binlog=1': S.tick += 36000 + 18; S.now += 36000
S.on_sql = on_sql`, vars: "1/2/100"},
		{name: "a server that just started is not relaxed", settings: syncOnly, hooks: `S.boot = S.now - 2; S.vars['innodb_flush_log_at_trx_commit']=2`,
			log: settingsLog("load@100", "boot", "replay@1/2", "R6", "verdict"), vars: "1/2/100", out: "cannot prove a relaxed replay"},
		{name: "a slow sample before the replay is repeated", settings: syncOnly, hooks: `S.stalls=1; S.vars['innodb_flush_log_at_trx_commit']=2`,
			log: settingsLog("load@100", "boot", "boot", flushEngine, flushBinlog, "sync_binlog=0", "replay@0/2", "sync_binlog=1", flushEngine, flushBinlog, "R6", "boot", "verdict"), vars: "1/2/100"},
		{name: "samples that stay slow: replayed with full syncing", settings: syncOnly, hooks: `S.stalls=-1; S.vars['innodb_flush_log_at_trx_commit']=2`,
			vars: "1/2/100", out: "cannot prove a relaxed replay; replaying with the configured commit syncing: reading them took 3.0s"},
		{name: "a slow last sample is repeated", settings: syncOnly, hooks: `S.vars['innodb_flush_log_at_trx_commit']=2
def on_sql(sql):
    if sql == 'SET GLOBAL sync_binlog=1': S.stalls = 3
S.on_sql = on_sql`,
			log: settingsLog("load@100", "boot", flushEngine, flushBinlog, "sync_binlog=0", "replay@0/2", "sync_binlog=1", flushEngine, flushBinlog, "R6", "boot", "boot", "boot", "boot", "verdict"), vars: "1/2/100"},
		{name: "last samples that stay slow fail", settings: syncOnly, hooks: `S.vars['innodb_flush_log_at_trx_commit']=2
def on_sql(sql):
    if sql == 'SET GLOBAL sync_binlog=1': S.stalls = -1
S.on_sql = on_sql`,
			vars: "1/2/100", term: "BLOODRAVEN_PITR_FAILED: cannot prove that the server did not restart during the replay: reading them took 3.0s"},
		{name: "a session lost at the last sample is replaced", settings: syncOnly, hooks: `S.vars['innodb_flush_log_at_trx_commit']=2
def on_sql(sql):
    if sql == 'SET GLOBAL sync_binlog=1': S.refuse["SHOW GLOBAL STATUS LIKE 'Uptime'"] = 1; S.open_fails = {S.opened + 1}
S.on_sql = on_sql`,
			vars: "1/2/100"},
		{name: "a restart behind a slow last sample fails", settings: syncOnly, hooks: `S.vars['innodb_flush_log_at_trx_commit']=2
def on_sql(sql):
    if sql == 'SET GLOBAL sync_binlog=1': S.stalls, S.boot = 1, S.now
S.on_sql = on_sql`,
			vars: "1/2/100", term: "BLOODRAVEN_PITR_FAILED: the server restarted during the replay"},
		{name: "a failed barrier fails", settings: syncOnly, hooks: `S.vars['innodb_flush_log_at_trx_commit']=2
def on_sql(sql):
    if sql == 'SET GLOBAL sync_binlog=1': S.refuse['FLUSH']=-1
S.on_sql = on_sql`,
			log: settingsLog("load@100", "boot", flushEngine, flushBinlog, "sync_binlog=0", "replay@0/2", "sync_binlog=1"), vars: "1/2/100",
			term: "BLOODRAVEN_PITR_FAILED: cannot flush the replayed transactions"},
		{name: "a setting that does not come back fails, the others are still put back", settings: settingsAll, hooks: `S.on_sql = lambda sql: S.ignore.add('sync_binlog') if sql == 'SET GLOBAL sync_binlog=1' else None`,
			vars: "0/1/100", term: "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK_FAILED: sync_binlog reads 0 after it was set to 1"},
		{name: "a redo log that stays raised is a warning", settings: redoOnly, dumpOnly: true, hooks: `S.on_sql = lambda sql: S.ignore.add('innodb_redo_log_capacity') if 'DEFAULT' in sql else None`,
			vars: "1/1/4096", redoLeft: true, out: "BLOODRAVEN_RESTORE_SETTINGS_WARNING: cannot put the redo log capacity back; the operator does: innodb_redo_log_capacity reads 4294967296"},
		{name: "a redo log that stays raised does not fail a proven replay", settings: settingsAll, hooks: `S.refuse['SET GLOBAL innodb_redo_log_capacity=DEFAULT']=-1`,
			log: settingsLog("innodb_redo_log_capacity=4294967296", "load@4096", "boot", flushEngine, flushBinlog, "sync_binlog=0", "innodb_flush_log_at_trx_commit=2",
				"replay@0/2", "sync_binlog=1", "innodb_flush_log_at_trx_commit=1", flushEngine, flushBinlog, "R6", "boot", "verdict"),
			vars: "1/1/4096", redoLeft: true, out: "cannot put the redo log capacity back"},
		{name: "a raise a killed attempt left is not claimed to be put back", settings: redoOnly, dumpOnly: true,
			hooks: `S.vars['innodb_redo_log_capacity']=4096*MIB; S.ignore.add('innodb_redo_log_capacity')`,
			vars:  "1/1/4096", redoLeft: true, out: "cannot put the redo log capacity back; the operator does: innodb_redo_log_capacity reads 4294967296"},
		{name: "a capacity somebody else set during the load is kept", settings: redoOnly, dumpOnly: true,
			hooks: `S.on_sql = lambda sql: S.vars.update({'innodb_redo_log_capacity': 8192*MIB}) if S.executed else None`,
			log:   settingsLog("innodb_redo_log_capacity=4294967296", "load@4096"), vars: "1/1/8192"},
		{name: "a redo log put back at the second try", settings: redoOnly, dumpOnly: true, hooks: `S.refuse['SET GLOBAL innodb_redo_log_capacity=DEFAULT']=1`,
			log: settingsLog("innodb_redo_log_capacity=4294967296", "load@4096", "innodb_redo_log_capacity=DEFAULT"), vars: "1/1/100", out: "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK\n"},
		{name: "no session for the redo log alone is a warning", settings: redoOnly, dumpOnly: true, hooks: `S.open_fails={1, 2}`,
			vars: "1/1/4096", redoLeft: true, out: "cannot put the redo log capacity back; the operator does: cannot connect"},
		{name: "a flush setting that does not come back fails, the redo log is still put back", settings: settingsAll, hooks: `S.refuse['SET GLOBAL innodb_flush_log_at_trx_commit=1']=-1`,
			vars: "1/2/100", term: "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK_FAILED: Access denied: SET GLOBAL innodb_flush_log_at_trx_commit=1"},
		{name: "sync settings that cannot be read back fail", settings: settingsAll, hooks: `S.on_sql = lambda sql: S.refuse.update({'SELECT @@GLOBAL.sync_binlog': -1}) if sql == 'SET GLOBAL sync_binlog=1' else None`,
			vars: "1/1/100", term: "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK_FAILED: Access denied: SELECT @@GLOBAL.sync_binlog"},
		{name: "a failed load puts the redo log back", settings: redoOnly, dumpOnly: true, loadFails: true,
			log: settingsLog("innodb_redo_log_capacity=4294967296", "load@4096", "innodb_redo_log_capacity=DEFAULT"), vars: "1/1/100", term: "-"},
		{name: "a failed load that cannot put it back keeps its own reason", settings: redoOnly, dumpOnly: true, loadFails: true, hooks: `S.open_fails={1}`,
			vars: "1/1/4096", term: "-", out: "the operator does"},
		{name: "load without redo: back on before the baseline proof and the replay", settings: strings.Replace(settingsAll, `"disableRedoLog":false`, `"disableRedoLog":true`, 1),
			log: settingsLog("innodb_redo_log_capacity=4294967296", "redo DISABLE", "load@4096 without redo", "redo ENABLE", "boot", flushEngine, flushBinlog, "sync_binlog=0",
				"innodb_flush_log_at_trx_commit=2", "replay@0/2", "sync_binlog=1", "innodb_flush_log_at_trx_commit=1", "innodb_redo_log_capacity=DEFAULT", flushEngine, flushBinlog, "R6", "boot", "verdict"),
			vars: "1/1/100"},
		{name: "a refused disable loads with redo", settings: noRedo, dumpOnly: true, hooks: `S.refuse['ALTER INSTANCE DISABLE']=-1`,
			log: settingsLog("load@100"), vars: "1/1/100", out: "BLOODRAVEN_RESTORE_SETTINGS_WARNING: cannot turn the InnoDB redo log off for the load: Access denied"},
		{name: "a disable that failed after it took effect is undone", settings: noRedo, dumpOnly: true,
			hooks: `S.on_sql = lambda sql: (setattr(S, 'redo', 'OFF'), S.refuse.update({'ALTER INSTANCE DISABLE': 1})) if sql == 'SHOW DATABASES' else None
S.refuse['ALTER INSTANCE DISABLE']=0`,
			log: settingsLog("load@100 without redo", "redo ENABLE"), vars: "1/1/100", out: "cannot turn the InnoDB redo log off"},
		{name: "a server that does not report its redo log keeps it", settings: noRedo, dumpOnly: true, hooks: `S.redo=None`,
			log: settingsLog("load@100"), vars: "1/1/100", redo: "None", out: "does not report whether"},
		{name: "a server with schemas keeps its redo log", settings: noRedo, dumpOnly: true, hooks: `S.schemas=['orders']`,
			log: settingsLog("load@100"), vars: "1/1/100", out: "BLOODRAVEN_RESTORE_REDO_LOG_KEPT schemas=1"},
		{name: "a killed attempt left it off on a server with schemas", settings: noRedo, dumpOnly: true, hooks: `S.schemas=['orders']; S.redo='OFF'`,
			log: settingsLog("redo ENABLE", "load@100"), vars: "1/1/100"},
		{name: "a redo log that stays off on a server with schemas fails before the load", settings: noRedo, dumpOnly: true,
			hooks: `S.schemas=['orders']; S.redo='OFF'; S.refuse['ALTER INSTANCE ENABLE']=-1`,
			log:   settingsLog(), vars: "1/1/100", redo: "OFF", term: "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK_FAILED: cannot turn the InnoDB redo log back on: Access denied"},
		{name: "a killed attempt left it off on an empty server", settings: noRedo, dumpOnly: true, hooks: `S.redo='OFF'`,
			log: settingsLog("redo DISABLE", "load@100 without redo", "redo ENABLE"), vars: "1/1/100"},
		{name: "a refused enable fails before the replay", settings: strings.Replace(settingsAll, `"disableRedoLog":false`, `"disableRedoLog":true`, 1), hooks: `S.refuse['ALTER INSTANCE ENABLE']=-1`,
			log:  settingsLog("innodb_redo_log_capacity=4294967296", "redo DISABLE", "load@4096 without redo", "innodb_redo_log_capacity=DEFAULT"),
			vars: "1/1/100", redo: "OFF", term: "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK_FAILED: cannot turn the InnoDB redo log back on: Access denied"},
		{name: "a redo log that reads off after the enable fails", settings: noRedo, dumpOnly: true, hooks: `S.on_sql = lambda sql: S.ignore.add('redo') if 'ENABLE' in sql else None`,
			vars: "1/1/100", redo: "OFF", term: "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK_FAILED: cannot turn the InnoDB redo log back on: the InnoDB redo log is still disabled"},
		{name: "a failed load turns it back on", settings: noRedo, dumpOnly: true, loadFails: true,
			log: settingsLog("redo DISABLE", "load@100 without redo", "redo ENABLE"), vars: "1/1/100", term: "-", out: "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK\n"},
		{name: "a load whose server died says what that means", settings: noRedo, dumpOnly: true, loadFails: true, hooks: `S.open_fails={1}`,
			log: settingsLog("redo DISABLE", "load@100 without redo"), vars: "1/1/100", redo: "OFF", term: "-", out: "BLOODRAVEN_RESTORE_REDO_LOG_LEFT_DISABLED: "},
		{name: "a failed replay puts everything back", settings: settingsAll, segmentFails: true,
			log: settingsLog("innodb_redo_log_capacity=4294967296", "load@4096", "boot", flushEngine, flushBinlog, "sync_binlog=0", "innodb_flush_log_at_trx_commit=2",
				"replay@0/2", "sync_binlog=1", "innodb_flush_log_at_trx_commit=1", "innodb_redo_log_capacity=DEFAULT"),
			vars: "1/1/100", term: "BLOODRAVEN_PITR_FAILED: mysqlbinlog exit=1 segment=0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict := filepath.Join(t.TempDir(), "verdict")
			env := map[string]string{"HOOKS": tc.hooks, "BLOODRAVEN_PITR_VERDICT_PATH": verdict}
			if tc.settings != "" {
				env["BLOODRAVEN_RESTORE_SETTINGS"] = tc.settings
			}
			if tc.dumpOnly {
				env["PITR"] = "0"
			}
			if tc.loadFails {
				env["LOAD_FAILS"] = "1"
			}
			if tc.segmentFails {
				env["FAIL_SEGMENT"] = "0"
			}
			out, term, err := runPITRScript(t, pythonSettingsRun, env)
			if (err != nil) != (tc.term != "") || (tc.term != "-" && !strings.HasPrefix(term, tc.term)) || targetRemedy.MatchString(term) || targetRemedy.MatchString(out) {
				t.Fatalf("err=%v term=%q, want %q: %s", err, term, tc.term, out)
			}
			if tc.log != "" && !strings.Contains(out, tc.log) {
				t.Errorf("order:\n%s\nwant %s", out, tc.log)
			}
			if !strings.Contains(out, "VARS="+tc.vars+"\n") {
				t.Errorf("left behind, want %s:\n%s", tc.vars, out)
			}
			if !strings.Contains(out, tc.out) {
				t.Errorf("want %q in %s", tc.out, out)
			}
			if (tc.redoLeft || strings.Contains(term, "PUT_BACK_FAILED")) && strings.Contains(out, "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK\n") {
				t.Errorf("claimed to have put back a setting that is left: %s", out)
			}
			_, statErr := os.Stat(verdict)
			if wantVerdict := tc.term == "" && !tc.dumpOnly; wantVerdict != (statErr == nil) {
				t.Errorf("verdict written=%t, want %t", statErr == nil, wantVerdict)
			}
			if redo := cmp.Or(tc.redo, "ON"); !strings.Contains(out, "REDO="+redo+"\n") {
				t.Errorf("the redo log was left other than %s: %s", redo, out)
			}
			if tc.term != "" && strings.Contains(out, "BLOODRAVEN_RESTORE_COMPLETE") {
				t.Errorf("a failed restore reported completion: %s", out)
			}
		})
	}
}

// A document the script does not understand fails the restore before it
// connects to the target.
func TestRestoreScriptSettingsRefusesMalformed(t *testing.T) {
	valid := settingsAll
	for name, doc := range map[string]string{
		"empty":                   ``,
		"not JSON":                `{`,
		"not an object":           `[]`,
		"unknown version":         strings.Replace(valid, `"v":1`, `"v":2`, 1),
		"boolean version":         strings.Replace(valid, `"v":1`, `"v":true`, 1),
		"unknown field":           strings.Replace(valid, `"v":1`, `"v":1,"redo":true`, 1),
		"missing field":           strings.Replace(valid, `"relaxReplaySync":true,`, ``, 1),
		"relax not a boolean":     strings.Replace(valid, `"relaxReplaySync":true`, `"relaxReplaySync":1`, 1),
		"redo log not a boolean":  strings.Replace(valid, `"disableRedoLog":false`, `"disableRedoLog":null`, 1),
		"redo log missing":        strings.Replace(valid, `"disableRedoLog":false,`, ``, 1),
		"negative capacity":       strings.Replace(valid, `4294967296`, `-1`, 1),
		"capacity not an integer": strings.Replace(valid, `4294967296`, `4.5`, 1),
		"configured missing one":  strings.Replace(valid, `"sync_binlog":"1",`, ``, 1),
		"configured not a string": strings.Replace(valid, `"sync_binlog":"1"`, `"sync_binlog":1`, 1),
		"sync default":            strings.Replace(valid, `"sync_binlog":"1"`, `"sync_binlog":"DEFAULT"`, 1),
		"flush out of range":      strings.Replace(valid, `"innodb_flush_log_at_trx_commit":"1"`, `"innodb_flush_log_at_trx_commit":"3"`, 1),
		"SQL in a value":          strings.Replace(valid, `"DEFAULT"`, `"1; DROP TABLE x"`, 1),
		"line feed in a value":    strings.Replace(valid, `"DEFAULT"`, `"DEFAULT\n"`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			body := `
class Shell:
    def connect(self, conn): print('CONNECTED')
import mysqlsh
mysqlsh.globals = types.SimpleNamespace(shell=Shell())
job['main']()
`
			out, term, err := runPITRScript(t, body, map[string]string{"BLOODRAVEN_RESTORE_SETTINGS": doc, "BLOODRAVEN_MYSQL_HOST": "db", "BLOODRAVEN_INPUT_URL": "x", "MYSQL_USER": "root"})
			if err == nil || !strings.HasPrefix(term, "BLOODRAVEN_RESTORE_SETTINGS_INVALID: ") || strings.Contains(out, "CONNECTED") {
				t.Fatalf("err=%v term=%q out=%s", err, term, out)
			}
		})
	}
}

// Turning the redo log off is refused for a restore into a live server,
// before the script connects.
func TestRestoreScriptSettingsRefusesRedoOffInPlace(t *testing.T) {
	for _, env := range []string{"BLOODRAVEN_DROP_ALL_USER_SCHEMAS", "BLOODRAVEN_DROP_SCHEMAS"} {
		_, term, err := runPITRScript(t, `job['_restore_settings']()`, map[string]string{env: "1",
			"BLOODRAVEN_RESTORE_SETTINGS": strings.Replace(settingsAll, `"disableRedoLog":false`, `"disableRedoLog":true`, 1)})
		if err == nil || !strings.HasPrefix(term, "BLOODRAVEN_RESTORE_SETTINGS_INVALID: disableRedoLog is only for a new server") {
			t.Errorf("%s: err=%v term=%q", env, err, term)
		}
	}
}

// A replay client that reconnected would skip what a restarted server lost.
func TestRestoreScriptReplayClientNeverReconnects(t *testing.T) {
	out, _, err := runPITRScript(t, `print('CMD=' + ' '.join(job['_mysql_replay_command']('db', 3306, 'root')))`, nil)
	if err != nil || !strings.Contains(out, "CMD=mysql --binary-mode --skip-reconnect -h db") {
		t.Fatalf("%v %s", err, out)
	}
}
