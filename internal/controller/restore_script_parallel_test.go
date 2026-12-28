package controller

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// pythonParallelRun is pythonSettingsRun with a target that can have
// replication channels, and with a real child process as pitr-replay: a bash
// script that runs TOOL_DO. The files the script writes in $STATE are the
// target's: "channel" exists while the target has the channel bloodraven_pitr,
// "executed" replaces its gtid_executed.
const pythonParallelRun = `
import subprocess
REAL_POPEN = subprocess.Popen
STATE = os.environ['STATE']
` + pythonSettingsRunModel + `
os.environ.update(LINEAGE=cov['lineage'], BASELINE=cov['baseline'])
S.channels = ['']
FAKE_POPEN = g['subprocess'].Popen
def popen(cmd, **kw):
    if cmd[0] != os.environ['BLOODRAVEN_PITR_REPLAY_TOOL']: return FAKE_POPEN(cmd, **kw)
    log.append('tool@%d/%d' % (S.vars['sync_binlog'], S.vars['innodb_flush_log_at_trx_commit']))
    return REAL_POPEN(cmd, **kw)
g['subprocess'].Popen = popen
# Sessions of the model name themselves; from then on they are all on one server.
g['setUUID'] = lambda uuid: setattr(ServerSession, 'uuid', property(lambda s: uuid, lambda s, v: None))
model_sql = ServerSession.run_sql
def run_sql(self, sql, args=None):
    if os.path.exists(STATE + '/executed'): S.executed = open(STATE + '/executed').read()
    if sql not in ('SHOW REPLICA STATUS', "RESET REPLICA ALL FOR CHANNEL 'bloodraven_pitr'"): return model_sql(self, sql, args)
    for prefix, left in S.refuse.items():
        if sql.startswith(prefix) and left != 0:
            S.refuse[prefix] = left - 1
            raise RuntimeError('Access denied: ' + prefix)
    if sql.startswith('RESET'): raise RuntimeError("MySQL Error (3074): Replica channel 'bloodraven_pitr' does not exist.")
    names = S.channels + (['bloodraven_pitr'] if os.path.exists(STATE + '/channel') else [])
    r = Result(None)
    r.get_column_names = lambda: ['Replica_IO_State', 'Source_Host', 'Channel_Name']
    r.fetch_all = lambda: [('', 'db-b', n) for n in names]
    return r
ServerSession.run_sql = run_sql
` + pythonSettingsRunMain

const parallelTool = `#!/usr/bin/env bash
printf '%s\n' "$@" > "$STATE/argv"
while [ $# -gt 0 ]; do [ "$1" = --base-gtids ] && cp "$2" "$STATE/base"; shift; done
printf '%s/%s' "$MYSQL_USER" "$MYSQL_PWD" > "$STATE/creds"
eval "$TOOL_DO"
`

const toolReplays = `printf %s "$LINEAGE" > $STATE/executed; echo 'BLOODRAVEN_PITR_PARALLEL_DONE' >&2`

func runParallelScript(t *testing.T, toolDo string, env map[string]string) (out, term, state string, err error) {
	t.Helper()
	state = t.TempDir()
	tool := filepath.Join(t.TempDir(), "bloodraven")
	if err := os.WriteFile(tool, []byte(parallelTool), 0o755); err != nil {
		t.Fatal(err)
	}
	all := map[string]string{
		"STATE": state, "TOOL_DO": toolDo, "BLOODRAVEN_PITR_VERDICT_PATH": filepath.Join(state, "verdict"),
		"BLOODRAVEN_PITR_REPLAY_MODE": "parallel", "BLOODRAVEN_PITR_REPLAY_TOOL": tool, "POD_IP": "fd00::7",
		"BLOODRAVEN_PITR_REPLAY_PORT": "3307", "BLOODRAVEN_PITR_RELAY_BUDGET": "268435456", "BLOODRAVEN_PITR_AVOID_SERVER_IDS": "101,102",
	}
	maps.Copy(all, env)
	out, term, err = runPITRScript(t, pythonParallelRun, all)
	return out, term, state, err
}

func TestRestoreScriptParallelReplay(t *testing.T) {
	const (
		untilReplay = "innodb_redo_log_capacity=4294967296 | load@4096 | boot | " + flushEngine + " | " + flushBinlog + " | sync_binlog=0 | innodb_flush_log_at_trx_commit=2 | tool@0/2"
		putBack     = "sync_binlog=1 | innodb_flush_log_at_trx_commit=1 | innodb_redo_log_capacity=DEFAULT"
		proof       = flushEngine + " | " + flushBinlog + " | R6 | boot | verdict"
		leftAlone   = "BLOODRAVEN_RESTORE_SETTINGS_WARNING: the configured settings are left for the operator to put back: the replication channel bloodraven_pitr is not confirmed gone"
		failed      = "BLOODRAVEN_PITR_FAILED: "
		named       = "os.environ['BLOODRAVEN_RESTORE_TARGET_SERVER_UUID'] = TARGET\nrun = g['_run_replay_tool']\ndef then(*a):\n    r = run(*a)\n    after()\n    return r\ng['_run_replay_tool'] = then\n"
		swapped     = named + "after = lambda: g['setUUID'](A)"
		other       = "BLOODRAVEN_RESTORE_TARGET_REPLACED: the target is the server aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa, not eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee, which this Job was created for; what pitr-replay (exit="
	)
	for _, tc := range []struct {
		name, tool, hooks string
		env               map[string]string
		noSettings        bool
		log               string // the exact order of changes and proofs
		vars              string // sync_binlog/flush/redo MiB left behind
		term              string // the failure's termination message; "" = success
		out               string
		toolMustNotRun    bool
		onlyLog           bool // an empty log means that nothing was changed
	}{
		{name: "replayed", tool: toolReplays, log: untilReplay + " | " + putBack + " | " + proof, vars: "1/1/100"},
		{name: "without a settings document the boot is proven all the same", tool: toolReplays, noSettings: true,
			log: "load@100 | boot | tool@1/1 | R6 | boot | verdict", vars: "1/1/100"},
		{name: "a restart during it fails without a settings document", tool: toolReplays, noSettings: true, hooks: "g['_verify_pitr_result'] = lambda *a: (setattr(S, 'boot', S.now), orig_r6(*a))[1]",
			vars: "1/1/100", term: failed + "the server restarted during the replay"},
		{name: "a refused flush does not stop it", tool: toolReplays, hooks: "S.refuse['FLUSH']=-1",
			log: "innodb_redo_log_capacity=4294967296 | load@4096 | boot | boot | tool@1/1 | innodb_redo_log_capacity=DEFAULT | R6 | boot | verdict", vars: "1/1/100"},
		{name: "a target without any channel", tool: toolReplays, hooks: "S.channels = []", vars: "1/1/100"},

		{name: "unsupported: serial", tool: "echo 'BLOODRAVEN_PITR_SERIAL reason=\"XA\"' >&2; exit 3",
			log: untilReplay + " | replay@0/2 | " + putBack + " | " + proof, vars: "1/1/100", out: `BLOODRAVEN_PITR_SERIAL reason="XA"`},
		{name: "unsupported, but the channel is there", tool: "touch $STATE/channel; exit 3",
			log: untilReplay, vars: "0/2/4096", term: failed + "pitr-replay exit=3, but its replication channel bloodraven_pitr is still there", out: leftAlone},
		{name: "unsupported, but gtid_executed grew", tool: toolReplays + "; exit 3",
			log: untilReplay + " | " + putBack, vars: "1/1/100", term: failed + "pitr-replay exit=3, but gtid_executed is "},
		{name: "unsupported, but gtid_executed shrank", tool: "printf '' > $STATE/executed; exit 3",
			log: untilReplay + " | " + putBack, vars: "1/1/100", term: failed + "pitr-replay exit=3, but gtid_executed is "},
		{name: "unsupported, but the channels cannot be read", tool: "exit 3", hooks: "S.on_sql = lambda sql: S.refuse.update({'SHOW REPLICA': -1}) if 'sync_binlog=0' in sql else None",
			log: untilReplay, vars: "0/2/4096", term: failed + "pitr-replay exit=3, but cannot confirm that its replication channel bloodraven_pitr is gone (Access denied", out: leftAlone},
		{name: "unsupported, but no session", tool: "exit 3", hooks: "S.on_sql = lambda sql: setattr(S, 'open_fails', {S.opened + 1}) if 'sync_binlog=0' in sql else None",
			log: untilReplay, vars: "0/2/4096", term: failed + "pitr-replay exit=3, but cannot confirm that its replication channel bloodraven_pitr is gone (cannot connect)", out: leftAlone},

		{name: "replayed, but the channel is there", tool: toolReplays + "; touch $STATE/channel",
			log: untilReplay, vars: "0/2/4096", term: failed + "pitr-replay exit=0, but its replication channel bloodraven_pitr is still there", out: leftAlone},
		{name: "exit 0 with a transaction missing is found by R6", tool: "true", vars: "1/1/100", term: "PITRReplayMismatch: R6: "},
		{name: "failed, channel gone", tool: "echo 'error 1062' >&2; exit 4",
			log: untilReplay + " | " + putBack, vars: "1/1/100", term: failed + "pitr-replay exit=4: error 1062"},
		{name: "failed, channel said to be gone but there", tool: "touch $STATE/channel; exit 4",
			log: untilReplay, vars: "0/2/4096", term: failed + "pitr-replay exit=4, but its replication channel bloodraven_pitr is still there", out: leftAlone},
		{name: "failed, channel unknown", tool: "echo boom >&2; exit 1",
			log: untilReplay, vars: "0/2/4096", term: failed + "pitr-replay exit=1; the operator removes its replication channel bloodraven_pitr: boom", out: leftAlone},
		{name: "killed", tool: "kill -KILL $$",
			log: untilReplay, vars: "0/2/4096", term: failed + "pitr-replay exit=-9; the operator removes", out: leftAlone},

		// Such a server has no replay channel and can hold any GTIDs.
		{name: "replayed, and another server answers", tool: toolReplays, hooks: swapped,
			log: untilReplay, vars: "0/2/4096", term: other + "0) left on that server is not known", out: leftAlone},
		{name: "unsupported, and another server answers", tool: "exit 3", hooks: swapped,
			log: untilReplay, vars: "0/2/4096", term: other + "3) left", out: leftAlone},
		{name: "failed, and another server answers", tool: "exit 4", hooks: swapped,
			log: untilReplay, vars: "0/2/4096", term: other + "4) left", out: leftAlone},
		{name: "replayed, and the server does not say which it is", tool: toolReplays, hooks: named + "after = lambda: S.refuse.update({'SELECT @@server_uuid': 1})",
			log: untilReplay, vars: "0/2/4096", term: "BLOODRAVEN_RESTORE_TARGET_REPLACED: cannot confirm that the target is the server eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee", out: leftAlone},
		{name: "replayed, and the same server answers", tool: toolReplays, hooks: named + "after = lambda: None",
			log: untilReplay + " | " + putBack + " | " + proof, vars: "1/1/100"},

		{name: "SIGTERM reaches the tool", tool: "trap 'echo removed >&2; exit 4' TERM; kill -TERM $PPID; while :; do sleep 0.05; done",
			log: untilReplay + " | " + putBack, vars: "1/1/100", term: failed + "pitr-replay exit=4 after SIGTERM: removed"},
		{name: "SIGTERM is no reason for serial", tool: "trap 'exit 3' TERM; kill -TERM $PPID; while :; do sleep 0.05; done",
			log: untilReplay + " | " + putBack, vars: "1/1/100", term: failed + "pitr-replay exit=3 after SIGTERM"},

		{name: "the group asks for serial", env: map[string]string{"BLOODRAVEN_PITR_REPLAY_MODE": "serial", "BLOODRAVEN_PITR_REPLAY_TOOL": "x"},
			vars: "1/1/100", out: `BLOODRAVEN_PITR_SERIAL reason="the replay mode is serial"`, toolMustNotRun: true},
		{name: "no mode is serial", env: map[string]string{"BLOODRAVEN_PITR_REPLAY_MODE": ""}, hooks: "S.refuse['SHOW REPLICA']=-1", vars: "1/1/100", toolMustNotRun: true},
		{name: "nothing to replay", hooks: "cov['lineage']=cov['baseline']; cov['replay']=''; cov['segments']=[]; cov['replayedTransactionCount']=0; write_coverage(d, cov)",
			log: "innodb_redo_log_capacity=4294967296 | load@4096 | replay@1/1 | innodb_redo_log_capacity=DEFAULT | R6 | verdict", vars: "1/1/100", toolMustNotRun: true},
		{name: "no boot sample: serial", hooks: "S.boot = S.now - 1", vars: "1/1/100", toolMustNotRun: true,
			out: `BLOODRAVEN_PITR_SERIAL reason="cannot prove that the server does not restart during the replay"`},
		{name: "a setting is missing: serial", env: map[string]string{"POD_IP": ""}, vars: "1/1/100", toolMustNotRun: true, out: `BLOODRAVEN_PITR_SERIAL reason="POD_IP is not set"`},
		{name: "the tool cannot be started: serial", env: map[string]string{"BLOODRAVEN_PITR_REPLAY_TOOL": "/nonexistent/bloodraven"},
			log: untilReplay + " | replay@0/2 | " + putBack + " | " + proof, vars: "1/1/100", toolMustNotRun: true, out: `BLOODRAVEN_PITR_SERIAL reason="cannot start pitr-replay: `},
		{name: "unreadable channels fail before the load", hooks: "S.refuse['SHOW REPLICA']=1", vars: "1/1/100", toolMustNotRun: true, onlyLog: true,
			term: failed + "cannot read the target's replication channels, which needs REPLICATION CLIENT; nothing was loaded: Access denied"},
		{name: "an account that could not remove the channel: serial", hooks: "S.refuse['RESET REPLICA']=1", vars: "1/1/100", toolMustNotRun: true,
			out: `BLOODRAVEN_PITR_SERIAL reason="this account cannot remove a replication channel: Access denied`},
		{name: "a channel from before fails before the load", hooks: "open(STATE + '/channel', 'w').close()",
			vars: "1/1/100", toolMustNotRun: true, onlyLog: true, term: failed + "the target has the replication channel bloodraven_pitr of an earlier restore; nothing was loaded"},
		{name: "a channel that has already filled the target is named first", hooks: "open(STATE + '/channel', 'w').close(); open(STATE + '/executed', 'w').write(cov['lineage'])",
			vars: "1/1/100", toolMustNotRun: true, onlyLog: true, term: failed + "the target has the replication channel bloodraven_pitr of an earlier restore; nothing was loaded"},
		{name: "a channel from before fails a serial restore too", hooks: "open(STATE + '/channel', 'w').close()", env: map[string]string{"BLOODRAVEN_PITR_REPLAY_MODE": "serial"},
			vars: "1/1/100", toolMustNotRun: true, onlyLog: true, term: failed + "the target has the replication channel"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{"HOOKS": tc.hooks}
			if !tc.noSettings {
				env["BLOODRAVEN_RESTORE_SETTINGS"] = settingsAll
			}
			maps.Copy(env, tc.env)
			out, term, state, err := runParallelScript(t, tc.tool, env)
			if (err != nil) != (tc.term != "") || !strings.HasPrefix(term, tc.term) || targetRemedy.MatchString(term) {
				t.Fatalf("err=%v term=%q, want %q: %s", err, term, tc.term, out)
			}
			if (tc.log != "" || tc.onlyLog) && !strings.Contains(out, "LOG="+tc.log+"\n") {
				t.Errorf("order:\n%s\nwant %s", out, tc.log)
			}
			if !strings.Contains(out, "VARS="+tc.vars+"\n") {
				t.Errorf("left behind, want %s:\n%s", tc.vars, out)
			}
			if !strings.Contains(out, tc.out) {
				t.Errorf("want %q in %s", tc.out, out)
			}
			if _, err := os.Stat(filepath.Join(state, "argv")); (err != nil) != tc.toolMustNotRun {
				t.Errorf("tool ran=%t, want %t", err == nil, !tc.toolMustNotRun)
			}
			if _, err := os.Stat(filepath.Join(state, "verdict")); (err == nil) != (tc.term == "") {
				t.Errorf("verdict written=%t", err == nil)
			}
			if tc.vars == "0/2/4096" && strings.Contains(out, "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK\n") {
				t.Errorf("claimed to have put back what is left: %s", out)
			}
		})
	}
}

// BLOODRAVEN_RESTORE_TARGET_SERVER_UUID names the server the operator created
// the Job for. A restore that reaches another one, before the load or after
// it, stops there.
func TestRestoreScriptTargetServer(t *testing.T) {
	const (
		name     = "os.environ['BLOODRAVEN_RESTORE_TARGET_SERVER_UUID'] = TARGET.upper(); "
		replaced = "load = mysqlsh.globals.util.load_dump\ndef other(*a):\n    load(*a)\n    g['setUUID'](A)\nmysqlsh.globals.util.load_dump = other\n"
		other    = "BLOODRAVEN_RESTORE_TARGET_REPLACED: the target is the server aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa, not eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee, which this Job was created for; "
		unread   = "BLOODRAVEN_RESTORE_TARGET_REPLACED: cannot confirm that the target is the server eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"
	)
	for _, tc := range []struct {
		name, hooks, term string
		log               string // "-" = nothing was changed
		env               map[string]string
		noReplay          bool
	}{
		{name: "the same server", hooks: name},
		{name: "the same server, without a replay", hooks: name, noReplay: true},
		{name: "another server before the load", hooks: name + "g['setUUID'](A)", term: other + "nothing was loaded", log: "-"},
		{name: "another server without a replay", hooks: name + "g['setUUID'](A)", noReplay: true, term: other + "nothing was loaded", log: "-"},
		{name: "the server is asked before its channels", hooks: name + "g['setUUID'](A); open(STATE + '/channel', 'w').close()", term: other, log: "-"},
		{name: "it does not say", hooks: name + "S.refuse['SELECT @@server_uuid'] = 1", term: unread, log: "-"},
		{name: "another server after the load", hooks: name + "\n" + replaced, term: other + "nothing was replayed", log: "load@100"},
		{name: "another server after the load, serial", hooks: name + "\n" + replaced, env: map[string]string{"BLOODRAVEN_PITR_REPLAY_MODE": "serial"}, term: other + "nothing was replayed", log: "load@100"},
		// What the restore changed was on the other server.
		{name: "another server after the load, settings", hooks: name + "\n" + replaced, env: map[string]string{"BLOODRAVEN_RESTORE_SETTINGS": settingsAll},
			term: other + "nothing was replayed", log: "innodb_redo_log_capacity=4294967296 | load@4096"},
		{name: "another server after the load, settings, without a replay", hooks: name + "\n" + replaced, env: map[string]string{"BLOODRAVEN_RESTORE_SETTINGS": settingsAll},
			noReplay: true, log: "innodb_redo_log_capacity=4294967296 | load@4096"},
		{name: "another server after the load without the redo log", hooks: name + "\n" + replaced,
			env:  map[string]string{"BLOODRAVEN_RESTORE_SETTINGS": strings.Replace(settingsAll, `"disableRedoLog":false`, `"disableRedoLog":true`, 1)},
			term: "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK_FAILED: cannot turn the InnoDB redo log back on: the target is the server ", log: "innodb_redo_log_capacity=4294967296 | redo DISABLE | load@4096 without redo"},
		{name: "another server after a serial replay", hooks: name + "\nserial = g['_run_pitr_segments']\ndef swapped(*a):\n    serial(*a)\n    g['setUUID'](A)\ng['_run_pitr_segments'] = swapped",
			env:  map[string]string{"BLOODRAVEN_RESTORE_SETTINGS": settingsAll, "BLOODRAVEN_PITR_REPLAY_MODE": "serial"},
			term: other + "what was replayed is not proven", log: "innodb_redo_log_capacity=4294967296 | load@4096 | boot | " + flushEngine + " | " + flushBinlog + " | sync_binlog=0 | innodb_flush_log_at_trx_commit=2 | replay@0/2"},
		{name: "an operator that names none", hooks: "g['setUUID']('99999999-9999-9999-9999-999999999999')"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{"HOOKS": tc.hooks}
			maps.Copy(env, tc.env)
			if tc.noReplay { // the operator then sets no replay mode either
				env["HOOKS"], env["BLOODRAVEN_PITR_REPLAY_MODE"] = "del os.environ['BLOODRAVEN_PITR_MODE']; "+tc.hooks, ""
			}
			out, term, _, err := runParallelScript(t, toolReplays, env)
			if (err != nil) != (tc.term != "") || !strings.HasPrefix(term, tc.term) || targetRemedy.MatchString(term) {
				t.Fatalf("err=%v term=%q, want %q: %s", err, term, tc.term, out)
			}
			if tc.log != "" && !strings.Contains(out, "LOG="+strings.TrimPrefix(tc.log, "-")+"\n") {
				t.Errorf("want LOG=%s:\n%s", tc.log, out)
			}
		})
	}
}

// The command line is the contract with `bloodraven pitr-replay`.
func TestRestoreScriptParallelCommand(t *testing.T) {
	ca := writeTestCA(t)
	for _, tc := range []struct {
		name string
		env  map[string]string
		tls  string
	}{
		{name: "without TLS"},
		{name: "with TLS", env: map[string]string{"BLOODRAVEN_TLS": "1", "BLOODRAVEN_TLS_CA_FILE": ca, "BLOODRAVEN_PITR_REPLAY_SOURCE_CA": "/etc/mysql/tls/ca.crt",
			"BLOODRAVEN_PITR_REPLAY_TLS_CERT": "/etc/mysql/tls/tls.crt", "BLOODRAVEN_PITR_REPLAY_TLS_KEY": "/etc/mysql/tls/tls.key"},
			tls: "\n--target-ca\n" + ca + "\n--source-ca\n/etc/mysql/tls/ca.crt\n--tls-cert\n/etc/mysql/tls/tls.crt\n--tls-key\n/etc/mysql/tls/tls.key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{"HOOKS": "print('DIR=' + d); print('BASE=' + cov['baseline'])"}
			maps.Copy(env, tc.env)
			out, term, state, err := runParallelScript(t, toolReplays, env)
			if err != nil {
				t.Fatalf("%v term=%q %s", err, term, out)
			}
			_, rest, _ := strings.Cut(out, "DIR=")
			dir, _, _ := strings.Cut(rest, "\n")
			read := func(name string) string {
				b, err := os.ReadFile(filepath.Join(state, name))
				if err != nil {
					t.Fatal(err)
				}
				return string(b)
			}
			got := strings.TrimSpace(read("argv"))
			before, after, _ := strings.Cut(got, "\n--base-gtids\n")
			_, after, _ = strings.Cut(after, "\n") // the temporary file
			want := "pitr-replay\n--coverage\n" + dir + "/coverage.json\n--dir\n" + dir +
				"\n--target-host\ndb\n--target-port\n3306\n--advertise-host\nfd00::7\n--listen-port\n3307\n--server-uuid\neeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"
			if before != want || after != "--relay-budget\n268435456\n--avoid-server-ids\n101,102"+tc.tls {
				t.Errorf("command line:\n%s", got)
			}
			if base := read("base"); base == "" || !strings.Contains(out, "BASE="+base+"\n") {
				t.Errorf("--base-gtids holds %q: %s", base, out)
			}
			if creds := read("creds"); creds != "root/pw" || slices.Contains(strings.Split(got, "\n"), "pw") {
				t.Errorf("credentials %q, command line %s", creds, got)
			}
		})
	}
}
