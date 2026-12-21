package controller

// mysqlPreStopScript is the mysql container's preStop hook: a fence, and
// nothing else. It sets super_read_only so a deleted pod takes no writes
// while kubelet stops it, and always exits 0, because kubelet sends
// SIGTERM after it whatever it returns and mysqld then closes its
// listeners.
//
// Every step is bounded, so a mysqld that cannot be fenced does not hold
// the pod's termination for the grace period:
//   - timeout -s KILL 15 bounds the whole client (coreutils timeout is in
//     the default MySQL image; TestRestartCostNative pins it). An image
//     without timeout still runs the fence, with the bounds below, and the
//     grace period stays the last bound: a plain "timeout ... mysql" would
//     exit 127 there and the || true would skip the fence;
//   - --connect-timeout=5 bounds a mysqld that accepts but never completes
//     the handshake (a SIGSTOPped one);
//   - lock_wait_timeout = 5 bounds a fence queued behind a table lock or a
//     master key rotation, as the operator's own fence does
//     (raiseFollowerFence).
//
// It does not pre-flush dirty pages: a preStop that waited would keep a
// deleted primary reachable and fenced (NoPrimary instead of a failover)
// and saves no time over mysqld's own shutdown flush. A planned roll
// pre-flushes from the ordered update instead (updater_preflush.go).
//
// MYSQL_PWD keeps the password off argv, so it does not show in
// /proc/<pid>/cmdline where anything sharing the pod's PID namespace could
// read it; `mysql --help` warns against the -p"$..." form (AUDIT M1).
//
// The text is not hashed by content: deploymentPodRenderVersion covers a
// change to it.
const mysqlPreStopScript = `T=; command -v timeout >/dev/null 2>&1 && T="timeout -s KILL 15"; ` +
	`MYSQL_PWD="$(cat /etc/mysql/creds/operator/password)" $T mysql --connect-timeout=5 ` +
	`-u "$(cat /etc/mysql/creds/operator/username)" ` +
	`-e 'SET SESSION lock_wait_timeout = 5; SET GLOBAL super_read_only = ON' >/dev/null 2>&1 || true`

// mysqlPreStopCommand is the mysql container's preStop exec command.
func mysqlPreStopCommand() []string {
	return []string{"sh", "-c", mysqlPreStopScript}
}
