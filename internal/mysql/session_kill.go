package mysql

import (
	"context"
	"fmt"
)

// appSessionListQuery lists the sessions KillAppSessions ends: every
// session but its own, the server's daemons and replication workers
// ('system user', the event scheduler, Daemon) and replication dumps to
// replicas.
const appSessionListQuery = `SELECT id FROM information_schema.processlist
	WHERE id != CONNECTION_ID()
	AND user NOT IN ('system user', 'event_scheduler')
	AND command NOT IN ('Daemon', 'Binlog Dump', 'Binlog Dump GTID')`

// killAppSessions lists the application sessions and kills them on the
// same connection r: the list is read and its rows closed first, so the
// KILLs run on the connection that listed them. With a pinned connection
// every KILL reaches the server whose sessions were listed, never a server
// the address reaches after a reconnect. It returns how many KILLs the
// server accepted; a KILL of a session that ended in between is skipped.
func killAppSessions(ctx context.Context, r sqlRunner) (int, error) {
	rows, err := r.QueryContext(ctx, appSessionListQuery)
	if err != nil {
		return 0, fmt.Errorf("list app sessions: %w", err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			continue
		}
		ids = append(ids, id)
	}
	listErr := rows.Err()
	if err := rows.Close(); err != nil && listErr == nil {
		listErr = err
	}
	if listErr != nil {
		return 0, fmt.Errorf("list app sessions: %w", listErr)
	}
	killed := 0
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return killed, err
		}
		if _, err := r.ExecContext(ctx, fmt.Sprintf("KILL %d", id)); err != nil {
			continue
		}
		killed++
	}
	return killed, nil
}

// KillAppSessions ends the application sessions of the server the session
// is pinned to, listing and killing them on its connection.
func (s *connSession) KillAppSessions(ctx context.Context) (int, error) {
	return killAppSessions(ctx, s.conn)
}

// KillAppSessions sends the kill through the Checker: its KillAppSessions
// when it has one, KillAppConnections otherwise. Neither is pinned to one
// server.
func (s checkerSession) KillAppSessions(ctx context.Context) (int, error) {
	if k, ok := s.c.(AppSessionKiller); ok {
		return k.KillAppSessions(ctx)
	}
	return s.c.KillAppConnections(ctx)
}
