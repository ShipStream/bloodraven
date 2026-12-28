package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// ReplayChannelName is the replication channel through which a restore Job
// replays archived binary logs into the server it loads. It is no replica of
// anything: a restore creates it, and it is gone before the restore succeeds.
const ReplayChannelName = "bloodraven_pitr"

// ErrReplayChannelBusy means a session on the server still runs a statement
// that changes the replay channel. The server goes on with a statement whose
// client gave up, so what it leaves behind is not known until it ends.
var ErrReplayChannelBusy = errors.New("another session is still changing the replay channel " + ReplayChannelName)

// ErrReplayChannelPresent refuses START REPLICA and CHANGE REPLICATION SOURCE
// on a server that has the replay channel: without a channel name, a START
// lets a replay go on that nothing watches.
var ErrReplayChannelPresent = errors.New("the server has the replay channel " + ReplayChannelName + ", which a START REPLICA would start too; " +
	"it has to be removed first (" + RemoveReplayChannelStatements + ")")

// ErrReplayChannelOtherServer means that the connection which was to remove
// the replay channel reached another server than the restore loaded. Nothing
// was changed there.
var ErrReplayChannelOtherServer = errors.New("the address now reaches another server than the restore loaded")

// RemoveReplayChannelStatements is how an administrator removes the channel.
const RemoveReplayChannelStatements = stopReplayChannelStatement + "; " + resetReplayChannelStatement

// ReplayChannelKeeper removes a replay channel that a restore Job left. A Job
// killed part-way does not, and the server goes on applying what its relay
// log holds. The production checker implements it.
type ReplayChannelKeeper interface {
	// ReplayChannelPresent is the function of that name, asked of the server
	// with serverUUID only (ErrReplayChannelOtherServer); "" is any. It
	// returns ErrReplayChannelBusy while a session changes the channel,
	// because the answer would not last.
	ReplayChannelPresent(ctx context.Context, serverUUID string) (bool, error)
	// RemoveReplayChannel is the function of that name, on the server with
	// serverUUID only (ErrReplayChannelOtherServer); "" is any. It can take
	// more than a minute, so ctx is the only bound.
	RemoveReplayChannel(ctx context.Context, serverUUID string) error
}

// ReplicationChannelsReader is ShowReplicaStatus that also reports whether
// the same answer lists the replay channel. The production checker
// and its pinned session implement it.
type ReplicationChannelsReader interface {
	ShowReplicationChannels(ctx context.Context) (own *ReplicaStatus, replay bool, err error)
}

var (
	_ ReplayChannelKeeper       = (*checker)(nil)
	_ ReplicationChannelsReader = (*checker)(nil)
	_ ReplicationChannelsReader = (*connSession)(nil)
)

const (
	replayChannelBusyQuery = "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID() " +
		"AND REGEXP_LIKE(INFO, '^[[:space:]]*(START|STOP|RESET|CHANGE)[[:space:]]+(REPLICA|REPLICATION)[[:space:]].*" + ReplayChannelName + "', 'in')"
	stopReplayChannelStatement  = "STOP REPLICA FOR CHANNEL '" + ReplayChannelName + "'"
	replayChannelStatusQuery    = "SHOW REPLICA STATUS FOR CHANNEL '" + ReplayChannelName + "'"
	resetReplayChannelStatement = "RESET REPLICA ALL FOR CHANNEL '" + ReplayChannelName + "'"

	// noSuchChannelCode is ER_REPLICA_CHANNEL_DOES_NOT_EXIST.
	noSuchChannelCode = 3074
)

// ReplayChannelPresent reports whether the server has the replay channel,
// running or not. Without an error, false means that it is absent.
func ReplayChannelPresent(ctx context.Context, q RowsQuerier) (bool, error) {
	_, replay, err := replicationChannels(ctx, q)
	return replay, err
}

// RemoveReplayChannel stops the replay channel, removes it with its relay
// logs, and reads its absence back. A server without the channel is left
// alone. It returns ErrReplayChannelBusy, and sends nothing, while another
// session changes the channel.
//
// STOP REPLICA waits for the rest of a transaction that the relay log holds
// only in part, for a minute, so conn must have no shorter read deadline. The
// server goes on with the statement when ctx ends.
func RemoveReplayChannel(ctx context.Context, conn *sql.Conn) error {
	present, err := settledReplayChannelPresent(ctx, conn)
	if err != nil || !present {
		return err
	}
	for _, stmt := range []string{stopReplayChannelStatement, resetReplayChannelStatement} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			// Somebody else removed it. The read below decides.
			if noSuchChannel(err) {
				break
			}
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	if present, err = ReplayChannelPresent(ctx, conn); err != nil {
		return fmt.Errorf("read back that the replay channel is gone: %w", err)
	}
	if present {
		return fmt.Errorf("the replay channel %s is still there after %s", ReplayChannelName, resetReplayChannelStatement)
	}
	return nil
}

// settledReplayChannelPresent is ReplayChannelPresent once no session changes
// the channel.
func settledReplayChannelPresent(ctx context.Context, r sqlRunner) (bool, error) {
	// Before the channel is looked for: a statement that ends in between has
	// taken effect by then.
	var busy int
	if err := r.QueryRowContext(ctx, replayChannelBusyQuery).Scan(&busy); err != nil {
		return false, fmt.Errorf("list the sessions changing the replay channel: %w", err)
	}
	if busy > 0 {
		return false, ErrReplayChannelBusy
	}
	return ReplayChannelPresent(ctx, r)
}

func (m *checker) ReplayChannelPresent(ctx context.Context, serverUUID string) (present bool, err error) {
	err = onServer(ctx, m.db, serverUUID, func(conn *sql.Conn) error {
		present, err = settledReplayChannelPresent(ctx, conn)
		return err
	})
	return present, err
}

// RemoveReplayChannel runs on the clone pool, which has no read deadline.
func (m *checker) RemoveReplayChannel(ctx context.Context, serverUUID string) error {
	return onServer(ctx, m.cloneDB, serverUUID, func(conn *sql.Conn) error {
		return RemoveReplayChannel(ctx, conn)
	})
}

// onServer runs f on one connection of db, once that connection has named the
// server serverUUID ("" is any): another connection may reach another server.
func onServer(ctx context.Context, db *sql.DB, serverUUID string, f func(*sql.Conn) error) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("connect for the replay channel: %w", err)
	}
	defer conn.Close()
	if serverUUID != "" {
		snap, err := readGTIDSnapshot(ctx, conn)
		if err != nil {
			return fmt.Errorf("identify the server of the replay channel: %w", err)
		}
		if snap.ServerUUID != serverUUID {
			return fmt.Errorf("%w: server_uuid %s, not %s", ErrReplayChannelOtherServer, snap.ServerUUID, serverUUID)
		}
	}
	return f(conn)
}

// refuseBesideReplayChannel guards START REPLICA and CHANGE REPLICATION
// SOURCE, on the connection that sends them: it returns
// ErrReplayChannelPresent on a server that has the replay channel, and an
// error when that cannot be read.
func refuseBesideReplayChannel(ctx context.Context, conn *sql.Conn) error {
	rows, err := conn.QueryContext(ctx, replayChannelStatusQuery)
	if err == nil {
		present := rows.Next()
		err = errors.Join(rows.Err(), rows.Close())
		if err == nil && present {
			return ErrReplayChannelPresent
		}
	}
	if err != nil && !noSuchChannel(err) {
		return fmt.Errorf("look for the replay channel: %w", err)
	}
	return nil
}

func noSuchChannel(err error) bool {
	var refused *mysqldriver.MySQLError
	return errors.As(err, &refused) && refused.Number == noSuchChannelCode
}

// ReplicaChannelStatus is the row of SHOW REPLICA STATUS of the server's
// replication channel, by column name, nil when it has none. The replay
// channel is no replication and is skipped.
func ReplicaChannelStatus(ctx context.Context, q RowsQuerier) (map[string]sql.NullString, error) {
	own, _, err := replicationChannels(ctx, q)
	return own, err
}

// replicationChannels reads SHOW REPLICA STATUS, which has one row for each
// channel. own is the first row that is not the replay channel's, by column
// name, nil when there is none; replay reports whether that channel is listed.
func replicationChannels(ctx context.Context, q RowsQuerier) (own map[string]sql.NullString, replay bool, err error) {
	rows, err := q.QueryContext(ctx, "SHOW REPLICA STATUS")
	if err != nil {
		return nil, false, fmt.Errorf("show replica status: %w", err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, false, fmt.Errorf("get columns: %w", err)
	}
	for rows.Next() {
		values := make([]sql.NullString, len(cols))
		dest := make([]any, len(cols))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, false, fmt.Errorf("scan replica status: %w", err)
		}
		row := make(map[string]sql.NullString, len(cols))
		for i, col := range cols {
			row[col] = values[i]
		}
		if strings.EqualFold(row["Channel_Name"].String, ReplayChannelName) {
			replay = true
		} else if own == nil {
			own = row
		}
	}
	// Without this a connection lost half-way reads as "no channel".
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("read replica status: %w", err)
	}
	return own, replay, nil
}
