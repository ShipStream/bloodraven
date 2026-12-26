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

// ErrReplayChannelPresent refuses a replication statement without a channel
// name on a server that has the replay channel: it would act on that channel
// too, and a START would let a replay go on that nothing watches.
var ErrReplayChannelPresent = errors.New("the server has the replay channel " + ReplayChannelName + ", on which a statement without a channel name acts too; " +
	"it has to be removed first (" + RemoveReplayChannelStatements + ")")

// RemoveReplayChannelStatements is how an administrator removes the channel.
const RemoveReplayChannelStatements = stopReplayChannelStatement + "; " + resetReplayChannelStatement

// ReplayChannelKeeper removes a replay channel that a restore Job left. A Job
// killed part-way does not, and the server goes on applying what its relay
// log holds. The production checker implements it.
type ReplayChannelKeeper interface {
	// ReplayChannelPresent is the function of that name. It returns
	// ErrReplayChannelBusy while a session changes the channel, because the
	// answer would not last.
	ReplayChannelPresent(ctx context.Context) (bool, error)
	// RemoveReplayChannel is the function of that name. It can take more
	// than a minute, so ctx is the only bound.
	RemoveReplayChannel(ctx context.Context) error
}

var _ ReplayChannelKeeper = (*checker)(nil)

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
	rows, err := replicaStatusRows(ctx, q)
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if isReplayChannel(row) {
			return true, nil
		}
	}
	return false, nil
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

func (m *checker) ReplayChannelPresent(ctx context.Context) (bool, error) {
	return settledReplayChannelPresent(ctx, m.db)
}

// RemoveReplayChannel runs on the clone pool, which has no read deadline.
func (m *checker) RemoveReplayChannel(ctx context.Context) error {
	conn, err := m.cloneDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("connect to remove the replay channel: %w", err)
	}
	defer conn.Close()
	return RemoveReplayChannel(ctx, conn)
}

// refuseBesideReplayChannel guards every replication statement without a
// channel name: it returns ErrReplayChannelPresent on a server that has the
// replay channel, and an error when that cannot be read.
func refuseBesideReplayChannel(ctx context.Context, q RowsQuerier) error {
	rows, err := q.QueryContext(ctx, replayChannelStatusQuery)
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

func isReplayChannel(row map[string]sql.NullString) bool {
	return strings.EqualFold(row["Channel_Name"].String, ReplayChannelName)
}

// ReplicaChannelStatus is the row of SHOW REPLICA STATUS of the server's
// replication channel, by column name, nil when it has none. The replay
// channel is no replication and is skipped.
func ReplicaChannelStatus(ctx context.Context, q RowsQuerier) (map[string]sql.NullString, error) {
	rows, err := replicaStatusRows(ctx, q)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if !isReplayChannel(row) {
			return row, nil
		}
	}
	return nil, nil
}

// replicaStatusRows returns every row of SHOW REPLICA STATUS by column name,
// one for each replication channel, the replay channel included.
func replicaStatusRows(ctx context.Context, q RowsQuerier) ([]map[string]sql.NullString, error) {
	rows, err := q.QueryContext(ctx, "SHOW REPLICA STATUS")
	if err != nil {
		return nil, fmt.Errorf("show replica status: %w", err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("get columns: %w", err)
	}
	var out []map[string]sql.NullString
	for rows.Next() {
		values := make([]sql.NullString, len(cols))
		dest := make([]any, len(cols))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("scan replica status: %w", err)
		}
		row := make(map[string]sql.NullString, len(cols))
		for i, col := range cols {
			row[col] = values[i]
		}
		out = append(out, row)
	}
	// Without this a connection lost half-way reads as "no channel".
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read replica status: %w", err)
	}
	return out, nil
}
