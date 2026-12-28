package mysql

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

type valueRows struct {
	cols []string
	rows [][]driver.Value
	err  error // after the rows
}

func (r *valueRows) Columns() []string { return r.cols }
func (r *valueRows) Close() error      { return nil }
func (r *valueRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		if r.err != nil {
			return r.err
		}
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

// channelServer is a server with the channels of the given names; "" is its
// replication. stmts is what it is told to change.
type channelServer struct {
	*scriptedServer
	channels []string
	busy     int
	sticky   bool  // RESET does not remove the replay channel
	readErr  error // SHOW REPLICA STATUS breaks off after its rows
}

func newChannelServer(channels ...string) *channelServer {
	s := &channelServer{scriptedServer: newScriptedServer(), channels: channels}
	s.fail = func(stmt string) error {
		if stmt == resetReplayChannelStatement && !s.sticky {
			s.channels = slices.DeleteFunc(s.channels, func(c string) bool { return c == ReplayChannelName })
		}
		return nil
	}
	s.answer = func(q string) driver.Rows {
		cols := []string{"Channel_Name", "Replica_IO_Running", "Replica_SQL_Running", "Source_Host"}
		row := func(channel string) []driver.Value {
			if channel == ReplayChannelName {
				return []driver.Value{channel, "Yes", "Yes", "10.0.0.7"}
			}
			return []driver.Value{channel, "No", "Yes", "pdx"}
		}
		switch {
		case q == replayChannelBusyQuery:
			return &valueRows{cols: []string{"n"}, rows: [][]driver.Value{{int64(s.busy)}}}
		case q == "SHOW REPLICA STATUS":
			r := &valueRows{cols: cols, err: s.readErr}
			for _, c := range s.channels {
				r.rows = append(r.rows, row(c))
			}
			return r
		case q == replayChannelStatusQuery && slices.Contains(s.channels, ReplayChannelName):
			return &valueRows{cols: cols, rows: [][]driver.Value{row(ReplayChannelName)}}
		}
		return nil
	}
	return s
}

// changes are the statements that are not reads.
func (s *channelServer) changes() []string {
	var out []string
	for _, st := range s.statements() {
		if !strings.HasPrefix(st.stmt, "SELECT") && !strings.HasPrefix(st.stmt, "SHOW") {
			out = append(out, st.stmt)
		}
	}
	return out
}

func TestRemoveReplayChannel(t *testing.T) {
	stop, reset := stopReplayChannelStatement, resetReplayChannelStatement
	noChannel := &mysqldriver.MySQLError{Number: noSuchChannelCode, Message: "Replica channel does not exist."}
	for _, tc := range []struct {
		name     string
		channels []string
		prepare  func(*channelServer)
		changes  []string
		err      string
	}{
		{name: "absent", channels: []string{""}},
		{name: "present", channels: []string{"", ReplayChannelName}, changes: []string{stop, reset}},
		{name: "another session is at it", channels: []string{ReplayChannelName}, prepare: func(s *channelServer) { s.busy = 1 }, err: ErrReplayChannelBusy.Error()},
		{name: "gone before STOP", channels: []string{ReplayChannelName}, changes: []string{stop},
			prepare: func(s *channelServer) {
				s.fail = func(stmt string) error {
					if stmt == stop {
						s.channels = nil
						return noChannel
					}
					return nil
				}
			}},
		// The server's word on the statement is not proof.
		{name: "no such channel, but listed", channels: []string{ReplayChannelName}, changes: []string{stop}, err: "still there",
			prepare: func(s *channelServer) {
				s.fail = func(stmt string) error {
					if stmt == stop {
						return noChannel
					}
					return nil
				}
			}},
		{name: "still there after RESET", channels: []string{ReplayChannelName}, changes: []string{stop, reset}, err: "still there",
			prepare: func(s *channelServer) { s.sticky = true }},
		{name: "STOP is refused", channels: []string{ReplayChannelName}, changes: []string{stop}, err: "access denied",
			prepare: func(s *channelServer) {
				s.fail = func(stmt string) error {
					if stmt == stop {
						return errors.New("access denied")
					}
					return nil
				}
			}},
		{name: "the list breaks off", channels: []string{""}, err: "invalid connection",
			prepare: func(s *channelServer) { s.readErr = errors.New("invalid connection") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newChannelServer(tc.channels...)
			if tc.prepare != nil {
				tc.prepare(s)
			}
			c := scriptedChecker(s.scriptedServer)
			defer c.Close()
			err := c.RemoveReplayChannel(context.Background(), "")
			if tc.err == "" && err != nil || tc.err != "" && (err == nil || !strings.Contains(err.Error(), tc.err)) {
				t.Fatalf("err = %v, want %q", err, tc.err)
			}
			if got := s.changes(); !slices.Equal(got, tc.changes) {
				t.Fatalf("sent %q, want %q", got, tc.changes)
			}
		})
	}
}

// The channel is no replication: every reader finds the server's own channel
// whatever the order, and none when there is only the replay.
func TestReplicaStatusSkipsReplayChannel(t *testing.T) {
	for _, tc := range []struct {
		channels []string
		replica  bool
	}{
		{nil, false},
		{[]string{ReplayChannelName}, false},
		{[]string{"BLOODRAVEN_PITR"}, false},
		{[]string{"", ReplayChannelName}, true},
		{[]string{ReplayChannelName, ""}, true},
	} {
		s := newChannelServer(tc.channels...)
		c := scriptedChecker(s.scriptedServer)
		rs, err := c.ShowReplicaStatus(context.Background())
		if err != nil || (rs != nil) != tc.replica || rs != nil && (rs.SourceHost != "pdx" || rs.IORunning) {
			t.Errorf("%q: %+v, %v", tc.channels, rs, err)
		}
		s.readErr = errors.New("invalid connection")
		if rs, err := c.ShowReplicaStatus(context.Background()); !tc.replica && (err == nil || rs != nil) {
			t.Errorf("%q, the list breaks off: %+v, %v; want an error, not \"no replication\"", tc.channels, rs, err)
		}
		c.Close()
	}
}

// Without a channel name a START would let an orphaned replay go on. The
// look for the channel and the statement run on one connection: another one
// may reach another server.
func TestStartAndChangeAreRefusedBesideReplayChannel(t *testing.T) {
	ctx := context.Background()
	for stmt, call := range map[string]func(*checker) error{
		"START REPLICA":             func(c *checker) error { return c.StartReplica(ctx) },
		"CHANGE REPLICATION SOURCE": func(c *checker) error { return c.ChangeReplicationSource(ctx, ReplicationSourceOpts{Host: "pdx"}) },
	} {
		changes := func(s *channelServer) []string {
			return slices.DeleteFunc(s.changes(), func(q string) bool { return q == SetSessionSQLModeStatement })
		}
		s := newChannelServer("", ReplayChannelName)
		c := scriptedChecker(s.scriptedServer)
		if err := call(c); !errors.Is(err, ErrReplayChannelPresent) || !strings.Contains(err.Error(), RemoveReplayChannelStatements) {
			t.Errorf("%s: err = %v", stmt, err)
		}
		s.fail = func(q string) error {
			if q == replayChannelStatusQuery {
				return errors.New("invalid connection")
			}
			return nil
		}
		if err := call(c); err == nil || errors.Is(err, ErrReplayChannelPresent) {
			t.Errorf("%s with an unreadable channel: err = %v", stmt, err)
		}
		if got := changes(s); len(got) != 0 {
			t.Errorf("%s: sent %q", stmt, got)
		}
		c.Close()

		// The connection breaks after the look. The pool would send the
		// statement on a new one.
		s = newChannelServer("")
		s.fail = func(q string) error {
			if strings.HasPrefix(q, stmt) {
				return driver.ErrBadConn
			}
			return nil
		}
		c = scriptedChecker(s.scriptedServer)
		if err := call(c); err == nil {
			t.Errorf("%s on a broken connection: no error", stmt)
		}
		log := s.statements()
		if got := changes(s); len(got) != 1 || connOf(t, log, got[0]) != connOf(t, log, replayChannelStatusQuery) {
			t.Errorf("%s on a broken connection: sent %q", stmt, got)
		}
		c.Close()

		s = newChannelServer("")
		c = scriptedChecker(s.scriptedServer)
		if err := call(c); err != nil {
			t.Errorf("%s without the channel: %v", stmt, err)
		}
		if got := changes(s); len(got) != 1 || !strings.HasPrefix(got[0], stmt) {
			t.Errorf("%s without the channel: sent %q", stmt, got)
		}
		c.Close()
	}
}

// What a promotion sends removes an orphan with the replication it ends, so
// none of it looks for one, and an orphan never costs a group its primary.
func TestPromotionStatementsIgnoreReplayChannel(t *testing.T) {
	ctx := context.Background()
	kill := func(c *checker) error { _, err := c.KillAppConnections(ctx); return err }
	for name, tc := range map[string]struct {
		call func(*checker) error
		want []string
	}{
		"StopReplica":           {func(c *checker) error { return c.StopReplica(ctx) }, []string{"STOP REPLICA"}},
		"ResetReplicaAll":       {func(c *checker) error { return c.ResetReplicaAll(ctx) }, []string{"RESET REPLICA ALL"}},
		"Promote":               {func(c *checker) error { return c.Promote(ctx) }, []string{"STOP REPLICA", "RESET REPLICA ALL", "SET GLOBAL read_only = 0"}},
		"StopReplicaIOThread":   {func(c *checker) error { return c.StopReplicaIOThread(ctx) }, []string{"STOP REPLICA IO_THREAD"}},
		"startReplicaSQLThread": {func(c *checker) error { return c.startReplicaSQLThread(ctx) }, []string{"START REPLICA SQL_THREAD FOR CHANNEL ''"}},
		"KillAppConnections":    {kill, []string{"KILL 1"}},
	} {
		s := newChannelServer("", ReplayChannelName)
		c := scriptedChecker(s.scriptedServer)
		if err := tc.call(c); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		c.Close()
		if got := s.changes(); !slices.Equal(got, tc.want) {
			t.Errorf("%s sent %q, want %q", name, got, tc.want)
		}
		if slices.ContainsFunc(s.statements(), func(st scriptedStmt) bool {
			return strings.HasPrefix(st.stmt, "SHOW") || strings.Contains(st.stmt, "system user")
		}) {
			t.Errorf("%s looked for the channel: %v", name, s.statements())
		}
	}
}

// One answer tells about both.
func TestShowReplicationChannels(t *testing.T) {
	for _, tc := range []struct {
		channels    []string
		own, replay bool
	}{
		{nil, false, false},
		{[]string{""}, true, false},
		{[]string{ReplayChannelName}, false, true},
		{[]string{ReplayChannelName, ""}, true, true},
	} {
		s := newChannelServer(tc.channels...)
		c := scriptedChecker(s.scriptedServer)
		rs, replay, err := c.ShowReplicationChannels(context.Background())
		if err != nil || (rs != nil) != tc.own || replay != tc.replay || len(s.statements()) != 1 {
			t.Errorf("%q: %+v, %v, %v after %d statements", tc.channels, rs, replay, err, len(s.statements()))
		}
		sess, err := c.PinSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if pinned, replay, err := sess.(ReplicationChannelsReader).ShowReplicationChannels(context.Background()); err != nil || (pinned != nil) != tc.own || replay != tc.replay {
			t.Errorf("%q, pinned: %+v, %v, %v", tc.channels, pinned, replay, err)
		}
		sess.Close()
		c.Close()
	}
}

// The address may reach another server by the time the removal runs. Its
// channel is not the restore's to remove.
func TestRemoveReplayChannelOnlyFromTheRecordedServer(t *testing.T) {
	const identity = "SELECT @@server_uuid, @@global.gtid_executed"
	for _, tc := range []struct {
		name, want string
		err        error
		removed    bool
	}{
		{name: "the recorded server", want: "server-a", removed: true},
		{name: "none recorded", removed: true},
		{name: "another server", want: "server-b", err: ErrReplayChannelOtherServer},
	} {
		s := newChannelServer(ReplayChannelName)
		channels := s.answer
		s.answer = func(q string) driver.Rows {
			if q == identity {
				return &valueRows{cols: []string{"u", "g"}, rows: [][]driver.Value{{"server-a", ""}}}
			}
			return channels(q)
		}
		c := scriptedChecker(s.scriptedServer)
		if err := c.RemoveReplayChannel(context.Background(), tc.want); !errors.Is(err, tc.err) {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.err)
		}
		c.Close()
		if got := len(s.changes()) != 0; got != tc.removed {
			t.Errorf("%s: sent %q", tc.name, s.changes())
		}
		if log := s.statements(); tc.want != "" && tc.removed && connOf(t, log, identity) != connOf(t, log, stopReplayChannelStatement) {
			t.Errorf("%s: identified on another connection than the one that removed it", tc.name)
		}

		// The look before it, which may find nothing to remove.
		look := newChannelServer()
		answer := look.answer
		look.answer = func(q string) driver.Rows {
			if q == identity {
				return s.answer(q)
			}
			return answer(q)
		}
		c = scriptedChecker(look.scriptedServer)
		if present, err := c.ReplayChannelPresent(context.Background(), tc.want); present || !errors.Is(err, tc.err) {
			t.Errorf("%s: present %v, err = %v, want %v", tc.name, present, err, tc.err)
		}
		c.Close()
		if log := look.statements(); tc.want != "" && tc.removed && (connOf(t, log, identity) != connOf(t, log, replayChannelBusyQuery) || connOf(t, log, identity) != connOf(t, log, "SHOW REPLICA STATUS")) {
			t.Errorf("%s: identified on another connection than the one that looked", tc.name)
		} else if tc.err != nil && len(log) != 1 {
			t.Errorf("%s: looked at another server: %d statements", tc.name, len(log))
		}
	}
}

// The removal may take a minute, and must not hold the probe pool.
func TestRemoveReplayChannelRunsOnTheClonePool(t *testing.T) {
	s := newChannelServer(ReplayChannelName)
	c := scriptedChecker(s.scriptedServer)
	defer c.Close()
	conn, err := c.cloneDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := c.RemoveReplayChannel(ctx, ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want it to wait for the clone pool's connection", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.RemoveReplayChannel(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
}
