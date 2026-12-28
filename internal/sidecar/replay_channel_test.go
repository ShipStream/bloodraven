package sidecar

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"testing"

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// channelsServer is a read-only server with the replication channels of the
// given names, each running except its receiver on the one named "".
type channelsServer []string

func (s channelsServer) Connect(context.Context) (driver.Conn, error) { return channelsConn{s: s}, nil }
func (s channelsServer) Driver() driver.Driver                        { return auditDriver{} }

type channelsConn struct {
	auditConn
	s channelsServer
}

type channelsRows struct{ rows [][]driver.Value }

func (r *channelsRows) Columns() []string {
	return []string{"Channel_Name", "Replica_IO_Running", "Replica_SQL_Running", "Seconds_Behind_Source"}[:len(r.rows[0])]
}
func (r *channelsRows) Close() error { return nil }
func (r *channelsRows) Next(dst []driver.Value) error {
	// The first row only gives the column count.
	if len(r.rows) == 1 {
		return io.EOF
	}
	copy(dst, r.rows[1])
	r.rows = append(r.rows[:1], r.rows[2:]...)
	return nil
}

func (c channelsConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	one := func(values ...driver.Value) (driver.Rows, error) {
		return &channelsRows{rows: [][]driver.Value{values, values}}, nil
	}
	switch q {
	case "SELECT PID FROM performance_schema.clone_status WHERE STATE = 'In Progress' LIMIT 1":
		return &channelsRows{rows: [][]driver.Value{{nil}}}, nil
	case "SELECT @@read_only":
		return one(int64(1))
	case "SELECT @@read_only, @@super_read_only, @@server_id, @@global.gtid_executed":
		return one(int64(1), int64(1), int64(101), "")
	case "SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime'":
		return one("60")
	case "SHOW REPLICA STATUS":
		r := &channelsRows{rows: [][]driver.Value{make([]driver.Value, 4)}}
		for _, name := range c.s {
			if name == internalmysql.ReplayChannelName {
				r.rows = append(r.rows, []driver.Value{name, "Yes", "Yes", "900"})
			} else {
				r.rows = append(r.rows, []driver.Value{name, "No", "Yes", "7"})
			}
		}
		return r, nil
	}
	return nil, fmt.Errorf("unexpected query %s", q)
}

// The channel of a restore's binlog replay is no replication: neither
// /status nor the archive takes the server for a replica because of it.
func TestReplayChannelIsNoReplication(t *testing.T) {
	for _, tc := range []struct {
		channels channelsServer
		replica  bool
	}{
		{nil, false},
		{channelsServer{internalmysql.ReplayChannelName}, false},
		{channelsServer{"", internalmysql.ReplayChannelName}, true},
		{channelsServer{internalmysql.ReplayChannelName, ""}, true},
	} {
		db := sql.OpenDB(tc.channels)
		m := &LiveMysql{db: db}
		info, err := m.queryStatus(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if info.ReplicaIORunning || info.ReplicaSQLRunning != tc.replica || (info.SecondsBehindSource != nil) != tc.replica ||
			tc.replica && *info.SecondsBehindSource != 7 {
			t.Errorf("%q: status %+v", tc.channels, info)
		}
		if ready, err := m.BinlogHistoryReady(context.Background()); err != nil || ready != tc.replica {
			t.Errorf("%q: archive history ready = %v, %v", tc.channels, ready, err)
		}
		db.Close()
	}
}
