package sidecar

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/shipstream/bloodraven/internal/metrics"
)

// samplerFakeServer answers the sampler's two reads and counts them.
type samplerFakeServer struct {
	mu         sync.Mutex
	status     map[string]string
	variables  []driver.Value
	statusErr  error
	varsErr    error
	statusRead atomic.Int64
	varsRead   atomic.Int64
}

func (f *samplerFakeServer) Connect(context.Context) (driver.Conn, error) {
	return samplerFakeConn{f}, nil
}
func (f *samplerFakeServer) Driver() driver.Driver { return samplerFakeDriver{f} }

type samplerFakeDriver struct{ f *samplerFakeServer }

func (d samplerFakeDriver) Open(string) (driver.Conn, error) { return samplerFakeConn(d), nil }

type samplerFakeConn struct{ f *samplerFakeServer }

func (c samplerFakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected Prepare")
}
func (c samplerFakeConn) Close() error              { return nil }
func (c samplerFakeConn) Begin() (driver.Tx, error) { return nil, errors.New("unexpected Begin") }
func (c samplerFakeConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	f := c.f
	f.mu.Lock()
	defer f.mu.Unlock()
	switch q {
	case mysqlStatusSampleQuery:
		f.statusRead.Add(1)
		if f.statusErr != nil {
			return nil, f.statusErr
		}
		rows := &samplerFakeRows{cols: []string{"VARIABLE_NAME", "VARIABLE_VALUE"}}
		for name, v := range f.status {
			rows.rows = append(rows.rows, []driver.Value{name, v})
		}
		return rows, nil
	case mysqlVariableSampleQuery:
		f.varsRead.Add(1)
		if f.varsErr != nil {
			return nil, f.varsErr
		}
		return &samplerFakeRows{cols: []string{"a", "b", "c", "d"}, rows: [][]driver.Value{f.variables}}, nil
	}
	return nil, fmt.Errorf("unexpected query %s", q)
}

type samplerFakeRows struct {
	cols []string
	rows [][]driver.Value
}

func (r *samplerFakeRows) Columns() []string { return r.cols }
func (r *samplerFakeRows) Close() error      { return nil }
func (r *samplerFakeRows) Next(dst []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dst, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

func newSamplerFake() *samplerFakeServer {
	return &samplerFakeServer{
		status: map[string]string{
			"Innodb_buffer_pool_pages_dirty":   "1200",
			"Innodb_buffer_pool_bytes_dirty":   "19660800",
			"Innodb_buffer_pool_pages_flushed": "98765",
			"Innodb_buffer_pool_pages_total":   "8192",
			"Uptime":                           "3600",
		},
		variables: []driver.Value{"90.000000", "10.000000", int64(200), int64(2000)},
	}
}

// newTestSampler returns a sampler on f whose clock the test sets.
func newTestSampler(t *testing.T, f *samplerFakeServer) (*mysqlStatusSampler, *time.Time) {
	t.Helper()
	db := sql.OpenDB(f)
	t.Cleanup(func() { _ = db.Close() })
	s := newMySQLStatusSampler(db, "orders", "iad", testLogger())
	now := time.Unix(1_700_000_000, 0)
	s.now = func() time.Time { return now }
	return s, &now
}

// gatherSampler returns the sampler's series as name -> value, each
// checked for the group and site labels.
func gatherSampler(t *testing.T, s *mysqlStatusSampler) map[string]float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(s)
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	out := map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["group"] != "orders" || labels["site"] != "iad" || len(labels) != 2 {
				t.Errorf("%s labels = %v, want only group=orders site=iad", f.GetName(), labels)
			}
			out[f.GetName()] = metricValue(f.GetType(), m)
		}
	}
	return out
}

func metricValue(typ dto.MetricType, m *dto.Metric) float64 {
	switch typ {
	case dto.MetricType_COUNTER:
		return m.GetCounter().GetValue()
	case dto.MetricType_GAUGE:
		return m.GetGauge().GetValue()
	}
	return -1
}

func TestMySQLStatusSamplerServesAFreshSample(t *testing.T) {
	s, _ := newTestSampler(t, newSamplerFake())
	s.sampleOnce(context.Background())

	got := gatherSampler(t, s)
	want := map[string]float64{
		"bloodraven_mysql_buffer_pool_dirty_bytes":         19660800,
		"bloodraven_mysql_buffer_pool_dirty_pages":         1200,
		"bloodraven_mysql_buffer_pool_pages":               8192,
		"bloodraven_mysql_buffer_pool_pages_flushed_total": 98765,
		"bloodraven_mysql_uptime_seconds":                  3600,
		"bloodraven_mysql_innodb_max_dirty_pages_pct":      90,
		"bloodraven_mysql_innodb_max_dirty_pages_pct_lwm":  10,
		"bloodraven_mysql_innodb_io_capacity":              200,
		"bloodraven_mysql_innodb_io_capacity_max":          2000,
	}
	if len(got) != len(want) {
		t.Errorf("series = %v, want %v", got, want)
	}
	for name, v := range want {
		if got[name] != v {
			t.Errorf("%s = %v, want %v", name, got[name], v)
		}
	}
}

func TestMySQLStatusSamplerServesNothingStale(t *testing.T) {
	s, now := newTestSampler(t, newSamplerFake())
	if got := gatherSampler(t, s); len(got) != 0 {
		t.Fatalf("series before the first sample = %v, want none", got)
	}
	s.sampleOnce(context.Background())

	*now = now.Add(mysqlStatusStaleAfter - time.Second)
	if got := gatherSampler(t, s); len(got) != 9 {
		t.Fatalf("series of a sample younger than %s = %d, want 9", mysqlStatusStaleAfter, len(got))
	}
	*now = now.Add(time.Second)
	if got := gatherSampler(t, s); len(got) != 0 {
		t.Fatalf("series of a stale sample = %v, want none (never zeros)", got)
	}
}

func TestMySQLStatusSamplerFailedReadServesNoSeries(t *testing.T) {
	f := newSamplerFake()
	s, _ := newTestSampler(t, f)
	s.sampleOnce(context.Background())
	if got := gatherSampler(t, s); len(got) != 9 {
		t.Fatalf("series = %d, want 9", len(got))
	}

	// A failed status read drops the status series at once; the variable
	// read's still serve.
	f.mu.Lock()
	f.statusErr = errors.New("Error 1045: access denied")
	f.mu.Unlock()
	s.sampleOnce(context.Background())
	got := gatherSampler(t, s)
	if _, ok := got["bloodraven_mysql_buffer_pool_dirty_bytes"]; ok {
		t.Errorf("dirty bytes served after a failed status read: %v", got)
	}
	if got["bloodraven_mysql_innodb_io_capacity_max"] != 2000 || len(got) != 4 {
		t.Errorf("series after a failed status read = %v, want the 4 variable series", got)
	}

	// Both reads failing serves nothing.
	f.mu.Lock()
	f.varsErr = errors.New("connection refused")
	f.mu.Unlock()
	s.sampleOnce(context.Background())
	if got := gatherSampler(t, s); len(got) != 0 {
		t.Fatalf("series after both reads failed = %v, want none", got)
	}

	// A value that does not parse fails the status read, not the scrape.
	f.mu.Lock()
	f.statusErr, f.varsErr = nil, nil
	f.status["Innodb_buffer_pool_bytes_dirty"] = "lots"
	f.mu.Unlock()
	s.sampleOnce(context.Background())
	got = gatherSampler(t, s)
	if _, ok := got["bloodraven_mysql_buffer_pool_dirty_pages"]; ok || len(got) != 4 {
		t.Errorf("series after an unparsable status value = %v, want only the 4 variable series", got)
	}
}

// A scrape reads the stored sample and never queries MySQL, however many
// run at once.
func TestMySQLStatusSamplerScrapesDoNotQuery(t *testing.T) {
	f := newSamplerFake()
	s, _ := newTestSampler(t, f)
	s.sampleOnce(context.Background())
	statusReads, varsReads := f.statusRead.Load(), f.varsRead.Load()

	reg := newSidecarRegistry(s)
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := reg.Gather(); err != nil {
				t.Errorf("gather: %v", err)
			}
		}()
	}
	wg.Wait()
	if f.statusRead.Load() != statusReads || f.varsRead.Load() != varsReads {
		t.Fatalf("scrapes queried MySQL: status reads %d -> %d, variable reads %d -> %d",
			statusReads, f.statusRead.Load(), varsReads, f.varsRead.Load())
	}
}

func TestMySQLStatusSamplerRunSamplesAtOnceAndStops(t *testing.T) {
	f := newSamplerFake()
	s, _ := newTestSampler(t, f)
	s.interval = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.Run(ctx)
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for f.varsRead.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("Run did not sample at start")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after ctx ended")
	}
}

// The sidecar's registry serves what the sidecar updates and none of the
// operator's metrics.
func TestSidecarRegistryHoldsNoOperatorMetric(t *testing.T) {
	reg := newSidecarRegistry(nil)
	for _, c := range []struct {
		name string
		c    prometheus.Collector
	}{
		{"bloodraven_failovers_total", metrics.FailoversTotal},
		{"bloodraven_site_state", metrics.SiteState},
		{"bloodraven_mysql_shutdowns_total", metrics.MySQLShutdownsTotal},
		{"bloodraven_ordered_update_preflushes_total", metrics.OrderedUpdatePreflushesTotal},
	} {
		if err := reg.Register(c.c); err != nil {
			t.Errorf("%s is already in the sidecar registry: %v", c.name, err)
			continue
		}
		reg.Unregister(c.c)
	}
	for _, c := range []struct {
		name string
		c    prometheus.Collector
	}{
		{"bloodraven_keyring_rotations_total", metrics.KeyringRotationsTotal},
		{"bloodraven_keyring_escrow_pushes_total", metrics.KeyringEscrowPushesTotal},
		{"bloodraven_http_requests_total", metrics.HTTPRequestsTotal},
		{"bloodraven_http_request_duration_seconds", metrics.HTTPRequestDurationSeconds},
	} {
		err := reg.Register(c.c)
		var already prometheus.AlreadyRegisteredError
		if !errors.As(err, &already) {
			t.Errorf("%s is not in the sidecar registry (Register: %v)", c.name, err)
			if err == nil {
				reg.Unregister(c.c)
			}
		}
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	var goSeen bool
	for _, f := range families {
		if strings.HasPrefix(f.GetName(), "go_") {
			goSeen = true
		}
	}
	if !goSeen {
		t.Error("the Go collector's series are missing")
	}
}
