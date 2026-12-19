package sidecar

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus"

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

const (
	// mysqlStatusSampleInterval is how often the sampler reads the local
	// mysqld's buffer pool status and InnoDB flush settings. A scrape
	// reads the last sample; it never queries MySQL.
	mysqlStatusSampleInterval = 15 * time.Second
	// mysqlStatusQueryTimeout bounds each of the sampler's two reads.
	mysqlStatusQueryTimeout = 2 * time.Second
	// mysqlStatusStaleAfter is how old a sample may be and still be
	// served. An older one (a mysqld that stopped answering) serves no
	// series rather than values that are no longer true.
	mysqlStatusStaleAfter = 3 * mysqlStatusSampleInterval
)

// The sampler's two reads. The status read goes to
// performance_schema.global_status (as the operator's Uptime read does);
// the variable read to the live global variables, which a planned
// pre-flush changes for up to its budget.
const (
	mysqlStatusSampleQuery = "SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME IN (" +
		"'Innodb_buffer_pool_pages_dirty','Innodb_buffer_pool_bytes_dirty','Innodb_buffer_pool_pages_flushed','Innodb_buffer_pool_pages_total','Uptime')"
	mysqlVariableSampleQuery = "SELECT @@global.innodb_max_dirty_pages_pct, @@global.innodb_max_dirty_pages_pct_lwm, " +
		"@@global.innodb_io_capacity, @@global.innodb_io_capacity_max"
)

// sampledMetric is one series the sampler serves.
type sampledMetric struct {
	desc      *prometheus.Desc
	valueType prometheus.ValueType
}

func newSampledMetric(name, help string, valueType prometheus.ValueType) sampledMetric {
	return sampledMetric{
		desc:      prometheus.NewDesc(name, help, []string{"group", "site"}, nil),
		valueType: valueType,
	}
}

// The sampler's series, keyed by the status variable that feeds them.
var sampledStatusMetrics = map[string]sampledMetric{
	"Innodb_buffer_pool_bytes_dirty": newSampledMetric("bloodraven_mysql_buffer_pool_dirty_bytes",
		"Bytes of modified buffer pool pages not yet written to disk.", prometheus.GaugeValue),
	"Innodb_buffer_pool_pages_dirty": newSampledMetric("bloodraven_mysql_buffer_pool_dirty_pages",
		"Modified buffer pool pages not yet written to disk.", prometheus.GaugeValue),
	"Innodb_buffer_pool_pages_total": newSampledMetric("bloodraven_mysql_buffer_pool_pages",
		"Buffer pool size in pages.", prometheus.GaugeValue),
	"Innodb_buffer_pool_pages_flushed": newSampledMetric("bloodraven_mysql_buffer_pool_pages_flushed_total",
		"Buffer pool pages flushed since mysqld started (resets with mysqld; use rate()).", prometheus.CounterValue),
	"Uptime": newSampledMetric("bloodraven_mysql_uptime_seconds",
		"Seconds since this mysqld started.", prometheus.GaugeValue),
}

// The variable read's series, in the read's column order.
var sampledVariableMetrics = [4]sampledMetric{
	newSampledMetric("bloodraven_mysql_innodb_max_dirty_pages_pct", "Live innodb_max_dirty_pages_pct.", prometheus.GaugeValue),
	newSampledMetric("bloodraven_mysql_innodb_max_dirty_pages_pct_lwm", "Live innodb_max_dirty_pages_pct_lwm.", prometheus.GaugeValue),
	newSampledMetric("bloodraven_mysql_innodb_io_capacity", "Live innodb_io_capacity.", prometheus.GaugeValue),
	newSampledMetric("bloodraven_mysql_innodb_io_capacity_max", "Live innodb_io_capacity_max.", prometheus.GaugeValue),
}

// statusSampleDB is the part of *sql.DB the sampler uses.
type statusSampleDB interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// mysqlStatusSample is one round of the sampler's reads. A read that
// failed leaves its part nil, and its series are not served.
type mysqlStatusSample struct {
	at        time.Time
	status    map[string]float64
	variables *[4]float64
}

// mysqlStatusSampler reads the local mysqld's buffer pool status and
// InnoDB flush settings every mysqlStatusSampleInterval on a connection
// pool of its own (one connection, never the fencing pool's), and serves
// the latest sample as a prometheus.Collector.
type mysqlStatusSampler struct {
	db          statusSampleDB
	group, site string
	logger      *slog.Logger
	now         func() time.Time
	interval    time.Duration

	mu     sync.Mutex
	sample *mysqlStatusSample
}

func newMySQLStatusSampler(db statusSampleDB, group, site string, logger *slog.Logger) *mysqlStatusSampler {
	return &mysqlStatusSampler{
		db:       db,
		group:    group,
		site:     site,
		logger:   logger,
		now:      time.Now,
		interval: mysqlStatusSampleInterval,
	}
}

// openMySQLStatusDB opens the sampler's own pool from the sidecar's DSN,
// through the same path as NewLiveMysqlFromDSN: ParseDSN (whose errors
// never quote the DSN), the TLS settings the DSN names, and the sidecar's
// connection tag, without which the app-session drain would end the
// sampler's session as an application's.
func openMySQLStatusDB(dsn string) (*sql.DB, error) {
	cfg, err := internalmysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	tagSidecarConnections(cfg)
	connector, err := mysqldriver.NewConnector(cfg)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db, nil
}

// Run samples at once, then every interval, until ctx ends.
func (s *mysqlStatusSampler) Run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		s.sampleOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// sampleOnce runs both reads and stores what they returned, replacing
// the previous sample: a read that fails stops serving its series at
// once rather than when the old sample goes stale.
func (s *mysqlStatusSampler) sampleOnce(ctx context.Context) {
	next := &mysqlStatusSample{at: s.now()}
	if status, err := s.readStatus(ctx); err != nil {
		s.logger.Debug("sidecar metrics: mysql status read failed", "error", err)
	} else {
		next.status = status
	}
	if vars, err := s.readVariables(ctx); err != nil {
		s.logger.Debug("sidecar metrics: mysql variable read failed", "error", err)
	} else {
		next.variables = &vars
	}
	s.mu.Lock()
	s.sample = next
	s.mu.Unlock()
}

func (s *mysqlStatusSampler) readStatus(ctx context.Context) (map[string]float64, error) {
	ctx, cancel := context.WithTimeout(ctx, mysqlStatusQueryTimeout)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, mysqlStatusSampleQuery)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]float64, len(sampledStatusMetrics))
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return nil, err
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		if err != nil {
			return nil, fmt.Errorf("status %s: %w", name, err)
		}
		out[name] = v
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *mysqlStatusSampler) readVariables(ctx context.Context) ([4]float64, error) {
	ctx, cancel := context.WithTimeout(ctx, mysqlStatusQueryTimeout)
	defer cancel()
	var out [4]float64
	if err := s.db.QueryRowContext(ctx, mysqlVariableSampleQuery).Scan(&out[0], &out[1], &out[2], &out[3]); err != nil {
		return out, err
	}
	return out, nil
}

// Describe sends every series the sampler can serve.
func (s *mysqlStatusSampler) Describe(ch chan<- *prometheus.Desc) {
	for _, m := range sampledStatusMetrics {
		ch <- m.desc
	}
	for _, m := range sampledVariableMetrics {
		ch <- m.desc
	}
}

// Collect serves the latest sample if it is younger than
// mysqlStatusStaleAfter, and nothing otherwise: never zeros, which would
// read as a clean, idle buffer pool. It never queries MySQL.
func (s *mysqlStatusSampler) Collect(ch chan<- prometheus.Metric) {
	s.mu.Lock()
	sample := s.sample
	s.mu.Unlock()
	if sample == nil || s.now().Sub(sample.at) >= mysqlStatusStaleAfter {
		return
	}
	for name, v := range sample.status {
		m, ok := sampledStatusMetrics[name]
		if !ok {
			continue
		}
		ch <- prometheus.MustNewConstMetric(m.desc, m.valueType, v, s.group, s.site)
	}
	if sample.variables != nil {
		for i, m := range sampledVariableMetrics {
			ch <- prometheus.MustNewConstMetric(m.desc, m.valueType, sample.variables[i], s.group, s.site)
		}
	}
}
