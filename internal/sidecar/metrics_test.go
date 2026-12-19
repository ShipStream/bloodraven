package sidecar

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestConfigFromEnvMetricsAddr(t *testing.T) {
	t.Setenv("MYSQL_CREDS_DIR", "")
	t.Setenv("MYSQL_USER", "operator")
	t.Setenv("MYSQL_PASSWORD", "secret")

	t.Setenv("METRICS_ADDR", "")
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MetricsAddr != "" {
		t.Fatalf("MetricsAddr without METRICS_ADDR = %q, want none (no listener)", cfg.MetricsAddr)
	}

	t.Setenv("METRICS_ADDR", ":9180")
	cfg, err = ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MetricsAddr != ":9180" {
		t.Fatalf("MetricsAddr = %q, want :9180", cfg.MetricsAddr)
	}
}

// runMetricsForTest serves reg on a loopback listener until the test ends
// and returns its base URL.
func runMetricsForTest(t *testing.T, s *mysqlStatusSampler, logger *slog.Logger) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		runSidecarMetrics(ctx, ln.Addr().String(), ln, newSidecarRegistry(s), logger)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the metrics server did not stop after ctx ended")
		}
	})
	return "http://" + ln.Addr().String()
}

func TestSidecarMetricsServesOnlyGetMetrics(t *testing.T) {
	s, _ := newTestSampler(t, newSamplerFake())
	s.now = time.Now
	s.sampleOnce(context.Background())
	base := runMetricsForTest(t, s, testLogger())

	code, body := daemonGet(t, base, "/metrics")
	if code != http.StatusOK {
		t.Fatalf("/metrics = %d %s", code, body)
	}
	for _, want := range []string{
		`bloodraven_mysql_buffer_pool_dirty_bytes{group="orders",site="iad"} 1.96608e+07`,
		`bloodraven_mysql_innodb_io_capacity_max{group="orders",site="iad"} 2000`,
		"go_goroutines",
		"process_",
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("/metrics lacks %q", want)
		}
	}
	if strings.Contains(string(body), "bloodraven_failovers_total") {
		t.Error("/metrics serves the operator's bloodraven_failovers_total")
	}
	for _, path := range []string{"/status", "/health", "/keyring/status", "/peer/active-site"} {
		if code, _ := daemonGet(t, base, path); code != http.StatusNotFound {
			t.Errorf("%s on the metrics port = %d, want 404", path, code)
		}
	}
	resp, err := http.Post(base+"/metrics", "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST /metrics = %d, want 405", resp.StatusCode)
	}
}

// A metrics port that cannot be bound is logged and returns: it never
// stops the sidecar.
func TestSidecarMetricsBindFailureIsLogged(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()

	logs := &lockedLogBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	done := make(chan struct{})
	go func() {
		runSidecarMetrics(context.Background(), taken.Addr().String(), nil, newSidecarRegistry(nil), logger)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runSidecarMetrics did not return on a bind error")
	}
	lines := logs.lines(t, "sidecar metrics listener failed")
	if len(lines) != 1 || lines[0]["level"] != "ERROR" || lines[0]["addr"] != taken.Addr().String() || lines[0]["error"] == nil {
		t.Fatalf("bind failure log = %v", lines)
	}
	if got := logs.lines(t, "sidecar metrics listener starting"); len(got) != 0 {
		t.Fatalf("a listener that did not bind logged that it started: %v", got)
	}
}

// runDaemon starts the metrics server only when METRICS_ADDR is set, on a
// port of its own: /metrics is not served on the sidecar's API port.
func TestRunDaemonServesMetricsOnItsOwnPort(t *testing.T) {
	operator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocol, Accepted: true})
	}))
	defer operator.Close()

	api, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	metricsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(newSamplerFake())
	defer db.Close()

	logs := &lockedLogBuffer{}
	cfg := &Config{
		PodName:           testPod,
		ListenAddr:        api.Addr().String(),
		MetricsAddr:       metricsLn.Addr().String(),
		BloodravenAddress: operator.Listener.Addr().String(),
		LeaseTimeout:      time.Hour,
		PeerCheckInterval: time.Hour,
		MySite:            "iad",
		PodNamespace:      "default",
		FailoverGroup:     "orders",
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runDaemon(ctx, cfg, &daemonFakeMySQL{readOnly: true}, slog.New(slog.NewJSONHandler(logs, nil)), daemonOptions{
			listener: api, metricsListener: metricsLn, metricsDB: db,
		})
	}()

	metricsBase := "http://" + metricsLn.Addr().String()
	waitFor(t, func() bool {
		code, body := daemonGet(t, metricsBase, "/metrics")
		return code == http.StatusOK && strings.Contains(string(body), `bloodraven_mysql_buffer_pool_dirty_pages{group="orders",site="iad"} 1200`)
	}, "the sampled series on the metrics port")
	if code, _ := daemonGet(t, "http://"+api.Addr().String(), "/metrics"); code != http.StatusNotFound {
		t.Errorf("/metrics on the API port = %d, want 404", code)
	}
	if got := logs.lines(t, "sidecar metrics listener starting"); len(got) != 1 || got[0]["addr"] != cfg.MetricsAddr {
		t.Errorf("listener start log = %v", got)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runDaemon: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runDaemon did not return after shutdown")
	}
}
