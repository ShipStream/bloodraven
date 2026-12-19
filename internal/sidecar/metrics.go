package sidecar

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/shipstream/bloodraven/internal/metrics"
)

// The sidecar's /metrics listener. It is a server of its own on its own
// port (METRICS_ADDR, ":9180" in the operator's pod template, container
// port sidecar-metrics) so a NetworkPolicy can let Prometheus in without
// opening /status, /keyring/status and /peer/* on the sidecar's API port.
// Nothing it does can stop the sidecar: a listener that cannot bind is
// logged, and fencing runs on.

// sidecarMetricsScrapeTimeout bounds one scrape's gathering. The sampler
// collector never queries MySQL, so it only guards a slow Go collector.
const sidecarMetricsScrapeTimeout = 5 * time.Second

// newSidecarRegistry returns the sidecar's own registry: the Go and
// process collectors, the metrics the sidecar itself updates (keyring
// rotations and escrow pushes, its HTTP request counters) and the MySQL
// status sampler, when there is one. It never registers the operator's
// metrics (metrics.Register): the sidecar does not update them, and
// serving their empty families would suggest it does.
func newSidecarRegistry(sampler *mysqlStatusSampler) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		metrics.KeyringRotationsTotal,
		metrics.KeyringEscrowPushesTotal,
		metrics.HTTPRequestsTotal,
		metrics.HTTPRequestDurationSeconds,
	)
	if sampler != nil {
		reg.MustRegister(sampler)
	}
	return reg
}

// newSidecarMetricsServer serves only GET /metrics from reg. It is not
// instrumented: a scrape is not a sidecar request.
func newSidecarMetricsServer(addr string, reg *prometheus.Registry) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		ErrorHandling: promhttp.ContinueOnError,
		Timeout:       sidecarMetricsScrapeTimeout,
	}))
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

// runSidecarMetrics serves reg on addr (or on ln, when it is not nil)
// until ctx ends. It never returns an error: a listener that cannot bind
// or fails is logged at ERROR and the sidecar runs on without it.
func runSidecarMetrics(ctx context.Context, addr string, ln net.Listener, reg *prometheus.Registry, logger *slog.Logger) {
	srv := newSidecarMetricsServer(addr, reg)
	if ln == nil {
		var err error
		ln, err = net.Listen("tcp", addr)
		if err != nil {
			logger.Error("sidecar metrics listener failed", "addr", addr, "error", err)
			return
		}
	}
	logger.Info("sidecar metrics listener starting", "addr", addr)
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		<-errCh
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("sidecar metrics listener failed", "addr", addr, "error", err)
		}
	}
}
