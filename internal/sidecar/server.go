package sidecar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// Server is the sidecar HTTP server.
type Server struct {
	mysql                mysqlQuerier
	logger               *slog.Logger
	httpServer           *http.Server
	archiver             ArchiverStatusSource
	sealRead             atomic.Bool
	topology             *TopologyCache
	keyring              *KeyringAgent
	fencing              *FencingMonitor
	safetyNetConnRefused bool
	// safetyNetFence is the outcome of the last RunSafetyNet's initial
	// fence, and safetyNetFenceRan whether that fence ran (it does not
	// without the identity it needs).
	safetyNetFence    mysql.FenceOutcome
	safetyNetFenceRan bool
	// startupClient is the startup safety net's operator client when no
	// monitor was attached yet: /status reports its acceptance record.
	startupClient atomic.Pointer[operatorClient]
}

// NewServer creates a new sidecar HTTP server.
func NewServer(mysql mysqlQuerier, listenAddr string, logger *slog.Logger) *Server {
	s := &Server{
		mysql:  mysql,
		logger: logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", s.instrument("/livez", s.handleLivez))
	mux.HandleFunc("GET /health", s.instrument("/health", s.handleHealth))
	mux.HandleFunc("GET /status", s.instrument("/status", s.handleStatus))
	mux.HandleFunc("GET /peer/ping", s.instrument("/peer/ping", s.handlePeerPing))
	mux.HandleFunc("GET /peer/active-site", s.instrument("/peer/active-site", s.handlePeerActiveSite))
	mux.HandleFunc("GET /archiver/seal-evidence", s.instrument("/archiver/seal-evidence", s.handleBinlogSealEvidence))
	mux.HandleFunc("GET /archiver/status", s.instrument("/archiver/status", s.handleArchiverStatus))
	mux.HandleFunc("GET /keyring/status", s.instrument("/keyring/status", s.handleKeyringStatus))

	s.httpServer = &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	return s
}

// instrument wraps a handler with Prometheus RED metrics for the
// sidecar HTTP surface (AUDIT M6). The handler label is fixed rather
// than derived from URL to keep the cardinality bounded.
func (s *Server) instrument(handlerName string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sr := &sidecarStatusRecorder{ResponseWriter: w, status: http.StatusOK}
		h(sr, r)
		dur := time.Since(start)
		metrics.HTTPRequestsTotal.WithLabelValues("sidecar", handlerName, r.Method, metrics.StatusClass(sr.status)).Inc()
		metrics.HTTPRequestDurationSeconds.WithLabelValues("sidecar", handlerName, r.Method).Observe(dur.Seconds())
	}
}

type sidecarStatusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *sidecarStatusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (r *sidecarStatusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// SetTopology attaches the shared TopologyCache so the server can
// relay this sidecar's last-known authoritative view to peers via
// /peer/active-site. Optional: when unset, /peer/active-site returns
// 204 No Content, which peers treat as "no view available".
func (s *Server) SetTopology(c *TopologyCache) { s.topology = c }

// ArchiverStatusSource is what /archiver/status reads: an
// ArchiverSupervisor in the sidecar, or a bare BinlogArchiver in tests.
type ArchiverStatusSource interface {
	Snapshot(ctx context.Context) Status
}

// SetArchiver wires the archiver status source into the server so its
// state can be exposed through /archiver/status. Optional: when unset,
// the endpoint returns a disabled payload. Call once before Run;
// handlers read the field unsynchronized, so the source itself must be
// safe for concurrent use and must not be replaced afterwards.
func (s *Server) SetArchiver(a ArchiverStatusSource) { s.archiver = a }

// Run starts the HTTP server and blocks until the context is cancelled.
func (s *Server) Run(ctx context.Context) error {
	addr := s.httpServer.Addr
	if addr == "" {
		addr = ":http"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ctx, ln)
}

// Serve is Run on an existing listener. It takes ownership of ln.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	errCh := make(chan error, 1)
	go func() {
		s.logger.Info("sidecar HTTP server starting", "addr", s.httpServer.Addr)
		if err := s.httpServer.Serve(ln); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return s.httpServer.Shutdown(shutdownCtx)
	case err := <-errCh:
		return err
	}
}

// HealthMySQLTimeout bounds /health's MySQL connectivity check. The
// operator's readiness probe on /health must allow more time than this, so
// a slow MySQL is reported as a 503 rather than a probe timeout.
const HealthMySQLTimeout = 2 * time.Second

// LivezStatus is the /livez response body.
type LivezStatus struct {
	Status         string             `json:"status"`
	FencingMonitor *FencingLoopHealth `json:"fencingMonitor,omitempty"`
}

// FencingLoopHealth describes the fencing monitor loop in /livez.
type FencingLoopHealth struct {
	Started               bool    `json:"started"`
	SecondsSinceProgress  float64 `json:"secondsSinceProgress"`
	StallThresholdSeconds float64 `json:"stallThresholdSeconds"`
}

// handleLivez reports whether this process is alive: the HTTP server is
// answering, and the fencing monitor loop, once started, keeps making
// progress. It never touches MySQL. The sidecar is what fences MySQL when
// MySQL misbehaves, so a liveness signal that follows MySQL would restart
// the fencing agent during the stalls it exists to handle.
//
// A monitor waiting on a hung mysqld is not stalled. Every call it makes
// has its own timeout, so it keeps making progress. Only a loop that
// stopped making progress for longer than its computed bound reports 503,
// because only a restart can recover it.
func (s *Server) handleLivez(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	resp := LivezStatus{Status: "ok"}
	if s.fencing != nil {
		since, started := s.fencing.LoopHealth()
		resp.FencingMonitor = &FencingLoopHealth{
			Started:               started,
			SecondsSinceProgress:  since.Seconds(),
			StallThresholdSeconds: s.fencing.StallThreshold().Seconds(),
		}
		if s.fencing.Stalled() {
			resp.Status = "fencing monitor stalled"
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}
	_ = json.NewEncoder(w).Encode(resp)
}

// handleHealth is the readiness signal: whether local MySQL accepts a
// connection within HealthMySQLTimeout.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), HealthMySQLTimeout)
	defer cancel()

	if s.mysql.isConnectable(ctx) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte("mysql unreachable"))
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	status, err := s.mysql.queryStatus(ctx)
	if err != nil {
		s.logger.Error("failed to query mysql status", "error", err)
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	status.SelfFenced = s.fencing != nil && s.fencing.IsFenced()
	status.RotationInFlight = s.fencing != nil && s.fencing.RotationInFlight()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(sidecarStatusResponse{StatusInfo: status, OperatorReport: s.operatorReport()})
}

// sidecarStatusResponse is the /status body: MySQL's status and what the
// operator last said about this sidecar's reports.
type sidecarStatusResponse struct {
	*StatusInfo
	// OperatorReport is whether the operator accepted this sidecar's
	// latest /active-site report, why not, and since when; absent before
	// the first answer of an operator that authenticates reports.
	OperatorReport *OperatorReportStatus `json:"operatorReport,omitempty"`
}

// operatorReport is the fencing monitor's, or the startup client's before
// the monitor is attached.
func (s *Server) operatorReport() *OperatorReportStatus {
	if s.fencing != nil {
		if r := s.fencing.OperatorReport(); r != nil {
			return r
		}
	}
	if c := s.startupClient.Load(); c != nil {
		return c.reportStatus()
	}
	return nil
}

// handlePeerPing answers a peer's liveness check. With a fencing monitor
// attached it answers its PeerPing (protocol 2): whether this sidecar
// reaches the operator, its relayed operator view and its own fence. A peer
// that predates protocol 2 only reads the status code.
func (s *Server) handlePeerPing(w http.ResponseWriter, _ *http.Request) {
	if s.fencing == nil {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("pong"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.fencing.PeerPing())
}

// handlePeerActiveSite relays this sidecar's last-known authoritative
// view of the failover group's active site to a peer. Peers use this
// as a partition-tolerant fallback when their own link to the
// operator is broken. The payload mirrors TopologySnapshot. Returns
// 204 when no view is cached yet (either topology-aware fencing is
// disabled, or the sidecar has never successfully queried the
// operator — the peer should treat either as "no hint available").
func (s *Server) handlePeerActiveSite(w http.ResponseWriter, _ *http.Request) {
	if s.topology == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	snap, ok := relayView(s.topology.Snapshot(), time.Now())
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snap)
}

// handleArchiverStatus returns the archiver's Snapshot. When PITR is
// not configured for this failover group we still return 200 +
// enabled:false so polling callers can tell "no archiver" apart from
// "archiver crashed". A configured archiver whose store is not built yet
// reports enabled:true with storeReady:false, never enabled:false.
func (s *Server) handleArchiverStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.archiver == nil {
		json.NewEncoder(w).Encode(Status{Enabled: false})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	json.NewEncoder(w).Encode(s.archiver.Snapshot(ctx))
}

// SetKeyring wires the encryption-at-rest escrow agent into the server
// so the operator can read the live keyring digest and coverage through
// /keyring/status. Optional: when unset, the endpoint reports
// enabled:false, which the operator reads as "this site is not running
// encryption-at-rest".
func (s *Server) SetKeyring(a *KeyringAgent) { s.keyring = a }

// SetFencing attaches the fencing monitor so /status can report whether
// this sidecar has self-fenced and /livez can report whether its loop is
// making progress. Without it self_fenced is always false and /livez
// reports only the HTTP server, which matches a deployment that runs no
// monitor. Call once before Run; handlers read the field unsynchronized.
//
// The alternative — inferring a self-fence from the SELF-FENCING log
// lines — cannot distinguish "has not fenced" from "has not logged yet",
// because the terminal line is written only after connection eviction,
// which trails the fence by up to fenceTimeout.
//
// The reported state is scoped to this process. A restarted sidecar
// facing a still-fenced instance reports self_fenced=false: evaluate()
// returns on the read-only check without reconstructing why the instance
// is read-only, and nothing persists the earlier decision. That is the
// intended contract — super_read_only answers "is it fenced",
// self_fenced answers "did this monitor fence it".
func (s *Server) SetFencing(f *FencingMonitor) { s.fencing = f }

// handleKeyringStatus reports the live keyring digest, the last escrow
// the operator confirmed, and the instance's observed encryption
// coverage.
//
// The payload deliberately contains no key material — only digests. The
// operator uses it to decide whether a site is safe to seal, and the
// answer must never depend on shipping the keyring over this
// unauthenticated endpoint.
func (s *Server) handleKeyringStatus(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.keyring == nil {
		_ = json.NewEncoder(w).Encode(KeyringStatus{Enabled: false})
		return
	}
	_ = json.NewEncoder(w).Encode(s.keyring.Snapshot())
}

// SafetyNetMySQLTimeout bounds each MySQL write RunSafetyNet issues. The
// safety net runs before the fencing monitor starts, so a hung mysqld must
// not hold startup there. A write that does not finish in time is handed
// to the monitor (FencingMonitor.ArmSafetyNet), which finishes it once
// MySQL answers.
const SafetyNetMySQLTimeout = 3 * time.Second

// RunSafetyNet prevents GTID divergence when a previously-primary pod restarts.
// It immediately fences MySQL (super_read_only=ON) before querying the operator,
// then clears the fence only if the operator confirms this is the active site,
// names this pod or no pod, and does not demote it.
// This "fence first, ask questions later" approach closes the race window where
// MySQL could commit internal transactions before the operator detects and fences
// the returning pod.
//
// Every MySQL write is bounded by SafetyNetMySQLTimeout and the operator query
// by its own 2s timeout, so RunSafetyNet returns within a few seconds even
// against a hung mysqld. It returns settled=false when it could not establish
// its outcome: the fence was not confirmed, or the operator confirmed this site
// active and the clear failed. The caller must then arm the fencing monitor's
// deferred safety net, which applies the same rule on the first tick where
// MySQL answers. When the fence fails, RunSafetyNet does not try the clear:
// the monitor reads super_read_only and decides from the instance's actual
// state.
// SafetyNetConnRefused reports whether the last RunSafetyNet failed its
// initial SetSuperReadOnly specifically with ECONNREFUSED (mysqld still
// booting and not listening yet).
func (s *Server) SafetyNetConnRefused() bool {
	return s.safetyNetConnRefused
}

// SafetyNetDeferred reports whether the last RunSafetyNet did not fence
// because the server reads read_only=ON and runs a master key rotation,
// and that fence's outcome. The caller arms the monitor's deferred safety
// net with it (FencingMonitor.ArmSafetyNetDeferred).
func (s *Server) SafetyNetDeferred() (bool, mysql.FenceOutcome) {
	return s.safetyNetFence.Kind == mysql.FenceDeferredRotation, s.safetyNetFence
}

// SafetyNetReadOnly reports whether the last RunSafetyNet's fence did not
// land on a server it read read_only=ON (and not deferred behind a listed
// rotation, SafetyNetDeferred): the rotations could not be listed, so the
// precautionary fence sent nothing, or a write it sent failed. Such a
// server takes no application writes, so the caller arms the monitor's
// deferred safety net without a kill (FencingMonitor.ArmSafetyNetReadOnly).
func (s *Server) SafetyNetReadOnly() bool {
	out := s.safetyNetFence
	return s.safetyNetFenceRan && out.Probed && out.ReadOnly && !out.Fenced() && out.Kind != mysql.FenceDeferredRotation
}

// StartupGraceWithheld reports whether the last RunSafetyNet could not
// confirm its fence and could not exclude that the server is writable: it
// read read_only=OFF, or did not read the flags at all, other than by a
// refused connection (a booting mysqld, which boots read_only=ON). The
// monitor must then grant no startup lease grace
// (FencingMonitor.WithholdStartupGrace): the grace is safe only on a
// server that is fenced or read-only. A server read read_only=ON (a
// rotation deferring the fence, or one whose rotations could not be
// listed) keeps the grace. The lease then runs from the startup answer
// when it renewed it (FencingMonitor.NoteStartupAnswer).
func (s *Server) StartupGraceWithheld() bool {
	out := s.safetyNetFence
	switch {
	case !s.safetyNetFenceRan, out.Fenced():
		return false
	case out.Probed:
		return !out.ReadOnly
	}
	return !s.safetyNetConnRefused
}

func (s *Server) RunSafetyNet(ctx context.Context, cfg *Config) (settled bool) {
	s.safetyNetConnRefused = false
	s.safetyNetFence, s.safetyNetFenceRan = mysql.FenceOutcome{}, false
	if cfg.MySite == "" || cfg.PodNamespace == "" || cfg.FailoverGroup == "" || cfg.BloodravenAddress == "" {
		s.logger.Info("safety net skipped: required identity not configured",
			"site", cfg.MySite, "namespace", cfg.PodNamespace,
			"fg", cfg.FailoverGroup, "bloodravenAddress", cfg.BloodravenAddress)
		return true
	}

	// Fence immediately — prevent any writes until we confirm our role.
	// Precautionary: a read-only server that runs a master key rotation
	// gets no write, which would wait behind the rotation and stall the
	// replica's applier; the monitor's deferred safety net raises the
	// fence once the rotation ends. A writable server always gets the
	// write, bounded by the server's 2s lock wait.
	fenceCtx, cancelFence := context.WithTimeout(ctx, SafetyNetMySQLTimeout)
	out, err := s.mysql.FenceSuperReadOnly(fenceCtx, mysql.FencePrecautionary)
	cancelFence()
	s.safetyNetFence, s.safetyNetFenceRan = out, true
	fenced := out.Fenced()
	switch {
	case fenced:
		s.logger.Info("safety net: set super_read_only=ON as precaution on startup")
	case out.Kind == mysql.FenceDeferredRotation:
		s.logger.Info("safety net: master key rotation running; super_read_only deferred",
			"site", cfg.MySite, "sessions", out.RotationSessions)
	default:
		s.safetyNetConnRefused = errors.Is(err, syscall.ECONNREFUSED)
		s.logger.Warn("safety net: could not set initial super_read_only; the fencing monitor will retry",
			"error", err, "timeout", SafetyNetMySQLTimeout, "outcome", string(out.Kind), "readOnly", startupReadOnly(out))
	}

	sent := s.now()
	answer, err := s.queryActiveSite(ctx, cfg)
	activeSite := answer.ActiveSite
	if err == nil && s.fencing != nil {
		// The operator watch runs only for an operator that speaks protocol
		// 3; this answer tells it before the monitor's first tick does.
		s.fencing.noteOperatorProtocol(0, answer.Protocol)
		// The answer renews the lease as the monitor's would, from the
		// request's send: without a startup grace (an unconfirmed fence on
		// a server that may be writable) a confirmed primary keeps it.
		s.fencing.NoteStartupAnswer(answer, sent)
	}

	// Seed the shared topology cache with the operator's answer, fenced or
	// not — including demote-only answers (ActiveSite == "" with Demotes set).
	// The fencing monitor re-polls on its own cadence, but this guarantees
	// the cache is warm from the first tick onward and gives peers a usable
	// relayed view immediately.
	if err == nil && (activeSite != "" || len(answer.Demotes) > 0) && s.topology != nil {
		s.topology.SetView(TopologySnapshot{
			ActiveSite: activeSite,
			ActivePod:  answer.ActivePod,
			Demotes:    answer.Demotes,
			Protocol:   answer.Protocol,
			ObservedAt: s.now(),
			// A relay of an unaccepted answer that names no pod renews no
			// lease (relayRenewsLease).
			Unaccounted: !answer.ReportAccepted(),
		})
	}

	if !fenced {
		return false
	}

	if err != nil {
		s.logger.Warn("safety net: could not query active site, staying fenced", "error", err)
		return true
	}

	if activeSite == "" {
		s.logger.Info("safety net: no active site reported by operator, staying fenced")
		return true
	}

	if cfg.MySite != activeSite {
		s.logger.Info("safety net: confirmed standby site, staying fenced",
			"site", cfg.MySite, "activeSite", activeSite)
		return true
	}

	if _, demoted := answer.DemotionOf(cfg.MySite); demoted {
		s.logger.Info("safety net: the operator is failing over away from this site, staying fenced",
			"site", cfg.MySite)
		return true
	}

	// The operator names the pod of this site it last observed writable:
	// another pod (the old pod of a replaced primary, or a replacement it
	// has not promoted) stays fenced.
	if pod := reportedPod(cfg); !PodMatches(answer.ActivePod, pod) {
		s.logger.Info("safety net: the operator names another pod of this site active, staying fenced",
			"site", cfg.MySite, "activePod", answer.ActivePod)
		return true
	}

	// The operator recorded nothing from a report it did not accept, so it
	// does not account for a clear this answer would start (its safety-net
	// clear bound): an unaccepted answer never clears the fence. A lone
	// primary left fenced is lifted by the operator's re-assert.
	if !answer.ReportAccepted() {
		s.logger.Info("safety net: the operator did not accept this sidecar's report; staying fenced",
			"site", cfg.MySite, "reason", answer.RejectReason)
		return true
	}

	// We are the active site — clear the fence so the primary can accept writes.
	s.logger.Info("safety net: this is the active site, clearing super_read_only", "site", cfg.MySite)
	clearCtx, cancelClear := context.WithTimeout(ctx, SafetyNetMySQLTimeout)
	defer cancelClear()
	if err := s.mysql.ClearSuperReadOnly(clearCtx); err != nil {
		s.logger.Error("safety net: failed to clear super_read_only on active site", "error", err)
		return false
	}
	if s.fencing != nil {
		s.fencing.ObserveWritable()
	}
	return true
}

// now is the fencing monitor's clock when one is attached, so what the
// startup safety net records for the monitor (the lease's renewal, the
// view's observation) is on the clock the monitor compares it with.
func (s *Server) now() time.Time {
	if s.fencing != nil {
		return s.fencing.clock.Now()
	}
	return time.Now()
}

// startupReadOnly is the read_only the startup fence read: "ON", "OFF",
// or "unknown" when its probe failed.
func startupReadOnly(out mysql.FenceOutcome) string {
	switch {
	case !out.Probed:
		return "unknown"
	case out.ReadOnly:
		return "ON"
	}
	return "OFF"
}

// startupTiming is the fence timing the startup request reports: the
// monitor's, or, without one, the configuration's as the monitor would
// clamp it.
func (s *Server) startupTiming(cfg *Config) FenceTiming {
	if s.fencing != nil {
		return s.fencing.timing
	}
	peers := 0
	for _, p := range cfg.PeerAddresses {
		if p != "" {
			peers++
		}
	}
	return NewFenceTiming(cfg.LeaseTimeout, cfg.PeerCheckInterval, peers)
}

// StartupRequestTimeout bounds the startup safety net's /active-site
// request: an answer later than that is abandoned, so the operator knows
// when an answer it served can no longer start a clear.
const StartupRequestTimeout = 2 * time.Second

// startupOperatorClient is the operator client of the startup request: one
// with its own transport that shares the fencing monitor's token file and
// acceptance record, or one of its own without a monitor. Never
// http.DefaultClient: the request carries the aux token, which must not
// follow a redirect.
func (s *Server) startupOperatorClient() *operatorClient {
	if s.fencing != nil {
		return s.fencing.opClient.withOwnTransport()
	}
	if c := s.startupClient.Load(); c != nil {
		return c
	}
	c := newOperatorClient(nil, auxTokenFile(), s.logger, nil)
	if !s.startupClient.CompareAndSwap(nil, c) {
		return s.startupClient.Load()
	}
	return c
}

func (s *Server) queryActiveSite(ctx context.Context, cfg *Config) (ActiveSiteAnswer, error) {
	reqCtx, cancel := context.WithTimeout(ctx, StartupRequestTimeout)
	defer cancel()

	// The startup request reports this sidecar's identity, so the operator
	// counts it as the site's contact like the monitor's requests.
	report := &SidecarReport{Site: cfg.MySite, Protocol: FenceProtocol, Pod: reportedPod(cfg)}
	s.startupTiming(cfg).reportInto(report)
	url := activeSiteURL(cfg.BloodravenAddress, cfg.PodNamespace, cfg.FailoverGroup, report)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return ActiveSiteAnswer{}, fmt.Errorf("create request: %w", err)
	}

	client := s.startupOperatorClient()
	resp, err := client.do(req)
	if err != nil {
		return ActiveSiteAnswer{}, fmt.Errorf("request operator: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		var result ActiveSiteAnswer
		if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
			return ActiveSiteAnswer{}, fmt.Errorf("decode response: %w", err)
		}
		client.noteAnswer(result, cfg.BloodravenAddress)
		return result, nil
	case http.StatusServiceUnavailable:
		return ActiveSiteAnswer{}, fmt.Errorf("operator not ready (503)")
	case http.StatusNotFound:
		return ActiveSiteAnswer{}, fmt.Errorf("failover group %s/%s not found (404)", cfg.PodNamespace, cfg.FailoverGroup)
	default:
		return ActiveSiteAnswer{}, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
}

func (s *Server) handleBinlogSealEvidence(w http.ResponseWriter, r *http.Request) {
	source, ok := s.archiver.(interface {
		BinlogSealEvidence(context.Context, string, string) (*mysql.BinlogSealEvidence, error)
	})
	if !ok {
		http.Error(w, "seal evidence unavailable", http.StatusServiceUnavailable)
		return
	}
	name, token := r.URL.Query().Get("file"), r.URL.Query().Get("token")
	if (name == "") != (token == "") || len(name) > 255 || len(token) > 128 || (name != "" && !isPlainFileName(name)) {
		http.Error(w, "invalid file or token", http.StatusBadRequest)
		return
	}
	if !s.sealRead.CompareAndSwap(false, true) {
		http.Error(w, "seal evidence read in progress", http.StatusTooManyRequests)
		return
	}
	defer s.sealRead.Store(false)
	timeout := 2 * time.Second
	if name != "" {
		timeout = mysql.BinlogSealEvidenceTimeout
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(timeout + time.Second))
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	evidence, err := source.BinlogSealEvidence(ctx, name, token)
	if err != nil {
		s.logger.Debug("binlog seal evidence unavailable", "file", name, "error", err)
		http.Error(w, "seal evidence unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(evidence)
}
