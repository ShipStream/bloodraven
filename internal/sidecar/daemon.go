package sidecar

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"
)

// daemonMySQL is the local MySQL surface the sidecar's services share.
// *LiveMysql implements it.
type daemonMySQL interface {
	mysqlQuerier
	Fencer
	keyringQuerier
}

// daemonOptions are test seams for runDaemon. Zero values select the
// production behaviour.
type daemonOptions struct {
	listener       net.Listener
	newStore       ArchiveStoreFactory
	storeRetryWait func(ctx context.Context, d time.Duration) bool
	runArchiver    func(ctx context.Context, a *BinlogArchiver)
	// killer ends mysqld when a required fence does not land. RunDaemon
	// sets the /proc killer; tests leave it nil, so nothing on the host
	// running them is ever signalled.
	killer MySQLDKiller
	// terminate begins the sidecar's termination when it is closed (the
	// first SIGTERM); nil never does.
	terminate <-chan struct{}
	// metricsListener, when set, is the listener the /metrics server uses
	// instead of binding cfg.MetricsAddr.
	metricsListener net.Listener
	// metricsDB, when set, is what the MySQL status sampler queries
	// instead of a pool opened from cfg.MysqlDSN.
	metricsDB statusSampleDB
}

// RunDaemon wires and runs the sidecar's services until ctx is cancelled,
// the HTTP server fails, or a termination begun by closing terminate (the
// first SIGTERM, see HandleShutdownSignals) ends. It returns an error,
// already logged, only for operator-rendered configuration it cannot act
// on, before any service starts.
//
// The HTTP server starts first and nothing optional can stop the rest
// from starting: readiness, the startup safety net and the fencing
// monitor run whether or not the PITR archive store can be built (see
// ArchiverSupervisor).
//
// A termination does not stop anything at once: the fencing monitor, its
// watchdog and operator watch, and the HTTP server keep running until the
// monitor has reported that this pod's mysqld stopped, or its cap
// (FencingMonitor.BeginTermination). Cancelling ctx (a second signal) stops
// everything at once.
func RunDaemon(ctx context.Context, terminate <-chan struct{}, cfg *Config, mysql *LiveMysql, logger *slog.Logger) error {
	return runDaemon(ctx, cfg, mysql, logger, daemonOptions{killer: &ProcKiller{}, terminate: terminate})
}

// unknownPodName is ConfigFromEnv's PodName when MY_POD_NAME is not set.
const unknownPodName = "unknown"

// reportedPod is the pod name the sidecar reports to the operator: none
// when MY_POD_NAME is not set, since a placeholder shared by every pod
// would bind fence evidence to all of them.
func reportedPod(cfg *Config) string {
	if cfg.PodName == unknownPodName {
		return ""
	}
	return cfg.PodName
}

func runDaemon(ctx context.Context, cfg *Config, mysql daemonMySQL, logger *slog.Logger, opts daemonOptions) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Optional binlog archiver, supervised so an archive store that
	// cannot be built leaves the sidecar serving. Built before the HTTP
	// server so the server can expose its Snapshot() via /archiver/status.
	var archiver *ArchiverSupervisor
	if cfg.PITR != nil {
		retention, err := retentionClientFromEnv(cfg)
		if err != nil {
			logger.Error("parse BLOODRAVEN_PITR_RETENTION_INTERVAL",
				"value", os.Getenv("BLOODRAVEN_PITR_RETENTION_INTERVAL"), "error", err)
			return fmt.Errorf("parse BLOODRAVEN_PITR_RETENTION_INTERVAL: %w", err)
		}
		archiver = NewArchiverSupervisor(cfg.PITR, cfg.MySite, mysql, opts.newStore, logger)
		if opts.storeRetryWait != nil {
			archiver.wait = opts.storeRetryWait
		}
		if opts.runArchiver != nil {
			archiver.runArchiver = opts.runArchiver
		}
		if retention != nil {
			archiver.SetConfigure(func(a *BinlogArchiver) {
				a.SetRetentionClient(retention.BloodravenAddress, retention.Namespace,
					retention.FailoverGroup, retention.ArchiveID, retention.Interval)
			})
		}
	}

	// Shared topology cache: written by the fencing monitor (from
	// operator /active-site polls and peer-relay reads) and served
	// by the HTTP server for peers' /peer/active-site requests.
	topology := &TopologyCache{}

	// Optional encryption-at-rest keyring agent. Built before the HTTP
	// server so /keyring/status can serve its Snapshot().
	var keyringAgent *KeyringAgent
	if cfg.Keyring != nil {
		var err error
		keyringAgent, err = NewKeyringAgent(cfg.Keyring, cfg, mysql, logger)
		if err != nil {
			logger.Error("unable to configure keyring agent", "error", err)
			return err
		}
		keyringAgent.WithTopology(topology)
		logger.Info("keyring agent enabled",
			"path", cfg.Keyring.Path,
			"escrowArmed", cfg.Keyring.EscrowArmed,
			"rotate", cfg.Keyring.Rotate,
		)
	}

	srv := NewServer(mysql, cfg.ListenAddr, logger)
	srv.SetTopology(topology)
	if archiver != nil {
		srv.SetArchiver(archiver)
	}
	if keyringAgent != nil {
		srv.SetKeyring(keyringAgent)
	}

	// Create the fencing monitor. Construction touches nothing external;
	// it is attached to the server before the server starts because
	// /status and /livez read it.
	fm := NewFencingMonitor(
		mysql,
		cfg.BloodravenAddress,
		cfg.PeerAddresses,
		cfg.PeerCheckInterval,
		cfg.LeaseTimeout,
		logger,
	).WithTopology(cfg.MySite, cfg.PodNamespace, cfg.FailoverGroup, topology).
		WithSafetyNet(mysql).
		WithPod(reportedPod(cfg))
	if opts.killer != nil {
		fm.WithKiller(opts.killer)
	}
	srv.SetFencing(fm)
	if keyringAgent != nil {
		// The sidecar's own master key rotations (the bootstrap, the
		// legacy rotate request) wait while a fence is owed, and report
		// themselves to the monitor.
		keyringAgent.WithFenceState(fm)
	}

	// Run the HTTP server, fencing monitor, and the optional archiver
	// and keyring agent concurrently. The HTTP server failing cancels
	// the shared context, bringing the others down cleanly.
	var wg sync.WaitGroup

	// The HTTP server starts before anything that talks to MySQL, so
	// the liveness probe and peers get answers while MySQL is down or
	// hung. Nothing it serves depends on the safety net having run.
	wg.Add(1)
	go func() {
		defer wg.Done()
		var err error
		if opts.listener != nil {
			err = srv.Serve(ctx, opts.listener)
		} else {
			err = srv.Run(ctx)
		}
		if err != nil {
			logger.Error("HTTP server error", "error", err)
			cancel()
		}
	}()

	// Run the startup safety net (it also seeds the topology cache). It
	// is bounded, so a hung mysqld cannot hold startup here. If it could
	// not settle, the monitor finishes it once MySQL answers.
	handOffSafetyNet(srv, fm, srv.RunSafetyNet(ctx, cfg))
	wg.Add(4)
	go func() {
		defer wg.Done()
		fm.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		fm.RunWatchdog(ctx)
	}()
	go func() {
		defer wg.Done()
		fm.RunOperatorWatch(ctx)
	}()
	go func() {
		defer wg.Done()
		awaitTermination(ctx, opts.terminate, fm, cancel, logger)
	}()

	if archiver != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			archiver.Run(ctx)
		}()
	}

	if keyringAgent != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			keyringAgent.Run(ctx)
		}()
	}

	if cfg.MetricsAddr != "" {
		startSidecarMetrics(ctx, &wg, cfg, logger, opts)
	}

	wg.Wait()
	return nil
}

// startSidecarMetrics starts the /metrics server on cfg.MetricsAddr and the
// MySQL status sampler that feeds it, both until ctx ends. Neither can
// stop the sidecar: a sampler pool that cannot be opened leaves the
// registry without MySQL series, and a listener that cannot bind is only
// logged (runSidecarMetrics).
func startSidecarMetrics(ctx context.Context, wg *sync.WaitGroup, cfg *Config, logger *slog.Logger, opts daemonOptions) {
	db := opts.metricsDB
	if db == nil {
		opened, err := openMySQLStatusDB(cfg.MysqlDSN)
		if err != nil {
			logger.Error("sidecar metrics: mysql status sampler not started", "addr", cfg.MetricsAddr, "error", err)
		} else {
			db = opened
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-ctx.Done()
				_ = opened.Close()
			}()
		}
	}
	var sampler *mysqlStatusSampler
	if db != nil {
		sampler = newMySQLStatusSampler(db, cfg.FailoverGroup, cfg.MySite, logger)
		wg.Add(1)
		go func() {
			defer wg.Done()
			sampler.Run(ctx)
		}()
	}
	reg := newSidecarRegistry(sampler)
	wg.Add(1)
	go func() {
		defer wg.Done()
		runSidecarMetrics(ctx, cfg.MetricsAddr, opts.metricsListener, reg, logger)
	}()
}

// handOffSafetyNet hands the startup safety net's outcome to the fencing
// monitor and seeds its lease, before the monitor and its watchdog start
// (the watchdog must not start against an unseeded lease). settled is
// RunSafetyNet's result.
func handOffSafetyNet(srv *Server, fm *FencingMonitor, settled bool) {
	if !settled {
		deferred, out := srv.SafetyNetDeferred()
		switch {
		case deferred:
			fm.ArmSafetyNetDeferred(out)
		case srv.SafetyNetReadOnly():
			// Read read_only=ON, fence not raised: pending, no kill.
			fm.ArmSafetyNetReadOnly()
		case srv.SafetyNetConnRefused():
			fm.ArmSafetyNetBooting()
		default:
			fm.ArmSafetyNet()
		}
	}
	if srv.StartupGraceWithheld() {
		// The startup fence did not land on a server that may be
		// writable: the lease grace would keep it unfenced past the lease
		// the operator counts, so the lease runs from the startup answer
		// (FencingMonitor.NoteStartupAnswer), or is due at once.
		fm.WithholdStartupGrace()
	}
	fm.SeedStartupGrace(fm.clock.Now())
}

// retentionClientFromEnv returns the operator-driven retention wiring,
// or nil when the identity fields it needs are not all present. Missing
// any of them simply leaves retention disabled: binlogs still upload,
// just forever. The operator gates retention by the archive this pod
// writes (BLOODRAVEN_PITR_ARCHIVE_ID), not by a profile name.
func retentionClientFromEnv(cfg *Config) (*retentionClientConfig, error) {
	archiveID := os.Getenv("BLOODRAVEN_PITR_ARCHIVE_ID")
	if archiveID == "" || cfg.BloodravenAddress == "" || cfg.PodNamespace == "" || cfg.FailoverGroup == "" {
		return nil, nil
	}
	interval := time.Hour
	if v := os.Getenv("BLOODRAVEN_PITR_RETENTION_INTERVAL"); v != "" {
		// Silently defaulting an invalid value hides operator
		// misconfiguration; fail loud so a typo doesn't quietly leave
		// retention stuck at the default hourly cadence (AUDIT L7).
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, err
		}
		interval = d
	}
	return &retentionClientConfig{
		BloodravenAddress: cfg.BloodravenAddress,
		Namespace:         cfg.PodNamespace,
		FailoverGroup:     cfg.FailoverGroup,
		ArchiveID:         archiveID,
		Interval:          interval,
	}, nil
}
