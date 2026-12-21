package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/util"
)

func main() {
	logger := util.NewJSONLogger(os.Stdout, slog.LevelInfo)

	cfg, err := sidecar.ConfigFromEnv()
	if err != nil {
		logger.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	logger = logger.With("pod", cfg.PodName)
	logger.Info("sidecar starting",
		"listenAddr", cfg.ListenAddr,
		"peerAddresses", cfg.PeerAddresses,
		"bloodravenAddress", cfg.BloodravenAddress,
		"leaseTimeout", cfg.LeaseTimeout,
		"peerCheckInterval", cfg.PeerCheckInterval,
		"site", cfg.MySite,
		"namespace", cfg.PodNamespace,
		"fg", cfg.FailoverGroup,
	)

	mysql, err := sidecar.NewLiveMysqlFromDSN(cfg.MysqlDSN)
	if err != nil {
		logger.Error("failed to connect to mysql", "error", err)
		os.Exit(1)
	}
	defer mysql.Close()

	// The first SIGTERM or SIGINT begins the sidecar's termination: it keeps
	// fencing until it has reported that this pod's mysqld stopped (or a
	// cap). A second one stops it at once.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	terminate := make(chan struct{})
	go sidecar.HandleShutdownSignals(ctx, sigCh, terminate, cancel, logger)

	// RunDaemon logs its own startup errors. An archive store that
	// cannot be built is not one of them: the sidecar keeps serving
	// readiness and fencing and retries the store in the background.
	if err := sidecar.RunDaemon(ctx, terminate, cfg, mysql, logger); err != nil {
		os.Exit(1)
	}
	logger.Info("sidecar stopped")
}
