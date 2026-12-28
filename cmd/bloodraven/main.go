package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/singleflight"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/auxauth"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/leaderlease"
	"github.com/shipstream/bloodraven/internal/license"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/telemetry"
	"github.com/shipstream/bloodraven/internal/util"
)

// Version is the release this binary was built from, set with
// -ldflags "-X main.Version=<version>" (the Dockerfile's VERSION build
// argument). It is sent in the usage report and compared with the latest
// release.
var Version = "dev"

func main() {
	// Subcommand dispatcher. Each subcommand bypasses manager setup
	// and runs as a standalone process — the same binary is shipped
	// to CronJob pods, restore init containers, etc., so one image
	// covers every control-plane-adjacent workload.
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "trigger-backup":
			// Invoked by scheduled CronJob pods to POST a MysqlBackup
			// CR. See trigger.go.
			runTriggerBackup(os.Args[2:])
			return
		case "pitr-quarantine":
			if err := pitrQuarantine(context.Background(), os.Args[2:], os.Stdout, os.Stderr); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		case "dump-meta":
			// Invoked as the first PITR init container of a restore or
			// verification Job: reads the dump's @.json, @.done.json and
			// backup stamp and writes dump.json for pitr-download. See
			// dump_meta.go.
			runDumpMeta(os.Args[2:])
			return
		case "pitr-download":
			// Invoked by restore Job init containers to plan the replay
			// (internal/pitrplan) and stage the archived binlog files
			// and coverage.json into the shared emptyDir before the
			// mysqlsh container replays them. See pitr_download.go.
			runPITRDownload(os.Args[2:])
			return
		case "pitr-replay":
			// Invoked by restore.py in the mysqlsh container of an
			// initFromBackup Job, from the copy pitr-download made:
			// replays the staged binlogs through a replication channel of
			// the target. See pitr_replay.go.
			os.Exit(runPITRReplay(os.Args[2:]))
		case "trigger-verification":
			// Invoked by scheduled verification CronJob pods to POST a
			// MysqlBackupVerification CR. See trigger_verification.go.
			runTriggerVerification(os.Args[2:])
			return
		case "encrypt-upload":
			// Invoked as the main container of an encrypted backup
			// Job: reads the staged dump from the mysqlsh init
			// container, encrypts every file with AES-256-GCM, and
			// uploads the ciphertext to S3 or a PVC. See
			// encrypt_upload.go.
			runEncryptUpload(os.Args[2:])
			return
		case "backup-stamp":
			// Invoked as the backup Job's backup-stamp init container
			// (writes the dump's identity stamp before the dump) and,
			// with --end, after the dump (adds serverClock.end). See
			// backup_stamp.go.
			runBackupStamp(os.Args[2:])
			return
		case "artifact-cleanup":
			// Invoked as the main container of the MysqlBackup
			// finalizer's cleanup Job: deletes the backup artifact
			// from S3 or a PVC. See artifact_cleanup.go.
			runArtifactCleanup(os.Args[2:])
			return
		case "decrypt-download":
			// Invoked as an init container of a restore / verification
			// Job whose source backup was encrypted: downloads the
			// ciphertext prefix and decrypts it into a shared emptyDir
			// ahead of mysqlsh's loadDump. See encrypt_upload.go.
			runDecryptDownload(os.Args[2:])
			return
		case "pitr-archive-check":
			// Invoked as the container of a PITR archive check Job:
			// verifies one archive's descriptor with the candidate key
			// snapshot and reports the result on the termination log.
			// See pitr_archive_check.go.
			runPITRArchiveCheck(os.Args[2:])
			return
		}
	}

	// Flag parsing after the subcommand dispatcher so subcommand argv
	// isn't interpreted here. The Helm chart writes --leader-elect on
	// the operator deployment based on the values.leaderElection.enabled
	// knob; wiring the flag through is what makes that knob honest
	// (AUDIT H4).
	fs := flag.NewFlagSet("bloodraven", flag.ExitOnError)
	leaderElect := fs.Bool("leader-elect", true, "enable manager leader election")
	licenseToken := fs.String("license", os.Getenv("BLOODRAVEN_LICENSE"), "optional organization license JWT (public assertion, not a secret)")
	telemetryDefault, telemetryEnvErr := envBool("BLOODRAVEN_TELEMETRY", true)
	telemetryEnabled := fs.Bool("telemetry", telemetryDefault, "send the daily anonymous usage report (install ID, version, group, site and node counts); default from BLOODRAVEN_TELEMETRY. DO_NOT_TRACK=1 also turns it off. See https://bloodraven.dev/docs/configuration/usage-reporting")
	mysqlDatabaseWorkers := registerMysqlDatabaseConcurrencyFlag(fs)
	snapshotBudget := registerTenantSnapshotBudgetFlag(fs)
	auxProbeTokenFile := fs.String("aux-probe-token-file", auxauth.DefaultProbeTokenFile, "the operator's own projected ServiceAccount token of audience "+sidecar.AuxAudience+", which the aux authentication capability probe reviews")
	crdCheck := fs.String("crd-check", crdCheckEnforce, `what to do when the installed CRDs are older than this operator needs or a stored object does not fit them: "enforce" (exit) or "warn" (log and start; break-glass only)`)
	if err := fs.Parse(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "parse flags: %v\n", err)
		os.Exit(2)
	}

	logger := util.NewJSONLogger(os.Stdout, slog.LevelInfo)
	// The container's memory limit sizes the tenant snapshot budget and
	// the Go soft memory limit (90% of it unless GOMEMLIMIT is set).
	memory, err := resolveOperatorMemory(os.Getenv, cgroupMemoryFiles, snapshotBudget.bytes)
	if err != nil {
		logger.Error("refusing to start", "error", err.Error())
		os.Exit(2)
	}
	memory.apply(logger)
	telemetrySettings := telemetry.ResolveSettings(*telemetryEnabled, telemetryEnvErr, os.Getenv)
	telemetry.LogSettings(logger, telemetrySettings)
	controller.LogOperatorLicense(logger, *licenseToken, license.ProductionKey, time.Now())
	ctrl.SetLogger(zap.New(zap.UseDevMode(false)))

	scheme := k8sruntime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1beta1.AddToScheme(scheme))

	restConfig := ctrl.GetConfigOrDie()

	// Before any controller, and on every replica: the leader may be
	// writing while a standby replica checks, and the check only reads.
	// One handler for the whole process: SetupSignalHandler may be called
	// once.
	signalCtx := ctrl.SetupSignalHandler()
	newerCRDs, err := runCRDCheck(signalCtx, restConfig, *crdCheck, logger)
	if err != nil {
		logger.Error("refusing to start", "error", err.Error())
		os.Exit(1)
	}

	gracefulShutdown := leaderlease.GracefulShutdownTimeout
	mgrOptions := ctrl.Options{
		Scheme:                 scheme,
		HealthProbeBindAddress: ":8081",
		Metrics: metricsserver.Options{
			BindAddress: ":8080",
		},
		GracefulShutdownTimeout: &gracefulShutdown,
	}
	// The leader releases its Lease when it stops, so the next replica
	// takes over at once, but only once every leader-only runnable has
	// returned and no deployment API request is in flight (leaderWork).
	// Release on cancel also requires the process to exit as soon as the
	// manager returns, which the end of main does.
	leaderWork := leaderlease.NewTracker()
	var leaderLock *leaderlease.Lock
	if *leaderElect {
		leaderLock = leaderlease.Configure(&mgrOptions, "bloodraven.shipstream.io", "", leaderWork.Quiescent, logger)
	}
	baseMgr, err := ctrl.NewManager(restConfig, mgrOptions)
	if err != nil {
		logger.Error("unable to start manager", "error", err)
		os.Exit(1)
	}
	if leaderLock != nil {
		if err := leaderLock.Bind(restConfig, baseMgr); err != nil {
			logger.Error("unable to start manager", "error", err)
			os.Exit(1)
		}
	}
	// Everything added below, the controllers included, goes through the
	// tracker.
	mgr := leaderWork.Manager(baseMgr)

	// Create a typed clientset for operations that need it (e.g. node tainting).
	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		logger.Error("unable to create clientset", "error", err)
		os.Exit(1)
	}

	// Register operator metrics into controller-runtime's registry so
	// they appear on the same `/metrics` endpoint controller-runtime
	// already serves at metrics.bindAddress (default ":8080"). The
	// ctrl-runtime registry is a private prometheus.Registry distinct
	// from prometheus.DefaultRegisterer; if we registered there, our
	// custom metrics would never reach the dashboards documented at
	// charts/bloodraven/dashboards/README.md.
	metrics.Register(ctrlmetrics.Registry)

	// Create the hub for websocket connections
	hub := platform.NewHub(logger)

	// Create and register the topology manager runner.
	// This is leader-election-aware: polling and failover only run on the leader.
	recorder := mgr.GetEventRecorderFor("bloodraven")
	runner := controller.NewTopologyManagerRunner(mgr.GetClient(), clientset, hub, recorder, logger)
	// An emergency promotion clears its candidate's fence only while the
	// clears end before the lease's renew deadline, and its attempt
	// marker's stores are probed for permission every minute on the leader.
	if leaderLock != nil {
		runner.SetLeadershipCheck(leaderLock.HeldSince)
	}
	if err := mgr.Add(controller.NewAttemptStoreProbe(mgr.GetClient(), clientset.AuthorizationV1().SelfSubjectAccessReviews(), recorder, logger)); err != nil {
		logger.Error("unable to add the attempt store probe", "error", err)
		os.Exit(1)
	}
	// Dragonfly managers read the group they act on uncached: the informer
	// cache can lag the previous Dragonfly gate holder's writes.
	runner.SetAPIReader(mgr.GetAPIReader())
	deploymentLeases := controller.NewDeploymentLeaseManager(mgr.GetClient(), mgr.GetAPIReader(), recorder)
	runner.SetDeploymentLeases(deploymentLeases)
	// Admission and stability also exclude a held planned-failover claim
	// (a provisional grant or an automation hold) that status does not show.
	deploymentLeases.SetPlannedClaimHeld(runner.PlannedClaimHeld)
	deploymentLeases.SetPlannedHoldHeld(runner.PlannedHoldHeld)
	deploymentLeases.SetGroupRefusals(runner)

	// Create and register the reconciler
	tainter := platform.NewNodeTainter(clientset, logger)
	reconciler := &controller.MysqlFailoverGroupReconciler{
		Client:          mgr.GetClient(),
		APIReader:       mgr.GetAPIReader(),
		Scheme:          mgr.GetScheme(),
		Recorder:        recorder,
		Runner:          runner,
		Tainter:         tainter,
		Clientset:       clientset,
		Logger:          logger,
		OperatorLicense: *licenseToken,
		NewerCRDs:       newerCRDs,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		logger.Error("unable to create controller", "error", err)
		os.Exit(1)
	}
	// Wire the back-reference so the topology runner can call
	// reconciler.ReconcileSiteDeployment for ordered rolling updates.
	runner.SetDeploymentReconciler(reconciler)

	// Register the MysqlBackup reconciler alongside the failover-group
	// reconciler. Both share the manager, so they share leader election.
	backupReconciler := &controller.MysqlBackupReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Scheme:    mgr.GetScheme(),
		Recorder:  mgr.GetEventRecorderFor("bloodraven-backup"),
		Clientset: clientset,
	}
	if err := backupReconciler.SetupWithManager(mgr); err != nil {
		logger.Error("unable to create backup controller", "error", err)
		os.Exit(1)
	}
	if err := controller.IndexKeptBackups(context.Background(), mgr.GetFieldIndexer()); err != nil {
		logger.Error("unable to index kept backups", "error", err)
		os.Exit(1)
	}
	ctrlmetrics.Registry.MustRegister(controller.NewKeptBackupsCollector(mgr.GetCache(), mgr.Elected()))
	// mysql container shutdowns and start-to-ready times, from the pod
	// status the cache already holds. Metrics only: a failure is logged and
	// the operator starts without them.
	if err := controller.RegisterMySQLPodLifecycleObserver(signalCtx, mgr.GetCache(),
		controller.NewMySQLPodLifecycleObserver(mgr.Elected(), logger)); err != nil {
		logger.Error("unable to observe mysql pod lifecycles; restart cost metrics are not recorded", "error", err)
	}

	// Register the MysqlBackupVerification reconciler alongside the
	// backup reconciler. Verification runs are short-lived Jobs owned
	// by the verification CR; the reconciler cleans them up on
	// success and retains them on failure for inspection.
	verificationReconciler := &controller.MysqlBackupVerificationReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Scheme:    mgr.GetScheme(),
		Recorder:  mgr.GetEventRecorderFor("bloodraven-verification"),
		Clientset: clientset,
	}
	if err := verificationReconciler.SetupWithManager(mgr); err != nil {
		logger.Error("unable to create verification controller", "error", err)
		os.Exit(1)
	}

	// Register the MysqlStandbyCluster reconciler. Phase 1 ships the
	// passive bucket-discovery loop (BucketReadable + SourceConfigKnown
	// conditions). Activation (Phase 3) and continuous verification
	// (Phase 2) are follow-up PRs. See WISHLIST/#7.
	standbyReconciler := &controller.MysqlStandbyClusterReconciler{
		Client:    mgr.GetClient(),
		Scheme:    mgr.GetScheme(),
		Recorder:  mgr.GetEventRecorderFor("bloodraven-standby"),
		APIReader: mgr.GetAPIReader(),
	}
	if err := standbyReconciler.SetupWithManager(mgr); err != nil {
		logger.Error("unable to create standby controller", "error", err)
		os.Exit(1)
	}

	// Register the MysqlDatabase reconciler. This is the tenant-database
	// API: a caller with namespaced RBAC on mysqldatabases provisions a
	// database, its owning user and grant-only entries without holding a
	// MySQL credential or Secret access. It shares the admin connection
	// path with the credential reconciler by design — see
	// openAdminConnection in internal/controller/credentials.go.
	databaseReconciler := &controller.MysqlDatabaseReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorderFor("bloodraven-database"),

		MaxConcurrentReconciles: mysqlDatabaseWorkers.value,
		SnapshotMemoryBudget:    memory.snapshotBudget,
	}
	if err := databaseReconciler.SetupWithManager(mgr); err != nil {
		logger.Error("unable to create database controller", "error", err)
		os.Exit(1)
	}

	// Tell the schedule reconciler which operator image to embed into the
	// CronJob pods it creates. This can be overridden via env var to
	// support kind/k3d playground runs where the operator image tag is
	// something like "bloodraven:playground".
	operatorImage := os.Getenv("BLOODRAVEN_OPERATOR_IMAGE")
	if operatorImage == "" {
		operatorImage = "bloodraven:latest"
	}
	controller.SetOperatorImageDefaults(operatorImage, "")

	// The sidecar image a group runs when spec.sidecar.image is empty. The
	// chart renders it from sidecar.image.repository and sidecar.image.tag.
	// Without it, only groups that pin spec.sidecar.image can render.
	sidecarImage := os.Getenv("BLOODRAVEN_SIDECAR_IMAGE")
	if sidecarImage == "" {
		logger.Warn("BLOODRAVEN_SIDECAR_IMAGE is not set; groups without spec.sidecar.image cannot render their Deployments")
	}
	controller.SetSidecarImageDefault(sidecarImage)

	// Paced rollouts: a pod change this release causes is rolled one group
	// at a time (controller.RolloutPacer). The renderer identity is built
	// from the image defaults set above, so this must come after them.
	if rolloutPacingEnabled(os.Getenv("BLOODRAVEN_ROLLOUT_PACING")) {
		pacerCfg, err := rolloutPacerConfigFromEnv(os.Getenv)
		if err != nil {
			logger.Error("invalid paced rollout configuration", "error", err)
			os.Exit(1)
		}
		reconciler.RolloutPacing = true
		runner.SetRolloutPacing(true)
		pacer := controller.NewRolloutPacer(mgr.GetClient(), mgr.GetAPIReader(), recorder, logger,
			reconciler, deploymentLeases.UnstableReason, pacerCfg)
		if err := mgr.Add(pacer); err != nil {
			logger.Error("unable to add rollout pacer", "error", err)
			os.Exit(1)
		}
	} else {
		logger.Warn("paced rollouts are disabled (BLOODRAVEN_ROLLOUT_PACING): a release-driven pod change rolls every group at once")
	}

	if err := mgr.Add(runner); err != nil {
		logger.Error("unable to add topology manager runner", "error", err)
		os.Exit(1)
	}

	// The owner reference check of issue #300 (crd_check.go), on the
	// leader and beside the controllers: it only warns.
	if err := mgr.Add(ownerRefCheckRunnable(restConfig, logger)); err != nil {
		logger.Error("unable to add the owner reference check", "error", err)
		os.Exit(1)
	}

	// Add health/ready probes
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		logger.Error("unable to set up health check", "error", err)
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		logger.Error("unable to set up readyz check", "error", err)
		os.Exit(1)
	}

	// Start a separate HTTP server for websocket and status on :8082
	// (controller-runtime handles metrics on :8080 and probes on :8081)
	// Sidecar reports to /active-site are authenticated with their pods'
	// projected tokens (internal/auxauth): TokenReviews, bound to the pod
	// through the informer cache.
	auxVerifier := auxauth.NewVerifier(auxauth.Config{
		Reviews: clientset.AuthenticationV1().TokenReviews(),
		Pods:    mgr.GetClient(),
		Logger:  logger,
	})
	// The capability probe runs on the leader only (NeedLeaderElection),
	// so a failure alerts before a failover needs a fresh review. It is
	// added through mgr, leaderWork's tracking manager, so the leader
	// releases its Lease only after the probe has returned.
	if err := mgr.Add(&auxauth.Probe{
		SSAR:      clientset.AuthorizationV1().SelfSubjectAccessReviews(),
		Reviews:   clientset.AuthenticationV1().TokenReviews(),
		TokenFile: *auxProbeTokenFile,
		Verifier:  auxVerifier,
		Groups:    mgr.GetClient(),
		Recorder:  recorder,
		Logger:    logger,
	}); err != nil {
		logger.Error("unable to add the aux authentication probe", "error", err)
		os.Exit(1)
	}
	mux := newAuxMuxWithVerifier(runner, hub, mgr.GetClient(), mgr.GetAPIReader(), logger, auxVerifier)

	auxSrv := &http.Server{
		Addr:              ":8082",
		Handler:           mux,
		ReadTimeout:       15 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 16, // 64 KiB — matches net/http's default-ish cap and still fits auth headers
	}

	// Add the auxiliary HTTP server as a runnable
	if err := mgr.Add(runnableFunc(func(ctx context.Context) error {
		errCh := make(chan error, 1)
		go func() {
			logger.Info("starting auxiliary HTTP server", "addr", ":8082")
			if err := auxSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				errCh <- err
			}
			close(errCh)
		}()

		select {
		case err := <-errCh:
			return fmt.Errorf("auxiliary HTTP server failed: %w", err)
		case <-ctx.Done():
		}
		return shutdownHTTPServer(auxSrv)
	})); err != nil {
		logger.Error("unable to add auxiliary server", "error", err)
		os.Exit(1)
	}

	escrowCertFile := strings.TrimSpace(os.Getenv("BLOODRAVEN_ESCROW_TLS_CERT_FILE"))
	escrowKeyFile := strings.TrimSpace(os.Getenv("BLOODRAVEN_ESCROW_TLS_KEY_FILE"))
	deployEnabled := strings.EqualFold(strings.TrimSpace(os.Getenv("BLOODRAVEN_DEPLOY_API_ENABLED")), "true")
	if deployEnabled && (escrowCertFile == "" || escrowKeyFile == "" || !*leaderElect) {
		logger.Error("deployment API requires escrow TLS and leader election")
		os.Exit(1)
	}
	if escrowCertFile != "" || escrowKeyFile != "" {
		if escrowCertFile == "" || escrowKeyFile == "" {
			logger.Error("escrow TLS requires both certificate and key files")
			os.Exit(1)
		}
		_, err := tls.LoadX509KeyPair(escrowCertFile, escrowKeyFile)
		if err != nil {
			logger.Error("unable to load escrow TLS certificate", "error", err)
			os.Exit(1)
		}
		escrowAddr := strings.TrimSpace(os.Getenv("BLOODRAVEN_ESCROW_TLS_ADDR"))
		if escrowAddr == "" {
			escrowAddr = ":8443"
		}
		escrowMux := newEscrowMux(mgr.GetClient(), logger)
		if deployEnabled {
			deployHandler := newDeployAPI(mgr.GetAPIReader(), clientset.AuthenticationV1().TokenReviews(), deploymentLeases, runner.IsLeader, logger, strings.TrimSpace(os.Getenv("BLOODRAVEN_DEPLOY_API_AUDIENCE")))
			deployHandler.activeSample = runner.ActiveSiteSample
			// Its writes are admitted only while the runner leads, so a
			// request in flight keeps the Lease from being released.
			trackedDeploy := leaderWork.Handler(deployHandler)
			escrowMux.Handle("/deploy/v1/", trackedDeploy)
			escrowMux.Handle("/deploy/v1", trackedDeploy)
		}
		escrowSrv := &http.Server{
			Addr:              escrowAddr,
			Handler:           escrowMux,
			ReadTimeout:       15 * time.Second,
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
			MaxHeaderBytes:    1 << 16,
			TLSConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
				GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
					certificate, err := tls.LoadX509KeyPair(escrowCertFile, escrowKeyFile)
					if err != nil {
						return nil, fmt.Errorf("reload escrow TLS certificate: %w", err)
					}
					return &certificate, nil
				},
			},
		}
		if err := mgr.Add(runnableFunc(func(ctx context.Context) error {
			errCh := make(chan error, 1)
			go func() {
				logger.Info("starting keyring escrow TLS server", "addr", escrowAddr)
				if err := escrowSrv.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
					errCh <- err
				}
				close(errCh)
			}()
			select {
			case err := <-errCh:
				return fmt.Errorf("keyring escrow TLS server failed: %w", err)
			case <-ctx.Done():
			}
			return shutdownHTTPServer(escrowSrv)
		})); err != nil {
			logger.Error("unable to add keyring escrow TLS server", "error", err)
			os.Exit(1)
		}
	}

	if telemetrySettings.Enabled {
		if err := mgr.Add(&telemetry.Reporter{
			Reader:    mgr.GetAPIReader(),
			Groups:    mgr.GetClient(),
			Writer:    mgr.GetClient(),
			Logger:    logger,
			Endpoint:  telemetrySettings.Endpoint,
			Version:   Version,
			Namespace: telemetry.OperatorNamespace(os.Getenv),
		}); err != nil {
			// Only possible before Start; the operator runs without it.
			logger.Warn(msgUsageReporterNotAdded, "error", err.Error())
		}
	}

	logger.Info("starting bloodraven manager", "version", Version)
	// Nothing may run after Start returns: the Lease may already be
	// released, and another replica leading.
	if err := mgr.Start(signalCtx); err != nil {
		logger.Error("manager exited with error", "error", err)
		os.Exit(1)
	}
}

const msgUsageReporterNotAdded = "usage reporter not started"

// httpShutdownGrace bounds how long a stopping HTTP server waits for its
// requests in flight. The manager stops these servers before the leader-only
// runnables, within the same leaderlease.GracefulShutdownTimeout, so a slow
// client must not hold that budget.
const httpShutdownGrace = 2 * time.Second

// shutdownHTTPServer stops srv: it waits up to httpShutdownGrace for the
// requests in flight, then closes every connection left.
func shutdownHTTPServer(srv *http.Server) error {
	srv.SetKeepAlivesEnabled(false)
	ctx, cancel := context.WithTimeout(context.Background(), httpShutdownGrace)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		_ = srv.Close()
		if errors.Is(err, context.DeadlineExceeded) {
			return nil
		}
		return err
	}
	return nil
}

// envBool reads a boolean environment variable; unset or empty is def.
func envBool(name string, def bool) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return def, fmt.Errorf("%s=%q is not a boolean", name, raw)
	}
	return v, nil
}

// runnableFunc adapts a function to the manager.Runnable interface.
type runnableFunc func(ctx context.Context) error

func (f runnableFunc) Start(ctx context.Context) error {
	return f(ctx)
}

func (f runnableFunc) NeedLeaderElection() bool { return false }

// auxLoggingMiddleware emits one structured log line per request
// against the aux server (method, path, status, duration, remote IP)
// and increments Prometheus RED counters. A stuck handler or probing
// attacker otherwise produces zero signal (AUDIT M4/M6).
func auxLoggingMiddleware(logger *slog.Logger, handler string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusRecorder{ResponseWriter: rw, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		dur := time.Since(start)
		method := auxMetricMethod(r.Method)
		logger.Info("aux http",
			"method", r.Method,
			"path", r.URL.Path,
			"handler", handler,
			"status", sw.status,
			"duration_ms", dur.Milliseconds(),
			"remote", r.RemoteAddr,
		)
		metrics.HTTPRequestsTotal.WithLabelValues("aux", handler, method, metrics.StatusClass(sw.status)).Inc()
		// Skip the request-latency histogram for hijacked connections
		// (e.g. the /ws/status WebSocket): their "duration" is the whole
		// session lifetime, not request-handling latency, and would
		// otherwise swamp the aux latency percentiles. The connection is
		// still counted in HTTPRequestsTotal above.
		if !sw.hijacked {
			metrics.HTTPRequestDurationSeconds.WithLabelValues("aux", handler, method).Observe(dur.Seconds())
		}
	})
}

func auxMetricMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead, http.MethodOptions:
		return method
	default:
		return "OTHER"
	}
}

// statusRecorder captures the HTTP status so the logging middleware
// can record it. net/http doesn't offer this out of the box. It also
// notes when the connection was hijacked (WebSocket upgrade) so the
// middleware can skip the request-latency histogram for long-lived
// connections whose "duration" is really the session lifetime.
type statusRecorder struct {
	http.ResponseWriter
	status   int
	hijacked bool
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := r.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("underlying response writer does not support hijacking")
	}
	conn, rw, err := h.Hijack()
	if err == nil {
		r.hijacked = true
	}
	return conn, rw, err
}

func (r *statusRecorder) ReadFrom(src io.Reader) (int64, error) {
	if rf, ok := r.ResponseWriter.(io.ReaderFrom); ok {
		return rf.ReadFrom(src)
	}
	return io.Copy(r.ResponseWriter, src)
}

func newAuxMux(runner *controller.TopologyManagerRunner, hub *platform.Hub, k8sClient client.Reader) *http.ServeMux {
	return newAuxMuxWithLogger(runner, hub, k8sClient, k8sClient, slog.Default())
}

// newAuxMuxWithLogger serves the auxiliary endpoints. apiReader is an
// uncached reader for decisions that must not trust the informer cache
// (verification readers of a backup being deleted); nil uses k8sClient.
func newAuxMuxWithLogger(runner *controller.TopologyManagerRunner, hub *platform.Hub, k8sClient, apiReader client.Reader, logger *slog.Logger) *http.ServeMux {
	return newAuxMuxWithVerifier(runner, hub, k8sClient, apiReader, logger, nil)
}

// newAuxMuxWithVerifier is newAuxMuxWithLogger with the verifier of
// /active-site reports. A nil verifier accepts no report (fail closed):
// every caller still gets its answer, and no report is evidence.
func newAuxMuxWithVerifier(runner *controller.TopologyManagerRunner, hub *platform.Hub, k8sClient, apiReader client.Reader, logger *slog.Logger, verifier reportVerifier) *http.ServeMux {
	if apiReader == nil {
		apiReader = k8sClient
	}
	mux := http.NewServeMux()
	mux.Handle("/healthz", auxLoggingMiddleware(logger, "healthz", http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.WriteHeader(http.StatusOK)
		_, _ = rw.Write([]byte("ok"))
	})))
	mux.Handle("/readyz", auxLoggingMiddleware(logger, "readyz", http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.WriteHeader(http.StatusOK)
		_, _ = rw.Write([]byte("ok"))
	})))
	mux.Handle("/status", auxLoggingMiddleware(logger, "status", http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		statuses := runner.AllStatuses()
		if len(statuses) == 0 {
			json.NewEncoder(rw).Encode(map[string]string{"status": "no active failover groups"})
			return
		}
		json.NewEncoder(rw).Encode(statuses)
	})))
	mux.Handle("/active-site", auxLoggingMiddleware(logger, "active-site", newActiveSiteHandler(runner, verifier)))
	// Retention requires GTID lower bounds from every retained backup. Legacy
	// clients receive no cutoff, preventing unsafe time-only deletion during skew.
	// AUDIT H2: informer reads, bounded deferral caching and singleflight avoid
	// live API LISTs. Validate the PITR group before applying a per-caller IP
	// limit: query keys cannot reserve another site's admission. Never cache
	// positive delete authority, which could hide a newly observed older backup.
	pitrCache := newPITRCutoffCache(30 * time.Second)
	pitrCallers := newPITRCallerLimiter(30 * time.Second)
	var pitrLookups singleflight.Group
	mux.Handle("/pitr-cutoff", auxLoggingMiddleware(logger, "pitr-cutoff", http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		ns := r.URL.Query().Get("namespace")
		group := r.URL.Query().Get("group")
		archive := r.URL.Query().Get("archive")
		if ns == "" || group == "" || archive == "" {
			rw.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(rw).Encode(map[string]string{"error": "namespace, group, and archive query parameters are required"})
			return
		}
		// Guard against callers (notably tests) that build the mux
		// without a real client. Returning 503 keeps the contract
		// consistent with other "operator not ready" responses.
		if k8sClient == nil {
			rw.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(rw).Encode(map[string]string{"error": "operator k8s client not configured"})
			return
		}
		if r.URL.Query().Get("coverage") != sidecar.PITRGTIDCoverageProtocol {
			_ = json.NewEncoder(rw).Encode(map[string]any{"namespace": ns, "group": group, "archive": archive})
			return
		}
		// The informer GET rejects junk keys without allocating reservations or
		// scanning backups. The archive must be one this group creates at one
		// of its bound destinations (Δ12): the ID is derived from the group's
		// UID, so another group's archive, or a copy, is refused.
		groupCtx, groupCancel := context.WithTimeout(r.Context(), 5*time.Second)
		var mfg v1beta1.MysqlFailoverGroup
		groupErr := k8sClient.Get(groupCtx, types.NamespacedName{Namespace: ns, Name: group}, &mfg)
		groupCancel()
		if groupErr != nil {
			status := http.StatusInternalServerError
			if apierrors.IsNotFound(groupErr) {
				status = http.StatusNotFound
			}
			rw.WriteHeader(status)
			_ = json.NewEncoder(rw).Encode(map[string]any{"error": "PITR group unavailable"})
			return
		}
		if !controller.PITRRetentionArchiveAllowed(&mfg, archive) {
			rw.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(rw).Encode(map[string]any{"error": "PITR archive is not one of this group's archives"})
			return
		}
		if cached, ok := pitrCache.get(ns, group, archive); ok {
			_ = json.NewEncoder(rw).Encode(cached)
			return
		}
		if !pitrCallers.admit(r.RemoteAddr) {
			rw.Header().Set("Retry-After", "30")
			rw.WriteHeader(http.StatusTooManyRequests)
			_ = json.NewEncoder(rw).Encode(map[string]any{"error": "PITR cutoff caller rate limited"})
			return
		}
		result, _, _ := pitrLookups.Do(pitrCache.key(ns, group, archive), func() (any, error) {
			if cached, ok := pitrCache.get(ns, group, archive); ok {
				return pitrLookupResult{http.StatusOK, cached}, nil
			}
			// One caller disconnecting must not cancel a shared lookup used by
			// another site. The lookup retains its own bounded deadline.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
			defer cancel()
			resp, err := resolvePITRCutoff(ctx, k8sClient, apiReader, ns, group, archive)
			if err != nil {
				return pitrLookupResult{http.StatusInternalServerError, map[string]any{"error": "internal error resolving PITR cutoff"}}, nil
			}
			if resp["cutoffTime"] == nil {
				pitrCache.set(ns, group, archive, resp)
			}
			return pitrLookupResult{http.StatusOK, resp}, nil
		})
		lookup := result.(pitrLookupResult)
		rw.WriteHeader(lookup.status)
		json.NewEncoder(rw).Encode(lookup.body)
	})))
	mux.Handle("/ws/status", auxLoggingMiddleware(logger, "ws-status", http.HandlerFunc(hub.HandleWS)))
	mux.Handle("/", auxLoggingMiddleware(logger, "notfound", http.NotFoundHandler()))
	return mux
}

func newEscrowMux(k8sClient client.Client, logger *slog.Logger) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/keyring/escrow", auxLoggingMiddleware(logger, "keyring-escrow",
		controller.NewKeyringEscrowHandler(k8sClient, logger)))
	mux.Handle("/", auxLoggingMiddleware(logger, "notfound", http.NotFoundHandler()))
	return mux
}

// rolloutPacingEnabled reads BLOODRAVEN_ROLLOUT_PACING: pacing is on unless
// the value is an explicit "false", "0" or "off".
func rolloutPacingEnabled(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "false", "0", "off", "no":
		return false
	}
	return true
}

// rolloutPacerConfigFromEnv reads the pacer's durations
// (BLOODRAVEN_ROLLOUT_SOAK, _STALL_AFTER, _START_GRACE). An unset or empty
// variable takes the default; "0" is valid for the soak only.
func rolloutPacerConfigFromEnv(getenv func(string) string) (controller.RolloutPacerConfig, error) {
	var cfg controller.RolloutPacerConfig
	for _, f := range []struct {
		name      string
		dst       *time.Duration
		allowZero bool
	}{
		{"BLOODRAVEN_ROLLOUT_SOAK", &cfg.Soak, true},
		{"BLOODRAVEN_ROLLOUT_STALL_AFTER", &cfg.StallAfter, false},
		{"BLOODRAVEN_ROLLOUT_START_GRACE", &cfg.StartGrace, false},
	} {
		raw := strings.TrimSpace(getenv(f.name))
		if raw == "" {
			continue
		}
		d, err := time.ParseDuration(raw)
		if err != nil {
			return cfg, fmt.Errorf("%s=%q: %w", f.name, raw, err)
		}
		if d < 0 || d == 0 && !f.allowZero {
			return cfg, fmt.Errorf("%s=%q: must be greater than zero", f.name, raw)
		}
		if d == 0 {
			// The config's zero means "default"; a negative soak means none.
			d = -1
		}
		*f.dst = d
	}
	return cfg, nil
}
