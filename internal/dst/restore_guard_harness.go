package dst

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

var restoreGuardImageOnce sync.Once

func ensureRestoreGuardImageDefault() {
	restoreGuardImageOnce.Do(func() {
		ctrllog.SetLogger(logr.Discard())
		controller.SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	})
}

const (
	restoreGuardNamespace = "ns"
	restoreGuardGroupName = "lion"
	restoreGuardUID       = types.UID("restore-guard-uid-1")
	restoreGuardStep      = 5 * time.Second
	restoreGuardBaseGTID  = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1-100"
	restoreGuardSeedGTID  = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1-10"
)

// RestoreGuardResult summarizes what a restore-guard crash-table trial did.
type RestoreGuardResult struct {
	WriteAheads       int
	StatusLosses      int
	OperatorRestarts  int
	WriteCrashes      int
	PrimaryRestarts   int
	FailedLoaders     int
	DuplicateLoaders  int
	LostJobs          int
	AcceptWhileRun    int
	Repairs           int
	Accepts           int
	Transitions       map[string]int
	CrashKinds        []string
	AuthorizedRelease bool
	Log               []string
}

// restoreSimMySQL is a deterministic, thread-safe MySQL site model that
// implements mysql.Checker, mysql.RestoreFencer, and mysql.ReplicaIOStopper.
type restoreSimMySQL struct {
	mu             sync.Mutex
	site           string
	host           string
	readOnly       bool
	superReadOnly  bool
	offlineMode    bool
	eventScheduler string
	eventWorkers   int
	ioRunning      bool
	sqlRunning     bool
	sourceHost     string
	gtidExecuted   string
	recloneCalled  bool
}

var (
	_ mysql.Checker          = (*restoreSimMySQL)(nil)
	_ mysql.RestoreFencer    = (*restoreSimMySQL)(nil)
	_ mysql.ReplicaIOStopper = (*restoreSimMySQL)(nil)
)

func (m *restoreSimMySQL) CheckReadOnly(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.readOnly, nil
}

func (m *restoreSimMySQL) Promote(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.superReadOnly = false
	m.readOnly = false
	m.ioRunning = false
	m.sqlRunning = false
	return nil
}

func (m *restoreSimMySQL) Close() error { return nil }

func (m *restoreSimMySQL) SetSuperReadOnly(_ context.Context, on bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.superReadOnly = on
	if on {
		m.readOnly = true
	}
	return nil
}

func (m *restoreSimMySQL) KillAppConnections(context.Context) (int, error) { return 0, nil }

func (m *restoreSimMySQL) StopReplica(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ioRunning = false
	m.sqlRunning = false
	return nil
}

func (m *restoreSimMySQL) ResetReplicaAll(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ioRunning = false
	m.sqlRunning = false
	m.sourceHost = ""
	return nil
}

func (m *restoreSimMySQL) SetReadOnly(_ context.Context, on bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.readOnly = on
	if !on {
		m.superReadOnly = false
	}
	return nil
}

func (m *restoreSimMySQL) ShowReplicaStatus(context.Context) (*mysql.ReplicaStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sourceHost == "" {
		return nil, nil
	}
	return &mysql.ReplicaStatus{
		IORunning:        m.ioRunning,
		SQLRunning:       m.sqlRunning,
		SourceHost:       m.sourceHost,
		ExecutedGtidSet:  m.gtidExecuted,
		RetrievedGtidSet: m.gtidExecuted,
	}, nil
}

func (m *restoreSimMySQL) ChangeReplicationSource(_ context.Context, opts mysql.ReplicationSourceOpts) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sourceHost = opts.Host
	return nil
}

func (m *restoreSimMySQL) StartReplica(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ioRunning = true
	m.sqlRunning = true
	return nil
}

func (m *restoreSimMySQL) WaitForRelayLogDrain(context.Context, time.Duration) error { return nil }

func (m *restoreSimMySQL) GetGtidExecuted(context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.gtidExecuted, nil
}

func (m *restoreSimMySQL) FlushBinaryLogs(context.Context) error { return nil }

func (m *restoreSimMySQL) RotateBinaryLog(context.Context) (string, error) {
	return "mysql-bin.000002", nil
}

func (m *restoreSimMySQL) PinSession(context.Context) (mysql.Session, error) {
	return &restoreSimSession{m: m}, nil
}

func (m *restoreSimMySQL) EnsureClonePlugin(context.Context) error         { return nil }
func (m *restoreSimMySQL) SetCloneDonorList(context.Context, string) error { return nil }
func (m *restoreSimMySQL) CloneInstance(context.Context, string, string, string, bool, int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recloneCalled = true
	return nil
}
func (m *restoreSimMySQL) CloneStatus(context.Context) (*mysql.CloneStatus, error) { return nil, nil }
func (m *restoreSimMySQL) EnsurePartialRevokes(context.Context) error              { return nil }

// mysql.RestoreFencer methods:

func (m *restoreSimMySQL) MissingRestoreFencePrivileges(context.Context) ([]string, error) {
	return nil, nil
}

func (m *restoreSimMySQL) GetOfflineMode(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.offlineMode, nil
}

func (m *restoreSimMySQL) SetOfflineMode(_ context.Context, on bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.offlineMode = on
	return nil
}

func (m *restoreSimMySQL) GetEventScheduler(context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.eventScheduler, nil
}

func (m *restoreSimMySQL) SetEventScheduler(_ context.Context, val string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.eventScheduler = val
	return nil
}

func (m *restoreSimMySQL) DrainEventWorkers(context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.eventWorkers = 0
	return 0, nil
}

func (m *restoreSimMySQL) EvictSessions(context.Context, []string) (int, []string, error) {
	return 0, nil, nil
}

// mysql.ReplicaIOStopper methods:

func (m *restoreSimMySQL) MissingReplicaIOStopPrivileges(context.Context) ([]string, error) {
	return nil, nil
}

func (m *restoreSimMySQL) StopReplicaIOThread(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ioRunning = false
	return nil
}

type restoreSimSession struct{ m *restoreSimMySQL }

func (s *restoreSimSession) StopReplica(ctx context.Context) error { return s.m.StopReplica(ctx) }
func (s *restoreSimSession) ResetReplicaAll(ctx context.Context) error {
	return s.m.ResetReplicaAll(ctx)
}
func (s *restoreSimSession) SetReadOnly(ctx context.Context, on bool) error {
	return s.m.SetReadOnly(ctx, on)
}
func (s *restoreSimSession) SetSuperReadOnly(ctx context.Context, on bool) error {
	return s.m.SetSuperReadOnly(ctx, on)
}
func (s *restoreSimSession) CheckReadOnly(ctx context.Context) (bool, error) {
	return s.m.CheckReadOnly(ctx)
}
func (s *restoreSimSession) CheckSuperReadOnly(ctx context.Context) (bool, error) {
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	return s.m.superReadOnly, nil
}
func (s *restoreSimSession) GetGtidExecuted(ctx context.Context) (string, error) {
	return s.m.GetGtidExecuted(ctx)
}
func (s *restoreSimSession) ShowReplicaStatus(ctx context.Context) (*mysql.ReplicaStatus, error) {
	return s.m.ShowReplicaStatus(ctx)
}

// HasUserSchemas is not read in these trials: they model no fresh server.
func (s *restoreSimSession) HasUserSchemas(context.Context) (bool, error) {
	return false, mysql.ErrSessionUnsupported
}
func (s *restoreSimSession) ChangeReplicationSource(ctx context.Context, opts mysql.ReplicationSourceOpts) error {
	return s.m.ChangeReplicationSource(ctx, opts)
}
func (s *restoreSimSession) StartReplica(ctx context.Context) error { return s.m.StartReplica(ctx) }
func (s *restoreSimSession) KillAppConnections(ctx context.Context) (int, error) {
	return s.m.KillAppConnections(ctx)
}
func (s *restoreSimSession) ReadGTIDSnapshot(ctx context.Context) (mysql.GTIDSnapshot, error) {
	gtid, err := s.m.GetGtidExecuted(ctx)
	return mysql.GTIDSnapshot{ServerUUID: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", GtidExecuted: gtid}, err
}
func (s *restoreSimSession) Close() error { return nil }

// restoreCrashArmed controls the API write crash injector for the active
// operator process.
type restoreCrashArmed struct {
	remaining int
	preApply  bool
	down      int
}

type restoreLoaderState struct {
	jobName   string
	podName   string
	createdAt int
	outcome   restoreLoaderKind
	runSteps  int
	finished  bool
}

type restoreGuardSim struct {
	trial   Trial
	capture bool
	logger  *slog.Logger
	clk     *clock.FakeClock
	scheme  *runtime.Scheme

	// rawClient talks directly to the fake API server without crash injection
	// (used by the simulation driver and invariant checker).
	rawClient client.WithWatch
	// opClient wraps rawClient with the crash interceptor for the current
	// operator process.
	opClient client.WithWatch

	// Operator process state (recreated on every restart).
	reconciler *controller.MysqlFailoverGroupReconciler
	runner     *controller.TopologyManagerRunner
	tm         *controller.TopologyManager
	opDead     bool
	opDeadTill int
	curStep    int

	// Crash injector state.
	crashMu sync.Mutex
	crash   *restoreCrashArmed

	// Simulated MySQL instances by site name.
	sites       map[string]*restoreSimMySQL
	primarySite string
	gtidSeq     int

	// Loader simulation state.
	nextOutcome  restoreLoaderKind
	nextRunSteps int
	loader       *restoreLoaderState
	podSeq       int
	confirmSeq   int

	// Ground truth for invariants.
	everWriteAhead     bool
	primaryDamaged     bool
	primaryEverFenced  bool
	peersEverStopped   bool
	authorizedRelease  bool
	releaseKind        string // "repaired" or "accepted"
	lastDamageOriginID string
	lastPhase          string

	res        RestoreGuardResult
	violations []Violation
}

func runRestoreGuardTrial(trial Trial, capture bool, handler slog.Handler) (result TrialResult) {
	ensureRestoreGuardImageDefault()
	if handler == nil {
		handler = slog.DiscardHandler
	}
	sim := &restoreGuardSim{
		trial:        trial,
		capture:      capture,
		logger:       slog.New(handler),
		clk:          clock.NewFakeClock(time.Date(2026, 4, 17, 12, 0, 0, 0, time.UTC)),
		opDeadTill:   -1,
		gtidSeq:      100,
		nextOutcome:  loaderFail,
		nextRunSteps: 1,
		res: RestoreGuardResult{
			Transitions: make(map[string]int),
		},
	}

	defer func() {
		if p := recover(); p != nil {
			sim.violations = append(sim.violations, Violation{
				Invariant: "Panic",
				Poll:      -1,
				Detail:    fmt.Sprintf("%v\n%s", p, debug.Stack()),
			})
		}
		result = sim.finish()
	}()

	sim.setup()
	sim.run()
	return result
}

func (s *restoreGuardSim) logf(step int, format string, args ...any) {
	if !s.capture {
		return
	}
	s.res.Log = append(s.res.Log, fmt.Sprintf("[step %02d] "+format, append([]any{step}, args...)...))
}

func (s *restoreGuardSim) noteTransition(kind string) {
	s.res.Transitions[kind]++
}

func (s *restoreGuardSim) setup() {
	s.scheme = runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s.scheme)
	_ = v1beta1.AddToScheme(s.scheme)

	s.primarySite = s.trial.RestoreGuard.Sites[0]
	s.sites = make(map[string]*restoreSimMySQL, len(s.trial.RestoreGuard.Sites))

	primaryHost := fmt.Sprintf("mysql-%s-%s.%s.svc.cluster.local", restoreGuardGroupName, s.primarySite, restoreGuardNamespace)
	var apiSites []v1beta1.SiteSpec
	var statusSites []v1beta1.SiteStatus
	var pods []client.Object

	for i, name := range s.trial.RestoreGuard.Sites {
		host := fmt.Sprintf("mysql-%s-%s.%s.svc.cluster.local", restoreGuardGroupName, name, restoreGuardNamespace)
		isPrimary := i == 0
		m := &restoreSimMySQL{
			site:           name,
			host:           host,
			readOnly:       !isPrimary,
			superReadOnly:  !isPrimary,
			offlineMode:    false,
			eventScheduler: "ON",
			ioRunning:      !isPrimary,
			sqlRunning:     !isPrimary,
			gtidExecuted:   restoreGuardBaseGTID,
		}
		if !isPrimary {
			m.sourceHost = primaryHost
		}
		s.sites[name] = m

		apiSites = append(apiSites, v1beta1.SiteSpec{
			Name:           name,
			ServerID:       int64(101 + i),
			Zone:           "az-" + name,
			LoadBalancerIP: fmt.Sprintf("10.0.0.%d", i+1),
			Role:           v1beta1.SiteRolePrimaryCandidate,
			Storage:        v1beta1.StorageSpec{StorageClassName: "gp3", Size: "10Gi"},
		})
		st := v1beta1.SiteStateReadOnly
		role := "replica"
		if isPrimary {
			st = v1beta1.SiteStateWritable
			role = "primary"
		}
		statusSites = append(statusSites, v1beta1.SiteStatus{Name: name, State: st})
		pods = append(pods, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("mysql-%s-%s-pod", restoreGuardGroupName, name),
				Namespace: restoreGuardNamespace,
				Labels: map[string]string{
					"app.kubernetes.io/name":     "mysql",
					"app.kubernetes.io/instance": restoreGuardGroupName,
					v1beta1.SiteLabel:            name,
					v1beta1.RoleLabel:            role,
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		})
	}

	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      restoreGuardGroupName,
			Namespace: restoreGuardNamespace,
			UID:       restoreGuardUID,
		},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Image:       "mysql:9.7",
			Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "mysql-credentials"},
			Sites:       apiSites,
			DNS:         v1beta1.DNSSpec{Hostname: "lion.example.com", TTLSeconds: 60},
			Backup: &v1beta1.BackupSpec{
				Image:                  "mysql/mysql-shell:8.0.34",
				MaxLagSecondsForSource: new(int64(60)),
				ActiveDeadlineSeconds:  3600,
				BackoffLimit:           new(int32(1)),
				Profiles: []v1beta1.BackupProfile{{
					Name: "nightly-s3",
					Storage: v1beta1.BackupStorage{
						Type: v1beta1.BackupStorageS3,
						S3: &v1beta1.S3Storage{
							Bucket:                "bloodraven-backups",
							Prefix:                "lion",
							Region:                "us-east-1",
							EndpointURL:           "https://minio.local",
							CredentialsSecretName: "s3-creds",
						},
					},
				}},
			},
		},
		Status: v1beta1.MysqlFailoverGroupStatus{
			ActiveSite:         s.primarySite,
			TopologyGeneration: 1,
			Sites:              statusSites,
			Conditions: []metav1.Condition{{
				Type:   v1beta1.ConditionReady,
				Status: metav1.ConditionTrue,
				Reason: v1beta1.ReasonHealthy,
			}},
		},
	}

	completedAt := metav1.NewTime(time.Date(2026, 4, 15, 8, 0, 0, 0, time.UTC))
	backup := &v1beta1.MysqlBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "seed",
			Namespace: restoreGuardNamespace,
			Labels: map[string]string{
				v1beta1.FailoverGroupLabel: restoreGuardGroupName,
				v1beta1.BackupProfileLabel: "nightly-s3",
			},
		},
		Spec: v1beta1.MysqlBackupSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: restoreGuardGroupName},
			ProfileName:      "nightly-s3",
		},
		Status: v1beta1.MysqlBackupStatus{
			Phase:          v1beta1.BackupPhaseSucceeded,
			GtidExecuted:   restoreGuardSeedGTID,
			CompletionTime: &completedAt,
			ArtifactStorage: &v1beta1.BackupArtifactStorage{
				Type:        v1beta1.BackupStorageS3,
				Location:    "s3://bloodraven-backups/lion/seed/",
				Bucket:      "bloodraven-backups",
				EndpointURL: "https://minio.local",
			},
			FailoverGroupUID: restoreGuardUID,
		},
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "mysql-credentials", Namespace: restoreGuardNamespace},
		Data: map[string][]byte{
			"username": []byte("operator"),
			"password": []byte("secret"),
		},
	}

	objs := append([]client.Object{fg, backup, secret}, pods...)
	s.rawClient = fake.NewClientBuilder().
		WithScheme(s.scheme).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}, &v1beta1.MysqlBackup{}, &batchv1.Job{}, &corev1.Pod{}).
		WithObjects(objs...).
		Build()

	s.startOperator(0, false)
}

func (s *restoreGuardSim) interceptWrite(step int, kind string, apply func() error) error {
	s.crashMu.Lock()
	if s.opDead {
		s.crashMu.Unlock()
		return errAPIOperatorDead
	}
	armed := s.crash
	if armed != nil {
		if armed.remaining > 0 {
			armed.remaining--
			s.crashMu.Unlock()
			return apply()
		}
		// Trigger crash on this write.
		s.crash = nil
		preApply := armed.preApply
		down := armed.down
		s.opDead = true
		s.opDeadTill = step + max(1, down)
		s.res.WriteCrashes++
		s.res.CrashKinds = append(s.res.CrashKinds, kind)
		s.crashMu.Unlock()
		s.logf(step, "operator CRASHED at %s (preApply=%v down=%d)", kind, preApply, down)
		if !preApply {
			_ = apply()
		}
		return errAPIOperatorDead
	}
	s.crashMu.Unlock()
	return apply()
}

func (s *restoreGuardSim) startOperator(step int, isRestart bool) {
	if isRestart {
		s.res.OperatorRestarts++
		s.logf(step, "operator restarted")
	}
	s.opDead = false
	s.opDeadTill = -1

	s.opClient = interceptor.NewClient(s.rawClient, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			kind := fmt.Sprintf("create %T", obj)
			return s.interceptWrite(s.curStep, kind, func() error {
				return c.Create(ctx, obj, opts...)
			})
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			kind := fmt.Sprintf("update %T", obj)
			return s.interceptWrite(s.curStep, kind, func() error {
				return c.Update(ctx, obj, opts...)
			})
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			kind := fmt.Sprintf("patch %T", obj)
			return s.interceptWrite(s.curStep, kind, func() error {
				return c.Patch(ctx, obj, patch, opts...)
			})
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			kind := fmt.Sprintf("delete %T", obj)
			return s.interceptWrite(s.curStep, kind, func() error {
				return c.Delete(ctx, obj, opts...)
			})
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			kind := fmt.Sprintf("%s %T", subResourceName, obj)
			return s.interceptWrite(s.curStep, kind, func() error {
				return c.SubResource(subResourceName).Update(ctx, obj, opts...)
			})
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			kind := fmt.Sprintf("patch %s %T", subResourceName, obj)
			return s.interceptWrite(s.curStep, kind, func() error {
				return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
			})
		},
	})

	runner := controller.NewTopologyManagerRunner(s.opClient, nil, platform.NewHub(s.logger), record.NewFakeRecorder(128), s.logger)
	runner.SetAPIReader(s.opClient)

	var siteCfgs []controller.SiteTopologyConfig
	var checkers []mysql.Checker
	for i, name := range s.trial.RestoreGuard.Sites {
		siteCfgs = append(siteCfgs, controller.SiteTopologyConfig{
			Name:           name,
			Zone:           "az-" + name,
			LoadBalancerIP: fmt.Sprintf("10.0.0.%d", i+1),
			Role:           state.SiteRolePrimaryCandidate,
			Host:           s.sites[name].host,
		})
		checkers = append(checkers, s.sites[name])
	}
	cfg := controller.TopologyConfig{
		Name:              restoreGuardGroupName,
		Sites:             siteCfgs,
		PollInterval:      int64(restoreGuardStep),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
		FailoverCooldown:  int64(5 * time.Minute),
	}
	fc := controller.NewFailoverController(s.logger)
	tm := controller.NewTopologyManagerWithClock(cfg, checkers, fc, nil, nil, controller.BootstrapConfig{}, nil, platform.NewHub(s.logger), nil, s.logger, s.clk)

	nn := types.NamespacedName{Namespace: restoreGuardNamespace, Name: restoreGuardGroupName}
	runner.SetManagerForTest(nn, tm)
	tm.StatusCallback = func(snap controller.TopologySnapshot) {
		_ = runner.WriteStatusForTest(context.Background(), nn, snap)
	}

	rec := &controller.MysqlFailoverGroupReconciler{
		Client:    s.opClient,
		APIReader: s.opClient,
		Scheme:    s.scheme,
		Recorder:  record.NewFakeRecorder(128),
		Runner:    runner,
	}

	s.runner = runner
	s.tm = tm
	s.reconciler = rec

	// Hydrate restore protection from the uncached API server before the first Poll.
	fg := s.getRawFG()
	_ = runner.InitRestoreProtectionForSim(context.Background(), tm, fg)
}

func (s *restoreGuardSim) fgKey() types.NamespacedName {
	return types.NamespacedName{Namespace: restoreGuardNamespace, Name: restoreGuardGroupName}
}

func (s *restoreGuardSim) getRawFG() *v1beta1.MysqlFailoverGroup {
	var fg v1beta1.MysqlFailoverGroup
	if err := s.rawClient.Get(context.Background(), s.fgKey(), &fg); err != nil {
		panic(fmt.Sprintf("dst restoreGuard: get fg: %v", err))
	}
	return &fg
}

func (s *restoreGuardSim) nextConfirm() string {
	s.confirmSeq++
	return time.Date(2026, 4, 17, 14, s.confirmSeq, 0, 0, time.UTC).Format(time.RFC3339)
}

func (s *restoreGuardSim) run() {
	opsByStep := map[int][]Op{}
	for _, op := range s.trial.RestoreGuard.ActiveOps() {
		opsByStep[op.At] = append(opsByStep[op.At], op)
	}

	for step := 0; step < s.trial.Polls; step++ {
		s.curStep = step
		if step == s.trial.HealAt {
			s.heal(step)
		}
		for _, op := range opsByStep[step] {
			s.applyOp(step, op)
		}
		if s.opDead && step >= s.opDeadTill {
			s.startOperator(step, true)
		}

		s.stepLoader(step)

		if !s.opDead {
			s.stepOperator(step)
		}

		// Check if a new loader Job was created by this reconcile pass.
		s.adoptNewLoaderJob(step)

		s.updateTruth(step)
		s.checkStep(step)

		s.clk.Advance(restoreGuardStep)
	}

	s.checkEnd()
}

func (s *restoreGuardSim) heal(step int) {
	s.crashMu.Lock()
	s.crash = nil
	s.crashMu.Unlock()
	if s.opDead {
		s.startOperator(step, true)
	}
	// Ensure any lingering Running loader pod terminates so execution-stopped
	// proof can hold for the authorized exit.
	if s.loader != nil && !s.loader.finished {
		s.finishLoader(step, loaderFail)
	}
	s.logf(step, "healed fault injectors")
}

func (s *restoreGuardSim) applyOp(step int, op Op) {
	ctx := context.Background()
	switch op.Kind {
	case OpRestoreLoaderOutcome:
		s.nextOutcome = restoreLoaderKind(op.K)
		s.nextRunSteps = max(1, op.N)
		s.logf(step, "armed loader outcome=%s runSteps=%d", s.nextOutcome, s.nextRunSteps)

	case OpRestoreTrigger:
		fg := s.getRawFG()
		fg.Spec.RestoreInPlace = &v1beta1.RestoreInPlaceSpec{
			Confirm: s.nextConfirm(),
			Source: v1beta1.RestoreSource{
				BackupRef: &v1beta1.LocalMysqlBackupRef{Name: "seed"},
			},
		}
		_ = s.rawClient.Update(ctx, fg)
		s.logf(step, "triggered full-instance restore confirm=%s", fg.Spec.RestoreInPlace.Confirm)

	case OpRestoreStatusLoss:
		fg := s.getRawFG()
		fg.Status = v1beta1.MysqlFailoverGroupStatus{}
		_ = s.rawClient.Status().Update(ctx, fg)
		s.res.StatusLosses++
		s.noteTransition("statusLoss")
		s.logf(step, "injected STATUS LOSS")

	case OpRestoreCrashAtWrite:
		s.crashMu.Lock()
		s.crash = &restoreCrashArmed{remaining: op.N, preApply: op.PreApply, down: max(1, op.Down)}
		s.crashMu.Unlock()
		s.logf(step, "armed write crash remaining=%d preApply=%v down=%d", op.N, op.PreApply, op.Down)

	case OpRestoreRestartOp:
		s.startOperator(step, true)

	case OpRestorePrimaryRestart:
		pm := s.sites[s.primarySite]
		pm.mu.Lock()
		pm.offlineMode = false
		pm.eventScheduler = "ON"
		pm.mu.Unlock()
		s.res.PrimaryRestarts++
		s.noteTransition("primaryRestart")
		s.logf(step, "restarted primary mysqld (offline_mode=false event_scheduler=ON)")

	case OpRestoreAcceptDamaged:
		if op.N == 1 && !s.hasRunningLoaderPod() {
			return
		}
		fg := s.getRawFG()
		origin := s.lastDamageOriginID
		if fg.Status.RestoreDamage != nil && fg.Status.RestoreDamage.OriginRunID != "" {
			origin = fg.Status.RestoreDamage.OriginRunID
		}
		if origin == "" {
			return
		}
		if fg.Annotations == nil {
			fg.Annotations = map[string]string{}
		}
		fg.Annotations[v1beta1.RestoreAcceptDamagedAnnotation] = origin
		if op.N == 0 {
			// Authorized acceptance exit: remove any pending restore spec so
			// restoreRepairPending does not defer acceptance.
			fg.Spec.RestoreInPlace = nil
		}
		_ = s.rawClient.Update(ctx, fg)
		if s.hasRunningLoaderPod() {
			s.res.AcceptWhileRun++
			s.noteTransition("acceptWhileRunning")
		}
		s.logf(step, "annotated restore-accept-damaged=%s (loaderRunning=%v)", origin, s.hasRunningLoaderPod())

	case OpRestoreRemoveSpec:
		fg := s.getRawFG()
		fg.Spec.RestoreInPlace = nil
		_ = s.rawClient.Update(ctx, fg)
		s.noteTransition("removeSpec")
		s.logf(step, "removed spec.restoreInPlace")

	case OpRestorePerSchema:
		fg := s.getRawFG()
		fg.Spec.RestoreInPlace = &v1beta1.RestoreInPlaceSpec{
			Confirm: s.nextConfirm(),
			Source: v1beta1.RestoreSource{
				BackupRef: &v1beta1.LocalMysqlBackupRef{Name: "seed"},
			},
			LoadOptions: &v1beta1.LoadOptions{
				IncludeSchemas: []string{"app"},
			},
		}
		_ = s.rawClient.Update(ctx, fg)
		s.noteTransition("perSchemaAttempt")
		s.logf(step, "attempted per-schema restore while damaged")

	case OpRestoreRepair:
		s.nextOutcome = loaderSucceed
		s.nextRunSteps = 1
		fg := s.getRawFG()
		// Remove any stale accept annotation so repair takes precedence cleanly.
		if fg.Annotations != nil {
			delete(fg.Annotations, v1beta1.RestoreAcceptDamagedAnnotation)
		}
		fg.Spec.RestoreInPlace = &v1beta1.RestoreInPlaceSpec{
			Confirm: s.nextConfirm(),
			Source: v1beta1.RestoreSource{
				BackupRef: &v1beta1.LocalMysqlBackupRef{Name: "seed"},
			},
		}
		_ = s.rawClient.Update(ctx, fg)
		s.noteTransition("repairTriggered")
		s.logf(step, "triggered full-instance repair confirm=%s", fg.Spec.RestoreInPlace.Confirm)
	}
}

func (s *restoreGuardSim) stepOperator(step int) {
	ctx := context.Background()
	fg := s.getRawFG()

	// Drain fake recorder so it never blocks.
	if rec, ok := s.reconciler.Recorder.(*record.FakeRecorder); ok {
		for {
			select {
			case <-rec.Events:
			default:
				goto drained
			}
		}
	}
drained:

	// Run one production reconcile pass of the restore-guard pipeline.
	_ = s.reconciler.ReconcileRestoreGuardStepForSim(ctx, fg)
	if s.opDead {
		return
	}

	// Sync restore protection into the TopologyManager and run Poll.
	fg = s.getRawFG()
	_ = s.runner.ApplyRestoreProtectionForSim(ctx, s.tm, fg)
	if s.opDead {
		return
	}
	s.tm.Poll(ctx)
}

func (s *restoreGuardSim) adoptNewLoaderJob(step int) {
	ctx := context.Background()
	var jobs batchv1.JobList
	if err := s.rawClient.List(ctx, &jobs, client.InNamespace(restoreGuardNamespace)); err != nil {
		return
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if s.loader != nil && !s.loader.finished && s.loader.jobName == j.Name {
			continue
		}
		// Only adopt non-terminal jobs that we haven't tracked yet.
		if jobIsTerminal(j) {
			continue
		}
		// Simulate the binlogged DROP DATABASE that a full-instance loader
		// runs before loading, advancing the primary's gtid_executed past
		// fencedGtidExecuted so #233 settles peers to Held.
		s.gtidSeq++
		pm := s.sites[s.primarySite]
		pm.mu.Lock()
		pm.gtidExecuted = fmt.Sprintf("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1-%d", s.gtidSeq)
		pm.mu.Unlock()
		s.podSeq++
		podName := fmt.Sprintf("%s-pod-%d", j.Name, s.podSeq)
		podLabels := map[string]string{
			"app.kubernetes.io/name":   "mysql-restore",
			v1beta1.FailoverGroupLabel: restoreGuardGroupName,
			"job-name":                 j.Name,
		}
		for k, v := range j.Spec.Template.Labels {
			podLabels[k] = v
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: restoreGuardNamespace,
				Labels:    podLabels,
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		_ = s.rawClient.Create(ctx, pod)
		s.loader = &restoreLoaderState{
			jobName:   j.Name,
			podName:   podName,
			createdAt: step,
			outcome:   s.nextOutcome,
			runSteps:  s.nextRunSteps,
		}
		s.logf(step, "loader Job %s spawned pod %s (planned outcome=%s runSteps=%d)", j.Name, podName, s.loader.outcome, s.loader.runSteps)
		break
	}
}

func (s *restoreGuardSim) stepLoader(step int) {
	if s.loader == nil || s.loader.finished {
		return
	}
	if step-s.loader.createdAt < s.loader.runSteps {
		return
	}
	s.finishLoader(step, s.loader.outcome)
}

func (s *restoreGuardSim) finishLoader(step int, outcome restoreLoaderKind) {
	ctx := context.Background()
	l := s.loader
	if l == nil || l.finished {
		return
	}
	l.finished = true

	var job batchv1.Job
	jobErr := s.rawClient.Get(ctx, types.NamespacedName{Namespace: restoreGuardNamespace, Name: l.jobName}, &job)
	var pod corev1.Pod
	podErr := s.rawClient.Get(ctx, types.NamespacedName{Namespace: restoreGuardNamespace, Name: l.podName}, &pod)

	switch outcome {
	case loaderFail, loaderRunningThenFail:
		if podErr == nil {
			pod.Status.Phase = corev1.PodFailed
			_ = s.rawClient.Status().Update(ctx, &pod)
		}
		if jobErr == nil {
			job.Status.Failed = 1
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
			_ = s.rawClient.Status().Update(ctx, &job)
		}
		s.res.FailedLoaders++
		s.noteTransition("loaderFail")
		s.logf(step, "loader %s FAILED", l.jobName)

	case loaderDuplicate:
		if podErr == nil {
			pod.Status.Phase = corev1.PodSucceeded
			_ = s.rawClient.Status().Update(ctx, &pod)
		}
		if jobErr == nil {
			// JobComplete=True with succeeded=2 violates the single-execution proof.
			job.Status.Succeeded = 2
			job.Status.Failed = 0
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
			_ = s.rawClient.Status().Update(ctx, &job)
		}
		s.res.DuplicateLoaders++
		s.noteTransition("duplicateLoader")
		s.logf(step, "loader %s finished DUPLICATE (succeeded=2)", l.jobName)

	case loaderLost:
		if podErr == nil {
			pod.Status.Phase = corev1.PodFailed
			_ = s.rawClient.Status().Update(ctx, &pod)
		}
		if jobErr == nil {
			_ = s.rawClient.Delete(ctx, &job)
		}
		s.res.LostJobs++
		s.noteTransition("lostJob")
		s.logf(step, "loader %s LOST (deleted)", l.jobName)

	case loaderSucceed:
		if podErr == nil {
			pod.Status.Phase = corev1.PodSucceeded
			_ = s.rawClient.Status().Update(ctx, &pod)
		}
		if jobErr == nil {
			job.Status.Succeeded = 1
			job.Status.Failed = 0
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
			_ = s.rawClient.Status().Update(ctx, &job)
		}
		s.noteTransition("loaderSucceed")
		s.logf(step, "loader %s SUCCEEDED (succeeded=1, failed=0)", l.jobName)
	}
}

func (s *restoreGuardSim) hasRunningLoaderPod() bool {
	ctx := context.Background()
	var pods corev1.PodList
	if err := s.rawClient.List(ctx, &pods, client.InNamespace(restoreGuardNamespace),
		client.MatchingLabels{"app.kubernetes.io/name": "mysql-restore", v1beta1.FailoverGroupLabel: restoreGuardGroupName}); err != nil {
		return false
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
			return true
		}
	}
	return false
}

func (s *restoreGuardSim) hasNonTerminalLoaderJob() bool {
	ctx := context.Background()
	var jobs batchv1.JobList
	if err := s.rawClient.List(ctx, &jobs, client.InNamespace(restoreGuardNamespace)); err != nil {
		return false
	}
	for i := range jobs.Items {
		if !jobIsTerminal(&jobs.Items[i]) {
			return true
		}
	}
	return false
}

func jobIsTerminal(j *batchv1.Job) bool {
	for _, c := range j.Status.Conditions {
		if (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func (s *restoreGuardSim) updateTruth(step int) {
	fg := s.getRawFG()

	if fg.Status.RestoreInPlace != nil {
		phase := string(fg.Status.RestoreInPlace.Phase)
		if phase != s.lastPhase {
			s.noteTransition("phase:" + phase)
			s.lastPhase = phase
		}
	}

	// Track write-ahead: once a full-instance jobCreating or status.restoreDamage
	// is observed, the primary is damaged in ground truth until an authorized release.
	if !s.primaryDamaged {
		fullJobCreating := fg.Status.RestoreInPlace != nil && fg.Status.RestoreInPlace.JobCreating &&
			(fg.Status.RestoreInPlace.Scope == nil || fg.Status.RestoreInPlace.Scope.Type == v1beta1.RestoreScopeFull)
		if fg.Status.RestoreDamage != nil || fullJobCreating {
			s.everWriteAhead = true
			s.primaryDamaged = true
			s.authorizedRelease = false
			s.res.WriteAheads++
			s.noteTransition("writeAhead")
			if fg.Status.RestoreDamage != nil && fg.Status.RestoreDamage.OriginRunID != "" {
				s.lastDamageOriginID = fg.Status.RestoreDamage.OriginRunID
			}
			s.logf(step, "ground truth: WRITE-AHEAD (origin=%s)", s.lastDamageOriginID)
		}
	} else if fg.Status.RestoreDamage != nil && fg.Status.RestoreDamage.OriginRunID != "" {
		s.lastDamageOriginID = fg.Status.RestoreDamage.OriginRunID
	}

	// Track when the primary pod label and peer IO threads first become fenced.
	if pod := s.primaryPod(); pod != nil && pod.Labels[v1beta1.RoleLabel] != "primary" {
		s.primaryEverFenced = true
	}
	if s.allPeersIOStopped() {
		s.peersEverStopped = true
	}

	// Detect authorized release (Repaired or Accepted) from the production
	// condition written when status.restoreDamage is cleared.
	if s.primaryDamaged && fg.Status.RestoreDamage == nil {
		for _, c := range fg.Status.Conditions {
			if c.Type == v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced && c.Status == metav1.ConditionFalse {
				if c.Reason == v1beta1.ReasonRepaired {
					s.primaryDamaged = false
					s.authorizedRelease = true
					s.releaseKind = "repaired"
					s.res.Repairs++
					s.res.AuthorizedRelease = true
					s.noteTransition("repaired")
					s.logf(step, "ground truth: REPAIRED")
				} else if c.Reason == v1beta1.ReasonAccepted {
					s.primaryDamaged = false
					s.authorizedRelease = true
					s.releaseKind = "accepted"
					s.res.Accepts++
					s.res.AuthorizedRelease = true
					s.noteTransition("accepted")
					s.logf(step, "ground truth: ACCEPTED")
				}
			}
		}
	}
}

func (s *restoreGuardSim) primaryPod() *corev1.Pod {
	var pod corev1.Pod
	err := s.rawClient.Get(context.Background(), types.NamespacedName{
		Namespace: restoreGuardNamespace,
		Name:      fmt.Sprintf("mysql-%s-%s-pod", restoreGuardGroupName, s.primarySite),
	}, &pod)
	if apierrors.IsNotFound(err) || err != nil {
		return nil
	}
	return &pod
}

func (s *restoreGuardSim) allPeersIOStopped() bool {
	for name, m := range s.sites {
		if name == s.primarySite {
			continue
		}
		m.mu.Lock()
		running := m.ioRunning
		m.mu.Unlock()
		if running {
			return false
		}
	}
	return true
}

func (s *restoreGuardSim) finish() TrialResult {
	var sigParts []string
	sigParts = append(sigParts, fmt.Sprintf("exit=%s", s.trial.RestoreGuard.ExitKind))
	sigParts = append(sigParts, fmt.Sprintf("wa=%d", s.res.WriteAheads))
	sigParts = append(sigParts, fmt.Sprintf("sl=%d", s.res.StatusLosses))
	sigParts = append(sigParts, fmt.Sprintf("wc=%d", s.res.WriteCrashes))
	sigParts = append(sigParts, fmt.Sprintf("rep=%d", s.res.Repairs))
	sigParts = append(sigParts, fmt.Sprintf("acc=%d", s.res.Accepts))
	sigParts = append(sigParts, fmt.Sprintf("rel=%v", s.res.AuthorizedRelease))
	r := s.res
	return TrialResult{
		Trial:        s.trial,
		Violations:   s.violations,
		Signature:    strings.Join(sigParts, "|"),
		RestoreGuard: &r,
	}
}
