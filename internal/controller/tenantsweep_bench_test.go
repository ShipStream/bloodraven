//go:build tenantbench

package controller

// TestTenantSweepBench measures what a MysqlFailoverGroup failover costs
// the MysqlDatabase reconciler at scale (issue #390): a real API server
// (envtest), the real reconciler under a real controller-runtime manager,
// and the in-memory MySQL of internal/testing/fakemysql with one server
// per site. Run it with `make bench-tenant-sweep`; test/TENANT_SWEEP_BENCH.md
// documents the knobs, the scenarios and what every reported number
// includes and excludes.
//
// Every identifier here starts with "bench" (or TestTenantSweep) so the
// CPU profile attribution can tell harness frames from operator frames.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

// benchCalibratedLatency is the "calibrated" latency profile: the median
// connection handshake (TCP, caching_sha2_password fast-path auth, ping),
// write statement and read query round trips of a mysql:9.7 container on
// barry over loopback, measured 2026-12-14 with the recipe in
// test/TENANT_SWEEP_BENCH.md (three runs of 200 samples each: dial
// 0.39-0.55 ms, writes 2.47-2.65 ms, reads 0.19-0.20 ms).
// BENCH_DIAL_DELAY, BENCH_STATEMENT_DELAY and BENCH_QUERY_DELAY override it.
var benchCalibratedLatency = fakemysql.Latency{
	DialDelay:               500 * time.Microsecond,
	StatementDelay:          2500 * time.Microsecond,
	QueryDelay:              200 * time.Microsecond,
	ACLStatementsSerialized: true,
}

type benchConfig struct {
	Sizes     []int
	Scenarios []string
	Reps      int
	Latency   string
	Profile   fakemysql.Latency
	Workers   int
	// Outage is how long S9 keeps the new primary failing every query;
	// StormWindow how long S10 counts reconciles of the failing tenants.
	Outage      time.Duration
	StormWindow time.Duration
	Out         string
	Seed        uint64
	Timeout     time.Duration
	// CPUQuota is BENCH_CPU_QUOTA (a systemd CPUQuota= value such as
	// 50%), empty without one.
	CPUQuota string
	// SnapshotBudget is BENCH_SNAPSHOT_BUDGET in bytes: the operator's
	// tenant snapshot budget (default 64Mi, the chart's default at its
	// 256Mi memory limit).
	SnapshotBudget int64
	// OnlyRep, when not 0, runs only that rep (benchOnlyRepEnv, set for a
	// CPU-quota child).
	OnlyRep int
}

func benchEnv(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

func benchLoadConfig(t *testing.T) benchConfig {
	t.Helper()
	cfg := benchConfig{Latency: benchEnv("BENCH_LATENCY", "zero")}
	for _, f := range strings.Split(benchEnv("BENCH_TENANTS", "1000,3000,5000"), ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n < 10 {
			t.Fatalf("BENCH_TENANTS: %q is not a tenant count of at least 10", f)
		}
		cfg.Sizes = append(cfg.Sizes, n)
	}
	// SNAP (the snapshot micro-benchmark) runs first and needs no
	// control plane.
	all := []string{benchSnapScenario}
	for _, s := range benchScenarios {
		all = append(all, s.ID)
	}
	for _, f := range strings.Split(benchEnv("BENCH_SCENARIOS", strings.Join(all, ",")), ",") {
		id := strings.ToUpper(strings.TrimSpace(f))
		if id != benchSnapScenario && benchScenarioByID(id) == nil {
			t.Fatalf("BENCH_SCENARIOS: unknown scenario %q (have %s)", f, strings.Join(all, ","))
		}
		cfg.Scenarios = append(cfg.Scenarios, id)
	}
	var err error
	if cfg.Reps, err = strconv.Atoi(benchEnv("BENCH_REPS", "3")); err != nil || cfg.Reps < 1 {
		t.Fatalf("BENCH_REPS=%q", os.Getenv("BENCH_REPS"))
	}
	switch cfg.Latency {
	case "zero":
	case "calibrated":
		cfg.Profile = benchCalibratedLatency
	default:
		t.Fatalf("BENCH_LATENCY=%q: want zero or calibrated", cfg.Latency)
	}
	for env, dst := range map[string]*time.Duration{"BENCH_DIAL_DELAY": &cfg.Profile.DialDelay,
		"BENCH_STATEMENT_DELAY": &cfg.Profile.StatementDelay, "BENCH_QUERY_DELAY": &cfg.Profile.QueryDelay} {
		if v := os.Getenv(env); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				t.Fatalf("%s=%q: %v", env, v, err)
			}
			*dst = d
		}
	}
	if cfg.Workers, err = strconv.Atoi(benchEnv("BENCH_WORKERS", strconv.Itoa(mysqlDatabaseMaxConcurrentReconciles))); err != nil {
		t.Fatalf("BENCH_WORKERS=%q", os.Getenv("BENCH_WORKERS"))
	}
	if cfg.Workers < MysqlDatabaseConcurrentReconcilesMin || cfg.Workers > MysqlDatabaseConcurrentReconcilesMax {
		t.Fatalf("BENCH_WORKERS=%d: want %d-%d (--mysqldatabase-max-concurrent-reconciles)",
			cfg.Workers, MysqlDatabaseConcurrentReconcilesMin, MysqlDatabaseConcurrentReconcilesMax)
	}
	if cfg.Outage, err = time.ParseDuration(benchEnv("BENCH_OUTAGE", "6m")); err != nil {
		t.Fatalf("BENCH_OUTAGE: %v", err)
	}
	if cfg.StormWindow, err = time.ParseDuration(benchEnv("BENCH_STORM_WINDOW", "60s")); err != nil {
		t.Fatalf("BENCH_STORM_WINDOW: %v", err)
	}
	seed, err := strconv.ParseUint(benchEnv("BENCH_SEED", "1"), 10, 64)
	if err != nil {
		t.Fatalf("BENCH_SEED=%q", os.Getenv("BENCH_SEED"))
	}
	cfg.Seed = seed
	if cfg.Timeout, err = time.ParseDuration(benchEnv("BENCH_CASE_TIMEOUT", "45m")); err != nil {
		t.Fatalf("BENCH_CASE_TIMEOUT: %v", err)
	}
	cfg.CPUQuota = benchEnv("BENCH_CPU_QUOTA", "")
	budget, err := resource.ParseQuantity(benchEnv("BENCH_SNAPSHOT_BUDGET", "64Mi"))
	if err != nil || budget.Value() <= 0 {
		t.Fatalf("BENCH_SNAPSHOT_BUDGET=%q: a positive byte quantity", os.Getenv("BENCH_SNAPSHOT_BUDGET"))
	}
	cfg.SnapshotBudget = budget.Value()
	if v := benchEnv(benchOnlyRepEnv, ""); v != "" {
		if cfg.OnlyRep, err = strconv.Atoi(v); err != nil || cfg.OnlyRep < 1 {
			t.Fatalf("%s=%q", benchOnlyRepEnv, v)
		}
	}
	return cfg
}

// benchCaseName is the base name of a case's result and profile files.
func benchCaseName(id string, n int, latency, quota string, rep int) string {
	name := fmt.Sprintf("%s-n%d-%s", id, n, latency)
	if quota != "" {
		name += "-quota" + strings.TrimSuffix(quota, "%")
	}
	return fmt.Sprintf("%s-rep%d", name, rep)
}

// ---------------------------------------------------------------------------
// Run metadata
// ---------------------------------------------------------------------------

type benchMeta struct {
	// ProductionSHA is the last commit that changed production code (any
	// path but tests, internal/testing, test/, Makefile, AGENTS.md,
	// .gitignore); HarnessSHA the last commit that changed the harness;
	// MeasuredSHA is HEAD.
	ProductionSHA    string  `json:"productionSHA"`
	HarnessSHA       string  `json:"harnessSHA"`
	MeasuredSHA      string  `json:"measuredSHA"`
	ProductionDirty  bool    `json:"productionTreeDirty"`
	HarnessDirty     bool    `json:"harnessTreeDirty"`
	GoVersion        string  `json:"goVersion"`
	GOMAXPROCS       int     `json:"gomaxprocs"`
	NumCPU           int     `json:"numCPU"`
	KubeAPIServer    string  `json:"kubeAPIServer"`
	Etcd             string  `json:"etcd"`
	LatencyProfile   string  `json:"latencyProfile"`
	DialDelayMs      float64 `json:"dialDelayMs"`
	StatementDelayMs float64 `json:"statementDelayMs"`
	QueryDelayMs     float64 `json:"queryDelayMs"`
	ACLSerialized    bool    `json:"aclStatementsSerialized"`
	Workers          int     `json:"workers"`
	// CPUQuota is the BENCH_CPU_QUOTA the case ran under, empty without
	// one, and CPUMax the cgroup v2 cpu.max of the scope it ran in. The
	// quota holds the operator, the in-process fake MySQL and the harness;
	// the API server and etcd run outside it.
	CPUQuota          string   `json:"cpuQuota,omitempty"`
	CPUMax            string   `json:"cpuMax,omitempty"`
	FixtureSeed       uint64   `json:"fixtureSeed"`
	LoadAverageAtCase []string `json:"loadAverageAtCase,omitempty"`
	CPUPressureAtCase string   `json:"cpuPressureAtCase,omitempty"`
}

var benchProductionPathspec = []string{".", ":(exclude)internal/testing", ":(exclude,glob)**/*_test.go", ":(exclude)test",
	":(exclude)Makefile", ":(exclude)AGENTS.md", ":(exclude).gitignore", ":(exclude).tmp", ":(exclude)bench-results"}

var benchHarnessPathspec = []string{"internal/testing", ":(glob)internal/controller/tenantsweep_*_test.go", "test/TENANT_SWEEP_BENCH.md"}

// benchGit runs git at the top of the repository, so pathspecs are
// relative to the root rather than to the test's package directory.
func benchGit(args ...string) string {
	top, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return "unknown"
	}
	cmd := exec.Command("git", args...)
	cmd.Dir = strings.TrimSpace(string(top))
	out, err := cmd.Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}

// benchLastCommit is the last commit that touched pathspec, or
// "uncommitted" when none has.
func benchLastCommit(pathspec []string) string {
	sha := benchGit(append([]string{"log", "-1", "--format=%H", "--"}, pathspec...)...)
	if sha == "" {
		return "uncommitted"
	}
	return sha
}

func benchCollectMeta(cfg benchConfig) benchMeta {
	m := benchMeta{
		ProductionSHA:    benchLastCommit(benchProductionPathspec),
		HarnessSHA:       benchLastCommit(benchHarnessPathspec),
		MeasuredSHA:      benchGit("rev-parse", "HEAD"),
		ProductionDirty:  benchGit(append([]string{"status", "--porcelain", "--"}, benchProductionPathspec...)...) != "",
		HarnessDirty:     benchGit(append([]string{"status", "--porcelain", "--"}, benchHarnessPathspec...)...) != "",
		GoVersion:        runtime.Version(),
		GOMAXPROCS:       runtime.GOMAXPROCS(0),
		NumCPU:           runtime.NumCPU(),
		LatencyProfile:   cfg.Latency,
		DialDelayMs:      float64(cfg.Profile.DialDelay) / float64(time.Millisecond),
		StatementDelayMs: float64(cfg.Profile.StatementDelay) / float64(time.Millisecond),
		QueryDelayMs:     float64(cfg.Profile.QueryDelay) / float64(time.Millisecond),
		ACLSerialized:    cfg.Profile.ACLStatementsSerialized,
		Workers:          cfg.Workers,
		FixtureSeed:      cfg.Seed,
	}
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	version := func(bin string) string {
		out, err := exec.Command(filepath.Join(assets, bin), "--version").Output()
		if err != nil {
			return "unknown"
		}
		return strings.SplitN(strings.TrimSpace(string(out)), "\n", 2)[0]
	}
	m.KubeAPIServer, m.Etcd = version("kube-apiserver"), version("etcd")
	return m
}

func benchHostLoad() ([]string, string) {
	var load []string
	if raw, err := os.ReadFile("/proc/loadavg"); err == nil {
		load = strings.Fields(string(raw))[:3]
	}
	pressure := ""
	if raw, err := os.ReadFile("/proc/pressure/cpu"); err == nil {
		pressure = strings.SplitN(strings.TrimSpace(string(raw)), "\n", 2)[0]
	}
	return load, pressure
}

func benchOutDir(t *testing.T, meta benchMeta) string {
	t.Helper()
	if out := os.Getenv("BENCH_OUT"); out != "" {
		return out
	}
	root := benchGit("rev-parse", "--show-toplevel")
	if root == "unknown" {
		root = filepath.Join("..", "..")
	}
	sha := meta.MeasuredSHA
	if len(sha) > 12 {
		sha = sha[:12]
	}
	if meta.ProductionDirty || meta.HarnessDirty {
		sha += "-dirty"
	}
	return filepath.Join(root, "bench-results", "tenant-sweep", sha)
}

// ---------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------

type benchScenario struct {
	ID   string
	Name string
	Run  func(c *benchCase) error
	// Workers overrides BENCH_WORKERS for the scenario (0: BENCH_WORKERS).
	Workers int
	// Legacy seeds the Ready status a release without receipts wrote.
	Legacy bool
	// Tenants, when set, reshapes the fixture tenants before they are
	// created (every group of the case); Servers seeds more state into
	// each of a group's servers after its tenants (S11's restrictions).
	Tenants func([]*benchTenant)
	Servers func(tenants []*benchTenant, s *fakemysql.Server)
}

var benchScenarios = []benchScenario{
	{ID: "S1", Name: "startup over N Ready tenants", Run: benchRunStartup},
	{ID: "S2", Name: "unplanned lossless failover", Run: func(c *benchCase) error { return benchRunFailover(c, false, false) }},
	{ID: "S3", Name: "planned failover", Run: benchRunPlanned},
	{ID: "S4", Name: "lossy failover", Run: func(c *benchCase) error { return benchRunFailover(c, true, false) }},
	{ID: "S5", Name: "operator restart mid-sweep", Run: func(c *benchCase) error { return benchRunFailover(c, false, true) }},
	{ID: "S6", Name: "one tenant edit", Run: benchRunEdit},
	{ID: "S7", Name: "upgrade over N legacy Ready tenants", Run: benchRunUpgrade, Legacy: true},
	{ID: "S8", Name: "lossy failover at 8 workers", Run: func(c *benchCase) error { return benchRunFailover(c, true, false) }, Workers: 8},
	{ID: "S8U", Name: "upgrade at 8 workers", Run: benchRunUpgrade, Legacy: true, Workers: 8},
	{ID: "S9", Name: "failover with a 6-minute primary outage", Run: benchRunOutage},
	{ID: "S10", Name: "shared-principal failure storm", Run: benchRunStorm},
	// The snapshot memory budget (#400): tenantsweep_bench_budget_test.go.
	{ID: "S11", Name: "failover, every tenant granting to one principal restricted on every tenant schema", Run: benchRunRestricted,
		Tenants: benchAllGrantShared, Servers: benchSeedSharedRestrictions},
	{ID: "S12", Name: "site loss: 2 groups fail over at once in one operator", Run: func(c *benchCase) error { return benchRunSiteLoss(c, 2, benchBudgetDefault) }},
	{ID: "S12K4", Name: "site loss: 4 groups fail over at once in one operator", Run: func(c *benchCase) error { return benchRunSiteLoss(c, 4, benchBudgetDefault) }},
	{ID: "S12B", Name: "site loss: 4 groups, budget forced to 1.5 snapshots", Run: func(c *benchCase) error { return benchRunSiteLoss(c, 4, benchBudgetContended) }},
	{ID: "S12C", Name: "one group whose snapshot alone exceeds a forced budget", Run: func(c *benchCase) error { return benchRunSiteLoss(c, 1, benchBudgetIntrinsic) }},
}

// benchScenarioOrder is the scenario's position in benchScenarios (S2
// before S10), or past the end for an id this harness does not know.
func benchScenarioOrder(id string) int {
	for i := range benchScenarios {
		if benchScenarios[i].ID == id {
			return i
		}
	}
	return len(benchScenarios)
}

func benchScenarioByID(id string) *benchScenario {
	for i := range benchScenarios {
		if benchScenarios[i].ID == id {
			return &benchScenarios[i]
		}
	}
	return nil
}

// TestTenantSweepBench runs every configured (size, scenario, rep) case on
// a fresh envtest, writes one JSON result per case and regenerates
// summary.md from every result in the output directory.
func TestTenantSweepBench(t *testing.T) {
	cfg := benchLoadConfig(t)
	meta := benchCollectMeta(cfg)
	out := benchOutDir(t, meta)
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	if i := slices.Index(cfg.Scenarios, benchSnapScenario); i >= 0 {
		cfg.Scenarios = slices.Delete(cfg.Scenarios, i, i+1)
		if os.Getenv(benchQuotaChildEnv) == "" {
			benchRunSnapshotMicro(t, cfg, out)
		}
		if len(cfg.Scenarios) == 0 {
			return
		}
	}
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Fatal("KUBEBUILDER_ASSETS is unset: point it at envtest binaries, e.g. " +
			`KUBEBUILDER_ASSETS="$("$(go env GOPATH)/bin/setup-envtest" use 1.36.2 -p path)"`)
	}
	if cfg.CPUQuota != "" && os.Getenv(benchQuotaChildEnv) == "" {
		benchRunUnderQuota(t, cfg, out)
		return
	}
	if cfg.CPUQuota != "" {
		meta.CPUQuota, meta.CPUMax = cfg.CPUQuota, benchQuotaInEffect(t, cfg.CPUQuota)
	}
	// The operator's logs are encoded as in production (JSON, Info) and
	// discarded, so their cost is in the window without their volume;
	// benchLogSink counts the snapshot records on the way.
	log.SetLogger(logr.New(benchLogSink{zap.New(zap.WriteTo(io.Discard), zap.UseDevMode(false)).GetSink()}))
	t.Logf("tenant-sweep bench: sizes %v, scenarios %v, %d rep(s), latency %s, GOMAXPROCS %d, output %s",
		cfg.Sizes, cfg.Scenarios, cfg.Reps, cfg.Latency, meta.GOMAXPROCS, out)
	firstRep, lastRep := 1, cfg.Reps
	if cfg.OnlyRep != 0 {
		firstRep, lastRep = cfg.OnlyRep, cfg.OnlyRep
	}
	for _, n := range cfg.Sizes {
		for _, id := range cfg.Scenarios {
			for rep := firstRep; rep <= lastRep; rep++ {
				res := benchRunCase(t, cfg, meta, out, benchScenarioByID(id), n, rep)
				path := filepath.Join(out, benchCaseName(id, n, cfg.Latency, cfg.CPUQuota, rep)+".json")
				raw, err := json.MarshalIndent(res, "", "  ")
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, raw, 0o644); err != nil {
					t.Fatal(err)
				}
				if res.Error != "" {
					t.Errorf("%s n=%d rep %d: %s", id, n, rep, res.Error)
				} else {
					t.Logf("%s n=%d rep %d: converged in %.1fs (%d incorrect), %d API requests, %d SQL mutations on the target",
						id, n, rep, res.WallSeconds, res.Incorrect, res.APITotals.Requests, res.TargetSQL.Mutations)
				}
				if err := benchWriteSummary(out); err != nil {
					t.Errorf("summary: %v", err)
				}
				runtime.GC()
			}
		}
	}
}

// ---------------------------------------------------------------------------
// One case
// ---------------------------------------------------------------------------

type benchCase struct {
	t        *testing.T
	ctx      context.Context
	cfg      benchConfig
	scenario *benchScenario
	n        int
	res      *benchResult
	outDir   string

	restCfg *rest.Config
	scheme  *k8sruntime.Scheme
	// fx is the fixture client: seeding, triggers and the scenario's
	// writes. It has its own transport and is not counted.
	fx client.Client
	ns string
	// fg is the group as the harness last wrote it (setGroup), and epoch
	// its authority epoch: the receipt a converged tenant carries.
	fg      *v1beta1.MysqlFailoverGroup
	epoch   atomic.Value
	tenants []*benchTenant
	rng     *mathrand.Rand

	cluster *fakemysql.Cluster
	a, b    *fakemysql.Server

	api         *benchAPICounter
	clientStats *benchClientStats
	obs         *benchObserver

	opCancel    context.CancelFunc
	opDone      chan error
	depthOffset float64
	workers     int

	// snapshotBudget is the operator's --tenant-snapshot-memory-budget
	// for the case (BENCH_SNAPSHOT_BUDGET, or what the scenario forces).
	snapshotBudget int64
	// extra are a multi-group case's further groups (S12*), each in its
	// own namespace with its own servers, in the same operator process.
	extra []*benchExtraGroup
}

func benchRunCase(t *testing.T, cfg benchConfig, meta benchMeta, outDir string, sc *benchScenario, n, rep int) *benchResult {
	meta.LoadAverageAtCase, meta.CPUPressureAtCase = benchHostLoad()
	res := &benchResult{Scenario: sc.ID, ScenarioName: sc.Name, Tenants: n, Rep: rep, Latency: cfg.Latency, Meta: meta, StartedAt: time.Now().UTC()}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
	defer cancel()

	restCfg, stopControlPlane, err := benchControlPlane()
	if err != nil {
		res.Error = "start envtest: " + err.Error()
		return res
	}
	c := &benchCase{
		t: t, ctx: ctx, cfg: cfg, scenario: sc, n: n, res: res, outDir: outDir,
		restCfg: restCfg, ns: "bench", rng: mathrand.New(mathrand.NewPCG(cfg.Seed, uint64(rep))),
		api: benchNewAPICounter(), clientStats: benchNewClientStats(), obs: benchNewObserver(),
		workers: cfg.Workers, snapshotBudget: cfg.SnapshotBudget,
	}
	if sc.Workers != 0 {
		c.workers = sc.Workers
	}
	res.Workers = c.workers
	defer func() {
		if err := c.stopOperator(); err != nil && res.Error == "" {
			res.Error = "stop operator: " + err.Error()
		}
		if err := stopControlPlane(); err != nil {
			t.Logf("stop envtest: %v", err)
		}
	}()
	if err := c.setup(); err != nil {
		res.Error = "setup: " + err.Error()
		return res
	}
	start := time.Now()
	if err := c.seed(); err != nil {
		res.Error = "seed: " + err.Error()
		return res
	}
	res.SeedSeconds = time.Since(start).Seconds()
	c.logf("seeded %d tenants in %.1fs", n, res.SeedSeconds)
	if err := sc.Run(c); err != nil {
		res.Error = err.Error()
	}
	return res
}

func (c *benchCase) logf(format string, args ...any) {
	c.t.Helper()
	c.t.Logf("[%s n=%d rep %d] %s", c.scenario.ID, c.n, c.res.Rep, fmt.Sprintf(format, args...))
}

func (c *benchCase) setup() error {
	c.scheme = k8sruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(c.scheme); err != nil {
		return err
	}
	if err := v1beta1.AddToScheme(c.scheme); err != nil {
		return err
	}
	fxCfg := rest.CopyConfig(c.restCfg)
	fxCfg.QPS, fxCfg.Burst = -1, 0
	fx, err := client.New(fxCfg, client.Options{Scheme: c.scheme})
	if err != nil {
		return err
	}
	c.fx = fx
	c.cluster = fakemysql.NewCluster()
	c.a, c.b = benchNewServer(c.cluster, benchSiteA), benchNewServer(c.cluster, benchSiteB)
	c.cluster.Route(benchSiteAddr(c.ns, benchSiteA), c.a)
	c.cluster.Route(benchSiteAddr(c.ns, benchSiteB), c.b)
	for _, s := range []*fakemysql.Server{c.a, c.b} {
		s.SetStatementRetention(false)
		s.SetLatency(c.cfg.Profile)
	}
	// B starts as A's replica.
	c.b.SetSuperReadOnly(true)
	return nil
}

// benchParallel runs f for 0..n-1 on at most workers goroutines and
// returns the first error.
func benchParallel(n, workers int, f func(i int) error) error {
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	next := make(chan int)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				if err := f(i); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
				}
			}
		}()
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
	return firstErr
}

// seed creates the group, its credential, the shared principal and every
// tenant with its Ready status, and loads the same MySQL state into both
// servers. Nothing here is measured.
func (c *benchCase) seed() error {
	ctx := c.ctx
	if err := c.fx.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: c.ns}}); err != nil {
		return err
	}
	if err := c.fx.Create(ctx, benchOperatorSecret(c.ns)); err != nil {
		return err
	}
	fg, err := c.createGroup(c.ns, c.a, c.b)
	if err != nil {
		return err
	}
	c.setGroup(fg)
	c.tenants = benchFixtures(c.n, c.cfg.Seed)
	if c.scenario.Tenants != nil {
		c.scenario.Tenants(c.tenants)
	}
	if err := benchParallel(len(c.tenants), 32, func(i int) error { return c.createTenant(c.tenants[i], true) }); err != nil {
		return err
	}
	return c.seedServers(c.tenants, c.a, c.b)
}

// createGroup creates the group of namespace ns, its Ready status with a
// on the active site and b its replica.
func (c *benchCase) createGroup(ns string, a, b *fakemysql.Server) (*v1beta1.MysqlFailoverGroup, error) {
	fg := benchGroup(ns)
	if err := c.fx.Create(c.ctx, fg); err != nil {
		return nil, fmt.Errorf("create group: %w", err)
	}
	now := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	fg.Status = v1beta1.MysqlFailoverGroupStatus{
		ActiveSite:         benchSiteA,
		TopologyGeneration: 1,
		Sites: []v1beta1.SiteStatus{
			{Name: benchSiteA, State: v1beta1.SiteStateWritable, ServerUUID: a.ServerUUID},
			{Name: benchSiteB, State: v1beta1.SiteStateReadOnly, ServerUUID: b.ServerUUID},
		},
		LastFailover: &v1beta1.FailoverRecord{FailoverRecordRef: v1beta1.FailoverRecordRef{Time: &now, Target: benchSiteA, Sequence: 1}},
	}
	benchSetGroupReady(&fg.Status, metav1.ConditionTrue, v1beta1.ReasonHealthy, "healthy")
	if err := c.fx.Status().Update(c.ctx, fg); err != nil {
		return nil, fmt.Errorf("group status: %w", err)
	}
	return fg, nil
}

// seedServers loads the tenants' MySQL state into both of a group's
// servers, and the scenario's extra server state.
func (c *benchCase) seedServers(tenants []*benchTenant, servers ...*fakemysql.Server) error {
	for _, s := range servers {
		for _, tn := range tenants {
			if err := s.SeedTenant(tn.Desired()); err != nil {
				return err
			}
		}
		if c.scenario.Servers != nil {
			c.scenario.Servers(tenants, s)
		}
		// The real servers computed every stored hash when the password
		// was set; the fake does it now, outside the window.
		s.PrecomputeAuthStrings()
	}
	return nil
}

// createTenant creates a tenant's Secrets and CR and, when ready, writes
// the status the reconciler's Ready stamp would.
func (c *benchCase) createTenant(tn *benchTenant, ready bool) error {
	return c.createTenantIn(c.ns, c.fg, tn, ready)
}

// createTenantIn is createTenant for the group fg of namespace ns.
func (c *benchCase) createTenantIn(ns string, fg *v1beta1.MysqlFailoverGroup, tn *benchTenant, ready bool) error {
	secrets := map[string]*corev1.Secret{}
	for _, s := range tn.Secrets(ns) {
		if err := c.fx.Create(c.ctx, s); err != nil {
			return fmt.Errorf("create secret %s: %w", s.Name, err)
		}
		secrets[s.Name] = s
	}
	cr := tn.CR(ns)
	if err := c.fx.Create(c.ctx, cr); err != nil {
		return fmt.Errorf("create %s: %w", cr.Name, err)
	}
	if !ready {
		return nil
	}
	seed := seedReadyStatus
	if c.scenario.Legacy {
		seed = seedLegacyReadyStatus
	}
	st, err := seed(cr, secrets[tn.OwnerSecret], secrets, fg, metav1.NewTime(time.Now()))
	if err != nil {
		return err
	}
	cr.Status = st
	if err := c.fx.Status().Update(c.ctx, cr); err != nil {
		return fmt.Errorf("status of %s: %w", cr.Name, err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// The operator under test
// ---------------------------------------------------------------------------

// startOperator starts a manager running only the MysqlDatabase reconciler,
// wired as cmd/bloodraven wires it, on a rest.Config whose client-side rate
// limiting is off (QPS -1, as production's config does) and whose transport
// counts every request. Its cache is cold: a restart starts from nothing.
func (c *benchCase) startOperator() error {
	q, err := benchReadQueue()
	if err != nil {
		return err
	}
	c.depthOffset = q.Depth
	cfg := rest.CopyConfig(c.restCfg)
	cfg.QPS, cfg.Burst = -1, 0
	cfg.WrapTransport = c.api.wrap
	skip := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 c.scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             ctrlconfig.Controller{SkipNameValidation: &skip},
	})
	if err != nil {
		return err
	}
	r := &MysqlDatabaseReconciler{
		Client:   &countingClient{Client: mgr.GetClient(), stats: c.clientStats},
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorderFor("bloodraven-database"),
		OpenDB:   c.cluster.Dialer(),

		MaxConcurrentReconciles: c.workers,
		SnapshotMemoryBudget:    c.snapshotBudget,
	}
	if err := r.SetupWithManager(mgr); err != nil {
		return err
	}
	informer, err := mgr.GetCache().GetInformer(c.ctx, &v1beta1.MysqlDatabase{})
	if err != nil {
		return err
	}
	if _, err := informer.AddEventHandler(c.obs.handler()); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(c.ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	c.opCancel, c.opDone = cancel, done
	return nil
}

func (c *benchCase) stopOperator() error {
	if c.opCancel == nil {
		return nil
	}
	c.opCancel()
	err := <-c.opDone
	c.opCancel, c.opDone = nil, nil
	return err
}

// baseline waits, unmeasured, until the operator has settled over the
// seeded tenants.
func (c *benchCase) baseline() error {
	start := time.Now()
	_, err := benchWaitQuiescent(c.ctx, c.depthOffset, 5*time.Second, c.cfg.Timeout, func(q benchQueueState) {
		c.logf("baseline: waiting for quiescence (depth %.0f, active %.0f, reconciles %.0f)", q.Depth, q.ActiveWorkers, q.ReconcileTotal)
	})
	c.res.BaselineSeconds = time.Since(start).Seconds()
	c.logf("baseline quiescent after %.1fs", c.res.BaselineSeconds)
	return err
}

// ---------------------------------------------------------------------------
// The measured window
// ---------------------------------------------------------------------------

type benchWindow struct {
	start    time.Time
	expected int
	queue    benchQueueState
	api      []benchAPICount
	client   benchClientCounts
	sql      map[string]fakemysql.Counters
	proc     benchProcessSample
	profPath string
	profFile *os.File
	verify   benchVerifyCounts
	heap     *benchHeapSampler
	budget   benchBudgetWindow
}

// openWindow starts every measurement immediately before the trigger.
// complete is the scenario's convergence predicate; readyOn, when not nil,
// the 5f0aca8f harness's predicate for the same scenario (see
// benchObserver.start).
func (c *benchCase) openWindow(expected []string, complete, readyOn func(*v1beta1.MysqlDatabase) bool) (*benchWindow, error) {
	runtime.GC()
	w := &benchWindow{
		api:    c.api.snapshot(),
		client: c.clientStats.snapshot(),
		sql:    map[string]fakemysql.Counters{},
	}
	for _, s := range c.servers() {
		w.sql[s.Name] = s.Counters()
	}
	w.profPath = filepath.Join(c.outDir, benchCaseName(c.scenario.ID, c.n, c.cfg.Latency, c.cfg.CPUQuota, c.res.Rep)+".cpu.pprof")
	f, err := os.Create(w.profPath)
	if err != nil {
		return nil, err
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		f.Close()
		return nil, err
	}
	w.profFile = f
	if w.queue, err = benchReadQueue(); err != nil {
		return nil, err
	}
	w.proc = benchSampleProcess()
	w.verify = c.verifyCounts()
	w.budget = c.openBudgetWindow()
	w.heap = benchStartHeapSampler()
	w.start = time.Now()
	w.expected = len(expected)
	c.obs.start(w.start, expected, complete, readyOn)
	return w, nil
}

// closeWindow stops every measurement and fills the result.
func (c *benchCase) closeWindow(w *benchWindow, end time.Time) {
	proc := benchSampleProcess()
	c.res.PeakHeapBytes = w.heap.stop()
	c.res.Verify = c.verifyCounts().sub(w.verify)
	c.closeBudgetWindow(w.budget, end)
	pprof.StopCPUProfile()
	_ = w.profFile.Close()
	res := c.res
	res.Status = c.obs.stop(end)
	res.API = benchAPIDelta(w.api, c.api.snapshot())
	for _, r := range res.API {
		res.APITotals.Requests += r.Count
		res.APITotals.RequestBytes += r.RequestBytes
		res.APITotals.ResponseBytes += r.ResponseBytes
		if r.Resource == "mysqldatabases" && r.Subresource == "status" && r.Verb == "patch" {
			res.APITotals.StatusPatches += r.Count
		}
		if r.Resource == "events" {
			res.APITotals.Events += r.Count
		}
	}
	res.Client = c.clientStats.snapshot().sub(w.client)
	res.ClientTotals = benchClientTotals{
		Gets:               benchSum(res.Client.Gets),
		NamespaceWideLists: benchSum(res.Client.Lists),
		IndexedLists:       benchSum(res.Client.IndexedLists),
		ListItems:          benchSum(res.Client.ListItems),
	}
	res.SQL = map[string]fakemysql.Counters{}
	for _, s := range c.servers() {
		res.SQL[s.Name] = s.Counters().Sub(w.sql[s.Name])
	}
	res.CPUSeconds = (proc.cpu - w.proc.cpu).Seconds()
	res.AllocBytes = proc.allocBytes - w.proc.allocBytes
	res.AllocObjects = proc.allocObject - w.proc.allocObject
	if q, err := benchReadQueue(); err == nil {
		res.Reconciles = int64(q.ReconcileTotal - w.queue.ReconcileTotal)
	}
	res.ProfilePath = w.profPath
	res.Profile = benchAttributeProfile(w.profPath)
}

// awaitConvergence waits until every expected tenant has completed, the
// operator is quiescent, and checks the target server against every
// tenant's contract. It closes the window.
func (c *benchCase) awaitConvergence(w *benchWindow, target *fakemysql.Server, oldPrimary *fakemysql.Server, desired []fakemysql.Tenant) error {
	expected := w.expected
	deadline := time.Now().Add(c.cfg.Timeout)
	nextLog := time.Now().Add(30 * time.Second)
	for c.obs.completed() < expected {
		if time.Now().After(deadline) || c.ctx.Err() != nil {
			c.closeWindow(w, time.Now())
			return fmt.Errorf("%d of %d tenants converged before the timeout; incomplete: %s",
				c.obs.completed(), expected, strings.Join(c.obs.incomplete(10), "; "))
		}
		if time.Now().After(nextLog) {
			c.logf("converging: %d/%d tenants", c.obs.completed(), expected)
			nextLog = time.Now().Add(30 * time.Second)
		}
		time.Sleep(100 * time.Millisecond)
	}
	converged := c.obs.lastCompletion()
	lastActivity, qerr := benchWaitQuiescent(c.ctx, c.depthOffset, 5*time.Second, time.Until(deadline), nil)
	end := benchLater(converged, lastActivity)
	c.closeWindow(w, end)
	c.res.ConvergedSeconds = converged.Sub(w.start).Seconds()
	c.res.LastActivitySeconds = lastActivity.Sub(w.start).Seconds()
	c.res.WallSeconds = end.Sub(w.start).Seconds()
	c.res.TargetSite = target.Name
	c.res.TargetSQL = c.res.SQL[target.Name]
	if oldPrimary != nil {
		m := c.res.SQL[oldPrimary.Name].Mutations
		c.res.OldPrimaryMutations = &m
	}
	for _, d := range desired {
		if err := target.AssertTenant(d); err != nil {
			c.res.Incorrect++
			if len(c.res.IncorrectSamples) < 10 {
				c.res.IncorrectSamples = append(c.res.IncorrectSamples, err.Error())
			}
		}
	}
	// Expected tenants that never completed, or completed and then left
	// Ready again or lost their receipt, end incorrect too.
	c.res.Incorrect += c.res.Status.Expected - c.res.Status.Completed + c.res.Status.RelapsedAtEnd
	switch {
	case qerr != nil:
		return qerr
	case c.res.Incorrect > 0:
		return fmt.Errorf("%d tenants in an incorrect final state, e.g. %s", c.res.Incorrect, strings.Join(c.res.IncorrectSamples, "; "))
	}
	return nil
}

func (c *benchCase) names() []string {
	out := make([]string, len(c.tenants))
	for i, tn := range c.tenants {
		out[i] = c.key(tn.Name)
	}
	return out
}

// key is the observer's name of the primary group's tenant name.
func (c *benchCase) key(name string) string { return benchObservedKey(c.ns, name) }

func (c *benchCase) desired() []fakemysql.Tenant {
	out := make([]fakemysql.Tenant, len(c.tenants))
	for i, tn := range c.tenants {
		out[i] = tn.Desired()
	}
	return out
}

// benchReadyOn is the convergence predicate of the harness that measured
// the "before" commit (5f0aca8f, which had no receipts): Ready with
// status.activeSite on site. It is kept as each window's readyOn, so
// before and after compare (benchStatusStats.ReadyWithoutReceipt).
func benchReadyOn(site string) func(*v1beta1.MysqlDatabase) bool {
	return func(m *v1beta1.MysqlDatabase) bool { return benchIsReady(m) && m.Status.ActiveSite == site }
}

// readyWithReceipt is the convergence predicate (plan 6.3 step 6): Ready
// on site with the receipt of the authority the harness last published
// (status.verifiedEpoch equal to computeTenantAuthority's epoch of the
// group as last written). A tenant stamped Ready without that receipt has
// not converged.
func (c *benchCase) readyWithReceipt(site string) func(*v1beta1.MysqlDatabase) bool {
	ready := benchReadyOn(site)
	return func(m *v1beta1.MysqlDatabase) bool {
		e := c.targetEpoch()
		return ready(m) && e != "" && m.Status.VerifiedEpoch == e
	}
}

// ---------------------------------------------------------------------------
// Group status writes (the topology manager's, played by the fixture)
// ---------------------------------------------------------------------------

func (c *benchCase) updateGroupStatus(mutate func(st *v1beta1.MysqlFailoverGroupStatus)) error {
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var fg v1beta1.MysqlFailoverGroup
		if err := c.fx.Get(c.ctx, client.ObjectKeyFromObject(c.fg), &fg); err != nil {
			return err
		}
		mutate(&fg.Status)
		if err := c.fx.Status().Update(c.ctx, &fg); err != nil {
			return err
		}
		c.setGroup(&fg)
		return nil
	})
}

// setGroup records fg as the group the harness last wrote. Its authority
// epoch becomes the receipt converged tenants must carry; when it changes,
// tenants whose latest state already carries it are completed now
// (benchObserver.recheck).
func (c *benchCase) setGroup(fg *v1beta1.MysqlFailoverGroup) {
	c.fg = fg
	epoch := computeTenantAuthority(fg, time.Now()).epoch
	if prev, _ := c.epoch.Load().(string); prev != epoch {
		c.epoch.Store(epoch)
		c.obs.recheck()
	}
}

func (c *benchCase) targetEpoch() string {
	e, _ := c.epoch.Load().(string)
	return e
}

func benchSetSite(st *v1beta1.MysqlFailoverGroupStatus, name string, state v1beta1.SiteState, uuid string) {
	for i := range st.Sites {
		if st.Sites[i].Name == name {
			st.Sites[i].State = state
			if uuid != "" {
				st.Sites[i].ServerUUID = uuid
			}
			return
		}
	}
}

// benchSetGroupReady sets the group's Ready condition as the topology
// manager's poll writes it.
func benchSetGroupReady(st *v1beta1.MysqlFailoverGroupStatus, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&st.Conditions, metav1.Condition{Type: v1beta1.ConditionReady, Status: status, Reason: reason, Message: message})
}

// promoteRecord applies the topology manager's record of a promotion of B:
// the active site, the next topology generation and the next failover
// sequence.
func benchPromoteRecord(st *v1beta1.MysqlFailoverGroupStatus, at metav1.Time) {
	seq := int64(1)
	if st.LastFailover != nil {
		seq = st.LastFailover.Sequence + 1
	}
	st.ActiveSite = benchSiteB
	st.TopologyGeneration++
	st.LastFailover = &v1beta1.FailoverRecord{FailoverRecordRef: v1beta1.FailoverRecordRef{Time: &at, Target: benchSiteB, Sequence: seq}}
}

// ---------------------------------------------------------------------------
// S1: startup
// ---------------------------------------------------------------------------

func benchRunStartup(c *benchCase) error {
	w, err := c.openWindow(c.names(), c.readyWithReceipt(benchSiteA), benchReadyOn(benchSiteA))
	if err != nil {
		return err
	}
	if err := c.startOperator(); err != nil {
		c.closeWindow(w, time.Now())
		return err
	}
	return c.awaitConvergence(w, c.a, nil, c.desired())
}

// ---------------------------------------------------------------------------
// S2, S4, S5: unplanned failover, lossless or lossy, optionally with an
// operator restart mid-sweep
// ---------------------------------------------------------------------------

// benchReadOnlyWindow is how long B stays super_read_only after the active
// site moves, as an unplanned promotion leaves it until it is confirmed.
const benchReadOnlyWindow = 3 * time.Second

func benchRunFailover(c *benchCase, lossy, restart bool) error {
	if err := c.startOperator(); err != nil {
		return err
	}
	if err := c.baseline(); err != nil {
		return err
	}
	lag := 0
	if lossy {
		var err error
		if lag, err = c.lossyPreamble(); err != nil {
			return err
		}
	}
	w, err := c.openWindow(c.names(), c.readyWithReceipt(benchSiteB), benchReadyOn(benchSiteB))
	if err != nil {
		return err
	}
	lost, err := c.cluster.Promote(benchSiteA, benchSiteB, lag)
	if err != nil {
		c.closeWindow(w, time.Now())
		return err
	}
	c.res.LostStatements = len(lost)
	at := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	if err := c.updateGroupStatus(func(st *v1beta1.MysqlFailoverGroupStatus) {
		benchPromoteRecord(st, at)
		benchSetSite(st, benchSiteA, v1beta1.SiteStateUnreachable, "")
	}); err != nil {
		c.closeWindow(w, time.Now())
		return fmt.Errorf("trigger: %w", err)
	}
	c.res.TriggerAckSeconds = time.Since(w.start).Seconds()
	time.Sleep(benchReadOnlyWindow)
	c.b.SetSuperReadOnly(false)
	if err := c.updateGroupStatus(func(st *v1beta1.MysqlFailoverGroupStatus) {
		benchSetSite(st, benchSiteB, v1beta1.SiteStateWritable, c.b.ServerUUID)
	}); err != nil {
		c.closeWindow(w, time.Now())
		return fmt.Errorf("publish writable: %w", err)
	}
	if restart {
		threshold := (c.n*3 + 9) / 10
		for c.obs.completed() < threshold {
			if c.ctx.Err() != nil {
				c.closeWindow(w, time.Now())
				return fmt.Errorf("timed out before %d tenants converged for the restart", threshold)
			}
			time.Sleep(20 * time.Millisecond)
		}
		c.res.RestartAfterCompleted = c.obs.completed()
		c.res.RestartAtSeconds = time.Since(w.start).Seconds()
		if err := c.stopOperator(); err != nil {
			c.closeWindow(w, time.Now())
			return fmt.Errorf("stop for restart: %w", err)
		}
		if err := c.startOperator(); err != nil {
			c.closeWindow(w, time.Now())
			return fmt.Errorf("restart: %w", err)
		}
	}
	return c.awaitConvergence(w, c.b, c.a, c.desired())
}

// lossyPreamble makes the changes B will not receive, unmeasured: owner
// password rotations on 1% of tenants, a users[] limit change plus a
// privilege narrowing on 1%, and 5 new tenants. It waits until A holds all
// of them and returns how many binlog entries B must miss.
func (c *benchCase) lossyPreamble() (int, error) {
	mark := c.a.LogLen()
	k := max(1, c.n/100)
	touched := map[string]bool{}
	for _, tn := range c.tenants[:k] {
		tn.OwnerPass = benchPassword(c.rng)
		if err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
			var s corev1.Secret
			if err := c.fx.Get(c.ctx, types.NamespacedName{Namespace: c.ns, Name: tn.OwnerSecret}, &s); err != nil {
				return err
			}
			s.Data["password"] = []byte(tn.OwnerPass)
			return c.fx.Update(c.ctx, &s)
		}); err != nil {
			return 0, fmt.Errorf("rotate %s: %w", tn.OwnerSecret, err)
		}
		touched[tn.Name] = true
	}
	changed := 0
	for _, tn := range c.tenants {
		if changed == k {
			break
		}
		if tn.Kind != benchWithUser || touched[tn.Name] {
			continue
		}
		tn.UserLimits = v1beta1.MysqlUserResourceLimits{MaxUserConnections: 20, MaxQueriesPerHour: 7000}
		tn.UserPrivs = []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeShowView}
		if err := c.updateSpec(tn); err != nil {
			return 0, err
		}
		touched[tn.Name] = true
		changed++
	}
	for i := range 5 {
		tn := benchNewTenant(c.n+i, c.rng)
		if err := c.createTenant(tn, false); err != nil {
			return 0, err
		}
		c.tenants = append(c.tenants, tn)
		touched[tn.Name] = true
	}
	// Wait until A holds every change, then until the operator settles.
	deadline := time.Now().Add(c.cfg.Timeout)
	for {
		var pending []string
		for _, tn := range c.tenants {
			if touched[tn.Name] {
				if err := c.a.AssertTenant(tn.Desired()); err != nil {
					pending = append(pending, err.Error())
				}
			}
		}
		if len(pending) == 0 {
			break
		}
		if time.Now().After(deadline) {
			return 0, fmt.Errorf("lossy preamble: %d tenants not applied on %s, e.g. %s", len(pending), benchSiteA, pending[0])
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err := c.baseline(); err != nil {
		return 0, err
	}
	c.res.LossyTouchedTenants = len(touched)
	return c.a.LogLen() - mark, nil
}

// updateSpec writes the tenant's current fixture fields to its CR spec.
func (c *benchCase) updateSpec(tn *benchTenant) error {
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var cr v1beta1.MysqlDatabase
		if err := c.fx.Get(c.ctx, types.NamespacedName{Namespace: c.ns, Name: tn.Name}, &cr); err != nil {
			return err
		}
		cr.Spec = tn.CR(c.ns).Spec
		return c.fx.Update(c.ctx, &cr)
	})
}

// ---------------------------------------------------------------------------
// S3: planned failover, driven through the planned-failover engine's
// status sequence
// ---------------------------------------------------------------------------

// The phase dwell times of the planned run. WaitingForLag is the one the
// plan fixes (10s); the others are short engine steps.
const (
	benchPlannedStep = 500 * time.Millisecond
	benchPlannedLag  = 10 * time.Second
)

func benchRunPlanned(c *benchCase) error {
	if err := c.startOperator(); err != nil {
		return err
	}
	if err := c.baseline(); err != nil {
		return err
	}
	w, err := c.openWindow(c.names(), c.readyWithReceipt(benchSiteB), benchReadyOn(benchSiteB))
	if err != nil {
		return err
	}
	fail := func(step string, err error) error {
		c.closeWindow(w, time.Now())
		return fmt.Errorf("planned failover %s: %w", step, err)
	}
	ts := func() metav1.Time { return metav1.NewTime(time.Now().UTC().Truncate(time.Second)) }
	runID := benchRunID()
	var pf v1beta1.PlannedFailoverStatus
	write := func(mutate func(st *v1beta1.MysqlFailoverGroupStatus)) error {
		return c.updateGroupStatus(func(st *v1beta1.MysqlFailoverGroupStatus) {
			if mutate != nil {
				mutate(st)
			}
			pf.Revision++
			st.PlannedFailover = pf.DeepCopy()
		})
	}

	// Admitting: the request is stamped with a runID; nothing is owned.
	start := ts()
	baseline := c.fg.Status.LastFailover.FailoverRecordRef
	pf = v1beta1.PlannedFailoverStatus{
		RunID: runID, Phase: v1beta1.PlannedFailoverPhaseAdmitting, TargetSite: benchSiteB, StartTime: start,
		Settings: v1beta1.PlannedFailoverSettings{
			MaxLagWait:   metav1.Duration{Duration: 5 * time.Minute},
			DrainTimeout: metav1.Duration{Duration: 30 * time.Second},
		},
		Admission: &v1beta1.PlannedFailoverAdmission{DeadlineTime: new(metav1.NewTime(start.Add(time.Minute)))},
		Message:   "admitted; waiting for the claim",
	}
	if err := write(nil); err != nil {
		return fail("Admitting", err)
	}
	c.res.TriggerAckSeconds = time.Since(w.start).Seconds()
	time.Sleep(benchPlannedStep)

	// Fencing: the claim is granted and the fence intent is durable; the
	// source goes super_read_only.
	claimed := ts()
	pf.Phase = v1beta1.PlannedFailoverPhaseFencing
	pf.SourceSite, pf.ClaimTime, pf.ClaimBaseline = benchSiteA, &claimed, baseline.DeepCopy()
	pf.Fence = &v1beta1.PlannedFailoverFenceRecord{State: v1beta1.PlannedFailoverFenceIntended, IntentTime: claimed, SourceServerUUID: c.a.ServerUUID}
	pf.Message = fmt.Sprintf("claim granted; fencing source %q", benchSiteA)
	if err := write(nil); err != nil {
		return fail("Fencing", err)
	}
	c.a.SetSuperReadOnly(true)
	// The topology manager's next poll publishes the planned write pause:
	// the fenced source ReadOnly, no active site, and the group Ready
	// False with reason PlannedWritePause (runner.go). Tenants must stay
	// Ready through it without SQL.
	if err := c.updateGroupStatus(func(st *v1beta1.MysqlFailoverGroupStatus) {
		st.ActiveSite = ""
		benchSetSite(st, benchSiteA, v1beta1.SiteStateReadOnly, "")
		benchSetSite(st, benchSiteB, v1beta1.SiteStateReadOnly, "")
		benchSetGroupReady(st, metav1.ConditionFalse, v1beta1.ReasonPlannedWritePause,
			fmt.Sprintf("planned failover %s from %s to %s", runID, benchSiteA, benchSiteB))
	}); err != nil {
		return fail("write pause", err)
	}
	time.Sleep(benchPlannedStep)

	// Draining: the fence is applied; application connections are killed.
	applied := ts()
	pf.Phase = v1beta1.PlannedFailoverPhaseDraining
	pf.Fence.State, pf.Fence.ApplyTime = v1beta1.PlannedFailoverFenceApplied, &applied
	pf.Drain = &v1beta1.PlannedFailoverDrainRecord{StartTime: applied}
	pf.Message = "source fenced; draining connections"
	if err := write(nil); err != nil {
		return fail("Draining", err)
	}
	time.Sleep(benchPlannedStep)

	// WaitingForLag: the target catches up with the fenced source.
	drained := ts()
	pf.Phase = v1beta1.PlannedFailoverPhaseWaitingForLag
	pf.Drain.CompletionTime = &drained
	pf.LagWait = &v1beta1.PlannedFailoverLagWaitRecord{StartTime: drained}
	pf.Message = "waiting for the target to apply the fenced set"
	if err := write(nil); err != nil {
		return fail("WaitingForLag", err)
	}
	time.Sleep(benchPlannedLag)
	if _, err := c.cluster.Promote(benchSiteA, benchSiteB, 0); err != nil {
		return fail("catch-up", err)
	}

	// Promoting: the promotion intent is durable; the target is promoted
	// and the topology manager records it (the S2 moves).
	caughtUp := ts()
	pf.Phase = v1beta1.PlannedFailoverPhasePromoting
	pf.LagWait.CatchUpTime = &caughtUp
	pf.Promotion = &v1beta1.PlannedFailoverPromotionRecord{State: v1beta1.PlannedFailoverPromotionIntended, IntentTime: caughtUp, TargetServerUUID: c.b.ServerUUID}
	pf.Message = fmt.Sprintf("promoting %q", benchSiteB)
	if err := write(nil); err != nil {
		return fail("Promoting", err)
	}
	time.Sleep(benchPlannedStep)
	c.b.SetSuperReadOnly(false)
	// The poll publishes the target under the fence: a site is writable
	// again, so the group's Ready returns to Healthy, while the
	// planned-failover fence (Promoting, then Publishing) still holds
	// until Succeeded lifts it.
	promoted := ts()
	if err := c.updateGroupStatus(func(st *v1beta1.MysqlFailoverGroupStatus) {
		benchSetGroupReady(st, metav1.ConditionTrue, v1beta1.ReasonHealthy, "healthy")
		benchPromoteRecord(st, promoted)
		benchSetSite(st, benchSiteA, v1beta1.SiteStateReadOnly, "")
		benchSetSite(st, benchSiteB, v1beta1.SiteStateWritable, c.b.ServerUUID)
	}); err != nil {
		return fail("promotion record", err)
	}
	time.Sleep(benchPlannedStep)

	// Publishing: confirmed, recorded and published; the claim is released.
	pf.Phase = v1beta1.PlannedFailoverPhasePublishing
	pf.Promotion.State, pf.Promotion.ConfirmationTime = v1beta1.PlannedFailoverPromotionConfirmed, &promoted
	pf.Promotion.FailoverSequence = c.fg.Status.LastFailover.Sequence
	pf.DNS = &v1beta1.PlannedFailoverDNSRecord{State: v1beta1.PlannedFailoverDNSApplied, AttemptTime: promoted}
	pf.Message = fmt.Sprintf("promoted %q; publishing", benchSiteB)
	if err := write(nil); err != nil {
		return fail("Publishing", err)
	}
	time.Sleep(benchPlannedStep)

	// Succeeded: the terminal record.
	pf.Phase = v1beta1.PlannedFailoverPhaseSucceeded
	pf.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSucceeded, CompletionTime: ts()}
	pf.Message = fmt.Sprintf("planned failover to %q succeeded", benchSiteB)
	if err := write(nil); err != nil {
		return fail("Succeeded", err)
	}
	return c.awaitConvergence(w, c.b, c.a, c.desired())
}

func benchRunID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// ---------------------------------------------------------------------------
// S6: one tenant's spec edit
// ---------------------------------------------------------------------------

func benchRunEdit(c *benchCase) error {
	if err := c.startOperator(); err != nil {
		return err
	}
	if err := c.baseline(); err != nil {
		return err
	}
	tn := c.tenants[0]
	var current v1beta1.MysqlDatabase
	if err := c.fx.Get(c.ctx, types.NamespacedName{Namespace: c.ns, Name: tn.Name}, &current); err != nil {
		return err
	}
	wantGen := current.Generation + 1
	ready, readyOn := c.readyWithReceipt(benchSiteA), benchReadyOn(benchSiteA)
	w, err := c.openWindow([]string{c.key(tn.Name)},
		func(m *v1beta1.MysqlDatabase) bool { return m.Generation >= wantGen && ready(m) },
		func(m *v1beta1.MysqlDatabase) bool { return m.Generation >= wantGen && readyOn(m) })
	if err != nil {
		return err
	}
	tn.OwnerPrivs = []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeInsert, v1beta1.PrivilegeUpdate, v1beta1.PrivilegeDelete}
	if err := c.updateSpec(tn); err != nil {
		c.closeWindow(w, time.Now())
		return err
	}
	c.res.TriggerAckSeconds = time.Since(w.start).Seconds()
	return c.awaitConvergence(w, c.a, nil, c.desired())
}

// ---------------------------------------------------------------------------
// Results
// ---------------------------------------------------------------------------

type benchAPITotals struct {
	Requests      int64 `json:"requests"`
	StatusPatches int64 `json:"mysqldatabaseStatusPatches"`
	Events        int64 `json:"eventWrites"`
	RequestBytes  int64 `json:"requestBytes"`
	ResponseBytes int64 `json:"responseBytes"`
}

type benchClientTotals struct {
	Gets               int64 `json:"gets"`
	NamespaceWideLists int64 `json:"namespaceWideLists"`
	IndexedLists       int64 `json:"indexedLists"`
	ListItems          int64 `json:"listItems"`
}

type benchResult struct {
	Scenario     string    `json:"scenario"`
	ScenarioName string    `json:"scenarioName"`
	Tenants      int       `json:"tenants"`
	Rep          int       `json:"rep"`
	Latency      string    `json:"latency"`
	Meta         benchMeta `json:"meta"`
	StartedAt    time.Time `json:"startedAt"`
	Error        string    `json:"error,omitempty"`

	SeedSeconds     float64 `json:"seedSeconds"`
	BaselineSeconds float64 `json:"baselineSeconds,omitempty"`

	// The window starts immediately before the trigger write.
	TriggerAckSeconds   float64 `json:"triggerAckSeconds"`
	ConvergedSeconds    float64 `json:"convergedSeconds"`
	LastActivitySeconds float64 `json:"lastActivitySeconds"`
	WallSeconds         float64 `json:"wallSeconds"`

	// Reconciles is the number of MysqlDatabase reconciles that finished
	// in the window, whatever their result.
	Reconciles   int64                         `json:"reconciles"`
	Status       benchStatusStats              `json:"status"`
	APITotals    benchAPITotals                `json:"apiTotals"`
	API          []benchAPICount               `json:"api"`
	ClientTotals benchClientTotals             `json:"cacheTotals"`
	Client       benchClientCounts             `json:"cache"`
	SQL          map[string]fakemysql.Counters `json:"sql"`
	TargetSite   string                        `json:"targetSite"`
	TargetSQL    fakemysql.Counters            `json:"targetSQL"`
	// OldPrimaryMutations counts statements that reached the old primary
	// after the trigger and executed there (nil: no failover).
	OldPrimaryMutations *int64 `json:"oldPrimaryMutations,omitempty"`

	CPUSeconds   float64             `json:"processCPUSeconds"`
	AllocBytes   uint64              `json:"allocBytes"`
	AllocObjects uint64              `json:"allocObjects"`
	Profile      benchProfileSummary `json:"cpuProfile"`
	ProfilePath  string              `json:"cpuProfilePath"`

	Incorrect        int      `json:"incorrectFinalStates"`
	IncorrectSamples []string `json:"incorrectSamples,omitempty"`

	// Workers is the reconciler's MaxConcurrentReconciles for the case.
	Workers int `json:"workers"`
	// PeakHeapBytes is the largest live-heap sample (every 100 ms) of the
	// test process in the window: operator, fake MySQL and harness
	// together, so an upper bound on the operator's own peak.
	PeakHeapBytes uint64 `json:"processPeakHeapBytes"`
	// Verify are the tenant-verification counters over the window.
	Verify benchVerifyCounts `json:"verification"`
	// StormTenants is S10's number of failing tenants, and
	// StormReconcilesPerTenant their reconciles each in the window.
	StormTenants             int     `json:"stormTenants,omitempty"`
	StormReconcilesPerTenant float64 `json:"stormReconcilesPerTenant,omitempty"`

	LostStatements        int     `json:"lostStatements,omitempty"`
	LossyTouchedTenants   int     `json:"lossyTouchedTenants,omitempty"`
	RestartAfterCompleted int     `json:"restartAfterCompleted,omitempty"`
	RestartAtSeconds      float64 `json:"restartAtSeconds,omitempty"`

	// Budget is the snapshot memory budget's account of the window.
	Budget *benchBudgetStats `json:"budget,omitempty"`
}

// benchWriteSummary regenerates summary.md from every result in dir: the
// median and min/max across reps of each (scenario, size, latency).
func benchWriteSummary(dir string) error {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return err
	}
	type key struct {
		scenario string
		n        int
		latency  string
		quota    string
	}
	groups := map[key][]*benchResult{}
	// The header describes the newest result; every JSON file keeps its own.
	var newest *benchResult
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		var r benchResult
		if err := json.Unmarshal(raw, &r); err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		k := key{r.Scenario, r.Tenants, r.Latency, r.Meta.CPUQuota}
		groups[k] = append(groups[k], &r)
		if newest == nil || r.StartedAt.After(newest.StartedAt) {
			newest = &r
		}
	}
	keys := make([]key, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.latency != b.latency {
			return a.latency < b.latency
		}
		if a.quota != b.quota {
			return a.quota < b.quota
		}
		if a.scenario != b.scenario {
			return benchScenarioOrder(a.scenario) < benchScenarioOrder(b.scenario)
		}
		return a.n < b.n
	})

	var sb strings.Builder
	sb.WriteString("# Tenant-sweep benchmark summary\n\n")
	if newest != nil {
		meta := newest.Meta
		fmt.Fprintf(&sb, "- Production SHA: `%s` (dirty: %t)\n- Harness SHA: `%s` (dirty: %t)\n- Measured SHA: `%s`\n",
			meta.ProductionSHA, meta.ProductionDirty, meta.HarnessSHA, meta.HarnessDirty, meta.MeasuredSHA)
		fmt.Fprintf(&sb, "- Go %s, GOMAXPROCS %d, %d CPUs; %s; %s\n- Workers %d (BENCH_WORKERS; S8/S8U run 8); fixture seed %d\n",
			meta.GoVersion, meta.GOMAXPROCS, meta.NumCPU, meta.KubeAPIServer, meta.Etcd, meta.Workers, meta.FixtureSeed)
		if meta.CPUQuota != "" {
			fmt.Fprintf(&sb, "- CPU quota: CPUQuota=%s (cgroup cpu.max %s) on the operator, the in-process fake MySQL and the harness; the API server and etcd run outside it\n",
				meta.CPUQuota, meta.CPUMax)
		}
		sb.WriteString("\n")
	}
	sb.WriteString("Each cell is the median across reps, with [min–max] when there is more than one rep. ")
	sb.WriteString("See test/TENANT_SWEEP_BENCH.md for what every column includes and excludes.\n\n")
	sb.WriteString("| Scenario | N | Latency | CPU quota | Workers | Reps | Wall s | p50 / p95 / p99 s | Ready w/o receipt | Left Ready | Max not Ready | API requests | Status patches | NS-wide Lists | List items | SQL mutations (target) | Dials (target) | Old-primary writes | CPU s | Operator CPU s | Fake MySQL CPU s / statements | Alloc MB | Process peak heap MB | Snapshots ok / attempts | Verified / drift / inconclusive / wait | Deferred peer wakes | Incorrect | Errors |\n")
	sb.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, k := range keys {
		rs := groups[k]
		sort.Slice(rs, func(i, j int) bool { return rs[i].Rep < rs[j].Rep })
		var ok []*benchResult
		errs := 0
		for _, r := range rs {
			if r.Error != "" {
				errs++
				continue
			}
			ok = append(ok, r)
		}
		col := func(f func(*benchResult) float64, prec int) string { return benchStat(ok, f, prec) }
		oldPrimary := "n/a"
		if len(ok) > 0 && ok[0].OldPrimaryMutations != nil {
			oldPrimary = col(func(r *benchResult) float64 { return float64(*r.OldPrimaryMutations) }, 0)
		}
		workers := 0
		if len(rs) > 0 {
			workers = rs[0].Workers
		}
		quota := k.quota
		if quota == "" {
			quota = "none"
		}
		fmt.Fprintf(&sb, "| %s | %d | %s | %s | %d | %d | %s | %s / %s / %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s / %s | %s | %s | %s / %s | %s / %s / %s / %s | %s | %s | %d |\n",
			k.scenario, k.n, k.latency, quota, workers, len(rs),
			col(func(r *benchResult) float64 { return r.WallSeconds }, 1),
			col(func(r *benchResult) float64 { return r.Status.CompletionP50 }, 1),
			col(func(r *benchResult) float64 { return r.Status.CompletionP95 }, 1),
			col(func(r *benchResult) float64 { return r.Status.CompletionP99 }, 1),
			col(func(r *benchResult) float64 { return float64(r.Status.ReadyWithoutReceipt) }, 0),
			col(func(r *benchResult) float64 { return float64(r.Status.LeftReadyUnique) }, 0),
			col(func(r *benchResult) float64 { return float64(r.Status.MaxNotReady) }, 0),
			col(func(r *benchResult) float64 { return float64(r.APITotals.Requests) }, 0),
			col(func(r *benchResult) float64 { return float64(r.APITotals.StatusPatches) }, 0),
			col(func(r *benchResult) float64 { return float64(r.ClientTotals.NamespaceWideLists) }, 0),
			col(func(r *benchResult) float64 { return float64(r.ClientTotals.ListItems) }, 0),
			col(func(r *benchResult) float64 { return float64(r.TargetSQL.Mutations) }, 0),
			col(func(r *benchResult) float64 { return float64(r.TargetSQL.Dials) }, 0),
			oldPrimary,
			col(func(r *benchResult) float64 { return r.CPUSeconds }, 1),
			col(func(r *benchResult) float64 { return r.Profile.OperatorSeconds }, 1),
			col(func(r *benchResult) float64 { return r.Profile.FakeSeconds }, 1),
			col(func(r *benchResult) float64 { return float64(benchStatementsServed(r.SQL)) }, 0),
			col(func(r *benchResult) float64 { return float64(r.AllocBytes) / (1 << 20) }, 0),
			col(func(r *benchResult) float64 { return float64(r.PeakHeapBytes) / (1 << 20) }, 0),
			col(func(r *benchResult) float64 { return r.Verify.SnapshotsOK }, 0),
			col(func(r *benchResult) float64 { return r.Verify.SnapshotAttempts }, 0),
			col(func(r *benchResult) float64 { return r.Verify.Verified }, 0),
			col(func(r *benchResult) float64 { return r.Verify.Drift }, 0),
			col(func(r *benchResult) float64 { return r.Verify.Inconclusive }, 0),
			col(func(r *benchResult) float64 { return r.Verify.Wait }, 0),
			col(func(r *benchResult) float64 { return r.Verify.DeferredPeerWakes }, 0),
			col(func(r *benchResult) float64 { return float64(r.Incorrect) }, 0),
			errs)
	}
	var all []*benchResult
	for _, k := range keys {
		all = append(all, groups[k]...)
	}
	benchWriteBudgetSummary(&sb, all)
	return os.WriteFile(filepath.Join(dir, "summary.md"), []byte(sb.String()), 0o644)
}

// benchStatementsServed is every query and statement the fake servers
// answered in the window (both sites): the work behind the fake's CPU
// share, which runs in the operator's process and, under BENCH_CPU_QUOTA,
// inside its quota.
func benchStatementsServed(sql map[string]fakemysql.Counters) int64 {
	var n int64
	for _, c := range sql {
		n += c.Queries + c.ExecAttempts
	}
	return n
}

// benchStat renders the median of f over rs, with [min–max] for several.
func benchStat(rs []*benchResult, f func(*benchResult) float64, prec int) string {
	if len(rs) == 0 {
		return "–"
	}
	vals := make([]float64, len(rs))
	for i, r := range rs {
		vals[i] = f(r)
	}
	slices.Sort(vals)
	median := vals[len(vals)/2]
	if len(vals)%2 == 0 {
		median = (vals[len(vals)/2-1] + vals[len(vals)/2]) / 2
	}
	s := strconv.FormatFloat(median, 'f', prec, 64)
	if len(vals) > 1 {
		s += fmt.Sprintf(" [%s–%s]", strconv.FormatFloat(vals[0], 'f', prec, 64), strconv.FormatFloat(vals[len(vals)-1], 'f', prec, 64))
	}
	return s
}
