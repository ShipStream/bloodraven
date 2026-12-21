//go:build tenantbench

package controller

// Scenarios and measurements of the tenant-sweep benchmark added with
// verified failover sweeps (plan 6.5): the upgrade (S7, S8U), the outage
// recovery (S9), the shared-principal failure storm (S10), process peak
// heap, the verification counters, and the CPU-quota profile.

import (
	"database/sql/driver"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	opmetrics "github.com/shipstream/bloodraven/internal/metrics"
)

// benchVerifyCounts are the verification counters of the bench group.
type benchVerifyCounts struct {
	// SnapshotAttempts is the snapshot duration histogram's sample count:
	// every bulk read, successful or not (read-only, identity mismatch,
	// too large, partial_revokes off, error).
	SnapshotAttempts float64 `json:"snapshotAttempts"`
	// SnapshotOutcomes counts the operator's `tenant verification
	// snapshot` log records by their outcome field (the log schema's
	// contract); SnapshotsOK is its "ok" count, the reads tenants were
	// verified against.
	SnapshotOutcomes  map[string]float64 `json:"snapshotOutcomes,omitempty"`
	SnapshotsOK       float64            `json:"snapshotsOK"`
	Verified          float64            `json:"verified"`
	Drift             float64            `json:"drift"`
	Inconclusive      float64            `json:"inconclusive"`
	Wait              float64            `json:"wait"`
	DeferredPeerWakes float64            `json:"deferredPeerWakes"`
}

func (a benchVerifyCounts) sub(b benchVerifyCounts) benchVerifyCounts {
	outcomes := map[string]float64{}
	for k, v := range a.SnapshotOutcomes {
		if d := v - b.SnapshotOutcomes[k]; d != 0 {
			outcomes[k] = d
		}
	}
	return benchVerifyCounts{
		SnapshotAttempts: a.SnapshotAttempts - b.SnapshotAttempts, SnapshotOutcomes: outcomes,
		SnapshotsOK: outcomes[snapshotOutcomeOK],
		Verified:    a.Verified - b.Verified, Drift: a.Drift - b.Drift,
		Inconclusive: a.Inconclusive - b.Inconclusive, Wait: a.Wait - b.Wait,
		DeferredPeerWakes: a.DeferredPeerWakes - b.DeferredPeerWakes,
	}
}

// benchSnapshotLogMsg is the operator's record of each snapshot read
// (site/content/docs/8.observability/7.log-schema.md).
const benchSnapshotLogMsg = "tenant verification snapshot"

// benchSnapshotLog counts benchSnapshotLogMsg records by outcome, across
// managers; windows take differences.
var benchSnapshotLog = struct {
	mu       sync.Mutex
	outcomes map[string]float64
	// reads are the snapshot reads' intervals, for the overlap a
	// multi-group case must show (benchMaxConcurrentReads).
	reads []benchSnapshotRead
}{outcomes: map[string]float64{}}

// benchSnapshotRead is one snapshot read's interval, from its log record
// (the record is written when the read ends, with its duration).
type benchSnapshotRead struct{ start, end time.Time }

func benchSnapshotOutcomes() map[string]float64 {
	benchSnapshotLog.mu.Lock()
	defer benchSnapshotLog.mu.Unlock()
	return maps.Clone(benchSnapshotLog.outcomes)
}

// benchLogSink passes every record to the production-encoded sink and
// counts benchSnapshotLogMsg records of the bench group by outcome.
type benchLogSink struct{ logr.LogSink }

func (s benchLogSink) Info(level int, msg string, kv ...any) {
	if msg == benchSnapshotLogMsg {
		var group, outcome string
		var durationMs int64
		for i := 0; i+1 < len(kv); i += 2 {
			switch kv[i] {
			case "group":
				group, _ = kv[i+1].(string)
			case "outcome":
				outcome, _ = kv[i+1].(string)
			case "durationMs":
				durationMs, _ = kv[i+1].(int64)
			}
		}
		if group == benchGroupName {
			end := time.Now()
			benchSnapshotLog.mu.Lock()
			benchSnapshotLog.outcomes[outcome]++
			benchSnapshotLog.reads = append(benchSnapshotLog.reads, benchSnapshotRead{start: end.Add(-time.Duration(durationMs) * time.Millisecond), end: end})
			benchSnapshotLog.mu.Unlock()
		}
	}
	s.LogSink.Info(level, msg, kv...)
}

func (s benchLogSink) WithValues(kv ...any) logr.LogSink {
	return benchLogSink{s.LogSink.WithValues(kv...)}
}

func (s benchLogSink) WithName(name string) logr.LogSink {
	return benchLogSink{s.LogSink.WithName(name)}
}

func benchMetricValue(m prometheus.Metric) *dto.Metric {
	var out dto.Metric
	if err := m.Write(&out); err != nil {
		return &dto.Metric{}
	}
	return &out
}

// verifyCounts are the verification counters of the case's groups (one
// per namespace, all named benchGroupName), summed.
func (c *benchCase) verifyCounts() benchVerifyCounts {
	g := benchGroupName
	var out benchVerifyCounts
	for _, ns := range c.namespaces() {
		result := func(r string) float64 {
			return benchMetricValue(opmetrics.MysqlDatabaseVerificationsTotal.WithLabelValues(ns, g, r)).GetCounter().GetValue()
		}
		hist := opmetrics.MysqlDatabaseSnapshotDurationSeconds.WithLabelValues(ns, g).(prometheus.Metric)
		out.SnapshotAttempts += float64(benchMetricValue(hist).GetHistogram().GetSampleCount())
		out.Verified += result("verified")
		out.Drift += result("drift")
		out.Inconclusive += result("inconclusive")
		out.Wait += result("wait")
		out.DeferredPeerWakes += benchMetricValue(opmetrics.MysqlDatabasePeerWakesDeferredTotal.WithLabelValues(ns, g)).GetCounter().GetValue()
	}
	out.SnapshotOutcomes = benchSnapshotOutcomes()
	out.SnapshotsOK = out.SnapshotOutcomes[snapshotOutcomeOK]
	return out
}

// benchHeapSampler samples the live heap (runtime/metrics
// /memory/classes/heap/objects:bytes) every 100 ms. It is the test
// process's heap: operator, fake MySQL and harness together.
type benchHeapSampler struct {
	stopCh chan struct{}
	wg     sync.WaitGroup
	peak   uint64
}

func benchStartHeapSampler() *benchHeapSampler {
	h := &benchHeapSampler{stopCh: make(chan struct{})}
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	read := func() {
		metrics.Read(sample)
		if v := sample[0].Value; v.Kind() == metrics.KindUint64 && v.Uint64() > h.peak {
			h.peak = v.Uint64()
		}
	}
	read()
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-h.stopCh:
				read()
				return
			case <-t.C:
				read()
			}
		}
	}()
	return h
}

func (h *benchHeapSampler) stop() uint64 {
	if h == nil {
		return 0
	}
	close(h.stopCh)
	h.wg.Wait()
	return h.peak
}

// ---------------------------------------------------------------------------
// S7 / S8U: upgrade over legacy Ready tenants
// ---------------------------------------------------------------------------

// benchRunUpgrade starts the operator over tenants seeded as a release
// without receipts left them (16-digit hash including the site, no
// receipt). Converged: every tenant Ready with the current epoch's receipt
// and the 32-digit inputs hash. There is no "before" to compare with, so
// the window has no readyOn predicate.
func benchRunUpgrade(c *benchCase) error {
	ready := c.readyWithReceipt(benchSiteA)
	w, err := c.openWindow(c.names(), func(m *v1beta1.MysqlDatabase) bool {
		return ready(m) && len(m.Status.LastAppliedHash) == 32
	}, nil)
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
// S9: failover onto a primary that fails every query for BENCH_OUTAGE
// ---------------------------------------------------------------------------

// benchRunOutage is S2 whose new primary is published Writable but fails
// every query and statement (a broken connection) for cfg.Outage. Past the
// 5-minute bound the tenants report PrimaryNotVerified; when the primary
// answers they return to Ready by verification, with no full apply.
func benchRunOutage(c *benchCase) error {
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
	if _, err := c.cluster.Promote(benchSiteA, benchSiteB, 0); err != nil {
		c.closeWindow(w, time.Now())
		return err
	}
	broken := func(string, []driver.NamedValue) error { return driver.ErrBadConn }
	c.b.Mu.Lock()
	c.b.QueryFault = broken
	c.b.StatementFault = func(string) (bool, error) { return false, driver.ErrBadConn }
	c.b.Mu.Unlock()
	c.b.SetSuperReadOnly(false)
	at := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	if err := c.updateGroupStatus(func(st *v1beta1.MysqlFailoverGroupStatus) {
		benchPromoteRecord(st, at)
		benchSetSite(st, benchSiteA, v1beta1.SiteStateUnreachable, "")
		benchSetSite(st, benchSiteB, v1beta1.SiteStateWritable, c.b.ServerUUID)
	}); err != nil {
		c.closeWindow(w, time.Now())
		return fmt.Errorf("trigger: %w", err)
	}
	c.res.TriggerAckSeconds = time.Since(w.start).Seconds()
	select {
	case <-time.After(c.cfg.Outage):
	case <-c.ctx.Done():
		c.closeWindow(w, time.Now())
		return c.ctx.Err()
	}
	c.b.ClearFaults()
	c.b.Mu.Lock()
	c.b.QueryFault, c.b.StatementFault = nil, nil
	c.b.Mu.Unlock()
	c.logf("outage of %s over; recovering", c.cfg.Outage)
	return c.awaitConvergence(w, c.b, c.a, c.desired())
}

// ---------------------------------------------------------------------------
// S10: shared-principal failure storm
// ---------------------------------------------------------------------------

// benchRunStorm creates min(500, N) new tenants that all grant onto the
// shared principal and whose owner creation MySQL refuses, then counts
// their reconciles over cfg.StormWindow. Each fails and retries on its own
// backoff; their write-ahead stamps and withdrawals must not wake each
// other, so reconciles per tenant stay bounded whatever their number.
func benchRunStorm(c *benchCase) error {
	if err := c.startOperator(); err != nil {
		return err
	}
	if err := c.baseline(); err != nil {
		return err
	}
	k := min(500, c.n)
	storm := make([]*benchTenant, k)
	owners := make([]string, k)
	for i := range k {
		tn := benchNewTenant(c.n+i, c.rng)
		tn.Kind = benchWithGrant
		tn.UserSecret, tn.UserName, tn.UserPass, tn.UserPrivs = "", "", "", nil
		tn.GrantPrivs = []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}
		storm[i], owners[i] = tn, tn.OwnerUser
	}
	c.a.RefuseAccountCreation(owners...)
	names := make([]string, k)
	for i, tn := range storm {
		names[i] = c.key(tn.Name)
	}
	w, err := c.openWindow(names, func(*v1beta1.MysqlDatabase) bool { return false }, nil)
	if err != nil {
		return err
	}
	if err := benchParallel(k, 32, func(i int) error { return c.createTenant(storm[i], false) }); err != nil {
		c.closeWindow(w, time.Now())
		return err
	}
	c.res.TriggerAckSeconds = time.Since(w.start).Seconds()
	select {
	case <-time.After(c.cfg.StormWindow):
	case <-c.ctx.Done():
	}
	end := time.Now()
	c.closeWindow(w, end)
	c.res.WallSeconds = end.Sub(w.start).Seconds()
	c.res.StormTenants = k
	c.res.StormReconcilesPerTenant = float64(c.res.Reconciles) / float64(k)
	c.logf("storm: %d failing tenants, %.2f reconciles each in %s", k, c.res.StormReconcilesPerTenant, c.cfg.StormWindow)
	return c.ctx.Err()
}

// ---------------------------------------------------------------------------
// CPU-quota profile
// ---------------------------------------------------------------------------

// The environment a CPU-quota child runs with. They are set by
// benchRunUnderQuota, not by hand.
const (
	// benchQuotaChildEnv marks a test process re-executed inside the
	// quota's scope.
	benchQuotaChildEnv = "BENCH_IN_CPU_QUOTA"
	// benchExistingAPIServerEnv is the path of a kubeconfig for a running
	// control plane with the CRDs installed: the case uses it instead of
	// starting envtest, and does not stop it.
	benchExistingAPIServerEnv = "BENCH_EXISTING_APISERVER"
	// benchOnlyRepEnv runs only that rep of the configured cases.
	benchOnlyRepEnv = "BENCH_ONLY_REP"
)

// benchRunUnderQuota implements BENCH_CPU_QUOTA (for example 50%). For
// each case it starts a fresh envtest control plane in this process,
// outside any quota, and runs the case in a re-executed test process
// inside `systemd-run --user --scope -p CPUQuota=<q>`, which connects to
// that control plane (benchExistingAPIServerEnv). The quota therefore
// holds what runs in the operator's pod in production (the reconciler,
// its manager, cache and client) plus what this harness cannot move out
// of the operator's process: the in-memory fake MySQL and the harness's
// own observer and samplers. The API server and etcd run outside it, as
// they do in production. Every result records the fake's share
// (cpuProfile.fakeMySQLSeconds, and the statements it served).
//
// There is no fallback: without systemd-run, or when the scope does not
// get a CPU limit (benchQuotaInEffect), the run fails rather than measure
// a different constraint.
func benchRunUnderQuota(t *testing.T, cfg benchConfig, out string) {
	systemdRun, err := exec.LookPath("systemd-run")
	if err != nil {
		t.Fatalf("BENCH_CPU_QUOTA=%s needs systemd-run and a systemd user session with the cpu controller delegated: %v", cfg.CPUQuota, err)
	}
	t.Logf("tenant-sweep bench under CPUQuota=%s: sizes %v, scenarios %v, %d rep(s), output %s", cfg.CPUQuota, cfg.Sizes, cfg.Scenarios, cfg.Reps, out)
	for _, n := range cfg.Sizes {
		for _, id := range cfg.Scenarios {
			for rep := 1; rep <= cfg.Reps; rep++ {
				if err := benchRunQuotaCase(t, systemdRun, cfg, out, id, n, rep); err != nil {
					t.Errorf("%s n=%d rep %d under CPUQuota=%s: %v", id, n, rep, cfg.CPUQuota, err)
				}
			}
		}
	}
}

// benchRunQuotaCase runs one case in a child inside the quota's scope,
// against a control plane this process starts for it and stops after.
// The child writes the case's JSON result and regenerates summary.md.
func benchRunQuotaCase(t *testing.T, systemdRun string, cfg benchConfig, out, id string, n, rep int) error {
	restCfg, stop, err := benchControlPlane()
	if err != nil {
		return fmt.Errorf("start envtest: %w", err)
	}
	defer func() {
		if err := stop(); err != nil {
			t.Logf("stop envtest: %v", err)
		}
	}()
	dir, err := os.MkdirTemp("", "tenant-sweep-bench-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	kubeconfig := filepath.Join(dir, "kubeconfig")
	if err := benchWriteKubeconfig(restCfg, kubeconfig); err != nil {
		return fmt.Errorf("write kubeconfig: %w", err)
	}
	args := append([]string{"--user", "--scope", "--quiet", "-p", "CPUQuota=" + cfg.CPUQuota, "--"}, os.Args...)
	cmd := exec.Command(systemdRun, args...)
	// Later entries win over the inherited ones.
	cmd.Env = append(os.Environ(),
		benchQuotaChildEnv+"=1",
		benchExistingAPIServerEnv+"="+kubeconfig,
		benchOnlyRepEnv+"="+strconv.Itoa(rep),
		"BENCH_TENANTS="+strconv.Itoa(n),
		"BENCH_SCENARIOS="+id,
		"BENCH_OUT="+out,
	)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

// benchQuotaInEffect, in a CPU-quota child, reads the CPU limit of the
// cgroup the process runs in (cgroup v2 cpu.max) and fails the test when
// there is none: a scope without the cpu controller would silently
// measure an unconstrained run.
func benchQuotaInEffect(t *testing.T, quota string) string {
	raw, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatalf("BENCH_CPU_QUOTA=%s: read /proc/self/cgroup: %v", quota, err)
	}
	var path string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if rest, ok := strings.CutPrefix(line, "0::"); ok {
			path = rest
		}
	}
	raw, err = os.ReadFile(filepath.Join("/sys/fs/cgroup", path, "cpu.max"))
	if err != nil {
		t.Fatalf("BENCH_CPU_QUOTA=%s: cgroup %s has no cpu.max (is the cpu controller delegated to the user session?): %v", quota, path, err)
	}
	limit := strings.TrimSpace(string(raw))
	if strings.HasPrefix(limit, "max") {
		t.Fatalf("BENCH_CPU_QUOTA=%s: cgroup %s has no CPU limit (cpu.max %q)", quota, path, limit)
	}
	return limit
}

// benchControlPlane starts a fresh envtest (fresh etcd) with the CRDs
// installed, or, in a CPU-quota child, connects to the one the parent
// started for this case. stop stops what it started.
func benchControlPlane() (cfg *rest.Config, stop func() error, err error) {
	if path := os.Getenv(benchExistingAPIServerEnv); path != "" {
		cfg, err := clientcmd.BuildConfigFromFlags("", path)
		return cfg, func() error { return nil }, err
	}
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	if cfg, err = env.Start(); err != nil {
		return nil, nil, err
	}
	return cfg, env.Stop, nil
}

// benchWriteKubeconfig writes cfg's endpoint and credentials (envtest's
// admin user) as a kubeconfig, mode 0600.
func benchWriteKubeconfig(cfg *rest.Config, path string) error {
	kc := clientcmdapi.NewConfig()
	kc.Clusters["bench"] = &clientcmdapi.Cluster{
		Server: cfg.Host, CertificateAuthority: cfg.CAFile, CertificateAuthorityData: cfg.CAData,
	}
	kc.AuthInfos["bench"] = &clientcmdapi.AuthInfo{
		ClientCertificate: cfg.CertFile, ClientCertificateData: cfg.CertData,
		ClientKey: cfg.KeyFile, ClientKeyData: cfg.KeyData,
		Token: cfg.BearerToken, Username: cfg.Username, Password: cfg.Password,
	}
	kc.Contexts["bench"] = &clientcmdapi.Context{Cluster: "bench", AuthInfo: "bench"}
	kc.CurrentContext = "bench"
	return clientcmd.WriteToFile(*kc, path)
}
