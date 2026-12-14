//go:build tenantbench

package controller

// Scenarios and measurements of the tenant-sweep benchmark added with
// verified failover sweeps (plan 6.5): the upgrade (S7, S8U), the outage
// recovery (S9), the shared-principal failure storm (S10), peak heap,
// the verification counters, and the CPU-quota profile.

import (
	"database/sql/driver"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	opmetrics "github.com/shipstream/bloodraven/internal/metrics"
)

// benchVerifyCounts are the verification counters of the bench group.
type benchVerifyCounts struct {
	Snapshots         float64 `json:"snapshots"`
	Verified          float64 `json:"verified"`
	Drift             float64 `json:"drift"`
	Inconclusive      float64 `json:"inconclusive"`
	Wait              float64 `json:"wait"`
	DeferredPeerWakes float64 `json:"deferredPeerWakes"`
}

func (a benchVerifyCounts) sub(b benchVerifyCounts) benchVerifyCounts {
	return benchVerifyCounts{
		Snapshots: a.Snapshots - b.Snapshots, Verified: a.Verified - b.Verified, Drift: a.Drift - b.Drift,
		Inconclusive: a.Inconclusive - b.Inconclusive, Wait: a.Wait - b.Wait,
		DeferredPeerWakes: a.DeferredPeerWakes - b.DeferredPeerWakes,
	}
}

func benchMetricValue(m prometheus.Metric) *dto.Metric {
	var out dto.Metric
	if err := m.Write(&out); err != nil {
		return &dto.Metric{}
	}
	return &out
}

func (c *benchCase) verifyCounts() benchVerifyCounts {
	ns, g := c.ns, benchGroupName
	result := func(r string) float64 {
		return benchMetricValue(opmetrics.MysqlDatabaseVerificationsTotal.WithLabelValues(ns, g, r)).GetCounter().GetValue()
	}
	hist := opmetrics.MysqlDatabaseSnapshotDurationSeconds.WithLabelValues(ns, g).(prometheus.Metric)
	return benchVerifyCounts{
		Snapshots:         float64(benchMetricValue(hist).GetHistogram().GetSampleCount()),
		Verified:          result("verified"),
		Drift:             result("drift"),
		Inconclusive:      result("inconclusive"),
		Wait:              result("wait"),
		DeferredPeerWakes: benchMetricValue(opmetrics.MysqlDatabasePeerWakesDeferredTotal.WithLabelValues(ns, g)).GetCounter().GetValue(),
	}
}

// benchHeapSampler samples the live heap (runtime/metrics
// /memory/classes/heap/objects:bytes) every 100 ms.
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
// receipt). Converged: every tenant Ready with the current epoch's receipt.
func benchRunUpgrade(c *benchCase) error {
	epoch := computeTenantAuthority(c.fg, time.Now()).epoch
	w, err := c.openWindow(c.names(), func(m *v1beta1.MysqlDatabase) bool {
		return benchIsReady(m) && m.Status.VerifiedEpoch == epoch && len(m.Status.LastAppliedHash) == 32
	})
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
	w, err := c.openWindow(c.names(), benchReadyOn(benchSiteB))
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
		names[i] = tn.Name
	}
	w, err := c.openWindow(names, func(*v1beta1.MysqlDatabase) bool { return false })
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

// benchCPUQuota implements BENCH_CPU_QUOTA (for example 50%): the test
// re-executes itself under `systemd-run --user --scope -p CPUQuota=<q>`
// so the whole process (operator and fake alike) runs under the chart's
// CPU limit, and returns true when it did (the caller returns). Without
// systemd-run it falls back to GOMAXPROCS=1 and records the note.
func benchCPUQuota(t *testing.T) (reexeced bool, note string) {
	q := strings.TrimSpace(os.Getenv("BENCH_CPU_QUOTA"))
	if q == "" {
		return false, ""
	}
	if os.Getenv("BENCH_IN_CPU_QUOTA") != "" {
		return false, "CPUQuota=" + q + " (systemd-run scope)"
	}
	if path, err := exec.LookPath("systemd-run"); err == nil {
		args := append([]string{"--user", "--scope", "--quiet", "-p", "CPUQuota=" + q, "--"}, os.Args...)
		cmd := exec.Command(path, args...)
		cmd.Env = append(os.Environ(), "BENCH_IN_CPU_QUOTA=1")
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("benchmark under CPUQuota=%s: %v", q, err)
		}
		return true, ""
	}
	runtime.GOMAXPROCS(1)
	return false, "GOMAXPROCS=1 (systemd-run unavailable; BENCH_CPU_QUOTA=" + q + " approximated)"
}
