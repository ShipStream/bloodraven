//go:build tenantbench

package controller

// Scenarios of the tenant-sweep benchmark for the snapshot memory budget
// (#400, plan 2.7 b): the restriction check at scale (S11), several groups
// failing over at once in one operator process and one snapshot cache (S12,
// S12K4), the same with the budget forced below their sum (S12B), and one
// group whose snapshot alone exceeds a forced budget (S12C). Every process
// heap number here includes the in-process fake MySQL and the harness; the
// snapshot's own heap is measured by the micro-benchmark
// (tenantsnapshot_bench_test.go).

import (
	"fmt"
	"math"
	"runtime"
	"runtime/metrics"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	opmetrics "github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// benchExtraGroup is a further group of a multi-group case: its own
// namespace (the group is named benchGroupName there too), servers,
// tenants and receipt.
type benchExtraGroup struct {
	ns      string
	a, b    *fakemysql.Server
	fg      *v1beta1.MysqlFailoverGroup
	epoch   atomic.Value
	tenants []*benchTenant
}

// namespaces are the case's groups' namespaces, the primary group's first.
func (c *benchCase) namespaces() []string {
	out := []string{c.ns}
	for _, g := range c.extra {
		out = append(out, g.ns)
	}
	return out
}

// servers are every group's servers.
func (c *benchCase) servers() []*fakemysql.Server {
	out := []*fakemysql.Server{c.a, c.b}
	for _, g := range c.extra {
		out = append(out, g.a, g.b)
	}
	return out
}

// seedExtraGroup creates group i of a multi-group case, unmeasured: its
// namespace, credential, group, tenants (the primary group's fixture mix
// with their own passwords) and both servers' state.
func (c *benchCase) seedExtraGroup(i int) (*benchExtraGroup, error) {
	g := &benchExtraGroup{ns: fmt.Sprintf("%s-g%d", c.ns, i)}
	g.a = benchNewServer(c.cluster, fmt.Sprintf("g%d-%s", i, benchSiteA))
	g.b = benchNewServer(c.cluster, fmt.Sprintf("g%d-%s", i, benchSiteB))
	c.cluster.Route(benchSiteAddr(g.ns, benchSiteA), g.a)
	c.cluster.Route(benchSiteAddr(g.ns, benchSiteB), g.b)
	for _, s := range []*fakemysql.Server{g.a, g.b} {
		s.SetStatementRetention(false)
		s.SetLatency(c.cfg.Profile)
	}
	g.b.SetSuperReadOnly(true)
	if err := c.fx.Create(c.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: g.ns}}); err != nil {
		return nil, err
	}
	if err := c.fx.Create(c.ctx, benchOperatorSecret(g.ns)); err != nil {
		return nil, err
	}
	fg, err := c.createGroup(g.ns, g.a, g.b)
	if err != nil {
		return nil, err
	}
	c.setExtraGroup(g, fg)
	g.tenants = benchFixtures(c.n, c.cfg.Seed+uint64(i))
	if c.scenario.Tenants != nil {
		c.scenario.Tenants(g.tenants)
	}
	if err := benchParallel(len(g.tenants), 32, func(j int) error { return c.createTenantIn(g.ns, g.fg, g.tenants[j], true) }); err != nil {
		return nil, err
	}
	return g, c.seedServers(g.tenants, g.a, g.b)
}

// setExtraGroup is setGroup for an extra group.
func (c *benchCase) setExtraGroup(g *benchExtraGroup, fg *v1beta1.MysqlFailoverGroup) {
	g.fg = fg
	epoch := computeTenantAuthority(fg, time.Now()).epoch
	if prev, _ := g.epoch.Load().(string); prev != epoch {
		g.epoch.Store(epoch)
		c.obs.recheck()
	}
}

// updateExtraGroupStatus is updateGroupStatus for an extra group.
func (c *benchCase) updateExtraGroupStatus(g *benchExtraGroup, mutate func(st *v1beta1.MysqlFailoverGroupStatus)) error {
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var fg v1beta1.MysqlFailoverGroup
		if err := c.fx.Get(c.ctx, client.ObjectKeyFromObject(g.fg), &fg); err != nil {
			return err
		}
		mutate(&fg.Status)
		if err := c.fx.Status().Update(c.ctx, &fg); err != nil {
			return err
		}
		c.setExtraGroup(g, &fg)
		return nil
	})
}

// readyWithReceiptAll is readyWithReceipt for a tenant of any of the
// case's groups: the receipt of its own group's authority.
func (c *benchCase) readyWithReceiptAll(site string) func(*v1beta1.MysqlDatabase) bool {
	ready := benchReadyOn(site)
	return func(m *v1beta1.MysqlDatabase) bool {
		e := c.targetEpoch()
		for _, g := range c.extra {
			if g.ns == m.Namespace {
				e, _ = g.epoch.Load().(string)
			}
		}
		return ready(m) && e != "" && m.Status.VerifiedEpoch == e
	}
}

// ---------------------------------------------------------------------------
// The budget's account of a window
// ---------------------------------------------------------------------------

// benchBudgetStats is what the snapshot memory budget saw in the window.
type benchBudgetStats struct {
	Groups int `json:"groups"`
	// BudgetBytes is the operator's --tenant-snapshot-memory-budget;
	// SnapshotSizeBytes, for a forced budget, one group's snapshot as a
	// read before the operator started charged it at its peak.
	BudgetBytes       int64 `json:"budgetBytes"`
	SnapshotSizeBytes int64 `json:"snapshotSizeBytes,omitempty"`
	// PeakChargedBytes is bloodraven_mysqldatabase_snapshot_budget_bytes
	// {kind="peak"} at the close (the operator's budget is new with the
	// operator, and nothing is read before the window); UsedAtCloseBytes
	// its "used" once the operator is quiescent.
	PeakChargedBytes int64 `json:"peakChargedBytes"`
	UsedAtCloseBytes int64 `json:"usedAtCloseBytes"`
	// HeapAtOpenBytes is the process's live heap at the window's open,
	// after a collection: the post-seed baseline. ProcessHeapDeltaBytes
	// is processPeakHeapBytes minus it (operator, fake MySQL and harness).
	HeapAtOpenBytes       uint64 `json:"heapAtOpenBytes"`
	ProcessHeapDeltaBytes int64  `json:"processHeapDeltaBytes"`
	// ContentionRefusals and IntrinsicRefusals are
	// bloodraven_mysqldatabase_snapshot_budget_refusals_total by kind,
	// summed over the groups.
	ContentionRefusals float64 `json:"contentionRefusals"`
	IntrinsicRefusals  float64 `json:"intrinsicRefusals"`
	// MaxConcurrentReads is the most snapshot reads in flight at once,
	// from the reads' log records (end time and duration).
	MaxConcurrentReads int `json:"maxConcurrentReads"`
	// LongestReadMs is the longest snapshot read in the window.
	LongestReadMs int64 `json:"longestReadMs"`
	// FullPathTenants are verifications that sent the tenant to the full
	// path (drift plus inconclusive).
	FullPathTenants float64 `json:"fullPathTenants"`
}

type benchBudgetWindow struct {
	refusals [2]float64
	heap     uint64
	reads    int
}

func (c *benchCase) budgetRefusals() [2]float64 {
	var out [2]float64
	for _, ns := range c.namespaces() {
		for i, kind := range []string{opmetrics.SnapshotBudgetRefusalContention, opmetrics.SnapshotBudgetRefusalIntrinsic} {
			out[i] += benchMetricValue(opmetrics.MysqlDatabaseSnapshotBudgetRefusalsTotal.WithLabelValues(ns, benchGroupName, kind)).GetCounter().GetValue()
		}
	}
	return out
}

func (c *benchCase) openBudgetWindow() benchBudgetWindow {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	runtime.GC()
	metrics.Read(sample)
	benchSnapshotLog.mu.Lock()
	reads := len(benchSnapshotLog.reads)
	benchSnapshotLog.mu.Unlock()
	return benchBudgetWindow{refusals: c.budgetRefusals(), heap: sample[0].Value.Uint64(), reads: reads}
}

func (c *benchCase) closeBudgetWindow(w benchBudgetWindow, _ time.Time) {
	st := c.res.Budget
	if st == nil {
		st = &benchBudgetStats{}
		c.res.Budget = st
	}
	st.Groups = 1 + len(c.extra)
	st.BudgetBytes = c.snapshotBudget
	gauge := func(kind string) int64 {
		return int64(benchMetricValue(opmetrics.MysqlDatabaseSnapshotBudgetBytes.WithLabelValues(kind)).GetGauge().GetValue())
	}
	st.PeakChargedBytes, st.UsedAtCloseBytes = gauge("peak"), gauge("used")
	st.HeapAtOpenBytes = w.heap
	st.ProcessHeapDeltaBytes = int64(c.res.PeakHeapBytes) - int64(w.heap)
	r := c.budgetRefusals()
	st.ContentionRefusals, st.IntrinsicRefusals = r[0]-w.refusals[0], r[1]-w.refusals[1]
	st.FullPathTenants = c.res.Verify.Drift + c.res.Verify.Inconclusive
	benchSnapshotLog.mu.Lock()
	reads := slices.Clone(benchSnapshotLog.reads[w.reads:])
	benchSnapshotLog.mu.Unlock()
	st.MaxConcurrentReads = benchMaxConcurrentReads(reads)
	for _, r := range reads {
		st.LongestReadMs = max(st.LongestReadMs, r.end.Sub(r.start).Milliseconds())
	}
}

// benchMaxConcurrentReads is the most intervals that overlap at once.
func benchMaxConcurrentReads(reads []benchSnapshotRead) int {
	type edge struct {
		at    time.Time
		delta int
	}
	var edges []edge
	for _, r := range reads {
		edges = append(edges, edge{r.start, 1}, edge{r.end, -1})
	}
	slices.SortFunc(edges, func(a, b edge) int {
		if c := a.at.Compare(b.at); c != 0 {
			return c
		}
		return a.delta - b.delta // an end before a start at the same instant
	})
	n, most := 0, 0
	for _, e := range edges {
		n += e.delta
		most = max(most, n)
	}
	return most
}

// measureSnapshotSize reads the primary group's snapshot once, unmeasured
// and before the operator starts, with an ample budget, and returns what
// it charged at its peak: the size a forced budget is set from.
func (c *benchCase) measureSnapshotSize() (int64, error) {
	var list v1beta1.MysqlDatabaseList
	if err := c.fx.List(c.ctx, &list, client.InNamespace(c.ns)); err != nil {
		return 0, err
	}
	db, err := c.cluster.Dialer()(benchOperatorUser, benchOperatorPass, benchSiteAddr(c.ns, benchSiteA), "")
	if err != nil {
		return 0, err
	}
	defer db.Close()
	conn, err := db.Conn(c.ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	res := newTenantSnapshotBudget(math.MaxInt64 / 2).reserve(c.fg.UID)
	snap, err := readTenantSnapshotCharged(c.ctx, conn, buildTenantSnapshotCohort(list.Items, "measure"), c.fg.UID, "measure", c.a.ServerUUID, time.Now(), res)
	if err != nil {
		return 0, err
	}
	snap.zero()
	return res.peakBytes(), nil
}

// ---------------------------------------------------------------------------
// S11: the restriction check at scale
// ---------------------------------------------------------------------------

// benchAllGrantShared makes every tenant grant SELECT to the shared
// principal (and nothing else beside its owner).
func benchAllGrantShared(ts []*benchTenant) {
	for _, tn := range ts {
		tn.Kind = benchWithGrant
		tn.UserSecret, tn.UserName, tn.UserPass, tn.UserPrivs = "", "", "", nil
		tn.UserLimits = v1beta1.MysqlUserResourceLimits{}
		tn.GrantPrivs = []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}
	}
}

// benchSeedSharedRestrictions gives the shared principal a restriction on
// every tenant's schema (the real spelling, of privileges it is not
// granted: the repair only reviews those, so no tenant drifts) and the
// operator account 50 restrictions on schemas of its own.
func benchSeedSharedRestrictions(ts []*benchTenant, s *fakemysql.Server) {
	dbs := make([]string, len(ts))
	for i, tn := range ts {
		dbs[i] = tn.Database
	}
	s.SeedRestrictions(benchSharedPrincipal, "%", []string{"DELETE", "DROP"}, dbs...)
	admin := make([]string, 50)
	for i := range admin {
		admin[i] = fmt.Sprintf("admin_only_%02d", i)
	}
	s.SeedRestrictions(benchOperatorUser, "%", []string{"SELECT"}, admin...)
}

// benchRunRestricted is S2's lossless failover over S11's fixture: every
// tenant must be verified, none re-applied.
func benchRunRestricted(c *benchCase) error {
	if err := benchRunFailover(c, false, false); err != nil {
		return err
	}
	if v := c.res.Verify; v.Drift+v.Inconclusive > 0 || v.Verified < float64(c.n) {
		return fmt.Errorf("S11: %.0f verified, %.0f drift, %.0f inconclusive; want every tenant verified", v.Verified, v.Drift, v.Inconclusive)
	}
	return nil
}

// ---------------------------------------------------------------------------
// S12, S12K4, S12B, S12C: several groups fail over at once
// ---------------------------------------------------------------------------

type benchBudgetMode int

const (
	// benchBudgetDefault keeps BENCH_SNAPSHOT_BUDGET (64Mi).
	benchBudgetDefault benchBudgetMode = iota
	// benchBudgetContended forces the budget to 1.5 snapshots: groups must
	// wait for each other, and none may take the full path for it.
	benchBudgetContended
	// benchBudgetIntrinsic forces the budget to half a snapshot: the group
	// cannot be verified; its tenants take the full path, and it is read
	// once per TTL, not once per tenant.
	benchBudgetIntrinsic
)

func benchRunSiteLoss(c *benchCase, k int, mode benchBudgetMode) error {
	for i := 1; i < k; i++ {
		start := time.Now()
		g, err := c.seedExtraGroup(i)
		if err != nil {
			return fmt.Errorf("seed group %d: %w", i, err)
		}
		c.extra = append(c.extra, g)
		c.logf("seeded group %d (%d tenants) in %.1fs", i, c.n, time.Since(start).Seconds())
	}
	c.res.Budget = &benchBudgetStats{}
	size, err := c.measureSnapshotSize()
	if err != nil {
		return fmt.Errorf("measure a snapshot: %w", err)
	}
	c.res.Budget.SnapshotSizeBytes = size
	switch mode {
	case benchBudgetContended:
		c.snapshotBudget = size * 3 / 2
	case benchBudgetIntrinsic:
		c.snapshotBudget = size / 2
	}
	c.logf("one snapshot charges %d bytes; budget %d", size, c.snapshotBudget)
	if err := c.startOperator(); err != nil {
		return err
	}
	if err := c.baseline(); err != nil {
		return err
	}
	expected := c.names()
	for _, g := range c.extra {
		for _, tn := range g.tenants {
			expected = append(expected, benchObservedKey(g.ns, tn.Name))
		}
	}
	w, err := c.openWindow(expected, c.readyWithReceiptAll(benchSiteB), benchReadyOn(benchSiteB))
	if err != nil {
		return err
	}
	// The site loss: every group's promotion lands in the same window.
	at := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	promote := func(st *v1beta1.MysqlFailoverGroupStatus) {
		benchPromoteRecord(st, at)
		benchSetSite(st, benchSiteA, v1beta1.SiteStateUnreachable, "")
	}
	if _, err := c.cluster.Promote(c.a.Name, c.b.Name, 0); err != nil {
		c.closeWindow(w, time.Now())
		return err
	}
	if err := c.updateGroupStatus(promote); err != nil {
		c.closeWindow(w, time.Now())
		return fmt.Errorf("trigger: %w", err)
	}
	for _, g := range c.extra {
		if _, err := c.cluster.Promote(g.a.Name, g.b.Name, 0); err != nil {
			c.closeWindow(w, time.Now())
			return err
		}
		if err := c.updateExtraGroupStatus(g, promote); err != nil {
			c.closeWindow(w, time.Now())
			return fmt.Errorf("trigger %s: %w", g.ns, err)
		}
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
	for _, g := range c.extra {
		g.b.SetSuperReadOnly(false)
		if err := c.updateExtraGroupStatus(g, func(st *v1beta1.MysqlFailoverGroupStatus) {
			benchSetSite(st, benchSiteB, v1beta1.SiteStateWritable, g.b.ServerUUID)
		}); err != nil {
			c.closeWindow(w, time.Now())
			return fmt.Errorf("publish writable %s: %w", g.ns, err)
		}
	}
	err = c.awaitConvergence(w, c.b, c.a, c.desired())
	// The other groups' targets pass their tenants' contracts too.
	for _, g := range c.extra {
		for _, tn := range g.tenants {
			if aerr := g.b.AssertTenant(tn.Desired()); aerr != nil {
				c.res.Incorrect++
				if len(c.res.IncorrectSamples) < 10 {
					c.res.IncorrectSamples = append(c.res.IncorrectSamples, g.ns+": "+aerr.Error())
				}
			}
		}
	}
	if err != nil {
		return err
	}
	if c.res.Incorrect > 0 {
		return fmt.Errorf("%d tenants in an incorrect final state, e.g. %s", c.res.Incorrect, strings.Join(c.res.IncorrectSamples, "; "))
	}
	return benchCheckBudget(c, k, mode)
}

// benchCheckBudget holds a site-loss case to what the budget promises.
func benchCheckBudget(c *benchCase, k int, mode benchBudgetMode) error {
	st, v := c.res.Budget, c.res.Verify
	var problems []string
	fail := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	if st.PeakChargedBytes > st.BudgetBytes {
		fail("peak charge %d over the budget %d", st.PeakChargedBytes, st.BudgetBytes)
	}
	if st.UsedAtCloseBytes != 0 {
		fail("%d bytes still charged at the close", st.UsedAtCloseBytes)
	}
	switch mode {
	case benchBudgetDefault, benchBudgetContended:
		if st.FullPathTenants != 0 || v.Verified < float64(k*c.n) {
			fail("%.0f verified, %.0f sent to the full path; want all %d verified", v.Verified, st.FullPathTenants, k*c.n)
		}
		// The groups' snapshots must have been held at once: that is what
		// the budget bounds. Their reads need not overlap: the controller's
		// one work queue hands every worker the first group's tenants, and
		// they all join its one read (maxConcurrentReads reports it).
		if k > 1 && mode == benchBudgetDefault && st.PeakChargedBytes < st.SnapshotSizeBytes*3/2 {
			fail("peak charge %d: the groups' snapshots were never held together (one is %d)", st.PeakChargedBytes, st.SnapshotSizeBytes)
		}
		if mode == benchBudgetContended && st.ContentionRefusals == 0 {
			fail("the forced budget refused no read")
		}
	case benchBudgetIntrinsic:
		if st.IntrinsicRefusals == 0 || v.Inconclusive < float64(c.n) {
			fail("%.0f intrinsic refusals, %.0f inconclusive; want the group refused and every tenant re-applied", st.IntrinsicRefusals, v.Inconclusive)
		}
		if most := 1 + math.Ceil(c.res.WallSeconds/tenantSnapshotTTL.Seconds()); v.SnapshotOutcomes[snapshotOutcomeTooLarge] > most {
			fail("%.0f tooLarge reads in %.0fs: the group was read again before the TTL", v.SnapshotOutcomes[snapshotOutcomeTooLarge], c.res.WallSeconds)
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("budget: %s", strings.Join(problems, "; "))
	}
	return nil
}

// benchWriteBudgetSummary appends the budget table: one row per result
// that carries a budget account.
func benchWriteBudgetSummary(sb *strings.Builder, rs []*benchResult) {
	var rows []*benchResult
	for _, r := range rs {
		if r.Budget != nil {
			rows = append(rows, r)
		}
	}
	if len(rows) == 0 {
		return
	}
	sb.WriteString("\n## Snapshot memory budget\n\n")
	sb.WriteString("One row per case. Process heap includes the fake MySQL and the harness.\n\n")
	sb.WriteString("| Scenario | N | Rep | Groups | Budget MiB | One snapshot MiB | Peak charged MiB | Used at close | Max reads at once | overBudget | tooLarge | Contention / intrinsic refusals | Full path | Wait | checkRestrictions CPU s | Process heap delta MiB | Wall s | Error |\n")
	sb.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rows {
		b := r.Budget
		fmt.Fprintf(sb, "| %s | %d | %d | %d | %.1f | %.1f | %.1f | %d | %d | %.0f | %.0f | %.0f / %.0f | %.0f | %.0f | %.2f | %.0f | %.1f | %s |\n",
			r.Scenario, r.Tenants, r.Rep, b.Groups, mib(b.BudgetBytes), mib(b.SnapshotSizeBytes), mib(b.PeakChargedBytes), b.UsedAtCloseBytes,
			b.MaxConcurrentReads, r.Verify.SnapshotOutcomes[snapshotOutcomeOverBudget], r.Verify.SnapshotOutcomes[snapshotOutcomeTooLarge],
			b.ContentionRefusals, b.IntrinsicRefusals, b.FullPathTenants, r.Verify.Wait, r.Profile.CheckRestrictionsSeconds,
			mib(b.ProcessHeapDeltaBytes), r.WallSeconds, r.Error)
	}
}
