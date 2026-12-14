package controller

import (
	"slices"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/metrics"
)

// tenantSweepOutcome is how one tenant of a sweep ended on the epoch.
type tenantSweepOutcome int

const (
	// sweepVerified: verified read-only.
	sweepVerified tenantSweepOutcome = iota
	// sweepRepaired: drift, repaired by a full apply.
	sweepRepaired
	// sweepInconclusive: re-applied because verification could not judge.
	sweepInconclusive
	// sweepNotVerified: parked Pending/PrimaryNotVerified by the bound or
	// the ceiling. The tenant stays in the unverified set.
	sweepNotVerified
	// sweepLeft: the tenant left the sweep another way (deleted, a spec or
	// Secret change took the apply path, it failed). Counted in no column.
	sweepLeft
)

// tenantSweep is this process's view of one group's sweep for one epoch.
// It outlives its drain (summarized) until another epoch of the group is
// seeded or the group is forgotten, so that the tenants it resolved are not
// added again by a later read of the same epoch from a lagging cache, and
// the summary is logged once per epoch.
type tenantSweep struct {
	namespace, name string
	epoch           string
	started         time.Time
	pending         map[types.UID]bool
	// resolved holds every tenant resolved on this epoch as verified,
	// repaired or inconclusive: a seed or enter never adds them again. A
	// tenant that left (sweepLeft) is not in it.
	resolved     map[types.UID]bool
	verified     int
	repaired     int
	inconclusive int
	notVerified  map[types.UID]bool
	// drift holds the tenants whose verification proved drift on this
	// epoch and whose repair has not been announced (or not completed): a
	// later full apply of the tenant, in any mode, announces the repair
	// with these findings, and its resolution counts as repaired.
	drift map[types.UID]*tenantDrift
	// summarized: `tenant failover sweep complete` was logged.
	summarized bool
}

type tenantDrift struct {
	findings  []string
	announced bool
}

// tenantSweepSummary is what `tenant failover sweep complete` logs.
type tenantSweepSummary struct {
	namespace, group, epoch string
	verified, repaired      int
	inconclusive            int
	notVerified             int
	duration                time.Duration
	// partial: the sweep was superseded by a newer epoch before every
	// tenant of it was resolved.
	partial bool
}

// tenantSweepTracker keeps the unverified set per group: the tenants seen
// with a receipt for an older epoch and not yet resolved on the current
// one. It feeds bloodraven_mysqldatabase_unverified, logs `tenant failover
// sweep complete` when a set drains, and evicts the group's snapshot then
// (onDrain), so salted hashes do not stay in memory for the rest of the
// TTL once nobody needs them.
//
// The gauge is published while the tracker's lock is held, so the last
// value written is always the last state: two workers resolving the last
// two tenants cannot leave a stale count behind.
type tenantSweepTracker struct {
	now     func() time.Time
	onDrain func(group types.UID)
	// publish sets the unverified gauge; a test hook, the gauge otherwise.
	// Called with mu held.
	publish func(namespace, name string, n int)

	mu     sync.Mutex
	sweeps map[types.UID]*tenantSweep
	// retired holds, per group, the last sweptEpochHistory epochs a newer
	// epoch replaced. An epoch never comes back (every promotion, reclone
	// and restore makes a new one, A->B->A included), so a call for a
	// retired epoch is a worker that computed its authority before the
	// change: it must not replace the newer sweep and lose its counts.
	retired map[types.UID][]string
}

// sweptEpochHistory bounds the retired epochs kept per group.
const sweptEpochHistory = 8

func newTenantSweepTracker(now func() time.Time, onDrain func(types.UID)) *tenantSweepTracker {
	if now == nil {
		now = time.Now
	}
	return &tenantSweepTracker{
		now: now, onDrain: onDrain, sweeps: make(map[types.UID]*tenantSweep), retired: make(map[types.UID][]string),
		publish: func(namespace, name string, n int) {
			metrics.MysqlDatabaseUnverified.WithLabelValues(namespace, name).Set(float64(n))
		},
	}
}

// sweepFor returns the group's sweep for epoch, creating it (and replacing
// a sweep of another epoch, which is summarised as partial when it had not
// drained) when needed. It returns nil for a retired epoch. Called with
// t.mu held.
func (t *tenantSweepTracker) sweepFor(namespace, name string, group types.UID, epoch string) (*tenantSweep, *tenantSweepSummary) {
	if slices.Contains(t.retired[group], epoch) {
		return nil, nil
	}
	s := t.sweeps[group]
	var superseded *tenantSweepSummary
	if s != nil && s.epoch != epoch {
		if !s.summarized {
			sum := s.summary(t.now(), true)
			superseded = &sum
		}
		r := append(t.retired[group], s.epoch)
		if len(r) > sweptEpochHistory {
			r = r[len(r)-sweptEpochHistory:]
		}
		t.retired[group] = r
		s = nil
	}
	if s == nil {
		s = &tenantSweep{
			namespace: namespace, name: name, epoch: epoch, started: t.now(),
			pending: make(map[types.UID]bool), resolved: make(map[types.UID]bool),
			notVerified: make(map[types.UID]bool), drift: make(map[types.UID]*tenantDrift),
		}
		t.sweeps[group] = s
	}
	return s, superseded
}

// add puts tenants into s's unverified set, except those already resolved
// on the epoch. Called with t.mu held.
func (s *tenantSweep) add(tenants ...types.UID) {
	for _, uid := range tenants {
		if !s.resolved[uid] {
			s.pending[uid] = true
		}
	}
}

// seed adds tenants (a group snapshot's cohort) to the group's unverified
// set for epoch. A sweep of an older epoch that had not drained is
// summarised as partial and replaced. Into an existing sweep of the same
// epoch it merges: tenants already pending or resolved on this epoch are
// not added again, since the cohort that lists them may predate their
// resolution.
func (t *tenantSweepTracker) seed(log logr.Logger, namespace, name string, group types.UID, epoch string, tenants []types.UID) {
	t.mu.Lock()
	s, superseded := t.sweepFor(namespace, name, group, epoch)
	if s == nil {
		t.mu.Unlock()
		return
	}
	s.add(tenants...)
	t.publish(namespace, name, len(s.pending))
	t.mu.Unlock()
	if superseded != nil {
		superseded.log(log)
	}
}

// enter adds one tenant waiting for verification on epoch, whether or not
// a snapshot was read: a tenant that waits on an authority that has not
// settled yet (no snapshot, no cohort) is unverified too, and the stalled
// sweep alert must see it.
func (t *tenantSweepTracker) enter(log logr.Logger, namespace, name string, group types.UID, epoch string, tenant types.UID) {
	t.seed(log, namespace, name, group, epoch, []types.UID{tenant})
}

// markDrift records that the tenant's verification proved drift on epoch,
// with the findings the repair announces. The tenant enters the sweep if it
// is not in it (unless it was already resolved on the epoch).
func (t *tenantSweepTracker) markDrift(log logr.Logger, namespace, name string, group types.UID, epoch string, tenant types.UID, findings []string) {
	t.mu.Lock()
	s, superseded := t.sweepFor(namespace, name, group, epoch)
	if s == nil {
		t.mu.Unlock()
		return
	}
	s.add(tenant)
	if d := s.drift[tenant]; d == nil || d.announced {
		s.drift[tenant] = &tenantDrift{findings: slices.Clone(findings)}
	}
	t.publish(namespace, name, len(s.pending))
	t.mu.Unlock()
	if superseded != nil {
		superseded.log(log)
	}
}

// announceDrift returns the findings of the tenant's drift on epoch when its
// repair has not been announced yet, and marks it announced: the caller
// emits TenantRepairedAfterFailover with them, once.
func (t *tenantSweepTracker) announceDrift(group types.UID, epoch string, tenant types.UID) ([]string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.sweeps[group]
	if s == nil || s.epoch != epoch {
		return nil, false
	}
	d := s.drift[tenant]
	if d == nil || d.announced {
		return nil, false
	}
	d.announced = true
	return d.findings, true
}

// resolve records how one tenant of the group's sweep for epoch ended. A
// tenant not in the set (already resolved, or never seeded) changes no
// count, but is remembered as resolved so a later seed does not add it.
// A tenant whose drift was marked on the epoch counts as repaired however
// its repair was reached. When the set drains it logs the summary (once
// per epoch) and calls onDrain.
func (t *tenantSweepTracker) resolve(log logr.Logger, group types.UID, epoch string, tenant types.UID, outcome tenantSweepOutcome) {
	t.mu.Lock()
	s := t.sweeps[group]
	if s == nil || s.epoch != epoch {
		t.mu.Unlock()
		return
	}
	if outcome == sweepNotVerified {
		if s.pending[tenant] {
			s.notVerified[tenant] = true
		}
		t.mu.Unlock()
		return
	}
	if outcome != sweepLeft {
		// Only an outcome on the epoch is final; a tenant that left (an
		// apply-path change, a Secret briefly missing) and comes back to
		// verification on the same epoch is counted again.
		s.resolved[tenant] = true
	}
	if !s.pending[tenant] {
		if outcome != sweepLeft {
			delete(s.drift, tenant)
		}
		t.mu.Unlock()
		return
	}
	if s.drift[tenant] != nil && outcome != sweepLeft {
		outcome = sweepRepaired
	}
	delete(s.drift, tenant)
	switch outcome {
	case sweepVerified:
		s.verified++
	case sweepRepaired:
		s.repaired++
	case sweepInconclusive:
		s.inconclusive++
	}
	delete(s.pending, tenant)
	var drained *tenantSweepSummary
	if len(s.pending) == 0 && !s.summarized {
		sum := s.summary(t.now(), false)
		drained = &sum
		s.summarized = true
	}
	t.publish(s.namespace, s.name, len(s.pending))
	t.mu.Unlock()

	if drained != nil {
		drained.log(log)
		if t.onDrain != nil {
			t.onDrain(group)
		}
	}
}

// leave takes the tenant out of whatever sweep holds it, counted in no
// column: it took the apply path, failed, went Pending for another reason
// or is being deleted. A sweep it was the last tenant of drains.
func (t *tenantSweepTracker) leave(log logr.Logger, tenant types.UID) {
	t.leaveIf(log, tenant, false)
}

// gone takes a deleted tenant out of every sweep for good: unlike a tenant
// that left, it is marked resolved, so a cohort List from a cache that has
// not seen the deletion cannot add it back (nothing would ever resolve it).
func (t *tenantSweepTracker) gone(log logr.Logger, tenant types.UID) {
	t.leave(log, tenant)
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, s := range t.sweeps {
		s.resolved[tenant] = true
		delete(s.drift, tenant)
	}
}

// leaveUnlessDrifted is leave, except for a tenant whose drift on the
// sweep's epoch is not repaired yet: a repair that failed transiently (or
// is being retried through the apply path) leaves the tenant unverified,
// and the repair that later succeeds announces it and resolves it.
func (t *tenantSweepTracker) leaveUnlessDrifted(log logr.Logger, tenant types.UID) {
	t.leaveIf(log, tenant, true)
}

func (t *tenantSweepTracker) leaveIf(log logr.Logger, tenant types.UID, keepDrifted bool) {
	t.mu.Lock()
	var group types.UID
	var epoch string
	found := false
	for g, s := range t.sweeps {
		if s.pending[tenant] {
			if keepDrifted && s.drift[tenant] != nil {
				t.mu.Unlock()
				return
			}
			group, epoch, found = g, s.epoch, true
			break
		}
	}
	t.mu.Unlock()
	if found {
		t.resolve(log, group, epoch, tenant, sweepLeft)
	}
}

// forget drops the group's sweep and its gauge: the group is gone. A
// zero group UID matches the group by namespace and name.
func (t *tenantSweepTracker) forget(namespace, name string, group types.UID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for g, s := range t.sweeps {
		if g == group || (group == "" && s.namespace == namespace && s.name == name) {
			delete(t.sweeps, g)
			delete(t.retired, g)
		}
	}
	delete(t.retired, group)
	metrics.MysqlDatabaseUnverified.DeleteLabelValues(namespace, name)
}

// observeReceipt resolves a tenant whose receipt names its group's sweep
// epoch, as the peer watch saw it land. A tenant seeded from a cohort List
// that predates its own receipt patch would otherwise wait for a reconcile
// that never comes (its own status update does not reconcile it).
func (t *tenantSweepTracker) observeReceipt(log logr.Logger, namespace, name string, tenant types.UID, epoch string) {
	if epoch == "" {
		return
	}
	t.mu.Lock()
	var group types.UID
	found := false
	for g, s := range t.sweeps {
		// A drift whose repair is unannounced is the repairing reconcile's
		// to resolve: it announces the repair with the findings.
		if s.namespace == namespace && s.name == name && s.epoch == epoch && s.pending[tenant] && s.drift[tenant] == nil {
			group, found = g, true
			break
		}
	}
	t.mu.Unlock()
	if found {
		t.resolve(log, group, epoch, tenant, sweepVerified)
	}
}

func (s *tenantSweep) summary(now time.Time, partial bool) tenantSweepSummary {
	return tenantSweepSummary{
		namespace: s.namespace, group: s.name, epoch: s.epoch,
		verified: s.verified, repaired: s.repaired, inconclusive: s.inconclusive,
		notVerified: len(s.notVerified), duration: now.Sub(s.started), partial: partial,
	}
}

func (s tenantSweepSummary) log(log logr.Logger) {
	// The reconcile's logger already carries the namespace.
	log.Info("tenant failover sweep complete",
		"group", s.group, "epoch", s.epoch,
		"verified", s.verified, "repaired", s.repaired, "inconclusive", s.inconclusive,
		"notVerified", s.notVerified, "durationMs", s.duration.Milliseconds(), "partial", s.partial)
}
