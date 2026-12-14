package controller

import (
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
type tenantSweep struct {
	namespace, name string
	epoch           string
	started         time.Time
	pending         map[types.UID]bool
	verified        int
	repaired        int
	inconclusive    int
	notVerified     map[types.UID]bool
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
type tenantSweepTracker struct {
	now     func() time.Time
	onDrain func(group types.UID)

	mu     sync.Mutex
	sweeps map[types.UID]*tenantSweep
}

func newTenantSweepTracker(now func() time.Time, onDrain func(types.UID)) *tenantSweepTracker {
	if now == nil {
		now = time.Now
	}
	return &tenantSweepTracker{now: now, onDrain: onDrain, sweeps: make(map[types.UID]*tenantSweep)}
}

// seed adds tenants to the group's unverified set for epoch. A sweep of an
// older epoch that had not drained is summarised as partial and replaced.
// Tenants already resolved on this epoch are not re-added by a later
// seed: the cohort that lists them may predate their resolution.
func (t *tenantSweepTracker) seed(log logr.Logger, namespace, name string, group types.UID, epoch string, tenants []types.UID) {
	t.mu.Lock()
	var superseded *tenantSweepSummary
	s := t.sweeps[group]
	if s != nil && s.epoch != epoch {
		sum := s.summary(t.now(), true)
		superseded = &sum
		s = nil
	}
	if s == nil {
		s = &tenantSweep{
			namespace: namespace, name: name, epoch: epoch, started: t.now(),
			pending: make(map[types.UID]bool), notVerified: make(map[types.UID]bool),
		}
		for _, uid := range tenants {
			s.pending[uid] = true
		}
		t.sweeps[group] = s
	}
	n := len(s.pending)
	t.mu.Unlock()

	if superseded != nil {
		superseded.log(log)
	}
	metrics.MysqlDatabaseUnverified.WithLabelValues(namespace, name).Set(float64(n))
}

// resolve records how one tenant of the group's sweep for epoch ended. A
// tenant not in the set (already resolved, or never seeded) changes
// nothing. When the set drains it logs the summary and calls onDrain.
func (t *tenantSweepTracker) resolve(log logr.Logger, group types.UID, epoch string, tenant types.UID, outcome tenantSweepOutcome) {
	t.mu.Lock()
	s := t.sweeps[group]
	if s == nil || s.epoch != epoch || !s.pending[tenant] {
		t.mu.Unlock()
		return
	}
	switch outcome {
	case sweepVerified:
		s.verified++
	case sweepRepaired:
		s.repaired++
	case sweepInconclusive:
		s.inconclusive++
	case sweepNotVerified:
		s.notVerified[tenant] = true
		t.mu.Unlock()
		return
	}
	delete(s.pending, tenant)
	n := len(s.pending)
	var drained *tenantSweepSummary
	if n == 0 {
		sum := s.summary(t.now(), false)
		drained = &sum
		delete(t.sweeps, group)
	}
	namespace, name := s.namespace, s.name
	t.mu.Unlock()

	metrics.MysqlDatabaseUnverified.WithLabelValues(namespace, name).Set(float64(n))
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
	t.mu.Lock()
	var group types.UID
	var epoch string
	for g, s := range t.sweeps {
		if s.pending[tenant] {
			group, epoch = g, s.epoch
			break
		}
	}
	t.mu.Unlock()
	if group != "" {
		t.resolve(log, group, epoch, tenant, sweepLeft)
	}
}

// forget drops the group's sweep and its gauge: the group is gone.
func (t *tenantSweepTracker) forget(namespace, name string, group types.UID) {
	t.mu.Lock()
	delete(t.sweeps, group)
	t.mu.Unlock()
	metrics.MysqlDatabaseUnverified.DeleteLabelValues(namespace, name)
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
