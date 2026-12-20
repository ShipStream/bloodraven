package controller

import (
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// The group books: everything this process keeps, per group, about the
// group's current authority, in one record under one lock: the authority
// it belongs to (an ordered token), this process's first sight of it (the
// verification bound's startup grace and in-process anchor), the planned
// write pause in progress, and the sweep (unverified set and summary
// counts). Keeping them together means one ordering rule decides for all
// of them which observation is current, instead of each map judging its
// own.
//
// Ordering. A reconcile computes its authority from the group as the cache
// held it when the reconcile read it; a worker can then call in long after
// (a snapshot read, a wait), when the group has moved on. Arrival order
// therefore says nothing about which authority is newer. The token carries
// the group object's resourceVersion as that read saw it: the API server
// stamps every write of the object with an increasing etcd revision, so a
// later state of the group has a larger one, whatever order workers
// report in. Epochs never recur (every promotion, reclone and restore makes
// a new one, A->B->A included), so for two different epochs the larger
// revision is the newer authority, and a call for an older one is stale:
// it changes nothing and gets the answers that keep it waiting. Should a
// resourceVersion not parse as an integer (an API server not backed by
// etcd), the books fall back to arrival order.
//
// None of this decides what is certified: the snapshot, its key and the
// authority recheck before every stamp do. The books feed the verification
// bound (when a waiting tenant reports PrimaryNotVerified), the
// bloodraven_mysqldatabase_unverified gauge, the sweep summary and the
// repair Event; a stale call can at worst delay a report.

// authorityToken orders a group's authorities; see above.
type authorityToken struct {
	epoch   string
	rv      uint64
	ordered bool
}

func newAuthorityToken(fg *v1beta1.MysqlFailoverGroup, epoch string) authorityToken {
	rv, err := strconv.ParseUint(fg.ResourceVersion, 10, 64)
	return authorityToken{epoch: epoch, rv: rv, ordered: err == nil}
}

// newerThan reports whether t, an authority with another epoch than o's,
// is a later observation of the group than o. At the same revision the
// later arrival wins: the epoch is not purely a function of the object
// (a failover record dated ahead of the local clock is ignored until the
// clock passes it), and only the clock can move it at a fixed revision,
// forwards.
func (t authorityToken) newerThan(o authorityToken) bool {
	if t.ordered && o.ordered {
		return t.rv >= o.rv
	}
	return true // arrival order
}

// tenantSweepOutcome is how one tenant of a sweep ended on the epoch.
type tenantSweepOutcome int

const (
	// sweepVerified: verified read-only.
	sweepVerified tenantSweepOutcome = iota
	// sweepRepaired: drift, repaired by a full apply.
	sweepRepaired
	// sweepInconclusive: re-applied because verification could not judge.
	sweepInconclusive
	// sweepApplied: an ordinary full apply (a spec or Secret change)
	// stamped the epoch's receipt. Final, but counted in no column.
	sweepApplied
	// sweepNotVerified: parked Pending/PrimaryNotVerified by the bound or
	// the ceiling. The tenant stays in the unverified set.
	sweepNotVerified
	// sweepLeft: the tenant left the sweep without an outcome on the epoch
	// (a spec or Secret change took the apply path, it failed or went
	// Pending for another reason). Counted in no column, and not final: it
	// is counted again if it comes back to verification.
	sweepLeft
)

// final reports an outcome that keeps the tenant out of the epoch's sweep
// for good.
func (o tenantSweepOutcome) final() bool {
	return o == sweepVerified || o == sweepRepaired || o == sweepInconclusive || o == sweepApplied
}

// tenantSweep is the sweep of one group for the books' current epoch. It
// outlives its drain (summarized) until a newer epoch replaces it, so the
// tenants it resolved are not added again by a later read of the same
// epoch from a lagging cache, and the summary is logged once per epoch.
type tenantSweep struct {
	started time.Time
	pending map[types.UID]bool
	// resolved holds the tenants with a final outcome on the epoch, and
	// when they got it: a seed or enter does not add them again while a
	// cohort List could still predate that outcome (resolvedWindow).
	// Older entries are pruned, so the set is bounded by the tenants
	// resolved in the last window, not by the epoch's whole churn.
	resolved     map[types.UID]time.Time
	nextPrune    time.Time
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

// used reports whether any tenant entered the sweep.
func (s *tenantSweep) used() bool {
	return len(s.pending) > 0 || s.verified+s.repaired+s.inconclusive > 0 || len(s.notVerified) > 0
}

func newTenantSweep(now time.Time) *tenantSweep {
	return &tenantSweep{
		started: now, pending: map[types.UID]bool{}, resolved: map[types.UID]time.Time{},
		notVerified: map[types.UID]bool{}, drift: map[types.UID]*tenantDrift{},
	}
}

// pauseRecord is this process's first sight of one planned write pause.
type pauseRecord struct {
	key string
	rv  uint64
	at  time.Time
}

// groupBook is one group's record.
type groupBook struct {
	namespace, name string
	token           authorityToken
	// firstSeen is this process's first sight of token.epoch, zero until a
	// waiting tenant asks.
	firstSeen time.Time
	// pause is the planned write pause in progress, nil outside one.
	// pauseEnded is the revision of the group write that ended the last
	// one: an observation from before it is stale.
	pause      *pauseRecord
	pauseEnded uint64
	sweep      *tenantSweep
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

// tenantBooks holds every group's book. The unverified gauge is published
// while the lock is held, so the last value written is the last state. It
// logs `tenant failover sweep complete` when a sweep drains and evicts the
// group's snapshot then (onDrain), so salted hashes do not stay in memory
// for the rest of the TTL once nobody needs them.
type tenantBooks struct {
	now     func() time.Time
	onDrain func(group types.UID)
	// publish sets the unverified gauge; a test hook, the gauge otherwise.
	// Called with mu held.
	publish func(namespace, name string, n int)

	mu     sync.Mutex
	groups map[types.UID]*groupBook
}

func newTenantBooks(now func() time.Time, onDrain func(types.UID)) *tenantBooks {
	if now == nil {
		now = time.Now
	}
	return &tenantBooks{
		now: now, onDrain: onDrain, groups: map[types.UID]*groupBook{},
		publish: func(namespace, name string, n int) {
			metrics.MysqlDatabaseUnverified.WithLabelValues(namespace, name).Set(float64(n))
		},
	}
}

// admitLocked returns the group's book with tok admitted as its current
// authority, or nil when tok is stale. A newer epoch replaces the book's
// first sight and sweep (an undrained sweep is summarised as partial) and
// ends a pause the book still holds. Called with mu held.
func (b *tenantBooks) admitLocked(namespace, name string, group types.UID, tok authorityToken) (*groupBook, *tenantSweepSummary) {
	g := b.groups[group]
	if g == nil {
		g = &groupBook{namespace: namespace, name: name, token: tok, sweep: newTenantSweep(b.now())}
		b.groups[group] = g
		return g, nil
	}
	if tok.epoch == g.token.epoch {
		if tok.ordered && g.token.ordered && tok.rv > g.token.rv {
			g.token.rv = tok.rv
		}
		return g, nil
	}
	if !tok.newerThan(g.token) {
		return nil, nil
	}
	var superseded *tenantSweepSummary
	if !g.sweep.summarized && g.sweep.used() {
		sum := g.summary(b.now(), true)
		superseded = &sum
	}
	g.token, g.firstSeen, g.sweep = tok, time.Time{}, newTenantSweep(b.now())
	if tok.epoch != "" && g.pause != nil && (!tok.ordered || tok.rv > g.pause.rv) {
		g.pause, g.pauseEnded = nil, tok.rv
	}
	return g, superseded
}

// firstSeen returns this process's first sight of tok's epoch, recording
// now on the first call. A stale token gets now: its caller is not
// overdue, waits, and reads the group again.
func (b *tenantBooks) firstSeen(log logr.Logger, namespace, name string, group types.UID, tok authorityToken) time.Time {
	b.mu.Lock()
	g, superseded := b.admitLocked(namespace, name, group, tok)
	now := b.now()
	at := now
	if g != nil {
		if g.firstSeen.IsZero() {
			g.firstSeen = now
		}
		at = g.firstSeen
		b.publish(namespace, name, len(g.sweep.pending))
	}
	b.mu.Unlock()
	if superseded != nil {
		superseded.log(log)
	}
	return at
}

// pauseFirstSeen returns this process's first sight of the planned write
// pause key (pauseKey), observed at revision rv. A pause is not an epoch:
// it does not replace the epoch it interrupted (a pause that ends on the
// same primary keeps that epoch's first sight). It ends when the group
// watch sees it end (pauseEnded) or a newer epoch is admitted; an
// observation from before that is stale and gets now.
func (b *tenantBooks) pauseFirstSeen(namespace, name string, group types.UID, key string, rv authorityToken) time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	g := b.groups[group]
	if g == nil {
		g = &groupBook{namespace: namespace, name: name, token: authorityToken{rv: rv.rv, ordered: rv.ordered}, sweep: newTenantSweep(now)}
		b.groups[group] = g
	}
	if g.pause != nil && g.pause.key == key {
		return g.pause.at
	}
	if rv.ordered && (rv.rv <= g.pauseEnded || (g.pause != nil && rv.rv < g.pause.rv) || rv.rv < g.token.rv) {
		return now
	}
	g.pause = &pauseRecord{key: key, rv: rv.rv, at: now}
	return now
}

// pauseEnded records that the group write at rv ended a planned write
// pause (the group watch saw it, in order). The next pause starts its own
// first sight, whatever its key.
func (b *tenantBooks) pauseEnded(group types.UID, rv authorityToken) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if g := b.groups[group]; g != nil {
		g.pause = nil
		if rv.ordered && rv.rv > g.pauseEnded {
			g.pauseEnded = rv.rv
		}
	}
}

// resolvedWindow is how long a final outcome keeps a tenant out of the
// sweep. It guards against a cohort List that predates the outcome; the
// List is from the informer cache, which lags the API server by far less
// than this. Past it, a List that still shows the tenant with a stale
// receipt is right to count it.
const resolvedWindow = 2 * tenantSnapshotTTL

// markResolved records a final outcome at now, pruning expired entries at
// most once per window (amortised O(1)). Called with mu held.
func (s *tenantSweep) markResolved(uid types.UID, now time.Time) {
	s.resolved[uid] = now
	if now.Before(s.nextPrune) {
		return
	}
	s.nextPrune = now.Add(resolvedWindow)
	for id, at := range s.resolved {
		if now.Sub(at) >= resolvedWindow {
			delete(s.resolved, id)
		}
	}
}

// add puts tenants into the sweep's unverified set, except those finally
// resolved within resolvedWindow. Called with mu held.
func (s *tenantSweep) add(now time.Time, tenants ...types.UID) {
	for _, uid := range tenants {
		if at, ok := s.resolved[uid]; !ok || now.Sub(at) >= resolvedWindow {
			s.pending[uid] = true
		}
	}
}

// seed adds tenants (a group snapshot's cohort, or one tenant entering
// verification) to the unverified set of tok's epoch, unless tok is stale.
// Tenants already pending or finally resolved on the epoch are not added
// again: the cohort that lists them may predate their resolution.
func (b *tenantBooks) seed(log logr.Logger, namespace, name string, group types.UID, tok authorityToken, tenants ...types.UID) {
	b.mu.Lock()
	g, superseded := b.admitLocked(namespace, name, group, tok)
	if g != nil {
		g.sweep.add(b.now(), tenants...)
		b.publish(namespace, name, len(g.sweep.pending))
	}
	b.mu.Unlock()
	if superseded != nil {
		superseded.log(log)
	}
}

// markDrift records that the tenant's verification proved drift on tok's
// epoch, with the findings its repair announces; the tenant enters the
// sweep unless it was finally resolved. A stale token records nothing.
func (b *tenantBooks) markDrift(log logr.Logger, namespace, name string, group types.UID, tok authorityToken, tenant types.UID, findings []string) {
	b.mu.Lock()
	g, superseded := b.admitLocked(namespace, name, group, tok)
	if g != nil {
		g.sweep.add(b.now(), tenant)
		if d := g.sweep.drift[tenant]; d == nil || d.announced {
			g.sweep.drift[tenant] = &tenantDrift{findings: slices.Clone(findings)}
		}
		b.publish(namespace, name, len(g.sweep.pending))
	}
	b.mu.Unlock()
	if superseded != nil {
		superseded.log(log)
	}
}

// announceDrift returns the findings of the tenant's drift on epoch when
// its repair has not been announced yet, and marks it announced: the
// caller emits TenantRepairedAfterFailover with them, once.
func (b *tenantBooks) announceDrift(group types.UID, epoch string, tenant types.UID) ([]string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g := b.groups[group]
	if g == nil || g.token.epoch != epoch {
		return nil, false
	}
	d := g.sweep.drift[tenant]
	if d == nil || d.announced {
		return nil, false
	}
	d.announced = true
	return d.findings, true
}

// resolveLocked records the tenant's outcome in g's sweep and returns the
// drain summary when it was the last pending tenant. A tenant whose drift
// was marked counts as repaired however its repair was reached. Called
// with mu held.
func (b *tenantBooks) resolveLocked(g *groupBook, tenant types.UID, outcome tenantSweepOutcome) *tenantSweepSummary {
	s := g.sweep
	if outcome == sweepNotVerified {
		if s.pending[tenant] {
			s.notVerified[tenant] = true
		}
		return nil
	}
	if outcome.final() {
		s.markResolved(tenant, b.now())
	}
	if !s.pending[tenant] {
		if outcome.final() {
			delete(s.drift, tenant)
		}
		return nil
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
	b.publish(g.namespace, g.name, len(s.pending))
	if len(s.pending) == 0 && !s.summarized {
		s.summarized = true
		sum := g.summary(b.now(), false)
		return &sum
	}
	return nil
}

func (b *tenantBooks) drained(log logr.Logger, group types.UID, sum *tenantSweepSummary) {
	if sum == nil {
		return
	}
	sum.log(log)
	if b.onDrain != nil {
		b.onDrain(group)
	}
}

// resolve records how the tenant ended on epoch, when epoch is the group's
// current one (a stale epoch changes nothing). A tenant not in the set
// changes no count, but a final outcome keeps a later seed from adding it.
func (b *tenantBooks) resolve(log logr.Logger, group types.UID, epoch string, tenant types.UID, outcome tenantSweepOutcome) {
	b.mu.Lock()
	var sum *tenantSweepSummary
	if g := b.groups[group]; g != nil && g.token.epoch == epoch {
		sum = b.resolveLocked(g, tenant, outcome)
	}
	b.mu.Unlock()
	b.drained(log, group, sum)
}

// leave takes the tenant out of the sweep that holds it, counted in no
// column and not final.
func (b *tenantBooks) leave(log logr.Logger, tenant types.UID) {
	b.leaveIf(log, tenant, false)
}

// leaveUnlessDrifted is leave, except for a tenant whose drift on the
// sweep's epoch is not repaired yet: a repair that failed transiently (or
// is being retried through the apply path) leaves the tenant unverified,
// and the repair that later succeeds announces it and resolves it.
func (b *tenantBooks) leaveUnlessDrifted(log logr.Logger, tenant types.UID) {
	b.leaveIf(log, tenant, true)
}

func (b *tenantBooks) leaveIf(log logr.Logger, tenant types.UID, keepDrifted bool) {
	b.mu.Lock()
	var group types.UID
	var sum *tenantSweepSummary
	for id, g := range b.groups {
		if g.sweep.pending[tenant] {
			if keepDrifted && g.sweep.drift[tenant] != nil {
				break
			}
			group, sum = id, b.resolveLocked(g, tenant, sweepLeft)
			break
		}
	}
	b.mu.Unlock()
	b.drained(log, group, sum)
}

// gone takes a deleted tenant out of its group's sweep for good, in one
// critical section: unlike a tenant that left, it is marked resolved, so a
// cohort List from a cache that has not seen the deletion cannot add it
// back (nothing would ever resolve it). Only the tenant's own group (by
// namespace and name) records it.
func (b *tenantBooks) gone(log logr.Logger, namespace, groupName string, tenant types.UID) {
	b.mu.Lock()
	var group types.UID
	var sum *tenantSweepSummary
	for id, g := range b.groups {
		if g.namespace != namespace || g.name != groupName {
			continue
		}
		if g.sweep.pending[tenant] {
			group, sum = id, b.resolveLocked(g, tenant, sweepLeft)
		}
		g.sweep.markResolved(tenant, b.now())
		delete(g.sweep.drift, tenant)
	}
	b.mu.Unlock()
	b.drained(log, group, sum)
}

// observeReceipt resolves a tenant whose receipt names its group's current
// epoch, as the peer watch saw it land outside the tenant's own reconcile:
// one seeded from a cohort List that predates its receipt would otherwise
// wait for a reconcile that never comes. A tenant with an unannounced
// drift is left to its repairing reconcile.
func (b *tenantBooks) observeReceipt(log logr.Logger, namespace, name string, tenant types.UID, epoch string) {
	if epoch == "" {
		return
	}
	b.mu.Lock()
	var group types.UID
	var sum *tenantSweepSummary
	for id, g := range b.groups {
		if g.namespace == namespace && g.name == name && g.token.epoch == epoch && g.sweep.pending[tenant] && g.sweep.drift[tenant] == nil {
			group, sum = id, b.resolveLocked(g, tenant, sweepVerified)
			break
		}
	}
	b.mu.Unlock()
	b.drained(log, group, sum)
}

// forget drops the group's book and its gauge: the group is gone. A zero
// group UID matches the group by namespace and name.
func (b *tenantBooks) forget(namespace, name string, group types.UID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, g := range b.groups {
		if id == group || (group == "" && g.namespace == namespace && g.name == name) {
			delete(b.groups, id)
		}
	}
	metrics.MysqlDatabaseUnverified.DeleteLabelValues(namespace, name)
}

func (g *groupBook) summary(now time.Time, partial bool) tenantSweepSummary {
	s := g.sweep
	return tenantSweepSummary{
		namespace: g.namespace, group: g.name, epoch: g.token.epoch,
		verified: s.verified, repaired: s.repaired, inconclusive: s.inconclusive,
		notVerified: len(s.notVerified), duration: now.Sub(s.started), partial: partial,
	}
}

func (s tenantSweepSummary) log(log logr.Logger) {
	// The reconcile's logger already carries the namespace; the peer
	// watch's hooks add it (observeReceipt, tenantGone).
	log.Info("tenant failover sweep complete",
		"group", s.group, "epoch", s.epoch,
		"verified", s.verified, "repaired", s.repaired, "inconclusive", s.inconclusive,
		"notVerified", s.notVerified, "durationMs", s.duration.Milliseconds(), "partial", s.partial)
}
