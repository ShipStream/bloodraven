package controller

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// Waiting for verification (decision D3). A tenant whose receipt is stale
// and whose primary cannot be verified yet (the authority is unsettled,
// the snapshot cannot dial or read, the server is another one or still
// read-only, or partial_revokes is being enabled by another tenant) waits
// without writing anything and stays Ready, up to a bound:
//
//   - the bound: Pending/PrimaryNotVerified once now - anchor exceeds
//     tenantVerificationBound and this process has seen the epoch for
//     longer than tenantVerificationStartupGrace (a new leader gets one
//     snapshot attempt before anything flips);
//   - the ceiling: with a qualifying failover record (the promotion that
//     invalidated the receipt), Pending once the record is older than
//     tenantVerificationCeiling, whatever the grace, but only after this
//     process completed at least one snapshot attempt for the epoch. A
//     restart does not reset it, which closes the crash-loop hole; the
//     attempt requirement keeps a cold start after long downtime from
//     flipping every tenant before it has looked once.
//
// Epochs without a qualifying record (a same-site restore, a reclone that
// rotates server_uuid without a failover) have only the in-process bound,
// which restarts inside the grace can extend (documented limitation).
// Constants are documented, not flags.
const (
	tenantVerificationBound        = 5 * time.Minute
	tenantVerificationStartupGrace = 60 * time.Second
	tenantVerificationCeiling      = 15 * time.Minute

	// A waiting tenant requeues after a delay jittered over
	// [tenantVerifyWaitMin, tenantVerifyWaitMin+tenantVerifyWaitJitter),
	// doubled per consecutive wait up to tenantVerifyWaitMax.
	tenantVerifyWaitMin    = 2 * time.Second
	tenantVerifyWaitJitter = 3 * time.Second
	tenantVerifyWaitMax    = 30 * time.Second
)

// tenantVerifyClock is this process's memory of when it first computed each
// group epoch (processFirstSeen) and of each tenant's consecutive waits.
// It is deliberately in memory: the bound's startup grace is about this
// process, and the ceiling, which must survive restarts, is anchored to
// the durable failover record instead.
type tenantVerifyClock struct {
	jitter func() float64

	mu        sync.Mutex
	firstSeen map[tenantEpochKey]time.Time
	waits     map[types.UID]int
}

func newTenantVerifyClock() *tenantVerifyClock {
	return &tenantVerifyClock{
		jitter:    rand.Float64,
		firstSeen: make(map[tenantEpochKey]time.Time),
		waits:     make(map[types.UID]int),
	}
}

// epochFirstSeen returns when this process first computed the group's
// epoch, recording now on the first call. Older epochs of the group are
// forgotten, so the map is bounded by the number of groups (two entries at
// most: the empty epoch of a planned write pause does not forget the
// epoch the pause interrupted, so a pause that ends on the same primary
// does not restart that epoch's bound).
func (c *tenantVerifyClock) epochFirstSeen(group types.UID, epoch string, now time.Time) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := tenantEpochKey{group: group, epoch: epoch}
	if t, ok := c.firstSeen[key]; ok {
		return t
	}
	for k := range c.firstSeen {
		if epoch != "" && k.group == group {
			delete(c.firstSeen, k)
		}
	}
	c.firstSeen[key] = now
	return now
}

// nextWait returns the requeue delay for the tenant's next consecutive
// wait and counts it.
func (c *tenantVerifyClock) nextWait(tenant types.UID) time.Duration {
	c.mu.Lock()
	n := c.waits[tenant]
	c.waits[tenant] = n + 1
	j := c.jitter()
	c.mu.Unlock()
	d := tenantVerifyWaitMin + time.Duration(j*float64(tenantVerifyWaitJitter))
	for range n {
		d *= 2
		if d >= tenantVerifyWaitMax {
			return tenantVerifyWaitMax
		}
	}
	return min(d, tenantVerifyWaitMax)
}

// forgetGroup drops a deleted group's first-seen records.
func (c *tenantVerifyClock) forgetGroup(group types.UID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.firstSeen {
		if k.group == group {
			delete(c.firstSeen, k)
		}
	}
}

// clearWait resets the tenant's wait count: it verified, applied, left
// the verify path, or was deleted.
func (c *tenantVerifyClock) clearWait(tenant types.UID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.waits, tenant)
}

// verificationAnchor is the time a tenant's wait is measured from.
// qualifying marks an anchor that is the failover record which invalidated
// the tenant's receipt: only such an anchor carries the ceiling.
type verificationAnchor struct {
	at         time.Time
	qualifying bool
}

// tenantVerificationAnchor picks the anchor for a verify-eligible tenant.
//   - With a receipt (verifiedTime set): the effective failover record's
//     time when that record is newer than the receipt (qualifying),
//     otherwise firstSeen.
//   - Legacy (no receipt, a frozen v5 hash matched on legacySite): the
//     record's time when a record exists and legacySite is not the active
//     site (qualifying), otherwise firstSeen. A healthy group whose last
//     promotion was months ago is never anchored to it.
//   - Any other tenant without a receipt: firstSeen.
func tenantVerificationAnchor(st *v1beta1.MysqlDatabaseStatus, a tenantAuthority, legacy bool, legacySite string, firstSeen time.Time) verificationAnchor {
	record := a.record.LastFailover
	switch {
	case st.VerifiedTime != nil:
		if !a.record.IsZero() && !record.IsZero() && record.After(st.VerifiedTime.Time) {
			return verificationAnchor{at: record, qualifying: true}
		}
	case legacy:
		if !a.record.IsZero() && !record.IsZero() && legacySite != a.site {
			return verificationAnchor{at: record, qualifying: true}
		}
	}
	return verificationAnchor{at: firstSeen}
}

// tenantVerificationOverdue applies the bound and the ceiling. attempted is
// snapshotAttempted(group, epoch).
func tenantVerificationOverdue(now time.Time, anchor verificationAnchor, firstSeen time.Time, attempted bool) (overdue, byCeiling bool) {
	if anchor.qualifying && attempted && now.Sub(anchor.at) > tenantVerificationCeiling {
		return true, true
	}
	if now.Sub(anchor.at) > tenantVerificationBound && now.Sub(firstSeen) > tenantVerificationStartupGrace {
		return true, false
	}
	return false, false
}

// primaryNotVerifiedMessage is the Pending message of the bound and the
// ceiling. cause is the last wait reason, which never carries credential
// material (snapshot errors name servers and statements, not values).
func primaryNotVerifiedMessage(database, group, site string, anchor time.Time, cause string) string {
	return fmt.Sprintf("cannot verify database %s on the primary of group %s (site %s) since %s: %s",
		database, group, site, anchor.UTC().Format(time.RFC3339), cause)
}
