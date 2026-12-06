package controller

import (
	"context"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// siteSampleReader is implemented by checkers that can be sampled for
// status.sites[].serverUUID and gtidExecuted (mysql.Checker's
// ReadIdentitySample). A checker without it is not sampled.
type siteSampleReader interface {
	ReadIdentitySample(ctx context.Context) (mysql.GTIDSnapshot, error)
}

// maxPublishedServerUUIDLen bounds status.sites[].serverUUID (its CRD
// MaxLength). A longer value is not a server_uuid and is not published:
// one the API server refuses would stop every status write of the group.
const maxPublishedServerUUIDLen = 64

// siteSampleTimeout bounds one site's sample read, as the poll's other
// per-site reads are bounded.
const siteSampleTimeout = 5 * time.Second

// siteSampleWait is how long a poll waits, at its end, for the sample
// reads it started. The reads run alongside the rest of the poll, so a
// healthy server has answered long before. A site whose read has not
// answered by then is marked slow: later polls still read it, one read at
// a time, but do not wait for it, and its reads are recorded when they
// return. It stops being slow when one of its reads answers within
// siteSampleWait. So a slow or stalled sample read delays the poll loop
// by siteSampleWait once, and failure detection by no more.
const siteSampleWait = time.Second

// startSiteSamples starts a read of @@server_uuid and
// @@global.gtid_executed, in one statement, on every site that answered
// this poll's probe and has no read in flight, and returns the function
// that waits for the reads of the sites that are not slow (bounded by
// siteSampleWait). Every read records its own result when it returns
// (recordSiteSample), whether or not a poll still waits for it.
func (tm *TopologyManager) startSiteSamples(ctx context.Context) func() bool {
	done := make(chan int, len(tm.sites))
	waited := map[int]bool{}
	tm.mu.Lock()
	for i := range tm.sites {
		site := &tm.sites[i]
		reader, ok := site.mysql.(siteSampleReader)
		if !ok || site.probeFailed || site.sampleInFlight {
			continue
		}
		site.sampleInFlight = true
		writable := site.state == state.StateWritable
		wait := !site.sampleSlow
		if wait {
			waited[i] = true
		}
		go func(i int, reader siteSampleReader, writable, wait bool) {
			at := tm.clock.Now()
			readCtx, cancel := context.WithTimeout(ctx, siteSampleTimeout)
			snap, err := reader.ReadIdentitySample(readCtx)
			cancel()
			tm.recordSiteSample(i, snap, err, at, writable)
			if wait {
				done <- i
			}
		}(i, reader, writable, wait)
	}
	tm.mu.Unlock()
	return func() bool { return tm.awaitSiteSamples(done, waited) }
}

// awaitSiteSamples waits, at most siteSampleWait, for the reads in waited,
// marks a site whose read has not answered by then slow, and reports
// whether a site's server_uuid changed since the last poll asked (the
// first one read included), which is a status change. A set that moved is
// not, so a primary taking writes does not cause a status write per poll.
func (tm *TopologyManager) awaitSiteSamples(done <-chan int, waited map[int]bool) bool {
	if len(waited) > 0 {
		timer := tm.clock.NewTimer(siteSampleWait)
	wait:
		for len(waited) > 0 {
			select {
			case i := <-done:
				delete(waited, i)
			case <-timer.C():
				break wait
			}
		}
		timer.Stop()
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	for i := range waited {
		if tm.sites[i].sampleInFlight {
			tm.sites[i].sampleSlow = true
		}
	}
	changed := tm.siteIdentityChanged
	tm.siteIdentityChanged = false
	return changed
}

// recordSiteSample records one site's sample read. A failed read changes
// nothing: the latest successful read stays, with the time it was issued
// (at), and status pairs a set with the poll that read it (sampleForStatus),
// so a failed read leaves status without a set. A read that answered
// within siteSampleWait clears the site's slow mark. A non-empty set from
// any site is evidence that the group holds data (groupHasData), as a
// follower's Executed_Gtid_Set already is.
func (tm *TopologyManager) recordSiteSample(i int, snap mysql.GTIDSnapshot, err error, at time.Time, writable bool) {
	elapsed := tm.clock.Since(at)
	tm.mu.Lock()
	defer tm.mu.Unlock()
	site := &tm.sites[i]
	site.sampleInFlight = false
	if elapsed < siteSampleWait {
		site.sampleSlow = false
	}
	if err != nil {
		tm.logger.Debug("site sample read failed", "site", site.name, "error", err)
		return
	}
	if at.Before(site.gtidSampledAt) {
		return
	}
	site.gtidExecuted, site.gtidSampledAt, site.gtidSampledWritable = snap.GtidExecuted, at, writable
	if strings.TrimSpace(snap.GtidExecuted) != "" {
		tm.groupHasData = true
	}
	if uuid := normalizeServerUUID(snap.ServerUUID); uuid != "" && len(uuid) <= maxPublishedServerUUIDLen && uuid != site.serverUUID {
		site.serverUUID = uuid
		tm.siteIdentityChanged = true
	}
}

// sampledSetForStatus is the site's sampled set when it was read at the
// poll that set the site's lastSeen, and "" otherwise. status and
// /ws/status publish the set beside lastSeenTime, and every transaction
// the site had committed before lastSeenTime must be in it: a set read at
// an earlier poll, published with a later poll's lastSeen (a snapshot
// built between that poll's probe and its sample), would not keep that
// promise. Must hold tm.mu.
func (s *siteTracker) sampledSetForStatus() string {
	if s.lastSeen.IsZero() || s.gtidSampledAt.Before(s.lastSeen) {
		return ""
	}
	return s.gtidExecuted
}

// ActiveSiteSample is the active site's identity and executed set as the
// latest read of it found them.
type ActiveSiteSample struct {
	Site         string
	ServerUUID   string
	GtidExecuted string
	// ObservedAt is when the read of GtidExecuted was issued: every
	// transaction the site had committed before then is in the set.
	ObservedAt time.Time
}

// ActiveSiteSample returns the latest sample of the site the manager
// names active now, and false when there is none or the site has no
// sample read while it was the writable site: a set the site reported as
// a follower does not hold the transactions the primary of that time
// committed.
func (tm *TopologyManager) ActiveSiteSample() (ActiveSiteSample, bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	active := tm.activeSiteLocked()
	if active == "" {
		return ActiveSiteSample{}, false
	}
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.name != active {
			continue
		}
		if s.gtidSampledAt.IsZero() || !s.gtidSampledWritable {
			return ActiveSiteSample{}, false
		}
		return ActiveSiteSample{Site: active, ServerUUID: s.serverUUID, GtidExecuted: s.gtidExecuted, ObservedAt: s.gtidSampledAt}, true
	}
	return ActiveSiteSample{}, false
}
