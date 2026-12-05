package controller

import (
	"context"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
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
// healthy server has answered long before. A read that has not answered
// by then is not waited for again: the site is not sampled at the next
// polls until it returns (at most siteSampleTimeout), so a server whose
// sample read stalls delays the poll loop by siteSampleWait at most once
// per siteSampleTimeout, and failure detection by no more.
const siteSampleWait = time.Second

type siteSampleResult struct {
	site int
	snap mysql.GTIDSnapshot
	at   time.Time
	err  error
}

// startSiteSamples starts a read of @@server_uuid and
// @@global.gtid_executed, in one statement, on every site that answered
// this poll's probe and has no read in flight, and returns the function
// that waits for them (bounded by siteSampleWait) and records them.
func (tm *TopologyManager) startSiteSamples(ctx context.Context) func() bool {
	results := make(chan siteSampleResult, len(tm.sites))
	started := 0
	tm.mu.Lock()
	for i := range tm.sites {
		site := &tm.sites[i]
		reader, ok := site.mysql.(siteSampleReader)
		if !ok || site.probeFailed || site.sampleInFlight {
			continue
		}
		site.sampleInFlight = true
		started++
		go func(i int, reader siteSampleReader) {
			at := tm.clock.Now()
			readCtx, cancel := context.WithTimeout(ctx, siteSampleTimeout)
			snap, err := reader.ReadIdentitySample(readCtx)
			cancel()
			tm.mu.Lock()
			tm.sites[i].sampleInFlight = false
			tm.mu.Unlock()
			results <- siteSampleResult{site: i, snap: snap, at: at, err: err}
		}(i, reader)
	}
	tm.mu.Unlock()
	return func() bool { return tm.recordSiteSamples(results, started) }
}

// recordSiteSamples waits for the started sample reads and records them.
// The executed set always belongs to this poll: a site that was not read,
// whose read failed or did not answer within siteSampleWait has none. Its
// server_uuid is kept. It reports whether a site's server_uuid changed
// (the first one read included), which is a status change; a set that
// moved is not, so a primary taking writes does not cause a status write
// per poll.
func (tm *TopologyManager) recordSiteSamples(results <-chan siteSampleResult, started int) bool {
	got := make([]*siteSampleResult, len(tm.sites))
	if started > 0 {
		timer := tm.clock.NewTimer(siteSampleWait)
	wait:
		for received := 0; received < started; received++ {
			select {
			case r := <-results:
				got[r.site] = &r
			case <-timer.C():
				break wait
			}
		}
		timer.Stop()
	}

	tm.mu.Lock()
	defer tm.mu.Unlock()
	changed := false
	for i := range tm.sites {
		site := &tm.sites[i]
		r := got[i]
		if r == nil || r.err != nil {
			if r != nil {
				tm.logger.Debug("site sample read failed", "site", site.name, "error", r.err)
			}
			site.gtidExecuted, site.gtidSampledAt = "", time.Time{}
			continue
		}
		site.gtidExecuted, site.gtidSampledAt = r.snap.GtidExecuted, r.at
		if uuid := normalizeServerUUID(r.snap.ServerUUID); uuid != "" && len(uuid) <= maxPublishedServerUUIDLen && uuid != site.serverUUID {
			site.serverUUID = uuid
			changed = true
		}
	}
	return changed
}

// ActiveSiteSample is the active site's identity and executed set as the
// latest poll read them.
type ActiveSiteSample struct {
	Site         string
	ServerUUID   string
	GtidExecuted string
	// ObservedAt is when the read of GtidExecuted was issued: every
	// transaction the site had committed before then is in the set.
	ObservedAt time.Time
}

// ActiveSiteSample returns the sample of the site the manager names
// active now, and false when there is none or the latest poll did not
// read it.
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
		if s.gtidSampledAt.IsZero() {
			return ActiveSiteSample{}, false
		}
		return ActiveSiteSample{Site: active, ServerUUID: s.serverUUID, GtidExecuted: s.gtidExecuted, ObservedAt: s.gtidSampledAt}, true
	}
	return ActiveSiteSample{}, false
}
