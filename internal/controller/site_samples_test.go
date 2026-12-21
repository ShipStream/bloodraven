package controller

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

// sampledMySQL is a mockMySQL that answers the poll's sample read.
type sampledMySQL struct {
	*mockMySQL
	smu   sync.Mutex
	uuid  string
	gtid  string
	err   error
	block bool          // block until the read's context ends
	delay time.Duration // answer after delay
	reads int
}

func (m *sampledMySQL) set(uuid, gtid string, err error) {
	m.smu.Lock()
	defer m.smu.Unlock()
	m.uuid, m.gtid, m.err = uuid, gtid, err
}

func (m *sampledMySQL) readCount() int {
	m.smu.Lock()
	defer m.smu.Unlock()
	return m.reads
}

func (m *sampledMySQL) ReadIdentitySample(ctx context.Context) (mysql.GTIDSnapshot, error) {
	m.smu.Lock()
	m.reads++
	block, delay, snap, err := m.block, m.delay, mysql.GTIDSnapshot{ServerUUID: m.uuid, GtidExecuted: m.gtid}, m.err
	m.smu.Unlock()
	if block {
		<-ctx.Done()
		return mysql.GTIDSnapshot{}, ctx.Err()
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return mysql.GTIDSnapshot{}, ctx.Err()
		}
	}
	return snap, err
}

func newSampledTopology(t *testing.T) (*TopologyManager, *sampledMySQL, *sampledMySQL, func() (TopologySnapshot, int)) {
	t.Helper()
	primary := &sampledMySQL{mockMySQL: &mockMySQL{readOnly: false}, uuid: "AAAAAAAA-0000-0000-0000-000000000001", gtid: "aaaaaaaa-0000-0000-0000-000000000001:1-100"}
	replica := &sampledMySQL{mockMySQL: &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "mysql-dc1", SecondsBehindSource: new(int64(0)),
		ExecutedGtidSet: "aaaaaaaa-0000-0000-0000-000000000001:1-90",
	}}, uuid: "bbbbbbbb-0000-0000-0000-000000000002", gtid: "aaaaaaaa-0000-0000-0000-000000000001:1-91"}
	cfg := testTopologyConfig()
	tm := NewTopologyManager(cfg, []mysql.Checker{primary, replica}, NewFailoverController(testLogger()), nil, nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger())
	var mu sync.Mutex
	var last TopologySnapshot
	calls := 0
	tm.StatusCallback = func(s TopologySnapshot) {
		mu.Lock()
		defer mu.Unlock()
		last, calls = s, calls+1
	}
	return tm, primary, replica, func() (TopologySnapshot, int) {
		mu.Lock()
		defer mu.Unlock()
		return last, calls
	}
}

func mergedSites(t *testing.T, snap TopologySnapshot) []v1beta1.SiteStatus {
	t.Helper()
	var st v1beta1.MysqlFailoverGroupStatus
	if !MergeTopologySnapshotStatus(&st, snap) {
		t.Fatal("snapshot not merged")
	}
	return st.Sites
}

// #324: the active site's executed set and every site's server_uuid
// reach status.sites[], the set without a status write per poll.
func TestSiteSamples_PublishActiveSetAndServerUUIDs(t *testing.T) {
	tm, primary, replica, last := newSampledTopology(t)
	pollN(tm, 8)

	snap, _ := last()
	sites := mergedSites(t, snap)
	if sites[0].GtidExecuted != "aaaaaaaa-0000-0000-0000-000000000001:1-100" || sites[0].ServerUUID != "aaaaaaaa-0000-0000-0000-000000000001" {
		t.Fatalf("active site status = gtidExecuted %q serverUUID %q", sites[0].GtidExecuted, sites[0].ServerUUID)
	}
	// A follower's set is still its replica status's Executed_Gtid_Set.
	if sites[1].GtidExecuted != "aaaaaaaa-0000-0000-0000-000000000001:1-90" || sites[1].ServerUUID != "bbbbbbbb-0000-0000-0000-000000000002" {
		t.Fatalf("follower status = gtidExecuted %q serverUUID %q", sites[1].GtidExecuted, sites[1].ServerUUID)
	}
	ws := func() []string {
		tm.mu.RLock()
		defer tm.mu.RUnlock()
		m := tm.topologyMessageLocked(nil, "")
		return []string{m.Sites[0].GtidExecuted, m.Sites[0].ServerUUID}
	}()
	if ws[0] != sites[0].GtidExecuted || ws[1] != sites[0].ServerUUID {
		t.Fatalf("/ws/status active site = %v, want the status values", ws)
	}

	// A moving set alone is no status change.
	_, before := last()
	primary.set("aaaaaaaa-0000-0000-0000-000000000001", "aaaaaaaa-0000-0000-0000-000000000001:1-200", nil)
	pollN(tm, 3)
	if _, after := last(); after != before {
		t.Fatalf("status callbacks %d -> %d for a set that moved", before, after)
	}
	sample, ok := tm.ActiveSiteSample()
	if !ok || sample.Site != "dc1" || sample.GtidExecuted != "aaaaaaaa-0000-0000-0000-000000000001:1-200" || sample.ObservedAt.IsZero() {
		t.Fatalf("ActiveSiteSample = %+v, %v", sample, ok)
	}

	// A new server_uuid (a clone) is.
	replica.set("cccccccc-0000-0000-0000-000000000003", "aaaaaaaa-0000-0000-0000-000000000001:1-91", nil)
	pollN(tm, 1)
	snap, after := last()
	if after != before+1 || mergedSites(t, snap)[1].ServerUUID != "cccccccc-0000-0000-0000-000000000003" {
		t.Fatalf("after a new server_uuid: %d callbacks (want %d), follower serverUUID %q", after, before+1, mergedSites(t, snap)[1].ServerUUID)
	}

	// A failed read leaves status without a set, which belongs to the
	// poll that set lastSeenTime, and keeps the server_uuid. The live
	// sample stays the latest successful read, with its own time.
	prev, _ := tm.ActiveSiteSample()
	primary.set("", "", errors.New("read failed"))
	tm.RequestStatusRefresh()
	pollN(tm, 1)
	if got, ok := tm.ActiveSiteSample(); !ok || got != prev {
		t.Fatalf("ActiveSiteSample after a failed read = %+v, %v, want the previous read %+v", got, ok, prev)
	}
	snap, _ = last()
	sites = mergedSites(t, snap)
	if sites[0].GtidExecuted != "" || sites[0].ServerUUID != "aaaaaaaa-0000-0000-0000-000000000001" {
		t.Fatalf("after a failed read: gtidExecuted %q serverUUID %q", sites[0].GtidExecuted, sites[0].ServerUUID)
	}
}

// A sample read that stalls holds one poll for siteSampleWait. The site is
// not read again while that read is in flight, and the polls after it do
// not wait for the site.
func TestSiteSamples_StalledReadIsWaitedForOnce(t *testing.T) {
	tm, primary, _, _ := newSampledTopology(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pollN(tm, 8)
	first, ok := tm.ActiveSiteSample()
	if !ok {
		t.Fatal("no sample after the first poll")
	}
	primary.smu.Lock()
	primary.block = true
	primary.smu.Unlock()

	start := time.Now()
	tm.Poll(ctx)
	if d := time.Since(start); d < siteSampleWait || d > siteSampleWait+2*time.Second {
		t.Fatalf("poll with a stalled sample read took %s, want about %s", d, siteSampleWait)
	}
	reads := primary.readCount()
	start = time.Now()
	tm.Poll(ctx)
	if d := time.Since(start); d > siteSampleWait/2 {
		t.Fatalf("poll waited %s again for a read still in flight", d)
	}
	if got := primary.readCount(); got != reads {
		t.Fatalf("site read again while a read was in flight: %d reads, want %d", got, reads)
	}
	if got, ok := tm.ActiveSiteSample(); !ok || got != first {
		t.Fatalf("ActiveSiteSample = %+v, %v, want the last read that answered %+v", got, ok, first)
	}
}

// A read slower than siteSampleWait that answers before the next poll is
// waited for once, then recorded without any poll waiting for it: the
// polls after it are not slowed, and the site's samples still reach the
// live sample (#349 review: before, every poll waited the full second and
// dropped the result).
func TestSiteSamples_SlowReadIsRecordedWithoutWaiting(t *testing.T) {
	tm, primary, _, _ := newSampledTopology(t)
	ctx := context.Background()
	pollN(tm, 8)
	primary.set("aaaaaaaa-0000-0000-0000-000000000001", "aaaaaaaa-0000-0000-0000-000000000001:1-150", nil)
	primary.smu.Lock()
	primary.delay = siteSampleWait + siteSampleWait/2
	primary.smu.Unlock()

	start := time.Now()
	tm.Poll(ctx)
	if d := time.Since(start); d < siteSampleWait {
		t.Fatalf("first slow poll took %s, want it to wait %s for the slow read", d, siteSampleWait)
	}
	time.Sleep(siteSampleWait) // the read answers between polls
	sample, ok := tm.ActiveSiteSample()
	if !ok || sample.GtidExecuted != "aaaaaaaa-0000-0000-0000-000000000001:1-150" {
		t.Fatalf("a read that answered after the poll's wait was not recorded: %+v, %v", sample, ok)
	}
	for i := 0; i < 3; i++ {
		start = time.Now()
		tm.Poll(ctx)
		if d := time.Since(start); d > siteSampleWait/2 {
			t.Fatalf("poll %d waited %s for a site whose reads are slow", i, d)
		}
		time.Sleep(siteSampleWait + siteSampleWait/2)
	}
	if got, _ := tm.ActiveSiteSample(); !got.ObservedAt.After(sample.ObservedAt) {
		t.Fatalf("no later read recorded: %v, first %v", got.ObservedAt, sample.ObservedAt)
	}

	// A read that answers within siteSampleWait again makes the poll wait
	// for the site again, and so publish its set in the same poll.
	primary.smu.Lock()
	primary.delay = 0
	primary.smu.Unlock()
	// The last slow read may still be in flight, and the first fast read
	// is not waited for (the site is still marked slow): let each finish
	// before the next poll, so the check below does not race them.
	waitNoSampleInFlight(t, tm)
	pollN(tm, 1)
	waitNoSampleInFlight(t, tm)
	pollN(tm, 1)
	tm.mu.RLock()
	slow, set := tm.sites[0].sampleSlow, tm.sites[0].sampledSetForStatus()
	tm.mu.RUnlock()
	if slow || set == "" {
		t.Fatalf("after fast reads: slow %v, status set %q", slow, set)
	}
}

// waitNoSampleInFlight waits until no site has a sample read in flight.
func waitNoSampleInFlight(t *testing.T, tm *TopologyManager) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		tm.mu.RLock()
		busy := false
		for i := range tm.sites {
			busy = busy || tm.sites[i].sampleInFlight
		}
		tm.mu.RUnlock()
		if !busy {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("a sample read is still in flight after 10s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Status publishes a set only beside the lastSeenTime of the poll that
// read it. A snapshot built between a poll's probe and its sample (the
// recovery callback, emitStatusSnapshot) must not pair the new
// lastSeenTime with the previous poll's set: a transaction committed
// between the two reads would be before lastSeenTime and missing.
func TestSiteSamples_StatusSetBelongsToLastSeenPoll(t *testing.T) {
	tm, _, _, _ := newSampledTopology(t)
	pollN(tm, 3)
	if got := tm.buildSnapshot(nil).Sites[0].GtidExecuted; got == "" {
		t.Fatal("no set published after a poll that read the site")
	}
	// The next poll's probe moves lastSeen; its sample has not answered.
	tm.mu.Lock()
	tm.sites[0].lastSeen = tm.sites[0].gtidSampledAt.Add(time.Millisecond)
	tm.mu.Unlock()
	snap := tm.buildSnapshot(nil)
	tm.mu.RLock()
	msg := tm.topologyMessageLocked(nil, "")
	tm.mu.RUnlock()
	if got := snap.Sites[0].GtidExecuted; got != "" {
		t.Fatalf("snapshot paired a later lastSeen with an earlier set %q", got)
	}
	if got := msg.Sites[0].GtidExecuted; got != "" {
		t.Fatalf("/ws/status paired a later lastSeen with an earlier set %q", got)
	}
}

// A server_uuid longer than the CRD's MaxLength is neither published nor
// a status change: the API server would refuse every status write.
func TestSiteSamples_OverlongServerUUIDIsNotPublished(t *testing.T) {
	tm, _, replica, last := newSampledTopology(t)
	pollN(tm, 8)
	_, before := last()
	replica.set(strings.Repeat("c", maxPublishedServerUUIDLen+1), "aaaaaaaa-0000-0000-0000-000000000001:1-91", nil)
	pollN(tm, 2)
	snap, after := last()
	if after != before {
		t.Fatalf("status callbacks %d -> %d for an overlong server_uuid", before, after)
	}
	if got := mergedSites(t, snap)[1].ServerUUID; got != "bbbbbbbb-0000-0000-0000-000000000002" {
		t.Fatalf("follower serverUUID = %q, want the last valid one", got)
	}
	// The CRD's bound is the constant's.
	if got := serverUUIDMaxLengthFromCRD(t); got != maxPublishedServerUUIDLen {
		t.Fatalf("CRD maxLength of status.sites[].serverUUID = %d, maxPublishedServerUUIDLen = %d", got, maxPublishedServerUUIDLen)
	}
	replica.set(strings.Repeat("c", maxPublishedServerUUIDLen), "aaaaaaaa-0000-0000-0000-000000000001:1-91", nil)
	pollN(tm, 1)
	if _, after := last(); after != before+1 {
		t.Fatalf("a %d-character server_uuid made %d status callbacks, want 1", maxPublishedServerUUIDLen, after-before)
	}
}

// A non-empty set read from any site is evidence that the group holds
// data, in memory as after a restart (restoreFailoverRecordFrom reads it
// back from status.sites[]): the failover picker refuses an empty
// candidate the same way before and after a restart.
func TestSiteSamples_NonEmptySetMeansGroupHasData(t *testing.T) {
	tm, primary, replica, _ := newSampledTopology(t)
	replica.mockMySQL.replicaStatusVal.ExecutedGtidSet = ""
	replica.set("bbbbbbbb-0000-0000-0000-000000000002", "", nil)
	primary.set("aaaaaaaa-0000-0000-0000-000000000001", "", nil)
	pollN(tm, 3)
	tm.mu.RLock()
	had := tm.groupHasData
	tm.mu.RUnlock()
	if had {
		t.Fatal("groupHasData with every set empty")
	}
	primary.set("aaaaaaaa-0000-0000-0000-000000000001", "aaaaaaaa-0000-0000-0000-000000000001:1-3", nil)
	pollN(tm, 1)
	tm.mu.RLock()
	had = tm.groupHasData
	tm.mu.RUnlock()
	if !had {
		t.Fatal("groupHasData not set by the primary's non-empty set")
	}
}

// The live sample is served only when it was read while the site was the
// writable one: a set a site reported as a follower lacks transactions
// the primary of that time had committed.
func TestSiteSamples_FollowerSampleIsNotServedAsActive(t *testing.T) {
	tm, _, _, _ := newSampledTopology(t)
	pollN(tm, 3)
	if _, ok := tm.ActiveSiteSample(); !ok {
		t.Fatal("no live sample of the writable site")
	}
	tm.mu.Lock()
	tm.sites[0].gtidSampledWritable = false
	tm.mu.Unlock()
	if s, ok := tm.ActiveSiteSample(); ok {
		t.Fatalf("ActiveSiteSample served a sample read while the site was not writable: %+v", s)
	}
}

// A site that is not read keeps the server_uuid status holds for it: a
// manager that started while the site was down does not blank it.
func TestMergeTopologySnapshotStatus_KeepsStoredServerUUID(t *testing.T) {
	st := v1beta1.MysqlFailoverGroupStatus{Sites: []v1beta1.SiteStatus{
		{Name: "dc1", ServerUUID: "old-1"}, {Name: "dc2", ServerUUID: "old-2"},
	}}
	snap := TopologySnapshot{ActiveSite: "dc1", Sites: []SiteSnapshot{
		{Name: "dc1", State: state.StateWritable, ServerUUID: "new-1", GtidExecuted: "u:1-5"},
		{Name: "dc2", State: state.StateUnreachable},
	}}
	if !MergeTopologySnapshotStatus(&st, snap) {
		t.Fatal("snapshot not merged")
	}
	if st.Sites[0].ServerUUID != "new-1" || st.Sites[0].GtidExecuted != "u:1-5" || st.Sites[1].ServerUUID != "old-2" || st.Sites[1].GtidExecuted != "" {
		t.Fatalf("merged sites = %+v", st.Sites)
	}
}

// serverUUIDMaxLengthFromCRD is the maxLength of status.sites[].serverUUID
// in the generated CRD (and its chart copy, which must agree).
func serverUUIDMaxLengthFromCRD(t *testing.T) int {
	t.Helper()
	got := -1
	for path, root := range apiCRDRoots(t, "shipstream.io_mysqlfailovergroups.yaml") {
		s, ok := root.at([]string{"status", "sites", "[]", "serverUUID"})
		if !ok || s.MaxLength == nil {
			t.Fatalf("%s: status.sites[].serverUUID has no maxLength", path)
		}
		if got != -1 && int(*s.MaxLength) != got {
			t.Fatalf("%s: serverUUID maxLength %d differs from the other CRD copy (%d)", path, *s.MaxLength, got)
		}
		got = int(*s.MaxLength)
	}
	return got
}
