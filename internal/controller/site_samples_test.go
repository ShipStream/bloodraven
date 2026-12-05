package controller

import (
	"context"
	"errors"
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
	block bool // block until the read's context ends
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
	block, snap, err := m.block, mysql.GTIDSnapshot{ServerUUID: m.uuid, GtidExecuted: m.gtid}, m.err
	m.smu.Unlock()
	if block {
		<-ctx.Done()
		return mysql.GTIDSnapshot{}, ctx.Err()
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

	// A failed read drops the set, which belongs to one poll, and keeps
	// the server_uuid.
	primary.set("", "", errors.New("read failed"))
	tm.RequestStatusRefresh()
	pollN(tm, 1)
	if _, ok := tm.ActiveSiteSample(); ok {
		t.Fatal("ActiveSiteSample reported a sample the latest poll did not read")
	}
	snap, _ = last()
	sites = mergedSites(t, snap)
	if sites[0].GtidExecuted != "" || sites[0].ServerUUID != "aaaaaaaa-0000-0000-0000-000000000001" {
		t.Fatalf("after a failed read: gtidExecuted %q serverUUID %q", sites[0].GtidExecuted, sites[0].ServerUUID)
	}
}

// A sample read that stalls holds one poll for siteSampleWait, and the
// site is not read again, nor waited for, until that read returns.
func TestSiteSamples_StalledReadIsWaitedForOnce(t *testing.T) {
	tm, primary, _, _ := newSampledTopology(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tm.Poll(ctx)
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
	if _, ok := tm.ActiveSiteSample(); ok {
		t.Fatal("ActiveSiteSample reported a sample the latest poll did not read")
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
