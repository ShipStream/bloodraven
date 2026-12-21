package component

// Archive writers across failover and failback (#206, §3.5-§3.7, §9.2):
// real BinlogArchivers for two sites share one PVC archive, each over a
// simulated mysqld (role, GTID state, binlog files on disk). The tests
// assert what the planner consumes (one descriptor, the promotion records
// of every writable episode, the file layout: mixed files, nothing rotated
// at demotion, the reclone tail gap), and for the failback, reclone and
// lossy layouts plan restores from the writers' own manifests and bytes
// (review F097), so archiver output and planner assumptions cannot drift
// apart behind hand-built planner fixtures.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/backupmeta"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
	"github.com/shipstream/bloodraven/internal/pitrplan"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/sidecar/binlogenctest"
	"github.com/shipstream/bloodraven/internal/sidecar/binlogtest"
)

const (
	writerUUIDA = "aaaaaaaa-0000-4000-8000-00000000000a"
	writerUUIDB = "bbbbbbbb-0000-4000-8000-00000000000b"
	writerGroup = "00000000-0000-4000-8000-000000000206"
)

var writerClock = time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)

// simServer is one site's mysqld as the archiver sees it: role, identity,
// gtid_executed, the D-34 settings and the binlog files in its datadir.
type simServer struct {
	t   *testing.T
	dir string

	mu        sync.Mutex
	uuid      string
	serverID  uint32
	readOnly  bool
	executed  internalmysql.GTIDSet
	violation pitrarchive.HistoryViolation
	detail    string
	files     []binlogtest.File // the last one is active
	first     int               // number of files[0]
	// written counts the sealed files already on disk: like mysqld, the
	// simulation writes a sealed file once and never touches it again.
	written int
	// instance numbers the sidecar processes started on this server;
	// served is every role probe answered, in the order they read.
	instance int
	served   []servedProbe
}

// servedProbe is one role probe answer of a simServer and the sidecar
// process it went to.
type servedProbe struct {
	instance     int
	readOnly     bool
	gtidExecuted string
}

func newSimServer(t *testing.T, uuid string, serverID uint32, readOnly bool) *simServer {
	s := &simServer{t: t, dir: t.TempDir(), uuid: uuid, serverID: serverID, readOnly: readOnly, executed: internalmysql.GTIDSet{}, first: 1}
	s.files = []binlogtest.File{{ServerID: serverID, Created: writerClock}}
	s.writeLocked()
	return s
}

func (s *simServer) IsReadOnly(context.Context) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readOnly, nil
}

func (s *simServer) ProbeRole(context.Context) (sidecar.RoleObservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obs := sidecar.RoleObservation{ReadOnly: s.readOnly, ServerUUID: s.uuid, ServerID: s.serverID, GTIDExecuted: s.executed.String()}
	s.served = append(s.served, servedProbe{instance: s.instance, readOnly: obs.ReadOnly, gtidExecuted: obs.GTIDExecuted})
	return obs, nil
}

// sidecarStarted notes that a new sidecar process probes this server.
func (s *simServer) sidecarStarted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.instance++
}

// servedReadOnlyBefore returns the gtid_executed of the read-only answer
// that a sidecar process got directly before a writable answer of
// gtidExecuted: what a promotion record opened by that writable answer
// holds as its read-only observation, since a sidecar is fed its probes in
// the order they read. ok is false when no such pair exists or the pairs
// disagree.
func (s *simServer) servedReadOnlyBefore(gtidExecuted string) (pitrplan.Set, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var found pitrplan.Set
	ok := false
	for i := 1; i < len(s.served); i++ {
		prev, cur := s.served[i-1], s.served[i]
		if cur.readOnly || cur.gtidExecuted != gtidExecuted || !prev.readOnly || prev.instance != cur.instance {
			continue
		}
		set := pitrplan.MustParseSet(prev.gtidExecuted)
		if ok && !found.Equal(set) {
			return nil, false
		}
		found, ok = set, true
	}
	return found, ok
}

// sidecarInstance is the sidecar process now probing this server.
func (s *simServer) sidecarInstance() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.instance
}

// servedCount is how many role probes this server has answered: a mark
// for servedSince.
func (s *simServer) servedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.served)
}

// servedSince reports whether a probe answered at or after mark satisfies
// pred.
func (s *simServer) servedSince(mark int, pred func(servedProbe) bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.served[min(mark, len(s.served)):] {
		if pred(p) {
			return true
		}
	}
	return false
}

func (s *simServer) HistoryIntegrityViolation(context.Context) (pitrarchive.HistoryViolation, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.violation, s.detail, nil
}

func (s *simServer) setReadOnly(ro bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readOnly = ro
}

func (s *simServer) setViolation(v pitrarchive.HistoryViolation, detail string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.violation, s.detail = v, detail
}

// apply writes transactions to the active binlog and gtid_executed: a
// commit on the origin, or the relayed copy on a replica.
func (s *simServer) apply(txns ...binlogtest.Txn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applyLocked(txns)
	s.writeLocked()
}

// rotate seals the active binlog (FLUSH BINARY LOGS).
func (s *simServer) rotate() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rotateLocked()
	s.writeLocked()
}

func (s *simServer) rotateLocked() {
	s.files = append(s.files, binlogtest.File{ServerID: s.serverID, Created: writerClock, Previous: s.executed.String()})
}

func (s *simServer) applyLocked(txns []binlogtest.Txn) {
	active := &s.files[len(s.files)-1]
	for _, txn := range txns {
		active.Txns = append(active.Txns, txn)
		set, err := internalmysql.ParseGTIDSet(fmt.Sprintf("%s:%d", txn.SID, txn.GNO))
		if err != nil {
			s.t.Fatal(err)
		}
		s.executed = sidecar.UnionBinlogGTIDs(s.executed, set)
	}
}

// promote is a promotion as the server executes it, in one step that no
// role probe can split: the last copies of its relay log (drained), the
// operator's FLUSH BINARY LOGS when rotate (#229), read_only=OFF, and then
// whatever the server executes before its sidecar's next probe: early
// returns those transactions (its first own commits, copies a still-running
// applier adds), stamped on the wall clock while the server is locked, so
// they commit after every read-only probe and before the first writable
// one. With rotate the new file's Previous_gtids are the promotion GTID
// set. The promotion record of the episode then already holds early: the
// lag window (#269).
func (s *simServer) promote(rotate bool, drained []binlogtest.Txn, early func() []binlogtest.Txn) []binlogtest.Txn {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applyLocked(drained)
	if rotate {
		s.rotateLocked()
	}
	s.readOnly = false
	var txns []binlogtest.Txn
	if early != nil {
		txns = early()
		s.applyLocked(txns)
	}
	s.writeLocked()
	return txns
}

// tailOwn is how many transactions at the end of the active binlog the
// server committed itself: what a crash can lose (crash).
func (s *simServer) tailOwn() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	active := s.files[len(s.files)-1].Txns
	n := 0
	for n < len(active) && active[len(active)-1-n].SID == s.uuid && active[len(active)-1-n].ServerID == s.serverID {
		n++
	}
	return n
}

// crash is a crash that loses the last lose transactions of the active
// binlog (an unsynced tail, sync_binlog != 1), followed by the restart: the
// server comes back read-only without them, in one step that no role probe
// can split, so its sidecar never observes the lost transactions
// read-only. Sealed files are untouched.
func (s *simServer) crash(lose int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	active := &s.files[len(s.files)-1]
	if lose > len(active.Txns) {
		s.t.Fatalf("crash loses %d transactions, the active binlog holds %d", lose, len(active.Txns))
	}
	for _, txn := range active.Txns[len(active.Txns)-lose:] {
		lost, err := internalmysql.ParseGTIDSet(fmt.Sprintf("%s:%d", txn.SID, txn.GNO))
		if err != nil {
			s.t.Fatal(err)
		}
		s.executed = s.executed.Subtract(lost)
	}
	active.Txns = active.Txns[:len(active.Txns)-lose]
	s.readOnly = true
	s.writeLocked()
}

// nowTxns are origin uuid's transactions from..to committed now, 10 µs
// apart; it returns once the last has committed. Call it where the commits
// happen (simServer.promote's early).
func nowTxns(uuid string, serverID uint32, from, to int64) []binlogtest.Txn {
	start := time.Now().UTC().Truncate(time.Microsecond)
	var out []binlogtest.Txn
	for gno := from; gno <= to; gno++ {
		out = append(out, binlogtest.Txn{SID: uuid, GNO: gno, ServerID: serverID, Commit: start.Add(time.Duration(gno-from) * 10 * time.Microsecond)})
	}
	time.Sleep(time.Until(out[len(out)-1].Commit.Add(time.Microsecond)))
	return out
}

// reclone replaces the datadir with a clone of donor: every local binlog is
// gone, gtid_executed is the donor's, and server_uuid is kept (F25).
func (s *simServer) reclone(donor *simServer) { s.recloneAs(donor, "") }

// recloneAs is reclone by an operator that rotates the recipient's
// server_uuid (the mysql launcher), or keeps it for "": the clone's data
// and the new identity appear together, as on a server that restarts into
// its clone. An archiver that probed between the two would see the cloned
// data under the old server_uuid, an incarnation no real server has, and
// record it.
func (s *simServer) recloneAs(donor *simServer, uuid string) {
	donor.mu.Lock()
	executed := sidecar.UnionBinlogGTIDs(donor.executed)
	donor.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if uuid != "" {
		s.uuid = uuid
	}
	entries, _ := os.ReadDir(s.dir)
	for _, e := range entries {
		_ = os.Remove(filepath.Join(s.dir, e.Name()))
	}
	s.executed = executed
	s.files = []binlogtest.File{{ServerID: s.serverID, Created: writerClock, Previous: executed.String()}}
	s.first, s.written = 1, 0
	s.writeLocked()
}

func (s *simServer) writeLocked() {
	var index []string
	for i, f := range s.files {
		name := fmt.Sprintf("mysql-bin.%06d", s.first+i)
		index = append(index, name)
		if i >= s.written {
			writeAtomic(s.t, filepath.Join(s.dir, name), binlogenctest.Local(s.dir, f.MustBytes()))
		}
	}
	s.written = len(s.files) - 1
	writeAtomic(s.t, filepath.Join(s.dir, "mysql-bin.index"), []byte(strings.Join(index, "\n")+"\n"))
}

func writeAtomic(t *testing.T, path string, data []byte) {
	tmp := path + ".writing"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

// txns are n transactions of origin uuid from gno, one second apart.
func txns(uuid string, serverID uint32, from, to int64, start time.Time) []binlogtest.Txn {
	var out []binlogtest.Txn
	for gno := from; gno <= to; gno++ {
		out = append(out, binlogtest.Txn{SID: uuid, GNO: gno, ServerID: serverID, Commit: start.Add(time.Duration(gno) * time.Second)})
	}
	return out
}

// liveTxns are origin uuid's transactions from..to on the wall clock, 1 ms
// apart from 2 ms after the call, which returns once the last has
// committed. The archivers stamp promotion records with the wall clock, so
// a test that plans needs its commits on the same timeline: after the
// record that precedes them and before the next.
func liveTxns(uuid string, serverID uint32, from, to int64) []binlogtest.Txn {
	start := time.Now().UTC().Truncate(time.Microsecond).Add(2 * time.Millisecond)
	var out []binlogtest.Txn
	for gno := from; gno <= to; gno++ {
		out = append(out, binlogtest.Txn{SID: uuid, GNO: gno, ServerID: serverID, Commit: start.Add(time.Duration(gno-from) * time.Millisecond)})
	}
	time.Sleep(time.Until(out[len(out)-1].Commit.Add(time.Millisecond)))
	return out
}

// before is the target 1 µs before txn committed: txn is its witness.
func before(txn binlogtest.Txn) time.Time { return txn.Commit.Add(-time.Microsecond) }

// writerDelta is δ for the plans of these tests: every simulated server
// shares the test's clock.
const writerDelta = time.Millisecond

// writerDump is dump.json of a consistent dump of site's server holding
// executed, finished now. It returns once the wall clock is past both
// dump-end bounds the planner enforces (ceil(End) and serverClock.end +
// 1 s), so a later commit is an admissible target.
func writerDump(t *testing.T, site string, serverID uint32, executed string) backupmeta.DumpMeta {
	t.Helper()
	end := time.Now().UTC().Truncate(time.Microsecond)
	meta := backupmeta.NewMicroTime(end)
	d := backupmeta.DumpMeta{Version: 1, GTIDExecuted: planSet(t, executed).String(), End: meta,
		ServerClock: backupmeta.ServerClock{Start: meta, End: meta}, Stamp: backupmeta.Stamp{Site: site, ServerID: serverID, CreatedAt: meta}}
	time.Sleep(time.Until(end.Add(time.Second + 10*time.Millisecond)))
	return d
}

func planSet(t *testing.T, s string) pitrplan.Set {
	t.Helper()
	set, err := pitrplan.ParseSet(s)
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// plan runs the planner over the archive as pitr-download would: every
// site's manifest through PlanSite, every row read from the store,
// indexed and authenticated against its content ID. T zero is latest mode.
func (w *writerArchive) plan(dump backupmeta.DumpMeta, T time.Time, exclude string) (*pitrplan.Plan, error) {
	w.t.Helper()
	return w.planEdited(dump, T, exclude, nil)
}

// planEdited is plan over the archive after edit changed what the planner
// reads from the manifests (nil: nothing).
func (w *writerArchive) planEdited(dump backupmeta.DumpMeta, T time.Time, exclude string, edit func(*pitrplan.Archive)) (*pitrplan.Plan, error) {
	w.t.Helper()
	keys, err := w.store.List(context.Background(), "binlogs/")
	if err != nil {
		w.t.Fatal(err)
	}
	var arch pitrplan.Archive
	for _, key := range keys {
		if site := sidecar.SiteFromManifestKey(key); site != "" {
			sm, err := sidecar.PlanSite(w.manifest(site))
			if err != nil {
				w.t.Fatal(err)
			}
			arch.Sites = append(arch.Sites, sm)
		}
	}
	if edit != nil {
		edit(&arch)
	}
	budget := pitrplan.NewBudget(64 << 20)
	fetch := pitrplan.FetchFunc(func(ctx context.Context, ref pitrplan.RowRef) (*pitrplan.FileIndex, error) {
		key, err := sidecar.ArchiveEntryKey("binlogs", ref.Site, sidecar.ManifestEntry{Name: ref.Name, ID: ref.ID})
		if err != nil {
			return nil, err
		}
		b, ok, err := w.store.Get(ctx, key)
		if err != nil || !ok {
			return nil, fmt.Errorf("get %s: %v %v", key, ok, err)
		}
		idx, err := sidecar.InspectTransactions(bytes.NewReader(b), sidecar.TxIndexOptions{Label: ref.Site + "/" + ref.Name, Budget: budget})
		if err != nil {
			return nil, err
		}
		if !sidecar.MatchesBinlogDigest(w.store, ref.ID, idx.Digest) {
			return nil, &pitrplan.Refusal{Token: pitrarchive.TokenArchiveObjectInvalid, Message: "digest mismatch"}
		}
		return idx, nil
	})
	mode := pitrplan.ModeTimestamp
	if T.IsZero() {
		mode = pitrplan.ModeLatest
	}
	return pitrplan.Run(context.Background(), pitrplan.Request{Mode: mode, Stop: T, Exclude: planSet(w.t, exclude), Delta: writerDelta,
		Dump: dump, Budget: budget}, arch, fetch)
}

// assertPlan checks a successful plan's lineage Λ, its witness and how Λ
// was established, and that its segments replay exactly Λ ∖ B ∖ X.
func assertPlan(t *testing.T, what string, plan *pitrplan.Plan, err error, lineage, witness string, truth pitrplan.GroundTruth) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if want := planSet(t, lineage); !plan.Lineage.Equal(want) {
		t.Fatalf("%s: lineage %s, want %s", what, plan.Lineage, want)
	}
	if witness != "" && (plan.Witness == nil || plan.Witness.GTID.String() != witness || plan.Witness.GroundTruth != truth) {
		t.Fatalf("%s: witness %+v, want %s (%s)", what, plan.Witness, witness, truth)
	}
	replayed := pitrplan.Set{}
	for _, seg := range plan.Segments {
		if seg.File < 0 || seg.File >= len(plan.Files) || seg.GTIDs.Overlaps(replayed) {
			t.Fatalf("%s: segment %+v of %d files", what, seg, len(plan.Files))
		}
		replayed = replayed.Union(seg.GTIDs)
	}
	if want := plan.Lineage.Subtract(plan.Baseline).Subtract(plan.Excluded); !replayed.Equal(want) || !plan.Replay.Equal(want) {
		t.Fatalf("%s: segments replay %s (plan %s), want %s", what, replayed, plan.Replay, want)
	}
}

// assertRefusal checks err is a planner refusal with token.
func assertRefusal(t *testing.T, what string, err error, token pitrarchive.Token) *pitrplan.Refusal {
	t.Helper()
	ref, ok := pitrplan.RefusalOf(err)
	if !ok || ref.Token != token {
		t.Fatalf("%s: %v, want %s", what, err, token)
	}
	return ref
}

// writerArchive is one shared archive and its sites.
type writerArchive struct {
	t     *testing.T
	ctx   context.Context
	root  string
	store sidecar.ArchiveStore
	dest  pitrarchive.Destination
	wg    sync.WaitGroup
	// confirmDelay, when set, is the archivers' promotion-record
	// confirmation delay (default: the production 2δ, 10 s).
	confirmDelay time.Duration
}

func newWriterArchive(t *testing.T) *writerArchive {
	ctx, cancel := context.WithCancel(context.Background())
	root := t.TempDir()
	store, err := sidecar.NewArchiveStore(ctx, &sidecar.PITRConfig{StorageType: "PVC", ManifestPrefix: "binlogs",
		PVC: &sidecar.PITRPVCConfig{MountPath: root, MountVerifier: sidecar.TempDirMountVerifierForTest}})
	if err != nil {
		t.Fatal(err)
	}
	dest, err := pitrarchive.NewPVCDestination("ns", "archive", "")
	if err != nil {
		t.Fatal(err)
	}
	w := &writerArchive{t: t, ctx: ctx, root: root, store: store, dest: dest}
	t.Cleanup(func() { cancel(); w.wg.Wait() })
	return w
}

func (w *writerArchive) identity(uid string, dest pitrarchive.Destination) sidecar.ArchiveIdentity {
	return sidecar.ArchiveIdentity{
		Source:      pitrarchive.Source{Namespace: "ns", Name: "orders", UID: types.UID(uid)},
		Destination: dest,
		Encryption:  pitrarchive.EncryptionIdentity{Mode: pitrarchive.EncryptionNone},
	}
}

// start runs a real archiver for site over srv until the test ends.
func (w *writerArchive) start(site string, srv *simServer, store sidecar.ArchiveStore, identity sidecar.ArchiveIdentity) *sidecar.BinlogArchiver {
	cfg := &sidecar.PITRConfig{
		BinlogDir: srv.dir, KeyringFile: binlogenctest.KeyringFile(srv.dir), BinlogIndex: "mysql-bin.index", ManifestPrefix: "binlogs",
		PollInterval: 10 * time.Millisecond, RoleProbeInterval: 10 * time.Millisecond, Archive: identity,
		PromotionConfirmDelay: w.confirmDelay,
	}
	srv.sidecarStarted()
	a := sidecar.NewBinlogArchiver(cfg, site, srv, store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	w.wg.Add(1)
	go func() { defer w.wg.Done(); a.Run(w.ctx) }()
	return a
}

func (w *writerArchive) manifest(site string) *sidecar.Manifest {
	m, err := sidecar.LoadManifest(context.Background(), w.store, "binlogs", site)
	if err != nil {
		w.t.Fatalf("load manifest %s: %v", site, err)
	}
	return m
}

func (w *writerArchive) eventually(what string, cond func() bool) {
	w.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			w.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (w *writerArchive) waitRecords(site string, n int) {
	w.t.Helper()
	w.eventually(fmt.Sprintf("%d promotion records for %s", n, site), func() bool { return len(w.manifest(site).Promotions) >= n })
}

// waitDemoted waits for a site's archiver to observe read-only, which ends
// its writable episode.
func (w *writerArchive) waitDemoted(a *sidecar.BinlogArchiver) {
	w.t.Helper()
	w.eventually("demotion observed", func() bool { return a.Snapshot(context.Background()).PromotionRecordedAt.IsZero() })
}

// waitServed waits until srv answered, at or after mark, a role probe that
// satisfies pred. An archiver feeds its probes one at a time in the order
// they read (the probe slot), so every state the server changes to after
// this returns is fed after that answer.
func (w *writerArchive) waitServed(srv *simServer, mark int, what string, pred func(servedProbe) bool) {
	w.t.Helper()
	w.eventually(what, func() bool { return srv.servedSince(mark, pred) })
}

func (w *writerArchive) descriptor() *pitrarchive.Descriptor {
	w.t.Helper()
	b, ok, err := w.store.Get(context.Background(), pitrarchive.DescriptorKey("binlogs"))
	if err != nil || !ok {
		w.t.Fatalf("descriptor: %v %v", ok, err)
	}
	d, err := pitrarchive.ParseDescriptor(b)
	if err != nil {
		w.t.Fatal(err)
	}
	return d
}

// assertOneDescriptor checks the prefix holds one descriptor, no probe
// leftovers, and that every manifest carries its archive ID.
func (w *writerArchive) assertOneDescriptor() *pitrarchive.Descriptor {
	w.t.Helper()
	keys, err := w.store.List(context.Background(), "binlogs/")
	if err != nil {
		w.t.Fatal(err)
	}
	descriptors := 0
	for _, key := range keys {
		if strings.HasSuffix(key, "/archive.json") {
			descriptors++
		}
		if strings.Contains(key, pitrarchive.CASProbeKeyPrefix) {
			w.t.Fatalf("probe key %s left behind", key)
		}
	}
	if descriptors != 1 {
		w.t.Fatalf("%d descriptors under the prefix: %v", descriptors, keys)
	}
	d := w.descriptor()
	for _, key := range keys {
		if site := sidecar.SiteFromManifestKey(key); site != "" {
			if m := w.manifest(site); m.ArchiveID != d.ArchiveID {
				w.t.Fatalf("manifest %s has archive %q, descriptor %q", site, m.ArchiveID, d.ArchiveID)
			}
		}
	}
	return d
}

func gtidSet(t *testing.T, s string) string {
	t.Helper()
	set, err := internalmysql.ParseGTIDSet(s)
	if err != nil {
		t.Fatal(err)
	}
	return set.String()
}

func assertRecord(t *testing.T, got sidecar.PromotionRecord, uuid string, serverID uint32, executed string) {
	t.Helper()
	if got.ServerUUID != uuid || got.ServerID != serverID || got.GTIDExecuted != gtidSet(t, executed) || got.ObservedAt.IsZero() ||
		got.ObservedAt.Location() != time.UTC || got.ObservedAt.Nanosecond()%1000 != 0 {
		t.Fatalf("record = %+v, want %s/%d with %q at a µs UTC instant", got, uuid, serverID, executed)
	}
}

// waitTailDrained waits for a site's archiver to report what the operator
// waits for after its FLUSH BINARY LOGS: a scan that saw the rotation
// (active is the new active binlog) and found nothing left to archive.
func (w *writerArchive) waitTailDrained(a *sidecar.BinlogArchiver, active string) sidecar.Status {
	w.t.Helper()
	var st sidecar.Status
	w.eventually("a drained tail with active binlog "+active, func() bool {
		st = a.Snapshot(context.Background())
		return st.Tail != nil && st.Tail.ActiveFile == active && st.Tail.State == internalmysql.ArchiverTailDrained
	})
	if st.Tail.PendingFiles != 0 || st.BacklogFiles != 0 || st.LastError != "" {
		w.t.Fatalf("drained tail of %s: %+v (tail %+v)", st.Site, st, st.Tail)
	}
	return st
}

// Example 3 layout: A→B→A without reclone, a short B era with no B rotation.
// Each site keeps one mixed file; only a's flush after failback uploads it.
func TestArchiveWritersFailbackWithoutReclone(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	srvB := newSimServer(t, writerUUIDB, 102, true)
	id := w.identity(writerGroup, w.dest)
	a := w.start("a", srvA, w.store, id)
	b := w.start("b", srvB, w.store, id)

	w.waitRecords("a", 1)
	era1 := liveTxns(writerUUIDA, 101, 1, 5)
	srvA.apply(era1...)
	srvB.apply(era1...)
	dump := writerDump(t, "a", 101, writerUUIDA+":1-5")
	era1b := liveTxns(writerUUIDA, 101, 6, 10)
	srvA.apply(era1b...)
	srvB.apply(era1b...)
	era1 = append(era1, era1b...)

	// Planned failover to b: no rotation at demotion.
	srvA.setReadOnly(true)
	w.waitDemoted(a)
	srvB.setReadOnly(false)
	w.waitRecords("b", 1)
	era2 := liveTxns(writerUUIDB, 102, 1, 3)
	srvB.apply(era2...)
	srvA.apply(era2...)

	// Failback to a, then a's flush seals its mixed file.
	srvB.setReadOnly(true)
	w.waitDemoted(b)
	srvA.setReadOnly(false)
	w.waitRecords("a", 2)
	era3 := liveTxns(writerUUIDA, 101, 11, 15)
	srvA.apply(era3...)
	srvA.rotate()
	w.eventually("a's mixed file archived", func() bool { return len(w.manifest("a").Files) == 1 })

	d := w.assertOneDescriptor()
	if d.Source.UID != writerGroup || !pitrarchive.IsDerivedArchiveID(d.ArchiveID, writerGroup, w.dest) || d.CreatedBy != "a" {
		t.Fatalf("descriptor = %+v", d)
	}
	ma, mb := w.manifest("a"), w.manifest("b")
	if len(ma.Promotions) != 2 || len(mb.Promotions) != 1 {
		t.Fatalf("records: a %+v, b %+v", ma.Promotions, mb.Promotions)
	}
	assertRecord(t, ma.Promotions[0], writerUUIDA, 101, "")
	assertRecord(t, mb.Promotions[0], writerUUIDB, 102, writerUUIDA+":1-10")
	assertRecord(t, ma.Promotions[1], writerUUIDA, 101, writerUUIDA+":1-10,"+writerUUIDB+":1-3")
	if !mb.Promotions[0].ObservedAt.After(ma.Promotions[0].ObservedAt) || !ma.Promotions[1].ObservedAt.After(mb.Promotions[0].ObservedAt) {
		t.Fatal("records are not in episode order")
	}
	if len(mb.Files) != 0 {
		t.Fatalf("b's era never rotated, yet b archived %+v", mb.Files)
	}
	row := ma.Files[0]
	c := row.GTIDCoverage
	if row.Name != "mysql-bin.000001" || row.PreviousGTIDs != "" || c == nil || !c.Complete ||
		c.GTIDs != gtidSet(t, writerUUIDA+":1-15,"+writerUUIDB+":1-3") || c.EmptyGTIDs != "" {
		t.Fatalf("mixed file row = %+v (coverage %+v)", row, c)
	}
	if c.OriginalCommitMin != era1[0].Commit.UnixMicro() || c.OriginalCommitMax != era3[len(era3)-1].Commit.UnixMicro() {
		t.Fatalf("commit hints %d..%d", c.OriginalCommitMin, c.OriginalCommitMax)
	}
	key, err := sidecar.ArchiveEntryKey("binlogs", "a", row)
	if err != nil || !strings.HasPrefix(key, "binlogs/a/mysql-bin.000001.") {
		t.Fatalf("object key %q: %v", key, err)
	}
	if _, ok, err := w.store.Get(context.Background(), key); err != nil || !ok {
		t.Fatalf("archived object missing: %v %v", ok, err)
	}
	for _, s := range []*sidecar.BinlogArchiver{a, b} {
		st := s.Snapshot(context.Background())
		if st.Archive == nil || st.Archive.State != pitrarchive.StateVerified || st.Archive.ArchiveID != d.ArchiveID {
			t.Fatalf("%s archive status %+v", st.Site, st.Archive)
		}
	}

	// Example 3 (i)-(iii), planned from the writers' manifests and bytes.
	A, B := writerUUIDA, writerUUIDB
	plan, err := w.plan(dump, before(era1[7]), "")
	assertPlan(t, "(i) inside a's first era", plan, err, A+":1-7", A+":8", pitrplan.GroundTruthOrigin)
	plan, err = w.plan(dump, before(era2[1]), "")
	assertPlan(t, "(ii) inside b's era, a replica copy only", plan, err, A+":1-10,"+B+":1", B+":2", pitrplan.GroundTruthAnchored)
	if got := plan.Witness.AnchorRecords; len(got) != 1 || got[0] != "b#0" {
		t.Fatalf("(ii) anchored by %v, want b's record b#0", got)
	}
	plan, err = w.plan(dump, before(era3[1]), "")
	assertPlan(t, "(iii) after the failback", plan, err, A+":1-11,"+B+":1-3", A+":12", pitrplan.GroundTruthOrigin)
}

// Example 4 layout (variant 4g): a1 is archived, then a is recloned from b
// during b's era, which never rotated. a's unarchived mixed file is gone
// (the tail gap, FU-1); after failback a's renumbered binlog a′1 reuses
// a1's name and starts from the clone's state.
func TestArchiveWritersFailbackWithReclone(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	srvB := newSimServer(t, writerUUIDB, 102, true)
	id := w.identity(writerGroup, w.dest)
	a := w.start("a", srvA, w.store, id)
	b := w.start("b", srvB, w.store, id)

	w.waitRecords("a", 1)
	era1 := liveTxns(writerUUIDA, 101, 1, 5)
	srvA.apply(era1...)
	srvB.apply(era1...)
	early := writerDump(t, "a", 101, writerUUIDA+":1-5")
	srvA.rotate()
	w.eventually("a1 archived", func() bool { return len(w.manifest("a").Files) == 1 })
	era1 = liveTxns(writerUUIDA, 101, 6, 10)
	srvA.apply(era1...)
	srvB.apply(era1...)
	srvA.setReadOnly(true)
	w.waitDemoted(a)
	srvB.setReadOnly(false)
	w.waitRecords("b", 1)
	srvB.apply(liveTxns(writerUUIDB, 102, 1, 3)...)

	srvA.reclone(srvB)
	srvB.setReadOnly(true)
	w.waitDemoted(b)
	srvA.setReadOnly(false)
	w.waitRecords("a", 2)
	late := writerDump(t, "a", 101, writerUUIDA+":1-10,"+writerUUIDB+":1-3")
	era3 := liveTxns(writerUUIDA, 101, 11, 15)
	srvA.apply(era3...)
	srvA.rotate()
	w.eventually("a's post-clone file archived", func() bool { return len(w.manifest("a").Files) == 2 })

	w.assertOneDescriptor()
	ma, mb := w.manifest("a"), w.manifest("b")
	assertRecord(t, ma.Promotions[1], writerUUIDA, 101, writerUUIDA+":1-10,"+writerUUIDB+":1-3")
	if len(mb.Files) != 0 || len(mb.Promotions) != 1 {
		t.Fatalf("b manifest %+v", mb)
	}
	// a′1 reuses a1's binlog name with a new ID.
	a1, row := ma.Files[0], ma.Files[1]
	if a1.PreviousGTIDs != "" {
		a1, row = row, a1
	}
	if a1.Name != "mysql-bin.000001" || a1.GTIDCoverage.GTIDs != gtidSet(t, writerUUIDA+":1-5") || a1.ID == row.ID {
		t.Fatalf("a1 row = %+v (coverage %+v)", a1, a1.GTIDCoverage)
	}
	if row.Name != "mysql-bin.000001" || row.PreviousGTIDs != gtidSet(t, writerUUIDA+":1-10,"+writerUUIDB+":1-3") ||
		row.GTIDCoverage.GTIDs != gtidSet(t, writerUUIDA+":11-15") {
		t.Fatalf("post-clone row = %+v (coverage %+v)", row, row.GTIDCoverage)
	}
	if ma.Epoch != nil && ma.Epoch.ResetReason != "" {
		t.Fatalf("a reclone without reissue set a reset guard: %+v", ma.Epoch)
	}

	// Variant 4g, planned from the writers' manifests and bytes: no archived
	// bytes hold A:6-10 or B:1-3, so a backup from before them refuses
	// PITRArchiveGap; a backup taken after the reclone covers a's new era.
	A, B := writerUUIDA, writerUUIDB
	_, err := w.plan(early, before(era3[1]), "")
	ref := assertRefusal(t, "early backup across the unarchived tail", err, pitrarchive.TokenArchiveGap)
	if !strings.Contains(ref.Message, A+":6-10") || !strings.Contains(ref.Message, B+":1-3") {
		t.Fatalf("gap refusal does not name the unarchived tail: %s", ref.Message)
	}
	plan, err := w.plan(late, before(era3[1]), "")
	assertPlan(t, "backup after the reclone", plan, err, A+":1-11,"+B+":1-3", A+":12", pitrplan.GroundTruthOrigin)
}

// Example 5 layout: a lossy failover. a archived A:1-11 and committed A:12;
// b was promoted holding only A:1-10. b's record proves what it lacked.
func TestArchiveWritersLossyFailover(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	srvB := newSimServer(t, writerUUIDB, 102, true)
	id := w.identity(writerGroup, w.dest)
	w.start("a", srvA, w.store, id)
	w.start("b", srvB, w.store, id)

	w.waitRecords("a", 1)
	era1 := liveTxns(writerUUIDA, 101, 1, 5)
	srvA.apply(era1...)
	srvB.apply(era1...)
	beta1 := writerDump(t, "a", 101, writerUUIDA+":1-5")
	era1 = append(era1, liveTxns(writerUUIDA, 101, 6, 11)...)
	srvA.apply(era1[5:]...)
	srvB.apply(era1[5:10]...)
	srvA.rotate()
	w.eventually("a's file archived", func() bool { return len(w.manifest("a").Files) == 1 })
	srvA.apply(liveTxns(writerUUIDA, 101, 12, 12)...)

	// a dies; b is promoted without A:11-12.
	srvA.setReadOnly(true)
	srvB.setReadOnly(false)
	w.waitRecords("b", 1)

	// Latest mode before b archives anything, Example 8 (c): a's file is
	// the only head, and b's real record is the loss evidence for A:11
	// (review F228): refused until X holds exactly the lost A:11.
	A, B := writerUUIDA, writerUUIDB
	plan, err := w.plan(beta1, time.Time{}, "")
	assertRefusal(t, "latest, a's head only", err, pitrarchive.TokenArchiveDivergentHistory)
	if plan == nil || !plan.Lost.Equal(planSet(t, A+":11")) || !plan.Divergent.Equal(planSet(t, A+":11")) {
		t.Fatalf("latest loss refusal reports %+v, want lost and divergent %s:11", plan, A)
	}
	plan, err = w.plan(beta1, time.Time{}, A+":11")
	assertPlan(t, "latest, a's head excluding the lost A:11", plan, err, A+":1-11", "", "")
	if plan.Outcome != pitrplan.OutcomeArchiveHead || !plan.Lost.Equal(planSet(t, A+":11")) {
		t.Fatalf("latest, a's head: outcome %s, lost %s", plan.Outcome, plan.Lost)
	}

	era2 := liveTxns(writerUUIDB, 102, 1, 1)
	srvB.apply(era2...)
	beta2 := writerDump(t, "b", 102, writerUUIDA+":1-10,"+writerUUIDB+":1")
	era2 = append(era2, liveTxns(writerUUIDB, 102, 2, 3)...)
	srvB.apply(era2[1:]...)
	srvB.rotate()
	w.eventually("b's file archived", func() bool { return len(w.manifest("b").Files) == 1 })

	w.assertOneDescriptor()
	ma, mb := w.manifest("a"), w.manifest("b")
	assertRecord(t, mb.Promotions[0], writerUUIDB, 102, writerUUIDA+":1-10")
	if got := ma.Files[0].GTIDCoverage.GTIDs; got != gtidSet(t, writerUUIDA+":1-11") {
		t.Fatalf("a archived %s", got)
	}
	if got := mb.Files[0].GTIDCoverage.GTIDs; got != gtidSet(t, writerUUIDA+":1-10,"+writerUUIDB+":1-3") {
		t.Fatalf("b archived %s", got)
	}

	// Example 5 with both backups, planned from the writers' manifests and
	// bytes. A:11 is archived (a origin) and lost at b's promotion.
	plan, err = w.plan(beta1, before(era1[10]), "")
	assertPlan(t, "(ii) β1 inside the later-lost tail", plan, err, A+":1-10", A+":11", pitrplan.GroundTruthOrigin)
	plan, err = w.plan(beta1, before(era2[1]), "")
	assertRefusal(t, "(iv) β1 in b's era", err, pitrarchive.TokenArchiveDivergentHistory)
	if plan == nil || !plan.Divergent.Equal(planSet(t, A+":11")) {
		t.Fatalf("(iv) divergent set %+v, want %s:11", plan, A)
	}
	plan, err = w.plan(beta1, before(era2[1]), A+":11")
	assertPlan(t, "(iv) β1 in b's era, excluding the lost A:11", plan, err, A+":1-10,"+B+":1", B+":2", pitrplan.GroundTruthOrigin)
	plan, err = w.plan(beta2, before(era2[2]), "")
	assertPlan(t, "(v) β2 after the loss needs no exclusion", plan, err, A+":1-10,"+B+":1-2", B+":3", pitrplan.GroundTruthOrigin)
	if !plan.Divergent.IsEmpty() {
		t.Fatalf("(v) divergent %s", plan.Divergent)
	}
	_, err = w.plan(beta2, before(era1[4]), "")
	assertRefusal(t, "(vi) β2 before its dump", err, pitrarchive.TokenBackupAfterTarget)

	// Latest mode (Example 8 (d)), the loss evidence from b's real record
	// (review F228): refused until X holds exactly the lost A:11, then b's
	// head with A:11 reported as lost.
	// Latest mode, Example 8 (d): heads a's file and b's file.
	_, err = w.plan(beta1, time.Time{}, "")
	assertRefusal(t, "latest with both heads archived", err, pitrarchive.TokenArchiveSplitBrain)
	plan, err = w.plan(beta1, time.Time{}, A+":11")
	assertPlan(t, "latest excluding the lost A:11", plan, err, A+":1-10,"+B+":1-3", "", "")
	if !plan.Lost.IsEmpty() {
		t.Fatalf("latest on b's head reports loss evidence %s", plan.Lost)
	}
}

// Writers that do not own the descriptor refuse and write nothing:
// another group (Foreign) and the same group at a copied destination (Copy).
func TestArchiveWritersForeignAndCopyRefuse(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	w.start("a", srvA, w.store, w.identity(writerGroup, w.dest))
	w.waitRecords("a", 1)
	before := w.manifest("a")

	foreignSrv := newSimServer(t, writerUUIDB, 102, false)
	foreign := w.start("a", foreignSrv, w.store, w.identity("00000000-0000-4000-8000-0000000000ff", w.dest))
	w.eventually("foreign writer refused", func() bool {
		st := foreign.Snapshot(context.Background())
		return st.Archive != nil && st.Archive.State == pitrarchive.StateRefused
	})
	if st := foreign.Snapshot(context.Background()); st.Archive.Reason != pitrarchive.ReasonArchiveForeign ||
		!strings.HasPrefix(st.LastError, string(pitrarchive.TokenArchiveForeign)+": ") {
		t.Fatalf("foreign writer = %+v (%+v)", st, st.Archive)
	}

	// A copy of the archive at another claim: same group, different destination.
	copyRoot := t.TempDir()
	if err := os.CopyFS(copyRoot, os.DirFS(w.root)); err != nil {
		t.Fatal(err)
	}
	copyStore, err := sidecar.NewArchiveStore(context.Background(), &sidecar.PITRConfig{StorageType: "PVC", ManifestPrefix: "binlogs",
		PVC: &sidecar.PITRPVCConfig{MountPath: copyRoot, MountVerifier: sidecar.TempDirMountVerifierForTest}})
	if err != nil {
		t.Fatal(err)
	}
	copyDest, err := pitrarchive.NewPVCDestination("ns", "archive-copy", "")
	if err != nil {
		t.Fatal(err)
	}
	copySrv := newSimServer(t, writerUUIDA, 101, false)
	copyWriter := w.start("a", copySrv, copyStore, w.identity(writerGroup, copyDest))
	w.eventually("copy writer refused", func() bool {
		st := copyWriter.Snapshot(context.Background())
		return st.Archive != nil && st.Archive.State == pitrarchive.StateRefused
	})
	if st := copyWriter.Snapshot(context.Background()); st.Archive.Reason != pitrarchive.ReasonArchiveCopy {
		t.Fatalf("copy writer = %+v", st.Archive)
	}
	copied, err := sidecar.LoadManifest(context.Background(), copyStore, "binlogs", "a")
	if err != nil || len(copied.Promotions) != len(before.Promotions) {
		t.Fatalf("a refused copy writer changed the copy's manifest: %+v %v", copied, err)
	}
	if after := w.manifest("a"); len(after.Promotions) != 1 {
		t.Fatalf("the foreign writer changed the manifest: %+v", after.Promotions)
	}
}

// Two sites that both believe they are writable on an empty prefix
// establish one descriptor; both verify it.
func TestArchiveWritersConcurrentFirstWriters(t *testing.T) {
	w := newWriterArchive(t)
	id := w.identity(writerGroup, w.dest)
	a := w.start("a", newSimServer(t, writerUUIDA, 101, false), w.store, id)
	b := w.start("b", newSimServer(t, writerUUIDB, 102, false), w.store, id)
	w.waitRecords("a", 1)
	w.waitRecords("b", 1)
	d := w.assertOneDescriptor()
	for _, s := range []*sidecar.BinlogArchiver{a, b} {
		if st := s.Snapshot(context.Background()); st.Archive.State != pitrarchive.StateVerified || st.Archive.ArchiveID != d.ArchiveID {
			t.Fatalf("%s: %+v", st.Site, st.Archive)
		}
	}
}

// A replica with a filter marks its own manifest; the primary's archive
// continues and the primary's manifest is untouched.
func TestArchiveWritersReplicaViolationSetsItsMarker(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	srvB := newSimServer(t, writerUUIDB, 102, true)
	id := w.identity(writerGroup, w.dest)
	w.start("a", srvA, w.store, id)
	b := w.start("b", srvB, w.store, id)
	w.waitRecords("a", 1)
	srvB.setViolation(pitrarchive.ViolationReplicationFilter, "performance_schema.replication_applier_filters has 1 rows")
	w.eventually("b's marker", func() bool { return w.manifest("b").HistoryIntegrity != nil })
	mb := w.manifest("b")
	if mb.HistoryIntegrity.Violation != pitrarchive.ViolationReplicationFilter || len(mb.Promotions) != 0 {
		t.Fatalf("b manifest = %+v", mb)
	}
	// The scan persists the marker in the manifest and sets LastError only
	// once it returns, so the status can trail the manifest by one step.
	w.eventually("b's status reports the violation", func() bool {
		st := b.Snapshot(context.Background())
		return st.HistoryIntegrity != nil &&
			strings.HasPrefix(st.LastError, string(pitrarchive.TokenArchiveUnsafeHistory)+": b ReplicationFilter")
	})
	srvA.apply(txns(writerUUIDA, 101, 1, 3, writerClock)...)
	srvA.rotate()
	w.eventually("a keeps archiving", func() bool { return len(w.manifest("a").Files) == 1 })
	if w.manifest("a").HistoryIntegrity != nil {
		t.Fatal("b's violation marked a")
	}
}

// startStoppable runs an archiver like start and returns a function that
// stops it (a sidecar container restart) and waits for it to return.
func (w *writerArchive) startStoppable(site string, srv *simServer, identity sidecar.ArchiveIdentity) func() {
	_, stop := w.startRestartable(site, srv, identity)
	return stop
}

// startRestartable is startStoppable that also returns the archiver.
func (w *writerArchive) startRestartable(site string, srv *simServer, identity sidecar.ArchiveIdentity) (*sidecar.BinlogArchiver, func()) {
	return w.startRestartableOn(site, srv, w.store, identity)
}

// startRestartableOn is startRestartable over store, a view of the archive
// store.
func (w *writerArchive) startRestartableOn(site string, srv *simServer, store sidecar.ArchiveStore, identity sidecar.ArchiveIdentity) (*sidecar.BinlogArchiver, func()) {
	ctx, cancel := context.WithCancel(w.ctx)
	cfg := &sidecar.PITRConfig{
		BinlogDir: srv.dir, KeyringFile: binlogenctest.KeyringFile(srv.dir), BinlogIndex: "mysql-bin.index", ManifestPrefix: "binlogs",
		PollInterval: 10 * time.Millisecond, RoleProbeInterval: 10 * time.Millisecond, Archive: identity,
		PromotionConfirmDelay: w.confirmDelay,
	}
	srv.sidecarStarted()
	a := sidecar.NewBinlogArchiver(cfg, site, srv, store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	done := make(chan struct{})
	w.wg.Add(1)
	go func() { defer w.wg.Done(); defer close(done); a.Run(ctx) }()
	return a, func() { cancel(); <-done }
}

func resetRecordsOf(m *sidecar.Manifest) []sidecar.PromotionRecord {
	var out []sidecar.PromotionRecord
	for _, r := range m.Promotions {
		if r.Kind == pitrarchive.RecordReset {
			out = append(out, r)
		}
	}
	return out
}

// N3 revised: a lossy failover, then the old primary is recloned from the
// new one while its sidecar runs. Its history loses the unreplicated
// A:9-10 it had, so its sidecar records the reset (read-only), which
// fences a's earlier records off for anything committed after it.
func TestArchiveWritersRecloneRecordsReset(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	srvB := newSimServer(t, writerUUIDB, 102, true)
	id := w.identity(writerGroup, w.dest)
	w.start("a", srvA, w.store, id)
	w.start("b", srvB, w.store, id)
	w.waitRecords("a", 1)
	srvA.apply(txns(writerUUIDA, 101, 1, 10, writerClock)...)
	srvB.apply(txns(writerUUIDA, 101, 1, 8, writerClock)...)

	// The reset is the change from the last observation a's archiver fed
	// (A:1-10) to the reclone's (A:1-8). Wait until a's archiver probed
	// A read-only at A:1-10: a status that no longer shows the promotion
	// record is also what it shows before the record is published, and an
	// archiver that had not fed A:1-10 before the reclone would see the
	// reclone as growth from an older set and record no reset.
	mark := srvA.servedCount()
	srvA.setReadOnly(true)
	current, demotedAt := srvA.sidecarInstance(), gtidSet(t, writerUUIDA+":1-10")
	w.waitServed(srvA, mark, "a read-only A:1-10 probe", func(p servedProbe) bool {
		return p.instance == current && p.readOnly && p.gtidExecuted == demotedAt
	})
	srvB.setReadOnly(false)
	w.waitRecords("b", 1)
	if got := resetRecordsOf(w.manifest("a")); len(got) != 0 {
		t.Fatalf("a demotion wrote reset records %+v", got)
	}
	srvA.reclone(srvB)
	w.eventually("a's reset record", func() bool { return len(resetRecordsOf(w.manifest("a"))) == 1 })
	ma := w.manifest("a")
	r := resetRecordsOf(ma)[0]
	if r.ServerUUID != writerUUIDA || r.ServerID != 101 || r.GTIDExecuted != gtidSet(t, writerUUIDA+":1-8") ||
		!r.ObservedAt.After(ma.Promotions[0].ObservedAt) || time.Duration(r.ProbeInterval) < 10*time.Millisecond {
		t.Fatalf("reset record = %+v", r)
	}
	if got := resetRecordsOf(w.manifest("b")); len(got) != 0 {
		t.Fatalf("b wrote reset records %+v", got)
	}
}

// N3 revised: a sidecar restart in the middle of a's era writes a new
// promotion record of the same incarnation with the configured probe
// interval, and no reset record. A reclone from a donor that lacks part
// of a's latest record while the sidecar is down is found at start-up:
// the reset record's window reaches back to that record.
func TestArchiveWritersSidecarRestart(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	id := w.identity(writerGroup, w.dest)
	stop := w.startStoppable("a", srvA, id)
	w.waitRecords("a", 1)
	srvA.apply(txns(writerUUIDA, 101, 1, 5, writerClock)...)
	stop()

	stop = w.startStoppable("a", srvA, id)
	w.waitRecords("a", 2)
	ma := w.manifest("a")
	r := ma.Promotions[1]
	if r.Kind != pitrarchive.RecordPromotion || r.GTIDExecuted != gtidSet(t, writerUUIDA+":1-5") ||
		time.Duration(r.ProbeInterval) != 10*time.Millisecond || len(resetRecordsOf(ma)) != 0 {
		t.Fatalf("restart records = %+v", ma.Promotions)
	}
	stop()

	// While the sidecar is down, a is demoted and recloned from a donor
	// that has only A:1-3.
	donor := newSimServer(t, writerUUIDB, 102, true)
	donor.apply(txns(writerUUIDA, 101, 1, 3, writerClock)...)
	srvA.setReadOnly(true)
	srvA.reclone(donor)
	time.Sleep(20 * time.Millisecond)
	w.startStoppable("a", srvA, id)
	w.eventually("a's start-up reset record", func() bool { return len(resetRecordsOf(w.manifest("a"))) == 1 })
	ma = w.manifest("a")
	reset := resetRecordsOf(ma)[0]
	if reset.GTIDExecuted != gtidSet(t, writerUUIDA+":1-3") ||
		time.Duration(reset.ProbeInterval) < reset.ObservedAt.Sub(r.ObservedAt) {
		t.Fatalf("start-up reset record = %+v, latest record before it %+v", reset, r)
	}
}

// #264, a planned handoff: the operator fences a and flushes its binary
// log, which seals a's writable-era tail. a is read-only from then on, and
// its sidecar still archives the tail. Targets inside the tail plan from
// a's own bytes (before, with b's era unrotated, they refused
// PITRArchiveGap). The replica copies a logs afterwards are never uploaded.
func TestArchiveWritersPlannedHandoffArchivesTail(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	srvB := newSimServer(t, writerUUIDB, 102, true)
	id := w.identity(writerGroup, w.dest)
	a := w.start("a", srvA, w.store, id)
	w.start("b", srvB, w.store, id)

	w.waitRecords("a", 1)
	era1 := liveTxns(writerUUIDA, 101, 1, 5)
	srvA.apply(era1...)
	srvB.apply(era1...)
	dump := writerDump(t, "a", 101, writerUUIDA+":1-5")
	srvA.rotate()
	w.eventually("a1 archived", func() bool { return len(w.manifest("a").Files) == 1 })
	tail := liveTxns(writerUUIDA, 101, 6, 10)
	srvA.apply(tail...)
	srvB.apply(tail...)

	// The handoff: a is fenced, then flushed; b is promoted. The flush
	// comes once a's sidecar has seen the fence, so no scan of a's
	// writable episode can still upload the file it seals.
	srvA.setReadOnly(true)
	w.waitDemoted(a)
	srvA.rotate()
	srvB.setReadOnly(false)
	w.waitRecords("b", 1)
	era2 := liveTxns(writerUUIDB, 102, 1, 3)
	srvB.apply(era2...)
	srvA.apply(era2...)

	st := w.waitTailDrained(a, "mysql-bin.000003")
	if st.Primary || st.Tail.NewestSealedFile != "mysql-bin.000002" {
		t.Fatalf("a's status %+v (tail %+v)", st, st.Tail)
	}
	ma := w.manifest("a")
	if len(ma.Files) != 2 || len(ma.Promotions) != 1 {
		t.Fatalf("a manifest: %d rows, records %+v", len(ma.Files), ma.Promotions)
	}
	row := ma.Files[1]
	if row.Name != "mysql-bin.000002" || row.PreviousGTIDs != gtidSet(t, writerUUIDA+":1-5") ||
		row.GTIDCoverage == nil || !row.GTIDCoverage.Complete || row.GTIDCoverage.GTIDs != gtidSet(t, writerUUIDA+":6-10") {
		t.Fatalf("a's tail row = %+v (coverage %+v)", row, row.GTIDCoverage)
	}
	if mb := w.manifest("b"); len(mb.Files) != 0 {
		t.Fatalf("b's era never rotated, yet b archived %+v", mb.Files)
	}

	// Targets inside the tail, planned from the writers' manifests and bytes.
	A, B := writerUUIDA, writerUUIDB
	plan, err := w.plan(dump, before(tail[2]), "")
	assertPlan(t, "inside a's tail", plan, err, A+":1-7", A+":8", pitrplan.GroundTruthOrigin)
	if plan.Witness.Row.Site != "a" || plan.Witness.Row.Name != "mysql-bin.000002" {
		t.Fatalf("witness row %+v, want a's tail file", plan.Witness.Row)
	}
	plan, err = w.plan(dump, before(tail[4]), "")
	assertPlan(t, "the tail's last transaction", plan, err, A+":1-9", A+":10", pitrplan.GroundTruthOrigin)

	// a's next file holds only replica copies of b's era: sealed, it is
	// not uploaded.
	srvA.rotate()
	w.waitTailDrained(a, "mysql-bin.000004")
	if got := len(w.manifest("a").Files); got != 2 {
		t.Fatalf("a uploaded a replica copy: %d rows", got)
	}

	// b's era, once b seals its file.
	srvB.rotate()
	w.eventually("b's file archived", func() bool { return len(w.manifest("b").Files) == 1 })
	plan, err = w.plan(dump, before(era2[1]), "")
	assertPlan(t, "inside b's era", plan, err, A+":1-10,"+B+":1", B+":2", pitrplan.GroundTruthOrigin)
	w.assertOneDescriptor()
}

// #264, the reclone of TestArchiveWritersFailbackWithReclone with the
// operator's flush before the clone: a's unarchived file (its tail A:6-10,
// then replica copies of b's era) is sealed and archived whole before the
// wipe. The backup from before the tail now reaches a's new era, where it
// refused PITRArchiveGap.
func TestArchiveWritersRecloneArchivesTail(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	srvB := newSimServer(t, writerUUIDB, 102, true)
	id := w.identity(writerGroup, w.dest)
	a := w.start("a", srvA, w.store, id)
	b := w.start("b", srvB, w.store, id)

	w.waitRecords("a", 1)
	era1 := liveTxns(writerUUIDA, 101, 1, 5)
	srvA.apply(era1...)
	srvB.apply(era1...)
	early := writerDump(t, "a", 101, writerUUIDA+":1-5")
	srvA.rotate()
	w.eventually("a1 archived", func() bool { return len(w.manifest("a").Files) == 1 })
	tail := liveTxns(writerUUIDA, 101, 6, 10)
	srvA.apply(tail...)
	srvB.apply(tail...)
	srvA.setReadOnly(true)
	w.waitDemoted(a)
	srvB.setReadOnly(false)
	w.waitRecords("b", 1)
	era2 := liveTxns(writerUUIDB, 102, 1, 3)
	srvB.apply(era2...)
	srvA.apply(era2...)

	// Before the reclone the operator flushes a and waits for its sidecar.
	srvA.rotate()
	w.waitTailDrained(a, "mysql-bin.000003")
	ma := w.manifest("a")
	if len(ma.Files) != 2 || ma.Files[1].GTIDCoverage.GTIDs != gtidSet(t, writerUUIDA+":6-10,"+writerUUIDB+":1-3") {
		t.Fatalf("a's tail before the wipe: %+v", ma.Files)
	}

	srvA.reclone(srvB)
	srvB.setReadOnly(true)
	w.waitDemoted(b)
	srvA.setReadOnly(false)
	w.waitRecords("a", 2)
	era3 := liveTxns(writerUUIDA, 101, 11, 15)
	srvA.apply(era3...)
	srvA.rotate()
	w.eventually("a's post-clone file archived", func() bool { return len(w.manifest("a").Files) == 3 })
	if mb := w.manifest("b"); len(mb.Files) != 0 {
		t.Fatalf("b archived %+v", mb.Files)
	}

	A, B := writerUUIDA, writerUUIDB
	plan, err := w.plan(early, before(era3[1]), "")
	assertPlan(t, "early backup across the archived tail", plan, err, A+":1-11,"+B+":1-3", A+":12", pitrplan.GroundTruthOrigin)
	plan, err = w.plan(early, before(tail[2]), "")
	assertPlan(t, "inside the tail", plan, err, A+":1-7", A+":8", pitrplan.GroundTruthOrigin)
	// b's era is archived only as the replica copies in a's tail file.
	plan, err = w.plan(early, before(era2[1]), "")
	assertPlan(t, "inside b's era", plan, err, A+":1-10,"+B+":1", B+":2", pitrplan.GroundTruthAnchored)
}

// #264, a reclone after a lossy failover: a committed A:9-10 that never
// reached b. a comes back fenced, and the operator's flush before the
// reclone seals its tail, which a's sidecar archives with the lost
// transactions in it. The planner reports them as divergent history that a
// restore of b's era must exclude; it is not a gap, and they are not lost
// without a trace.
func TestArchiveWritersRecloneArchivesLostTail(t *testing.T) {
	w := newWriterArchive(t)
	srvA := newSimServer(t, writerUUIDA, 101, false)
	srvB := newSimServer(t, writerUUIDB, 102, true)
	id := w.identity(writerGroup, w.dest)
	a := w.start("a", srvA, w.store, id)
	w.start("b", srvB, w.store, id)

	w.waitRecords("a", 1)
	era1 := liveTxns(writerUUIDA, 101, 1, 5)
	srvA.apply(era1...)
	srvB.apply(era1...)
	early := writerDump(t, "a", 101, writerUUIDA+":1-5")
	srvA.rotate()
	w.eventually("a1 archived", func() bool { return len(w.manifest("a").Files) == 1 })
	tail := liveTxns(writerUUIDA, 101, 6, 10)
	srvA.apply(tail...)
	srvB.apply(tail[:3]...)

	// a fails; b is promoted without A:9-10. a comes back read-only.
	srvA.setReadOnly(true)
	w.waitDemoted(a)
	srvB.setReadOnly(false)
	w.waitRecords("b", 1)
	era2 := liveTxns(writerUUIDB, 102, 1, 3)
	srvB.apply(era2...)

	srvA.rotate()
	w.waitTailDrained(a, "mysql-bin.000003")
	ma := w.manifest("a")
	if len(ma.Files) != 2 || ma.Files[1].GTIDCoverage.GTIDs != gtidSet(t, writerUUIDA+":6-10") {
		t.Fatalf("a's tail before the wipe: %+v", ma.Files)
	}
	srvA.reclone(srvB)
	w.eventually("a's reset record", func() bool { return len(resetRecordsOf(w.manifest("a"))) == 1 })
	srvB.rotate()
	w.eventually("b's file archived", func() bool { return len(w.manifest("b").Files) == 1 })
	if got := len(w.manifest("a").Files); got != 2 {
		t.Fatalf("the recloned a uploaded while read-only: %d rows", got)
	}

	A, B := writerUUIDA, writerUUIDB
	lost := A + ":9-10"
	plan, err := w.plan(early, before(era2[1]), "")
	assertRefusal(t, "b's era across the lost tail", err, pitrarchive.TokenArchiveDivergentHistory)
	if plan == nil || !plan.Divergent.Equal(planSet(t, lost)) {
		t.Fatalf("divergent set %+v, want %s", plan, lost)
	}
	plan, err = w.plan(early, before(era2[1]), lost)
	assertPlan(t, "b's era, excluding the lost tail", plan, err, A+":1-8,"+B+":1", B+":2", pitrplan.GroundTruthOrigin)
	// A target inside the lost tail restores what a had then.
	plan, err = w.plan(early, before(tail[4]), "")
	assertPlan(t, "inside the lost tail", plan, err, A+":1-9", A+":10", pitrplan.GroundTruthOrigin)
	// Latest mode: two heads until the lost transactions are excluded.
	_, err = w.plan(early, time.Time{}, "")
	assertRefusal(t, "latest with a's lost tail archived", err, pitrarchive.TokenArchiveSplitBrain)
	plan, err = w.plan(early, time.Time{}, lost)
	assertPlan(t, "latest excluding the lost tail", plan, err, A+":1-8,"+B+":1-3", "", "")
}

// writerUUIDC is the server_uuid a clone gives its recipient (#265).
const writerUUIDC = "cccccccc-0000-4000-8000-00000000000c"

// auditedServer is a simServer whose sidecar also runs the history audit,
// as every real server's does: it answers the audit's server-state query.
type auditedServer struct{ *simServer }

func (s auditedServer) BinlogState(context.Context) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.uuid, s.executed.String(), nil
}

// startAudited is start for a server whose sidecar audits its manifest
// against the server's state.
func (w *writerArchive) startAudited(site string, srv *simServer, identity sidecar.ArchiveIdentity) *sidecar.BinlogArchiver {
	cfg := &sidecar.PITRConfig{
		BinlogDir: srv.dir, KeyringFile: binlogenctest.KeyringFile(srv.dir), BinlogIndex: "mysql-bin.index", ManifestPrefix: "binlogs",
		PollInterval: 10 * time.Millisecond, RoleProbeInterval: 10 * time.Millisecond, Archive: identity,
	}
	a := sidecar.NewBinlogArchiver(cfg, site, auditedServer{srv}, w.store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	w.wg.Add(1)
	go func() { defer w.wg.Done(); a.Run(w.ctx) }()
	return a
}

// lossyRecloneLayout runs the layout of #271's audit: a archives A:1-5, then
// commits A:6-10 of which only A:6-8 reach b. a fails, b is promoted and
// commits B:1-3 (archived). a comes back read-only; the operator's flush
// seals its tail, which its sidecar archives with the lost A:9-10 in it.
// The caller then reclones a from b and fails back.
type lossyRecloneLayout struct {
	w          *writerArchive
	srvA, srvB *simServer
	a, b       *sidecar.BinlogArchiver
	early      backupmeta.DumpMeta
	tail, era2 []binlogtest.Txn
}

func newLossyRecloneLayout(t *testing.T) *lossyRecloneLayout {
	l := &lossyRecloneLayout{w: newWriterArchive(t)}
	w := l.w
	l.srvA = newSimServer(t, writerUUIDA, 101, false)
	l.srvB = newSimServer(t, writerUUIDB, 102, true)
	id := w.identity(writerGroup, w.dest)
	l.a = w.startAudited("a", l.srvA, id)
	l.b = w.startAudited("b", l.srvB, id)

	w.waitRecords("a", 1)
	era1 := liveTxns(writerUUIDA, 101, 1, 5)
	l.srvA.apply(era1...)
	l.srvB.apply(era1...)
	l.early = writerDump(t, "a", 101, writerUUIDA+":1-5")
	l.srvA.rotate()
	w.eventually("a1 archived", func() bool { return len(w.manifest("a").Files) == 1 })
	l.tail = liveTxns(writerUUIDA, 101, 6, 10)
	l.srvA.apply(l.tail...)
	l.srvB.apply(l.tail[:3]...)

	// a fails; b is promoted without A:9-10 and archives its era.
	l.srvA.setReadOnly(true)
	w.waitDemoted(l.a)
	l.srvB.setReadOnly(false)
	w.waitRecords("b", 1)
	l.era2 = liveTxns(writerUUIDB, 102, 1, 3)
	l.srvB.apply(l.era2...)
	l.srvB.rotate()
	w.eventually("b's file archived", func() bool { return len(w.manifest("b").Files) == 1 })

	// a comes back fenced. It still holds everything it archived, so its
	// audit has nothing to record yet.
	l.srvA.rotate()
	st := w.waitTailDrained(l.a, "mysql-bin.000003")
	if st.DivergentRows != 0 || st.ReissuableGTIDs == nil || *st.ReissuableGTIDs != "" {
		t.Fatalf("a before its reclone: divergentRows %d, reissuableGtids %v", st.DivergentRows, st.ReissuableGTIDs)
	}
	if ma := w.manifest("a"); len(ma.Files) != 2 || ma.Files[1].GTIDCoverage.GTIDs != gtidSet(t, writerUUIDA+":6-10") {
		t.Fatalf("a's tail before the wipe: %+v", ma.Files)
	}
	return l
}

// failback demotes b and promotes the recloned a, whose manifest then holds
// its first promotion record, the reclone's reset record and this one.
func (l *lossyRecloneLayout) failback() {
	l.srvB.setReadOnly(true)
	l.w.waitDemoted(l.b)
	l.srvA.setReadOnly(false)
	l.w.waitRecords("a", 3)
}

// #271, #265: after a lossy failover the old primary's tail is archived and
// the site is recloned as a server with a new server_uuid. Its audit
// records the lost transactions as divergence evidence and reports no
// error; it cannot reissue them, so after the failback it archives again
// and the archive stays usable: a restore across the lost tail refuses
// PITRArchiveDivergentHistory naming exactly the lost set, and plans once
// that set is excluded.
func TestArchiveWritersLossyRecloneWithNewServerUUIDStaysUsable(t *testing.T) {
	l := newLossyRecloneLayout(t)
	w, A, B, C := l.w, writerUUIDA, writerUUIDB, writerUUIDC
	lost := A + ":9-10"

	l.srvA.recloneAs(l.srvB, C)
	w.eventually("a's reset record", func() bool { return len(resetRecordsOf(w.manifest("a"))) == 1 })
	var st sidecar.Status
	w.eventually("a's divergence evidence", func() bool {
		st = l.a.Snapshot(context.Background())
		return st.DivergentRows == 1
	})
	ma := w.manifest("a")
	if len(ma.Divergent) != 1 || ma.Divergent[0].Name != "mysql-bin.000002" || ma.Divergent[0].ID != ma.Files[1].ID || ma.Divergent[0].MissingGTIDs != gtidSet(t, lost) {
		t.Fatalf("a's divergence evidence: %+v (rows %+v)", ma.Divergent, ma.Files)
	}
	// Evidence, not a failure: the status a site's health is judged by is
	// clean on every scan from here on.
	clean := func(what string) {
		t.Helper()
		for i := 0; i < 5; i++ {
			st := l.a.Snapshot(context.Background())
			if st.LastError != "" || st.UploadFailures != 0 || st.ConsecutiveFailedScans != 0 || st.DivergentRows != 1 ||
				st.ReissuableGTIDs == nil || *st.ReissuableGTIDs != "" {
				t.Fatalf("%s: lastError %q, uploadFailures %d, failedScans %d, divergentRows %d, reissuableGtids %v",
					what, st.LastError, st.UploadFailures, st.ConsecutiveFailedScans, st.DivergentRows, st.ReissuableGTIDs)
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
	clean("recloned a, read-only")

	l.failback()
	assertRecord(t, w.manifest("a").Promotions[2], C, 101, A+":1-8,"+B+":1-3")
	era3 := liveTxns(C, 101, 1, 3)
	l.srvA.apply(era3...)
	l.srvB.apply(era3...)
	l.srvA.rotate()
	w.eventually("a's new era archived", func() bool { return len(w.manifest("a").Files) == 3 })
	clean("a after the failback")
	for _, site := range []string{"a", "b"} {
		if m := w.manifest(site); m.Epoch != nil {
			t.Fatalf("site %s set a reuse guard: %+v", site, m.Epoch)
		}
	}
	if st := l.b.Snapshot(context.Background()); st.LastError != "" || st.DivergentRows != 0 || *st.ReissuableGTIDs != "" {
		t.Fatalf("b: %+v", st)
	}
	w.assertOneDescriptor()

	// The old backup reaches a's new era across the lost tail only with
	// the lost set excluded, and the refusal names exactly that set.
	plan, err := w.plan(l.early, before(era3[1]), "")
	assertRefusal(t, "a's new era across the lost tail", err, pitrarchive.TokenArchiveDivergentHistory)
	if plan == nil || !plan.Divergent.Equal(planSet(t, lost)) {
		t.Fatalf("divergent set %+v, want %s", plan, lost)
	}
	plan, err = w.plan(l.early, before(era3[1]), lost)
	assertPlan(t, "a's new era, excluding the lost tail", plan, err, A+":1-8,"+B+":1-3,"+C+":1", C+":2", pitrplan.GroundTruthOrigin)
	plan, err = w.plan(l.early, before(l.era2[1]), "")
	assertRefusal(t, "b's era across the lost tail", err, pitrarchive.TokenArchiveDivergentHistory)
	if plan == nil || !plan.Divergent.Equal(planSet(t, lost)) {
		t.Fatalf("divergent set %+v, want %s", plan, lost)
	}
	plan, err = w.plan(l.early, before(l.era2[1]), lost)
	assertPlan(t, "b's era, excluding the lost tail", plan, err, A+":1-8,"+B+":1", B+":2", pitrplan.GroundTruthOrigin)
	// A target inside the lost tail restores what a had then.
	plan, err = w.plan(l.early, before(l.tail[4]), "")
	assertPlan(t, "inside the lost tail", plan, err, A+":1-9", A+":10", pitrplan.GroundTruthOrigin)
	// Latest mode: two heads until the lost transactions are excluded; the
	// refusal names them as one of the branches.
	_, err = w.plan(l.early, time.Time{}, "")
	if ref := assertRefusal(t, "latest with a's lost tail archived", err, pitrarchive.TokenArchiveSplitBrain); !strings.Contains(ref.Message, "a/mysql-bin.000002 holds "+gtidSet(t, lost)) {
		t.Fatalf("split-brain refusal does not name the lost tail: %s", ref.Message)
	}
	plan, err = w.plan(l.early, time.Time{}, lost)
	assertPlan(t, "latest excluding the lost tail", plan, err, A+":1-8,"+B+":1-3,"+C+":1-3", "", "")
	// A backup taken after the reclone needs no exclusion.
	late := writerDump(t, "a", 101, A+":1-8,"+B+":1-3,"+C+":1-3")
	era4 := liveTxns(C, 101, 4, 6)
	l.srvA.apply(era4...)
	l.srvA.rotate()
	w.eventually("a's second new file archived", func() bool { return len(w.manifest("a").Files) == 4 })
	plan, err = w.plan(late, before(era4[1]), "")
	assertPlan(t, "backup after the reclone", plan, err, A+":1-8,"+B+":1-3,"+C+":1-4", C+":5", pitrplan.GroundTruthOrigin)
	if !plan.Divergent.IsEmpty() {
		t.Fatalf("backup after the reclone: divergent %s", plan.Divergent)
	}
	clean("a at the end")
}

// The same layout with a reclone that keeps the recipient's server_uuid (a
// clone by a release before #265, or a data directory restored without a
// clone). The server lost transactions it issued under the server_uuid it
// still has: its sidecar reports that as an archiver error before the
// failback, and after it the server reissues A:9-10 for other transactions.
// Once they are archived, a's manifest carries the reuse guard that every
// reader refuses (PITRArchiveHistoryReset): the archive fails closed.
func TestArchiveWritersLossyRecloneWithSameServerUUIDFailsClosed(t *testing.T) {
	l := newLossyRecloneLayout(t)
	w, A, B := l.w, writerUUIDA, writerUUIDB
	lost := gtidSet(t, A+":9-10")

	l.srvA.reclone(l.srvB)
	w.eventually("a's reset record", func() bool { return len(resetRecordsOf(w.manifest("a"))) == 1 })
	var st sidecar.Status
	w.eventually("a's reissuable divergence", func() bool {
		st = l.a.Snapshot(context.Background())
		return st.ReissuableGTIDs != nil && *st.ReissuableGTIDs == lost && st.LastError != ""
	})
	if st.DivergentRows != 1 || !strings.Contains(st.LastError, "server_uuid "+A) || !strings.Contains(st.LastError, "archived transactions "+lost) ||
		!strings.Contains(st.LastError, "reuses their GTIDs") || !strings.Contains(st.LastError, "Reclone this site before it is promoted") {
		t.Fatalf("recloned a, read-only: divergentRows %d, lastError %q", st.DivergentRows, st.LastError)
	}
	// The planner is unaffected so far: the lost set is excluded as before.
	plan, err := w.plan(l.early, before(l.era2[1]), "")
	assertRefusal(t, "b's era across the lost tail", err, pitrarchive.TokenArchiveDivergentHistory)
	if plan == nil || !plan.Divergent.Equal(planSet(t, lost)) {
		t.Fatalf("divergent set %+v, want %s", plan, lost)
	}
	plan, err = w.plan(l.early, before(l.era2[1]), lost)
	assertPlan(t, "b's era, excluding the lost tail", plan, err, A+":1-8,"+B+":1", B+":2", pitrplan.GroundTruthOrigin)

	// Fail back: a issues A:9-12, reusing the lost A:9-10.
	l.failback()
	assertRecord(t, w.manifest("a").Promotions[2], A, 101, A+":1-8,"+B+":1-3")
	reissued := liveTxns(A, 101, 9, 12)
	l.srvA.apply(reissued...)
	l.srvB.apply(reissued...)
	// In the active binlog only: the server holds those numbers again, and
	// the audit keeps the loss on record rather than taking the archive
	// for whole.
	w.eventually("the evidence survives the numeric return", func() bool {
		st = l.a.Snapshot(context.Background())
		return st.Primary && st.ReissuableGTIDs != nil && *st.ReissuableGTIDs == lost
	})
	if ma := w.manifest("a"); len(ma.Divergent) != 1 || ma.Divergent[0].MissingGTIDs != lost || ma.Epoch != nil || st.LastError == "" {
		t.Fatalf("a with the reissue in its active binlog: divergent %+v, epoch %+v, lastError %q", ma.Divergent, ma.Epoch, st.LastError)
	}

	// Sealed and archived, the reissue is proven from the archived bytes.
	l.srvA.rotate()
	w.eventually("a's reuse guard", func() bool {
		m := w.manifest("a")
		return m.Epoch != nil && m.Epoch.ResetReason != ""
	})
	ma := w.manifest("a")
	if !strings.Contains(ma.Epoch.ResetReason, "verified GTID namespace reuse within "+lost) || len(ma.Epoch.Reuse) != 1 || len(ma.Files) != 3 {
		t.Fatalf("a's reuse guard: %+v, %d rows", ma.Epoch, len(ma.Files))
	}
	w.eventually("a reports the reuse guard", func() bool {
		return strings.Contains(l.a.Snapshot(context.Background()).LastError, "verified GTID namespace reuse")
	})
	if mb := w.manifest("b"); mb.Epoch != nil {
		t.Fatalf("b set a reuse guard: %+v", mb.Epoch)
	}
}

// The promotion-record lag window (#269). b is promoted while its relay log
// still holds A:7-8, commits B:1-2 before its sidecar's next role probe (so
// its promotion record already holds them, with A:7-8) and dies before it
// seals a file of its era: the era is archived only as replica copies in
// a's mixed file. A target whose witness is B:1 or B:2 has no record
// provably before it.
//
// The sidecar records the evidence of #269: with the operator's
// promotion-time rotation the record's promotion set is the promotion GTID
// set A:1-8, read from the file the rotation opened; without the rotation
// it is only what the sidecar last saw read-only, which lacks A:7-8.
//
// The planner as it ships does not anchor with that evidence: both targets
// refuse PITRStopAmbiguous with the window and the safe targets, word for
// word as for a record without the evidence. With the containment anchor
// on (tests only; pitrplan.EnableContainmentAnchorsForTest has why) the
// promotion set of the rotated layout anchors both witnesses, and the
// unrotated layout still refuses.
func TestArchiveWritersPromotionLagWindow(t *testing.T) {
	A, B := writerUUIDA, writerUUIDB
	// The layouts are built in parallel and planned one at a time: the
	// containment anchor is one switch for the whole planner.
	var planning sync.Mutex
	for _, rotate := range []bool{true, false} {
		t.Run(fmt.Sprintf("rotation=%v", rotate), func(t *testing.T) {
			t.Parallel()
			w := newWriterArchive(t)
			srvA := newSimServer(t, A, 101, false)
			srvB := newSimServer(t, B, 102, true)
			id := w.identity(writerGroup, w.dest)
			a := w.start("a", srvA, w.store, id)
			b := w.start("b", srvB, w.store, id)

			w.waitRecords("a", 1)
			era1 := liveTxns(A, 101, 1, 5)
			srvA.apply(era1...)
			srvB.apply(era1...)
			dump := writerDump(t, "a", 101, A+":1-5")
			tail := liveTxns(A, 101, 6, 8)
			srvA.apply(tail...)
			srvB.apply(tail[0]) // A:7-8 stay in b's relay log
			// b's sidecar observes it read-only with A:1-6 at most.
			time.Sleep(100 * time.Millisecond)

			srvA.setReadOnly(true)
			w.waitDemoted(a)
			lag := srvB.promote(rotate, tail[1:], func() []binlogtest.Txn { return nowTxns(B, 102, 1, 2) })
			w.waitRecords("b", 1)
			srvA.apply(lag...)
			era2 := liveTxns(B, 102, 3, 5)
			srvB.apply(era2...)
			srvA.apply(era2...)

			rec := w.manifest("b").Promotions[0]
			assertRecord(t, rec, B, 102, A+":1-8,"+B+":1-2")
			promotionSet := planSet(t, rec.PromotionGTIDExecuted)
			if rotate {
				if !promotionSet.Equal(planSet(t, A+":1-8")) {
					t.Fatalf("promotion set %q, want the promotion GTID set %s:1-8", rec.PromotionGTIDExecuted, A)
				}
			} else if rec.PromotionGTIDExecuted == "" || !planSet(t, A+":1-6").Contains(promotionSet) {
				t.Fatalf("promotion set %q, want what b held read-only (within %s:1-6)", rec.PromotionGTIDExecuted, A)
			}

			// b dies before it seals its era; a takes over again and its
			// flush seals the mixed file.
			srvB.setReadOnly(true)
			w.waitDemoted(b)
			srvA.setReadOnly(false)
			w.waitRecords("a", 2)
			era3 := liveTxns(A, 101, 9, 10)
			srvA.apply(era3...)
			srvA.rotate()
			w.eventually("a's mixed file archived", func() bool { return len(w.manifest("a").Files) == 1 })
			for _, row := range w.manifest("b").Files {
				if c := row.GTIDCoverage; c == nil || planSet(t, c.GTIDs).Overlaps(planSet(t, B+":1-5")) {
					t.Fatalf("b archived a file of its own era: %+v", row)
				}
			}
			w.assertOneDescriptor()

			// The archive without the #269 evidence: the record of an older
			// sidecar.
			strip := func(arch *pitrplan.Archive) {
				for i := range arch.Sites {
					for j := range arch.Sites[i].Promotions {
						r := &arch.Sites[i].Promotions[j]
						r.PromotionGTIDExecuted, r.ConfirmedAt, r.ConfirmedGTIDAdded = "", time.Time{}, ""
					}
				}
			}
			const micro = "2006-01-02T15:04:05.000000Z"
			planning.Lock()
			defer planning.Unlock()

			// As shipped: both targets refuse, whatever the rotation did and
			// whatever the record carries, and name the window and the safe
			// targets on both sides of it.
			for i := range 2 {
				witness := fmt.Sprintf("%s:%d", B, i+1)
				_, err := w.plan(dump, before(lag[i]), "")
				ref := assertRefusal(t, witness+" in the lag window, as shipped", err, pitrarchive.TokenStopAmbiguous)
				for _, sub := range []string{witness + ", is archived only as a replica copy on a. Its predecessors include " + A + ":1 ",
					"or choose a target after " + rec.ObservedAt.Add(writerDelta).UTC().Format(micro) + " (b's promotion record at " + rec.ObservedAt.UTC().Format(micro) + " plus the 1ms clock-skew margin)",
					"in the window", "which records it as already executed",
					"safe targets are at or before " + tail[2].Commit.UTC().Format(micro) + ", or after " + rec.ObservedAt.Add(writerDelta).UTC().Format(micro)} {
					if !strings.Contains(ref.Message, sub) {
						t.Fatalf("%s in the lag window, as shipped: %q lacks %q", witness, ref.Message, sub)
					}
				}
				for _, word := range []string{"containment", "promotion set", "promotionGtidExecuted", "confirm"} {
					if strings.Contains(ref.Message, word) {
						t.Fatalf("%s in the lag window, as shipped: the refusal speaks of %q, which the shipped planner does not anchor with: %s", witness, word, ref.Message)
					}
				}
				_, bare := w.planEdited(dump, before(lag[i]), "", strip)
				if bare == nil || bare.Error() != err.Error() {
					t.Fatalf("%s in the lag window, as shipped: the #269 evidence changes the answer:\n  with it:    %v\n  without it: %v", witness, err, bare)
				}
			}
			// After the record and its margin the time rule anchors, with or
			// without the rotation.
			plan, err := w.plan(dump, before(era2[1]), "")
			assertPlan(t, "after the lag window", plan, err, A+":1-8,"+B+":1-3", B+":4", pitrplan.GroundTruthAnchored)
			plan, err = w.plan(dump, time.Time{}, "")
			assertPlan(t, "latest", plan, err, A+":1-10,"+B+":1-5", "", "")

			t.Run("containment anchors", func(t *testing.T) {
				pitrplan.EnableContainmentAnchorsForTest(t)
				for i, want := range []string{A + ":1-8", A + ":1-8," + B + ":1"} {
					witness := fmt.Sprintf("%s:%d", B, i+1)
					// Without the evidence both targets refuse, whatever the
					// rotation did.
					_, err := w.planEdited(dump, before(lag[i]), "", strip)
					ref := assertRefusal(t, witness+" without a promotion set", err, pitrarchive.TokenStopAmbiguous)
					if !strings.Contains(ref.Message, "in the window") || !strings.Contains(ref.Message, "it carries no promotion set (promotionGtidExecuted)") {
						t.Fatalf("%s without a promotion set: %s", witness, ref.Message)
					}
					plan, err := w.plan(dump, before(lag[i]), "")
					if !rotate {
						ref := assertRefusal(t, witness+" without the rotation", err, pitrarchive.TokenStopAmbiguous)
						for _, sub := range []string{"or choose a target after", "the promotion record b#0 proves by containment only its promotion set (promotionGtidExecuted), which does not hold " + A + ":7",
							"the promotion-time binlog rotation was not acknowledged"} {
							if !strings.Contains(ref.Message, sub) {
								t.Fatalf("%s without the rotation: %q lacks %q", witness, ref.Message, sub)
							}
						}
						continue
					}
					assertPlan(t, witness+" in the lag window", plan, err, want, witness, pitrplan.GroundTruthAnchored)
					if got := plan.Witness.AnchorRecords; len(got) != 1 || got[0] != "b#0" || plan.Witness.AnchorOriginRow != "" {
						t.Fatalf("%s anchored by %v / %q, want b's record b#0 alone", witness, got, plan.Witness.AnchorOriginRow)
					}
				}
				plan, err := w.plan(dump, before(era2[1]), "")
				assertPlan(t, "after the lag window", plan, err, A+":1-8,"+B+":1-3", B+":4", pitrplan.GroundTruthAnchored)
				plan, err = w.plan(dump, time.Time{}, "")
				assertPlan(t, "latest", plan, err, A+":1-10,"+B+":1-5", "", "")
			})
		})
	}
}

// #269, a promoted server whose applier is still running. b is promoted
// with the rotation, commits B:1, and only then applies A:8, the last
// transaction of a's era, from its relay log; all of it before its sidecar's
// next probe, so its promotion record holds A:1-8 and B:1. On a, A:8
// precedes B:1. b never seals its era, so B:1 is archived only as a's copy,
// whose predecessors are A:1-8, while b committed B:1 on A:1-7. The record's
// promotion set is A:1-7 (the file the rotation opened), not what the record
// holds.
//
// The planner as it ships anchors nothing in the record's lag window and
// refuses PITRStopAmbiguous. With the containment anchor on (tests only)
// the promotion set does not explain A:8, and the target refuses too,
// instead of certifying a history b never had: a planner that anchored with
// the whole record would certify A:1-8.
func TestArchiveWritersPromotionLagWindowLateApplier(t *testing.T) {
	A, B := writerUUIDA, writerUUIDB
	w := newWriterArchive(t)
	srvA := newSimServer(t, A, 101, false)
	srvB := newSimServer(t, B, 102, true)
	id := w.identity(writerGroup, w.dest)
	a := w.start("a", srvA, w.store, id)
	b := w.start("b", srvB, w.store, id)

	w.waitRecords("a", 1)
	era1 := liveTxns(A, 101, 1, 5)
	srvA.apply(era1...)
	srvB.apply(era1...)
	dump := writerDump(t, "a", 101, A+":1-5")
	tail := liveTxns(A, 101, 6, 8)
	srvA.apply(tail...)
	srvB.apply(tail[:2]...)
	time.Sleep(100 * time.Millisecond)

	srvA.setReadOnly(true)
	w.waitDemoted(a)
	early := srvB.promote(true, nil, func() []binlogtest.Txn { return append(nowTxns(B, 102, 1, 1), tail[2]) })
	w.waitRecords("b", 1)
	rec := w.manifest("b").Promotions[0]
	assertRecord(t, rec, B, 102, A+":1-8,"+B+":1")
	if !planSet(t, rec.PromotionGTIDExecuted).Equal(planSet(t, A+":1-7")) {
		t.Fatalf("promotion set %q, want %s:1-7: what b had executed before its first own transaction", rec.PromotionGTIDExecuted, A)
	}
	srvA.apply(early[0])
	era2 := liveTxns(B, 102, 2, 4)
	srvB.apply(era2...)
	srvA.apply(era2...)

	srvB.setReadOnly(true)
	w.waitDemoted(b)
	srvA.setReadOnly(false)
	w.waitRecords("a", 2)
	srvA.apply(liveTxns(A, 101, 9, 10)...)
	srvA.rotate()
	w.eventually("a's mixed file archived", func() bool { return len(w.manifest("a").Files) == 1 })

	_, err := w.plan(dump, before(early[0]), "")
	ref := assertRefusal(t, "B:1, committed before b applied A:8, as shipped", err, pitrarchive.TokenStopAmbiguous)
	for _, sub := range []string{"predecessors include " + A + ":1 ", "in the window", "which records it as already executed"} {
		if !strings.Contains(ref.Message, sub) {
			t.Fatalf("as shipped: refusal %q lacks %q", ref.Message, sub)
		}
	}
	if strings.Contains(ref.Message, "containment") || strings.Contains(ref.Message, "promotion set") {
		t.Fatalf("as shipped: the refusal speaks of evidence the shipped planner does not anchor with: %s", ref.Message)
	}
	t.Run("containment anchors", func(t *testing.T) {
		pitrplan.EnableContainmentAnchorsForTest(t)
		_, err := w.plan(dump, before(early[0]), "")
		ref := assertRefusal(t, "B:1, committed before b applied A:8", err, pitrarchive.TokenStopAmbiguous)
		for _, sub := range []string{"predecessors include " + A + ":8", "the promotion record b#0 proves by containment only its promotion set (promotionGtidExecuted), which does not hold " + A + ":8"} {
			if !strings.Contains(ref.Message, sub) {
				t.Fatalf("refusal %q lacks %q", ref.Message, sub)
			}
		}
	})
	// After the record and its margin b had A:8, and the record says so.
	plan, err := w.plan(dump, before(era2[1]), "")
	assertPlan(t, "after the lag window", plan, err, A+":1-8,"+B+":1-2", B+":3", pitrplan.GroundTruthAnchored)
}

// episodeLayout is up to four writable episodes, a, b, a, b, the third of
// them short. With recorded, a's sidecar runs throughout and records the third
// episode like the first. Without, a's sidecar is down for the whole of the
// third episode (a container restart that outlasts it): no probe ever sees a
// writable there, the episode has no promotion record, and the new sidecar
// process, which finds a read-only, drains the episode's files under the
// record of a's first episode (the same server incarnation).
//
// Every promotion rotates the candidate's binary log (#229) and every
// planned handoff flushes the outgoing primary (#264).
type episodeLayout struct {
	w                      *writerArchive
	dump                   backupmeta.DumpMeta
	era1, era2, era3, era4 []binlogtest.Txn
}

// episodeOptions selects the layout.
type episodeOptions struct {
	// recorded: a's sidecar runs during the third episode.
	recorded bool
	// lostIn: b fails before its last transaction B:3 reached a, so the
	// third episode starts without it. lostOut: a fails before its last
	// transaction A:11 reached b.
	lostIn, lostOut bool
	// lagIn: B:3 reaches a only after a is writable (a still-running
	// applier). bGone: b fails for good at the end of its episode; its
	// last file is never sealed or archived.
	lagIn, bGone bool
	// promotionFileOut: b's uploads fail through its episode, so the file
	// its promotion sealed (copies of a's transactions only) is not
	// archived before b is demoted; the read-only drain then leaves it
	// out, as it holds none of b's own transactions.
	promotionFileOut bool
	// finish is how the layout ends after the third episode:
	//   "b": b is promoted again as it is (after lostIn it still holds B:3,
	//        which a never had: an errant transaction that returns);
	//   "reclone": b is recloned from a with a new server_uuid first (what
	//        the operator does with a returning primary that holds
	//        transactions the group lost), then promoted;
	//   "fenced": a is fenced and nothing is promoted yet.
	finish string
}

func newEpisodeLayout(t *testing.T, o episodeOptions) *episodeLayout {
	t.Helper()
	A, B, C := writerUUIDA, writerUUIDB, writerUUIDC
	l := &episodeLayout{w: newWriterArchive(t)}
	w := l.w
	srvA := newSimServer(t, A, 101, false)
	srvB := newSimServer(t, B, 102, true)
	id := w.identity(writerGroup, w.dest)
	a, stopA := w.startRestartable("a", srvA, id)
	bStore := &mutedStore{ArchiveStore: w.store, site: "b"}
	b := w.start("b", srvB, bStore, id)

	// Episode 1: a.
	w.waitRecords("a", 1)
	l.era1 = liveTxns(A, 101, 1, 5)
	srvA.apply(l.era1...)
	srvB.apply(l.era1...)
	l.dump = writerDump(t, "a", 101, A+":1-5")
	srvA.rotate()
	w.eventually("a1 archived", func() bool { return len(w.manifest("a").Files) == 1 })
	more := liveTxns(A, 101, 6, 8)
	l.era1 = append(l.era1, more...)
	srvA.apply(more...)
	srvB.apply(more...)

	// Episode 2: a planned handoff to b.
	srvA.setReadOnly(true)
	w.waitDemoted(a)
	srvA.rotate()
	w.waitTailDrained(a, "mysql-bin.000003")
	bStore.muted.Store(o.promotionFileOut)
	srvB.promote(true, nil, nil)
	w.waitRecords("b", 1)
	// The file the promotion sealed holds only copies of a's transactions.
	// When b's own file is never sealed (bGone), only a writable scan
	// archives it: a read-only drain stops at the newest sealed file that
	// holds one of b's own transactions, and there is none. Wait for that
	// scan, unless the layout is the one where the demotion comes first
	// (promotionFileOut).
	if !o.promotionFileOut {
		w.eventually("b's promotion-time file archived", func() bool { return len(w.manifest("b").Files) == 1 })
	}
	l.era2 = liveTxns(B, 102, 1, 3)
	srvB.apply(l.era2...)
	reached := l.era2
	if o.lostIn || o.lagIn {
		reached = l.era2[:2]
	}
	srvA.apply(reached...)

	// Episode 3: back to a, short. Unrecorded: a's sidecar is gone before
	// a becomes writable and returns after it is read-only again.
	if !o.recorded {
		stopA()
	}
	srvB.setReadOnly(true)
	w.waitDemoted(b)
	bStore.muted.Store(false)
	if !o.lostIn && !o.bGone {
		srvB.rotate() // the handoff's flush; a failed b keeps its file open
	}
	var late func() []binlogtest.Txn
	if o.lagIn {
		late = func() []binlogtest.Txn { return l.era2[2:] }
	}
	srvA.promote(true, nil, late)
	if o.recorded {
		w.waitRecords("a", 2)
	}
	l.era3 = liveTxns(A, 101, 9, 11)
	srvA.apply(l.era3...)
	reached = l.era3
	if o.lostOut {
		reached = l.era3[:2]
	}
	if (o.finish == "b" || !o.lostIn) && !o.bGone {
		srvB.apply(reached...)
	}

	// The end of episode 3: a is fenced (and flushed, unless it failed).
	srvA.setReadOnly(true)
	if o.recorded {
		w.waitDemoted(a)
	}
	if !o.lostOut {
		srvA.rotate()
	}
	bRecords := 1
	switch o.finish {
	case "reclone":
		// b returns read-only with B:3; the pre-reclone flush seals its
		// file, its sidecar archives it, and b is cloned from a.
		srvB.rotate()
		w.waitTailDrained(b, "mysql-bin.000003")
		srvB.recloneAs(srvA, C)
		w.eventually("b's reset record", func() bool { return len(resetRecordsOf(w.manifest("b"))) == 1 })
		bRecords++
		fallthrough
	case "b":
		// Episode 4: b again.
		srvB.promote(true, nil, nil)
		bRecords++
		w.waitRecords("b", bRecords)
		if o.finish == "reclone" {
			l.era4 = liveTxns(C, 102, 1, 3)
		} else {
			l.era4 = liveTxns(B, 102, 4, 6)
		}
		srvB.apply(l.era4...)
		if !o.lostOut {
			// A failed a that kept A:11 cannot replicate from b; it waits
			// for its reclone.
			if o.lostIn && o.finish == "b" {
				srvA.apply(l.era2[2])
			}
			srvA.apply(l.era4...)
		}
	case "fenced":
		if o.lostIn && !o.bGone {
			srvB.rotate() // the failed b restarts: its file is sealed
		}
	}
	if !o.recorded {
		w.startRestartable("a", srvA, id)
	}
	if o.lostOut {
		srvA.rotate() // the flush before a's reclone
	}
	if o.finish != "fenced" {
		srvB.rotate()
	}

	// Both layouts end with the same rows: a's files through the one that
	// holds its third episode, and b's through its last.
	wantA := A + ":1-11," + B + ":1-3"
	if o.lostIn {
		wantA = A + ":1-11," + B + ":1-2"
	}
	var wantB string
	switch {
	case o.bGone && o.promotionFileOut:
		wantB = ""
	case o.bGone:
		wantB = A + ":1-8"
	case o.finish == "fenced":
		wantB = A + ":1-8," + B + ":1-3"
	case o.finish == "reclone":
		wantB = A + ":1-8," + B + ":1-3," + C + ":1-3"
	case o.lostOut:
		wantB = A + ":1-10," + B + ":1-6"
	default:
		wantB = A + ":1-11," + B + ":1-6"
	}
	archived := func(site string) string {
		set := internalmysql.GTIDSet{}
		for _, row := range w.manifest(site).Files {
			gtids, err := internalmysql.ParseGTIDSet(row.GTIDCoverage.GTIDs)
			if err != nil {
				t.Fatal(err)
			}
			set = sidecar.UnionBinlogGTIDs(set, gtids)
		}
		return set.String()
	}
	w.eventually("a's and b's files archived", func() bool {
		return archived("a") == gtidSet(t, wantA) && archived("b") == gtidSet(t, wantB)
	})
	records := 1
	if o.recorded {
		records = 2
	}
	ma := w.manifest("a")
	if len(ma.Promotions) != records || len(resetRecordsOf(ma)) != 0 || len(w.manifest("b").Promotions) != bRecords {
		t.Fatalf("records: a %+v, b %+v", ma.Promotions, w.manifest("b").Promotions)
	}
	return l
}

// verdict is what the planner decides for one target: the refusal and the
// set it names, or the lineage, the witness and how it was established.
// The server_uuids are written A, B and C (the recloned b).
func (l *episodeLayout) verdict(T time.Time, exclude string) string {
	plan, err := l.w.plan(l.dump, T, exclude)
	short := strings.NewReplacer(writerUUIDA, "A", writerUUIDB, "B", writerUUIDC, "C")
	if err != nil {
		ref, ok := pitrplan.RefusalOf(err)
		if !ok {
			l.w.t.Fatalf("plan: %v", err)
		}
		out := "refused " + string(ref.Token)
		if plan != nil && !plan.Divergent.IsEmpty() {
			out += " divergent=" + plan.Divergent.String()
		}
		if plan != nil && !plan.Lost.IsEmpty() {
			out += " lost=" + plan.Lost.String()
		}
		return short.Replace(out)
	}
	out := fmt.Sprintf("%s lineage=%s", plan.Outcome, plan.Lineage)
	if plan.Witness != nil {
		out += fmt.Sprintf(" witness=%s (%s) in %s/%s", plan.Witness.GTID, plan.Witness.GroundTruth, plan.Witness.Row.Site, plan.Witness.Row.Name)
	}
	if !plan.Lost.IsEmpty() {
		out += " lost=" + plan.Lost.String()
	}
	return short.Replace(out)
}

// targets are the layout's restore targets by name: 1 µs before a
// transaction of each episode, and latest mode.
func (l *episodeLayout) targets() (names []string, at map[string]time.Time) {
	at = map[string]time.Time{}
	add := func(name string, T time.Time) {
		names = append(names, name)
		at[name] = T
	}
	add("episode 1, before A:7", before(l.era1[6]))
	add("episode 2, before B:2", before(l.era2[1]))
	add("episode 2, before B:3", before(l.era2[2]))
	add("episode 3, before A:9", before(l.era3[0]))
	add("episode 3, before A:10", before(l.era3[1]))
	add("episode 3, before A:11", before(l.era3[2]))
	for i := range l.era4 {
		add(fmt.Sprintf("episode 4, before its transaction %d", i+1), before(l.era4[i]))
	}
	add("latest", time.Time{})
	return names, at
}

// Review F7, a decision that is accepted and pinned here: after a sidecar
// restart, the files of a writable episode that no sidecar observed are
// archived by the read-only drain under the site's previous promotion
// record (the same server incarnation); the episode itself has no record.
// The planner judges rows by their content, not by the record they were
// uploaded under, so its verdicts must be those of the same history with
// the episode recorded. Each layout is built twice, with a's sidecar
// running through its third episode and without, and every target (a
// timestamp inside each episode, and latest mode; without exclusions, and
// with each transaction a layout can lose excluded) must get the same
// verdict from both. The verdicts that matter are stated as well, so two
// equal wrong answers do not pass.
//
// Where the episode starts without b's last transaction, latest mode
// refuses both builds with two heads, and only the recorded episode's
// refusal names B:3 as lost (episodeSplitUnrecorded): the same refusal,
// with less detail without the record.
//
// One layout is left out, because its latest-mode verdicts do differ: b is
// promoted again while it still holds B:3, which a never had.
// TestKnownLimitationUnrecordedEpisodeInLatestMode pins it.
func TestArchiveWritersUnrecordedEpisodePlansAsRecorded(t *testing.T) {
	for _, tc := range []struct {
		name string
		o    episodeOptions
		// want are verdicts by "target" or "target excluding <set>", with
		// the server_uuids written A, B and C. differ are the targets
		// where the unrecorded layout's verdict differs, and that verdict.
		want   map[string]string
		differ map[string]string
	}{
		{"clean handoffs", episodeOptions{finish: "b"}, map[string]string{
			"episode 3, before A:10":              "TargetCovered lineage=A:1-9,B:1-3 witness=A:10 (Origin) in a/mysql-bin.000004",
			"episode 4, before its transaction 2": "TargetCovered lineage=A:1-11,B:1-4 witness=B:5 (Origin) in b/mysql-bin.000004",
			"latest":                              "ArchiveHead lineage=A:1-11,B:1-6",
		}, nil},
		{"the episode's last transaction is lost", episodeOptions{lostOut: true, finish: "b"}, map[string]string{
			"episode 3, before A:11":                             "TargetCovered lineage=A:1-10,B:1-3 witness=A:11 (Origin) in a/mysql-bin.000004",
			"episode 4, before its transaction 2":                "refused PITRArchiveDivergentHistory divergent=A:11",
			"episode 4, before its transaction 2 excluding A:11": "TargetCovered lineage=A:1-10,B:1-4 witness=B:5 (Origin) in b/mysql-bin.000004",
			"latest":                "refused PITRArchiveSplitBrain divergent=A:11 lost=A:11",
			"latest excluding A:11": "ArchiveHead lineage=A:1-10,B:1-6",
		}, nil},
		{"the episode starts without b's last transaction, b is recloned", episodeOptions{lostIn: true, finish: "reclone"}, map[string]string{
			"episode 3, before A:10":               "refused PITRArchiveDivergentHistory divergent=B:3",
			"episode 3, before A:10 excluding B:3": "TargetCovered lineage=A:1-9,B:1-2 witness=A:10 (Origin) in a/mysql-bin.000004",
			"latest":                               "refused PITRArchiveSplitBrain divergent=B:3 lost=B:3",
			"latest excluding B:3":                 "ArchiveHead lineage=A:1-11,B:1-2,C:1-3",
			"latest excluding A:11":                "refused PITRArchiveSplitBrain divergent=B:3 lost=B:3",
		}, episodeSplitUnrecorded},
		{"the episode starts without b's last transaction, a is fenced", episodeOptions{lostIn: true, finish: "fenced"}, map[string]string{
			"episode 3, before A:10":               "refused PITRArchiveDivergentHistory divergent=B:3",
			"episode 3, before A:10 excluding B:3": "TargetCovered lineage=A:1-9,B:1-2 witness=A:10 (Origin) in a/mysql-bin.000004",
			"latest":                               "refused PITRArchiveSplitBrain divergent=B:3 lost=B:3",
			"latest excluding B:3":                 "ArchiveHead lineage=A:1-11,B:1-2",
			"latest excluding A:11":                "refused PITRArchiveSplitBrain divergent=B:3 lost=B:3",
		}, episodeSplitUnrecorded},
		{"b's last transaction arrives after the promotion, b never returns", episodeOptions{lagIn: true, bGone: true, finish: "fenced"}, map[string]string{
			"episode 2, before B:3":  "TargetCovered lineage=A:1-8,B:1-2 witness=B:3 (Anchored) in a/mysql-bin.000004",
			"episode 3, before A:10": "TargetCovered lineage=A:1-9,B:1-3 witness=A:10 (Origin) in a/mysql-bin.000004",
			"latest":                 "ArchiveHead lineage=A:1-11,B:1-3",
		}, nil},
		// b is demoted before a writable scan archived the file its
		// promotion sealed: b archives no file, and its record alone
		// anchors its episode.
		{"b's last transaction arrives after the promotion, b never returns, b archived no file", episodeOptions{lagIn: true, bGone: true, promotionFileOut: true, finish: "fenced"}, map[string]string{
			"episode 2, before B:3":  "TargetCovered lineage=A:1-8,B:1-2 witness=B:3 (Anchored) in a/mysql-bin.000004",
			"episode 3, before A:10": "TargetCovered lineage=A:1-9,B:1-3 witness=A:10 (Origin) in a/mysql-bin.000004",
			"latest":                 "ArchiveHead lineage=A:1-11,B:1-3",
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			compareEpisodeLayouts(t, tc.o, tc.want, tc.differ)
		})
	}
}

// episodeSplitUnrecorded are the latest-mode verdicts of the layouts in
// which a's third episode starts without B:3, when that episode has no
// record. Both layouts refuse with two heads; a's record is the evidence
// that B:3 was lost at that promotion, so only the recorded layout's
// refusal names B:3 as the set to exclude (#284).
var episodeSplitUnrecorded = map[string]string{
	"latest":                "refused PITRArchiveSplitBrain",
	"latest excluding A:11": "refused PITRArchiveSplitBrain",
}

// compareEpisodeLayouts builds the layout o twice, with a's third episode
// recorded and unrecorded, and plans every target of both (without
// exclusions, excluding B:3 and excluding A:11). The two verdicts must be
// equal, except at the targets of differ, where the unrecorded layout's
// verdict is the one stated there. want states verdicts of the recorded
// layout. Keys are "target" or "target excluding <set>", with the
// server_uuids written A, B and C.
func compareEpisodeLayouts(t *testing.T, o episodeOptions, want, differ map[string]string) {
	t.Helper()
	A, B := writerUUIDA, writerUUIDB
	var layouts [2]*episodeLayout
	for i, recorded := range []bool{true, false} {
		o := o
		o.recorded = recorded
		layouts[i] = newEpisodeLayout(t, o)
	}
	recorded, unrecorded := layouts[0], layouts[1]
	names, at := recorded.targets()
	_, unrecordedAt := unrecorded.targets()
	seen := map[string]bool{}
	for _, exclude := range []string{"", B + ":3", A + ":11"} {
		for _, name := range names {
			with := recorded.verdict(at[name], exclude)
			without := unrecorded.verdict(unrecordedAt[name], exclude)
			key := name
			if exclude != "" {
				key += " excluding " + strings.NewReplacer(A, "A", B, "B").Replace(exclude)
			}
			if stated, ok := differ[key]; ok {
				seen[key] = true
				if without != stated || without == with {
					t.Errorf("%s:\n  with the episode recorded: %s\n  unrecorded:                %s\n  want, unrecorded:          %s", key, with, without, stated)
				}
			} else if without != with {
				t.Errorf("%s:\n  with the episode recorded: %s\n  unrecorded:                %s", key, with, without)
			}
			if stated, ok := want[key]; ok {
				seen[key] = true
				if with != stated {
					t.Errorf("%s: %s, want %s", key, with, stated)
				}
			}
		}
	}
	for _, m := range []map[string]string{want, differ} {
		for key := range m {
			if !seen[key] {
				t.Errorf("no target %q in this layout", key)
			}
		}
	}
}

// Known limitation: a writable episode that no sidecar recorded is no loss
// evidence in latest mode. b is promoted again while it still holds B:3,
// which a never had while it was writable (lostIn with finish "b": a
// transaction the group lost returns with its site, which the operator
// prevents by recloning such a site first). With a's third episode
// recorded, latest mode refuses on that record, the evidence that B:3 was
// lost at that promotion, until B:3 is excluded. Without the record the
// planner restores the head, which holds B:3. Timestamp targets agree.
//
// The archive cannot decide it. The unrecorded episode's own file shows
// that a's server committed A:9-11 after a state without B:3. A read-only
// replica's file shows the same when the replica originates a transaction
// (FLUSH PRIVILEGES and its like consume a GTID under super_read_only, and
// so does any errant write) while it has yet to apply B:3, and is promoted
// later with nothing lost: the bytes say that a server wrote, not that it
// was the group's primary. Latest mode once read such a file as loss
// evidence; it then refused that healthy history and named transactions
// every server holds as the ones to exclude
// (TestArchiveWritersErrantTransactionOnAReplicaPlans, and pitrplan's
// TestLatestErrantTransactionOnALaggingReplicaLosesNothing). The promotion
// record is the evidence that a server was promoted. The sidecar writes
// one for every writable episode it observes, so an episode is unrecorded
// only when the site's sidecar was down for all of it.
//
// This test fails when the two histories start to agree.
func TestKnownLimitationUnrecordedEpisodeInLatestMode(t *testing.T) {
	compareEpisodeLayouts(t, episodeOptions{lostIn: true, finish: "b"}, map[string]string{
		"episode 3, before A:10":               "refused PITRArchiveDivergentHistory divergent=B:3",
		"episode 3, before A:10 excluding B:3": "TargetCovered lineage=A:1-9,B:1-2 witness=A:10 (Origin) in a/mysql-bin.000004",
		"episode 4, before its transaction 2":  "TargetCovered lineage=A:1-11,B:1-4 witness=B:5 (Origin) in b/mysql-bin.000003",
		"latest":                               "refused PITRArchiveDivergentHistory divergent=B:3 lost=B:3",
		"latest excluding B:3":                 "ArchiveHead lineage=A:1-11,B:1-6 lost=B:3",
		// Excluding one of the episode's own transactions does not set its
		// record aside (N1).
		"latest excluding A:11": "refused PITRArchiveDivergentHistory divergent=B:3 lost=B:3",
	}, map[string]string{
		"latest":                "ArchiveHead lineage=A:1-11,B:1-6",
		"latest excluding B:3":  "ArchiveHead lineage=A:1-11,B:1-6",
		"latest excluding A:11": "ArchiveHead lineage=A:1-11,B:1-6",
	})
}

// An errant transaction on a read-only replica that is promoted later is
// history, and nothing is lost by it: FLUSH PRIVILEGES and its like consume
// a GTID under super_read_only, and any account that may write there can
// commit one. b originates B:1 while a is the primary, and a planned
// failover to b follows; a then replicates B:1 from b. With lag, b has yet
// to apply A:6-10 when it writes B:1, its binlog rotates in between, and it
// applies them in its next file.
//
// Latest mode once read a file holding a transaction its own server
// originated as a sample of a writable server's state (as a promotion
// record is). It then refused the lagging history, naming A:6-10, which
// every server holds, as lost "at a failover to b that left no promotion
// record", and refused the other for every backup taken on b between B:1
// and the failover, with no remedy. The archive plans, with the real
// archivers' rows, as it does without that rule.
func TestArchiveWritersErrantTransactionOnAReplicaPlans(t *testing.T) {
	for _, lag := range []bool{false, true} {
		t.Run(fmt.Sprintf("lag=%v", lag), func(t *testing.T) {
			t.Parallel()
			w := newWriterArchive(t)
			A, B := writerUUIDA, writerUUIDB
			srvA := newSimServer(t, A, 101, false)
			srvB := newSimServer(t, B, 102, true)
			id := w.identity(writerGroup, w.dest)
			a := w.start("a", srvA, w.store, id)
			b := w.start("b", srvB, w.store, id)
			w.waitRecords("a", 1)
			era1 := liveTxns(A, 101, 1, 5)
			srvA.apply(era1...)
			srvB.apply(era1...)
			dump := writerDump(t, "a", 101, A+":1-5")
			var errant, more []binlogtest.Txn
			if lag {
				more = liveTxns(A, 101, 6, 10)
				srvA.apply(more...)
				time.Sleep(20 * time.Millisecond) // more than δ
				errant = liveTxns(B, 102, 1, 1)
				srvB.apply(errant...)
				srvB.rotate()
				srvB.apply(more...)
			} else {
				errant = liveTxns(B, 102, 1, 1)
				srvB.apply(errant...)
				time.Sleep(20 * time.Millisecond)
				more = liveTxns(A, 101, 6, 10)
				srvA.apply(more...)
				srvB.apply(more...)
			}
			srvA.rotate()
			w.eventually("a's file archived", func() bool { return len(w.manifest("a").Files) == 1 })
			srvA.setReadOnly(true)
			w.waitDemoted(a)
			srvB.promote(true, nil, nil)
			w.waitRecords("b", 1)
			era2 := liveTxns(B, 102, 2, 4)
			srvB.apply(era2...)
			srvA.apply(errant...)
			srvA.apply(era2...)
			srvB.rotate()
			files := 2
			if lag {
				files = 3
			}
			w.eventually("b's files archived", func() bool { return len(w.manifest("b").Files) == files })
			short := strings.NewReplacer(A, "A", B, "B")
			for _, q := range []struct {
				name    string
				T       time.Time
				exclude string
				want    string
			}{
				{"latest", time.Time{}, "", "ArchiveHead A:1-10,B:1-4"},
				{"before B:4", before(era2[2]), "", "TargetCovered A:1-10,B:1-3"},
				{"before B:2", before(era2[0]), "", "TargetCovered A:1-10,B:1"},
			} {
				plan, err := w.plan(dump, q.T, q.exclude)
				if err != nil {
					t.Errorf("%s: %s", q.name, short.Replace(err.Error()))
					continue
				}
				if got := short.Replace(fmt.Sprintf("%s %s", plan.Outcome, plan.Lineage)); got != q.want || !plan.Lost.IsEmpty() {
					t.Errorf("%s: %s lost=%s, want %s", q.name, got, plan.Lost, q.want)
				}
			}
			// A failback: a is promoted again and archives its copies, B:1
			// after A:6-10, where b's files have B:1 before them. That is
			// the order check's case, not loss evidence, and it answers as
			// it always did: two sites applied the same transactions in
			// different orders (PITRArchiveOrderInversion, whose message
			// names the errant transaction as the likely cause).
			srvB.setReadOnly(true)
			w.waitDemoted(b)
			srvA.promote(true, nil, nil)
			w.waitRecords("a", 2)
			era3 := liveTxns(A, 101, 11, 12)
			srvA.apply(era3...)
			srvB.apply(era3...)
			srvA.rotate()
			w.eventually("a's files archived", func() bool { return len(w.manifest("a").Files) == 3 })
			plan, err := w.plan(dump, time.Time{}, "")
			if ref, ok := pitrplan.RefusalOf(err); !ok || ref.Token != pitrarchive.TokenArchiveOrderInversion || !plan.Lost.IsEmpty() {
				t.Fatalf("latest after the failback: %+v %v, want PITRArchiveOrderInversion", plan, err)
			}
		})
	}
}
