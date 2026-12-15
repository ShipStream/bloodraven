package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func budgetUsed(b *tenantSnapshotBudget) int64 {
	_, used, _ := b.stats()
	return used
}

// TestSnapshotBudgetChargeRelease: a charge that cannot fit the budget at
// all is intrinsic, one that would fit but for others' charges is
// contention; either releases the whole reservation at once; release is
// exactly once; a nil budget charges nothing.
func TestSnapshotBudgetChargeRelease(t *testing.T) {
	b := newTenantSnapshotBudget(1000)
	r1 := b.reserve("g1")
	if err := r1.charge(600); err != nil {
		t.Fatal(err)
	}
	r2 := b.reserve("g2")
	if err := r2.charge(300); err != nil {
		t.Fatal(err)
	}
	// 600 + 300 + 200 > 1000, and 300 + 200 fits alone: contention.
	if err := r2.charge(200); !errors.Is(err, errBudgetContention) {
		t.Fatalf("contention: %v", err)
	}
	if used := budgetUsed(b); used != 600 {
		t.Fatalf("a refused reservation kept its charge: used %d", used)
	}
	if err := r2.charge(1); !errors.Is(err, errBudgetContention) {
		t.Fatalf("a charge after a refusal: %v", err)
	}
	// 1001 cannot fit whatever else is held: intrinsic, and too large.
	r3 := b.reserve("g3")
	if err := r3.charge(1001); !errors.Is(err, errBudgetIntrinsic) || !errors.Is(err, errSnapshotTooLarge) {
		t.Fatalf("intrinsic: %v", err)
	}
	if err := r1.charge(300); err != nil {
		t.Fatal(err)
	}
	r1.uncharge(100)
	if used := budgetUsed(b); used != 800 {
		t.Fatalf("used %d, want 800", used)
	}
	if r1.peakBytes() != 900 || r1.heldBytes() != 800 {
		t.Fatalf("peak %d held %d", r1.peakBytes(), r1.heldBytes())
	}
	r1.release()
	r1.release()
	r1.uncharge(50)
	if limit, used, peak := b.stats(); used != 0 || limit != 1000 || peak != 900 {
		t.Fatalf("after release: limit %d used %d peak %d", limit, used, peak)
	}
	if err := r1.charge(1); err == nil {
		t.Fatal("a released reservation charged")
	}

	var none *tenantSnapshotBudget
	r := none.reserve("g")
	if err := r.charge(1 << 40); err != nil {
		t.Fatal(err)
	}
	r.release()
	if newTenantSnapshotBudget(0) != nil {
		t.Fatal("a zero limit makes a budget")
	}
	// The read maps a refusal to its error class.
	if got := snapshotOutcome(budgetError(errBudgetContention, b)); got != snapshotOutcomeOverBudget {
		t.Fatalf("contention outcome %q", got)
	}
	if got := snapshotOutcome(budgetError(errBudgetIntrinsic, b)); got != snapshotOutcomeTooLarge {
		t.Fatalf("intrinsic outcome %q", got)
	}
}

// snapBudgetFixture is a small group for the budget tests.
var snapBudgetFixture = snapFixture{tenants: 40, usersEvery: 4, grantsEvery: 3, sharedRestrictions: 10, noiseRestrictions: 5, hashRounds: 5000, prefix: "bud"}

// snapSize is what one read of f charges at its peak.
func snapSize(t *testing.T, f snapFixture) int64 {
	t.Helper()
	items, _, s := f.build()
	b := newTenantSnapshotBudget(1 << 40)
	res := b.reserve("size")
	snap, err := f.read(context.Background(), s, items, "size", res)
	if err != nil {
		t.Fatal(err)
	}
	snap.zero()
	return res.peakBytes()
}

// TestSnapshotBudgetReleasedAfterReaders: eviction while a verification
// holds the snapshot releases the budget only once the verification lets
// go (zero waits for readers).
func TestSnapshotBudgetReleasedAfterReaders(t *testing.T) {
	items, _, s := snapBudgetFixture.build()
	b := newTenantSnapshotBudget(1 << 30)
	clock := &vfClock{t: time.Unix(s.now, 0)}
	c, _ := newTestSnapshotCache(clock)
	key := tenantSnapshotKey{group: "g", epoch: "epoch-new", serverUUID: s.uuid}
	snap, _, err := c.get(context.Background(), key, func(ctx context.Context) (*tenantSnapshot, error) {
		return snapBudgetFixture.read(ctx, s, items, "g", b.reserve("g"))
	})
	if err != nil {
		t.Fatal(err)
	}
	held := budgetUsed(b)
	if held == 0 || held != snap.res.heldBytes() {
		t.Fatalf("used %d, snapshot holds %d", held, snap.res.heldBytes())
	}
	if snap.cohortKeys != nil || snap.res.peakBytes() <= held {
		t.Fatal("the transient cohort keys were not dropped and returned")
	}
	if !snap.acquire() {
		t.Fatal("acquire")
	}
	done := make(chan struct{})
	go func() { c.evict("g"); close(done) }()
	select {
	case <-done:
		t.Fatal("eviction released a snapshot in use")
	case <-time.After(50 * time.Millisecond):
	}
	if budgetUsed(b) != held {
		t.Fatal("the budget was released before the verification let go")
	}
	snap.release()
	<-done
	if used := budgetUsed(b); used != 0 {
		t.Fatalf("used %d after eviction", used)
	}
}

// TestSnapshotStoreDeclinedIsZeroed: a result the cache does not keep
// (an epoch the group has moved past, one already past its TTL, one that
// came with an error, one that finished after the cache closed) is zeroed,
// releasing its budget, and its callers cannot acquire it.
func TestSnapshotStoreDeclinedIsZeroed(t *testing.T) {
	items, _, s := snapBudgetFixture.build()
	b := newTenantSnapshotBudget(1 << 30)
	read := func() *tenantSnapshot {
		snap, err := snapBudgetFixture.read(context.Background(), s, items, "g", b.reserve("g"))
		if err != nil {
			t.Fatal(err)
		}
		return snap
	}
	check := func(name string, snap *tenantSnapshot) {
		t.Helper()
		if !snap.evicted || snap.acquire() {
			t.Fatalf("%s: the declined snapshot is usable", name)
		}
		if used := budgetUsed(b); used != 0 {
			t.Fatalf("%s: used %d", name, used)
		}
	}
	clock := &vfClock{t: time.Unix(s.now, 0)}

	c, _ := newTestSnapshotCache(clock)
	if !c.noteAuthority("g", tk("E1", 10)) || !c.noteAuthority("g", tk("E2", 20)) {
		t.Fatal("admission")
	}
	snap := read()
	c.store(tenantSnapshotKey{group: "g", epoch: "E1", serverUUID: s.uuid}, snap, nil)
	check("stale epoch", snap)

	c, _ = newTestSnapshotCache(clock)
	snap = read()
	clock.add(tenantSnapshotTTL)
	c.store(tenantSnapshotKey{group: "g", epoch: "E", serverUUID: s.uuid}, snap, nil)
	check("expired", snap)

	snap = read()
	c.store(tenantSnapshotKey{group: "g", epoch: "E", serverUUID: s.uuid}, snap, errors.New("boom"))
	check("with an error", snap)

	c, _ = newTestSnapshotCache(clock)
	c.evictAll()
	snap = read()
	snap.startedAt = clock.now()
	c.store(tenantSnapshotKey{group: "g", epoch: "E", serverUUID: s.uuid}, snap, nil)
	check("closed", snap)
	if len(c.entries) != 0 {
		t.Fatal("a closed cache was repopulated")
	}
}

// TestSnapshotBudgetPartialAndCancelled: every way a read can end without
// a cached snapshot returns its whole charge.
func TestSnapshotBudgetPartialAndCancelled(t *testing.T) {
	items, _, s := snapBudgetFixture.build()
	b := newTenantSnapshotBudget(1 << 30)

	// Mid-stream failure (after accounts were charged).
	s.failOn = "SCHEMA_PRIVILEGES"
	if _, err := snapBudgetFixture.read(context.Background(), s, items, "g", b.reserve("g")); err == nil {
		t.Fatal("no failure")
	}
	if used := budgetUsed(b); used != 0 {
		t.Fatalf("partial read kept %d bytes", used)
	}
	s.failOn = ""

	// The cache's lifetime ends while the read is in flight.
	clock := &vfClock{t: time.Unix(s.now, 0)}
	c, _ := newTestSnapshotCache(clock)
	life, stop := context.WithCancel(context.Background())
	c.life = life
	s.delay = 20 * time.Millisecond
	started := make(chan struct{})
	var once sync.Once
	errc := make(chan error, 1)
	go func() {
		_, _, err := c.get(context.Background(), tenantSnapshotKey{group: "g", epoch: "e", serverUUID: s.uuid}, func(ctx context.Context) (*tenantSnapshot, error) {
			once.Do(func() { close(started) })
			return snapBudgetFixture.read(ctx, s, items, "g", b.reserve("g"))
		})
		errc <- err
	}()
	<-started
	time.Sleep(30 * time.Millisecond)
	stop()
	c.evictAll()
	if err := <-errc; err == nil {
		t.Fatal("a cancelled read succeeded")
	}
	if used := budgetUsed(b); used != 0 {
		t.Fatalf("cancelled read kept %d bytes", used)
	}

	// A fill that completes after the cache closed: zeroed by store.
	s.delay = 0
	snap, _, err := c.get(context.Background(), tenantSnapshotKey{group: "g2", epoch: "e", serverUUID: s.uuid}, func(ctx context.Context) (*tenantSnapshot, error) {
		return snapBudgetFixture.read(context.Background(), s, items, "g2", b.reserve("g2"))
	})
	if err != nil || snap == nil || !snap.evicted {
		t.Fatalf("late fill: err %v snap %v", err, snap)
	}
	if used := budgetUsed(b); used != 0 {
		t.Fatalf("late fill kept %d bytes", used)
	}
}

// TestSnapshotHeadroomPrecheck: a group whose last read needed more than
// the budget has free is refused before any SQL, as a wait; a group with
// no history always starts.
func TestSnapshotHeadroomPrecheck(t *testing.T) {
	items, _, s := snapBudgetFixture.build()
	size := snapSize(t, snapBudgetFixture)
	b := newTenantSnapshotBudget(2 * size)
	clock := &vfClock{t: time.Unix(s.now, 0)}
	c, _ := newTestSnapshotCache(clock)
	key := tenantSnapshotKey{group: "g", epoch: "e", serverUUID: s.uuid}
	snap, _, err := c.get(context.Background(), key, func(ctx context.Context) (*tenantSnapshot, error) {
		if err := c.admitRead("g", b); err != nil {
			return nil, err
		}
		return snapBudgetFixture.read(ctx, s, items, "g", b.reserve("g"))
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.lastCharge["g"] != size {
		t.Fatalf("lastCharge %d, want %d", c.lastCharge["g"], size)
	}
	other := b.reserve("other")
	if err := other.charge(size / 2); err != nil {
		t.Fatal(err)
	}
	// size (held by g's cached snapshot) + size/2 + size > 2 size.
	before := s.queries.Load()
	err = c.admitRead("g", b)
	if snapshotOutcome(err) != snapshotOutcomeOverBudget || !errors.Is(err, errBudgetContention) {
		t.Fatalf("precheck: %v", err)
	}
	if s.queries.Load() != before {
		t.Fatal("the precheck sent SQL")
	}
	if err := c.admitRead("fresh", b); err != nil {
		t.Fatalf("a group without history was refused: %v", err)
	}
	if err := c.admitRead("g", nil); err != nil {
		t.Fatalf("no budget: %v", err)
	}
	c.evict("g")
	if err := c.admitRead("g", b); err != nil {
		t.Fatalf("refused with headroom: %v", err)
	}
	c.forgetGroup("g")
	if _, ok := c.lastCharge["g"]; ok {
		t.Fatal("forgetGroup kept the charge history")
	}
	other.release()
	_ = snap
}

// TestSnapshotOverBudgetBacksOffWithJitter: contention is a wait on the
// group's doubling back-off, jittered, never cached as too large.
func TestSnapshotOverBudgetBacksOffWithJitter(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	c, _ := newTestSnapshotCache(clock)
	var jittered []time.Duration
	c.jitter = func(d time.Duration) time.Duration { jittered = append(jittered, d); return d + time.Second }
	key := tenantSnapshotKey{group: "g", epoch: "e", serverUUID: "u"}
	b := newTenantSnapshotBudget(100)
	fills := 0
	over := func(context.Context) (*tenantSnapshot, error) {
		fills++
		return nil, budgetError(errBudgetContention, b)
	}
	for range 3 {
		_, _, err := c.get(context.Background(), key, over)
		if snapshotOutcome(err) != snapshotOutcomeOverBudget || errors.Is(err, errSnapshotTooLarge) {
			t.Fatalf("outcome %v", err)
		}
		f := c.failures["g"]
		clock.add(f.ttl)
	}
	if fills != 3 || !slices.Equal(jittered, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second}) {
		t.Fatalf("fills %d back-offs %v", fills, jittered)
	}
	for range 100 {
		if d := overBudgetJitter(10 * time.Second); d < 8*time.Second || d > 12*time.Second {
			t.Fatalf("jitter %v outside ±20%%", d)
		}
	}
}

// TestSnapshotBudgetSiteLossConverges: four groups fail over at once
// through a budget of 1.5 snapshots. Contention never fails a group for
// good: each refused read releases its charge at once, so one read
// completes per round at least, and a group whose sweep drained gives its
// budget back. Every group is verified within a bounded number of rounds
// and nothing stays charged.
func TestSnapshotBudgetSiteLossConverges(t *testing.T) {
	const groups = 4
	size := snapSize(t, snapBudgetFixture)
	b := newTenantSnapshotBudget(size * 3 / 2)
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	c, _ := newTestSnapshotCache(clock)
	type grp struct {
		uid     types.UID
		items   []v1beta1.MysqlDatabase
		desired []tenantDesired
		s       *snapStatic
	}
	var gs []grp
	for i := range groups {
		items, desired, s := snapBudgetFixture.build()
		s.delay = time.Millisecond // overlap the reads
		s.clock = clock.now
		gs = append(gs, grp{uid: types.UID(fmt.Sprintf("g%d", i)), items: items, desired: desired, s: s})
	}
	verified := make([]bool, groups)
	overBudget := 0
	rounds := 0
	for ; rounds < 12 && slices.Contains(verified, false); rounds++ {
		var mu sync.Mutex
		var wg sync.WaitGroup
		var drained []types.UID
		for i, g := range gs {
			if verified[i] {
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				key := tenantSnapshotKey{group: g.uid, epoch: "epoch-new", serverUUID: g.s.uuid}
				snap, _, err := c.get(context.Background(), key, func(ctx context.Context) (*tenantSnapshot, error) {
					if err := c.admitRead(g.uid, b); err != nil {
						return nil, err
					}
					return snapBudgetFixture.read(ctx, g.s, g.items, g.uid, b.reserve(g.uid))
				})
				mu.Lock()
				defer mu.Unlock()
				switch {
				case snapshotOutcome(err) == snapshotOutcomeOverBudget:
					overBudget++
				case err != nil:
					t.Errorf("group %s: %v", g.uid, err)
				case snap.acquire():
					for j, in := range g.desired {
						if res, err := verifyTenant(context.Background(), snap, in); err != nil || res.verdict != verdictVerified {
							t.Errorf("group %s tenant %d: %v %v %q", g.uid, j, err, res.verdict, res.findings)
						}
					}
					snap.release()
					verified[i] = true
					drained = append(drained, g.uid)
				}
			}()
		}
		wg.Wait()
		if _, used, _ := b.stats(); used > b.limit {
			t.Fatalf("used %d over the limit %d", used, b.limit)
		}
		for _, uid := range drained {
			c.evict(uid) // the group's sweep drained
		}
		clock.add(2 * tenantVerifyWaitMax)
	}
	if slices.Contains(verified, false) {
		t.Fatalf("not converged after %d rounds: %v", rounds, verified)
	}
	if overBudget == 0 {
		t.Fatal("the budget never refused a read: the test does not contend")
	}
	if _, used, peak := b.stats(); used != 0 || peak > b.limit {
		t.Fatalf("used %d peak %d limit %d", used, peak, b.limit)
	}
	t.Logf("snapshot %d bytes, budget %d, %d rounds, %d overBudget refusals", size, b.limit, rounds, overBudget)
}

// restrictionCheckInput is what checkRestrictions reads of a tenant.
func restrictionCheckInput(m *v1beta1.MysqlDatabase) tenantDesired {
	return tenantDesired{uid: m.UID, databaseName: m.Spec.DatabaseName, status: &m.Status}
}

// TestSnapshotEstimatorCalibration pins the estimator against the heap a
// synthetic snapshot really retains: the charged bytes are never under the
// measured live heap delta and at most twice it. The map-entry constant
// (snapshotMapEntryOverhead) is the one this pins.
func TestSnapshotEstimatorCalibration(t *testing.T) {
	for _, f := range []snapFixture{
		{tenants: 3000, usersEvery: 5, grantsEvery: 10, prefix: "cal"},
		{tenants: 3000, usersEvery: 5, grantsEvery: 1, sharedRestrictions: 3000, prefix: "calshared"},
		{tenants: 1000, usersEvery: 2, grantsEvery: 2, sharedRestrictions: 200, noiseRestrictions: 50, grantorRestrictions: 20, lcn: 1, prefix: "calnoise"},
	} {
		t.Run(f.prefix, func(t *testing.T) {
			items, _, s := f.build()
			db := s.db()
			defer db.Close()
			conn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			b := newTenantSnapshotBudget(1 << 40)
			before := liveHeap()
			cohort := buildTenantSnapshotCohort(items, "epoch-new")
			snap, err := readTenantSnapshotCharged(context.Background(), conn, cohort, "cal", "epoch-new", s.uuid, time.Unix(s.now, 0), b.reserve("cal"))
			if err != nil {
				t.Fatal(err)
			}
			after := liveHeap()
			measured := int64(after) - int64(before)
			charged := snap.res.heldBytes()
			runtime.KeepAlive(snap)
			runtime.KeepAlive(items)
			t.Logf("charged %d bytes, measured %d (ratio %.2f)", charged, measured, float64(charged)/float64(measured))
			if charged < measured || charged > 2*measured {
				t.Fatalf("charged %d bytes for %d measured: outside [1x, 2x]", charged, measured)
			}
		})
	}
}

// liveHeap is the live heap after a full collection.
func liveHeap() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// FuzzDecodeCohortRestrictionsParity: the snapshot's streaming decode is
// undecodable exactly when the repair's json.Unmarshal fails, and keeps
// exactly the entries of the repair's decode that the filter accepts, in
// column order per key.
func FuzzDecodeCohortRestrictionsParity(f *testing.F) {
	for _, seed := range []string{
		`[]`, `null`, ``, ` `, `[`, `]`, `{}`, `"x"`, `1`, `true`, `[] []`, `[] x`, `[null]`, `[1]`, `[{}]`,
		`[{"Database":"app_db","Privileges":["SELECT"]}]`,
		`[{"Database":"app\\_db","Privileges":["SELECT","INSERT"]},{"Database":"zzz","Privileges":["DROP"]}]`,
		`[{"Database":"APP\\_DB","Privileges":["SELECT"]}, {"database":"app_db"}]`,
		`[{"Database":5}]`, `[{"Database":"x","Privileges":"SELECT"}]`, `[{"Database":"app_db"} {"Database":"x"}]`,
		`[{"Database":"app_db",}]`, `[{"Database":"app_db","Privileges":[null]}]`, `[{"Database":"zzz"},{"Database":1}]`,
		`  [ {"Database" : "app_db" , "Privileges" : [ "SELECT" ] } ]  `, `[{"Database":"app_db","Extra":{"a":[1,2]}}]`,
		`[{"Database":"app_db"}]`, `[{"Database":"app_db","Database":"zzz"}]`, "[\"\xff\"]", `[1e999]`,
	} {
		f.Add([]byte(seed), false)
		f.Add([]byte(seed), true)
	}
	keys := []string{"app_db", `app\_db`, "x"}
	f.Fuzz(func(t *testing.T, raw []byte, fold bool) {
		keep := func(k string) bool { return slices.Contains(keys, k) }
		got, undecodable, oversized := decodeCohortRestrictions(raw, fold, keep, 1<<20)
		if len(raw) > 1<<20 {
			if !oversized {
				t.Fatal("not oversized")
			}
			return
		}
		var all []tenantRestriction
		err := json.Unmarshal(raw, &all)
		if (err != nil) != undecodable {
			t.Fatalf("json.Unmarshal error %v, undecodable %v (raw %q)", err, undecodable, raw)
		}
		if err != nil {
			if got != nil {
				t.Fatal("an undecodable column kept entries")
			}
			return
		}
		want := map[string][]tenantRestriction{}
		for _, r := range all {
			k := restrictionKey(fold, r.Database)
			if keep(k) {
				want[k] = append(want[k], r)
			}
		}
		if len(want) == 0 {
			want = nil
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("kept %#v, want %#v (raw %q)", got, want, raw)
		}
	})
}

func TestDecodeCohortRestrictionsOversized(t *testing.T) {
	raw := snapRestrictionsJSON([]string{"app_db"})
	if _, undecodable, oversized := decodeCohortRestrictions(raw, false, func(string) bool { return true }, len(raw)-1); !oversized || undecodable {
		t.Fatal("a column over the cap must be oversized, not undecodable")
	}
	if got, _, oversized := decodeCohortRestrictions(raw, false, func(string) bool { return true }, len(raw)); oversized || len(got["app_db"]) != 1 {
		t.Fatal("a column at the cap is decoded")
	}
}

// TestRestrictionKeyShared: the repair's scope, the snapshot's index and
// the SCHEMA_PRIVILEGES row key fold names with one function.
func TestRestrictionKeyShared(t *testing.T) {
	for _, lcn := range []int{0, 1, 2} {
		for _, db := range []string{"app_db", "App_DB", `APP\_DB`, "x%y", "plain"} {
			scope, _ := newTenantRestrictionScope("app_db", nil, lcn)
			if scope.key(db) != restrictionKey(lcn != 0, db) {
				t.Fatalf("scope key differs for %q at lcn %d", db, lcn)
			}
			if _, schema := grantRowKey(mysqlAccount{}, db, lcn); schema != restrictionKey(lcn != 0, db) {
				t.Fatalf("grant row key differs for %q at lcn %d", db, lcn)
			}
		}
	}
	if keys := tenantRestrictionKeys("App_Db", true); !slices.Equal(keys, []string{"app_db", `app\_db`}) {
		t.Fatalf("keys %q", keys)
	}
	if keys := tenantRestrictionKeys("plain", false); !slices.Equal(keys, []string{"plain"}) {
		t.Fatalf("keys %q", keys)
	}
}

// checkRestrictionsArrayScan is checkRestrictions as it was before the
// index: every recorded account's whole decoded array judged by decide. It
// is the reference TestCheckRestrictionsIndexed compares with, and the
// "before" of the benchmark's restriction-check CPU (SNAP-11).
func checkRestrictionsArrayScan(databaseName string, st *v1beta1.MysqlDatabaseStatus, lcn int, grantor mysqlAccount,
	grantorRestrictions []tenantRestriction, accounts map[mysqlAccount][]tenantRestriction) (lifts int) {
	scope, _ := newTenantRestrictionScope(databaseName, grantorRestrictions, lcn)
	for _, account := range recordedTenantAccounts(st) {
		restrictions, ok := accounts[account]
		if !ok {
			continue
		}
		self := account.user == grantor.user && account.host == strings.ToLower(grantor.host)
		lifts += len(liftableRestrictions(scope, grantor, account, restrictions, self))
	}
	return lifts
}

// TestCheckRestrictionsIndexed: the indexed check reaches the array scan's
// verdict for every tenant over a table of restriction shapes, folded and
// not, and the repair (live) agrees with both.
func TestCheckRestrictionsIndexed(t *testing.T) {
	cases := []struct {
		name    string
		lcn     int64
		grantor string
		shared  string // the shared principal's restrictions
		owner   string // tenant t0's owner's restrictions
	}{
		{name: "none", grantor: "[]"},
		{name: "shared lift on t1", grantor: "[]", shared: `[{"Database":"t0_db","Privileges":["SELECT"]},{"Database":"t1\\_db","Privileges":["SELECT"]}]`},
		{name: "shared real only", grantor: "[]", shared: `[{"Database":"t0_db","Privileges":["SELECT"]},{"Database":"t1_db","Privileges":["SELECT"]},{"Database":"t2_db","Privileges":["SELECT"]}]`},
		{name: "grantor blocks t1", grantor: `[{"Database":"t1\\_db","Privileges":["SELECT"]},{"Database":"zz","Privileges":["SELECT"]}]`, shared: `[{"Database":"t1\\_db","Privileges":["SELECT"]}]`},
		{name: "folded", lcn: 1, grantor: "[]", shared: `[{"Database":"T2\\_DB","Privileges":["SELECT"]}]`, owner: `[{"Database":"T0\\_Db","Privileges":["INSERT"]}]`},
		{name: "folded lcn 2", lcn: 2, grantor: "[]", owner: `[{"Database":"T0\\_DB","Privileges":["INSERT"]}]`},
		{name: "case without folding", grantor: "[]", owner: `[{"Database":"T0\\_DB","Privileges":["INSERT"]}]`},
		{name: "owner lift plus noise", grantor: "[]", owner: `[{"Database":"other","Privileges":["SELECT"]},{"Database":"t0\\_db","Privileges":["SELECT","SUPER"]},{"Database":"t0\\_db","Privileges":["INSERT"]}]`},
		{name: "invalid privilege only", grantor: "[]", owner: `[{"Database":"t0\\_db","Privileges":["SUPER"]}]`},
		{name: "undecodable shared", grantor: "[]", shared: `[{"Database":1}]`},
		{name: "undecodable grantor", grantor: `{`, shared: `[{"Database":"t1\\_db","Privileges":["SELECT"]}]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newVFServer()
			s.lcn = tc.lcn
			s.grantorRestrictions = tc.grantor
			var tenants []v1beta1.MysqlDatabase
			for i := range 3 {
				owner := fmt.Sprintf("t%d_own", i)
				u := vfUser{user: owner, host: "%", plugin: "caching_sha2_password", expired: "N"}
				if i == 0 {
					u.restrictions = tc.owner
				}
				s.users = append(s.users, u)
				m := cohortTenant(fmt.Sprintf("t%d", i), fmt.Sprintf("t%d_db", i), owner, "shared")
				m.Status.DatabaseCreated = true
				m.Status.AppliedGrants = []string{owner, "shared"}
				tenants = append(tenants, m)
			}
			s.users = append(s.users, vfUser{user: "shared", host: "%", restrictions: tc.shared})
			snap, err := readVF(t, s, tenants...)
			if err != nil {
				t.Fatal(err)
			}
			// The reference: whole arrays, decoded as the repair decodes.
			full := map[mysqlAccount][]tenantRestriction{}
			for _, u := range s.users {
				var rs []tenantRestriction
				if err := json.Unmarshal([]byte(orEmptyJSON(u.restrictions)), &rs); err == nil {
					full[mysqlAccount{user: u.user, host: u.host}] = rs
				}
			}
			var grantorRs []tenantRestriction
			grantorBad := json.Unmarshal([]byte(tc.grantor), &grantorRs) != nil
			for i := range tenants {
				m := &tenants[i]
				v := &verification{snap: snap, in: restrictionCheckInput(m)}
				v.checkRestrictions()
				want := 0
				if !grantorBad {
					want = checkRestrictionsArrayScan(m.Spec.DatabaseName, &m.Status, int(tc.lcn), snap.grantor, grantorRs, full)
				}
				if v.drift != (want > 0) {
					t.Fatalf("%s: indexed drift %v, array scan %d lifts (%q)", m.Spec.DatabaseName, v.drift, want, v.findings)
				}
				// The repair, live, issues a lift exactly when the
				// verifier reports drift.
				s.mu.Lock()
				s.execs = nil
				s.mu.Unlock()
				db := s.db()
				(&MysqlDatabaseReconciler{Recorder: record.NewFakeRecorder(64)}).repairTenantRestrictions(context.Background(), db, m)
				db.Close()
				if (len(s.execs) > 0) != v.drift {
					t.Fatalf("%s: repair issued %q, verifier drift %v", m.Spec.DatabaseName, s.execs, v.drift)
				}
			}
		})
	}
}

// TestCheckRestrictionsOversizedInconclusive: a column over the per-column
// limit is never undecodable: the account (or, for the operator's own
// account, every tenant) is inconclusive, and the operator's own oversized
// account is skipped as the repair skips it.
func TestCheckRestrictionsOversizedInconclusive(t *testing.T) {
	defer func(old int) { tenantSnapshotLimits.restrictionColumnBytes = old }(tenantSnapshotLimits.restrictionColumnBytes)
	tenantSnapshotLimits.restrictionColumnBytes = 64
	big := `[{"Database":"zzz_this_is_long","Privileges":["SELECT"]},{"Database":"t0\\_db","Privileges":["SELECT"]}]`
	for _, tc := range []struct {
		name, grantor, shared string
		want                  tenantVerdict
	}{
		{"account", "[]", big, verdictInconclusive},
		{"grantor", big, "[]", verdictInconclusive},
		{"within the limit", "[]", `[{"Database":"t0\\_db","Privileges":["SELECT"]}]`, verdictDrift},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newVFServer()
			s.grantorRestrictions = tc.grantor
			s.users = []vfUser{{user: "t0_own", host: "%"}, {user: "shared", host: "%", restrictions: tc.shared}}
			m := cohortTenant("t0", "t0_db", "t0_own", "shared")
			m.Status.DatabaseCreated = true
			m.Status.AppliedGrants = []string{"t0_own", "shared"}
			snap, err := readVF(t, s, m)
			if err != nil {
				t.Fatal(err)
			}
			if a := snap.account("shared", "%"); a.restrictionsUndecodable {
				t.Fatal("an oversized column was reported undecodable")
			}
			in := restrictionCheckInput(&m)
			v := &verification{snap: snap, in: in}
			v.checkRestrictions()
			got := v.result().verdict
			if got != tc.want {
				t.Fatalf("verdict %v, want %v (%q)", got, tc.want, v.findings)
			}
		})
	}
	// The operator's own account: the repair never reads it.
	s := newVFServer()
	s.users = []vfUser{{user: "bloodraven", host: "%", restrictions: big}}
	m := cohortTenant("t0", "t0_db", "bloodraven")
	m.Status.DatabaseCreated = true
	snap, err := readVF(t, s, m)
	if err != nil {
		t.Fatal(err)
	}
	v := &verification{snap: snap, in: restrictionCheckInput(&m)}
	v.checkRestrictions()
	if v.unsure || v.drift {
		t.Fatalf("the operator's own oversized account was judged: %q", v.findings)
	}
}
