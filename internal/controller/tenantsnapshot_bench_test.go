//go:build tenantbench

package controller

// The snapshot micro-benchmark of the tenant-sweep benchmark (#400, plan
// 2.7 a): the group verification snapshot read, its budget charges and the
// restriction check, driven directly against a static in-memory server
// (snapStatic, mysqldatabase_snapshot_fixture_test.go) whose rows are built
// before anything is measured. Unlike the envtest scenarios, whose process
// heap includes the in-process fake MySQL and the harness, the heap deltas
// here are the snapshot's own, so they compare with the operator's memory
// limit. It runs as BENCH_SCENARIOS=SNAP, before any envtest scenario, and
// needs no KUBEBUILDER_ASSETS on its own.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// benchSnapScenario is the scenario id that selects the micro-benchmark.
const benchSnapScenario = "SNAP"

// benchSnapResult is one micro-benchmark case.
type benchSnapResult struct {
	Case    string `json:"case"`
	Tenants int    `json:"tenants"`
	Groups  int    `json:"groups"`
	Detail  string `json:"detail"`
	Error   string `json:"error,omitempty"`

	// ChargedBytes is what the snapshot(s) hold charged after the read;
	// PeakChargedBytes the most charged at once (transient charges
	// included): what the budget limits.
	ChargedBytes     int64 `json:"chargedBytes"`
	PeakChargedBytes int64 `json:"peakChargedBytes"`
	// HeapDeltaBytes is the live heap the snapshot(s) retain, measured
	// after a full collection before and after the read: operator heap
	// only (the server's rows are baseline).
	HeapDeltaBytes int64   `json:"heapDeltaBytes"`
	EstimateRatio  float64 `json:"estimateOverHeap"`
	ReadSeconds    float64 `json:"readSeconds"`
	// VerifySeconds is verifyTenant over every tenant (password hashing
	// at 5000 rounds included), SNAP-1 only.
	VerifySeconds float64 `json:"verifySeconds,omitempty"`
	Verified      int     `json:"verified,omitempty"`

	// SNAP-11: the restriction check over every tenant, before (each
	// account's whole decoded array, the pre-#400 code path) and after
	// (the snapshot's folded index).
	CheckBeforeSeconds float64 `json:"checkRestrictionsBeforeSeconds,omitempty"`
	CheckAfterSeconds  float64 `json:"checkRestrictionsAfterSeconds,omitempty"`
	// SNAP-11b: the heap of the same columns decoded whole and kept, as
	// the snapshot did before it filtered them.
	UnfilteredHeapBytes int64 `json:"unfilteredHeapBytes,omitempty"`
	KeptRestrictions    int   `json:"keptRestrictions"`
}

// benchRunSnapshotMicro runs every SNAP case for the configured sizes and
// writes <out>/snap/results.json and <out>/snap/summary.md.
func benchRunSnapshotMicro(t *testing.T, cfg benchConfig, out string) {
	dir := filepath.Join(out, "snap")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	var results []benchSnapResult
	add := func(r benchSnapResult) {
		if r.Error != "" {
			t.Errorf("%s n=%d: %s", r.Case, r.Tenants, r.Error)
		}
		t.Logf("%s n=%d groups=%d: charged %.1f MiB (peak %.1f), heap %.1f MiB (x%.2f), read %.2fs, verify %.2fs, check before %.3fs after %.3fs, unfiltered heap %.1f MiB, kept %d",
			r.Case, r.Tenants, r.Groups, mib(r.ChargedBytes), mib(r.PeakChargedBytes), mib(r.HeapDeltaBytes), r.EstimateRatio, r.ReadSeconds,
			r.VerifySeconds, r.CheckBeforeSeconds, r.CheckAfterSeconds, mib(r.UnfilteredHeapBytes), r.KeptRestrictions)
		results = append(results, r)
	}
	for _, n := range cfg.Sizes {
		add(benchSnap1(n))
		add(benchSnap11(n))
		add(benchSnap11b(n))
		for _, k := range []int{2, 4} {
			add(benchSnap12(n, k))
		}
	}
	raw, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "results.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "summary.md"), []byte(benchSnapSummary(results)), 0o644); err != nil {
		t.Fatal(err)
	}
}

func mib(b int64) float64 { return float64(b) / (1 << 20) }

// benchSnapRead reads f's snapshot from s with a fresh, ample budget and
// measures it.
func benchSnapRead(f snapFixture, items []v1beta1.MysqlDatabase, s *snapStatic, r *benchSnapResult) *tenantSnapshot {
	b := newTenantSnapshotBudget(1 << 40)
	before := liveHeap()
	start := time.Now()
	snap, err := f.read(context.Background(), s, items, "bench-snap", b.reserve("bench-snap"))
	r.ReadSeconds = time.Since(start).Seconds()
	if err != nil {
		r.Error = err.Error()
		return nil
	}
	after := liveHeap()
	// The server's rows and the tenants are baseline: keep them live
	// through the second measurement, or their collection hides the
	// snapshot's own heap.
	runtime.KeepAlive(s)
	runtime.KeepAlive(items)
	r.ChargedBytes, r.PeakChargedBytes = snap.res.heldBytes(), snap.res.peakBytes()
	r.HeapDeltaBytes = int64(after) - int64(before)
	if r.HeapDeltaBytes > 0 {
		r.EstimateRatio = float64(r.ChargedBytes) / float64(r.HeapDeltaBytes)
	}
	for _, a := range snap.accounts {
		for _, entries := range a.restrictions {
			r.KeptRestrictions += len(entries)
		}
	}
	return snap
}

// SNAP-1: estimator calibration at scale, with ordinary restrictions.
func benchSnap1(n int) benchSnapResult {
	r := benchSnapResult{Case: "SNAP-1", Tenants: n, Groups: 1,
		Detail: "70% owner, 20% users[] on 2 hosts, 10% grants[]; 3 non-cohort restrictions per account; charged >= heap, <= 2x"}
	f := snapFixture{tenants: n, usersEvery: 5, grantsEvery: 10, noiseRestrictions: 3, hashRounds: 5000, prefix: "snap1"}
	items, desired, s := f.build()
	snap := benchSnapRead(f, items, s, &r)
	if snap == nil {
		return r
	}
	defer snap.zero()
	start := time.Now()
	for _, in := range desired {
		res, err := verifyTenant(context.Background(), snap, in)
		if err != nil {
			r.Error = err.Error()
			return r
		}
		if res.verdict == verdictVerified {
			r.Verified++
		}
	}
	r.VerifySeconds = time.Since(start).Seconds()
	if r.Verified != n {
		r.Error = fmt.Sprintf("%d of %d tenants verified", r.Verified, n)
	}
	if r.ChargedBytes < r.HeapDeltaBytes || r.ChargedBytes > 2*r.HeapDeltaBytes {
		r.Error = fmt.Sprintf("charged %d bytes for a %d-byte heap delta: outside [1x, 2x]", r.ChargedBytes, r.HeapDeltaBytes)
	}
	runtime.KeepAlive(items)
	return r
}

// SNAP-11: every tenant grants to one shared principal holding a
// restriction on every tenant's schema, the grantor 50 restrictions of its
// own: the O(N^2) restriction check before the index, against the
// indexed check.
func benchSnap11(n int) benchSnapResult {
	r := benchSnapResult{Case: "SNAP-11", Tenants: n, Groups: 1,
		Detail: fmt.Sprintf("every tenant grants to one principal holding %d cohort restrictions; grantor 50", n)}
	f := snapFixture{tenants: n, grantsEvery: 1, sharedRestrictions: n, grantorRestrictions: 50, prefix: "snap11"}
	items, desired, s := f.build()
	snap := benchSnapRead(f, items, s, &r)
	if snap == nil {
		return r
	}
	defer snap.zero()
	// Before: the whole arrays, decoded as the repair decodes them.
	full := map[mysqlAccount][]tenantRestriction{}
	decode := func(user, host string, raw any) {
		var rs []tenantRestriction
		if err := json.Unmarshal(raw.([]byte), &rs); err == nil {
			full[mysqlAccount{user: user, host: host}] = rs
		}
	}
	for _, rows := range s.managed {
		for _, row := range rows {
			decode(string(row[0].([]byte)), string(row[1].([]byte)), row[9])
		}
	}
	for _, rows := range s.granted {
		for _, row := range rows {
			decode(string(row[0].([]byte)), string(row[1].([]byte)), row[2])
		}
	}
	var grantorRs []tenantRestriction
	if err := json.Unmarshal(s.grantor[2].([]byte), &grantorRs); err != nil {
		r.Error = err.Error()
		return r
	}
	start := time.Now()
	before := 0
	for i := range desired {
		before += checkRestrictionsArrayScan(desired[i].databaseName, desired[i].status, s.lcn, snap.grantor, grantorRs, full)
	}
	r.CheckBeforeSeconds = time.Since(start).Seconds()
	start = time.Now()
	after := 0
	for _, in := range desired {
		v := &verification{snap: snap, in: in}
		v.checkRestrictions()
		if v.drift || v.unsure {
			after++
		}
	}
	r.CheckAfterSeconds = time.Since(start).Seconds()
	if before != 0 || after != 0 {
		r.Error = fmt.Sprintf("restriction verdicts differ from the fixture: %d lifts before, %d tenants judged after", before, after)
	}
	return r
}

// SNAP-11b: every managed account holds 200 restrictions on schemas
// outside the cohort. Filtering keeps none of them; the unfiltered heap is
// the same columns decoded whole and kept, as the snapshot kept them before.
func benchSnap11b(n int) benchSnapResult {
	r := benchSnapResult{Case: "SNAP-11b", Tenants: n, Groups: 1, Detail: "every managed account holds 200 non-cohort restrictions"}
	f := snapFixture{tenants: n, noiseRestrictions: 200, prefix: "snap11b"}
	items, _, s := f.build()
	snap := benchSnapRead(f, items, s, &r)
	if snap == nil {
		return r
	}
	defer snap.zero()
	before := liveHeap()
	kept := map[mysqlAccount][]tenantRestriction{}
	for _, rows := range s.managed {
		for _, row := range rows {
			var rs []tenantRestriction
			if err := json.Unmarshal(row[9].([]byte), &rs); err == nil {
				kept[mysqlAccount{user: string(row[0].([]byte)), host: string(row[1].([]byte))}] = rs
			}
		}
	}
	r.UnfilteredHeapBytes = int64(liveHeap()) - int64(before)
	runtime.KeepAlive(kept)
	runtime.KeepAlive(s)
	if r.KeptRestrictions != 0 {
		r.Error = fmt.Sprintf("the snapshot kept %d non-cohort restrictions", r.KeptRestrictions)
	}
	return r
}

// SNAP-12: k groups' snapshots read at once into one cache, as at a site
// loss: the peak the budget sees and the heap they hold together.
func benchSnap12(n, k int) benchSnapResult {
	r := benchSnapResult{Case: "SNAP-12", Tenants: n, Groups: k, Detail: fmt.Sprintf("%d groups of %d tenants read concurrently into one cache", k, n)}
	type grp struct {
		f     snapFixture
		items []v1beta1.MysqlDatabase
		s     *snapStatic
	}
	gs := make([]grp, k)
	for i := range gs {
		f := snapFixture{tenants: n, usersEvery: 5, grantsEvery: 10, noiseRestrictions: 3, prefix: fmt.Sprintf("snap12g%d", i)}
		items, _, s := f.build()
		gs[i] = grp{f: f, items: items, s: s}
	}
	b := newTenantSnapshotBudget(1 << 40)
	c := newTenantSnapshotCache(time.Now)
	before := liveHeap()
	start := time.Now()
	var wg sync.WaitGroup
	var mu sync.Mutex
	gate := make(chan struct{})
	snaps := make([]*tenantSnapshot, k)
	for i, g := range gs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-gate
			uid := types.UID(fmt.Sprintf("snap12-%d", i))
			snap, _, err := c.get(context.Background(), tenantSnapshotKey{group: uid, epoch: "epoch-new", serverUUID: g.s.uuid}, func(ctx context.Context) (*tenantSnapshot, error) {
				return g.f.read(ctx, g.s, g.items, uid, b.reserve(uid))
			})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				r.Error = err.Error()
			}
			snaps[i] = snap
		}()
	}
	close(gate)
	wg.Wait()
	r.ReadSeconds = time.Since(start).Seconds()
	after := liveHeap()
	runtime.KeepAlive(gs)
	_, used, peak := b.stats()
	r.ChargedBytes, r.PeakChargedBytes = used, peak
	r.HeapDeltaBytes = int64(after) - int64(before)
	if r.HeapDeltaBytes > 0 {
		r.EstimateRatio = float64(r.ChargedBytes) / float64(r.HeapDeltaBytes)
	}
	runtime.KeepAlive(snaps)
	c.evictAll()
	if _, used, _ := b.stats(); used != 0 {
		r.Error = fmt.Sprintf("%d bytes still charged after the cache closed", used)
	}
	return r
}

func benchSnapSummary(rs []benchSnapResult) string {
	var sb strings.Builder
	sb.WriteString("# Snapshot micro-benchmark\n\n")
	sb.WriteString("Operator heap only: the static server's rows are built before measurement. Heap is the live heap after a full GC.\n\n")
	sb.WriteString("| Case | N | Groups | Charged MiB | Peak charged MiB | Heap MiB | Charged / heap | Read s | Verify s | checkRestrictions before s | after s | Unfiltered heap MiB | Kept restrictions | Error |\n")
	sb.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rs {
		fmt.Fprintf(&sb, "| %s | %d | %d | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %.3f | %.4f | %.2f | %d | %s |\n",
			r.Case, r.Tenants, r.Groups, mib(r.ChargedBytes), mib(r.PeakChargedBytes), mib(r.HeapDeltaBytes), r.EstimateRatio,
			r.ReadSeconds, r.VerifySeconds, r.CheckBeforeSeconds, r.CheckAfterSeconds, mib(r.UnfilteredHeapBytes), r.KeptRestrictions, r.Error)
	}
	return sb.String()
}
