package controller

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

const keptGrantPod = "mysql-dc2-before"

const keptGrantRecord = `{"v":1,"groupUID":"test-uid-123","generation":2,"at":"2026-12-01T11:59:00Z","writer":"x","site":"dc1","pods":[{"pod":"mysql-dc1-old"}],` +
	`"grants":[{"site":"dc2","pod":"mysql-dc2-before","at":"2026-12-01T11:59:00Z","by":"handoff","clearsAcknowledgedForUID":"first"}]}`

type keptGrantRig struct {
	tm           *TopologyManager
	site0, site1 *mockMySQL
	clk          *clock.FakeClock
	logs         *bytes.Buffer
	store        *grantRecoveryStore
	legacy       bool
	dc1, dc2     bool // their sidecars report
}

// A restarted operator finds an interrupted dc1 -> dc2 handoff: dc1 fenced,
// the granted pod replaced by an equal, read-only one.
func newKeptGrantRig(t *testing.T, legacy bool) *keptGrantRig {
	t.Helper()
	tm, site0, site1, clk := newGateTopologyManager(t)
	const gtid = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"
	site0.readOnly, site0.superReadOnly, site0.gtidExecuted = true, true, gtid
	site1.readOnly, site1.superReadOnly, site1.gtidExecuted = true, true, gtid
	r := &keptGrantRig{tm: tm, site0: site0, site1: site1, clk: clk, logs: &bytes.Buffer{}, store: &grantRecoveryStore{raw: keptGrantRecord}, legacy: legacy, dc1: true, dc2: true}
	tm.logger = slog.New(slog.NewTextHandler(r.logs, nil))
	fg := newTestFG()
	fg.Annotations = map[string]string{v1beta1.LastWriterAnnotation: keptGrantRecord}
	fg.Status.ActiveSite = "dc1"
	fg.Status.FenceGate = &v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{Site: "dc1", Pod: gatePod("dc1"), ObservedAt: metav1.NewTime(clk.Now())}}
	tm.restoreFailoverRecordFrom(fg, types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, tm.logger, nil)
	tm.SetFailoverStateRecorder(r.store)
	tm.SetPodGoneLookup(func(_ context.Context, name string) (bool, error) { return name == keptGrantPod, nil })
	return r
}

func (r *keptGrantRig) step() {
	r.clk.Advance(2 * time.Second)
	r.tm.NoteLegacyEvidence(LegacyEvidence{Evidence: r.legacy, Settled: !r.legacy, Listed: []ListedPod{
		{Site: "dc1", Name: gatePod("dc1"), UID: "a"},
		{Site: "dc2", Name: gatePod("dc2"), UID: "second"},
	}})
	if r.dc1 {
		st := sidecar.FenceStateFenced
		if mockWritable(r.site0) {
			st = sidecar.FenceStateWritable
		}
		sidecarAsks(r.tm, "dc1", time.Hour, sidecar.FenceReport{State: st})
	}
	if r.dc2 {
		st := sidecar.FenceStateFenced
		if mockWritable(r.site1) {
			st = sidecar.FenceStateWritable
		}
		sidecarAsks(r.tm, "dc2", time.Hour, sidecar.FenceReport{State: st})
	}
	pollN(r.tm, 1)
}

func (r *keptGrantRig) until(limit time.Duration, ok func() bool) (time.Duration, bool) {
	start := r.clk.Now()
	for r.clk.Now().Sub(start) < limit {
		if ok() {
			return r.clk.Now().Sub(start), true
		}
		r.step()
	}
	return limit, ok()
}

func (r *keptGrantRig) tail() string {
	l := strings.Split(strings.TrimSpace(r.logs.String()), "\n")
	return strings.Join(l[max(0, len(l)-12):], "\n")
}

func (r *keptGrantRig) recover(t *testing.T) {
	t.Helper()
	if _, ok := r.until(5*time.Minute, func() bool { return mockWritable(r.site0) }); !ok {
		t.Fatalf("dc1 never recovered: %s", r.tail())
	}
	if (r.tm.legacyReassert != nil) != r.legacy {
		t.Fatalf("unexpected re-assert label: %+v", r.tm.legacyReassert)
	}
}

func (r *keptGrantRig) updateRefused() bool {
	r.tm.mu.Lock()
	defer r.tm.mu.Unlock()
	return r.tm.orderedUpdateClaimRefusedLocked(r.tm.authorityEpoch, "dc1")
}

func TestVerifyFailoverAfterKeptGrant(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "witnessed", true: "legacy"}[legacy], func(t *testing.T) {
			r := newKeptGrantRig(t, legacy)
			r.recover(t)
			for range 300 {
				r.step()
			}
			if r.updateRefused() || strings.Contains(r.store.raw, keptGrantPod) != legacy {
				t.Fatalf("unexpected maintenance or grant state after 10 min: %s", r.store.raw)
			}
			loseSite(r.site0)
			r.dc1 = false
			at, ok := r.until(time.Minute, func() bool { return mockWritable(r.site1) })
			if !ok {
				t.Fatalf("no primary after losing dc1: %s", r.tail())
			}
			t.Logf("dc2 writable after %s", at)
			for range 5 {
				r.step()
			}
			if !legacy {
				if r.tm.legacyGrant != nil || r.tm.pendingGrantSite("") != "" {
					t.Fatal("witnessed path used a legacy authorization or left a grant open")
				}
				return
			}
			if r.tm.pendingGrantSite("") != "dc2" || !strings.Contains(r.store.raw, keptGrantPod) {
				t.Fatalf("legacy candidate admission retired its grant: %s", r.store.raw)
			}
			snap := r.tm.buildSnapshot(nil)
			g := snap.LegacyFenceGrant
			if g == nil || g.Candidate != "dc2" || !slices.Contains(g.Members, LegacyFenceGrantMember{OldPrimary: "dc2", Path: legacyPathDeadline}) {
				t.Fatalf("missing candidate label: %+v", g)
			}
			fg := newTestFG()
			rec := record.NewFakeRecorder(10)
			runner := &TopologyManagerRunner{logger: testLogger(), recorder: rec, managers: make(map[types.NamespacedName]*managedTopology)}
			runner.SetManagerForTest(FailoverGroupNamespacedName(fg), r.tm)
			runner.emitKeyringPromotionEvents(fg, snap)
			events := legacyEvents(drainEvents(rec))
			if !slices.ContainsFunc(events, func(e string) bool {
				return strings.Contains(e, "deadline") && strings.Contains(e, "dc2")
			}) {
				t.Fatalf("missing emergency Warning Event: %v", events)
			}
		})
	}
}

func TestVerifyEmergencyLegacyKeepsGrant(t *testing.T) {
	r := newKeptGrantRig(t, true)
	loseSite(r.site1)
	r.dc2 = false
	if _, ok := r.until(5*time.Minute, func() bool { return mockWritable(r.site0) }); !ok || r.tm.legacyGrant == nil || r.tm.legacyReassert != nil {
		t.Fatalf("expected emergency promotion: %s", r.tail())
	}
	r.site1.setError(nil)
	r.site1.superReadOnlyErr, r.site1.superReadOnly, r.site1.readOnly = nil, true, true
	r.dc2 = true
	for range 5 {
		r.step()
	}
	_, err := r.tm.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(r.site1), nil)
	if err == nil || r.tm.pendingGrantSite("") != "dc2" || !strings.Contains(r.store.raw, keptGrantPod) {
		t.Fatalf("replacement admitted or grant lost: %v %s", err, r.store.raw)
	}
}

// A prepared emergency marker names the replacement. A flags-only
// readback must never borrow the missing pod's identity from its grant.
func TestKeptGrantCandidateMarker(t *testing.T) {
	for _, host := range []string{"mysql-dc2-a", ""} {
		t.Run("hostname="+host, func(t *testing.T) {
			f := newEatFixture(t)
			tm := f.tm
			tm.cfg.SidecarFence, tm.cfg.LegacyPossible = gateTiming, true
			tm.fence.writer = lastWriter{site: "dc1", pods: []string{gatePod("dc1")}}
			tm.restoreGrantLocked(lastWriterGrantJSON{
				Site: "dc2", Pod: keptGrantPod, By: holdOwnerHandoff, At: f.at.Add(-time.Minute), ClearsAcknowledgedForUID: "first",
			}, f.clk.Now())
			store := &grantRecoveryStore{}
			tm.SetFailoverStateRecorder(store)
			if err := tm.flushLastWriter(t.Context()); err != nil {
				t.Fatal(err)
			}
			a := f.prepared()
			a.LegacyPaths = map[string]string{"dc2": legacyPathDeadline}
			f.restore(t, a)
			f.dc2.hostname, f.dc2.readOnly, f.dc2.superReadOnly = host, false, false
			if got := f.resolve(t); got != AttemptLanded {
				t.Fatalf("recovered marker as %s", got)
			}
			tm.flushFailoverState(t.Context(), true)
			tm.detachedWork.Wait()
			if err := tm.flushLastWriter(t.Context()); err != nil {
				t.Fatal(err)
			}
			if tm.legacyGrant == nil || tm.pendingGrantSite("") != "dc2" || !strings.Contains(store.raw, keptGrantPod) ||
				!slices.Equal(tm.fence.writer.pods, []string{host}) {
				t.Fatalf("marker recovery confused the replacement and grant: %s", store.raw)
			}
		})
	}
}

func TestKeptGrantFollowerUpdate(t *testing.T) {
	r := newKeptGrantRig(t, true)
	r.recover(t)
	tm := r.tm
	tm.bootstrapCfg.ReplUser = "repl"
	r.site1.replicaStatusVal = &mysql.ReplicaStatus{SourceHost: tm.getSite("dc1").host, IORunning: true, SQLRunning: true}
	for range 5 {
		r.step()
	}
	tm.mu.Lock()
	block := tm.blockedByGrantLocked()
	tm.mu.Unlock()
	if block == "" {
		t.Fatal("planned failover admitted under a legacy label")
	}
	tm.updater = NewUpdateController(tm.failover, testLogger())
	tm.updater.tickInterval = time.Millisecond
	var rolled []string
	tm.ApplyUpdate = func(_ context.Context, site string) error {
		rolled = append(rolled, site)
		return nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tm.SetSpecDriftSites([]string{"dc1", "dc2"})
	if !tm.startUpdate(ctx) {
		t.Fatalf("follower roll refused: %s", r.tail())
	}
	tm.WaitOrderedUpdateIdleForSim()
	if !slices.Equal(rolled, []string{"dc2"}) || !mockWritable(r.site0) || mockWritable(r.site1) {
		t.Fatalf("unexpected rolls %v or change of authority: %s", rolled, r.tail())
	}
	tm.SetSpecDriftSites([]string{"dc1"})
	if tm.startUpdate(ctx) {
		tm.WaitOrderedUpdateIdleForSim()
		t.Fatal("active roll admitted while the grant was open")
	}
	tm.SetSpecDriftSites(nil)
	if tm.pendingGrantSite("") != "dc2" || !strings.Contains(r.store.raw, keptGrantPod) {
		t.Fatal("roll retired the grant")
	}
	r.legacy = false
	if _, ok := r.until(3*time.Minute, func() bool { return tm.pendingGrantSite("") == "" }); !ok {
		t.Fatalf("witness did not exclude the old pod: %s", r.tail())
	}
	// Witnessed expiry releases maintenance locally. The following
	// promotion, not the expiry itself, may change the durable record.
	if r.updateRefused() || !strings.Contains(r.store.raw, keptGrantPod) {
		t.Fatalf("unexpected state after expiry: %s", r.store.raw)
	}
	loseSite(r.site0)
	r.dc1 = false
	if _, ok := r.until(3*time.Minute, func() bool { return mockWritable(r.site1) }); !ok ||
		tm.legacyGrant != nil || strings.Contains(r.store.raw, keptGrantPod) {
		t.Fatalf("normal promotion did not retire the old grant: %s\n%s", r.store.raw, r.tail())
	}
}

func TestKeptGrantRelistedDuringPromotion(t *testing.T) {
	r := newKeptGrantRig(t, true)
	r.recover(t)
	for range 5 {
		r.step()
	}
	loseSite(r.site0)
	r.dc1 = false
	relisted := false
	r.tm.failover.simYield = func(where string) {
		if where == YieldPromotionMidForSim+":dc2" {
			relisted = true
			r.tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{{Site: "dc2", Name: keptGrantPod, UID: "first"}}})
		}
	}
	if _, ok := r.until(2*time.Minute, func() bool { return relisted }); !ok || mockWritable(r.site1) ||
		r.tm.legacyGrant != nil || r.tm.pendingGrantSite("") != "dc2" {
		t.Fatalf("relisted=%t, unexpected final gate: %s", relisted, r.tail())
	}
}

func TestKeptGrantVetoes(t *testing.T) {
	for _, tc := range []string{"unnamed", "lost reply", "no UID", "different UID", "relisted", "lookup error", "stale", "before deadline", "new hold", "unresolved attempt", "fence failed", "foreign"} {
		t.Run(tc, func(t *testing.T) {
			r := newKeptGrantRig(t, true)
			r.recover(t)
			for range 5 {
				r.step()
			}
			tm := r.tm
			k := podKey{"dc2", keptGrantPod}
			admitted := func() bool {
				var proof fenceProof
				wait, _, _ := tm.candidatePodsWait("dc2", gatePod("dc2"), false, &proof)
				return !wait
			}
			if r.updateRefused() || !admitted() {
				t.Fatal("test did not reach a valid legacy deadline")
			}
			g := tm.fence.unrecorded["dc2"]
			v := tm.fence.podLookups[k]
			switch tc {
			case "unnamed":
				g.pod = ""
			case "lost reply":
				g.sender = nil
			case "no UID":
				v.uid = ""
			case "different UID":
				v.uid = "another"
			case "stale":
				r.clk.Advance(tm.cfg.PollIntervalDuration() + time.Second)
			case "before deadline":
				tm.fence.holds["dc2"].added = r.clk.Now()
			case "new hold":
				v.token = "obsolete"
			case "unresolved attempt":
				tm.fence.attemptsUnread = true
			case "fence failed":
				tm.fence.pods["dc2"][gatePod("dc2")].failedSeen = r.clk.Now()
			case "foreign":
				tm.fence.writer.foreign = true
			}
			tm.fence.unrecorded["dc2"], tm.fence.podLookups[k] = g, v
			if tc == "relisted" {
				tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{{Site: "dc2", Name: keptGrantPod, UID: "first"}}})
			}
			if tc == "lookup error" {
				r.clk.Advance(tm.cfg.PollIntervalDuration())
				tm.SetPodGoneLookup(func(context.Context, string) (bool, error) { return false, context.DeadlineExceeded })
				tm.lookupGoneWitnessPods(t.Context())
			}
			if !r.updateRefused() || admitted() || tm.admitLegacyCandidate("dc2", gatePod("dc2")) == nil {
				t.Fatal("veto failed to block maintenance or candidate admission")
			}
		})
	}
}
