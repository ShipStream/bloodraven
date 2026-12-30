package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

type grantTestRecorder struct{ LastWriterRecorder }

func (grantTestRecorder) SynchronousLastWriterWrites() bool { return true }

func TestTargetPodGate_WritesAhead(t *testing.T) {
	for _, mode := range []string{"accepted", "denied", "conflict", "lost reply", "foreign", "slow", "busy lock", "source unfenced", "leadership lost", "withdraw", "no writer", "replaced", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			tm, src, db, clk := newGateTopologyManager(t)
			pollN(tm, 3)
			if mode == "no writer" {
				tm.fence.writer = lastWriter{}
			}
			fg := failoverStateFG()
			if mode == "foreign" {
				fg.Annotations[v1beta1.LastWriterAnnotation] = "someone else's record"
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err := src.SetSuperReadOnly(ctx, true); err != nil {
				t.Fatal(err)
			}
			if mode == "leadership lost" {
				tm.SetLeadershipHeldSince(func() time.Time { return time.Time{} })
			}
			c := fake.NewClientBuilder().WithScheme(failoverStateScheme(t)).WithObjects(fg).WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
					if !strings.Contains(obj.GetAnnotations()[v1beta1.LastWriterAnnotation], `"grants"`) {
						return c.Patch(ctx, obj, p, opts...)
					}
					switch mode {
					case "denied":
						return apierrors.NewForbidden(schema.GroupResource{}, fg.Name, errors.New("denied"))
					case "conflict":
						return apierrors.NewConflict(schema.GroupResource{}, fg.Name, errors.New("conflict"))
					case "slow":
						<-ctx.Done()
						return ctx.Err()
					case "source unfenced":
						if err := src.SetReadOnly(ctx, false); err != nil {
							return err
						}
					}
					if err := c.Patch(ctx, obj, p, opts...); err != nil {
						return err
					}
					switch mode {
					case "lost reply":
						return errors.New("lost reply")
					case "cancelled":
						cancel()
					case "replaced":
						next, _, _, _ := newGateTopologyManager(t)
						next.SetFailoverStateRecorder(tm.failoverState)
						next.takeFenceGate(tm)
					}
					return nil
				},
			}).Build()
			nn := client.ObjectKeyFromObject(fg)
			tm.SetFailoverStateRecorder(grantTestRecorder{NewAnnotationFailoverStateRecorderWithClock(c, c, nn, clk).(LastWriterRecorder)})
			stored := func() string {
				var cur v1beta1.MysqlFailoverGroup
				if err := c.Get(t.Context(), nn, &cur); err != nil {
					t.Fatal(err)
				}
				return cur.Annotations[v1beta1.LastWriterAnnotation]
			}
			clears, gates := 0, 0
			sess := mysql.CheckerSession(&liftHookMock{mockMySQL: db, onLift: func() {
				clears++
				if raw := stored(); !strings.Contains(raw, `"grants":[{"site":"dc2","pod":"mysql-dc2-0"`) || !strings.Contains(raw, `"by":"handoff"`) {
					t.Errorf("at first clear, stored %q", raw)
				}
			}})
			h := promoteHooks{
				gate: func(context.Context) error {
					gates++
					if mockWritable(src) {
						return errors.New("source unfenced")
					}
					return nil
				},
				granting: func(ctx context.Context, s mysql.Session, recheck func(context.Context) error) (*grantDispatch, error) {
					return tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, s, recheck)
				},
			}
			if mode == "withdraw" {
				h.guard = func() error {
					if !strings.Contains(stored(), `"grants"`) {
						t.Error("guard ran before write-ahead")
					}
					return errors.New("lost claim")
				}
			}
			if mode == "busy lock" {
				tm.failoverStateWriteMu.Lock()
				unlock := time.AfterFunc(4*time.Second, tm.failoverStateWriteMu.Unlock)
				defer func() {
					if unlock.Stop() {
						tm.failoverStateWriteMu.Unlock()
					}
				}()
			}
			start := time.Now()
			_, _, err := tm.failover.promoteVerifiedFrom(ctx, sess, nil, "dc2", nil, PromotionStageReplicaReset, h)
			if elapsed := time.Since(start); elapsed > attemptWriteBound+time.Second {
				t.Errorf("foreground blocked for %s", elapsed)
			}
			if mode == "accepted" {
				if err != nil || clears != 1 || gates != 2 || !mockWritable(db) {
					t.Fatalf("err %v, clears %d, gate calls %d", err, clears, gates)
				}
				// Retrying on the already covered pin needs neither a
				// new patch nor another source proof after the first.
				before := stored()
				clk.Advance(time.Second)
				if _, err := tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, sess, h.gate); err != nil || gates != 2 || stored() != before {
					t.Fatalf("retry: gate calls %d, err %v, record %s", gates, err, stored())
				}
				if err := tm.recordHandoffPromotion(ctx, "dc1", "dc2", ""); err != nil {
					t.Fatal(err)
				}
				j, err := decodeLastWriter(stored())
				if err != nil || len(j.Grants) != 0 || len(j.Pods) != 1 || j.Site != "dc2" || j.Pods[0].Pod != gatePod("dc2") || j.event().LastFailoverTarget != "dc2" {
					t.Fatalf("settlement: %s", stored())
				}
				return
			}
			if err == nil || clears != 0 || mockWritable(db) {
				t.Errorf("err %v, clears %d, gate calls %d", err, clears, gates)
			}
			if mode == "source unfenced" && gates != 2 {
				t.Error("did not re-prove source after the write")
			}
			if g, ok := tm.fenceHolder().fence.unrecorded["dc2"]; ok {
				t.Errorf("note survived refusal: %+v", g)
			}
			if strings.Contains(stored(), `"grants"`) {
				t.Errorf("withdrawn grant still stored: %s", stored())
			}
		})
	}
}

const grantGoldenBase = `{"v":1,"groupUID":"u","generation":0,"at":"0001-01-01T00:00:00Z","site":"dc1","pods":[{"pod":"a"}]`
const grantGolden = grantGoldenBase + `,"grants":[{"site":"dc2","pod":"b","at":"2026-12-01T11:00:00Z","by":"planned:r"}]}`

func TestLastWriterGrantEncoding(t *testing.T) {
	for _, raw := range []string{grantGoldenBase + "}", grantGolden} {
		tm, _, _, _ := newGateTopologyManager(t)
		tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "u", nil, FailoverRecord{})
		if got := writerContentKey(tm.writerContentLocked(FailoverRecord{})); got != raw {
			t.Errorf("encoded %s, want %s", got, raw)
		}
	}
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
	tm.noteWriteGrantLocked("dc2", "b", holdOwnerHandoff, clk.Now())
	if !tm.writerDirtyLocked() {
		t.Error("named grant needs a first write")
	}
}

func TestLastWriterGrantRestore(t *testing.T) {
	for _, tc := range []struct {
		name, raw, pod         string
		later, foreign, absent bool
	}{
		{name: "current", raw: grantGolden, pod: "b"},
		{name: "older than failover", raw: grantGolden, pod: "b", later: true},
		{name: "foreign predecessor", raw: grantGolden, pod: "b", foreign: true},
		{name: "unparsable", raw: "{", later: true},
		{name: "future", raw: strings.Replace(grantGolden, `"v":1`, `"v":2`, 1), later: true},
		{name: "other UID", raw: strings.Replace(grantGolden, `"u"`, `"other"`, 1), later: true, absent: true},
		{name: "other UID future version", raw: `{"v":2,"groupUID":"other"}`, later: true, absent: true},
		{name: "removed site", raw: strings.Replace(grantGolden, "dc2", "dc9", 1), absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			tm.fence.createdAt = clk.Now()
			var rec FailoverRecord
			if tc.later {
				rec = writerRecord(2, "dc1", clk.Now())
			}
			tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: tc.raw}, "u", nil, rec)
			if tc.foreign {
				prev, _, _, _ := newGateTopologyManager(t)
				prev.fence.writer.foreign = true
				prev.podLocked("dc2", "b", clk.Now()).heard = clk.Now().Add(-time.Hour)
				tm.takeFenceGate(prev)
			}
			g, ok := tm.fence.unrecorded["dc2"]
			if tc.absent {
				if len(tm.fence.unrecorded) != 0 {
					t.Errorf("restored %+v", tm.fence.unrecorded)
				}
				return
			}
			if !ok || g.pod != tc.pod {
				t.Fatalf("missing grant, got %+v", tm.fence.unrecorded)
			}
			if tc.pod != "" {
				c := tm.fence.pods["dc2"]["b"]
				if c == nil || c.heard.Before(clk.Now()) || !c.grantedAt.Equal(writerBase) {
					t.Fatalf("restored contact %+v", c)
				}
			}
		})
	}
}

func TestLastWriterGrantRetirement(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
	tm.noteWriteGrantLocked("dc2", "b", holdOwnerHandoff, clk.Now())
	tm.fence.writer.stored = grantGolden
	tm.noteEndedLocked("dc2", "b", endedLeaseExpired, clk.Now())
	tm.expireWritersLocked(clk.Now())
	if raw := writerContentKey(tm.writerContentLocked(FailoverRecord{})); !strings.Contains(raw, `"grants"`) {
		t.Errorf("lease expiry removed durable grant: %s", raw)
	}
	tm.noteEndedLocked("dc2", "b", endedTerminated, clk.Now())
	if tm.endAcknowledgedLocked("dc2", "b") {
		t.Error("ack before stored removal")
	}
	tm.SetFailoverStateRecorder(grantTestRecorder{})
	tm.fence.writer.stored = writerContentKey(tm.writerContentLocked(FailoverRecord{}))
	if !tm.endAcknowledgedLocked("dc2", "b") {
		t.Error("no ack after stored removal")
	}
	tm.noteWriteGrantLocked("dc2", "", holdOwnerHandoff, clk.Now())
	tm.observeWriterLocked("dc2", "replacement", FailoverRecord{}, clk.Now())
	if !slices.Contains(tm.fence.writer.pods, "") && !strings.Contains(writerContentKey(tm.writerContentLocked(FailoverRecord{})), `"grants"`) {
		t.Error("observation lost unknown grant")
	}
}

func TestLastWriterGrantCrossSite(t *testing.T) {
	tm, dbs, clk := newGateTopologyManagerN(t, 3)
	pollN(tm, 3)
	tm.noteWriteGrantLocked("dc2", "lost", holdOwnerHandoff, clk.Now())
	d, _, decided := tm.plannedClaimRefusalLocked(PlannedClaimRequest{RunID: "r", Target: "dc3"})
	if !decided || d.WaitReason != v1beta1.PlannedFailoverWaitPromotionInFlight || !strings.Contains(d.Message, "dc2") {
		t.Errorf("planned claim not deferred: %+v", d)
	}
	if !tm.orderedUpdateClaimRefusedLocked(tm.authorityEpoch, "dc1") {
		t.Error("ordered update admitted")
	}
	if _, err := tm.targetPodGate(t.Context(), "dc3", holdOwnerHandoff, mysql.CheckerSession(dbs[2]), nil); err == nil {
		t.Error("grant to dc3 beside dc2")
	}
	tm.forgetOtherUnrecordedGrants("dc1", "dc3")
	if tm.pendingGrantSite("") != "dc2" {
		t.Fatal("forgot an unproven third site")
	}
}

func TestLastWriterGrantAdmin(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
	tm.noteWriteGrantLocked("dc2", "lost", holdOwnerHandoff, clk.Now())
	events := record.NewFakeRecorder(10)
	tm.SetAttemptEvents(events, failoverStateFG())
	tm.noteUnprovenWriters()
	clk.Advance(2 * time.Minute)
	tm.noteUnprovenWriters()
	select {
	case msg := <-events.Events:
		if !strings.Contains(msg, "LastPrimaryPodUnproven") || !strings.Contains(msg, "--site dc2 --pod lost") {
			t.Errorf("wrong event: %s", msg)
		}
	default:
		t.Error("no event for unpolled grant site")
	}
	req := confirmPodGoneRequest{Site: "dc2", Pod: "lost"}
	before := writerContentKey(tm.writerContentLocked(FailoverRecord{}))
	j := tm.podGoneContentLocked(req)
	if !strings.Contains(before, `"grants"`) || !j.confirmed("dc2", "lost") || strings.Contains(writerContentKey(j), `"grants"`) {
		t.Errorf("confirmation must retire grant atomically: %s -> %s", before, writerContentKey(j))
	}
	tm.podGoneLocked(req)
	if _, may := tm.unrecordedGrantLocked("dc2", clk.Now()); may {
		t.Error("grant still open")
	}
}

func TestLastWriterGrantSettlement(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.noteWriteGrantLocked("dc2", "verified", holdOwnerHandoff, clk.Now())
	tm.promotedPodNoted = "dc2"
	tm.getSite("dc2").writablePod = "stale"
	seq := tm.recordPromotion(t.Context(), clk.Now(), "dc2", "", "dc1")
	if _, ok := tm.fence.unrecorded["dc2"]; !ok || seq != 0 || tm.fence.writer.site == "dc2" {
		t.Errorf("settled on stale tracker: seq=%d set=%s", seq, writerSet(tm))
	}
}

func TestLastWriterGrantCopies(t *testing.T) {
	w := lastWriter{stored: grantGolden, attempted: []writerAttempt{{value: grantGoldenBase + "}", unknown: true}}}
	if !w.mayBeStoredWithoutGrant("dc2", "b") {
		t.Fatal("unknown write without grant ignored")
	}
	w.attempted[0].value = grantGolden
	if w.mayBeStoredWithoutGrant("dc2", "b") || !w.mayBeStoredWithoutGrant("dc2", "c") {
		t.Fatal("wrong coverage across stored and unknown copies")
	}

	tm, _, clk := newGateTopologyManagerN(t, 3)
	raw := strings.Replace(grantGolden, `"grants":[`, `"grants":[{"site":"dc3","pod":"c","at":"2099-01-01T00:00:00Z","by":"handoff"},`, 1)
	tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "u", nil, FailoverRecord{})
	if g := tm.fence.unrecorded["dc3"]; !g.at.Equal(clk.Now()) || tm.writerDirtyLocked() {
		t.Fatalf("grant order or future time: %+v", g)
	}
}
