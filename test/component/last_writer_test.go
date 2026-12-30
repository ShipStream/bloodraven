package component

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// When another pod of the last primary's site may get writes (issues #415,
// #416, #417, #422 and #423): only once every pod that had them has ended, or
// can hold no lease any more. A read-only answer of such a pod is no proof,
// and what is known survives an operator restart.

// writerRig is a two-site group whose object lives in a fake API server:
// operator processes come and go, their status and annotations stay.
type writerRig struct {
	t        *testing.T
	clk      *clock.FakeClock
	client   client.Client
	fg       *v1beta1.MysqlFailoverGroup // status only
	mu       sync.Mutex
	denied   bool
	lost     bool // writes are stored, and their answers lost
	cooldown time.Duration
	store    *attemptMemStore
	updater  bool
	dc1, dc2 *mockMySQL
	sites    []mysql.Checker
	// pod is the pod dc2's sidecar speaks for, and op the running operator.
	pod string
	op  *testHarness
	// witness: dc1's sidecar runs (its MySQL is down). dc1Ends: dc1's pod is
	// deleted when it is lost, and its sidecar says that mysqld stopped, so
	// nothing but dc2's own pods holds a promotion of dc2.
	witness, dc1Ends bool
}

// syncRecorder has the polls wait for the writes they start.
type syncRecorder struct{ controller.LastWriterRecorder }

func (syncRecorder) SynchronousLastWriterWrites() bool { return true }

const writerGTID = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"

var errAPIDown = errors.New("the API server is away")

func newWriterRig(t *testing.T, cooldown time.Duration) *writerRig {
	t.Helper()
	r := &writerRig{t: t, clk: clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)), cooldown: cooldown,
		fg: durableTestGroup(nil), pod: "mysql-dc2-a",
		dc1: &mockMySQL{readOnly: false, hostname: "mysql-dc1-a", gtidExecuted: writerGTID},
		dc2: &mockMySQL{readOnly: true, hostname: "mysql-dc2-a", gtidExecuted: writerGTID}}
	r.sites = []mysql.Checker{r.dc1, r.dc2}
	scheme := runtime.NewScheme()
	if err := errors.Join(v1beta1.AddToScheme(scheme), corev1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	r.client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(r.fg.DeepCopy()).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
			r.mu.Lock()
			denied, lost := r.denied, r.lost
			r.mu.Unlock()
			if denied {
				return errAPIDown
			}
			if err := c.Patch(ctx, obj, p, opts...); err != nil || !lost {
				return err
			}
			return errAPIDown
		},
	}).Build()
	return r
}

func (r *writerRig) nn() types.NamespacedName {
	return types.NamespacedName{Namespace: r.fg.Namespace, Name: r.fg.Name}
}

func (r *writerRig) object() *v1beta1.MysqlFailoverGroup {
	r.t.Helper()
	var cur v1beta1.MysqlFailoverGroup
	if err := r.client.Get(context.Background(), r.nn(), &cur); err != nil {
		r.t.Fatal(err)
	}
	return &cur
}

func (r *writerRig) deny(v bool) {
	r.mu.Lock()
	r.denied = v
	r.mu.Unlock()
}

// start starts an operator process from what the API server holds; warm: its
// fence gate has run for long.
func (r *writerRig) start(warm bool) *testHarness {
	r.t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: attemptLogLevel}))
	cfg := controller.TopologyConfig{
		Name: "lion", Namespace: "default", Sites: defaultTwoSiteConfig(), PollInterval: int64(2 * time.Second),
		FailureThreshold: 3, RecoveryThreshold: 2, SidecarFence: gateTiming, FailoverCooldown: int64(r.cooldown),
	}
	h := &testHarness{dc1MySQL: r.dc1, dc2MySQL: r.dc2, tainter: newMockTainter(), hub: platform.NewHub(logger), dns: &mockDNS{}, logger: logger, clock: r.clk}
	fc := controller.NewFailoverControllerWithClock(logger, r.clk)
	var uc *controller.UpdateController
	if r.updater {
		uc = controller.NewUpdateControllerWithClock(fc, logger, r.clk)
	}
	h.tm = controller.NewTopologyManagerWithClock(cfg, r.sites, fc,
		uc, nil, controller.BootstrapConfig{}, h.tainter, h.hub, h.dns, logger, r.clk)
	if warm {
		h.tm.SetFenceGateCoverageForTest(r.clk.Now().Add(-time.Hour))
	}
	view := r.object()
	r.mu.Lock()
	view.Status = *r.fg.Status.DeepCopy()
	r.mu.Unlock()
	h.tm.RestoreFailoverStateForSim(view, syncRecorder{controller.NewAnnotationFailoverStateRecorderFor(r.client, r.client, r.nn(), "", r.clk).(controller.LastWriterRecorder)})
	if r.store != nil {
		h.tm.SetAttemptStore(r.store, "leader")
		if err := h.tm.RestoreAttempts(context.Background()); err != nil {
			r.t.Fatal(err)
		}
	}
	publishStatus(h.tm, r.fg, &r.mu)
	r.op = h
	return h
}

func (r *writerRig) restart(warm bool) {
	r.t.Helper()
	r.op.tm.Stop()
	r.start(warm)
}

// tick is one poll interval: the sidecars that run ask, then the operator
// polls.
func (r *writerRig) tick() {
	r.op.ask("dc2", r.pod, sidecar.FenceStateReadOnly, "", false)
	if r.witness {
		r.op.ask("dc1", "mysql-dc1-a", sidecar.FenceStateAbsent, "", false)
	}
	if r.dc1Ends && !r.dc2Writable() {
		r.op.askEnding("dc1", "mysql-dc1-a")
	}
	wasWritable := r.dc2Writable()
	r.op.tm.ServeFenceWakeForSim(context.Background())
	if !wasWritable && r.dc2Writable() {
		return // promoted on a sidecar's wake: no poll has read dc2 since
	}
	r.op.tick()
}

func (r *writerRig) dc2Writable() bool { return !r.dc2.isReadOnly() }

// failOver loses dc1 for good and ticks until dc2 was promoted. No poll has
// seen dc2 writable yet.
func (r *writerRig) failOver() {
	r.t.Helper()
	r.start(true)
	r.op.pollN(3)
	r.dc1.setError(errDown)
	for i := 0; i < 40 && !r.dc2Writable(); i++ {
		r.tick()
	}
	if !r.dc2Writable() {
		r.t.Fatal("setup: dc2 was not promoted")
	}
}

// observed has a poll see dc2 writable, on the pod that was promoted.
func (r *writerRig) observed() {
	r.t.Helper()
	r.op.tick()
	if got := r.op.tm.Status().ActiveSite; got != "dc2" {
		r.t.Fatalf("setup: active site %q, want dc2", got)
	}
}

// replaceDC2 cuts dc2's pod off, or deletes it: pod answers in its place,
// fenced at its start and holding everything.
func (r *writerRig) replaceDC2(pod string) {
	r.dc2.replacePod(podReplacement{hostname: pod})
	r.dc2.setRO(true, true)
	r.pod = pod
}

// mustStayReadOnly ticks for d and fails when dc2 is made writable.
func (r *writerRig) mustStayReadOnly(d time.Duration, why string) {
	r.t.Helper()
	start := r.clk.Now()
	for r.clk.Now().Sub(start) < d {
		r.tick()
		if r.dc2Writable() {
			r.t.Fatalf("%s got writes %s after it started: %s", r.pod, r.clk.Now().Sub(start), why)
		}
	}
}

// writableWithin ticks until dc2 is writable and returns how long it took.
func (r *writerRig) writableWithin(d time.Duration, why string) time.Duration {
	r.t.Helper()
	start := r.clk.Now()
	for !r.dc2Writable() {
		if r.clk.Now().Sub(start) > d {
			r.t.Fatalf("%s is still read-only after %s: %s", r.pod, d, why)
		}
		r.tick()
	}
	return r.clk.Now().Sub(start)
}

// ends has pod's sidecar report, as its pod is being deleted, that mysqld
// stopped, until the operator acknowledges it.
func (r *writerRig) ends(pod string) {
	r.t.Helper()
	r.dc2.mu.Lock()
	if r.dc2.hostname == pod {
		r.dc2.err = errDown
	}
	r.dc2.mu.Unlock()
	r.clk.Advance(3 * time.Second)
	for range 5 {
		if r.op.askEnding("dc2", pod).AckTerminated == pod {
			return
		}
		r.op.tm.ServeFenceWakeForSim(context.Background())
		r.clk.Advance(time.Second)
		r.op.tm.Poll(context.Background())
	}
	r.t.Fatalf("the end of %s was not acknowledged", pod)
}

// #416: dc2's pod had writes and is cut off. Whatever read-only answer of it
// the operator holds, its replacement gets no writes, however long after the
// failover cooldown: a safety net, or a grant that answer raced with, may
// have made the pod writable since. It does once the pod has ended.
func TestLastWriter_ReadOnlyAnswerLetsNoReplacementIn(t *testing.T) {
	const cooldown = 10 * time.Second // shorter than the lease bound
	for name, last := range map[string]func(r *writerRig){
		"its sidecar said read-only (a probe that spans the promotion)": func(r *writerRig) {
			r.op.ask("dc2", "mysql-dc2-a", sidecar.FenceStateReadOnly, "", false)
		},
		"its sidecar said fenced, with its safety net armed": func(r *writerRig) {
			r.op.ask("dc2", "mysql-dc2-a", sidecar.FenceStateFenced, "", false)
		},
		"the operator read it read-only": func(r *writerRig) {
			r.dc2.setRO(true, true)
			r.op.tm.Poll(context.Background())
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newWriterRig(t, cooldown)
			r.dc1Ends = true
			r.failOver()
			r.observed()
			r.clk.Advance(time.Second)
			last(r)
			r.replaceDC2("mysql-dc2-b")
			r.mustStayReadOnly(10*time.Minute, "mysql-dc2-a may still be writable")
			r.ends("mysql-dc2-a")
			r.writableWithin(30*time.Second, "mysql-dc2-a has ended")
		})
	}
}

// The other site's sidecar bounds the leases of the pods the operator does
// not hear: with it, the replacement of a pod that was cut off gets writes
// once that pod's lease has run out for certain, and not before.
func TestLastWriter_WitnessBoundsTheOldPodsLease(t *testing.T) {
	r := newWriterRig(t, 10*time.Second)
	r.witness = true
	r.failOver()
	r.observed()
	cut := r.clk.Now()
	r.replaceDC2("mysql-dc2-b")
	r.mustStayReadOnly(gateTiming.LeaseTimeout+gateTiming.FenceBudget(), "mysql-dc2-a may still hold its lease")
	r.writableWithin(90*time.Second, "no pod of dc2 can hold a lease any more")
	t.Logf("writable %s after the pod was cut off", r.clk.Now().Sub(cut))
}

// #417 and #423: the primary's pod shuts down cleanly while the other site is
// down. Its replacement gets the writes, inside the failover cooldown too,
// also when the operator restarts in between, and when the restart comes
// before the end was stored: it is not acknowledged until then, so the
// sidecar tells the next operator.
func TestLastWriter_CleanShutdownLetsTheReplacementIn(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		restart, storeAway, unpolled bool
	}{
		{name: "the same operator"},
		{name: "before a poll saw it writable, then the operator restarts", restart: true, unpolled: true},
		{name: "the operator restarts after the report", restart: true},
		{name: "the operator restarts before the end was stored", restart: true, storeAway: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newWriterRig(t, 5*time.Minute)
			r.failOver()
			if !tc.unpolled {
				r.observed()
				r.clk.Advance(20 * time.Second)
				r.op.tick()
			}
			if tc.storeAway {
				r.deny(true)
				r.clk.Advance(3 * time.Second)
				for range 3 {
					if a := r.op.askEnding("dc2", "mysql-dc2-a"); a.AckTerminated != "" {
						t.Fatal("the pod's end was acknowledged before it was stored")
					}
					r.op.tm.ServeFenceWakeForSim(context.Background())
					r.clk.Advance(time.Second)
				}
			} else {
				r.ends("mysql-dc2-a")
			}
			r.dc2.setError(errDown)
			if tc.restart {
				r.restart(false)
			}
			if tc.storeAway {
				r.deny(false)
				r.ends("mysql-dc2-a")
			}
			r.op.pollN(3)
			r.replaceDC2("mysql-dc2-b")
			// A restarted operator proves nothing about dc1 for about a
			// minute.
			took := r.writableWithin(100*time.Second, "mysql-dc2-a shut down cleanly")
			t.Logf("writable after %s", took)
			if !r.dc1.isReadOnly() && r.dc1.err == nil {
				t.Fatal("dc1 is writable too")
			}
		})
	}
}

// A shutdown report counts only of a pod that cannot start again: one that is
// not listed as being deleted (a container restart, a pod the API does not
// know) ends nothing, and a pod heard running after its report is no longer
// taken as ended.
func TestLastWriter_ShutdownReportOfALivingPodEndsNothing(t *testing.T) {
	report := func(r *writerRig, listed ...controller.ListedPod) {
		r.t.Helper()
		r.clk.Advance(3 * time.Second)
		r.op.tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{
			Site: "dc2", Pod: "mysql-dc2-a", Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(),
			Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent}, Terminating: true,
		}, controller.AuxRequest{Accepted: true, Listed: listed})
	}
	for name, act := range map[string]func(r *writerRig){
		"listed as running": func(r *writerRig) {
			report(r, controller.ListedPod{Name: "mysql-dc2-a", Site: "dc2"})
		},
		"not listed": func(r *writerRig) {
			report(r, controller.ListedPod{Name: "mysql-dc1-a", Site: "dc1"})
		},
		"heard running after it ended": func(r *writerRig) {
			r.ends("mysql-dc2-a")
			r.clk.Advance(3 * time.Second)
			r.op.ask("dc2", "mysql-dc2-a", sidecar.FenceStateUnknown, "", false)
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newWriterRig(t, 10*time.Second)
			r.failOver()
			r.observed()
			act(r)
			r.replaceDC2("mysql-dc2-b")
			r.mustStayReadOnly(10*time.Minute, "mysql-dc2-a may run again")
		})
	}
}

// #415: the read that confirms the promotion fails after the server
// acknowledged both clears. The pod that took them holds the writes: the
// answers name it, and when it is cut off before any poll read it writable,
// its replacement waits for its end, not for the failover cooldown.
func TestLastWriter_UnconfirmedPromotionNamesItsPod(t *testing.T) {
	r := newWriterRig(t, 10*time.Second)
	r.dc1Ends = true
	cand := &confirmBreakMySQL{mockMySQL: r.dc2, armed: true}
	r.sites[1] = cand
	r.failOver()
	cand.mu.Lock()
	broke := cand.broke
	cand.mu.Unlock()
	if !broke {
		t.Fatal("setup: the confirmation read did not break")
	}
	if a := r.op.tm.SidecarActiveSite(nil); a.ActiveSite != "dc2" || a.ActivePod != "mysql-dc2-a" {
		t.Errorf("the answers name %q on %q, want dc2 on the pod that acknowledged the clears", a.ActiveSite, a.ActivePod)
	}
	// Lost and back on another pod: a transition, which decides again.
	r.dc2.setError(errDown)
	r.op.pollN(4)
	r.replaceDC2("mysql-dc2-b")
	r.mustStayReadOnly(10*time.Minute, "mysql-dc2-a acknowledged the clears and may still be writable")
	r.ends("mysql-dc2-a")
	r.writableWithin(30*time.Second, "mysql-dc2-a has ended")
}

// #422: the promoted site turns read-only before any poll read it writable,
// and its peer is still down. The site makes no transition, and nothing
// decided again once the pending promotion lapsed. Its own pod is promoted
// again; a replacement waits for the end of the pod that was promoted.
func TestLastWriter_PromotionNobodySawWritableIsMadeAgain(t *testing.T) {
	t.Run("the same pod", func(t *testing.T) {
		r := newWriterRig(t, 10*time.Second)
		r.failOver()
		r.dc2.setRO(true, true)
		r.writableWithin(2*time.Minute, "the pending promotion has lapsed")
	})
	t.Run("a replacement", func(t *testing.T) {
		r := newWriterRig(t, 10*time.Second)
		r.dc1Ends = true
		r.failOver()
		r.replaceDC2("mysql-dc2-b")
		r.mustStayReadOnly(10*time.Minute, "mysql-dc2-a was promoted and may still be writable")
		r.ends("mysql-dc2-a")
		r.writableWithin(30*time.Second, "mysql-dc2-a has ended")
	})
}

// The answer of a promotion's clears is lost and the candidate's pod is
// replaced before the attempt was resolved. The replacement reads read-only
// at the watermark, which says nothing of the pod the clears went to: the
// attempt stays unresolved, also for the next operator, until that pod has
// ended.
func TestLastWriter_AttemptIsNotResolvedOnAnotherPod(t *testing.T) {
	r := newWriterRig(t, 10*time.Second)
	r.store = newAttemptMemStore()
	dc2 := newAttemptMySQL(r.dc2, attemptUUIDdc2)
	dc2.now, dc2.loseAns = r.clk.Now, true
	r.sites = []mysql.Checker{newAttemptMySQL(r.dc1, attemptUUIDdc1), dc2}
	r.failOver()
	if left := r.store.all(); len(left) == 0 {
		t.Fatal("setup: no unresolved attempt")
	}
	dc2.restart() // another server on the same data
	r.replaceDC2("mysql-dc2-b")
	r.mustStayReadOnly(5*time.Minute, "the clears went to mysql-dc2-a, which may still be writable")
	r.restart(false)
	r.mustStayReadOnly(5*time.Minute, "the clears went to mysql-dc2-a, which may still be writable")
	if left := r.store.all(); len(left) == 0 || left[0].Phase != controller.AttemptPhasePrepared {
		t.Fatalf("the attempt was resolved on another pod: %+v", left)
	}
	r.ends("mysql-dc2-a")
	r.writableWithin(2*time.Minute, "mysql-dc2-a has ended")
}

// reassertRig is a group with both sites up whose primary's pod mysql-dc1-a
// has ended: mysql-dc1-b answers, fenced, and dc2 follows.
func reassertRig(t *testing.T) *writerRig {
	t.Helper()
	r := newWriterRig(t, 0)
	r.dc2.superReadOnly = true
	r.start(true)
	r.op.pollN(3)
	r.clk.Advance(3 * time.Second)
	r.op.askEnding("dc1", "mysql-dc1-a")
	r.dc1.replacePod(podReplacement{hostname: "mysql-dc1-b"})
	r.dc1.setRO(true, true)
	return r
}

func (r *writerRig) storedWriter() string {
	r.t.Helper()
	raw := r.object().Annotations[v1beta1.LastWriterAnnotation]
	var j struct {
		Site string
		Pods []struct{ Pod string }
	}
	if err := json.Unmarshal([]byte(raw), &j); err != nil {
		r.t.Fatalf("last-writer record %q: %v", raw, err)
	}
	var pods []string
	for _, p := range j.Pods {
		pods = append(pods, p.Pod)
	}
	slices.Sort(pods)
	return j.Site + "/" + strings.Join(pods, ",")
}

// A re-assert of another pod stores that pod first, and does not lift it
// while that fails: an operator that restarted right after the lift would not
// know of it. A crash between the two leaves a pod named that was not lifted,
// which the next operator lifts.
func TestLastWriter_ReassertStoresThePodBeforeItLiftsIt(t *testing.T) {
	t.Run("the write fails", func(t *testing.T) {
		r := reassertRig(t)
		r.deny(true)
		for range 10 {
			r.op.demoted()
			r.op.tick()
			if !r.dc1.isReadOnly() {
				t.Fatal("mysql-dc1-b was lifted although the record could not be stored")
			}
		}
		r.deny(false)
		for i := 0; i < 5 && r.dc1.isReadOnly(); i++ {
			r.op.demoted()
			r.op.tick()
		}
		if r.dc1.isReadOnly() {
			t.Fatal("mysql-dc1-b was not lifted once the record could be stored")
		}
		if got := r.storedWriter(); got != "dc1/mysql-dc1-b" {
			t.Fatalf("stored last writer %s, want mysql-dc1-b", got)
		}
	})
	t.Run("the operator dies after the write", func(t *testing.T) {
		r := reassertRig(t)
		for i := 0; i < 6; i++ {
			r.op.demoted()
			r.op.tick()
			if strings.Contains(r.object().Annotations[v1beta1.LastWriterAnnotation], "mysql-dc1-b\"") && r.storedWriter() == "dc1/mysql-dc1-b" {
				break
			}
		}
		if got := r.storedWriter(); got != "dc1/mysql-dc1-b" || !r.dc1.isReadOnly() {
			t.Fatalf("setup: stored last writer %s, dc1 read-only %v; want the write alone", got, r.dc1.isReadOnly())
		}
		// mysql-dc1-c answers when the next operator starts: mysql-dc1-b may
		// have been lifted for all it knows.
		r.dc1.replacePod(podReplacement{hostname: "mysql-dc1-c"})
		r.dc1.setRO(true, true)
		r.restart(false)
		for range 5 {
			r.op.demoted()
			r.op.tick()
			if !r.dc1.isReadOnly() {
				t.Fatal("mysql-dc1-c was lifted although mysql-dc1-b may have been")
			}
		}
		// mysql-dc1-b answers again: its own writes are given back, once
		// mysql-dc1-c, heard meanwhile, can hold no lease either.
		r.dc1.replacePod(podReplacement{hostname: "mysql-dc1-b"})
		r.dc1.setRO(true, true)
		for i := 0; i < 60 && r.dc1.isReadOnly(); i++ {
			r.op.demoted()
			r.op.tick()
		}
		if r.dc1.isReadOnly() {
			t.Fatal("mysql-dc1-b was not lifted")
		}
	})
}

// The write ahead of a re-assert of mysql-dc1-b, which leaves mysql-dc1-a out,
// is stored and its answer lost. mysql-dc1-a comes back before mysql-dc1-b got
// writes: it gets them only once the store names it again, or a restarted
// operator would let mysql-dc1-b in beside it.
func TestLastWriter_LostAnswerThatLeavesThePodOut(t *testing.T) {
	r := newWriterRig(t, 0)
	r.dc2.superReadOnly = true
	r.start(true)
	r.op.pollN(3)
	r.dc1.replacePod(podReplacement{hostname: "mysql-dc1-b"})
	r.dc1.setRO(true, true)
	r.mu.Lock()
	r.lost = true
	r.mu.Unlock()
	named := func(pod string) bool {
		return strings.Contains(r.object().Annotations[v1beta1.LastWriterAnnotation], `"pod":"`+pod+`"`)
	}
	for i := 0; i < 60 && !(named("mysql-dc1-b") && !named("mysql-dc1-a")); i++ {
		r.op.demoted()
		r.op.tick()
	}
	if !named("mysql-dc1-b") || named("mysql-dc1-a") || !r.dc1.isReadOnly() {
		t.Fatalf("setup: stored %s, dc1 read-only %v", r.object().Annotations[v1beta1.LastWriterAnnotation], r.dc1.isReadOnly())
	}
	r.dc1.replacePod(podReplacement{hostname: "mysql-dc1-a"})
	r.dc1.setRO(true, true)
	r.deny(true)
	for range 40 {
		r.op.demoted()
		r.op.tick()
		if !r.dc1.isReadOnly() {
			t.Fatal("mysql-dc1-a was lifted although the stored record leaves it out")
		}
	}
	r.mu.Lock()
	r.denied, r.lost = false, false
	r.mu.Unlock()
	for i := 0; i < 60 && r.dc1.isReadOnly(); i++ {
		r.op.demoted()
		r.op.tick()
	}
	if r.dc1.isReadOnly() || !named("mysql-dc1-a") {
		t.Fatalf("mysql-dc1-a read-only %v, stored %s", r.dc1.isReadOnly(), r.object().Annotations[v1beta1.LastWriterAnnotation])
	}
}

// A process that lost its leadership without noticing holds an older set. Its
// write is refused once another process has written the record, and it lifts
// nothing on what it still believes.
func TestLastWriter_StaleProcessCannotPutItsSetBack(t *testing.T) {
	r := reassertRig(t)
	foreign := `{"v":1,"groupUID":"lion-uid","generation":9,"writer":"other","site":"dc1","pods":[{"pod":"mysql-dc1-z"}]}`
	cur := r.object()
	base := cur.DeepCopy()
	if cur.Annotations == nil {
		cur.Annotations = map[string]string{}
	}
	cur.Annotations[v1beta1.LastWriterAnnotation] = foreign
	if err := r.client.Patch(context.Background(), cur, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		r.op.demoted()
		r.op.tick()
		if !r.dc1.isReadOnly() {
			t.Fatal("the stale process lifted mysql-dc1-b")
		}
	}
	if got := r.object().Annotations[v1beta1.LastWriterAnnotation]; got != foreign {
		t.Fatalf("the stale process replaced the record: %s", got)
	}
}

// A group from before the record existed: status names the last primary's pod,
// which may still run. After an operator upgrade its replacement waits like
// after any restart, and the pod itself is given its writes back.
func TestLastWriter_UpgradeTakesThePodFromStatus(t *testing.T) {
	r := newWriterRig(t, 10*time.Second)
	r.failOver()
	r.observed()
	cur := r.object()
	base := cur.DeepCopy()
	delete(cur.Annotations, v1beta1.LastWriterAnnotation)
	if err := r.client.Patch(context.Background(), cur, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	r.replaceDC2("mysql-dc2-b")
	r.restart(false)
	r.mustStayReadOnly(5*time.Minute, "status names mysql-dc2-a as the last primary's pod")
	r.replaceDC2("mysql-dc2-a")
	r.writableWithin(30*time.Second, "mysql-dc2-a is the last primary's own pod")
}

// The candidate's pod of an unresolved attempt ends before anything else
// looked at the attempt. Its end is acknowledged only once the attempt's
// marker holds it: the sidecar then exits, and nobody tells the next operator.
func TestLastWriter_EndOfAnAttemptsPodIsStoredBeforeItIsAcknowledged(t *testing.T) {
	r := newWriterRig(t, 10*time.Second)
	r.store = newAttemptMemStore()
	dc2 := newAttemptMySQL(r.dc2, attemptUUIDdc2)
	dc2.now, dc2.loseAns = r.clk.Now, true
	r.sites = []mysql.Checker{newAttemptMySQL(r.dc1, attemptUUIDdc1), dc2}
	r.failOver()
	if len(r.store.all()) == 0 {
		t.Fatal("setup: no unresolved attempt")
	}
	stored := func() bool {
		return slices.ContainsFunc(r.store.all(), func(a controller.EmergencyAttempt) bool { return a.CandidateEnded })
	}
	r.dc2.setError(errDown)
	r.clk.Advance(3 * time.Second)
	if a := r.op.askEnding("dc2", "mysql-dc2-a"); a.AckTerminated != "" && !stored() {
		t.Fatal("the end was acknowledged before the attempt's marker held it")
	}
	r.ends("mysql-dc2-a")
	if !stored() {
		t.Fatal("the end was acknowledged and the attempt's marker does not hold it")
	}
	r.restart(false)
	dc2.restart()
	r.dc2.setError(nil)
	r.replaceDC2("mysql-dc2-b")
	r.writableWithin(3*time.Minute, "mysql-dc2-a has ended")
}

// slowRecorder never gets an answer: every write of the last-writer record
// takes as long as its context allows.
type slowRecorder struct {
	controller.LastWriterRecorder
	calls atomic.Int32
}

func (s *slowRecorder) RecordLastWriter(ctx context.Context, rec controller.FailoverRecord, w controller.LastWriterWrite) (error, error) {
	if !rec.IsZero() {
		return s.LastWriterRecorder.RecordLastWriter(ctx, rec, w)
	}
	s.calls.Add(1)
	<-ctx.Done()
	return ctx.Err(), nil
}

// An API server that does not answer holds no poll back: a write of the
// last-writer record that nothing rests on runs beside the polls, one at a
// time.
func TestLastWriter_SlowStoreHoldsNoPollBack(t *testing.T) {
	r := newWriterRig(t, 10*time.Second)
	r.start(true)
	r.op.pollN(3)
	slow := &slowRecorder{LastWriterRecorder: controller.NewAnnotationFailoverStateRecorderFor(r.client, r.client, r.nn(), "", r.clk).(controller.LastWriterRecorder)}
	r.op.tm.SetFailoverStateRecorder(slow)
	r.clk.Advance(3 * time.Second)
	r.op.askEnding("dc1", "mysql-dc1-a")
	r.dc1.setError(errDown)
	began := time.Now()
	for i := 0; i < 20 && !r.dc2Writable(); i++ {
		r.tick()
	}
	if !r.dc2Writable() {
		t.Fatal("dc2 was not promoted")
	}
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the failover took %s of real time behind the store", took)
	}
	if n := slow.calls.Load(); n != 1 {
		t.Errorf("%d writes were started beside each other, want 1", n)
	}
}

// The API goes away as soon as dc2-a becomes writable. A new process
// reaches only dc2-b, which has all the same transactions and is fenced.
func TestLastWriter_HandoffGrantSurvivesARestart(t *testing.T) {
	for _, tc := range []struct {
		name             string
		warm, end, admin bool
	}{
		{name: "cold with witness"},
		{name: "warm with witness", warm: true},
		{name: "warm with positive end", warm: true, end: true},
		{name: "administrator confirms end", warm: true, admin: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newConfirmRig(t)
			r.cooldown = 0
			r.updater = true
			r.dc2.replicaStatus = &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: defaultTwoSiteConfig()[0].Host}
			r.dc2.onUnfence = func() { r.deny(true) }
			r.start(true)
			r.op.pollN(3)
			u, err := r.op.tm.PrepareRealOrderedUpdateForSim()
			if err != nil {
				t.Fatal(err)
			}
			stop := errors.New("stop before rolling the old primary")
			err = u.Run(t.Context(), func(context.Context, string) error { return stop }, nil)
			if !r.dc2Writable() || !r.dc1.isReadOnly() || !errors.Is(err, stop) {
				t.Fatalf("setup: handoff failed %v, statements %v", err, r.dc2.statements())
			}
			// Status after the crash cannot come from the predecessor's
			// in-memory record either. Only the API snapshot survives.
			snapshot := r.object()
			if rec, _ := controller.FailoverRecordFromAnnotations(snapshot.Annotations); !rec.IsZero() {
				t.Fatal("setup: the promotion record landed")
			}
			r.op.tm.Stop()
			old := r.dc2
			r.dc2 = &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc2-b", gtidExecuted: writerGTID}
			r.sites[1], r.pod = r.dc2, r.dc2.hostname
			r.deny(false)
			r.client = fake.NewClientBuilder().WithScheme(r.client.Scheme()).WithObjects(snapshot).Build()
			r.start(tc.warm)
			start := r.clk.Now()
			for r.clk.Now().Sub(start) < gateTiming.LeaseTimeout+gateTiming.FenceBudget() {
				r.tick()
				if !r.dc1.isReadOnly() || r.dc2Writable() || old.isReadOnly() ||
					slices.Contains(r.dc1.statements(), "SetReadOnly:off") || slices.Contains(r.dc2.statements(), "SetReadOnly:off") {
					t.Fatalf("dc2-a isolated and writable, dc1 %v, dc2-b %v at %s, record %q", r.dc1.statements(), r.dc2.statements(), r.clk.Now().Sub(start), snapshot.Annotations[v1beta1.LastWriterAnnotation])
				}
			}
			switch {
			case tc.admin:
				old.setError(errDown)
				r.annotate(r.value("mysql-dc2-a"))
				r.sync()
				r.clk.Advance(2 * time.Minute)
				r.sync()
				if r.requested() || r.count(v1beta1.EventPodConfirmedGone) != 1 || len(controller.LastWriterGrants(r.object())) != 0 {
					t.Fatalf("confirmation did not retire the grant in its own write: %v, events %v", r.object().Annotations, r.events)
				}
			case tc.end:
				old.setError(errDown)
				r.ends("mysql-dc2-a")
			default:
				old.setRO(true, true) // its lease ran out while cut off
				r.witness = true
			}
			for i := 0; i < 60 && r.dc1.isReadOnly() && !r.dc2Writable(); i++ {
				r.tick()
			}
			if r.dc1.isReadOnly() == r.dc2.isReadOnly() {
				t.Fatal("expected exactly one reachable writer after exclusion")
			}
			r.tick()
			if raw := r.object().Annotations[v1beta1.LastWriterAnnotation]; strings.Contains(raw, `"grants"`) {
				t.Fatalf("grant not retired: %s", raw)
			}
		})
	}
}
