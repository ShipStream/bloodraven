package controller

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// peerTestQueue records what the peer handler enqueues. Only Add and AddAfter
// are used by the handler; anything else hits the nil embedded interface.
type peerTestQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	mu    sync.Mutex
	added []string
	after map[string]time.Duration
}

func newPeerTestQueue() *peerTestQueue {
	return &peerTestQueue{after: map[string]time.Duration{}}
}

func (q *peerTestQueue) Add(r reconcile.Request) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.added = append(q.added, r.Name)
}

func (q *peerTestQueue) AddAfter(r reconcile.Request, d time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.after[r.Name] = d
}

// woken is every name enqueued, immediately or later.
func (q *peerTestQueue) woken() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := slices.Clone(q.added)
	for n := range q.after {
		out = append(out, n)
	}
	sort.Strings(out)
	return slices.Compact(out)
}

func (q *peerTestQueue) reset() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.added = nil
	q.after = map[string]time.Duration{}
}

// peerCR is a settled Ready tenant on group main.
func peerCR(name, owner string, mutate ...func(*v1beta1.MysqlDatabase)) *v1beta1.MysqlDatabase {
	m := &v1beta1.MysqlDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: arbNamespace, Generation: 1, ResourceVersion: "1",
			CreationTimestamp: metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))},
		Spec: v1beta1.MysqlDatabaseSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "main"},
			DatabaseName:     name + "_db",
			Owner:            v1beta1.MysqlDatabaseOwner{SecretName: name + "-owner"},
		},
		Status: v1beta1.MysqlDatabaseStatus{
			Phase:      v1beta1.MysqlDatabasePhaseReady,
			OwnerUser:  owner,
			Conditions: []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonDatabaseReconciled}},
		},
	}
	for _, f := range mutate {
		f(m)
	}
	return m
}

func blockedBy(reason string) func(*v1beta1.MysqlDatabase) {
	return func(m *v1beta1.MysqlDatabase) {
		m.Status.Phase = v1beta1.MysqlDatabasePhaseFailed
		m.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason}}
	}
}

func grants(names ...string) func(*v1beta1.MysqlDatabase) {
	return func(m *v1beta1.MysqlDatabase) {
		for _, n := range names {
			m.Spec.Grants = append(m.Spec.Grants, v1beta1.MysqlDatabaseGrant{Username: n, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}})
		}
	}
}

type peerFixture struct {
	h     *mdbPeerHandler
	c     *arbMemClient
	q     *peerTestQueue
	clock time.Time
}

func newPeerFixture(world ...*v1beta1.MysqlDatabase) *peerFixture {
	f := &peerFixture{c: newArbMemClient(rand.New(rand.NewPCG(1, 2)), world), q: newPeerTestQueue(),
		clock: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	f.h = newMdbPeerHandler(f.c)
	f.h.now = func() time.Time { return f.clock }
	return f
}

// update stores next and delivers the update event, as the informer does
// (the cache holds the new object when handlers run).
func (f *peerFixture) update(prev, next *v1beta1.MysqlDatabase) {
	f.c.put(next)
	f.h.Update(context.Background(), event.TypedUpdateEvent[client.Object]{ObjectOld: prev, ObjectNew: next}, f.q)
}

func (f *peerFixture) create(m *v1beta1.MysqlDatabase, initial bool) {
	f.c.put(m)
	f.h.Create(context.Background(), event.TypedCreateEvent[client.Object]{Object: m, IsInInitialList: initial}, f.q)
}

func (f *peerFixture) remove(m *v1beta1.MysqlDatabase) {
	f.c.remove(m)
	f.h.Delete(context.Background(), event.TypedDeleteEvent[client.Object]{Object: m}, f.q)
}

// TestPeerHandlerStatusChurnWakesNothing: a peer's phase, message, condition
// and host churn, and its resyncs, move no sibling's verdict and wake
// nothing; recording or releasing a name wakes the sibling that shares it.
func TestPeerHandlerStatusChurnWakesNothing(t *testing.T) {
	base := peerCR("tenant-a", "acme_app", func(m *v1beta1.MysqlDatabase) {
		m.Status.AppliedUsers = []v1beta1.MysqlDatabaseUserState{ledgerState("support", "acme_support", "")}
	})
	// tenant-b grants every name tenant-a records or rotates to.
	sharer := peerCR("tenant-b", "b_app", grants("acme_app", "acme_app_v2", "acme_support", "acme_support_v2"))
	cases := []struct {
		name   string
		mutate func(*v1beta1.MysqlDatabase)
		want   []string
	}{
		{"resync", func(m *v1beta1.MysqlDatabase) {}, nil},
		{"phase and message", func(m *v1beta1.MysqlDatabase) {
			m.Status.Phase = v1beta1.MysqlDatabasePhaseFailed
			m.Status.Message = "MySQL error"
		}, nil},
		{"same names, hosts changed", func(m *v1beta1.MysqlDatabase) { m.Status.OwnerHosts = []string{"10.0.0.1"} }, nil},
		{"owner rotation stamped", func(m *v1beta1.MysqlDatabase) { m.Status.PendingOwnerUser = "acme_app_v2" }, []string{"tenant-b"}},
		{"owner first recorded", func(m *v1beta1.MysqlDatabase) { m.Status.OwnerUser = "acme_app_v2" }, []string{"tenant-b"}},
		{"ledger rotation stamped", func(m *v1beta1.MysqlDatabase) {
			m.Status.AppliedUsers = []v1beta1.MysqlDatabaseUserState{ledgerState("support", "acme_support", "acme_support_v2")}
		}, []string{"tenant-b"}},
		{"ledger entry released", func(m *v1beta1.MysqlDatabase) { m.Status.AppliedUsers = nil }, []string{"tenant-b"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newPeerFixture(base, sharer)
			next := base.DeepCopy()
			tc.mutate(next)
			f.update(base, next)
			if got := f.q.woken(); !slices.Equal(got, tc.want) {
				t.Fatalf("woken = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPeerHandlerIgnoresInitialList: creates from the informer's initial
// list wake nobody; the primary watch reconciles every CR at startup.
func TestPeerHandlerIgnoresInitialList(t *testing.T) {
	var world []*v1beta1.MysqlDatabase
	for i := range 50 {
		world = append(world, peerCR(fmt.Sprintf("tenant-%02d", i), "shared", blockedBy(v1beta1.ReasonOwnerConflict)))
	}
	f := newPeerFixture()
	for _, m := range world {
		f.create(m, true)
	}
	if got := f.q.woken(); len(got) != 0 {
		t.Fatalf("initial-list creates woke %v", got)
	}
	if f.c.lists != 0 {
		t.Fatalf("initial-list creates read the cache %d times", f.c.lists)
	}
}

// TestPeerHandlerNarrowedCreate: a real create wakes only the CRs that share
// one of its keys, the unrecorded-owner CRs (intentions) and the
// arbitration-blocked CRs.
func TestPeerHandlerNarrowedCreate(t *testing.T) {
	world := []*v1beta1.MysqlDatabase{
		peerCR("same-db", "u_db", func(m *v1beta1.MysqlDatabase) { m.Spec.DatabaseName = "new_db" }),
		peerCR("same-secret", "u_sec", func(m *v1beta1.MysqlDatabase) { m.Spec.Owner.SecretName = "new-owner" }),
		peerCR("records-granted", "g1"),
		peerCR("grants-recorded", "u_gr", grants("new_owner")),
		peerCR("grants-granted", "u_gg", grants("g1")),
		// Same creation second, a later name: the new CR outranks it, so
		// the new CR's Secret is an intention it must be re-judged against.
		peerCR("unrecorded", "", blockedBy(v1beta1.ReasonPrimaryUnavailable)),
		// Older: it outranks the new CR, whose intention cannot touch it.
		peerCR("unrecorded-older", "", blockedBy(v1beta1.ReasonPrimaryUnavailable), func(m *v1beta1.MysqlDatabase) {
			m.CreationTimestamp = metav1.NewTime(m.CreationTimestamp.Add(-time.Hour))
		}),
		peerCR("blocked", "u_bl", blockedBy(v1beta1.ReasonUserClaimedBySibling)),
		peerCR("unrelated", "u_un", grants("other")),
		peerCR("other-group", "new_owner", func(m *v1beta1.MysqlDatabase) { m.Spec.FailoverGroupRef.Name = "aux" }),
	}
	f := newPeerFixture(world...)
	created := peerCR("new", "new_owner", grants("g1"), func(m *v1beta1.MysqlDatabase) {
		m.Spec.DatabaseName = "new_db"
		m.Spec.Owner.SecretName = "new-owner"
	})
	f.create(created, false)
	want := []string{"blocked", "grants-recorded", "records-granted", "same-db", "same-secret", "unrecorded"}
	if got := f.q.woken(); !slices.Equal(got, want) {
		t.Fatalf("woken = %v, want %v (grants-granted shares only a grants[] name: never grants[] -> grants[])", got, want)
	}

	f.q.reset()
	f.remove(created)
	if got := f.q.woken(); !slices.Equal(got, want) {
		t.Fatalf("delete woke %v, want %v", got, want)
	}
}

// TestPeerHandlerSharedGrantPrincipalNoFanOut: 500 tenants grant one shared
// principal; a failing tenant's write-ahead stamp and its withdrawal wake
// none of them.
func TestPeerHandlerSharedGrantPrincipalNoFanOut(t *testing.T) {
	var world []*v1beta1.MysqlDatabase
	for i := range 500 {
		world = append(world, peerCR(fmt.Sprintf("tenant-%03d", i), fmt.Sprintf("owner_%03d", i), grants("cdc_reader")))
	}
	f := newPeerFixture(world...)
	failing := world[7].DeepCopy()
	failing.Status = v1beta1.MysqlDatabaseStatus{Phase: v1beta1.MysqlDatabasePhaseFailed,
		Conditions: []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonMySQLError}}}
	f.c.put(failing)
	stamped := failing.DeepCopy()
	stamped.Status.OwnerUser = "owner_007"
	stamped.Status.Phase = v1beta1.MysqlDatabasePhaseApplying
	f.update(failing, stamped)
	f.update(stamped, failing)
	if got := f.q.woken(); len(got) != 0 {
		t.Fatalf("a write-ahead/withdraw cycle woke %d tenants: %v", len(got), got)
	}

	// A spec edit adding the shared principal to one more tenant's grants
	// wakes only CRs that record the name (none), not the 499 that grant it.
	edited := world[3].DeepCopy()
	edited.Generation++
	edited.Spec.Grants = append(edited.Spec.Grants, v1beta1.MysqlDatabaseGrant{Username: "metrics", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}})
	f.update(world[3], edited)
	if got := f.q.woken(); len(got) != 0 {
		t.Fatalf("a grants[] edit woke %d tenants: %v", len(got), got)
	}
}

// TestPeerHandlerCollisionSelfWake: a CR that records a name a sibling
// already records is woken itself, undeferred, so a simultaneous first claim
// settles whichever CR stamped second.
func TestPeerHandlerCollisionSelfWake(t *testing.T) {
	first := peerCR("tenant-a", "a_app", func(m *v1beta1.MysqlDatabase) {
		m.Status.AppliedUsers = []v1beta1.MysqlDatabaseUserState{ledgerState("s", "shared_user", "")}
	})
	second := peerCR("tenant-b", "b_app")
	f := newPeerFixture(first, second)
	// tenant-b's last reconcile failed: its own retry time is in the future.
	f.h.begin(client2key(second))
	f.h.end(client2key(second), &mdbOutcome{phase: v1beta1.MysqlDatabasePhaseFailed, reason: v1beta1.ReasonMySQLError}, ctrl.Result{RequeueAfter: time.Minute}, nil)

	stamped := second.DeepCopy()
	stamped.Status.AppliedUsers = []v1beta1.MysqlDatabaseUserState{ledgerState("s", "shared_user", "")}
	f.update(second, stamped)
	if !slices.Contains(f.q.added, "tenant-b") {
		t.Fatalf("the second claimant was not woken at once: added %v, deferred %v", f.q.added, f.q.after)
	}
	if !slices.Contains(f.q.added, "tenant-a") {
		t.Fatalf("the first claimant was not woken: added %v, deferred %v", f.q.added, f.q.after)
	}
}

func client2key(m *v1beta1.MysqlDatabase) types.NamespacedName {
	return types.NamespacedName{Namespace: m.Namespace, Name: m.Name}
}

// TestPeerDeferralGuard covers the guard: a peer wake of a CR with a future
// retry time is deferred to it, never dropped; releases of arbitration-
// blocked CRs are immediate; a wake arriving mid-reconcile is flushed by the
// outcome; a Ready or arbitration outcome clears the retry time.
func TestPeerDeferralGuard(t *testing.T) {
	trigger := peerCR("trigger", "t_app")
	setup := func(peer *v1beta1.MysqlDatabase) *peerFixture {
		return newPeerFixture(trigger, peer)
	}
	// claim makes trigger record a name peer grant-references.
	claim := func(f *peerFixture) {
		next := trigger.DeepCopy()
		next.Status.PendingOwnerUser = "contested"
		f.update(trigger, next)
	}
	end := func(f *peerFixture, peer *v1beta1.MysqlDatabase, phase v1beta1.MysqlDatabasePhase, reason string, after time.Duration) {
		f.h.begin(client2key(peer))
		f.h.end(client2key(peer), &mdbOutcome{phase: phase, reason: reason}, ctrl.Result{RequeueAfter: after}, nil)
	}

	t.Run("failed peer is deferred to its retry time", func(t *testing.T) {
		peer := peerCR("peer", "p_app", grants("contested"), blockedBy(v1beta1.ReasonGrantUserMissing))
		f := setup(peer)
		end(f, peer, v1beta1.MysqlDatabasePhaseFailed, v1beta1.ReasonGrantUserMissing, 60*time.Second)
		f.clock = f.clock.Add(20 * time.Second)
		claim(f)
		if len(f.q.added) != 0 || f.q.after["peer"] != 40*time.Second {
			t.Fatalf("added %v, deferred %v; want peer deferred by the remaining 40s", f.q.added, f.q.after)
		}
	})
	t.Run("pending peer with jitter is deferred to its actual retry", func(t *testing.T) {
		peer := peerCR("peer", "p_app", grants("contested"))
		f := setup(peer)
		end(f, peer, v1beta1.MysqlDatabasePhasePending, v1beta1.ReasonPrimaryUnavailable, 37*time.Second)
		claim(f)
		if f.q.after["peer"] != 37*time.Second {
			t.Fatalf("deferred %v, want 37s", f.q.after)
		}
	})
	t.Run("an expired retry time does not defer", func(t *testing.T) {
		peer := peerCR("peer", "p_app", grants("contested"))
		f := setup(peer)
		end(f, peer, v1beta1.MysqlDatabasePhaseFailed, v1beta1.ReasonMySQLError, 60*time.Second)
		f.clock = f.clock.Add(61 * time.Second)
		claim(f)
		if !slices.Equal(f.q.added, []string{"peer"}) {
			t.Fatalf("added %v, deferred %v; want an immediate wake", f.q.added, f.q.after)
		}
	})
	t.Run("ready and arbitration outcomes clear the retry time", func(t *testing.T) {
		for _, o := range []mdbOutcome{{}, {phase: v1beta1.MysqlDatabasePhaseFailed, reason: v1beta1.ReasonOwnerConflict},
			{phase: v1beta1.MysqlDatabasePhasePending, reason: v1beta1.ReasonPeerOwnerSecretMissing}} {
			peer := peerCR("peer", "p_app", grants("contested"))
			f := setup(peer)
			end(f, peer, v1beta1.MysqlDatabasePhaseFailed, v1beta1.ReasonMySQLError, 60*time.Second)
			f.h.begin(client2key(peer))
			f.h.end(client2key(peer), &o, ctrl.Result{RequeueAfter: 30 * time.Second}, nil)
			claim(f)
			if !slices.Equal(f.q.added, []string{"peer"}) {
				t.Fatalf("outcome %+v: added %v, deferred %v; want an immediate wake", o, f.q.added, f.q.after)
			}
		}
	})
	t.Run("an error return clears the retry time", func(t *testing.T) {
		peer := peerCR("peer", "p_app", grants("contested"))
		f := setup(peer)
		end(f, peer, v1beta1.MysqlDatabasePhaseFailed, v1beta1.ReasonMySQLError, 60*time.Second)
		f.h.begin(client2key(peer))
		f.h.end(client2key(peer), &mdbOutcome{phase: v1beta1.MysqlDatabasePhaseFailed, reason: v1beta1.ReasonMySQLError}, ctrl.Result{}, fmt.Errorf("status patch conflict"))
		claim(f)
		if !slices.Equal(f.q.added, []string{"peer"}) {
			t.Fatalf("added %v, deferred %v", f.q.added, f.q.after)
		}
	})
	t.Run("a release of an arbitration-blocked peer is never deferred", func(t *testing.T) {
		peer := peerCR("peer", "p_app", grants("contested"), blockedBy(v1beta1.ReasonUserClaimedBySibling))
		f := setup(peer)
		// Even with a retry time recorded (a stale one from before it was
		// blocked), the blocked index makes the wake a release.
		f.h.retryAt[client2key(peer)] = f.clock.Add(time.Minute)
		claim(f)
		if !slices.Equal(f.q.added, []string{"peer"}) || len(f.q.after) != 0 {
			t.Fatalf("added %v, deferred %v; want an immediate wake", f.q.added, f.q.after)
		}
	})
	t.Run("a wake during the reconcile is flushed by its outcome", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			outcome   mdbOutcome
			after     time.Duration
			wantAdd   bool
			wantAfter time.Duration
		}{
			{"failed", mdbOutcome{phase: v1beta1.MysqlDatabasePhaseFailed, reason: v1beta1.ReasonMySQLError}, 60 * time.Second, false, 60 * time.Second},
			{"pending", mdbOutcome{phase: v1beta1.MysqlDatabasePhasePending, reason: v1beta1.ReasonPrimaryUnavailable}, 22 * time.Second, false, 22 * time.Second},
			{"ready", mdbOutcome{}, 0, true, 0},
			{"arbitration", mdbOutcome{phase: v1beta1.MysqlDatabasePhaseFailed, reason: v1beta1.ReasonOwnerConflict}, 60 * time.Second, true, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				peer := peerCR("peer", "p_app", grants("contested"))
				f := setup(peer)
				f.h.begin(client2key(peer))
				claim(f)
				if len(f.q.added) != 0 || len(f.q.after) != 0 {
					t.Fatalf("a wake for an in-flight CR was enqueued at once: %v %v", f.q.added, f.q.after)
				}
				f.h.end(client2key(peer), &tc.outcome, ctrl.Result{RequeueAfter: tc.after}, nil)
				if got := slices.Contains(f.q.added, "peer"); got != tc.wantAdd {
					t.Fatalf("immediate re-run = %v, want %v (added %v, deferred %v)", got, tc.wantAdd, f.q.added, f.q.after)
				}
				if f.q.after["peer"] != tc.wantAfter {
					t.Fatalf("deferred %v, want %v", f.q.after["peer"], tc.wantAfter)
				}
				// A second end without a new wake flushes nothing.
				f.q.reset()
				f.h.begin(client2key(peer))
				f.h.end(client2key(peer), &tc.outcome, ctrl.Result{RequeueAfter: tc.after}, nil)
				if len(f.q.woken()) != 0 {
					t.Fatalf("flushed a wake twice: %v", f.q.woken())
				}
			})
		}
	})
	t.Run("an exempt wake of an in-flight CR is immediate", func(t *testing.T) {
		peer := peerCR("peer", "p_app", grants("contested"), blockedBy(v1beta1.ReasonOwnerConflict))
		f := setup(peer)
		f.h.begin(client2key(peer))
		claim(f)
		if !slices.Equal(f.q.added, []string{"peer"}) {
			t.Fatalf("added %v; a release must reach the queue (it re-runs after the current reconcile)", f.q.added)
		}
	})
	t.Run("delete forgets the CR", func(t *testing.T) {
		peer := peerCR("peer", "p_app", grants("contested"))
		f := setup(peer)
		end(f, peer, v1beta1.MysqlDatabasePhaseFailed, v1beta1.ReasonMySQLError, 60*time.Second)
		f.remove(peer)
		if len(f.h.retryAt) != 0 || len(f.h.pendingWake) != 0 {
			t.Fatalf("state left behind: retryAt %v pendingWake %v", f.h.retryAt, f.h.pendingWake)
		}
	})
}

// TestMysqlDatabaseReconcileRecordsRetryTime: the Reconcile wrapper records a
// Pending outcome's actual requeue (jitter included) as the retry time, and
// clears it once the CR stops failing.
func TestMysqlDatabaseReconcileRecordsRetryTime(t *testing.T) {
	cr := mdbTestCR(func(m *v1beta1.MysqlDatabase) { m.Finalizers = []string{v1beta1.MysqlDatabaseFinalizer} })
	r, c, _ := newMdbReconciler(t, cr, mdbTestOwnerSecret())
	r.peers = newMdbPeerHandler(c)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	r.peers.now = func() time.Time { return now }

	res, err := r.Reconcile(context.Background(), mdbRequest())
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter == 0 {
		t.Fatalf("want a Pending requeue (no group), got %+v", res)
	}
	if got := r.peers.retryAt[mdbRequest().NamespacedName]; !got.Equal(now.Add(res.RequeueAfter)) {
		t.Fatalf("retryAt = %v, want %v", got, now.Add(res.RequeueAfter))
	}
	if len(r.peers.inFlight) != 0 {
		t.Fatalf("in flight after the reconcile: %v", r.peers.inFlight)
	}

	// The CR is deleted out from under the next reconcile: NotFound ends it
	// with no outcome, which clears the retry time.
	if err := c.Delete(context.Background(), getMdb(t, c)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), mdbRequest()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), mdbRequest()); err != nil {
		t.Fatal(err)
	}
	if len(r.peers.retryAt) != 0 {
		t.Fatalf("retryAt not cleared: %v", r.peers.retryAt)
	}
}

// TestPeerHandlerCoversVerdictChanges is the liveness property of the
// narrowed fan-out: for every change of one CR X (create, delete, start of
// termination, a status write, a spec edit), every Ready or arbitration-
// blocked sibling P whose arbitration verdict differs between the world with
// X's old state and the world with its new state is enqueued. Verdicts are
// computed by the frozen 7fda38a6 reference, so this holds against the rules
// as they were, not as the handler reads them.
//
// A Ready sibling is generated consistent (it records its owner and every
// users[] name, no rotation in flight): a Ready CR whose Secrets moved is
// woken by its own Secret event, not by peers. Other siblings (Pending or
// Failed for a non-arbitration reason) are woken at their own retry; the
// property does not cover them.
func TestPeerHandlerCoversVerdictChanges(t *testing.T) {
	const worlds = 4000
	rng := rand.New(rand.NewPCG(390, 175))
	checked, changed := 0, 0
	for w := range worlds {
		world := arbRandomWorld(rng)
		resolved := map[string]arbResolved{}
		for _, m := range world {
			if m.Namespace == arbNamespace {
				resolved[m.Name] = arbConsistent(rng, m)
			}
		}
		oldX, newX := arbMutation(rng, world)
		f := newPeerFixture(world...)
		before := arbWorldWith(world, oldX, newX, false)
		after := arbWorldWith(world, oldX, newX, true)
		switch {
		case oldX == nil:
			f.create(newX, false)
		case newX == nil:
			f.remove(oldX)
		default:
			f.update(oldX, newX)
		}
		woken := f.q.woken()
		self := ""
		if oldX != nil {
			self = oldX.Name
		} else {
			self = newX.Name
		}
		for _, p := range after.Items {
			if p.Name == self || p.Namespace != arbNamespace {
				continue
			}
			if !(p.Status.Phase == v1beta1.MysqlDatabasePhaseReady || mdbArbitrationBlocked(&p)) || !p.DeletionTimestamp.IsZero() {
				continue
			}
			checked++
			vb := arbVerdict(before, &p, resolved[p.Name])
			va := arbVerdict(after, &p, resolved[p.Name])
			if vb == va {
				continue
			}
			changed++
			if !slices.Contains(woken, p.Name) {
				t.Fatalf("world %d: %s's verdict moved %+v -> %+v when %s changed, but it was not woken (woken %v)\nX old: %s\nX new: %s\nworld: %s",
					w, p.Name, vb, va, self, woken, arbDescribeOne(oldX), arbDescribeOne(newX), arbDescribe(world))
			}
		}
	}
	if changed < 500 {
		t.Fatalf("only %d verdict changes in %d checks; the generator does not exercise the property", changed, checked)
	}
	t.Logf("%d peer checks, %d verdict changes, all woken", checked, changed)
}

type arbResolved struct {
	owner string
	users []tenantUserInput
}

// arbConsistent makes a Ready CR consistent with its resolved Secrets and
// returns what its Secrets resolve to.
func arbConsistent(rng *rand.Rand, m *v1beta1.MysqlDatabase) arbResolved {
	if m.Status.Phase != v1beta1.MysqlDatabasePhaseReady {
		owner := arbSecretUsers[m.Spec.Owner.SecretName]
		if owner == "" {
			owner = arbPick(rng, arbUsernames)
		}
		return arbResolved{owner: owner, users: arbUsersFor(rng, m)}
	}
	st := &m.Status
	if st.OwnerUser == "" {
		st.OwnerUser = arbPick(rng, arbUsernames)
	}
	st.PendingOwnerUser, st.PendingOwnerHosts = "", nil
	m.Spec.Users = nil
	var users []tenantUserInput
	var ledger []v1beta1.MysqlDatabaseUserState
	for _, s := range st.AppliedUsers {
		if s.Username == "" {
			continue
		}
		s.PendingUsername, s.PendingHosts = "", nil
		ledger = append(ledger, s)
		entry := v1beta1.MysqlDatabaseUser{SecretName: s.SecretName, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}
		m.Spec.Users = append(m.Spec.Users, entry)
		users = append(users, tenantUserInput{entry: entry, username: s.Username, hosts: entry.EffectiveHosts()})
	}
	st.AppliedUsers = ledger
	return arbResolved{owner: st.OwnerUser, users: users}
}

// arbMutation picks a CR to change and returns its old and new state; nil
// old is a create, nil new a delete.
func arbMutation(rng *rand.Rand, world []*v1beta1.MysqlDatabase) (oldX, newX *v1beta1.MysqlDatabase) {
	var live []*v1beta1.MysqlDatabase
	for _, m := range world {
		if m.Namespace == arbNamespace && m.DeletionTimestamp.IsZero() {
			live = append(live, m)
		}
	}
	kind := rng.IntN(6)
	if kind == 0 || len(live) == 0 {
		return nil, arbRandomCR(rng, arbNamespace, "tenant-new")
	}
	x := arbPick(rng, live)
	next := x.DeepCopy()
	next.ResourceVersion = "2"
	switch kind {
	case 1:
		return x, nil
	case 2:
		now := metav1.NewTime(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
		next.DeletionTimestamp = &now
		next.Generation++
	case 3:
		arbRandomStatus(rng, &next.Status)
	case 4:
		next.Generation++
		next.Spec.Grants = nil
		for range rng.IntN(3) {
			next.Spec.Grants = append(next.Spec.Grants, v1beta1.MysqlDatabaseGrant{Username: arbPick(rng, arbUsernames), Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}})
		}
		if rng.IntN(2) == 0 {
			next.Spec.Owner.SecretName = arbPick(rng, arbSecrets)
		}
	case 5:
		next.Generation++
		next.Spec.Owner.SecretName = arbPick(rng, arbSecrets)
		arbRandomStatus(rng, &next.Status)
	}
	return x, next
}

// arbWorldWith is the namespace's CRs with X in its old or new state.
func arbWorldWith(world []*v1beta1.MysqlDatabase, oldX, newX *v1beta1.MysqlDatabase, useNew bool) *v1beta1.MysqlDatabaseList {
	x := oldX
	if useNew {
		x = newX
	}
	var name string
	if oldX != nil {
		name = oldX.Name
	} else {
		name = newX.Name
	}
	var items []*v1beta1.MysqlDatabase
	for _, m := range world {
		if m.Namespace == arbNamespace && m.Name != name {
			items = append(items, m)
		}
	}
	if x != nil {
		items = append(items, x)
	}
	out := &v1beta1.MysqlDatabaseList{}
	for _, m := range items {
		out.Items = append(out.Items, *m.DeepCopy())
	}
	return out
}

// arbPeerVerdict is everything arbitration decides for one CR.
type arbPeerVerdict struct {
	owner         ownershipVerdict
	ownerErr      string
	usersFail     bool
	usersContests bool
}

func arbVerdict(list *v1beta1.MysqlDatabaseList, p *v1beta1.MysqlDatabase, res arbResolved) arbPeerVerdict {
	v, err := refOwnershipConflict(list, arbStaticSecretUser, p, res.owner)
	out := arbPeerVerdict{owner: v}
	// Messages carry names the verdict does not depend on; compare reasons.
	out.owner.message = ""
	if err != nil {
		out.ownerErr = err.Error()
	}
	msg, contested := refUsersClaimGuard(list, p, res.users)
	out.usersFail, out.usersContests = msg != "", contested
	return out
}

func arbDescribeOne(m *v1beta1.MysqlDatabase) string {
	if m == nil {
		return "<absent>"
	}
	return strings.TrimSpace(arbDescribe([]*v1beta1.MysqlDatabase{m}))
}

// arbStaticSecretUser resolves owner Secrets as arbMemClient serves them.
func arbStaticSecretUser(m *v1beta1.MysqlDatabase) (string, error) {
	if m.Spec.Owner.SecretName == arbBrokenSecret {
		return "", errArbBrokenSecret
	}
	u, ok := arbSecretUsers[m.Spec.Owner.SecretName]
	if !ok {
		return "", apierrors.NewNotFound(corev1.Resource("secrets"), m.Spec.Owner.SecretName)
	}
	return u, nil
}

// TestPeerReleaseBeforeVerdictLandsIsRechecked (V17, round 2): a sibling
// releases a name before this CR's arbitration verdict reached the cache,
// so the release did not select it (it was not in the blocked index yet).
// When the CR's own blocked status lands it wakes itself once, at once,
// whenever its reconcile ended relative to the release (the round-1 mark of
// in-flight CRs missed a reconcile that ended between the release's index
// reads and the mark). Staying blocked does not wake it again, and a
// change of an unrelated CR does not wake it at all.
func TestPeerReleaseBeforeVerdictLandsIsRechecked(t *testing.T) {
	trigger := peerCR("trigger", "t_app")
	bystander := peerCR("bystander", "b_app") // shares no key with trigger
	other := peerCR("other-group", "o_app", func(m *v1beta1.MysqlDatabase) { m.Spec.FailoverGroupRef.Name = "second" })
	f := newPeerFixture(trigger, bystander, other)
	f.h.capture(f.q)
	key := client2key(bystander)

	// The release lands while nothing selects the bystander.
	f.h.begin(key)
	next := trigger.DeepCopy()
	next.Status.OwnerUser = "released_app"
	f.update(trigger, next)
	f.h.end(key, &mdbOutcome{phase: v1beta1.MysqlDatabasePhaseFailed, reason: v1beta1.ReasonOwnerConflict}, ctrl.Result{RequeueAfter: mysqlDatabaseFailedRequeue}, nil)
	if len(f.q.woken()) != 0 {
		t.Fatalf("test premise broken: the release selected %v", f.q.woken())
	}
	// The bystander's own verdict reaches the cache.
	blocked := bystander.DeepCopy()
	blockedBy(v1beta1.ReasonOwnerConflict)(blocked)
	f.update(bystander, blocked)
	if !slices.Equal(f.q.added, []string{"bystander"}) || len(f.q.after) != 0 {
		t.Fatalf("added %v, deferred %v; want an immediate re-check", f.q.added, f.q.after)
	}
	// Staying blocked (a new message) wakes nothing.
	f.q.reset()
	again := blocked.DeepCopy()
	again.Status.Message = "still blocked"
	f.update(blocked, again)
	if len(f.q.woken()) != 0 {
		t.Fatalf("a blocked CR woke itself again: %v", f.q.woken())
	}
	// An unrelated CR's change, while the bystander is in flight, does
	// not re-queue it (the round-1 namespace-wide mark did).
	f.h.begin(key)
	n2 := other.DeepCopy()
	n2.Status.OwnerUser = "renamed_app"
	f.update(other, n2)
	f.h.end(key, &mdbOutcome{phase: v1beta1.MysqlDatabasePhaseFailed, reason: v1beta1.ReasonOwnerConflict}, ctrl.Result{RequeueAfter: mysqlDatabaseFailedRequeue}, nil)
	if slices.Contains(f.q.woken(), "bystander") {
		t.Fatalf("an unrelated change re-queued the blocked CR: %v", f.q.woken())
	}
}

// failFirstIndexReader fails the first indexed List, as a cache whose index
// is missing would.
type failFirstIndexReader struct {
	client.Reader
	failed bool
}

func (r *failFirstIndexReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	lo := (&client.ListOptions{}).ApplyOptions(opts)
	if !r.failed && lo.FieldSelector != nil && !lo.FieldSelector.Empty() {
		r.failed = true
		return fmt.Errorf("index not found")
	}
	return r.Reader.List(ctx, list, opts...)
}

// TestPeerFallbackWakesTheGroup (V24): when an index lookup fails, the
// fallback wakes the changed CR's group, not the whole namespace.
func TestPeerFallbackWakesTheGroup(t *testing.T) {
	trigger := peerCR("trigger", "t_app")
	sibling := peerCR("sibling", "s_app")
	other := peerCR("other-group", "o_app", func(m *v1beta1.MysqlDatabase) { m.Spec.FailoverGroupRef.Name = "second" })
	f := newPeerFixture(trigger, sibling, other)
	f.h.reader = &failFirstIndexReader{Reader: f.c}
	next := trigger.DeepCopy()
	next.Status.OwnerUser = "renamed_app"
	f.update(trigger, next)
	if got := f.q.woken(); !slices.Equal(got, []string{"sibling"}) {
		t.Fatalf("woken %v, want the group's other tenant only", got)
	}
}

// TestPeerHandlerSweepHooks: a receipt landing and a CR's deletion reach
// the reconciler's sweep bookkeeping.
func TestPeerHandlerSweepHooks(t *testing.T) {
	tenant := peerCR("tenant", "t_app")
	f := newPeerFixture(tenant)
	var receipts, deletes []string
	f.h.receipt = func(_ context.Context, m *v1beta1.MysqlDatabase) { receipts = append(receipts, m.Status.VerifiedEpoch) }
	f.h.deleted = func(_ context.Context, m *v1beta1.MysqlDatabase) { deletes = append(deletes, m.Name) }
	next := tenant.DeepCopy()
	next.Status.VerifiedEpoch = "e2"
	f.update(tenant, next)
	f.update(next, next.DeepCopy()) // unchanged receipt
	f.remove(next)
	if !slices.Equal(receipts, []string{"e2"}) || !slices.Equal(deletes, []string{"tenant"}) {
		t.Fatalf("receipts %v deletes %v", receipts, deletes)
	}
}

// TestParkedVerificationWaitKeepsRetryTime (V16): a tenant parked
// Pending/PrimaryNotVerified whose next reconciles wait again (inside the
// startup grace, and past the bound once already reported) still records
// its outcome, so the deferral guard defers a claim-changing peer's wake
// to its retry time instead of dropping the retry time.
func TestParkedVerificationWaitKeepsRetryTime(t *testing.T) {
	trigger := peerCR("trigger", "t_app")
	peer := peerCR("peer", "p_app", grants("contested"), func(m *v1beta1.MysqlDatabase) {
		m.Status.Phase = v1beta1.MysqlDatabasePhasePending
		m.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonPrimaryNotVerified}}
	})
	f := newPeerFixture(trigger, peer)
	now := f.clock
	r := &MysqlDatabaseReconciler{Now: func() time.Time { return now }}
	fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Namespace: arbNamespace, Name: "main", UID: "g"}}
	a := tenantAuthority{epoch: "e2", site: "dc2"}
	key := client2key(peer)
	for i, step := range []time.Duration{0, 6 * time.Minute} {
		now = now.Add(step)
		f.clock = now
		o := &mdbOutcome{}
		f.h.begin(key)
		st := r.verifyWait(context.WithValue(context.Background(), mdbOutcomeKey{}, o), peer, fg, a, verifyInputs{}, "the primary is still read-only")
		f.h.end(key, o, st.res, st.err)
		if o.phase != v1beta1.MysqlDatabasePhasePending || o.reason != v1beta1.ReasonPrimaryNotVerified || st.res.RequeueAfter == 0 {
			t.Fatalf("wait %d: outcome %+v result %+v", i, o, st.res)
		}
		f.q.reset()
		next := trigger.DeepCopy()
		next.Status.PendingOwnerUser = "contested"
		f.update(trigger, next)
		f.update(next, trigger)
		if slices.Contains(f.q.added, "peer") || f.q.after["peer"] == 0 {
			t.Fatalf("wait %d: added %v, deferred %v; want the wake deferred to the retry time", i, f.q.added, f.q.after)
		}
	}
}

// TestPeerReceiptWhileReconcilingIsTheReconcilesToResolve (round 2): a
// receipt that lands while its tenant is in flight was written by that
// reconcile, which resolves the tenant (repaired, inconclusive) and
// announces a repair itself; the peer hook must not resolve it first.
func TestPeerReceiptWhileReconcilingIsTheReconcilesToResolve(t *testing.T) {
	tenant := peerCR("tenant", "t_app")
	f := newPeerFixture(tenant)
	var receipts []string
	f.h.receipt = func(_ context.Context, m *v1beta1.MysqlDatabase) { receipts = append(receipts, m.Status.VerifiedEpoch) }
	key := client2key(tenant)
	next := tenant.DeepCopy()
	next.Status.VerifiedEpoch = "e2"
	f.h.begin(key)
	f.update(tenant, next)
	f.h.end(key, &mdbOutcome{}, ctrl.Result{}, nil)
	if len(receipts) != 0 {
		t.Fatalf("receipt observed during its own reconcile: %v", receipts)
	}
	later := next.DeepCopy()
	later.Status.VerifiedEpoch = "e3"
	f.update(next, later)
	if !slices.Equal(receipts, []string{"e3"}) {
		t.Fatalf("receipts %v, want e3 observed outside a reconcile", receipts)
	}
}

// summaryFieldsSink records the key/values of `tenant failover sweep
// complete`.
type summaryFieldsSink struct {
	logr.LogSink
	kv   []any
	seen *[]map[string]any
}

func (s summaryFieldsSink) Enabled(int) bool             { return true }
func (s summaryFieldsSink) Init(logr.RuntimeInfo)        {}
func (s summaryFieldsSink) Error(error, string, ...any)  {}
func (s summaryFieldsSink) WithName(string) logr.LogSink { return s }
func (s summaryFieldsSink) WithValues(kv ...any) logr.LogSink {
	s.kv = append(slices.Clone(s.kv), kv...)
	return s
}
func (s summaryFieldsSink) Info(_ int, msg string, kv ...any) {
	if msg != "tenant failover sweep complete" {
		return
	}
	m := map[string]any{}
	all := append(slices.Clone(s.kv), kv...)
	for i := 0; i+1 < len(all); i += 2 {
		m[fmt.Sprint(all[i])] = all[i+1]
	}
	*s.seen = append(*s.seen, m)
}

// TestReceiptObservedSummaryNamesNamespace (round 2): a sweep summary that
// the peer watch's receipt hook triggers (the informer's context, whose
// logger has no namespace) carries the documented `namespace` field, and a
// tenant whose drift repair is unannounced is left to its reconcile.
func TestReceiptObservedSummaryNamesNamespace(t *testing.T) {
	r := &MysqlDatabaseReconciler{}
	var seen []map[string]any
	ctx := logr.NewContext(context.Background(), logr.New(summaryFieldsSink{seen: &seen}))
	st := r.state()
	st.books.seed(logr.Discard(), arbNamespace, "main", "g1", tk("e2", 1), "a", "b")
	st.books.markDrift(logr.Discard(), arbNamespace, "main", "g1", tk("e2", 1), "b", []string{"password: b"})
	a := peerCR("a", "a_app", func(m *v1beta1.MysqlDatabase) { m.UID = "a"; m.Status.VerifiedEpoch = "e2" })
	b := peerCR("b", "b_app", func(m *v1beta1.MysqlDatabase) { m.UID = "b"; m.Status.VerifiedEpoch = "e2" })
	r.observeReceipt(ctx, b)
	if s := st.books.groups["g1"].sweep; !s.pending["b"] || s.drift["b"] == nil {
		t.Fatal("the receipt hook resolved a tenant whose repair is unannounced")
	}
	st.books.resolve(logr.Discard(), "g1", "e2", "b", sweepRepaired)
	r.observeReceipt(ctx, a)
	if len(seen) != 1 || seen[0]["namespace"] != arbNamespace {
		t.Fatalf("summaries %v, want one naming namespace %q", seen, arbNamespace)
	}
}
