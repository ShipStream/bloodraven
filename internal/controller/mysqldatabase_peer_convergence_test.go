package controller

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// TestPeerFanOutConvergesLikeFullFanOut drives the real reconciler, the real
// peer handler and the in-memory MySQL model through randomized
// interleavings of tenant creations and reconciles whose owner and users[]
// names collide, with the watch events a manager would deliver (the CR's own
// watch through mysqlDatabaseChangedPredicate, the peers through the
// handler) and no timed requeues at all. When the event-driven queue runs
// dry, reconciling every CR once more (what a group-wide fan-out would do)
// must change no CR's phase, reason or recorded names: the narrowed fan-out
// woke every CR whose verdict could still move. The same run with a
// group-wide fan-out handler is the control.
func TestPeerFanOutConvergesLikeFullFanOut(t *testing.T) {
	const seeds = 40
	for seed := range seeds {
		for _, full := range []bool{false, true} {
			sim := newConvergenceSim(t, uint64(seed), full)
			sim.run()
			sim.assertFixedPoint()
		}
	}
}

type convergenceSim struct {
	t      *testing.T
	seed   uint64
	full   bool
	rng    *rand.Rand
	c      client.Client
	r      *MysqlDatabaseReconciler
	h      *mdbPeerHandler
	q      *simQueue
	server *fakemysql.Server
	known  map[string]*v1beta1.MysqlDatabase
	todo   []*v1beta1.MysqlDatabase
	steps  int
}

// simQueue is the controller queue with time frozen: immediate adds are
// kept, delayed ones are dropped (this test is about event-driven
// convergence; a timed retry would mask a missed wake).
type simQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	ready []string
}

func (q *simQueue) Add(r reconcile.Request) {
	if !slices.Contains(q.ready, r.Name) {
		q.ready = append(q.ready, r.Name)
	}
}

func (q *simQueue) AddAfter(reconcile.Request, time.Duration) {}

func newConvergenceSim(t *testing.T, seed uint64, full bool) *convergenceSim {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 0x175))
	server := fakemysql.NewServer("primary")
	server.AddUser("operator", "op-pw")
	server.AddUser("g_shared", "g-pw")
	server.SetStatementRetention(false)

	names := []string{"n1", "n2", "n3"}
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	var todo []*v1beta1.MysqlDatabase
	objs := []client.Object{mdbTestGroup(), mdbTestOperatorSecret()}
	n := 3 + rng.IntN(4)
	for i := range n {
		name := fmt.Sprintf("tenant-%d", i)
		owner := names[rng.IntN(len(names))]
		if rng.IntN(3) == 0 {
			owner = fmt.Sprintf("own_%d", i)
		}
		objs = append(objs, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-owner", Namespace: mdbTestNamespace},
			Data:       map[string][]byte{"username": []byte(owner), "password": []byte("pw-" + name)},
		})
		cr := &v1beta1.MysqlDatabase{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: mdbTestNamespace, Generation: 1,
				Finalizers:        []string{v1beta1.MysqlDatabaseFinalizer},
				CreationTimestamp: metav1.NewTime(base.Add(time.Duration(rng.IntN(3)) * time.Minute))},
			Spec: v1beta1.MysqlDatabaseSpec{
				FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "main"},
				DatabaseName:     fmt.Sprintf("db_%d", rng.IntN(n+2)),
				Owner:            v1beta1.MysqlDatabaseOwner{SecretName: name + "-owner"},
			},
		}
		if rng.IntN(2) == 0 {
			user := names[rng.IntN(len(names))]
			objs = append(objs, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name + "-user", Namespace: mdbTestNamespace},
				Data:       map[string][]byte{"username": []byte(user), "password": []byte("upw-" + name)},
			})
			cr.Spec.Users = []v1beta1.MysqlDatabaseUser{{SecretName: name + "-user", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
		}
		if rng.IntN(2) == 0 {
			cr.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: "g_shared", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
		}
		todo = append(todo, cr)
	}
	c := withMysqlDatabaseIndexes(fake.NewClientBuilder().
		WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlDatabase{}, &v1beta1.MysqlFailoverGroup{})).
		WithObjects(objs...).
		Build()
	sim := &convergenceSim{t: t, seed: seed, full: full, rng: rng, c: c, server: server,
		known: map[string]*v1beta1.MysqlDatabase{}, todo: todo, q: &simQueue{}}
	sim.r = &MysqlDatabaseReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(1 << 16), OpenDB: server.Dialer()}
	sim.h = newMdbPeerHandler(c)
	sim.h.capture(sim.q)
	sim.r.peers = sim.h
	return sim
}

// run interleaves creations and reconciles until both run out.
func (s *convergenceSim) run() {
	for len(s.todo) > 0 || len(s.q.ready) > 0 {
		s.steps++
		if s.steps > 2000 {
			s.t.Fatalf("seed %d (full=%v): no quiescence after 2000 steps; queue %v", s.seed, s.full, s.q.ready)
		}
		if len(s.todo) > 0 && (len(s.q.ready) == 0 || s.rng.IntN(3) == 0) {
			cr := s.todo[0]
			s.todo = s.todo[1:]
			if err := s.c.Create(context.Background(), cr.DeepCopy()); err != nil {
				s.t.Fatal(err)
			}
			s.deliver()
			continue
		}
		i := s.rng.IntN(len(s.q.ready))
		name := s.q.ready[i]
		s.q.ready = slices.Delete(s.q.ready, i, i+1)
		s.reconcile(name)
		s.deliver()
	}
}

func (s *convergenceSim) reconcile(name string) {
	if _, err := s.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: mdbTestNamespace, Name: name}}); err != nil {
		s.t.Fatalf("seed %d: Reconcile(%s): %v", s.seed, name, err)
	}
}

// deliver emits the watch events for every change since the last call.
func (s *convergenceSim) deliver() {
	var list v1beta1.MysqlDatabaseList
	if err := s.c.List(context.Background(), &list, client.InNamespace(mdbTestNamespace)); err != nil {
		s.t.Fatal(err)
	}
	self := mysqlDatabaseChangedPredicate()
	ctx := context.Background()
	for i := range list.Items {
		cur := list.Items[i].DeepCopy()
		prev, seen := s.known[cur.Name]
		switch {
		case !seen:
			s.q.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cur)})
			s.peerCreate(ctx, cur)
		case prev.ResourceVersion != cur.ResourceVersion:
			if self.Update(event.UpdateEvent{ObjectOld: prev, ObjectNew: cur}) {
				s.q.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cur)})
			}
			s.peerUpdate(ctx, prev, cur)
		}
		s.known[cur.Name] = cur
	}
}

func (s *convergenceSim) peerCreate(ctx context.Context, m *v1beta1.MysqlDatabase) {
	if s.full {
		s.wakeGroup(m)
		return
	}
	s.h.Create(ctx, event.TypedCreateEvent[client.Object]{Object: m}, s.q)
}

func (s *convergenceSim) peerUpdate(ctx context.Context, prev, cur *v1beta1.MysqlDatabase) {
	if s.full {
		if prev.Generation != cur.Generation || !slices.Equal(recordedUsernames(&prev.Status), recordedUsernames(&cur.Status)) {
			s.wakeGroup(cur)
		}
		return
	}
	s.h.Update(ctx, event.TypedUpdateEvent[client.Object]{ObjectOld: prev, ObjectNew: cur}, s.q)
}

// wakeGroup is the watch as it was at 7fda38a6: every other CR on the group.
func (s *convergenceSim) wakeGroup(m *v1beta1.MysqlDatabase) {
	for name := range s.known {
		if name != m.Name {
			s.q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Namespace: mdbTestNamespace, Name: name}})
		}
	}
}

type simVerdict struct {
	phase    v1beta1.MysqlDatabasePhase
	reason   string
	recorded string
}

func (s *convergenceSim) verdicts() map[string]simVerdict {
	var list v1beta1.MysqlDatabaseList
	if err := s.c.List(context.Background(), &list, client.InNamespace(mdbTestNamespace)); err != nil {
		s.t.Fatal(err)
	}
	out := map[string]simVerdict{}
	for i := range list.Items {
		m := &list.Items[i]
		v := simVerdict{phase: m.Status.Phase, recorded: strings.Join(recordedUsernames(&m.Status), ",")}
		if c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionReady); c != nil {
			v.reason = c.Reason
		}
		out[m.Name] = v
	}
	return out
}

// assertFixedPoint reconciles every CR once more, in random order, and
// requires that nothing moved.
func (s *convergenceSim) assertFixedPoint() {
	before := s.verdicts()
	names := make([]string, 0, len(before))
	for n := range before {
		names = append(names, n)
	}
	slices.Sort(names)
	s.rng.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
	for _, n := range names {
		s.reconcile(n)
	}
	after := s.verdicts()
	for _, n := range names {
		if before[n] != after[n] {
			s.t.Fatalf("seed %d (full fan-out %v): %s was left at %+v but a reconcile moves it to %+v: a peer change it depended on did not wake it\nall: %+v",
				s.seed, s.full, n, before[n], after[n], before)
		}
	}
}

// TestOwnerVsUsersIntentionConverges is #175 item 1's open case: an older CR
// whose users[] Secret names x, and a younger CR whose owner Secret names x,
// neither having recorded it. Whichever reconciles first records x and
// keeps it (the first persisted claim wins; the owner check's intentions
// pass reads higher-ranked siblings' owner Secrets only), and the other
// fails before any SQL, so no account is ever written by a CR that does
// not hold it and the winner's password stands. The simultaneous variant
// (both pass the check before either stamp lands) is the documented
// "simultaneous first creation" gap that ledger arbitration settles.
func TestOwnerVsUsersIntentionConverges(t *testing.T) {
	for _, olderFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("older reconciles first=%v", olderFirst), func(t *testing.T) {
			server := fakemysql.NewServer("primary")
			server.AddUser("operator", "op-pw")
			base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
			older := &v1beta1.MysqlDatabase{
				ObjectMeta: metav1.ObjectMeta{Name: "tenant-older", Namespace: mdbTestNamespace, Generation: 1,
					Finalizers: []string{v1beta1.MysqlDatabaseFinalizer}, CreationTimestamp: metav1.NewTime(base)},
				Spec: v1beta1.MysqlDatabaseSpec{
					FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "main"},
					DatabaseName:     "older_db",
					Owner:            v1beta1.MysqlDatabaseOwner{SecretName: "older-owner"},
					Users:            []v1beta1.MysqlDatabaseUser{{SecretName: "older-user", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}},
				},
			}
			younger := &v1beta1.MysqlDatabase{
				ObjectMeta: metav1.ObjectMeta{Name: "tenant-younger", Namespace: mdbTestNamespace, Generation: 1,
					Finalizers: []string{v1beta1.MysqlDatabaseFinalizer}, CreationTimestamp: metav1.NewTime(base.Add(time.Hour))},
				Spec: v1beta1.MysqlDatabaseSpec{
					FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "main"},
					DatabaseName:     "younger_db",
					Owner:            v1beta1.MysqlDatabaseOwner{SecretName: "younger-owner"},
				},
			}
			secret := func(name, user, pw string) *corev1.Secret {
				return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: mdbTestNamespace},
					Data: map[string][]byte{"username": []byte(user), "password": []byte(pw)}}
			}
			c := withMysqlDatabaseIndexes(fake.NewClientBuilder().
				WithScheme(testScheme()).
				WithStatusSubresource(&v1beta1.MysqlDatabase{}, &v1beta1.MysqlFailoverGroup{})).
				WithObjects(mdbTestGroup(), mdbTestOperatorSecret(), older, younger,
					secret("older-owner", "older_app", "older-pw"), secret("older-user", "x", "older-x-pw"),
					secret("younger-owner", "x", "younger-x-pw")).
				Build()
			r := &MysqlDatabaseReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(1 << 10), OpenDB: server.Dialer()}
			reconcileOne := func(name string) *v1beta1.MysqlDatabase {
				t.Helper()
				key := types.NamespacedName{Namespace: mdbTestNamespace, Name: name}
				if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
					t.Fatalf("Reconcile(%s): %v", name, err)
				}
				var out v1beta1.MysqlDatabase
				if err := c.Get(context.Background(), key, &out); err != nil {
					t.Fatal(err)
				}
				return &out
			}
			reason := func(m *v1beta1.MysqlDatabase) string {
				if c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionReady); c != nil {
					return c.Reason
				}
				return ""
			}

			first, second := "tenant-younger", "tenant-older"
			wantPw, loserReason := "younger-x-pw", v1beta1.ReasonUserClaimedBySibling
			if olderFirst {
				first, second = second, first
				wantPw, loserReason = "older-x-pw", v1beta1.ReasonOwnerConflict
			}
			if got := reconcileOne(first); got.Status.Phase != v1beta1.MysqlDatabasePhaseReady {
				t.Fatalf("%s: %s %q", first, got.Status.Phase, got.Status.Message)
			}
			mark := server.Counters()
			loser := reconcileOne(second)
			if reason(loser) != loserReason {
				t.Fatalf("%s: reason %q (%s), want %s", second, reason(loser), loser.Status.Message, loserReason)
			}
			if d := server.Counters().Sub(mark); d.ExecAttempts != 0 || d.Dials != 0 {
				t.Fatalf("the CR that does not hold x reached MySQL: %+v", d)
			}
			if pw, ok := server.PasswordOf("x", "%"); !ok || pw != wantPw {
				t.Fatalf("x's password = %q (exists %v), want the winner's", pw, ok)
			}
			// Stable: both re-run without moving.
			if got := reconcileOne(first); got.Status.Phase != v1beta1.MysqlDatabasePhaseReady {
				t.Fatalf("%s left Ready: %q", first, got.Status.Message)
			}
			if got := reconcileOne(second); reason(got) != loserReason {
				t.Fatalf("%s moved to %q", second, reason(got))
			}
		})
	}
}
