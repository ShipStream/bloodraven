package component

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// TestTenantVerifySiteLossBudget (#400): a site loss fails four groups over
// at once in one operator process, whose snapshot budget holds about one
// and a half of their snapshots. Groups whose read does not fit beside the
// others' wait (overBudget, on their back-off) instead of being re-applied:
// every tenant is verified on the new primary with no SQL write on any of
// them, stays Ready throughout, the budget is never exceeded, it did refuse
// reads, and nothing stays charged once the sweeps drained.
func TestTenantVerifySiteLossBudget(t *testing.T) {
	const groups, tenants = 4, 6
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	clock := &verifyClock{t: time.Now().UTC().Truncate(time.Second)}
	cluster := fakemysql.NewCluster()
	servers := map[string]*fakemysql.Server{}
	groupName := func(g int) string { return fmt.Sprintf("site-loss-%d", g) }
	tenantName := func(g, i int) string { return fmt.Sprintf("sl%d-tenant-%d", g, i) }
	objs := []client.Object{mdbOperatorSecret()}
	for g := range groups {
		fg := mdbGroup("dc1")
		fg.Name = groupName(g)
		fg.UID = types.UID("uid-" + fg.Name)
		objs = append(objs, fg)
		for _, site := range []string{"dc1", "dc2"} {
			s := cluster.AddServer(fg.Name + "-" + site)
			s.AddUser("operator", "op-pw")
			s.AddUser("reader", "reader-pw")
			s.PartialRevokes = true
			s.HashRounds = 5000
			s.Now = clock.now
			cluster.Route(fmt.Sprintf("mysql-%s-%s-internal.%s.svc.cluster.local:3306", fg.Name, site, mdbNamespace), s)
			servers[fg.Name+"/"+site] = s
		}
		for i := range tenants {
			name := tenantName(g, i)
			objs = append(objs, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name + "-owner", Namespace: mdbNamespace},
				Data:       map[string][]byte{"username": []byte(fmt.Sprintf("sl%d_t%d_app", g, i)), "password": []byte("pw-" + name)},
			})
			objs = append(objs, withUID(mdbCR(func(m *v1beta1.MysqlDatabase) {
				m.Name = name
				m.Spec.FailoverGroupRef.Name = fg.Name
				m.Spec.DatabaseName = fmt.Sprintf("sl%d_t%d_db", g, i)
				m.Spec.Owner.SecretName = name + "-owner"
				m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: "reader", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
			})))
		}
	}
	var mu sync.Mutex
	var phases []string
	builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.MysqlDatabase{}, &v1beta1.MysqlFailoverGroup{})
	if err := controller.RegisterMysqlDatabaseIndexes(context.Background(), fakeBuilderIndexer{builder}); err != nil {
		t.Fatal(err)
	}
	c := builder.WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if mdb, ok := obj.(*v1beta1.MysqlDatabase); ok && sub == "status" {
				mu.Lock()
				phases = append(phases, string(mdb.Status.Phase))
				mu.Unlock()
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	}).Build()
	newReconciler := func(budget int64) *controller.MysqlDatabaseReconciler {
		return &controller.MysqlDatabaseReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(1000),
			OpenDB: cluster.Dialer(), Now: clock.now, SnapshotMemoryBudget: budget}
	}
	publish := func(g int, active string, failover bool) {
		var fg v1beta1.MysqlFailoverGroup
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: groupName(g)}, &fg); err != nil {
			t.Fatal(err)
		}
		fg.Status.ActiveSite = active
		if failover {
			fg.Status.TopologyGeneration++
			at := metav1.NewTime(clock.now())
			fg.Status.SetLastFailover(&at, active, "")
			fg.Status.SetLastFailoverSequence(fg.Status.LastFailoverSequence() + 1)
		}
		fg.Status.Sites = nil
		for _, site := range []string{"dc1", "dc2"} {
			state := v1beta1.SiteStateReadOnly
			if site == active {
				state = v1beta1.SiteStateWritable
			}
			s := servers[fg.Name+"/"+site]
			s.Mu.Lock()
			uuid := s.ServerUUID
			s.Mu.Unlock()
			fg.Status.Sites = append(fg.Status.Sites, v1beta1.SiteStatus{Name: site, State: state, ServerUUID: uuid})
		}
		if err := c.Status().Update(context.Background(), &fg); err != nil {
			t.Fatal(err)
		}
	}
	reconcile := func(r *controller.MysqlDatabaseReconciler, name string) {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: mdbNamespace, Name: name}}); err != nil {
			t.Errorf("Reconcile(%s): %v", name, err)
		}
	}
	get := func(name string) *v1beta1.MysqlDatabase {
		var m v1beta1.MysqlDatabase
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: name}, &m); err != nil {
			t.Fatal(err)
		}
		return &m
	}

	// Every tenant Ready on dc1, everything replicated to dc2.
	setup := newReconciler(0)
	for g := range groups {
		publish(g, "dc1", false)
		for i := range tenants {
			reconcile(setup, tenantName(g, i))
			if m := get(tenantName(g, i)); m.Status.Phase != v1beta1.MysqlDatabasePhaseReady {
				t.Fatalf("%s: %s %q", m.Name, m.Status.Phase, m.Status.Message)
			}
		}
		if err := cluster.Replicate(groupName(g)+"-dc1", groupName(g)+"-dc2", -1); err != nil {
			t.Fatal(err)
		}
	}
	clock.advance(time.Second)

	// The site loss: every group fails over to dc2 in the same window.
	for g := range groups {
		publish(g, "dc2", true)
	}
	base := map[string]fakemysql.Counters{}
	for g := range groups {
		base[groupName(g)] = servers[groupName(g)+"/dc2"].Counters()
	}
	mu.Lock()
	phases = nil
	mu.Unlock()

	// One group's snapshot, measured by a process with room to spare.
	peak := func() int64 {
		return int64(testutil.ToFloat64(metrics.MysqlDatabaseSnapshotBudgetBytes.WithLabelValues("peak")))
	}
	used := func() int64 {
		return int64(testutil.ToFloat64(metrics.MysqlDatabaseSnapshotBudgetBytes.WithLabelValues("used")))
	}
	reconcile(newReconciler(1<<40), tenantName(0, 0))
	size := peak()
	if size <= 0 {
		t.Fatal("no snapshot was charged")
	}
	limit := size * 3 / 2
	contention := func() (n float64) {
		for g := range groups {
			n += testutil.ToFloat64(metrics.MysqlDatabaseSnapshotBudgetRefusalsTotal.WithLabelValues(mdbNamespace, groupName(g), metrics.SnapshotBudgetRefusalContention))
		}
		return n
	}
	refusedBefore := contention()

	// The operator process under test: every tenant reconciled at once,
	// round after round, the clock moving past the groups' back-offs.
	r := newReconciler(limit)
	done := func(g, i int) bool {
		m := get(tenantName(g, i))
		return m.Status.Phase == v1beta1.MysqlDatabasePhaseReady && m.Status.ActiveSite == "dc2"
	}
	rounds := 0
	for ; rounds < 20; rounds++ {
		var pending [][2]int
		for g := range groups {
			for i := range tenants {
				if !done(g, i) {
					pending = append(pending, [2]int{g, i})
				}
			}
		}
		if len(pending) == 0 {
			break
		}
		var wg sync.WaitGroup
		for _, p := range pending {
			wg.Add(1)
			go func() {
				defer wg.Done()
				reconcile(r, tenantName(p[0], p[1]))
			}()
		}
		wg.Wait()
		if p := peak(); p > limit {
			t.Fatalf("round %d: peak %d over the budget %d", rounds, p, limit)
		}
		clock.advance(5 * time.Second)
	}
	for g := range groups {
		for i := range tenants {
			if !done(g, i) {
				m := get(tenantName(g, i))
				t.Fatalf("%s not verified after %d rounds: %s on %q, %q", m.Name, rounds, m.Status.Phase, m.Status.ActiveSite, m.Status.Message)
			}
		}
		d := servers[groupName(g)+"/dc2"].Counters().Sub(base[groupName(g)])
		if d.ExecAttempts != 0 || d.Mutations != 0 {
			t.Fatalf("%s: tenants took the full path (exec attempts %d, mutations %d)", groupName(g), d.ExecAttempts, d.Mutations)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if slices.ContainsFunc(phases, func(p string) bool { return p != string(v1beta1.MysqlDatabasePhaseReady) }) {
		t.Fatalf("a tenant left Ready: status patches %v", phases)
	}
	if contention() <= refusedBefore {
		t.Fatal("the budget never refused a read: the test does not contend")
	}
	if u := used(); u != 0 {
		t.Fatalf("%d bytes still charged after every sweep drained", u)
	}
	t.Logf("snapshot %d bytes, budget %d, %d rounds, %.0f contention refusals", size, limit, rounds, contention()-refusedBefore)
}
