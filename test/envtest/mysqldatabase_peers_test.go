//go:build envtest

package envtest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// Issue #175 item 2 ("status-only writes bypass the 60 s failure backoff"),
// against a real API server and a real manager: the MysqlDatabase
// controller as cmd/bloodraven wires it, the in-memory MySQL model as the
// primary. A tenant whose account creation MySQL refuses stamps its
// write-ahead record and withdraws it on every attempt; each test counts
// reconciles per CR (the reconciler's one MysqlDatabase Get per reconcile)
// to detect wakes that bypass the failure backoff.

// directIndexClient serves the MysqlDatabase reconciler's cache-index field
// selectors over a direct API client: the API server supports no custom
// field selectors, so a List naming a registered index is a plain List
// filtered by the production extractor. Tests that call Reconcile without a
// manager use it; managers register the indexes on their cache.
type directIndexClient struct {
	client.Client
	index map[string]client.IndexerFunc
}

func (c *directIndexClient) IndexField(_ context.Context, obj client.Object, field string, fn client.IndexerFunc) error {
	if _, ok := obj.(*v1beta1.MysqlDatabase); ok {
		c.index[field] = fn
	}
	return nil
}

func newDirectIndexClient(t *testing.T) client.Client {
	t.Helper()
	c := &directIndexClient{Client: k8sClient, index: map[string]client.IndexerFunc{}}
	if err := controller.RegisterMysqlDatabaseIndexes(ctx, c); err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *directIndexClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	lo := (&client.ListOptions{}).ApplyOptions(opts)
	mdbs, isMdb := list.(*v1beta1.MysqlDatabaseList)
	if !isMdb || lo.FieldSelector == nil || lo.FieldSelector.Empty() {
		return c.Client.List(ctx, list, opts...)
	}
	reqs := lo.FieldSelector.Requirements()
	if len(reqs) != 1 {
		return fmt.Errorf("directIndexClient: %d field requirements, want one", len(reqs))
	}
	extract, ok := c.index[reqs[0].Field]
	if !ok {
		return fmt.Errorf("directIndexClient: no index %q registered", reqs[0].Field)
	}
	var all v1beta1.MysqlDatabaseList
	if err := c.Client.List(ctx, &all, client.InNamespace(lo.Namespace)); err != nil {
		return err
	}
	mdbs.Items = nil
	for i := range all.Items {
		if slices.Contains(extract(&all.Items[i]), reqs[0].Value) {
			mdbs.Items = append(mdbs.Items, all.Items[i])
		}
	}
	return nil
}

// reconcileCounter counts reconciles per CR name: Reconcile reads its CR
// with exactly one MysqlDatabase Get, and nothing else Gets one.
type reconcileCounter struct {
	client.Client
	mu     sync.Mutex
	counts map[string]int
	last   map[string]time.Time
	times  map[string][]time.Time
}

func (c *reconcileCounter) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1beta1.MysqlDatabase); ok {
		c.mu.Lock()
		c.counts[key.Name]++
		c.last[key.Name] = time.Now()
		c.times[key.Name] = append(c.times[key.Name], time.Now())
		c.mu.Unlock()
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *reconcileCounter) count(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[name]
}

// tenantEnv is one namespace with a group, its operator Secret, an
// in-memory primary and a running manager with the MysqlDatabase controller.
type tenantEnv struct {
	t       *testing.T
	ns      string
	server  *fakemysql.Server
	counter *reconcileCounter
	mu      sync.Mutex
	gate    map[string]chan struct{}
}

func newTenantEnv(t *testing.T, prefix string) *tenantEnv {
	t.Helper()
	e := &tenantEnv{t: t, ns: createNamespace(t, prefix), server: fakemysql.NewServer("primary"),
		gate: map[string]chan struct{}{}}
	e.server.AddUser("operator", "op-pw")
	e.server.SetStatementRetention(false)
	e.server.Mu.Lock()
	e.server.StatementFault = e.fault
	e.server.Mu.Unlock()

	mustCreate(t, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "mysql-operator", Namespace: e.ns},
		Data:       map[string][]byte{"username": []byte("operator"), "password": []byte("op-pw")},
	})
	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "main", Namespace: e.ns},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Image:       "mysql:9.7",
			Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "mysql-operator"},
			Sites: []v1beta1.SiteSpec{
				{Name: "dc1", ServerID: 101, Zone: "main-dc1", LoadBalancerIP: "203.0.113.1",
					TaintNodeSelector: map[string]string{"bloodraven.shipstream.io/site.main": "dc1"},
					Storage:           v1beta1.StorageSpec{StorageClassName: "standard", Size: "10Gi"}},
				{Name: "dc2", ServerID: 102, Zone: "main-dc2", LoadBalancerIP: "203.0.113.2",
					TaintNodeSelector: map[string]string{"bloodraven.shipstream.io/site.main": "dc2"},
					Storage:           v1beta1.StorageSpec{StorageClassName: "standard", Size: "10Gi"}},
			},
			DNS: v1beta1.DNSSpec{Hostname: "main.az.example.com", TTLSeconds: 60},
		},
	}
	mustCreate(t, fg)
	fg.Status.ActiveSite = "dc1"
	if err := k8sClient.Status().Update(ctx, fg); err != nil {
		t.Fatalf("update group status: %v", err)
	}

	skip := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             ctrlconfig.Controller{SkipNameValidation: &skip},
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{e.ns: {}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	e.counter = &reconcileCounter{Client: mgr.GetClient(), counts: map[string]int{}, last: map[string]time.Time{}, times: map[string][]time.Time{}}
	r := &controller.MysqlDatabaseReconciler{
		Client:   e.counter,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(1 << 14),
		OpenDB:   e.server.Dialer(),
	}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	mgrCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(mgrCtx) }()
	t.Cleanup(func() {
		stop()
		<-done
		e.mu.Lock()
		for _, ch := range e.gate {
			select {
			case <-ch:
			default:
				close(ch)
			}
		}
		e.mu.Unlock()
	})
	return e
}

func mustCreate(t *testing.T, obj client.Object) {
	t.Helper()
	if err := k8sClient.Create(ctx, obj); err != nil {
		t.Fatalf("create %T %s: %v", obj, obj.GetName(), err)
	}
}

// fault holds a gated user's CREATE USER until its gate closes and then
// refuses it, the way MySQL refuses a statement (it did not run): a tenant
// held mid-reconcile, between its write-ahead stamp and its failure.
func (e *tenantEnv) fault(stmt string) (bool, error) {
	if !strings.HasPrefix(stmt, "CREATE USER IF NOT EXISTS '") {
		return false, nil
	}
	name, _, _ := strings.Cut(strings.TrimPrefix(stmt, "CREATE USER IF NOT EXISTS '"), "'")
	e.mu.Lock()
	gate := e.gate[name]
	e.mu.Unlock()
	if gate == nil {
		return false, nil
	}
	<-gate
	return false, &mysqldriver.MySQLError{Number: 1227, Message: "Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation"}
}

// refuse makes MySQL refuse to create the named accounts (or accept them
// again).
func (e *tenantEnv) refuse(on bool, names ...string) {
	if on {
		e.server.RefuseAccountCreation(names...)
		return
	}
	e.server.AcceptAccountCreation(names...)
}

// tenant creates a CR (finalizer already set, so its first reconcile
// applies) owned by owner, with its owner Secret unless secretless.
func (e *tenantEnv) tenant(name, owner string, mutate ...func(*v1beta1.MysqlDatabase)) {
	e.t.Helper()
	if owner != "" {
		mustCreate(e.t, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-owner", Namespace: e.ns},
			Data:       map[string][]byte{"username": []byte(owner), "password": []byte("pw-" + owner)},
		})
	}
	cr := &v1beta1.MysqlDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns, Finalizers: []string{v1beta1.MysqlDatabaseFinalizer}},
		Spec: v1beta1.MysqlDatabaseSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "main"},
			DatabaseName:     strings.ReplaceAll(name, "-", "_"),
			Owner:            v1beta1.MysqlDatabaseOwner{SecretName: name + "-owner"},
		},
	}
	for _, f := range mutate {
		f(cr)
	}
	mustCreate(e.t, cr)
}

func withGrants(names ...string) func(*v1beta1.MysqlDatabase) {
	return func(m *v1beta1.MysqlDatabase) {
		for _, n := range names {
			m.Spec.Grants = append(m.Spec.Grants, v1beta1.MysqlDatabaseGrant{Username: n, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}})
		}
	}
}

func (e *tenantEnv) get(name string) *v1beta1.MysqlDatabase {
	e.t.Helper()
	var m v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: e.ns, Name: name}, &m); err != nil {
		e.t.Fatal(err)
	}
	return &m
}

func (e *tenantEnv) reason(name string) string {
	c := meta.FindStatusCondition(e.get(name).Status.Conditions, v1beta1.ConditionReady)
	if c == nil {
		return ""
	}
	return c.Reason
}

// waitReason waits until every named CR's Ready reason is one of want.
func (e *tenantEnv) waitReason(timeout time.Duration, names []string, want ...string) {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var stuck []string
		var list v1beta1.MysqlDatabaseList
		if err := k8sClient.List(ctx, &list, client.InNamespace(e.ns)); err != nil {
			e.t.Fatal(err)
		}
		byName := map[string]string{}
		for i := range list.Items {
			if c := meta.FindStatusCondition(list.Items[i].Status.Conditions, v1beta1.ConditionReady); c != nil {
				byName[list.Items[i].Name] = c.Reason
			}
		}
		for _, n := range names {
			if !slices.Contains(want, byName[n]) {
				stuck = append(stuck, n+"="+byName[n])
			}
		}
		if len(stuck) == 0 {
			return
		}
		if time.Now().After(deadline) {
			if len(stuck) > 10 {
				stuck = append(stuck[:10], fmt.Sprintf("... %d more", len(stuck)-10))
			}
			e.t.Fatalf("not %v after %v: %v", want, timeout, stuck)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// All callers check Failed tenants for wakes that bypass the backoff.
// Count the first reconcile and every early wake, even after a scheduled
// retry. Creating all 500 storm tenants can take longer than the retry.
func (e *tenantEnv) assertAtMost(max int, names []string, why string) {
	e.t.Helper()
	e.counter.mu.Lock()
	defer e.counter.mu.Unlock()
	var over []string
	for _, n := range names {
		times := e.counter.times[n]
		count := 0
		for i, at := range times {
			if i == 0 || at.Sub(times[i-1]) < controller.MysqlDatabaseFailedRequeue {
				count++
			}
		}
		if count > max {
			var ts []string
			for _, at := range times {
				ts = append(ts, at.Format("15:04:05.000"))
			}
			over = append(over, fmt.Sprintf("%s=%d (all reconciles at %v)", n, count, ts))
		}
	}
	if len(over) > 0 {
		if len(over) > 10 {
			over = append(over[:10], fmt.Sprintf("... %d more", len(over)-10))
		}
		e.t.Fatalf("%s: reconciled more than %d times: %v", why, max, over)
	}
}

// releaseWakesBlocked checks that a real arbitration release still wakes a
// blocked tenant at once: holder (older, owner Secret missing, so it parks
// Pending with no SQL) records the name blocked's Secret resolves to, which
// fails blocked OwnerConflict; withdrawing the record must reconcile
// blocked within 2 s.
func (e *tenantEnv) releaseWakesBlocked() {
	e.t.Helper()
	e.tenant("arb-holder", "")
	holder := e.get("arb-holder")
	base := holder.DeepCopy()
	holder.Status.OwnerUser = "arb_contested"
	if err := k8sClient.Status().Patch(ctx, holder, client.MergeFrom(base)); err != nil {
		e.t.Fatal(err)
	}
	time.Sleep(time.Second) // a strictly younger creation timestamp
	e.tenant("arb-blocked", "arb_contested")
	e.waitReason(30*time.Second, []string{"arb-blocked"}, v1beta1.ReasonOwnerConflict)
	before := e.counter.count("arb-blocked")

	holder = e.get("arb-holder")
	base = holder.DeepCopy()
	holder.Status.OwnerUser = ""
	if err := k8sClient.Status().Patch(ctx, holder, client.MergeFrom(base)); err != nil {
		e.t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for e.counter.count("arb-blocked") == before {
		if time.Now().After(deadline) {
			e.t.Fatal("releasing the sibling's record did not reconcile the blocked tenant within 2s")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// failureWindow is shorter than the 60 s failure retry, with margin.
const failureWindow = 20 * time.Second

// TestMysqlDatabase_FailedStatusWritesDoNotWakeTheReconciler: a tenant whose
// owner account MySQL refuses goes Failed after a write-ahead stamp, and its
// own status writes (Applying, then Failed with the record withdrawn) do
// not re-run it before the 60 s retry.
func TestMysqlDatabase_FailedStatusWritesDoNotWakeTheReconciler(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t, "mydb-failwake")
	e.refuse(true, "lonely_app")
	e.tenant("lonely", "lonely_app")
	e.waitReason(30*time.Second, []string{"lonely"}, v1beta1.ReasonMySQLError)
	time.Sleep(failureWindow)
	e.assertAtMost(2, []string{"lonely"}, "a Failed tenant's own status writes")
	if n := e.counter.count("lonely"); n != 1 {
		t.Logf("lonely reconciled %d times (want 1; 2 is within the bound)", n)
	}
}

// TestMysqlDatabase_FailingPeersDoNotWakeEachOther: two unrelated failing
// tenants and a healthy one on one group. Before the narrowed fan-out each
// failing attempt's write-ahead record and its withdrawal woke the whole
// group, so the two failing tenants re-ran each other continuously and the
// healthy one re-ran with them.
func TestMysqlDatabase_FailingPeersDoNotWakeEachOther(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t, "mydb-peers")
	e.refuse(true, "fail_a", "fail_b")
	e.tenant("healthy", "healthy_app")
	e.waitReason(30*time.Second, []string{"healthy"}, v1beta1.ReasonDatabaseReconciled)
	settled := e.counter.count("healthy")

	e.tenant("fail-a", "fail_a")
	e.tenant("fail-b", "fail_b")
	e.waitReason(30*time.Second, []string{"fail-a", "fail-b"}, v1beta1.ReasonMySQLError)
	time.Sleep(failureWindow)
	e.assertAtMost(2, []string{"fail-a", "fail-b"}, "unrelated failing peers")
	if n := e.counter.count("healthy") - settled; n != 0 {
		t.Fatalf("the healthy tenant reconciled %d times after it settled", n)
	}
	e.releaseWakesBlocked()
}

// TestMysqlDatabase_SharedGrantPrincipalStorm: 500 tenants share one
// grants[] principal and all fail. Every failing attempt changes the
// tenant's recorded names; sharing a grants[] name must not make those
// changes wake the other 499, so the per-tenant reconcile count stays
// bounded whatever N is.
func TestMysqlDatabase_SharedGrantPrincipalStorm(t *testing.T) {
	t.Parallel()
	const n = 500
	e := newTenantEnv(t, "mydb-storm")
	e.server.AddUser("cdc_reader", "cdc-pw")
	var names, owners []string
	for i := range n {
		names = append(names, fmt.Sprintf("storm-%03d", i))
		owners = append(owners, fmt.Sprintf("storm_%03d", i))
	}
	e.refuse(true, owners...)
	start := time.Now()
	for i := range n {
		e.tenant(names[i], owners[i], withGrants("cdc_reader"))
	}
	e.waitReason(3*time.Minute, names, v1beta1.ReasonMySQLError)
	t.Logf("%d tenants created and failed once in %v", n, time.Since(start).Round(time.Second))
	time.Sleep(failureWindow)
	e.assertAtMost(2, names, "tenants sharing a grants[] principal")
	e.releaseWakesBlocked()
}

// TestMysqlDatabase_ReciprocalGrantsCycleRespectsBackoff: A owns alice and
// grants bob; B owns bob and grants alice; MySQL refuses both accounts.
// Each attempt's record of its owner wakes the other (it grant-references
// the name), a real delta cycle; the deferral guard holds each wake to the
// recipient's own retry time. Once MySQL accepts again, both recover on
// their retries (B within its first retry; A, whose first retry may find
// bob still missing, within its next), never stalled.
func TestMysqlDatabase_ReciprocalGrantsCycleRespectsBackoff(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t, "mydb-cycle")
	e.refuse(true, "alice", "bob")
	e.tenant("tenant-a", "alice", withGrants("bob"))
	e.tenant("tenant-b", "bob", withGrants("alice"))
	pair := []string{"tenant-a", "tenant-b"}
	e.waitReason(30*time.Second, pair, v1beta1.ReasonMySQLError)
	failedAt := time.Now()
	time.Sleep(failureWindow)
	e.assertAtMost(2, pair, "a reciprocal grants pair whose accounts MySQL refuses")
	e.releaseWakesBlocked()

	e.refuse(false, "alice", "bob")
	// Two retry periods (60 s each, the second one A's if it retried before
	// bob existed) plus slack for a loaded host.
	e.waitReason(time.Until(failedAt.Add(150*time.Second)), pair, v1beta1.ReasonDatabaseReconciled)
}

// TestMysqlDatabase_PeerEventsWhileApplyingRespectBackoff: peer events that
// arrive while a tenant is mid-reconcile (between its write-ahead stamp and
// the refusal) must not re-run it as soon as that reconcile fails: its next
// run waits for the retry time the failure set.
func TestMysqlDatabase_PeerEventsWhileApplyingRespectBackoff(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t, "mydb-inflight")
	e.server.AddUser("shared_reader", "pw")
	gate := make(chan struct{})
	e.mu.Lock()
	e.gate["slow_app"] = gate
	e.mu.Unlock()
	e.tenant("slow", "slow_app", withGrants("shared_reader"))
	// poker records and releases a name slow grant-references; its owner
	// Secret is missing so it parks Pending and runs no SQL. It is created
	// a second later so it does not outrank slow (an older CR without a
	// readable owner Secret parks its juniors PeerOwnerSecretMissing).
	time.Sleep(1100 * time.Millisecond)
	e.tenant("poker", "")

	// Wait until slow is blocked inside its CREATE USER (after the stamp).
	deadline := time.Now().Add(30 * time.Second)
	for e.reason("slow") != v1beta1.ReasonApplying {
		if time.Now().After(deadline) {
			t.Fatalf("slow never reached Applying: %q", e.reason("slow"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := range 4 {
		poker := e.get("poker")
		base := poker.DeepCopy()
		if i%2 == 0 {
			poker.Status.PendingOwnerUser = "shared_reader"
		} else {
			poker.Status.PendingOwnerUser = ""
		}
		if err := k8sClient.Status().Patch(ctx, poker, client.MergeFrom(base)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	before := e.counter.count("slow")
	close(gate)
	e.waitReason(10*time.Second, []string{"slow"}, v1beta1.ReasonMySQLError)
	time.Sleep(failureWindow)
	if n := e.counter.count("slow") - before; n != 0 {
		t.Fatalf("slow re-ran %d times within %v of its failure: the peer events that arrived while it was applying bypassed its retry", n, failureWindow)
	}
	e.releaseWakesBlocked()
}
