//go:build envtest

package envtest

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// Verified failover sweeps (#390) against a real API server.

// settleGroup publishes site as the settled active site of the env's group
// (single-server fake: both sites report the server's identity).
func settleGroup(t *testing.T, ns string, server *fakemysql.Server, site string, generation int64) {
	t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "main"}, &fg); err != nil {
		t.Fatal(err)
	}
	server.Mu.Lock()
	uuid := server.ServerUUID
	server.Mu.Unlock()
	fg.Status.ActiveSite = site
	fg.Status.TopologyGeneration = generation
	fg.Status.Sites = nil
	for _, name := range []string{"dc1", "dc2"} {
		state := v1beta1.SiteStateReadOnly
		if name == site {
			state = v1beta1.SiteStateWritable
		}
		fg.Status.Sites = append(fg.Status.Sites, v1beta1.SiteStatus{Name: name, State: state, ServerUUID: uuid})
	}
	at := metav1.NewTime(time.Now().Add(-time.Second))
	fg.Status.SetLastFailover(&at, site, "")
	fg.Status.SetLastFailoverSequence(generation)
	if err := k8sClient.Status().Update(ctx, &fg); err != nil {
		t.Fatal(err)
	}
}

// TestMysqlDatabase_ReceiptFieldsRoundTrip: the receipt fields are stored
// and served by the API server, and verifiedEpoch is bounded at 64
// characters by the CRD.
func TestMysqlDatabase_ReceiptFieldsRoundTrip(t *testing.T) {
	ns := createNamespace(t, "mdb-receipt")
	cr := newMysqlDatabaseCR(ns, "receipt")
	mustCreate(t, cr)
	at := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	cr.Status.VerifiedEpoch = strings.Repeat("ab", 16)
	cr.Status.VerifiedTime = &at
	cr.Status.LastAppliedHash = strings.Repeat("0", 32)
	if err := k8sClient.Status().Update(ctx, cr); err != nil {
		t.Fatalf("status update with a receipt: %v", err)
	}
	var got v1beta1.MysqlDatabase
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(cr), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.VerifiedEpoch != cr.Status.VerifiedEpoch || got.Status.VerifiedTime == nil || !got.Status.VerifiedTime.Equal(&at) {
		t.Fatalf("receipt did not round-trip: %q %v", got.Status.VerifiedEpoch, got.Status.VerifiedTime)
	}
	got.Status.VerifiedEpoch = strings.Repeat("x", 65)
	if err := k8sClient.Status().Update(ctx, &got); err == nil {
		t.Fatal("a 65-character verifiedEpoch was accepted")
	}
}

// TestMysqlDatabase_StaysReadyThroughFailover: 50 Ready tenants under a
// running manager; a lossless failover verifies every one of them on the
// new primary (receipts move to dc2) with zero Ready=False transitions, one
// status patch each and no SQL mutation.
func TestMysqlDatabase_StaysReadyThroughFailover(t *testing.T) {
	e := newTenantEnv(t, "mdb-sweep")
	e.server.Mu.Lock()
	e.server.PartialRevokes = true
	e.server.Mu.Unlock()
	settleGroup(t, e.ns, e.server, "dc1", 1)
	const n = 50
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("sweep-%02d", i)
		e.tenant(names[i], fmt.Sprintf("sweep_%02d", i))
	}
	waitAll := func(what string, ok func(*v1beta1.MysqlDatabase) bool) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for {
			var list v1beta1.MysqlDatabaseList
			if err := k8sClient.List(ctx, &list, client.InNamespace(e.ns)); err != nil {
				t.Fatal(err)
			}
			done := 0
			for i := range list.Items {
				if ok(&list.Items[i]) {
					done++
				}
			}
			if done == n {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d of %d", what, done, n)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	ready := func(m *v1beta1.MysqlDatabase) bool {
		c := meta.FindStatusCondition(m.Status.Conditions, v1beta1.ConditionReady)
		return c != nil && c.Status == metav1.ConditionTrue
	}
	waitAll("Ready with a receipt on dc1", func(m *v1beta1.MysqlDatabase) bool {
		return ready(m) && m.Status.ActiveSite == "dc1" && m.Status.VerifiedEpoch != ""
	})

	// Observe every write to the tenants from here on.
	wc, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	w, err := wc.Watch(ctx, &v1beta1.MysqlDatabaseList{}, client.InNamespace(e.ns))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	var mu sync.Mutex
	notReady, writes := 0, map[string]int{}
	go func() {
		for ev := range w.ResultChan() {
			m, ok := ev.Object.(*v1beta1.MysqlDatabase)
			if !ok || ev.Type != watch.Modified {
				continue
			}
			mu.Lock()
			writes[m.Name]++
			if !ready(m) {
				notReady++
			}
			mu.Unlock()
		}
	}()
	base := e.server.Counters()
	settleGroup(t, e.ns, e.server, "dc2", 2)
	waitAll("verified on dc2", func(m *v1beta1.MysqlDatabase) bool { return ready(m) && m.Status.ActiveSite == "dc2" })
	time.Sleep(2 * time.Second) // let any stray write arrive

	mu.Lock()
	defer mu.Unlock()
	if notReady != 0 {
		t.Fatalf("%d writes left a tenant not Ready during a lossless failover", notReady)
	}
	for _, name := range names {
		if writes[name] != 1 {
			t.Errorf("%s: %d writes during the sweep, want 1", name, writes[name])
		}
	}
	if d := e.server.Counters().Sub(base); d.Mutations != 0 {
		t.Fatalf("the sweep wrote %d statements to MySQL", d.Mutations)
	}
}

// conflictOnceClient changes the MysqlDatabase under the reconciler right
// after its first read of it (an annotation write moves the
// resourceVersion), so a stamp based on that read loses the race.
type conflictOnceClient struct {
	client.Client
	once sync.Once
}

func (c *conflictOnceClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if _, ok := obj.(*v1beta1.MysqlDatabase); ok {
		c.once.Do(func() {
			patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.com/touched":"1"}}}`))
			if err := k8sClient.Patch(ctx, obj.DeepCopyObject().(client.Object), patch); err != nil {
				panic(err)
			}
		})
	}
	return nil
}

// TestMysqlDatabase_VerifiedStampConflictRequeues: the verified stamp is an
// optimistic-lock patch: a write in between makes it fail with a conflict,
// the reconcile requeues at once without stamping, and the next one
// verifies from scratch.
func TestMysqlDatabase_VerifiedStampConflictRequeues(t *testing.T) {
	ns := createNamespace(t, "mdb-conflict")
	server := fakemysql.NewServer("primary")
	server.AddUser("operator", "op-pw")
	mustCreate(t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "mysql-operator", Namespace: ns},
		Data: map[string][]byte{"username": []byte("operator"), "password": []byte("op-pw")}})
	mustCreate(t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "c-owner", Namespace: ns},
		Data: map[string][]byte{"username": []byte("conflict_app"), "password": []byte("pw")}})
	mustCreate(t, &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "main", Namespace: ns},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Image:       "mysql:9.7",
			Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "mysql-operator"},
			Sites: []v1beta1.SiteSpec{
				{Name: "dc1", ServerID: 101, Zone: "z1", LoadBalancerIP: "203.0.113.1",
					TaintNodeSelector: map[string]string{"s": "dc1"}, Storage: v1beta1.StorageSpec{StorageClassName: "standard", Size: "10Gi"}},
				{Name: "dc2", ServerID: 102, Zone: "z2", LoadBalancerIP: "203.0.113.2",
					TaintNodeSelector: map[string]string{"s": "dc2"}, Storage: v1beta1.StorageSpec{StorageClassName: "standard", Size: "10Gi"}},
			},
			DNS: v1beta1.DNSSpec{Hostname: "main.az.example.com", TTLSeconds: 60},
		},
	})
	settleGroup(t, ns, server, "dc1", 1)
	mustCreate(t, &v1beta1.MysqlDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: ns, Finalizers: []string{v1beta1.MysqlDatabaseFinalizer}},
		Spec: v1beta1.MysqlDatabaseSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "main"},
			DatabaseName:     "conflict_db",
			Owner:            v1beta1.MysqlDatabaseOwner{SecretName: "c-owner"},
		},
	})
	direct := newDirectIndexClient(t)
	r := &controller.MysqlDatabaseReconciler{Client: direct, Scheme: scheme, Recorder: record.NewFakeRecorder(64), OpenDB: server.Dialer()}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "c"}}
	get := func() *v1beta1.MysqlDatabase {
		var m v1beta1.MysqlDatabase
		if err := k8sClient.Get(ctx, req.NamespacedName, &m); err != nil {
			t.Fatal(err)
		}
		return &m
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	first := get().Status.VerifiedEpoch
	if first == "" {
		t.Fatal("test premise broken: no receipt after the first apply")
	}
	settleGroup(t, ns, server, "dc2", 2)

	r.Client = &conflictOnceClient{Client: direct}
	res, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("a lost optimistic-lock race must not be an error: %v", err)
	}
	if !res.Requeue {
		t.Fatalf("result %+v, want an immediate requeue", res)
	}
	if got := get(); got.Status.VerifiedEpoch != first || got.Status.ActiveSite != "dc1" {
		t.Fatal("the conflicting stamp was written")
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := get(); got.Status.VerifiedEpoch == first || got.Status.ActiveSite != "dc2" {
		t.Fatalf("not verified after the requeue: %q on %q", got.Status.VerifiedEpoch, got.Status.ActiveSite)
	}
}
