package controller

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func concurrentTestFG(namespace, name string, uid types.UID) *v1beta1.MysqlFailoverGroup {
	fg := plannedFailoverFG("")
	fg.Namespace = namespace
	fg.Name = name
	fg.UID = uid
	fg.Status.TopologyGeneration = 7
	fg.Status.Conditions = []metav1.Condition{
		{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Healthy", LastTransitionTime: metav1.Now()},
	}
	return fg
}

func TestDeploymentLeaseBeginPlannedDoesNotBlockOtherGroup(t *testing.T) {
	fgA := concurrentTestFG("default", "group-a", "uid-group-a")
	fgB := concurrentTestFG("default", "group-b", "uid-group-b")

	scheme := testScheme()
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	// Pre-register optional external-dns GVKs so controller-runtime's fakeClient
	// does not lazily mutate the shared Scheme map during concurrent List calls.
	scheme.AddKnownTypeWithName(
		schema.GroupVersionKind{Group: "externaldns.k8s.io", Version: "v1alpha1", Kind: "DNSEndpoint"},
		&metav1.PartialObjectMetadata{},
	)
	scheme.AddKnownTypeWithName(
		schema.GroupVersionKind{Group: "externaldns.k8s.io", Version: "v1alpha1", Kind: "DNSEndpointList"},
		&metav1.PartialObjectMetadataList{},
	)

	enteredGroupA := make(chan struct{})
	releaseGroupA := make(chan struct{})
	var blockedOnce atomic.Bool

	base := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(fgA, fgB).
		WithObjects(fgA, fgB).
		Build()

	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.MysqlFailoverGroup); ok && key.Name == fgA.Name && blockedOnce.CompareAndSwap(false, true) {
				close(enteredGroupA)
				select {
				case <-releaseGroupA:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})

	m := NewDeploymentLeaseManager(c, c, record.NewFakeRecorder(100))
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
	m.SetClock(func() time.Time { return now })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Start BeginPlanned on group A and wait until it is blocked on its uncached API Get.
	beginADone := make(chan error, 1)
	go func() {
		hold, err := m.BeginPlanned(ctx, fgA, deploymentOperationPlannedFailover)
		if err != nil {
			beginADone <- err
			return
		}
		if hold != nil {
			beginADone <- fmt.Errorf("unexpected hold on group A: %+v", hold)
			return
		}
		beginADone <- nil
	}()

	select {
	case <-enteredGroupA:
	case <-time.After(2 * time.Second):
		t.Fatal("group A did not enter BeginPlanned uncached API call")
	}

	// While group A is blocked inside BeginPlanned, group B's lease operations
	// (Grant, Renew, Hold, GroupSnapshot, Release, BeginPlanned, EndPlanned) must
	// all complete without waiting on group A.
	groupBDone := make(chan error, 1)
	go func() {
		mig, err := m.Grant(ctx, fgB, "migration", "op-b1", "inst-b", "tenant-ns", "deployer", 60)
		if err != nil {
			groupBDone <- fmt.Errorf("group B migration Grant: %w", err)
			return
		}
		holdRes, err := m.Grant(ctx, fgB, "failover-hold", "op-b1", "inst-b", "tenant-ns", "deployer", 60)
		if err != nil {
			groupBDone <- fmt.Errorf("group B failover-hold Grant: %w", err)
			return
		}
		if _, err := m.Renew(ctx, fgB, "migration", "op-b1", "inst-b", "tenant-ns", "deployer", mig.Token, 60); err != nil {
			groupBDone <- fmt.Errorf("group B migration Renew: %w", err)
			return
		}
		if _, err := m.GroupSnapshot(ctx, fgB); err != nil {
			groupBDone <- fmt.Errorf("group B GroupSnapshot: %w", err)
			return
		}
		held, err := m.Hold(ctx, fgB)
		if err != nil || held == nil {
			groupBDone <- fmt.Errorf("group B Hold: held=%v err=%w", held, err)
			return
		}
		if err := m.Release(ctx, fgB, "failover-hold", "op-b1", "inst-b", "tenant-ns", "deployer", holdRes.Token); err != nil {
			groupBDone <- fmt.Errorf("group B failover-hold Release: %w", err)
			return
		}
		if err := m.Release(ctx, fgB, "migration", "op-b1", "inst-b", "tenant-ns", "deployer", mig.Token); err != nil {
			groupBDone <- fmt.Errorf("group B migration Release: %w", err)
			return
		}
		h, err := m.BeginPlanned(ctx, fgB, deploymentOperationOrderedUpdate)
		if err != nil || h != nil {
			groupBDone <- fmt.Errorf("group B BeginPlanned: hold=%v err=%w", h, err)
			return
		}
		m.EndPlanned(fgB)
		groupBDone <- nil
	}()

	select {
	case err := <-groupBDone:
		if err != nil {
			close(releaseGroupA)
			t.Fatalf("group B operations failed while group A was blocked: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(releaseGroupA)
		t.Fatal("group B was blocked by group A's BeginPlanned")
	}

	// Unblock group A and confirm it completes and cleans up.
	close(releaseGroupA)
	select {
	case err := <-beginADone:
		if err != nil {
			t.Fatalf("group A BeginPlanned failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("group A BeginPlanned did not finish after unblock")
	}
	m.EndPlanned(fgA)

	// Per-group locks must be cleaned up once no callers hold or wait on them.
	m.groupLocksMu.Lock()
	remaining := len(m.groupLocks)
	m.groupLocksMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected 0 retained groupLocks after completion, got %d", remaining)
	}
}

func TestDeploymentLeasePerGroupLockConcurrentStress(t *testing.T) {
	scheme := testScheme()
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	// Pre-register optional external-dns GVKs so controller-runtime's fakeClient
	// does not lazily mutate the shared Scheme map during concurrent List calls.
	scheme.AddKnownTypeWithName(
		schema.GroupVersionKind{Group: "externaldns.k8s.io", Version: "v1alpha1", Kind: "DNSEndpoint"},
		&metav1.PartialObjectMetadata{},
	)
	scheme.AddKnownTypeWithName(
		schema.GroupVersionKind{Group: "externaldns.k8s.io", Version: "v1alpha1", Kind: "DNSEndpointList"},
		&metav1.PartialObjectMetadataList{},
	)

	const numGroups = 4
	groups := make([]*v1beta1.MysqlFailoverGroup, numGroups)
	objs := make([]client.Object, numGroups)
	for i := range numGroups {
		fg := concurrentTestFG("default", fmt.Sprintf("stress-%d", i), types.UID(fmt.Sprintf("uid-stress-%d", i)))
		groups[i] = fg
		objs[i] = fg
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(objs...).
		WithObjects(objs...).
		Build()

	m := NewDeploymentLeaseManager(c, c, record.NewFakeRecorder(500))
	ctx := context.Background()

	var wg sync.WaitGroup
	for g := range numGroups {
		fg := groups[g]
		for worker := range 3 {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for iter := range 10 {
					opID := fmt.Sprintf("op-%d-%d-%d", g, w, iter)
					res, err := m.Grant(ctx, fg, "migration", opID, "inst", "ns", "sa", 30)
					if err == nil {
						_, _ = m.Renew(ctx, fg, "migration", opID, "inst", "ns", "sa", res.Token, 30)
						_ = m.Release(ctx, fg, "migration", opID, "inst", "ns", "sa", res.Token)
					}
					_, _ = m.GroupSnapshot(ctx, fg)
					hold, err := m.BeginPlanned(ctx, fg, deploymentOperationPlannedFailover)
					if err == nil && hold == nil {
						m.EndPlanned(fg)
					}
				}
			}(worker)
		}
	}
	wg.Wait()

	m.groupLocksMu.Lock()
	remaining := len(m.groupLocks)
	m.groupLocksMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected 0 retained groupLocks after concurrent stress, got %d", remaining)
	}
}

func TestReconcileConcurrentDistinctGroups(t *testing.T) {
	scheme := testScheme()
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	// Pre-register optional external-dns GVKs so controller-runtime's fakeClient
	// does not lazily mutate the shared Scheme map during concurrent List calls.
	scheme.AddKnownTypeWithName(
		schema.GroupVersionKind{Group: "externaldns.k8s.io", Version: "v1alpha1", Kind: "DNSEndpoint"},
		&metav1.PartialObjectMetadata{},
	)
	scheme.AddKnownTypeWithName(
		schema.GroupVersionKind{Group: "externaldns.k8s.io", Version: "v1alpha1", Kind: "DNSEndpointList"},
		&metav1.PartialObjectMetadataList{},
	)

	const numGroups = 6
	var objs []client.Object
	keys := make([]types.NamespacedName, numGroups)
	for i := range numGroups {
		ns := fmt.Sprintf("ns-concurrent-%d", i)
		name := fmt.Sprintf("concurrent-fg-%d", i)
		keys[i] = types.NamespacedName{Namespace: ns, Name: name}

		for _, s := range newTestCredentialSecrets() {
			sc := s.DeepCopy()
			sc.Namespace = ns
			objs = append(objs, sc)
		}
		fg := newTestFGWithCredentials()
		fg.Namespace = ns
		fg.Name = name
		fg.UID = types.UID(fmt.Sprintf("uid-concurrent-%d", i))
		fg.Spec.Sidecar.Image = "bloodraven-sidecar:test"
		fg.Spec.DNS.Hostname = fmt.Sprintf("mysql-%d.example.com", i)
		objs = append(objs, fg)
	}

	enteredGroup0 := make(chan struct{})
	releaseGroup0 := make(chan struct{})
	var blockedGroup0 atomic.Bool

	base := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(objs...).
		Build()

	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1beta1.MysqlFailoverGroup); ok && key == keys[0] && blockedGroup0.CompareAndSwap(false, true) {
				close(enteredGroup0)
				select {
				case <-releaseGroup0:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})

	runner := NewTopologyManagerRunner(c, nil, nil, record.NewFakeRecorder(500), testLogger())
	runner.SetDeploymentLeases(NewDeploymentLeaseManager(c, c, record.NewFakeRecorder(500)))

	r := &MysqlFailoverGroupReconciler{
		Client:        c,
		APIReader:     c,
		Scheme:        scheme,
		Recorder:      record.NewFakeRecorder(500),
		Runner:        runner,
		Logger:        testLogger(),
		NewerCRDs:     "spec.futureField",
		RolloutPacing: true,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Start group 0 and wait until it is blocked mid-Reconcile.
	group0Done := make(chan error, 1)
	go func() {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: keys[0]})
		group0Done <- err
	}()

	select {
	case <-enteredGroup0:
	case <-time.After(2 * time.Second):
		t.Fatal("group 0 did not enter Reconcile")
	}

	// Reconcile groups 1..N-1 concurrently while group 0 is blocked.
	var wg sync.WaitGroup
	errs := make(chan error, numGroups*3)
	for i := 1; i < numGroups; i++ {
		nn := keys[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 3 {
				if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
					errs <- fmt.Errorf("reconcile %s: %w", nn, err)
					return
				}
			}
		}()
	}

	othersDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(othersDone)
	}()

	select {
	case <-othersDone:
	case <-time.After(5 * time.Second):
		close(releaseGroup0)
		t.Fatal("concurrent Reconcile of distinct groups blocked on group 0")
	}

	// Unblock group 0 and finish all reconciles.
	close(releaseGroup0)
	select {
	case err := <-group0Done:
		if err != nil {
			errs <- fmt.Errorf("reconcile %s: %w", keys[0], err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("group 0 Reconcile did not complete after unblock")
	}

	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestReconcilerDefaultMaxConcurrentReconciles(t *testing.T) {
	if DefaultMaxConcurrentReconciles <= 1 {
		t.Fatalf("DefaultMaxConcurrentReconciles = %d, want > 1", DefaultMaxConcurrentReconciles)
	}
}
