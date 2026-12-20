//go:build envtest

package envtest

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupcrypto"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// lockedStore serializes envtestFakeStore for a manager-driven reconciler.
type lockedStore struct {
	mu sync.Mutex
	*envtestFakeStore
}

func (s *lockedStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.envtestFakeStore.Get(ctx, key)
}

func (s *lockedStore) List(ctx context.Context, prefix string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.envtestFakeStore.List(ctx, prefix)
}

// The standby's archive binding against a real API server: the binding
// entry passes the CRD schema, the key snapshot is immutable (its labels
// are not), and a release annotation wakes the reconciler at once (the
// discovery interval is 5m), keeps the snapshot (labelled released, then
// re-adopted by the rebinding), is removed, and its removal does not wake
// the reconciler again.
func TestMysqlStandbyCluster_ArchiveBindingAndRelease(t *testing.T) {
	ns := createNamespace(t, "standby-binding")
	ensureEnvtestS3CredsSecret(t, ns, "envtest-s3-creds")
	const key = "envtest-archive-key"
	pp := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "pp", Namespace: ns}, StringData: map[string]string{"passphrase": key}}
	if err := k8sClient.Create(ctx, pp); err != nil {
		t.Fatal(err)
	}

	// An encrypted archive: the descriptor's keyCheck and the dump and
	// manifest encrypted with key.
	d := &pitrarchive.Descriptor{
		Kind: pitrarchive.DescriptorKind, Version: pitrarchive.DescriptorVersion,
		ArchiveID:  "ar1-aaaaaaaaaaaaaaaaaaaaaaaaaa",
		Source:     pitrarchive.Source{Namespace: "prod", Name: "orders", UID: "orders-uid"},
		Encryption: pitrarchive.DescriptorEncryption{Mode: pitrarchive.EncryptionPassphrase, Algorithm: pitrarchive.AlgorithmAES256GCM},
		CreatedAt:  time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC), CreatedBy: "site1",
	}
	kc, err := backupcrypto.ArchiveKeyCheck([]byte(key), d.KeyCheckFields())
	if err != nil {
		t.Fatal(err)
	}
	d.Encryption.KeyCheck = kc
	desc, err := d.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	raw := &envtestFakeStore{Objects: map[string][]byte{"orders/binlogs/archive.json": desc}}
	enc := sidecar.WrapWithEncryptionOptions(raw, []byte(key), false)
	for k, v := range map[string]string{
		"orders/d1/@.json":                   `{"end":"2026-05-20T04:00:00Z","gtidExecuted":"abc:1-100"}`,
		"orders/binlogs/manifest-site1.json": `{"version":2,"archiveId":"ar1-aaaaaaaaaaaaaaaaaaaaaaaaaa","site":"site1","files":[]}`,
	} {
		if err := enc.Put(ctx, k, strings.NewReader(v), int64(len(v))); err != nil {
			t.Fatal(err)
		}
	}
	store := &lockedStore{envtestFakeStore: raw}

	skip := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             ctrlconfig.Controller{SkipNameValidation: &skip},
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var scans atomic.Int64
	r := &controller.MysqlStandbyClusterReconciler{Client: mgr.GetClient(), Scheme: scheme, Recorder: record.NewFakeRecorder(1024), APIReader: mgr.GetAPIReader()}
	// The plaintext store: the reconciler wraps it with the keys it picks.
	r.SetNewStoreFunc(func(context.Context, *sidecar.PITRConfig) (sidecar.ArchiveStore, error) {
		scans.Add(1)
		return store, nil
	})
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	mgrCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(mgrCtx) }()
	t.Cleanup(func() {
		stop()
		<-done
	})

	cr := minimalEnvtestStandby("dr", ns)
	cr.Spec.Source.Decryption = &v1beta1.BackupDecryptionSpec{PassphraseSecretKeyRef: v1beta1.PassphraseSecretKeyRef{Name: "pp"}}
	if err := k8sClient.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	k := types.NamespacedName{Name: cr.Name, Namespace: ns}
	var got v1beta1.MysqlStandbyCluster
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			if err := k8sClient.Get(ctx, k, &got); err != nil {
				t.Fatal(err)
			}
			if ok() {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: status %+v", what, got.Status)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	waitFor("the archive is bound", func() bool {
		c := envtestStandbyFindCondition(&got, v1beta1.ConditionPITRArchiveBindingReady)
		return c != nil && c.Status == metav1.ConditionTrue && len(got.Status.PITRArchiveBindings) == 1
	})
	b := got.Status.PITRArchiveBindings[0]
	if b.State != v1beta1.PITRArchiveBindingBound || b.Encryption.Mode != v1beta1.EncryptionModePassphrase || !strings.HasPrefix(b.Encryption.KeySecretName, "msc-dr-pitr-key-") {
		t.Fatalf("binding = %+v", b)
	}
	if c := envtestStandbyFindCondition(&got, v1beta1.ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("Ready = %+v", c)
	}
	var snap corev1.Secret
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: b.Encryption.KeySecretName}, &snap); err != nil {
		t.Fatal(err)
	}
	if snap.Labels[v1beta1.StandbyClusterUIDLabel] != string(got.UID) || len(snap.OwnerReferences) != 0 {
		t.Fatalf("snapshot metadata = %+v", snap.ObjectMeta)
	}
	snap.Data["passphrase"] = []byte("other")
	if err := k8sClient.Update(ctx, &snap); err == nil {
		t.Fatal("the key snapshot is immutable")
	}
	firstUID := snap.UID

	// Release: wakes the reconciler at once and keeps the snapshot; the
	// next scan binds the same key again and re-adopts the same object.
	before := scans.Load()
	got.Annotations = map[string]string{v1beta1.ReleasePITRArchiveBindingAnnotation: b.ID + ":confirm=dr:uid=" + string(got.UID)}
	if err := k8sClient.Update(ctx, &got); err != nil {
		t.Fatal(err)
	}
	waitFor("the release is handled", func() bool {
		_, pending := got.Annotations[v1beta1.ReleasePITRArchiveBindingAnnotation]
		return !pending && scans.Load() > before
	})
	waitFor("the archive is bound again", func() bool { return len(got.Status.PITRArchiveBindings) == 1 })
	var again corev1.Secret
	if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: b.Encryption.KeySecretName}, &again); err != nil {
		t.Fatal(err)
	}
	if again.UID != firstUID || again.Labels[v1beta1.PITRBindingReleasedLabel] != "" {
		t.Fatalf("the release keeps the snapshot and the rebinding re-adopts it: uid %s (was %s), labels %v", again.UID, firstUID, again.Labels)
	}
	settled := scans.Load()
	time.Sleep(3 * time.Second)
	if n := scans.Load(); n > settled+1 {
		t.Fatalf("%d scans after the release settled: removing the annotation wakes the reconciler", n-settled)
	}
}
