package controller

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupcrypto"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

const (
	standbyBindingKey      = "archive-key-1"
	standbyBindingOtherKey = "another-key-2"
	standbyBindingUID      = types.UID("11111111-2222-3333-4444-555555555555")
	standbyBindingDest     = "s3://my-bucket/orders/binlogs?endpoint=aws"
)

var standbyFixtureCreatedAt = time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)

// standbyEncryptedDescriptor is a Passphrase archive.json written with key.
func standbyEncryptedDescriptor(t *testing.T, archiveID, key string, createdAt time.Time) []byte {
	t.Helper()
	d := &pitrarchive.Descriptor{
		Kind:      pitrarchive.DescriptorKind,
		Version:   pitrarchive.DescriptorVersion,
		ArchiveID: archiveID,
		Source:    pitrarchive.Source{Namespace: "prod", Name: "orders", UID: "source-uid"},
		Encryption: pitrarchive.DescriptorEncryption{
			Mode: pitrarchive.EncryptionPassphrase, Algorithm: pitrarchive.AlgorithmAES256GCM,
		},
		CreatedAt: createdAt,
		CreatedBy: "dc1",
	}
	kc, err := backupcrypto.ArchiveKeyCheck([]byte(key), d.KeyCheckFields())
	if err != nil {
		t.Fatal(err)
	}
	d.Encryption.KeyCheck = kc
	b, err := d.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// seedEncryptedArchive writes a dump and an encrypted archive (descriptor
// and one manifest naming manifestArchiveID) under orders/, everything
// encrypted with key.
func seedEncryptedArchive(t *testing.T, store *fakeStore, archiveID, manifestArchiveID, key string, createdAt time.Time) {
	t.Helper()
	store.Objects["orders/binlogs/archive.json"] = standbyEncryptedDescriptor(t, archiveID, key, createdAt)
	manifest := `{"version":2,"archiveId":"` + manifestArchiveID + `","site":"dc1","files":[{"name":"b1","id":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","remotePath":"orders/binlogs/dc1/b1","size":7}]}`
	enc := sidecar.WrapWithEncryptionOptions(store, []byte(key), false)
	for k, v := range map[string]string{
		"orders/d1/@.json":                 `{"end":"2026-05-20T04:00:00Z","gtidExecuted":"abc:1-100"}`,
		"orders/binlogs/manifest-dc1.json": manifest,
	} {
		if err := enc.Put(context.Background(), k, strings.NewReader(v), int64(len(v))); err != nil {
			t.Fatal(err)
		}
	}
}

func seedArchive(t *testing.T, store *fakeStore, key string) {
	t.Helper()
	seedEncryptedArchive(t, store, standbyTestArchiveID, standbyTestArchiveID, key, standbyFixtureCreatedAt)
}

// standbyBindingHarness is a reconciler over a fake client whose plaintext
// store is wrapped with the keys the reconciler picks, which it records:
// per scan, the archive's key first, then the dumps'.
type standbyBindingHarness struct {
	r        *MysqlStandbyClusterReconciler
	c        client.Client
	recorder *record.FakeRecorder
	store    *fakeStore
	mu       sync.Mutex
	scans    [][]string
}

func newStandbyBindingHarness(t *testing.T, cr *v1beta1.MysqlStandbyCluster, objs ...client.Object) *standbyBindingHarness {
	return newStandbyBindingHarnessWith(t, cr, nil, objs...)
}

func newStandbyBindingHarnessWith(t *testing.T, cr *v1beta1.MysqlStandbyCluster, funcs *interceptor.Funcs, objs ...client.Object) *standbyBindingHarness {
	t.Helper()
	scheme := newStandbyScheme(t)
	all := append([]client.Object{cr}, objs...)
	b := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.MysqlStandbyCluster{}).WithObjects(all...)
	if funcs != nil {
		b = b.WithInterceptorFuncs(*funcs)
	}
	c := b.Build()
	h := &standbyBindingHarness{c: c, recorder: record.NewFakeRecorder(64), store: &fakeStore{Objects: map[string][]byte{}}}
	h.r = &MysqlStandbyClusterReconciler{
		Client: c, Scheme: scheme, Recorder: h.recorder,
		newStoreFunc: func(_ context.Context, cfg *sidecar.PITRConfig) (sidecar.ArchiveStore, error) {
			if cfg.PassphraseFile != "" {
				t.Fatal("the standby wrote a passphrase file")
			}
			h.mu.Lock()
			h.scans = append(h.scans, nil)
			h.mu.Unlock()
			return h.store, nil
		},
		wrapStore: func(inner sidecar.ArchiveStore, key []byte) sidecar.ArchiveStore {
			h.mu.Lock()
			h.scans[len(h.scans)-1] = append(h.scans[len(h.scans)-1], string(key))
			h.mu.Unlock()
			return sidecar.WrapWithEncryptionOptions(inner, key, false)
		},
	}
	return h
}

// lastKey is the key the last scan read the archive with.
func (h *standbyBindingHarness) lastKey() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.scans) == 0 || len(h.scans[len(h.scans)-1]) == 0 {
		return ""
	}
	return h.scans[len(h.scans)-1][0]
}

func encryptedStandbyCR() *v1beta1.MysqlStandbyCluster {
	cr := minimalStandbyCR("dr", "default")
	cr.UID = standbyBindingUID
	cr.Spec.Source.Decryption = &v1beta1.BackupDecryptionSpec{PassphraseSecretKeyRef: v1beta1.PassphraseSecretKeyRef{Name: "pp"}}
	return cr
}

func passphraseSecret(value string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "pp", Namespace: "default"}, Data: map[string][]byte{"passphrase": []byte(value)}}
}

func setPassphrase(t *testing.T, c client.Client, value string) {
	t.Helper()
	var s corev1.Secret
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pp"}, &s); err != nil {
		t.Fatal(err)
	}
	s.Data["passphrase"] = []byte(value)
	if err := c.Update(context.Background(), &s); err != nil {
		t.Fatal(err)
	}
}

func standbySnapshots(t *testing.T, c client.Client) []corev1.Secret {
	t.Helper()
	var list corev1.SecretList
	if err := c.List(context.Background(), &list, client.MatchingLabels{labelAppName: appNamePITRKeySnapshot}); err != nil {
		t.Fatal(err)
	}
	return list.Items
}

func wantCondition(t *testing.T, cr *v1beta1.MysqlStandbyCluster, condType string, status metav1.ConditionStatus, reason string) *metav1.Condition {
	t.Helper()
	c := standbyFindCondition(cr, condType)
	if c == nil || c.Status != status || c.Reason != reason {
		t.Fatalf("%s = %+v, want %s/%s", condType, c, status, reason)
	}
	return c
}

func wantSourceUnknown(t *testing.T, cr *v1beta1.MysqlStandbyCluster) {
	t.Helper()
	if c := standbyFindCondition(cr, v1beta1.StandbyConditionSourceConfigKnown); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("SourceConfigKnown = %+v, want False", c)
	}
}

func releaseValue(id string) string {
	return id + ":confirm=dr:uid=" + string(standbyBindingUID)
}

// The first verified scan binds the archive to an immutable snapshot of the
// key; later scans read the archive with the snapshot, so a Secret edit
// changes nothing it reads and is reported (KeyChangeRefused, edge-triggered,
// never advising a release), and a deleted Secret is KeySourceRemoved. Both
// turn Ready False: a restore reads the Secret.
func TestStandbyBinding_BindsAndPinsTheKey(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey+"\n"))
	seedArchive(t, h.store, standbyBindingKey)

	got, _ := reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	wantCondition(t, got, v1beta1.ConditionReady, metav1.ConditionTrue, v1beta1.ReasonSourceDiscovered)
	if len(got.Status.PITRArchiveBindings) != 1 {
		t.Fatalf("bindings = %+v, want one", got.Status.PITRArchiveBindings)
	}
	b := got.Status.PITRArchiveBindings[0]
	if b.ID != pitrBindingIDFromString(standbyBindingDest) || b.Destination != standbyBindingDest || b.ArchiveID != standbyTestArchiveID ||
		b.State != v1beta1.PITRArchiveBindingBound || b.Reason != v1beta1.PITRArchiveBindingReasonBound ||
		b.Encryption.Mode != v1beta1.EncryptionModePassphrase || b.Source == nil || b.Source.UID != "source-uid" || b.Check != nil {
		t.Fatalf("binding = %+v", b)
	}
	if b.Encryption.KeySecretName != standbyKeySnapshotName(cr, standbyBindingDest, standbyTestArchiveID, standbyFixtureCreatedAt) {
		t.Fatalf("keySecretName = %s", b.Encryption.KeySecretName)
	}
	snaps := standbySnapshots(t, h.c)
	if len(snaps) != 1 {
		t.Fatalf("snapshots = %d, want 1", len(snaps))
	}
	s := snaps[0]
	if s.Name != b.Encryption.KeySecretName || s.Immutable == nil || !*s.Immutable || len(s.OwnerReferences) != 0 ||
		s.Labels[v1beta1.StandbyClusterUIDLabel] != string(standbyBindingUID) || s.Labels[v1beta1.PITRBindingIDLabel] != b.ID ||
		s.Labels[v1beta1.FailoverGroupUIDLabel] != "" || string(s.Data[pitrKeySnapshotDataKey]) != standbyBindingKey {
		t.Fatalf("snapshot = %+v", s)
	}
	if a, err := verifyPITRAcceptance(&s); err != nil || a.ArchiveID != standbyTestArchiveID || a.Destination != standbyBindingDest {
		t.Fatalf("acceptance = %+v, %v", a, err)
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveBound) {
		t.Fatal("binding emits PITRArchiveBound")
	}

	// A Secret edit: the archive is still read with the snapshot, and the
	// dumps fall back to it too.
	setPassphrase(t, h.c, standbyBindingOtherKey)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	if h.lastKey() != standbyBindingKey {
		t.Fatalf("scan read with %q, want the snapshot's key", h.lastKey())
	}
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, v1beta1.ReasonKeyChangeRefused)
	if !strings.Contains(c.Message, b.Encryption.KeySecretName) || strings.Contains(c.Message, v1beta1.ReleasePITRArchiveBindingAnnotation) {
		t.Fatalf("KeyChangeRefused names the snapshot and never advises a release: %s", c.Message)
	}
	wantCondition(t, got, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonKeyChangeRefused)
	if got.Status.Discovered == nil || got.Status.Discovered.BinlogArchive == nil {
		t.Fatal("the archive window is still published")
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveKeyChangeRefused) {
		t.Fatal("a key change emits PITRArchiveKeyChangeRefused")
	}
	reconcileStandby(t, h.r, "dr", "default")
	if standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveKeyChangeRefused) {
		t.Fatal("PITRArchiveKeyChangeRefused is edge-triggered")
	}

	// The Secret deleted: the snapshot serves, no ConfigError, but Ready is
	// False: a restore reading the Secret would have no key.
	if err := h.c.Delete(context.Background(), passphraseSecret("")); err != nil {
		t.Fatal(err)
	}
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.StandbyConditionBucketReadable, metav1.ConditionTrue, v1beta1.ReasonListSucceeded)
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, v1beta1.ReasonKeySourceRemoved)
	wantCondition(t, got, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonKeySourceRemoved)
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveKeySourceRemoved) {
		t.Fatal("a removed key source emits PITRArchiveKeySourceRemoved")
	}
	if h.lastKey() != standbyBindingKey {
		t.Fatalf("scan read with %q, want the snapshot's key", h.lastKey())
	}
}

// Removing spec.source.decryption from a Passphrase binding is refused: the
// standby keeps reading with the snapshot.
func TestStandbyBinding_EncryptionChangeRefused(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	reconcileStandby(t, h.r, "dr", "default")

	var fresh v1beta1.MysqlStandbyCluster
	if err := h.c.Get(context.Background(), client.ObjectKeyFromObject(cr), &fresh); err != nil {
		t.Fatal(err)
	}
	fresh.Spec.Source.Decryption = nil
	if err := h.c.Update(context.Background(), &fresh); err != nil {
		t.Fatal(err)
	}
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, v1beta1.ReasonEncryptionChangeRefused)
	if strings.Contains(c.Message, v1beta1.ReleasePITRArchiveBindingAnnotation) {
		t.Fatalf("EncryptionChangeRefused never advises a release: %s", c.Message)
	}
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	if h.lastKey() != standbyBindingKey {
		t.Fatalf("scan read with %q, want the snapshot's key", h.lastKey())
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveEncryptionChangeRefused) {
		t.Fatal("an encryption change emits PITRArchiveEncryptionChangeRefused")
	}
}

func annotateRelease(t *testing.T, c client.Client, value string) {
	t.Helper()
	var fresh v1beta1.MysqlStandbyCluster
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "dr"}, &fresh); err != nil {
		t.Fatal(err)
	}
	if fresh.Annotations == nil {
		fresh.Annotations = map[string]string{}
	}
	fresh.Annotations[v1beta1.ReleasePITRArchiveBindingAnnotation] = value
	if err := c.Update(context.Background(), &fresh); err != nil {
		t.Fatal(err)
	}
}

// A release only unbinds: the entry leaves the status, the snapshot is kept
// and labelled released (never recovered), the annotation is removed, and
// the next scan binds whatever spec.source.decryption verifies, re-adopting
// the released snapshot when it is the same archive and key. A malformed or
// unconfirmed release is rejected and removed without touching anything.
func TestStandbyBinding_ReleaseKeepsTheKey(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	id := got.Status.PITRArchiveBindings[0].ID
	name := got.Status.PITRArchiveBindings[0].Encryption.KeySecretName
	standbyDrainEvents(h.recorder)

	annotateRelease(t, h.c, id+":confirm=other:uid="+string(standbyBindingUID))
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	if _, ok := got.Annotations[v1beta1.ReleasePITRArchiveBindingAnnotation]; ok {
		t.Fatal("a rejected release annotation is removed")
	}
	if len(got.Status.PITRArchiveBindings) != 1 || len(standbySnapshots(t, h.c)) != 1 {
		t.Fatal("a rejected release changes nothing")
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveBindingReleaseRejected) {
		t.Fatal("a rejected release emits PITRArchiveBindingReleaseRejected")
	}

	// Release with the Secret holding a key that does not open the
	// archive: nothing is bound again, and the key copy survives.
	setPassphrase(t, h.c, standbyBindingOtherKey)
	annotateRelease(t, h.c, releaseValue(id))
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	if _, ok := got.Annotations[v1beta1.ReleasePITRArchiveBindingAnnotation]; ok {
		t.Fatal("a handled release annotation is removed")
	}
	snaps := standbySnapshots(t, h.c)
	if len(got.Status.PITRArchiveBindings) != 0 || len(snaps) != 1 || snaps[0].Name != name ||
		snaps[0].Labels[v1beta1.PITRBindingReleasedLabel] != "true" || string(snaps[0].Data[pitrKeySnapshotDataKey]) != standbyBindingKey {
		t.Fatalf("released: bindings %+v, snapshots %+v", got.Status.PITRArchiveBindings, snaps)
	}
	evs := standbyDrainEvents(h.recorder)
	if !standbyContainsEvent(evs, v1beta1.EventPITRArchiveBindingReleased) || !standbyContainsEvent(evs, "are kept") {
		t.Fatalf("a release emits PITRArchiveBindingReleased naming the kept snapshot: %v", evs)
	}
	wantSourceUnknown(t, got)
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionUnknown, string(v1beta1.PITRArchiveBindingReasonAuthenticating))
	// The archive's refusal leads, although the dump does not decrypt
	// either.
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionFalse, string(v1beta1.PITRArchiveRefusalReasonArchiveKeyMismatch))

	// A released snapshot is never recovered.
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	if len(got.Status.PITRArchiveBindings) != 0 {
		t.Fatalf("a released snapshot was recovered: %+v", got.Status.PITRArchiveBindings)
	}

	// The right key binds again and re-adopts the same snapshot.
	setPassphrase(t, h.c, standbyBindingKey)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	if len(got.Status.PITRArchiveBindings) != 1 || got.Status.PITRArchiveBindings[0].Encryption.KeySecretName != name {
		t.Fatalf("bindings = %+v", got.Status.PITRArchiveBindings)
	}
	snaps = standbySnapshots(t, h.c)
	if len(snaps) != 1 || snaps[0].Labels[v1beta1.PITRBindingReleasedLabel] != "" {
		t.Fatalf("the snapshot is re-adopted, unlabelled: %+v", snaps)
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), "re-adopting the released key snapshot") {
		t.Fatal("the Bound Event says the snapshot was re-adopted")
	}

	// An id that matches nothing changes nothing and says so.
	annotateRelease(t, h.c, releaseValue("pab-0000000000000000"))
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	if len(got.Status.PITRArchiveBindings) != 1 || !standbyContainsEvent(standbyDrainEvents(h.recorder), "nothing changed") {
		t.Fatal("an unknown id releases nothing and says so")
	}
}

// A deleted snapshot is never re-created by the standby: nothing it stores
// proves another key is the accepted one. The binding is KeyMaterialLost;
// the archive is read with spec.source.decryption meanwhile; a release (which
// has nothing to keep) lets the next scan snapshot it again. With no key at
// all the scan reports ConfigError, not unreadable dump metadata.
func TestStandbyBinding_SnapshotLost(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	b := got.Status.PITRArchiveBindings[0]
	standbyDrainEvents(h.recorder)
	if err := h.c.Delete(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: b.Encryption.KeySecretName}}); err != nil {
		t.Fatal(err)
	}

	got, _ = reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, string(v1beta1.PITRArchiveBindingReasonKeyMaterialLost))
	if !strings.Contains(c.Message, b.Encryption.KeySecretName+" is missing") || !strings.Contains(c.Message, "spec.source.decryption opens the archive") {
		t.Fatalf("message = %s", c.Message)
	}
	if len(standbySnapshots(t, h.c)) != 0 {
		t.Fatal("the standby never re-creates a snapshot")
	}
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveKeyMaterialLost) {
		t.Fatal("a lost key emits PITRArchiveKeyMaterialLost")
	}

	// No key at all: ConfigError naming the lost snapshot.
	if err := h.c.Delete(context.Background(), passphraseSecret("")); err != nil {
		t.Fatal(err)
	}
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	c = wantCondition(t, got, v1beta1.StandbyConditionBucketReadable, metav1.ConditionFalse, v1beta1.ReasonConfigError)
	if !strings.Contains(c.Message, b.Encryption.KeySecretName) {
		t.Fatalf("ConfigError names the lost snapshot: %s", c.Message)
	}

	// The key back, then a release: bound again with a fresh snapshot.
	if err := h.c.Create(context.Background(), passphraseSecret(standbyBindingKey)); err != nil {
		t.Fatal(err)
	}
	annotateRelease(t, h.c, releaseValue(b.ID))
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	if len(standbySnapshots(t, h.c)) != 1 {
		t.Fatal("the rebinding snapshots the key")
	}
}

// A snapshot that is present but no longer holds the accepted key is never
// used or deleted; the standby reads with spec.source.decryption meanwhile.
func TestStandbyBinding_SnapshotTampered(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	name := got.Status.PITRArchiveBindings[0].Encryption.KeySecretName
	var s corev1.Secret
	if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, &s); err != nil {
		t.Fatal(err)
	}
	s.Data[pitrKeySnapshotDataKey] = []byte("tampered")
	if err := h.c.Update(context.Background(), &s); err != nil {
		t.Fatal(err)
	}
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, string(v1beta1.PITRArchiveBindingReasonKeyMaterialLost))
	if !strings.Contains(c.Message, "do not delete it") || !strings.Contains(c.Message, "a release keeps the existing snapshot") {
		t.Fatalf("message = %s", c.Message)
	}
	if h.lastKey() != standbyBindingKey {
		t.Fatalf("scan read with %q, want spec.source.decryption's key", h.lastKey())
	}
	snaps := standbySnapshots(t, h.c)
	if len(snaps) != 1 || string(snaps[0].Data[pitrKeySnapshotDataKey]) != "tampered" {
		t.Fatal("a snapshot that fails the check is never touched")
	}
}

// A lost status is rebuilt from the snapshot's acceptance: the standby keeps
// reading with the accepted key even though the Secret was edited.
func TestStandbyBinding_StatusLossRecovery(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	want := got.Status.PITRArchiveBindings[0]
	standbyDrainEvents(h.recorder)

	got.Status.PITRArchiveBindings = nil
	if err := h.c.Status().Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	setPassphrase(t, h.c, standbyBindingOtherKey)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	if len(got.Status.PITRArchiveBindings) != 1 {
		t.Fatalf("bindings = %+v", got.Status.PITRArchiveBindings)
	}
	b := got.Status.PITRArchiveBindings[0]
	if b.ID != want.ID || b.ArchiveID != want.ArchiveID || b.Encryption != want.Encryption || b.State != v1beta1.PITRArchiveBindingBound {
		t.Fatalf("rebuilt = %+v, want %+v", b, want)
	}
	if h.lastKey() != standbyBindingKey {
		t.Fatalf("scan read with %q, want the snapshot's key", h.lastKey())
	}
	if standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveBound) {
		t.Fatal("recovery emits no PITRArchiveBound")
	}
}

// Another archive.json at the bound destination is refused with the release
// hint; a manifest naming another archive next to the bound descriptor is
// refused without it (a release cannot help). The binding never moves by
// itself.
func TestStandbyBinding_ArchiveReplacedNeedsRelease(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	id := got.Status.PITRArchiveBindings[0].ID

	seedEncryptedArchive(t, h.store, standbyTestArchiveID, "ar1-bbbbbbbbbbbbbbbbbbbbbbbbbb", standbyBindingKey, standbyFixtureCreatedAt)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionFalse, v1beta1.ReasonArchiveIdentityMismatch)
	if strings.Contains(c.Message, v1beta1.ReleasePITRArchiveBindingAnnotation) {
		t.Fatalf("a manifest mismatch next to the bound descriptor gets no release hint: %s", c.Message)
	}

	seedEncryptedArchive(t, h.store, "ar1-bbbbbbbbbbbbbbbbbbbbbbbbbb", "ar1-bbbbbbbbbbbbbbbbbbbbbbbbbb", standbyBindingKey, standbyFixtureCreatedAt)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	c = wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionFalse, v1beta1.ReasonArchiveIdentityMismatch)
	if !strings.Contains(c.Message, "release the binding ("+v1beta1.ReleasePITRArchiveBindingAnnotation+"="+id) {
		t.Fatalf("message = %s", c.Message)
	}
	if got.Status.PITRArchiveBindings[0].ArchiveID != standbyTestArchiveID {
		t.Fatal("the binding does not move to another archive by itself")
	}
}

// The source re-creates its archive at the same prefix with a new key: the
// archive ID repeats, so the snapshot name tells the incarnations apart by
// the descriptor's createdAt. After a release the new key is snapshotted
// under a new name and the old key is kept.
func TestStandbyBinding_RecreatedArchiveGetsItsOwnSnapshot(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	b := got.Status.PITRArchiveBindings[0]

	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyTestArchiveID, standbyBindingOtherKey, standbyFixtureCreatedAt.Add(time.Hour))
	setPassphrase(t, h.c, standbyBindingOtherKey)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionFalse, string(v1beta1.PITRArchiveRefusalReasonArchiveKeyMismatch))
	if !strings.Contains(c.Message, "release the binding") {
		t.Fatalf("message = %s", c.Message)
	}

	annotateRelease(t, h.c, releaseValue(b.ID))
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	nb := got.Status.PITRArchiveBindings[0]
	if nb.Encryption.KeySecretName == b.Encryption.KeySecretName {
		t.Fatal("a re-created archive gets its own snapshot")
	}
	byName := map[string]corev1.Secret{}
	for _, s := range standbySnapshots(t, h.c) {
		byName[s.Name] = s
	}
	if old := byName[b.Encryption.KeySecretName]; string(old.Data[pitrKeySnapshotDataKey]) != standbyBindingKey || old.Labels[v1beta1.PITRBindingReleasedLabel] != "true" {
		t.Fatalf("the old key is kept, released: %+v", old)
	}
	if string(byName[nb.Encryption.KeySecretName].Data[pitrKeySnapshotDataKey]) != standbyBindingOtherKey {
		t.Fatal("the new snapshot holds the new key")
	}
}

// A source rotation is a new prefix: repointing the standby binds the new
// archive; the old binding (and its snapshot, the old archive's key) stays
// until released.
func TestStandbyBinding_NewPrefixBindsAgainAndKeepsTheOld(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	reconcileStandby(t, h.r, "dr", "default")

	// The rotated source writes orders2/ with a new key.
	rot := &fakeStore{Objects: map[string][]byte{}}
	seedEncryptedArchive(t, rot, "ar1-cccccccccccccccccccccccccc", "ar1-cccccccccccccccccccccccccc", standbyBindingOtherKey, standbyFixtureCreatedAt)
	for k, v := range rot.Objects {
		h.store.Objects["orders2/"+strings.TrimPrefix(k, "orders/")] = v
	}
	var fresh v1beta1.MysqlStandbyCluster
	if err := h.c.Get(context.Background(), client.ObjectKeyFromObject(cr), &fresh); err != nil {
		t.Fatal(err)
	}
	fresh.Spec.Source.S3.Prefix = "orders2"
	if err := h.c.Update(context.Background(), &fresh); err != nil {
		t.Fatal(err)
	}
	setPassphrase(t, h.c, standbyBindingOtherKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	if !strings.Contains(c.Message, "1 earlier binding(s) kept until released") {
		t.Fatalf("message = %s", c.Message)
	}
	if len(got.Status.PITRArchiveBindings) != 2 || len(standbySnapshots(t, h.c)) != 2 {
		t.Fatalf("bindings = %+v", got.Status.PITRArchiveBindings)
	}
	if h.lastKey() != standbyBindingOtherKey {
		t.Fatalf("scan read with %q", h.lastKey())
	}
}

// A plaintext source binds as None, with no snapshot.
func TestStandbyBinding_PlaintextBindsNone(t *testing.T) {
	cr := minimalStandbyCR("dr", "default")
	cr.UID = standbyBindingUID
	h := newStandbyBindingHarness(t, cr)
	h.store.Objects["orders/d1/@.json"] = []byte(`{"end":"2026-05-20T04:00:00Z"}`)
	h.store.Objects["orders/binlogs/archive.json"] = standbyTestDescriptor()
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	if len(got.Status.PITRArchiveBindings) != 1 || got.Status.PITRArchiveBindings[0].Encryption != (v1beta1.PITRArchiveBindingEncryption{Mode: v1beta1.EncryptionModeNone}) {
		t.Fatalf("bindings = %+v", got.Status.PITRArchiveBindings)
	}
	if len(standbySnapshots(t, h.c)) != 0 {
		t.Fatal("a None binding has no snapshot")
	}
}

// A snapshot the API refuses (quota, admission, RBAC) is a binding outcome:
// discovery is published, the binding condition and Ready are False with
// KeySnapshotCreateFailed, and nothing is recorded.
func TestStandbyBinding_SnapshotCreateDenied(t *testing.T) {
	cr := encryptedStandbyCR()
	funcs := &interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*corev1.Secret); ok {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, obj.GetName(), errQuotaForTest)
		}
		return c.Create(ctx, obj, opts...)
	}}
	h := newStandbyBindingHarnessWith(t, cr, funcs, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, v1beta1.ReasonKeySnapshotCreateFailed)
	if !strings.Contains(c.Message, "exceeded quota") {
		t.Fatalf("message = %s", c.Message)
	}
	wantCondition(t, got, v1beta1.ConditionReady, metav1.ConditionFalse, v1beta1.ReasonKeySnapshotCreateFailed)
	if len(got.Status.PITRArchiveBindings) != 0 || got.Status.Discovered == nil || got.Status.Discovered.LastScanTime == nil {
		t.Fatalf("status = %+v", got.Status)
	}
}

type quotaErr struct{}

func (quotaErr) Error() string { return "exceeded quota: count/secrets" }

var errQuotaForTest = quotaErr{}

// A status write that conflicts because the pass read a stale copy is
// written over the fresh object when nothing it decided on moved: the
// binding and its Bound Event are not lost.
func TestStandbyBinding_StatusConflictRetried(t *testing.T) {
	cr := encryptedStandbyCR()
	conflicts := 1
	funcs := &interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		if conflicts > 0 {
			conflicts--
			return apierrors.NewConflict(schema.GroupResource{Resource: "mysqlstandbyclusters"}, obj.GetName(), errQuotaForTest)
		}
		return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
	}}
	h := newStandbyBindingHarnessWith(t, cr, funcs, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	if len(got.Status.PITRArchiveBindings) != 1 {
		t.Fatalf("bindings = %+v", got.Status.PITRArchiveBindings)
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveBound) {
		t.Fatal("the Bound Event survives the retried write")
	}
}

// With 16 bindings kept, a new destination is read unbound and reported.
func TestStandbyBinding_LimitReached(t *testing.T) {
	cr := encryptedStandbyCR()
	for i := 0; i < pitrArchiveBindingsMax; i++ {
		dest := "s3://my-bucket/old" + strings.Repeat("x", i+1) + "/binlogs?endpoint=aws"
		cr.Status.PITRArchiveBindings = append(cr.Status.PITRArchiveBindings, v1beta1.PITRArchiveBinding{
			ID: pitrBindingIDFromString(dest), Destination: dest, ArchiveID: standbyTestArchiveID,
			Source:     &v1beta1.PITRArchiveSource{Namespace: "prod", Name: "orders", UID: "source-uid"},
			Encryption: v1beta1.PITRArchiveBindingEncryption{Mode: v1beta1.EncryptionModeNone},
			State:      v1beta1.PITRArchiveBindingBound, Reason: v1beta1.PITRArchiveBindingReasonBound,
		})
	}
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedArchive(t, h.store, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, v1beta1.ReasonBindingLimitReached)
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	if len(got.Status.PITRArchiveBindings) != pitrArchiveBindingsMax || len(standbySnapshots(t, h.c)) != 0 {
		t.Fatalf("bindings %d, snapshots %d", len(got.Status.PITRArchiveBindings), len(standbySnapshots(t, h.c)))
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveBindingLimitReached) {
		t.Fatal("the limit emits PITRArchiveBindingLimitReached")
	}
}

// The snapshot name carries no key material: it depends on the standby's
// uid, the destination, the archive and its incarnation only, and is a
// valid Secret name.
func TestStandbyKeySnapshotName(t *testing.T) {
	a := &v1beta1.MysqlStandbyCluster{ObjectMeta: metav1.ObjectMeta{Name: "dr", UID: "u1"}}
	b := &v1beta1.MysqlStandbyCluster{ObjectMeta: metav1.ObjectMeta{Name: "dr", UID: "u2"}}
	at := standbyFixtureCreatedAt
	n := standbyKeySnapshotName(a, standbyBindingDest, standbyTestArchiveID, at)
	if !strings.HasPrefix(n, "msc-dr-pitr-key-") || n != standbyKeySnapshotName(a, standbyBindingDest, standbyTestArchiveID, at) {
		t.Fatalf("name = %s", n)
	}
	for _, other := range []string{
		standbyKeySnapshotName(b, standbyBindingDest, standbyTestArchiveID, at),
		standbyKeySnapshotName(a, standbyBindingDest, "ar1-bbbbbbbbbbbbbbbbbbbbbbbbbb", at),
		standbyKeySnapshotName(a, "s3://my-bucket/other/binlogs?endpoint=aws", standbyTestArchiveID, at),
		standbyKeySnapshotName(a, standbyBindingDest, standbyTestArchiveID, at.Add(time.Microsecond)),
	} {
		if other == n {
			t.Fatal("the name depends on the uid, the archive, its incarnation and the destination")
		}
	}
	long := &v1beta1.MysqlStandbyCluster{ObjectMeta: metav1.ObjectMeta{Name: strings.Repeat("a", 200), UID: "u1"}}
	ln := standbyKeySnapshotName(long, standbyBindingDest, standbyTestArchiveID, at)
	if errs := validation.IsDNS1123Subdomain(ln); len(errs) != 0 || len(ln) > 63 {
		t.Fatalf("long name: %v", errs)
	}
}

// Only a set (also empty) or changed release annotation wakes the
// reconciler; its removal does not.
func TestStandbyReleaseRequestedPredicate(t *testing.T) {
	p := standbyReleaseRequested()
	const absent = "\x00absent"
	obj := func(v string) *v1beta1.MysqlStandbyCluster {
		o := &v1beta1.MysqlStandbyCluster{}
		if v != absent {
			o.Annotations = map[string]string{v1beta1.ReleasePITRArchiveBindingAnnotation: v}
		}
		return o
	}
	for _, tc := range []struct {
		old, new string
		want     bool
	}{{absent, "x", true}, {absent, "", true}, {"x", "y", true}, {"x", "x", false}, {"x", absent, false}, {absent, absent, false}} {
		if got := p.Update(event.UpdateEvent{ObjectOld: obj(tc.old), ObjectNew: obj(tc.new)}); got != tc.want {
			t.Errorf("%q -> %q: %v, want %v", tc.old, tc.new, got, tc.want)
		}
	}
}

// Ready summarises the binding condition after BucketReadable and
// SourceConfigKnown.
func TestStandbyReadyConditionIncludesBinding(t *testing.T) {
	ok := standbyConditionPair{bucketReadable: metav1.ConditionTrue, sourceKnown: metav1.ConditionTrue}
	now := metav1.Now()
	if c := standbyReadyCondition(ok, nil, 1, now); c.Status != metav1.ConditionTrue {
		t.Fatalf("no binding condition: %+v", c)
	}
	drift := &metav1.Condition{Status: metav1.ConditionFalse, Reason: v1beta1.ReasonKeyChangeRefused, Message: "m"}
	if c := standbyReadyCondition(ok, drift, 1, now); c.Status != metav1.ConditionFalse || c.Reason != v1beta1.ReasonKeyChangeRefused {
		t.Fatalf("drift: %+v", c)
	}
	bad := standbyConditionPair{bucketReadable: metav1.ConditionFalse, bucketReason: v1beta1.ReasonListFailed, sourceKnown: metav1.ConditionFalse}
	if c := standbyReadyCondition(bad, drift, 1, now); c.Reason != v1beta1.ReasonListFailed {
		t.Fatalf("bucket first: %+v", c)
	}
}
