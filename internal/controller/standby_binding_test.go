package controller

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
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
)

// standbyEncryptedDescriptor is a Passphrase archive.json written with key.
func standbyEncryptedDescriptor(t *testing.T, archiveID, key string) []byte {
	t.Helper()
	d := &pitrarchive.Descriptor{
		Kind:      pitrarchive.DescriptorKind,
		Version:   pitrarchive.DescriptorVersion,
		ArchiveID: archiveID,
		Source:    pitrarchive.Source{Namespace: "prod", Name: "orders", UID: "source-uid"},
		Encryption: pitrarchive.DescriptorEncryption{
			Mode: pitrarchive.EncryptionPassphrase, Algorithm: pitrarchive.AlgorithmAES256GCM,
		},
		CreatedAt: time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC),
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
// and one manifest, encrypted with key) under orders/.
func seedEncryptedArchive(t *testing.T, store *fakeStore, archiveID, key string) {
	t.Helper()
	store.Objects["orders/binlogs/archive.json"] = standbyEncryptedDescriptor(t, archiveID, key)
	manifest := `{"version":2,"archiveId":"` + archiveID + `","site":"dc1","files":[{"name":"b1","id":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","remotePath":"orders/binlogs/dc1/b1","size":7}]}`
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

// wantSourceUnknown checks SourceConfigKnown is False: with a key that does
// not open the archive the dump's @.json does not decrypt either.
func wantSourceUnknown(t *testing.T, cr *v1beta1.MysqlStandbyCluster) {
	t.Helper()
	if c := standbyFindCondition(cr, v1beta1.StandbyConditionSourceConfigKnown); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("SourceConfigKnown = %+v, want False", c)
	}
}

// standbyBindingHarness is a reconciler over a fake client whose store
// decrypts with the passphrase file the reconciler hands it, and records it.
type standbyBindingHarness struct {
	r        *MysqlStandbyClusterReconciler
	recorder *record.FakeRecorder
	store    *fakeStore
	mu       sync.Mutex
	readWith []string
}

func newStandbyBindingHarness(t *testing.T, cr *v1beta1.MysqlStandbyCluster, objs ...client.Object) *standbyBindingHarness {
	t.Helper()
	scheme := newStandbyScheme(t)
	all := append([]client.Object{cr}, objs...)
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.MysqlStandbyCluster{}).WithObjects(all...).Build()
	h := &standbyBindingHarness{recorder: record.NewFakeRecorder(64), store: &fakeStore{Objects: map[string][]byte{}}}
	h.r = &MysqlStandbyClusterReconciler{
		Client: c, Scheme: scheme, Recorder: h.recorder,
		newStoreFunc: func(_ context.Context, cfg *sidecar.PITRConfig) (sidecar.ArchiveStore, error) {
			var key []byte
			if cfg.PassphraseFile != "" {
				var err error
				if key, err = backupcrypto.ReadPassphraseFile(cfg.PassphraseFile); err != nil {
					return nil, err
				}
			}
			h.mu.Lock()
			h.readWith = append(h.readWith, string(key))
			h.mu.Unlock()
			return sidecar.WrapWithEncryptionOptions(h.store, key, false), nil
		},
	}
	return h
}

func (h *standbyBindingHarness) lastKey() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.readWith) == 0 {
		return ""
	}
	return h.readWith[len(h.readWith)-1]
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

// The first verified scan binds the archive to an immutable snapshot of the
// key; later scans read with the snapshot, so a Secret edit changes nothing
// the standby reads and is reported (KeyChangeRefused, edge-triggered), and
// a deleted Secret is a note while the snapshot serves.
func TestStandbyBinding_BindsAndPinsTheKey(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey+"\n"))
	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyBindingKey)

	got, _ := reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	wantCondition(t, got, v1beta1.ConditionReady, metav1.ConditionTrue, v1beta1.ReasonSourceDiscovered)
	if len(got.Status.PITRArchiveBindings) != 1 {
		t.Fatalf("bindings = %+v, want one", got.Status.PITRArchiveBindings)
	}
	b := got.Status.PITRArchiveBindings[0]
	dest := "s3://my-bucket/orders/binlogs?endpoint=aws"
	if b.ID != pitrBindingIDFromString(dest) || b.Destination != dest || b.ArchiveID != standbyTestArchiveID ||
		b.State != v1beta1.PITRArchiveBindingBound || b.Reason != v1beta1.PITRArchiveBindingReasonBound ||
		b.Encryption.Mode != v1beta1.EncryptionModePassphrase || b.Source == nil || b.Source.UID != "source-uid" || b.Check != nil {
		t.Fatalf("binding = %+v", b)
	}
	if b.Encryption.KeySecretName != standbyKeySnapshotName(cr, dest, standbyTestArchiveID) {
		t.Fatalf("keySecretName = %s", b.Encryption.KeySecretName)
	}
	snaps := standbySnapshots(t, h.r.Client)
	if len(snaps) != 1 {
		t.Fatalf("snapshots = %d, want 1", len(snaps))
	}
	s := snaps[0]
	if s.Name != b.Encryption.KeySecretName || s.Immutable == nil || !*s.Immutable || len(s.OwnerReferences) != 0 ||
		s.Labels[v1beta1.StandbyClusterUIDLabel] != string(standbyBindingUID) || s.Labels[v1beta1.PITRBindingIDLabel] != b.ID ||
		s.Labels[v1beta1.FailoverGroupUIDLabel] != "" || string(s.Data[pitrKeySnapshotDataKey]) != standbyBindingKey {
		t.Fatalf("snapshot = %+v", s)
	}
	if a, err := verifyPITRAcceptance(&s); err != nil || a.ArchiveID != standbyTestArchiveID || a.Destination != dest {
		t.Fatalf("acceptance = %+v, %v", a, err)
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveBound) {
		t.Fatal("binding emits PITRArchiveBound")
	}

	// A Secret edit: the scan still reads with the snapshot.
	setPassphrase(t, h.r.Client, standbyBindingOtherKey)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	if h.lastKey() != standbyBindingKey {
		t.Fatalf("scan read with %q, want the snapshot's key", h.lastKey())
	}
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, v1beta1.ReasonKeyChangeRefused)
	if !strings.Contains(c.Message, b.Encryption.KeySecretName) || !strings.Contains(c.Message, v1beta1.ReleasePITRArchiveBindingAnnotation+"="+b.ID+":confirm=dr:uid="+string(standbyBindingUID)) {
		t.Fatalf("KeyChangeRefused message lacks the snapshot or the release command: %s", c.Message)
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

	// The Secret deleted: the snapshot serves, no ConfigError.
	if err := h.r.Delete(context.Background(), passphraseSecret("")); err != nil {
		t.Fatal(err)
	}
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.StandbyConditionBucketReadable, metav1.ConditionTrue, v1beta1.ReasonListSucceeded)
	c = wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	if !strings.Contains(c.Message, "key source removed") {
		t.Fatalf("message = %s", c.Message)
	}
	wantCondition(t, got, v1beta1.ConditionReady, metav1.ConditionTrue, v1beta1.ReasonSourceDiscovered)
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
	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyBindingKey)
	reconcileStandby(t, h.r, "dr", "default")

	var fresh v1beta1.MysqlStandbyCluster
	if err := h.r.Get(context.Background(), client.ObjectKeyFromObject(cr), &fresh); err != nil {
		t.Fatal(err)
	}
	fresh.Spec.Source.Decryption = nil
	if err := h.r.Update(context.Background(), &fresh); err != nil {
		t.Fatal(err)
	}
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, v1beta1.ReasonEncryptionChangeRefused)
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

// Releasing is the explicit way to accept another key: the binding leaves
// the status, its snapshot is deleted, the annotation is removed, and the
// next scan binds whatever spec.source.decryption verifies. A malformed or
// unconfirmed release is rejected and removed without touching anything.
func TestStandbyBinding_Release(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	id := got.Status.PITRArchiveBindings[0].ID
	standbyDrainEvents(h.recorder)

	annotateRelease(t, h.r.Client, id+":confirm=other:uid="+string(standbyBindingUID))
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	if _, ok := got.Annotations[v1beta1.ReleasePITRArchiveBindingAnnotation]; ok {
		t.Fatal("a rejected release annotation is removed")
	}
	if len(got.Status.PITRArchiveBindings) != 1 || len(standbySnapshots(t, h.r.Client)) != 1 {
		t.Fatal("a rejected release changes nothing")
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveBindingReleaseRejected) {
		t.Fatal("a rejected release emits PITRArchiveBindingReleaseRejected")
	}

	// Release with the Secret holding a key that does not open the
	// archive: nothing is bound again.
	setPassphrase(t, h.r.Client, standbyBindingOtherKey)
	annotateRelease(t, h.r.Client, id+":confirm=dr:uid="+string(standbyBindingUID))
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	if _, ok := got.Annotations[v1beta1.ReleasePITRArchiveBindingAnnotation]; ok {
		t.Fatal("a handled release annotation is removed")
	}
	if len(got.Status.PITRArchiveBindings) != 0 || len(standbySnapshots(t, h.r.Client)) != 0 {
		t.Fatalf("released: bindings %+v, snapshots %d", got.Status.PITRArchiveBindings, len(standbySnapshots(t, h.r.Client)))
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveBindingReleased) {
		t.Fatal("a release emits PITRArchiveBindingReleased")
	}
	wantSourceUnknown(t, got)
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionUnknown, string(v1beta1.PITRArchiveBindingReasonAuthenticating))

	// The right key binds again, under the same snapshot name.
	setPassphrase(t, h.r.Client, standbyBindingKey)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	if len(got.Status.PITRArchiveBindings) != 1 || got.Status.PITRArchiveBindings[0].ID != id {
		t.Fatalf("bindings = %+v", got.Status.PITRArchiveBindings)
	}
}

// A deleted snapshot is re-created from spec.source.decryption when that key
// verifies the bound archive; otherwise the binding is KeyMaterialLost and
// the archive window is withheld.
func TestStandbyBinding_SnapshotLost(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	name := got.Status.PITRArchiveBindings[0].Encryption.KeySecretName
	standbyDrainEvents(h.recorder)
	deleteSnap := func() {
		t.Helper()
		if err := h.r.Delete(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name}}); err != nil {
			t.Fatal(err)
		}
	}

	deleteSnap()
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	if len(standbySnapshots(t, h.r.Client)) != 1 {
		t.Fatal("the snapshot is re-created")
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveKeySnapshotRecreated) {
		t.Fatal("a re-created snapshot emits PITRArchiveKeySnapshotRecreated")
	}

	deleteSnap()
	setPassphrase(t, h.r.Client, standbyBindingOtherKey)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, string(v1beta1.PITRArchiveBindingReasonKeyMaterialLost))
	if !strings.Contains(c.Message, name+" is missing") {
		t.Fatalf("message = %s", c.Message)
	}
	if got.Status.PITRArchiveBindings[0].Reason != v1beta1.PITRArchiveBindingReasonKeyMaterialLost {
		t.Fatalf("binding = %+v", got.Status.PITRArchiveBindings[0])
	}
	wantSourceUnknown(t, got)
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveKeyMaterialLost) {
		t.Fatal("a lost key emits PITRArchiveKeyMaterialLost")
	}

	// The original key back in the Secret repairs it.
	setPassphrase(t, h.r.Client, standbyBindingKey)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	if got.Status.PITRArchiveBindings[0].Reason != v1beta1.PITRArchiveBindingReasonBound {
		t.Fatalf("binding = %+v", got.Status.PITRArchiveBindings[0])
	}
}

// A snapshot that is present but no longer holds the accepted key is never
// used or deleted; the standby reads with spec.source.decryption meanwhile.
func TestStandbyBinding_SnapshotTampered(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	name := got.Status.PITRArchiveBindings[0].Encryption.KeySecretName
	var s corev1.Secret
	if err := h.r.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, &s); err != nil {
		t.Fatal(err)
	}
	s.Data[pitrKeySnapshotDataKey] = []byte("tampered")
	if err := h.r.Update(context.Background(), &s); err != nil {
		t.Fatal(err)
	}
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, string(v1beta1.PITRArchiveBindingReasonKeyMaterialLost))
	if !strings.Contains(c.Message, "do not delete it") || !strings.Contains(c.Message, "spec.source.decryption verifies the archive") {
		t.Fatalf("message = %s", c.Message)
	}
	if h.lastKey() != standbyBindingKey {
		t.Fatalf("scan read with %q, want spec.source.decryption's key", h.lastKey())
	}
	snaps := standbySnapshots(t, h.r.Client)
	if len(snaps) != 1 || string(snaps[0].Data[pitrKeySnapshotDataKey]) != "tampered" {
		t.Fatal("a snapshot that fails the check is never touched")
	}
}

// A lost status is rebuilt from the snapshot's acceptance: the standby keeps
// reading with the accepted key even though the Secret was edited.
func TestStandbyBinding_StatusLossRecovery(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	want := got.Status.PITRArchiveBindings[0]
	standbyDrainEvents(h.recorder)

	got.Status.PITRArchiveBindings = nil
	if err := h.r.Status().Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	setPassphrase(t, h.r.Client, standbyBindingOtherKey)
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

// Another archive at the bound destination is refused with the release
// hint; the binding is not moved.
func TestStandbyBinding_ArchiveReplacedNeedsRelease(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	id := got.Status.PITRArchiveBindings[0].ID

	seedEncryptedArchive(t, h.store, "ar1-bbbbbbbbbbbbbbbbbbbbbbbbbb", standbyBindingKey)
	got, _ = reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionFalse, v1beta1.ReasonArchiveIdentityMismatch)
	if !strings.Contains(c.Message, "release the binding ("+v1beta1.ReleasePITRArchiveBindingAnnotation+"="+id) {
		t.Fatalf("message = %s", c.Message)
	}
	if got.Status.PITRArchiveBindings[0].ArchiveID != standbyTestArchiveID {
		t.Fatal("the binding does not move to another archive by itself")
	}
}

// A source rotation is a new prefix: repointing the standby binds the new
// archive; the old binding (and its snapshot, the old archive's key) stays
// until released.
func TestStandbyBinding_NewPrefixBindsAgainAndKeepsTheOld(t *testing.T) {
	cr := encryptedStandbyCR()
	h := newStandbyBindingHarness(t, cr, passphraseSecret(standbyBindingKey))
	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyBindingKey)
	reconcileStandby(t, h.r, "dr", "default")

	// The rotated source writes orders2/ with a new key.
	rot := &fakeStore{Objects: map[string][]byte{}}
	seedEncryptedArchive(t, rot, "ar1-cccccccccccccccccccccccccc", standbyBindingOtherKey)
	for k, v := range rot.Objects {
		h.store.Objects["orders2/"+strings.TrimPrefix(k, "orders/")] = v
	}
	var fresh v1beta1.MysqlStandbyCluster
	if err := h.r.Get(context.Background(), client.ObjectKeyFromObject(cr), &fresh); err != nil {
		t.Fatal(err)
	}
	fresh.Spec.Source.S3.Prefix = "orders2"
	if err := h.r.Update(context.Background(), &fresh); err != nil {
		t.Fatal(err)
	}
	setPassphrase(t, h.r.Client, standbyBindingOtherKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	c := wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionTrue, string(v1beta1.PITRArchiveBindingReasonBound))
	if !strings.Contains(c.Message, "1 earlier binding(s) kept until released") {
		t.Fatalf("message = %s", c.Message)
	}
	if len(got.Status.PITRArchiveBindings) != 2 || len(standbySnapshots(t, h.r.Client)) != 2 {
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
	if len(standbySnapshots(t, h.r.Client)) != 0 {
		t.Fatal("a None binding has no snapshot")
	}
}

// The snapshot name carries no key material: it depends on the standby's
// uid, the destination and the archive only, and is a valid Secret name.
func TestStandbyKeySnapshotName(t *testing.T) {
	a := &v1beta1.MysqlStandbyCluster{ObjectMeta: metav1.ObjectMeta{Name: "dr", UID: "u1"}}
	b := &v1beta1.MysqlStandbyCluster{ObjectMeta: metav1.ObjectMeta{Name: "dr", UID: "u2"}}
	const dest = "s3://my-bucket/orders/binlogs?endpoint=aws"
	n := standbyKeySnapshotName(a, dest, standbyTestArchiveID)
	if !strings.HasPrefix(n, "msc-dr-pitr-key-") || n != standbyKeySnapshotName(a, dest, standbyTestArchiveID) {
		t.Fatalf("name = %s", n)
	}
	if n == standbyKeySnapshotName(b, dest, standbyTestArchiveID) || n == standbyKeySnapshotName(a, dest, "ar1-bbbbbbbbbbbbbbbbbbbbbbbbbb") ||
		n == standbyKeySnapshotName(a, "s3://my-bucket/other/binlogs?endpoint=aws", standbyTestArchiveID) {
		t.Fatal("the name depends on the uid, the archive and the destination")
	}
	long := &v1beta1.MysqlStandbyCluster{ObjectMeta: metav1.ObjectMeta{Name: strings.Repeat("a", 200), UID: "u1"}}
	if errs := validation.IsDNS1123Subdomain(standbyKeySnapshotName(long, dest, standbyTestArchiveID)); len(errs) != 0 || len(standbyKeySnapshotName(long, dest, standbyTestArchiveID)) > 63 {
		t.Fatalf("long name: %v", errs)
	}
}

// Only a set or changed release annotation wakes the reconciler; its
// removal does not.
func TestStandbyReleaseRequestedPredicate(t *testing.T) {
	p := standbyReleaseRequested()
	obj := func(v string) *v1beta1.MysqlStandbyCluster {
		o := &v1beta1.MysqlStandbyCluster{}
		if v != "" {
			o.Annotations = map[string]string{v1beta1.ReleasePITRArchiveBindingAnnotation: v}
		}
		return o
	}
	for _, tc := range []struct {
		old, new string
		want     bool
	}{{"", "x", true}, {"x", "y", true}, {"x", "x", false}, {"x", "", false}, {"", "", false}} {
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
	seedEncryptedArchive(t, h.store, standbyTestArchiveID, standbyBindingKey)
	got, _ := reconcileStandby(t, h.r, "dr", "default")
	wantCondition(t, got, v1beta1.ConditionPITRArchiveBindingReady, metav1.ConditionFalse, v1beta1.ReasonBindingLimitReached)
	wantCondition(t, got, v1beta1.StandbyConditionSourceConfigKnown, metav1.ConditionTrue, v1beta1.ReasonDumpFound)
	if len(got.Status.PITRArchiveBindings) != pitrArchiveBindingsMax || len(standbySnapshots(t, h.r.Client)) != 0 {
		t.Fatalf("bindings %d, snapshots %d", len(got.Status.PITRArchiveBindings), len(standbySnapshots(t, h.r.Client)))
	}
	if !standbyContainsEvent(standbyDrainEvents(h.recorder), v1beta1.EventPITRArchiveBindingLimitReached) {
		t.Fatal("the limit emits PITRArchiveBindingLimitReached")
	}
}
