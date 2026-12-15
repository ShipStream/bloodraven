package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/metrics/labels"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// The encryption reconciler's side of an admin rotation of a replica run
// by the operator (issue #393): the baseline, the proof, settlement, the
// request's consumption and the seal.

// rotatedEscrowDoc is the replica's keyring after a rotation from
// testEscrowDoc: a new InnoDB master key of its own identity.
var rotatedEscrowDoc = keyringDoc("MySQLReplicationKey_"+rotationTestUUID, rotationTestKey(1), rotationTestKey(2))

// rotationLive is the replica's sidecar view of keyring raw.
func rotationLive(raw []byte, readOnly bool) *internalmysql.KeyringStatus {
	s := liveKeyring(keyringDigest(raw), readOnly)
	s.ServerUUID = rotationTestUUID
	s.InnoDBMasterKeyReported, s.InnoDBMasterKey = true, new(true)
	return s
}

// rotationFixture is a group whose dc2 replica is being rotated, its
// reconciler, client and topology manager.
type rotationFixture struct {
	t     *testing.T
	fg    *v1beta1.MysqlFailoverGroup
	r     *MysqlFailoverGroupReconciler
	c     client.Client
	tm    *TopologyManager
	store *keyringEscrowStore
}

func newRotationFixture(t *testing.T) *rotationFixture {
	t.Helper()
	fg := sealedGroupWithActive("dc1")
	fg.Annotations = map[string]string{v1beta1.RotateKeyringAnnotation: "dc2"}
	r, c := encReconciler(t, scriptedKeyring(nil), fg)
	f := &rotationFixture{t: t, fg: fg, r: r, c: c, store: &keyringEscrowStore{client: c, scheme: c.Scheme()}}
	seedEscrow(t, c, fg)
	f.tm = rotationRunner(r, c)
	return f
}

func (f *rotationFixture) pass() {
	f.t.Helper()
	if _, err := f.r.reconcileEncryptionAtRest(context.Background(), f.fg); err != nil {
		f.t.Fatalf("reconcile: %v", err)
	}
}

// persist stores the test's edits of the group's status, as an earlier
// pass would have.
func (f *rotationFixture) persist() {
	f.t.Helper()
	var latest v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(f.fg), &latest); err != nil {
		f.t.Fatal(err)
	}
	latest.Status = *f.fg.Status.DeepCopy()
	if err := f.c.Status().Update(context.Background(), &latest); err != nil {
		f.t.Fatal(err)
	}
	f.fg.ResourceVersion = latest.ResourceVersion
}

// rotatedAndSettled rotates the replica, lets a pass publish what it
// finds, and has the manager settle it.
func (f *rotationFixture) rotatedAndSettled() {
	f.t.Helper()
	f.rotateTo(rotatedEscrowDoc)
	f.pass()
	f.settle(true)
}

func (f *rotationFixture) live(raw []byte, readOnly bool) {
	f.r.keyringStatus = scriptedKeyring(map[string]*internalmysql.KeyringStatus{"dc2": rotationLive(raw, readOnly)})
}

func (f *rotationFixture) deployment(d *appsv1.Deployment) {
	f.t.Helper()
	ctx := context.Background()
	var existing appsv1.Deployment
	if err := f.c.Get(ctx, client.ObjectKeyFromObject(d), &existing); err == nil {
		if err := f.c.Delete(ctx, &existing); err != nil {
			f.t.Fatal(err)
		}
	}
	if err := f.c.Create(ctx, d); err != nil {
		f.t.Fatal(err)
	}
}

func (f *rotationFixture) request() (followerKeyRequest, bool) {
	f.tm.mu.RLock()
	defer f.tm.mu.RUnlock()
	req, ok := f.tm.followerMasterKey.requests["dc2"]
	return req, ok
}

func (f *rotationFixture) settle(settled bool) {
	f.tm.mu.Lock()
	defer f.tm.mu.Unlock()
	if f.tm.followerMasterKey.settled == nil {
		f.tm.followerMasterKey.settled = map[string]bool{}
	}
	f.tm.followerMasterKey.settled["dc2"] = settled
}

func (f *rotationFixture) annotation() (string, bool) {
	f.t.Helper()
	var latest v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(f.fg), &latest); err != nil {
		f.t.Fatal(err)
	}
	v, ok := latest.Annotations[v1beta1.RotateKeyringAnnotation]
	return v, ok
}

// rotateTo escrows raw as the replica's next keyring version and makes it
// the live one.
func (f *rotationFixture) rotateTo(raw []byte) escrowVersion {
	f.t.Helper()
	v, err := f.store.put(context.Background(), f.fg, "dc2", raw)
	if err != nil {
		f.t.Fatal(err)
	}
	f.live(raw, false)
	return v
}

// The whole rotation, as the reconciler drives it: the baseline at
// admission, the request while unproven, the wait while proven but not
// settled, Escrowed once both hold, the request consumed and removed,
// then Sealed with the baseline cleared. No second rotation.
func TestReconcileEncryption_OperatorRotationLifecycle(t *testing.T) {
	f := newRotationFixture(t)
	f.pass()
	s := siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseUnsealed || s.UnsealReason != v1beta1.UnsealReasonRotation {
		t.Fatalf("admission: dc2 = %s/%s", s.Phase, s.UnsealReason)
	}
	want := &v1beta1.KeyringRotationBaseline{EscrowSecret: "mysql-lion-dc2-keyring-v1", InnoDBKeys: []string{rotationTestKey(1)}}
	if s.RotationBaseline == nil || s.RotationBaseline.EscrowSecret != want.EscrowSecret || !slices.Equal(s.RotationBaseline.InnoDBKeys, want.InnoDBKeys) {
		t.Fatalf("baseline = %+v, want %+v", s.RotationBaseline, want)
	}

	// The unseal roll is ready; the replica runs its previous keyring.
	f.deployment(unsealedDeployment(f.fg, "dc2"))
	f.live(testEscrowDoc, false)
	f.pass()
	s = siteStatus(f.fg, "dc2")
	req, ok := f.request()
	if !ok || req.Kind != followerKeyRotate || !slices.Equal(req.Baseline, want.InnoDBKeys) {
		t.Fatalf("request = %+v (%v), want a rotation from the baseline", req, ok)
	}
	if !strings.Contains(s.Message, FollowerRotationWaitMarker) || !strings.Contains(s.Message, FollowerRotationHealthyPrimaryNote) {
		t.Fatalf("message = %q, want the rotation wait and, with no poll window, the healthy-primary note", s.Message)
	}

	// Rotated and escrowed, but the manager has not seen it end.
	f.rotateTo(rotatedEscrowDoc)
	f.pass()
	s = siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseUnsealed || !strings.Contains(s.Message, followerRotationSettledWaitMarker) {
		t.Fatalf("proven, not settled: dc2 = %s (%s)", s.Phase, s.Message)
	}
	if _, ok := f.request(); !ok {
		t.Fatal("the request was withdrawn before the rotation settled")
	}

	f.settle(true)
	f.pass()
	s = siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseEscrowed || s.UnsealReason != v1beta1.UnsealReasonRotation || s.KeyringSecret != "mysql-lion-dc2-keyring-v2" {
		t.Fatalf("proven and settled: dc2 = %+v, want Escrowed against v2", s)
	}
	if s.RotationBaseline == nil {
		t.Fatal("the baseline was dropped before Sealed")
	}
	if _, ok := f.request(); ok {
		t.Fatal("the settled rotation is still requested")
	}
	if _, ok := f.annotation(); ok {
		t.Fatal("the consumed request was not removed once Escrowed was persisted")
	}

	f.fg.Annotations = nil
	f.deployment(sealedDeployment(f.fg, "dc2", "mysql-lion-dc2-keyring-v2"))
	f.live(rotatedEscrowDoc, true)
	f.pass()
	s = siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseSealed || s.UnsealReason != "" || s.RotationBaseline != nil {
		t.Fatalf("seal: dc2 = %+v, want Sealed with no reason or baseline", s)
	}
	f.pass()
	if s = siteStatus(f.fg, "dc2"); s.Phase != v1beta1.KeyringPhaseSealed {
		t.Fatalf("a second pass moved the sealed site: %+v", s)
	}
}

// A crash, or a failed write, between Escrowed and the removal of the
// request: the site is not sealed while the request still names it, the
// next pass removes it, and only then is the site sealed. At no point do
// Sealed and the request stand together, so no second rotation starts.
func TestReconcileEncryption_RotationRequestRemovedBeforeSeal(t *testing.T) {
	f := newRotationFixture(t)
	f.pass()
	f.deployment(unsealedDeployment(f.fg, "dc2"))
	f.rotatedAndSettled()
	base := f.c.(client.WithWatch)
	failPatch := true
	f.r.Client = interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if failPatch {
				return errors.New("api server unreachable")
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})
	f.pass()
	if s := siteStatus(f.fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("dc2 = %+v, want Escrowed", s)
	}
	if _, ok := f.annotation(); !ok {
		t.Fatal("setup: the request was removed")
	}

	// The seal roll is done, but the request still names the site.
	f.deployment(sealedDeployment(f.fg, "dc2", "mysql-lion-dc2-keyring-v2"))
	f.live(rotatedEscrowDoc, true)
	f.pass()
	s := siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseEscrowed || !strings.Contains(s.Message, "rotate-keyring request to be cleared") {
		t.Fatalf("dc2 = %s (%s), want Escrowed until the request is removed", s.Phase, s.Message)
	}

	failPatch = false
	f.pass()
	if _, ok := f.annotation(); ok {
		t.Fatal("the retried removal did not happen")
	}
	f.fg.Annotations = nil
	f.pass()
	if s := siteStatus(f.fg, "dc2"); s.Phase != v1beta1.KeyringPhaseSealed {
		t.Fatalf("dc2 = %+v, want Sealed once the request is gone", s)
	}
}

// escrowedRotation drives the fixture's rotation to Escrowed, its request
// consumed and removed, the seal roll done: the next pass would seal.
func (f *rotationFixture) escrowedRotation() {
	f.t.Helper()
	f.pass()
	f.deployment(unsealedDeployment(f.fg, "dc2"))
	f.rotatedAndSettled()
	f.pass()
	if s := siteStatus(f.fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed || s.UnsealReason != v1beta1.UnsealReasonRotation {
		f.t.Fatalf("setup: dc2 = %+v, want Escrowed for the rotation", s)
	}
	if _, ok := f.annotation(); ok {
		f.t.Fatal("setup: the consumed request was not removed")
	}
	f.fg.Annotations = nil
	f.deployment(sealedDeployment(f.fg, "dc2", "mysql-lion-dc2-keyring-v2"))
	f.live(rotatedEscrowDoc, true)
}

// setAnnotation sets the rotate-keyring request on the stored object, as
// an administrator does, and returns the object as stored.
func (f *rotationFixture) setAnnotation(site string) *v1beta1.MysqlFailoverGroup {
	f.t.Helper()
	var latest v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(f.fg), &latest); err != nil {
		f.t.Fatal(err)
	}
	if latest.Annotations == nil {
		latest.Annotations = map[string]string{}
	}
	latest.Annotations[v1beta1.RotateKeyringAnnotation] = site
	if err := f.c.Update(context.Background(), &latest); err != nil {
		f.t.Fatal(err)
	}
	return &latest
}

// assertSealedWithoutSecondRotation runs passes until dc2 is Sealed and
// checks that no request stands beside it.
func (f *rotationFixture) assertSealedWithoutSecondRotation() {
	f.t.Helper()
	f.pass()
	f.pass()
	s := siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseSealed || s.UnsealReason != "" {
		f.t.Fatalf("dc2 = %+v, want Sealed", s)
	}
	if _, ok := f.annotation(); ok {
		f.t.Fatal("a request stands beside the Sealed site: the next pass would rotate it again")
	}
}

// A request set again while the site is Escrowed is consumed by the
// rotation in progress: removed again, the site sealed afterwards, and
// no second rotation started (F19).
func TestReconcileEncryption_RequestSetAgainWhileEscrowedIsConsumed(t *testing.T) {
	f := newRotationFixture(t)
	f.escrowedRotation()
	f.fg = f.setAnnotation("dc2")
	f.pass()
	s := siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseEscrowed || !strings.Contains(s.Message, "rotate-keyring request to be cleared") {
		t.Fatalf("dc2 = %s (%s), want Escrowed until the request is removed", s.Phase, s.Message)
	}
	if _, ok := f.annotation(); ok {
		t.Fatal("the request set again was not consumed by the rotation in progress")
	}
	f.fg.Annotations = nil
	f.assertSealedWithoutSecondRotation()
}

// The same request set again between the pass's read (which saw it
// removed) and its status write: the seal is not committed beside it; the
// pass is recomputed, and the rotation in progress consumes the request
// (F5).
func TestReconcileEncryption_RequestSetAgainBeforeTheSealIsWritten(t *testing.T) {
	f := newRotationFixture(t)
	f.escrowedRotation()
	stale := f.fg.DeepCopy() // the pass's view: no request
	f.setAnnotation("dc2")
	_, err := f.r.reconcileEncryptionAtRest(context.Background(), stale)
	if !errors.Is(err, errEncryptionStatusMoved) {
		t.Fatalf("reconcile = %v, want the pass recomputed (errEncryptionStatusMoved)", err)
	}
	var latest v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(f.fg), &latest); err != nil {
		t.Fatal(err)
	}
	if s := siteStatus(&latest, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("stored dc2 = %+v, want still Escrowed: Sealed beside the request would start a second rotation", s)
	}
	f.fg = &latest
	f.pass()
	if _, ok := f.annotation(); ok {
		t.Fatal("the recomputed pass did not consume the request")
	}
	f.fg.Annotations = nil
	f.assertSealedWithoutSecondRotation()
}

// The removal is conditional: a request that names another site by the
// time it is removed is the admin's next one and stays.
func TestClearRotateAnnotation_OnlyTheConsumedRequest(t *testing.T) {
	f := newRotationFixture(t)
	if err := f.r.clearRotateAnnotation(context.Background(), f.fg, "dc1"); err != nil {
		t.Fatal(err)
	}
	if v, ok := f.annotation(); !ok || v != "dc2" {
		t.Fatalf("annotation = %q (%v), want the request for dc2 kept", v, ok)
	}
	if err := f.r.clearRotateAnnotation(context.Background(), f.fg, "dc2"); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.annotation(); ok {
		t.Fatal("the consumed request was kept")
	}
}

// A rotation never starts without its baseline: an escrow that is not a
// keyring document defers it, retryably.
func TestReconcileEncryption_RotationDeferredWithoutABaseline(t *testing.T) {
	fg := sealedGroupWithActive("dc1")
	fg.Annotations = map[string]string{v1beta1.RotateKeyringAnnotation: "dc2"}
	notADoc := []byte("k")
	fg.Status.EncryptionAtRest.Sites[1].KeyringDigest = keyringDigest(notADoc)
	r, c := encReconciler(t, scriptedKeyring(nil), fg)
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	if _, err := store.put(context.Background(), fg, "dc1", testEscrowDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := store.put(context.Background(), fg, "dc2", notADoc); err != nil {
		t.Fatal(err)
	}
	rotationRunner(r, c)
	if _, err := r.reconcileEncryptionAtRest(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	s := siteStatus(fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseSealed || !strings.Contains(s.Message, rotationDeferredNote+rotationRefusedEscrowUnreadable) {
		t.Fatalf("dc2 = %s (%s), want Sealed with the deferral", s.Phase, s.Message)
	}
	if fg.Annotations[v1beta1.RotateKeyringAnnotation] != "dc2" {
		t.Fatal("a deferred request was consumed")
	}
}

// A rotation admitted by an operator that predates the baseline (or a
// status written without it) gets it from the escrow it is still
// recorded against, and keeps it.
func TestReconcileEncryption_RotationWithoutBaselineDerivesIt(t *testing.T) {
	f := newRotationFixture(t)
	f.fg.Annotations = nil
	since := metav1.Now()
	s := siteStatus(f.fg, "dc2")
	s.Phase, s.UnsealReason, s.UnsealTime = v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonRotation, &since
	f.persist()
	f.deployment(unsealedDeployment(f.fg, "dc2"))
	f.live(testEscrowDoc, false)
	f.pass()
	s = siteStatus(f.fg, "dc2")
	if s.RotationBaseline == nil || s.RotationBaseline.EscrowSecret != "mysql-lion-dc2-keyring-v1" ||
		!slices.Equal(s.RotationBaseline.InnoDBKeys, []string{rotationTestKey(1)}) {
		t.Fatalf("baseline = %+v", s.RotationBaseline)
	}
	if req, ok := f.request(); !ok || req.Kind != followerKeyRotate {
		t.Fatalf("request = %+v (%v)", req, ok)
	}
}

// A rotation past keyring.escrowTimeout (Failed with UnsealReason
// Rotation) still asks for the rotation and completes.
func TestReconcileEncryption_FailedRotationStillRotates(t *testing.T) {
	f := newRotationFixture(t)
	f.pass()
	s := siteStatus(f.fg, "dc2")
	s.Phase = v1beta1.KeyringPhaseFailed
	f.persist()
	f.deployment(unsealedDeployment(f.fg, "dc2"))
	f.live(testEscrowDoc, false)
	f.pass()
	if req, ok := f.request(); !ok || req.Kind != followerKeyRotate {
		t.Fatalf("a Failed rotation published %+v (%v), want its rotation request", req, ok)
	}
	f.rotatedAndSettled()
	f.pass()
	if s := siteStatus(f.fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("dc2 = %+v, want Escrowed", s)
	}
}

// An Escrowed rotation whose running keyring changed is rewound to
// Unsealed with its baseline: the next pass finds the proof in the new
// escrow and asks for no second rotation.
func TestReconcileEncryption_RewoundRotationKeepsItsProof(t *testing.T) {
	f := newRotationFixture(t)
	f.pass()
	f.deployment(unsealedDeployment(f.fg, "dc2"))
	f.rotatedAndSettled()
	f.pass()
	f.fg.Annotations = nil
	if s := siteStatus(f.fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("setup: dc2 = %+v", s)
	}
	// A restart stores a binary log key: the running keyring moves.
	restarted := keyringDoc("MySQLReplicationKey_"+rotationTestUUID, "MySQLReplicationKey_"+rotationTestUUID+"_2",
		rotationTestKey(1), rotationTestKey(2))
	f.live(restarted, false)
	f.pass()
	s := siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseUnsealed || s.RotationBaseline == nil {
		t.Fatalf("rewind: dc2 = %+v, want Unsealed with its baseline", s)
	}
	f.rotateTo(restarted)
	f.settle(false)
	f.pass()
	req, ok := f.request()
	if !ok || !slices.Equal(req.Baseline, []string{rotationTestKey(1)}) {
		t.Fatalf("request = %+v (%v): the proof is checked against the original baseline", req, ok)
	}
	if s := siteStatus(f.fg, "dc2"); !strings.Contains(s.Message, followerRotationSettledWaitMarker) {
		t.Fatalf("message = %q, want the rotation proven, waiting only for the manager's check", s.Message)
	}
}

// Mixed versions: a replica mid-rotation at the operator upgrade keeps
// BLOODRAVEN_KEYRING_ROTATE in its running template, which this release
// no longer renders. That is a template-only difference (the spec hash
// still carries the rotation bit), so an OrderedUpdate group never writes
// it. A Recreate write does, which replaces the pod once: the roll guard
// refuses it while the rotation may still run on the server, and lets it
// through, after the dry run confirms the change, once it cannot.
func TestGuardSiteRoll_DroppedRotateEnvOnARotatingSite(t *testing.T) {
	r, c, _, fg, tm := rollGuardHarness(t)
	counter := &dryRunCounter{Client: c}
	r.Client = counter
	next := siteDeployment(t, c, fg, "dc2")
	running := next.DeepCopy()
	for i := range running.Spec.Template.Spec.Containers {
		if running.Spec.Template.Spec.Containers[i].Name == "sidecar" {
			running.Spec.Template.Spec.Containers[i].Env = append(running.Spec.Template.Spec.Containers[i].Env,
				corev1.EnvVar{Name: "BLOODRAVEN_KEYRING_ROTATE", Value: "1"})
		}
	}
	if podReplacingWrite(running, next) {
		t.Fatal("dropping the env moves an operator-owned input")
	}
	nn := client.ObjectKeyFromObject(fg)
	r.Runner.SetFollowerKeyRequests(nn, "", []followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}})
	tm.mu.Lock()
	tm.followerMasterKey.fenceOwed = map[string]owedFence{"dc2": {kind: followerKeyRotate}}
	tm.mu.Unlock()
	var refused *KeyringRollRefusedError
	if err := r.guardSiteRoll(context.Background(), fg, "dc2", running, next, true); !errors.As(err, &refused) {
		t.Fatalf("err = %v, want the roll refused while the rotation may still run", err)
	}

	tm.mu.Lock()
	tm.followerMasterKey.fenceOwed = nil
	tm.mu.Unlock()
	r.Runner.SetFollowerKeyRequests(nn, "", []followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}})
	if err := r.guardSiteRoll(context.Background(), fg, "dc2", running, next, true); err != nil {
		t.Fatalf("err = %v, want the write allowed (the replica restarts once)", err)
	}
	if counter.n == 0 {
		t.Fatal("no dry run confirmed the template-only change")
	}
	if got := requestedFollowerKeys(tm); len(got) != 0 {
		t.Fatalf("requests = %v, want the rotation withdrawn before the write", got)
	}
}

func TestRotationProof(t *testing.T) {
	baseline := &v1beta1.KeyringRotationBaseline{InnoDBKeys: []string{rotationTestKey(1)}}
	other := "INNODBKey-00000000-0000-0000-0000-000000000000-7"
	for _, tc := range []struct {
		name string
		doc  []byte
		uuid string
		want []string
	}{
		{"not rotated", testEscrowDoc, rotationTestUUID, nil},
		{"rotated", rotatedEscrowDoc, rotationTestUUID, []string{rotationTestKey(2)}},
		{"another identity's new key is no proof", keyringDoc(rotationTestKey(1), other), rotationTestUUID, nil},
		{"a sidecar without server_uuid: any new key", keyringDoc(rotationTestKey(1), other), "", []string{other}},
		{"not a keyring document", []byte("k"), rotationTestUUID, nil},
	} {
		if got := rotationProof(tc.doc, tc.uuid, baseline); !slices.Equal(got, tc.want) {
			t.Errorf("%s: proof = %q, want %q", tc.name, got, tc.want)
		}
	}
	if got := rotationProof(rotatedEscrowDoc, rotationTestUUID, nil); got != nil {
		t.Errorf("no baseline proves %q", got)
	}
}

// A baseline that would not fit the status field is never truncated: only
// the server's own keys are recorded, with its identity, or the rotation
// is refused, retryably while the identity is unknown for now and for
// good otherwise (F14).
func TestBoundRotationBaseline(t *testing.T) {
	other := func(i int) string { return fmt.Sprintf("INNODBKey-00000000-0000-0000-0000-%012d-1", i) }
	big := []string{rotationTestKey(1)}
	for i := 0; i < maxRotationBaselineKeys; i++ {
		big = append(big, other(i))
	}
	ownMany := make([]string, maxRotationBaselineKeys+1)
	for i := range ownMany {
		ownMany[i] = rotationTestKey(i + 1)
	}
	reporting := &internalmysql.KeyringStatus{InnoDBMasterKeyReported: true, ServerUUID: rotationTestUUID}
	for _, tc := range []struct {
		name      string
		keys      []string
		live      *internalmysql.KeyringStatus
		fetchErr  bool
		wantOK    bool
		wantRetry bool
		wantKeys  []string
		wantUUID  string
	}{
		{"within the bound: kept whole, sidecar not asked", []string{rotationTestKey(1), other(1)}, nil, true, true, false,
			[]string{rotationTestKey(1), other(1)}, ""},
		{"over the bound: own keys and identity", big, reporting, false, true, false, []string{rotationTestKey(1)}, rotationTestUUID},
		{"over the bound, sidecar unreachable", big, nil, true, false, true, nil, ""},
		{"over the bound, identity not sampled yet", big, &internalmysql.KeyringStatus{InnoDBMasterKeyReported: true}, false, false, true, nil, ""},
		{"over the bound, sidecar predates the identity", big, &internalmysql.KeyringStatus{}, false, false, false, nil, ""},
		{"own keys alone over the bound", ownMany, reporting, false, false, false, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &MysqlFailoverGroupReconciler{}
			fetched := 0
			fetch := func(context.Context, *v1beta1.MysqlFailoverGroup, string) (*internalmysql.KeyringStatus, error) {
				fetched++
				if tc.fetchErr {
					return nil, errors.New("sidecar unreachable")
				}
				return tc.live, nil
			}
			in := &v1beta1.KeyringRotationBaseline{EscrowSecret: "esc", InnoDBKeys: tc.keys}
			got, ok, why, retry := r.boundRotationBaseline(context.Background(), sealedGroupWithActive("dc1"), "dc2", in, nil, fetch)
			if ok != tc.wantOK || retry != tc.wantRetry {
				t.Fatalf("ok=%v retry=%v (%s), want ok=%v retry=%v", ok, retry, why, tc.wantOK, tc.wantRetry)
			}
			if !ok {
				if got != nil || !strings.Contains(why, "more than a rotation baseline can record") {
					t.Fatalf("refusal = %+v, %q", got, why)
				}
				return
			}
			if !slices.Equal(got.InnoDBKeys, tc.wantKeys) || got.ServerUUID != tc.wantUUID || got.EscrowSecret != "esc" {
				t.Fatalf("baseline = %+v", got)
			}
			if len(tc.keys) <= maxRotationBaselineKeys && fetched != 0 {
				t.Fatal("the sidecar was asked for a baseline within the bound")
			}
		})
	}
}

// A baseline that records the identity it lists is judged on it while the
// sidecar cannot report the server's identity: other identities' keys,
// absent from it, are no proof (F14).
func TestRotationProof_IdentityBaseline(t *testing.T) {
	other := "INNODBKey-00000000-0000-0000-0000-000000000000-7"
	baseline := &v1beta1.KeyringRotationBaseline{InnoDBKeys: []string{rotationTestKey(1)}, ServerUUID: rotationTestUUID}
	if got := rotationProof(keyringDoc(rotationTestKey(1), other), "", baseline); got != nil {
		t.Fatalf("another identity's key proved a rotation of an identity baseline: %q", got)
	}
	if got := rotationProof(keyringDoc(rotationTestKey(1), rotationTestKey(2), other), "", baseline); !slices.Equal(got, []string{rotationTestKey(2)}) {
		t.Fatalf("proof = %q, want the identity's new key", got)
	}
}

// oversizedRotationFixture is a rotation admitted by an earlier operator
// (no baseline recorded) whose escrow holds more InnoDB master keys than a
// baseline can list: the server's own key and maxRotationBaselineKeys of
// other identities. Such an escrow cannot come through the escrow
// endpoint (R2-2) and admission refuses it; the derive path still bounds
// it.
func oversizedRotationFixture(t *testing.T) *rotationFixture {
	t.Helper()
	f := newRotationFixture(t)
	f.fg.Annotations = nil
	ids := []string{"MySQLReplicationKey_" + rotationTestUUID, rotationTestKey(1)}
	for i := 0; i < maxRotationBaselineKeys; i++ {
		ids = append(ids, fmt.Sprintf("INNODBKey-00000000-0000-0000-0000-%012d-1", i))
	}
	big := keyringDoc(ids...)
	v, err := f.store.put(context.Background(), f.fg, "dc2", big)
	if err != nil {
		t.Fatal(err)
	}
	since := metav1.Now()
	s := siteStatus(f.fg, "dc2")
	s.Phase, s.UnsealReason, s.UnsealTime = v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonRotation, &since
	s.KeyringSecret, s.KeyringVersion, s.KeyringDigest = v.Name, v.Version, v.Digest
	f.persist()
	f.deployment(unsealedDeployment(f.fg, "dc2"))
	f.live(big, false)
	return f
}

// A baseline derived from an escrow with more keys than the field holds
// records the server's own keys and identity, so the status write fits
// the schema (F14).
func TestReconcileEncryption_DerivedBaselineIsBounded(t *testing.T) {
	f := oversizedRotationFixture(t)
	f.pass()
	s := siteStatus(f.fg, "dc2")
	if b := s.RotationBaseline; b == nil || b.ServerUUID != rotationTestUUID || !slices.Equal(b.InnoDBKeys, []string{rotationTestKey(1)}) {
		t.Fatalf("baseline = %+v (%s), want the server's own key and identity", s.RotationBaseline, s.Message)
	}
}

// A baseline bound to one identity is derived again when the server
// reports another: keys the new identity already held in the escrow the
// rotation started from are no proof (R2-3).
func TestReconcileEncryption_IdentityBaselineFollowsTheServer(t *testing.T) {
	f := oversizedRotationFixture(t)
	f.pass()
	if b := siteStatus(f.fg, "dc2").RotationBaseline; b == nil || b.ServerUUID != rotationTestUUID {
		t.Fatalf("setup: baseline = %+v", b)
	}
	// The server now reports another identity, one whose key the
	// pre-rotation escrow already held; the escrow is otherwise the same.
	other := "00000000-0000-0000-0000-000000000007"
	var latest v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(f.fg), &latest); err != nil {
		t.Fatal(err)
	}
	current, ok, err := f.store.current(context.Background(), f.fg, "dc2")
	if err != nil || !ok {
		t.Fatalf("current escrow: %v %v", ok, err)
	}
	live := rotationLive(current.Bytes, false)
	live.ServerUUID = other
	f.r.keyringStatus = scriptedKeyring(map[string]*internalmysql.KeyringStatus{"dc2": live})
	f.settle(true)
	f.pass()
	s := siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseUnsealed {
		t.Fatalf("dc2 = %s (%s): a key the new identity already held was taken as the rotation's proof", s.Phase, s.Message)
	}
	b := s.RotationBaseline
	if b == nil || b.ServerUUID != other || !slices.Equal(b.InnoDBKeys, []string{"INNODBKey-" + other + "-1"}) {
		t.Fatalf("baseline = %+v, want it derived again for %s", b, other)
	}
	if req, ok := f.request(); !ok || !slices.Equal(req.Baseline, b.InnoDBKeys) {
		t.Fatalf("request = %+v (%v), want the rotation requested from the rebound baseline", req, ok)
	}
}

// The pass that derives a baseline again for a new server identity proves
// nothing, even when the escrow already holds a genuinely new key of that
// identity and the manager still reports the previous request settled:
// that check was made against the previous baseline, and the new
// identity's rotation may still be re-wrapping (R3-2).
func TestReconcileEncryption_RebindIsNotProvenOnAStaleSettlement(t *testing.T) {
	f := oversizedRotationFixture(t)
	f.pass()
	f.settle(true) // the manager settled the request of the first identity
	if !f.tm.followerKeyRotationSettled("dc2") {
		t.Fatal("setup: the first identity's request is not settled")
	}
	other := "00000000-0000-0000-0000-000000000007"
	current, ok, err := f.store.current(context.Background(), f.fg, "dc2")
	if err != nil || !ok {
		t.Fatalf("current escrow: %v %v", ok, err)
	}
	ids, _ := internalmysql.KeyringDocumentInnoDBKeys(current.Bytes)
	ids = append(ids, "MySQLReplicationKey_"+rotationTestUUID, "INNODBKey-"+other+"-2") // a new key of the new identity
	rotated := keyringDoc(ids...)
	if _, err := f.store.put(context.Background(), f.fg, "dc2", rotated); err != nil {
		t.Fatal(err)
	}
	live := rotationLive(rotated, false)
	live.ServerUUID = other
	f.r.keyringStatus = scriptedKeyring(map[string]*internalmysql.KeyringStatus{"dc2": live})
	f.pass()
	s := siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseUnsealed || s.RotationBaseline == nil || s.RotationBaseline.ServerUUID != other {
		t.Fatalf("dc2 = %s, baseline %+v (%s): proven on the previous identity's settlement", s.Phase, s.RotationBaseline, s.Message)
	}
	// The previous request's settlement does not stand for the rebound
	// one, even before the manager has replaced its request.
	want := followerRotationRequest("dc2", s.RotationBaseline)
	f.tm.mu.Lock()
	f.tm.followerMasterKey.requests["dc2"] = followerKeyRequest{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)},
		BaselineServerUUID: rotationTestUUID}
	f.tm.followerMasterKey.settled["dc2"] = true
	f.tm.mu.Unlock()
	if f.tm.followerKeyRotationSettledFor(want) {
		t.Fatal("a settlement of the previous identity's request settled the rebound one")
	}
	// Once the manager checked the rebound request, the next pass proves it.
	f.tm.SetFollowerKeyRequests([]followerKeyRequest{want})
	f.settle(true)
	f.pass()
	if s := siteStatus(f.fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("dc2 = %s (%s), want Escrowed once the rebound request is settled", s.Phase, s.Message)
	}
}

// A request removed between the pass's read (which admitted the rotation)
// and its status write withdraws the admission: nothing is unsealed and
// the reservation ends, so removing a deferred request before a rollback
// is safe (R3-1).
func TestReconcileEncryption_RequestRemovedBeforeTheAdmissionIsWritten(t *testing.T) {
	f := newRotationFixture(t)
	rec := record.NewFakeRecorder(20)
	f.r.Recorder = rec
	metrics.DeleteKeyringSiteMetrics(f.fg.Namespace, f.fg.Name, "dc2")
	t.Cleanup(func() { metrics.DeleteKeyringSiteMetrics(f.fg.Namespace, f.fg.Name, "dc2") })
	stale := f.fg.DeepCopy() // the pass's view: the request
	var latest v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(f.fg), &latest); err != nil {
		t.Fatal(err)
	}
	delete(latest.Annotations, v1beta1.RotateKeyringAnnotation)
	if err := f.c.Update(context.Background(), &latest); err != nil {
		t.Fatal(err)
	}
	_, err := f.r.reconcileEncryptionAtRest(context.Background(), stale)
	if !errors.Is(err, errEncryptionStatusMoved) {
		t.Fatalf("reconcile = %v, want the admission withdrawn (errEncryptionStatusMoved)", err)
	}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(f.fg), &latest); err != nil {
		t.Fatal(err)
	}
	if s := siteStatus(&latest, "dc2"); s.Phase != v1beta1.KeyringPhaseSealed || s.UnsealReason != "" {
		t.Fatalf("stored dc2 = %+v, want still Sealed: the withdrawn request was admitted", s)
	}
	nn := client.ObjectKeyFromObject(f.fg)
	if held := f.r.Runner.PendingKeyringRotationReservations(nn); len(held) != 0 {
		t.Fatalf("reservations held after the withdrawn admission: %v", held)
	}
	f.tm.mu.RLock()
	blocked := f.tm.keyringRotationBlockedLocked("dc2")
	f.tm.mu.RUnlock()
	if blocked {
		t.Fatal("the withdrawn admission still blocks the site's promotion")
	}
	// Nothing that was not committed is announced (R4-5).
	for len(rec.Events) > 0 {
		if e := <-rec.Events; strings.Contains(e, v1beta1.EventKeyringPhaseChanged) {
			t.Fatalf("the withdrawn admission announced a phase change: %s", e)
		}
	}
	if got := testutil.ToFloat64(metrics.KeyringPhase.WithLabelValues(f.fg.Namespace, f.fg.Name, "dc2", labels.KeyringPhase(v1beta1.KeyringPhaseUnsealed))); got != 0 {
		t.Fatalf("keyring phase gauge for Unsealed = %v after the withdrawn admission, want 0", got)
	}
}

// paddedKeyringDoc is keyringDoc(ids...) grown to size bytes with
// whitespace, which a JSON document may hold between its tokens.
func paddedKeyringDoc(t *testing.T, size int, ids ...string) []byte {
	t.Helper()
	doc := keyringDoc(ids...)
	if len(doc) > size {
		t.Fatalf("document of %d bytes does not fit %d", len(doc), size)
	}
	pad := strings.Repeat(" ", size-len(doc))
	return []byte(strings.TrimSuffix(string(doc), "]}") + pad + "]}")
}

// largestRotatableKeyring is the largest keyring size rotationEscrowFits
// admits for the harness's group and site.
func largestRotatableKeyring(t *testing.T, fg *v1beta1.MysqlFailoverGroup, site string) int {
	t.Helper()
	for size := maxKeyringBytes; size > 0; size-- {
		if ok, _ := rotationEscrowFits(fg, site, size); ok {
			return size
		}
	}
	t.Fatal("no keyring size fits")
	return 0
}

// What admission lets a rotation start from, the real escrow endpoint
// still accepts after the rotation adds a key; a keyring past the room it
// leaves is what the endpoint refuses as too large (R2-2).
func TestRotationEscrowFits_AgreesWithTheEscrowEndpoint(t *testing.T) {
	h := newEscrowHarness(t)
	largest := largestRotatableKeyring(t, h.fg, "dc1")
	before := paddedKeyringDoc(t, largest, rotationTestKey(1))
	if !json.Valid(before) {
		t.Fatal("setup: the padded keyring is not a JSON document")
	}
	// The rotation's new key, as MySQL's keyring file stores it.
	grown := len(keyringDoc(rotationTestKey(1), rotationTestKey(2))) - len(keyringDoc(rotationTestKey(1)))
	if grown >= rotationEscrowHeadroom {
		t.Fatalf("one key element (%d bytes) does not fit the headroom (%d)", grown, rotationEscrowHeadroom)
	}
	after := paddedKeyringDoc(t, largest+grown, rotationTestKey(1), rotationTestKey(2))
	if ids, ok := internalmysql.KeyringDocumentInnoDBKeys(after); !ok || len(ids) != 2 {
		t.Fatalf("setup: the rotated keyring reads %v (%v)", ids, ok)
	}
	if rec := h.post(t, h.token, h.req(after, keyringDigest(after))); rec.Code != http.StatusOK {
		t.Fatalf("escrow of the rotated keyring: status %d (%s); admission let a rotation start whose key cannot be escrowed", rec.Code, rec.Body)
	}
	if ok, _ := rotationEscrowFits(h.fg, "dc1", largest+1); ok {
		t.Fatal("setup: the largest size is not the largest")
	}
	tooBig := paddedKeyringDoc(t, largest+rotationEscrowHeadroom+3, rotationTestKey(1))
	if rec := h.post(t, h.token, h.req(tooBig, keyringDigest(tooBig))); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("a keyring past the admitted room: status %d, want %d from the endpoint", rec.Code, http.StatusRequestEntityTooLarge)
	}
}

// A rotation of a site whose keyring leaves no room for one more key under
// the escrow limit is refused for good at admission, before anything is
// unsealed: its new key could never be escrowed (R2-2).
func TestReconcileEncryption_RotationRefusedWhenTheKeyCouldNotBeEscrowed(t *testing.T) {
	f := newRotationFixture(t)
	rec := record.NewFakeRecorder(20)
	f.r.Recorder = rec
	size := largestRotatableKeyring(t, f.fg, "dc2") + 1
	big := paddedKeyringDoc(t, size, rotationTestKey(1))
	v, err := f.store.put(context.Background(), f.fg, "dc2", big)
	if err != nil {
		t.Fatal(err)
	}
	s := siteStatus(f.fg, "dc2")
	s.KeyringSecret, s.KeyringVersion, s.KeyringDigest = v.Name, v.Version, v.Digest
	f.persist()
	f.pass()
	s = siteStatus(f.fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseSealed || s.UnsealReason != "" || s.RotationBaseline != nil {
		t.Fatalf("dc2 = %+v, want still Sealed", s)
	}
	if !strings.Contains(s.Message, "could never be escrowed") {
		t.Fatalf("message = %q, want the escrow limit named", s.Message)
	}
	if _, ok := f.annotation(); ok {
		t.Fatal("a refusal for good kept the request")
	}
	found := false
	for len(rec.Events) > 0 {
		if e := <-rec.Events; strings.Contains(e, v1beta1.EventKeyringRotationRejected) && strings.Contains(e, "could never be escrowed") {
			found = true
		}
	}
	if !found {
		t.Fatal("no KeyringRotationRejected Event names the escrow limit")
	}
}

// A sidecar of a release before this one may still rotate a replica that
// was mid-rotation at the upgrade (its pod keeps BLOODRAVEN_KEYRING_ROTATE):
// either actor's rotation proves it, and the operator settles it without a
// second one.
func TestReconcileEncryption_SidecarRotationProvesIt(t *testing.T) {
	f := newRotationFixture(t)
	f.pass()
	f.deployment(unsealedDeployment(f.fg, "dc2"))
	live := rotationLive(rotatedEscrowDoc, false)
	live.RotateRequested, live.RotateDone = true, true
	if _, err := f.store.put(context.Background(), f.fg, "dc2", rotatedEscrowDoc); err != nil {
		t.Fatal(err)
	}
	f.r.keyringStatus = scriptedKeyring(map[string]*internalmysql.KeyringStatus{"dc2": live})
	f.pass()
	if s := siteStatus(f.fg, "dc2"); !strings.Contains(s.Message, followerRotationSettledWaitMarker) {
		t.Fatalf("message = %q, want the sidecar's rotation taken as proof", s.Message)
	}
}
