//go:build envtest

package envtest

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// status.encryptionAtRest.sites[].rotationBaseline (issue #393) is stored
// and read back by the API server as the reconciler writes it: set when a
// rotation is admitted, kept through Escrowed, removed at Sealed. It runs
// on the current Kubernetes and on the 1.31 floor, where status writes are
// validated without ratcheting.
func TestRotationBaselineRoundTrips(t *testing.T) {
	ns := createNamespace(t, "enc-rotation")
	fg := newEncryptionFG(ns, "rotation")
	fg.Spec.EncryptionAtRest = &v1beta1.EncryptionAtRestSpec{Enabled: true}
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatalf("create: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: "rotation"}
	keys := []string{
		"INNODBKey-3e11fa47-71ca-11e1-9e33-c80aa9429562-1",
		"INNODBKey-3e11fa47-71ca-11e1-9e33-c80aa9429562-2",
	}
	now := metav1.Now()
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{{
		Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonRotation, UnsealTime: &now,
		KeyringSecret: "mysql-rotation-dc2-keyring-v4", KeyringVersion: 4,
		RotationBaseline: &v1beta1.KeyringRotationBaseline{EscrowSecret: "mysql-rotation-dc2-keyring-v4", InnoDBKeys: keys,
			ServerUUID: "3e11fa47-71ca-11e1-9e33-c80aa9429562"},
	}}}
	if err := k8sClient.Status().Update(ctx, fg); err != nil {
		t.Fatalf("status update with a rotation baseline: %v", err)
	}
	var got v1beta1.MysqlFailoverGroup
	if err := k8sClient.Get(ctx, key, &got); err != nil {
		t.Fatal(err)
	}
	b := got.Status.EncryptionAtRest.SiteEncryptionStatusByName("dc2").RotationBaseline
	if b == nil || b.EscrowSecret != "mysql-rotation-dc2-keyring-v4" || !slices.Equal(b.InnoDBKeys, keys) ||
		b.ServerUUID != "3e11fa47-71ca-11e1-9e33-c80aa9429562" {
		t.Fatalf("baseline read back = %+v", b)
	}
	if !got.SiteKeyringRotationBlocksPromotion("dc2") {
		t.Fatal("a rotating site read back is not promotion-blocked")
	}

	// Escrowed keeps it; Sealed removes it.
	got.Status.EncryptionAtRest.Sites[0].Phase = v1beta1.KeyringPhaseEscrowed
	if err := k8sClient.Status().Update(ctx, &got); err != nil {
		t.Fatalf("Escrowed: %v", err)
	}
	if err := k8sClient.Get(ctx, key, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.EncryptionAtRest.Sites[0].RotationBaseline == nil {
		t.Fatal("the baseline was lost at Escrowed")
	}
	s := &got.Status.EncryptionAtRest.Sites[0]
	s.Phase, s.UnsealReason, s.UnsealTime, s.RotationBaseline = v1beta1.KeyringPhaseSealed, "", nil, nil
	if err := k8sClient.Status().Update(ctx, &got); err != nil {
		t.Fatalf("Sealed: %v", err)
	}
	if err := k8sClient.Get(ctx, key, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.EncryptionAtRest.Sites[0].RotationBaseline != nil {
		t.Fatal("the baseline outlived the seal")
	}

	// A baseline without its escrow, or with too many keys, is refused.
	bad := got.DeepCopy()
	bad.Status.EncryptionAtRest.Sites[0].RotationBaseline = &v1beta1.KeyringRotationBaseline{InnoDBKeys: keys}
	if err := k8sClient.Status().Update(ctx, bad); err == nil || !strings.Contains(err.Error(), "escrowSecret") {
		t.Fatalf("a baseline without escrowSecret: %v, want a rejection", err)
	}
	many := make([]string, 4097)
	for i := range many {
		many[i] = fmt.Sprintf("INNODBKey-3e11fa47-71ca-11e1-9e33-c80aa9429562-%d", i+1)
	}
	bad = got.DeepCopy()
	bad.Status.EncryptionAtRest.Sites[0].RotationBaseline = &v1beta1.KeyringRotationBaseline{EscrowSecret: "s", InnoDBKeys: many}
	if err := k8sClient.Status().Update(ctx, bad); err == nil {
		t.Fatal("a baseline of 4097 keys was accepted")
	}
	// The operator's bound (maxRotationBaselineKeys) is the schema's:
	// 4096 keys are stored.
	full := got.DeepCopy()
	full.Status.EncryptionAtRest.Sites[0].RotationBaseline = &v1beta1.KeyringRotationBaseline{EscrowSecret: "s", InnoDBKeys: many[:4096]}
	if err := k8sClient.Status().Update(ctx, full); err != nil {
		t.Fatalf("a baseline of 4096 keys was refused: %v", err)
	}
}
