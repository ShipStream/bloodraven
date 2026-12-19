package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// TestSpecHashUnchangedByKeyringTenantHardening pins ComputeSpecHash for a
// sealed encrypted site, a site unsealed for a rotation and a plaintext
// site to the values the release before #393/#398/#400 computed (commit
// 7092af85). The spec hash decides whether an operator upgrade rolls a
// site's pod (OrderedUpdate patches a Deployment only when it moves), so
// this is the proof that the release rolls no sealed site: the rotation
// bit stays in the hash (encryption.rotate) although the sidecar is no
// longer asked to rotate, and the new status field
// (sites[].rotationBaseline) is not an input.
//
// A failure means the change rolls every site of every group on upgrade.
// Update the pinned values only when that is the decision (see AGENTS.md
// on rolling the fleet), and say so in the release notes. The current
// values are those of deployment-pod-render-v11-restart-cost (a bounded
// preStop fence, the mysql startup probe, the sidecar's metrics port and a
// nil grace period rendered as 600), which ships with
// deployment-pod-render-v10-sidecar-aux-token-group-uid (each sidecar gets
// a projected ServiceAccount token for its reports to the operator, and
// each pod its group's UID label, which the hash covers as groupUID): a
// decision to roll every group once for both.
func TestSpecHashUnchangedByKeyringTenantHardening(t *testing.T) {
	pinned := map[string]string{
		"sealed":    "7db22e85834527fd",
		"rotating":  "a6e21f19a5f7a36a",
		"plaintext": "25e654ebd1942272",
	}
	for name, fg := range specHashPinGroups() {
		got := ComputeSpecHash(fg, fg.Spec.Sites[1], "", testPITRRender(fg))
		if got != pinned[name] {
			t.Errorf("%s site: ComputeSpecHash = %s, pinned %s: this change rolls every such site on upgrade", name, got, pinned[name])
		}
	}
}

// specHashPinGroups are the fixed groups of the spec hash pin, each judged
// on its second site (dc2).
func specHashPinGroups() map[string]*v1beta1.MysqlFailoverGroup {
	sealed := encTestFG()
	sealed.Status.ActiveSite = "dc1"
	sealed.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc1", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: "mysql-lion-dc1-keyring-v3", KeyringVersion: 3},
		{Name: "dc2", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: "mysql-lion-dc2-keyring-v4", KeyringVersion: 4},
	}}

	rotating := sealed.DeepCopy()
	since := metav1.Unix(1_765_000_000, 0)
	rotating.Status.EncryptionAtRest.Sites[1] = v1beta1.SiteEncryptionStatus{
		Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonRotation, UnsealTime: &since,
		KeyringSecret: "mysql-lion-dc2-keyring-v4", KeyringVersion: 4,
	}
	setSpecHashPinBaseline(rotating)

	plaintext := newTestFG()
	plaintext.Status.ActiveSite = "dc1"
	return map[string]*v1beta1.MysqlFailoverGroup{"sealed": sealed, "rotating": rotating, "plaintext": plaintext}
}

// setSpecHashPinBaseline gives the rotating site the baseline a rotation
// admitted by this release records: a status field, not a hash input.
func setSpecHashPinBaseline(fg *v1beta1.MysqlFailoverGroup) {
	fg.Status.EncryptionAtRest.Sites[1].RotationBaseline = &v1beta1.KeyringRotationBaseline{
		EscrowSecret: "mysql-lion-dc2-keyring-v4",
		InnoDBKeys:   []string{"INNODBKey-3e11fa47-71ca-11e1-9e33-c80aa9429562-1"},
	}
}
