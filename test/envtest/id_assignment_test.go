//go:build envtest

package envtest

import (
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// spec.idAssignment at admission: Operator and Platform are admitted and
// kept, an unset field stays unset (no default is written, so an existing
// object reads back as it was stored), and any other value is refused.
func TestEnvtest_IDAssignment(t *testing.T) {
	ns := "envtest-id-assignment"
	ensureNamespace(t, ns)

	fg := newTestFG(ns)
	fg.Name = "unset"
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatalf("unset: %v", err)
	}
	var got v1beta1.MysqlFailoverGroup
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(fg), &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.IDAssignment != "" {
		t.Errorf("an unset idAssignment reads back as %q; a default would change what existing objects store", got.Spec.IDAssignment)
	}

	for _, mode := range []v1beta1.IDAssignment{v1beta1.IDAssignmentOperator, v1beta1.IDAssignmentPlatform} {
		fg := newTestFG(ns)
		fg.Name = "mode-" + map[v1beta1.IDAssignment]string{v1beta1.IDAssignmentOperator: "operator", v1beta1.IDAssignmentPlatform: "platform"}[mode]
		fg.Spec.IDAssignment = mode
		if err := k8sClient.Create(ctx, fg); err != nil {
			t.Fatalf("idAssignment=%s: %v", mode, err)
		}
		var got v1beta1.MysqlFailoverGroup
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(fg), &got); err != nil {
			t.Fatal(err)
		}
		if got.Spec.IDAssignment != mode {
			t.Errorf("idAssignment=%s reads back as %q", mode, got.Spec.IDAssignment)
		}
	}

	for i, bad := range []string{"platform", "OpenShift", "Random"} {
		fg := newTestFG(ns)
		fg.Name = "bad-" + string(rune('a'+i))
		u := enumsObject(t, fg, "MysqlFailoverGroup")
		enumsSet(t, u, bad, "spec", "idAssignment")
		wantRefused(t, "spec.idAssignment="+bad, k8sClient.Create(ctx, u), "idAssignment")
	}
}
