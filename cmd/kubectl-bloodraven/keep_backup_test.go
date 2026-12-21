package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func keepTestBackup(policy v1beta1.BackupRetentionPolicy, phase v1beta1.BackupPhase, cond *metav1.Condition) *v1beta1.MysqlBackup {
	b := &v1beta1.MysqlBackup{
		ObjectMeta: metav1.ObjectMeta{Name: "orders-nightly-abcde", Namespace: "orders", Generation: 2},
		Spec: v1beta1.MysqlBackupSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "orders"},
			ProfileName:      "nightly",
			RetentionPolicy:  policy,
		},
		Status: v1beta1.MysqlBackupStatus{Phase: phase},
	}
	if cond != nil {
		b.Status.Conditions = []metav1.Condition{*cond}
	}
	return b
}

// TestSetBackupRetentionPolicy: keep-backup sets Keep; --release of a
// finished backup always needs --yes, whatever KeptPastRetention says (it
// is only as fresh as the last retention pass, and is shown, not
// trusted); an unfinished backup is released without --yes. Every write
// asks for strict field validation.
func TestSetBackupRetentionPolicy(t *testing.T) {
	within := &metav1.Condition{Type: v1beta1.ConditionKeptPastRetention, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonWithinRetention,
		Message: "keeps this backup as well", ObservedGeneration: 2}
	outside := &metav1.Condition{Type: v1beta1.ConditionKeptPastRetention, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonRetentionPolicyKeep, ObservedGeneration: 2}
	keep, profile := v1beta1.BackupRetentionPolicyKeep, v1beta1.BackupRetentionPolicyProfile
	for _, tc := range []struct {
		name    string
		backup  *v1beta1.MysqlBackup
		release bool
		yes     bool
		want    v1beta1.BackupRetentionPolicy
		errText string
		outText string
	}{
		{name: "keep", backup: keepTestBackup("", v1beta1.BackupPhaseSucceeded, nil), want: keep, outText: "Set retentionPolicy Keep"},
		{name: "keep twice", backup: keepTestBackup(keep, v1beta1.BackupPhaseSucceeded, nil), want: keep, outText: "already has retentionPolicy Keep"},
		{name: "release judged within the retention still needs --yes", backup: keepTestBackup(keep, v1beta1.BackupPhaseSucceeded, within), release: true,
			want: keep, errText: "KeptPastRetention=False (WithinRetention"},
		{name: "release outside the retention needs --yes", backup: keepTestBackup(keep, v1beta1.BackupPhaseSucceeded, outside), release: true,
			want: keep, errText: "re-run with --yes"},
		{name: "release of a failed backup with no condition yet needs --yes", backup: keepTestBackup(keep, v1beta1.BackupPhaseFailed, nil), release: true,
			want: keep, errText: "No retention pass has judged it yet"},
		{name: "release confirmed", backup: keepTestBackup(keep, v1beta1.BackupPhaseSucceeded, outside), release: true, yes: true, want: profile,
			outText: "Set retentionPolicy Profile"},
		{name: "release of a running backup", backup: keepTestBackup(keep, v1beta1.BackupPhaseRunning, nil), release: true, want: profile,
			outText: "retention judges it when it finishes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := k8sruntime.NewScheme()
			if err := v1beta1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			base := fake.NewClientBuilder().WithScheme(scheme).WithObjects(tc.backup).Build()
			strict := 0
			cl := interceptor.NewClient(base, interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					po := &client.PatchOptions{}
					po.ApplyOptions(opts)
					if po.FieldValidation == metav1.FieldValidationStrict {
						strict++
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			})
			var out bytes.Buffer
			err := setBackupRetentionPolicy(context.Background(), cl, &out, "orders", tc.backup.Name, tc.release, tc.yes)
			if tc.errText != "" {
				if err == nil || !strings.Contains(err.Error(), tc.errText) {
					t.Fatalf("err = %v, want one containing %q", err, tc.errText)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(out.String(), tc.outText) {
				t.Errorf("output %q, want it to contain %q", out.String(), tc.outText)
			}
			var got v1beta1.MysqlBackup
			if err := base.Get(context.Background(), client.ObjectKeyFromObject(tc.backup), &got); err != nil {
				t.Fatal(err)
			}
			if got.Spec.RetentionPolicy != tc.want && !(tc.want == profile && got.Spec.RetentionPolicy == "") {
				t.Errorf("retentionPolicy = %q, want %q", got.Spec.RetentionPolicy, tc.want)
			}
			if strings.HasPrefix(out.String(), "Set retentionPolicy") && strict != 1 {
				t.Errorf("%d strict patches, want 1", strict)
			}
		})
	}
}

// TestSetBackupRetentionPolicyOnAPredatingCRD: a CRD without the field
// refuses the strict patch (envtest TestEnvtest_RetentionPolicyRefusedByAPredatingCRD
// pins the API server's answer); the plugin says to upgrade the CRDs.
func TestSetBackupRetentionPolicyOnAPredatingCRD(t *testing.T) {
	scheme := k8sruntime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	b := keepTestBackup("", v1beta1.BackupPhaseSucceeded, nil)
	cl := interceptor.NewClient(fake.NewClientBuilder().WithScheme(scheme).WithObjects(b).Build(), interceptor.Funcs{
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return apierrors.NewInvalid(schema.GroupKind{Group: "shipstream.io", Kind: "MysqlBackup"}, b.Name,
				field.ErrorList{field.Invalid(field.NewPath("patch"), "", `strict decoding error: unknown field "spec.retentionPolicy"`)})
		},
	})
	var out bytes.Buffer
	err := setBackupRetentionPolicy(context.Background(), cl, &out, "orders", b.Name, false, false)
	if err == nil || !strings.Contains(err.Error(), "CRD predates the field") {
		t.Fatalf("err = %v, want the CRD to be named", err)
	}
	if out.Len() != 0 {
		t.Errorf("reported %q although nothing was stored", out.String())
	}
}
