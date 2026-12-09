package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func keepTestBackup(policy v1beta1.BackupRetentionPolicy, cond *metav1.Condition) *v1beta1.MysqlBackup {
	b := &v1beta1.MysqlBackup{
		ObjectMeta: metav1.ObjectMeta{Name: "orders-nightly-abcde", Namespace: "orders", Generation: 2},
		Spec: v1beta1.MysqlBackupSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "orders"},
			ProfileName:      "nightly",
			RetentionPolicy:  policy,
		},
		Status: v1beta1.MysqlBackupStatus{Phase: v1beta1.BackupPhaseSucceeded},
	}
	if cond != nil {
		b.Status.Conditions = []metav1.Condition{*cond}
	}
	return b
}

// TestSetBackupRetentionPolicy: keep-backup sets Keep; --release sets
// Profile, and refuses without --yes unless KeptPastRetention says the
// profile's retention keeps the backup anyway, because a release of a
// backup outside the retention deletes it within seconds.
func TestSetBackupRetentionPolicy(t *testing.T) {
	outside := &metav1.Condition{Type: v1beta1.ConditionKeptPastRetention, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonRetentionPolicyKeep, ObservedGeneration: 2}
	within := &metav1.Condition{Type: v1beta1.ConditionKeptPastRetention, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonWithinRetention, ObservedGeneration: 2}
	staleWithin := within.DeepCopy()
	staleWithin.ObservedGeneration = 1
	for _, tc := range []struct {
		name    string
		backup  *v1beta1.MysqlBackup
		release bool
		yes     bool
		want    v1beta1.BackupRetentionPolicy
		errText string
		outText string
	}{
		{name: "keep", backup: keepTestBackup("", nil), want: v1beta1.BackupRetentionPolicyKeep, outText: "Set retentionPolicy Keep"},
		{name: "keep twice", backup: keepTestBackup(v1beta1.BackupRetentionPolicyKeep, nil), want: v1beta1.BackupRetentionPolicyKeep, outText: "already has retentionPolicy Keep"},
		{name: "release inside the retention", backup: keepTestBackup(v1beta1.BackupRetentionPolicyKeep, within), release: true, want: v1beta1.BackupRetentionPolicyProfile},
		{name: "release outside the retention", backup: keepTestBackup(v1beta1.BackupRetentionPolicyKeep, outside), release: true,
			want: v1beta1.BackupRetentionPolicyKeep, errText: "is outside its profile's retention"},
		{name: "release with no condition yet", backup: keepTestBackup(v1beta1.BackupRetentionPolicyKeep, nil), release: true,
			want: v1beta1.BackupRetentionPolicyKeep, errText: "has no current KeptPastRetention condition"},
		{name: "release with a condition of an older generation", backup: keepTestBackup(v1beta1.BackupRetentionPolicyKeep, staleWithin), release: true,
			want: v1beta1.BackupRetentionPolicyKeep, errText: "has no current KeptPastRetention condition"},
		{name: "release confirmed", backup: keepTestBackup(v1beta1.BackupRetentionPolicyKeep, outside), release: true, yes: true, want: v1beta1.BackupRetentionPolicyProfile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := k8sruntime.NewScheme()
			if err := v1beta1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(tc.backup).Build()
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
			if err := cl.Get(context.Background(), client.ObjectKeyFromObject(tc.backup), &got); err != nil {
				t.Fatal(err)
			}
			if got.Spec.RetentionPolicy != tc.want && !(tc.want == v1beta1.BackupRetentionPolicyProfile && got.Spec.RetentionPolicy == "") {
				t.Errorf("retentionPolicy = %q, want %q", got.Spec.RetentionPolicy, tc.want)
			}
		})
	}
}
