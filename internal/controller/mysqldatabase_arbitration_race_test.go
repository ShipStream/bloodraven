package controller

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// listHookClient runs hook after each List, with the field the List
// selected on, so a test can move the store between two of a reader's
// Lists the way the informer can.
type listHookClient struct {
	client.Client
	hook func(field string)
}

func (c *listHookClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	err := c.Client.List(ctx, list, opts...)
	lo := (&client.ListOptions{}).ApplyOptions(opts)
	field := ""
	if lo.FieldSelector != nil {
		if reqs := lo.FieldSelector.Requirements(); len(reqs) == 1 {
			field = reqs[0].Field
		}
	}
	if c.hook != nil {
		c.hook(field)
	}
	return err
}

// TestOwnershipConflictReadsOneViewOfTheGroup (V5): an older sibling A
// whose owner Secret resolves to B's owner name moves between "unrecorded"
// and "recorded" (its write-ahead stamp lands, or is withdrawn) while B is
// being arbitrated. B must get OwnerConflict whichever of its reads the
// move lands between: reading the recorded and the unrecorded classes from
// two Lists missed A when the stamp landed between them.
func TestOwnershipConflictReadsOneViewOfTheGroup(t *testing.T) {
	const shared = "acme_app" // mdbTestOwnerSecret's username
	older := func(recorded bool) *v1beta1.MysqlDatabase {
		return mdbTestCR(func(m *v1beta1.MysqlDatabase) {
			m.Name = "tenant-older"
			m.UID = "uid-older"
			m.CreationTimestamp = metav1.NewTime(time.Unix(1000, 0))
			m.Spec.DatabaseName = "older_db"
			m.Spec.Owner.SecretName = "older-owner"
			m.Status.Phase = v1beta1.MysqlDatabasePhaseApplying
			if recorded {
				m.Status.DatabaseCreated = true
				m.Status.OwnerUser = shared
			}
		})
	}
	olderSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "older-owner", Namespace: mdbTestNamespace},
		Data:       map[string][]byte{"username": []byte(shared), "password": []byte("pw0")},
	}
	self := mdbTestCR(func(m *v1beta1.MysqlDatabase) {
		m.UID = "uid-acme"
		m.CreationTimestamp = metav1.NewTime(time.Unix(2000, 0))
	})

	for _, tc := range []struct {
		name     string
		recorded bool   // A's state before B's reads
		after    string // the List field after which A moves; "" = the first List
	}{
		{"write-ahead lands after the recorded-name read", false, mdbGroupRecordedUsernameIndex},
		{"write-ahead lands after the first read", false, ""},
		{"withdrawal lands after the recorded-name read", true, mdbGroupRecordedUsernameIndex},
		{"withdrawal lands after the first read", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c, _ := newMdbReconciler(t, older(tc.recorded), olderSecret, self.DeepCopy(), mdbTestOwnerSecret(), mdbTestGroup())
			moved := false
			r.Client = &listHookClient{Client: c, hook: func(field string) {
				if moved || (tc.after != "" && field != tc.after) {
					return
				}
				moved = true
				var a v1beta1.MysqlDatabase
				if err := c.Get(context.Background(), client.ObjectKey{Namespace: mdbTestNamespace, Name: "tenant-older"}, &a); err != nil {
					t.Fatal(err)
				}
				if tc.recorded {
					a.Status.OwnerUser = "" // withdrawUnexecuted
				} else {
					a.Status.DatabaseCreated, a.Status.OwnerUser = true, shared // the write-ahead stamp
				}
				if err := c.Status().Update(context.Background(), &a); err != nil {
					t.Fatal(err)
				}
			}}
			var b v1beta1.MysqlDatabase
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(self), &b); err != nil {
				t.Fatal(err)
			}
			v, err := r.ownershipConflict(context.Background(), &b, shared)
			if err != nil {
				t.Fatal(err)
			}
			if v.failReason != v1beta1.ReasonOwnerConflict {
				t.Fatalf("verdict %+v (A moved: %v), want OwnerConflict", v, moved)
			}
		})
	}
}
