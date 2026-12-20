package controller

import (
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// TestArbitrationIndexEquivalence pins that the index-backed arbitration
// reaches exactly the verdicts the List-based arbitration of 7fda38a6
// reached (mysqldatabase_arbitration_ref_test.go): the owner check, the
// users[] claim guard, the drop guard every retirement shares, and the
// delete path's scope, including their messages and events.
//
// The reference walked the namespace in cache order, so where it reports
// "the first sibling that claims X" the sibling it names depended on that
// order. It is given the rank order here, the order the lookups use; the
// test separately checks that the reference's decision (not its message) is
// the same under a shuffled order, which is what makes the deterministic
// order a refinement rather than a change.
//
// Worlds are seeded and small, with pools chosen to collide often. Every CR
// of every world is judged as self, with several owner usernames.
//
// Most worlds run against an in-memory reader that serves the production
// index extractors (fast under -race); a slice of them runs against the
// controller-runtime fake client, whose field-selector handling is what the
// unit and component tests use.
func TestArbitrationIndexEquivalence(t *testing.T) {
	rng := rand.New(rand.NewPCG(175, 390))
	mem := runArbitrationEquivalence(t, rng, 300, func(world []*v1beta1.MysqlDatabase) client.Client {
		return newArbMemClient(rng, world)
	})
	fakeCases := runArbitrationEquivalence(t, rng, 20, arbClient)
	if mem < 20000 {
		t.Fatalf("only %d cases ran; the generator is too narrow to mean anything", mem)
	}
	t.Logf("%d cases on the in-memory reader, %d on the fake client", mem, fakeCases)
}

func runArbitrationEquivalence(t *testing.T, rng *rand.Rand, worlds int, newClient func([]*v1beta1.MysqlDatabase) client.Client) int {
	t.Helper()
	ctx := context.Background()
	cases := 0
	for w := range worlds {
		world := arbRandomWorld(rng)
		c := newClient(world)
		rec := record.NewFakeRecorder(1 << 12)
		r := &MysqlDatabaseReconciler{Client: c, Scheme: testScheme(), Recorder: rec}
		for _, self := range world {
			if self.Namespace != arbNamespace {
				continue
			}
			var stored v1beta1.MysqlDatabase
			if err := c.Get(ctx, client.ObjectKeyFromObject(self), &stored); err != nil {
				t.Fatal(err)
			}
			list := arbRankSorted(world, arbNamespace)
			shuffled := list.DeepCopy()
			rng.Shuffle(len(shuffled.Items), func(i, j int) { shuffled.Items[i], shuffled.Items[j] = shuffled.Items[j], shuffled.Items[i] })
			where := func() string { return fmt.Sprintf("world %d, self %s\nworld: %s", w, self.Name, arbDescribe(world)) }

			for _, ownerUser := range arbUsernames {
				cases++
				got, gotErr := r.ownershipConflict(ctx, &stored, ownerUser)
				want, wantErr := refOwnershipConflict(shuffled, arbSecretUser(ctx, c), &stored, ownerUser)
				if fmt.Sprint(gotErr) != fmt.Sprint(wantErr) || got != want {
					t.Fatalf("ownershipConflict(owner %q) = %+v, %v; reference = %+v, %v\n%s", ownerUser, got, gotErr, want, wantErr, where())
				}
			}

			for range 3 {
				cases++
				users := arbUsersFor(rng, &stored)
				got, err := r.usersClaimConflict(ctx, &stored, users)
				if err != nil {
					t.Fatalf("usersClaimConflict: %v\n%s", err, where())
				}
				wantMsg, wantContested := refUsersClaimGuard(list, &stored, users)
				if got.failMessage != wantMsg || got.contested != wantContested {
					t.Fatalf("usersClaimConflict(%s) = %+v; reference = %q, contested %v\n%s", arbDescribeUsers(users), got, wantMsg, wantContested, where())
				}
				shufMsg, shufContested := refUsersClaimGuard(shuffled, &stored, users)
				if (shufMsg == "") != (wantMsg == "") || shufContested != wantContested {
					t.Fatalf("the reference users[] guard depends on list order: %q/%v vs %q/%v\n%s", shufMsg, shufContested, wantMsg, wantContested, where())
				}
			}

			for _, name := range arbUsernames {
				cases++
				referrer, how, claimed, err := r.siblingPrincipalClaim(ctx, &stored, name)
				if err != nil {
					t.Fatalf("siblingPrincipalClaim: %v", err)
				}
				wantReferrer, wantHow, wantClaimed := refSiblingPrincipalClaimIn(list, stored.Name, stored.Spec.FailoverGroupRef.Name, name)
				if referrer != wantReferrer || how != wantHow || claimed != wantClaimed {
					t.Fatalf("siblingPrincipalClaim(%q) = %q %q %v; reference = %q %q %v\n%s", name, referrer, how, claimed, wantReferrer, wantHow, wantClaimed, where())
				}
				if _, _, shufClaimed := refSiblingPrincipalClaimIn(shuffled, stored.Name, stored.Spec.FailoverGroupRef.Name, name); shufClaimed != wantClaimed {
					t.Fatalf("the reference drop guard depends on list order\n%s", where())
				}
			}

			reserved := map[string]bool{arbPick(rng, arbUsernames): rng.IntN(2) == 0}
			cases++
			drainEventsInto(rec, nil)
			dropDB, dropOwners, err := r.deleteScope(ctx, &stored, reserved)
			if err != nil {
				t.Fatalf("deleteScope: %v", err)
			}
			var gotEvents []string
			drainEventsInto(rec, &gotEvents)
			wantDB, wantOwners, wantEvents := refDeleteScope(list, &stored, reserved)
			if dropDB != wantDB || !reflect.DeepEqual(dropOwners, wantOwners) || !reflect.DeepEqual(gotEvents, wantEvents) {
				t.Fatalf("deleteScope = %v %+v %q; reference = %v %+v %q\n%s", dropDB, dropOwners, gotEvents, wantDB, wantOwners, wantEvents, where())
			}
		}
	}
	return cases
}

// drainEventsInto empties a fake recorder, appending its events to out when
// out is non-nil.
func drainEventsInto(rec *record.FakeRecorder, out *[]string) {
	for {
		select {
		case e := <-rec.Events:
			if out != nil {
				*out = append(*out, e)
			}
		default:
			return
		}
	}
}

func arbDescribe(world []*v1beta1.MysqlDatabase) string {
	var b strings.Builder
	for _, m := range world {
		fmt.Fprintf(&b, "\n  %s/%s t=%s del=%v group=%s db=%s secret=%s grants=%v users=%d owner=%q pending=%q applied=%+v cond=%+v",
			m.Namespace, m.Name, m.CreationTimestamp.Format("15"), m.DeletionTimestamp != nil, m.Spec.FailoverGroupRef.Name,
			m.Spec.DatabaseName, m.Spec.Owner.SecretName, mdbGrantUsernames(m), len(m.Spec.Users),
			m.Status.OwnerUser, m.Status.PendingOwnerUser, m.Status.AppliedUsers, m.Status.Conditions)
	}
	return b.String()
}

func arbDescribeUsers(users []tenantUserInput) string {
	var parts []string
	for _, u := range users {
		parts = append(parts, u.entry.SecretName+"="+u.username)
	}
	return strings.Join(parts, ",")
}
