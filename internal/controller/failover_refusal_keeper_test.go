package controller

import (
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/testutil"
)

// V19: two members were writable before the failover fenced them (a split
// brain); the candidate caught up with dc1 but not with dc3, so dc1 gets
// its writes back and dc3 stays fenced. dc3 was writable: the refusal and
// its Event must say so, and name dc1, never that dc3 "was read-only
// before the failover fenced it" (an operator could reclone the site that
// holds the missing transactions).
func TestRefusal_TwoWritableMembersEventNamesTheKeeper(t *testing.T) {
	dc1 := testutil.NewFakeReplica(testutil.FakeReplicaState{ExecutedGtidSet: catchUpFenced, Hostname: "mysql-dc1-a"})
	dc3 := testutil.NewFakeReplica(testutil.FakeReplicaState{ExecutedGtidSet: "8a94f357-aab4-11df-86ab-c80aa9429563:1-50", Hostname: "mysql-dc3-a"})
	cand := catchUpCandidate(catchUpFenced)
	opts := catchUpOpts()
	opts.CatchUp = 300 * time.Millisecond
	opts.OldPrimaries = []OldPrimary{{Site: "dc1", Checker: dc1.Checker()}, {Site: "dc3", Checker: dc3.Checker()}}

	_, err := runCatchUp(t, nil, cand.Checker(), opts)

	refusal := requireRefusal(t, err, OldPrimaryLeftFencedBesideAnother)
	if refusal.OldPrimarySite != "dc3" || refusal.Keeps != "dc1" {
		t.Fatalf("refusal names %q, keeps %q; want dc3 left fenced beside dc1", refusal.OldPrimarySite, refusal.Keeps)
	}
	if st := dc1.State(); st.ReadOnly {
		t.Fatal("dc1 did not get its writes back")
	}
	if st := dc3.State(); !st.SuperReadOnly {
		t.Fatal("dc3 was unfenced beside dc1")
	}
	if !refusal.KeepsReleased {
		t.Fatal("the refusal does not record dc1's release, which unfenced it")
	}
	txt := catchUpOldPrimaryOutcomeText(refusal.OldPrimary, refusal.Keeps, refusal.KeepsReleased)
	if strings.Contains(txt, "read-only") || !strings.Contains(txt, "dc1") || !strings.Contains(txt, "writable") {
		t.Fatalf("Event text %q, want it to say dc3 was writable and dc1 got its writes back", txt)
	}
}

// Sol-9: the keeper's release fails (its address reaches another server by
// then, so nothing is unfenced). The refusal must not say the keeper got
// its writes back: nobody did, and an operator who believes the Event could
// reclone the member that holds the missing transactions.
func TestRefusal_KeeperReleaseFailedEventDoesNotClaimItsWrites(t *testing.T) {
	dc1 := testutil.NewFakeReplica(testutil.FakeReplicaState{ExecutedGtidSet: catchUpFenced, Hostname: "mysql-dc1-a"})
	dc3 := testutil.NewFakeReplica(testutil.FakeReplicaState{ExecutedGtidSet: "8a94f357-aab4-11df-86ab-c80aa9429563:1-50", Hostname: "mysql-dc3-a"})
	cand := catchUpCandidate(catchUpFenced)
	// After the fences, dc1's address reaches a replacement pod: the
	// release of dc1 refuses to unfence another server.
	cand.OnPoll(func(int, *testutil.FakeReplicaState) {
		dc1.Mutate(func(s *testutil.FakeReplicaState) { s.Hostname = "mysql-dc1-b" })
	})
	opts := catchUpOpts()
	opts.CatchUp = 300 * time.Millisecond
	opts.OldPrimaries = []OldPrimary{{Site: "dc1", Checker: dc1.Checker()}, {Site: "dc3", Checker: dc3.Checker()}}

	_, err := runCatchUp(t, nil, cand.Checker(), opts)

	refusal := requireRefusal(t, err, OldPrimaryLeftFencedBesideAnother)
	if st := dc1.State(); !st.ReadOnly {
		t.Fatal("setup: dc1's release unfenced a server it did not fence")
	}
	if refusal.KeepsReleased {
		t.Fatal("the refusal records dc1's release as done; it unfenced nothing")
	}
	txt := catchUpOldPrimaryOutcomeText(refusal.OldPrimary, refusal.Keeps, refusal.KeepsReleased)
	if strings.Contains(txt, "got its writes back") {
		t.Fatalf("Event text %q claims dc1 got its writes back; its release failed", txt)
	}
}
