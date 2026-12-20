package controller

import (
	"errors"
	"testing"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// #364 review: status.sites[].lastProbeAnswer publishes a writable answer
// before the recoveryThreshold debounce publishes the state, keeps the
// last answer while the site is unreachable, and the poll that sees a new
// answer writes status even without a state transition.
func TestPoll_PublishesLastProbeAnswerBeforeTheDebounce(t *testing.T) {
	site0 := &mockMySQL{readOnly: false}
	site1 := &mockMySQL{readOnly: true}
	tm, _, _ := newTestTopologyManager(site0, site1)
	var last *TopologySnapshot
	calls := 0
	tm.StatusCallback = func(snap TopologySnapshot) { calls++; last = &snap }
	steady := func() {
		t.Helper()
		for i := 0; i < 40; i++ {
			before := calls
			pollN(tm, 1)
			if calls == before {
				return
			}
		}
		t.Fatal("topology never reached a steady state")
	}
	answer := func(site string) v1beta1.SiteProbeAnswer {
		t.Helper()
		for _, s := range last.Sites {
			if s.Name == site {
				return s.LastProbeAnswer
			}
		}
		t.Fatalf("no site %s in the snapshot", site)
		return ""
	}
	steady()
	if answer("dc1") != v1beta1.SiteProbeAnswerWritable || answer("dc2") != v1beta1.SiteProbeAnswerReadOnly {
		t.Fatalf("answers dc1=%q dc2=%q, want Writable and ReadOnly", answer("dc1"), answer("dc2"))
	}

	// dc2 answers writable: the debounce keeps its state for this poll,
	// but status is written with the answer.
	site1.setReadOnly(false)
	before := calls
	pollN(tm, 1)
	if tm.sites[1].state != state.StateReadOnly {
		t.Fatalf("dc2 state = %s after one writable answer, want ReadOnly (debounced)", tm.sites[1].state)
	}
	if calls == before || answer("dc2") != v1beta1.SiteProbeAnswerWritable {
		t.Fatalf("after dc2's writable answer: %d new status writes, lastProbeAnswer %q; want a write with Writable", calls-before, answer("dc2"))
	}

	// It answers read-only again, then stops answering: Unreachable keeps
	// the read-only answer.
	site1.setReadOnly(true)
	pollN(tm, 1)
	site1.setError(errors.New("connection refused"))
	pollN(tm, 4)
	if tm.sites[1].state != state.StateUnreachable {
		t.Fatalf("dc2 state = %s, want Unreachable", tm.sites[1].state)
	}
	if answer("dc2") != v1beta1.SiteProbeAnswerReadOnly {
		t.Fatalf("unreachable dc2 lastProbeAnswer = %q, want its last answer ReadOnly", answer("dc2"))
	}
}

// A manager that has had no answer from a site keeps the answer status
// already holds; a manager that has one writes it.
func TestMergeTopologySnapshotStatus_KeepsStoredProbeAnswer(t *testing.T) {
	st := v1beta1.MysqlFailoverGroupStatus{Sites: []v1beta1.SiteStatus{
		{Name: "dc1", LastProbeAnswer: v1beta1.SiteProbeAnswerWritable},
		{Name: "dc2", LastProbeAnswer: v1beta1.SiteProbeAnswerReadOnly},
	}}
	snap := TopologySnapshot{ActiveSite: "dc1", Sites: []SiteSnapshot{
		{Name: "dc1", State: state.StateWritable, LastProbeAnswer: v1beta1.SiteProbeAnswerReadOnly},
		{Name: "dc2", State: state.StateUnreachable},
	}}
	MergeTopologySnapshotStatus(&st, snap)
	if st.Sites[0].LastProbeAnswer != v1beta1.SiteProbeAnswerReadOnly || st.Sites[1].LastProbeAnswer != v1beta1.SiteProbeAnswerReadOnly {
		t.Fatalf("answers = %q, %q; want the new ReadOnly for dc1 and the stored ReadOnly for dc2", st.Sites[0].LastProbeAnswer, st.Sites[1].LastProbeAnswer)
	}
}

// status.sites[].replicationError carries the replica status error, cut
// to the CRD bound at a rune boundary.
func TestSiteStatusFromSnapshot_ReplicationError(t *testing.T) {
	long := "é"
	for len(long) < 600 {
		long += "é"
	}
	for _, tc := range []struct {
		in, want string
	}{
		{"", ""},
		{"Error 1062 executing row event", "Error 1062 executing row event"},
		{long, long[:512]},
	} {
		got := siteStatusFromSnapshot(SiteSnapshot{Name: "dc2", State: state.StateReadOnly, Replication: &mysql.ReplicaStatus{LastError: tc.in}}, 300).ReplicationError
		if got != tc.want || len(got) > maxReplicationErrorBytes {
			t.Errorf("replicationError for %d bytes = %d bytes, want %d", len(tc.in), len(got), len(tc.want))
		}
	}
	if got := siteStatusFromSnapshot(SiteSnapshot{Name: "dc1", State: state.StateWritable}, 300).ReplicationError; got != "" {
		t.Errorf("a site without replica status reports %q", got)
	}
}
