//go:build tenantbench

package controller

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// TestBenchObserverJudgesTheFinalState (V12, round 2): a unit test of the
// benchmark's observer (no cluster, runs in milliseconds under
// `-tags tenantbench`, while the benchmark itself needs BENCH settings). A
// tenant that completed (Ready with the target receipt) and later lost its
// receipt while staying Ready ends the window incorrect: completion is
// historical, correctness at the close is not.
func TestBenchObserverJudgesTheFinalState(t *testing.T) {
	obs := benchNewObserver()
	mk := func(epoch string) *v1beta1.MysqlDatabase {
		m := &v1beta1.MysqlDatabase{ObjectMeta: metav1.ObjectMeta{Name: "t", UID: types.UID("t"), Generation: 1}}
		m.Status.Phase = v1beta1.MysqlDatabasePhaseReady
		m.Status.ObservedGeneration = 1
		m.Status.VerifiedEpoch = epoch
		m.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue}}
		return m
	}
	obs.benchObserve(mk("e1"))
	obs.start(time.Now(), []string{"t"}, func(m *v1beta1.MysqlDatabase) bool {
		return benchIsReady(m) && m.Status.VerifiedEpoch == "e2"
	}, nil)
	obs.benchObserve(mk("e2"))
	if obs.completed() != 1 || obs.expectedRelapsed() != 0 {
		t.Fatalf("completed %d relapsed %d, want 1 and 0", obs.completed(), obs.expectedRelapsed())
	}
	obs.benchObserve(mk("")) // Ready, receipt lost
	if obs.completed() != 1 || obs.expectedRelapsed() != 1 {
		t.Fatalf("completed %d relapsed %d: a tenant that lost its receipt must end incorrect", obs.completed(), obs.expectedRelapsed())
	}
	// The close judges the state it closes on (round 3): the count is
	// taken under the same lock that ends the window.
	if st := obs.stop(time.Now()); st.RelapsedAtEnd != 1 {
		t.Fatalf("relapsedAtEnd %d, want 1", st.RelapsedAtEnd)
	}
}
