package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// N6 (V8, the untested half): a promotion whose own connection cannot read
// its pod back (the confirmation read fails once the clears landed) must
// not leave the target's stale writablePod named: recordPromotion replaces
// it by the pod the clears were sent to, which was read right before them.

// unreadablePromotedPod is a handoff candidate whose identity read fails
// once its server is writable: the promotion's confirmation read names no
// pod.
type unreadablePromotedPod struct {
	mysql.Checker
	replica *testutil.FakeReplica
}

func (u unreadablePromotedPod) PinSession(ctx context.Context) (mysql.Session, error) {
	sess, err := u.Checker.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return unreadablePromotedSession{Session: sess, replica: u.replica}, nil
}

type unreadablePromotedSession struct {
	mysql.Session
	replica *testutil.FakeReplica
}

func (s unreadablePromotedSession) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	if !s.replica.State().ReadOnly {
		return mysql.IdentityProbe{}, errors.New("connection reset by peer")
	}
	return s.Session.ProbeIdentity(ctx)
}

func TestHandoff_PromotionWithoutPodReadBackNamesThePodItCleared(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	tm.mu.Lock()
	tm.getSite("dc2").writablePod = "mysql-dc2-old" // dc2 was primary before, on its old pod
	tm.mu.Unlock()
	source, candidate := handoffServers()
	runTMHandoff(t, tm, uc, source, unreadablePromotedPod{Checker: candidate.Checker(), replica: candidate})
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
	tm.mu.RLock()
	pod := tm.getSite("dc2").writablePod
	tm.mu.RUnlock()
	if pod != "mysql-dc2-new" {
		t.Fatalf("writablePod of dc2 is %q, want the pod the clears were sent to", pod)
	}
	if a := askAs(tm, "dc2", "mysql-dc2-new"); a.ActiveSite != "dc2" || a.ActivePod != "mysql-dc2-new" {
		t.Fatalf("answer names %q/%q active, want dc2 on mysql-dc2-new", a.ActiveSite, a.ActivePod)
	}
	if got := writerSet(tm); got != "dc2:mysql-dc2-new" {
		t.Fatalf("the last primary's pods are %s, want the promoted one", got)
	}
}

// N6 (V11, the untested half): a handler that looked the manager up and
// passed the runner's Stopped() check before the replacement reaches the
// replaced manager's AnswerActiveSite after inheritFenceGate handed its
// gate over. It must answer nothing and record nothing.
func TestFenceGate_AnswerOnReplacedManagerAfterInheritance(t *testing.T) {
	prev, _, _, _ := newGateTopologyManager(t)
	next, _, _, _ := newGateTopologyManager(t)
	next.inheritFenceGate(prev)
	report := &sidecar.SidecarReport{Site: "dc2", Pod: "mysql-dc2-0", Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}}
	if a, ok := prev.AnswerActiveSite(report); ok {
		t.Fatalf("the replaced manager answered %+v after handing its fence gate over", a)
	}
	for name, tm := range map[string]*TopologyManager{"replaced": prev, "successor": next} {
		tm.fence.mu.Lock()
		_, recorded := tm.fence.pods["dc2"]["mysql-dc2-0"]
		tm.fence.mu.Unlock()
		if recorded {
			t.Errorf("the %s manager's gate recorded the report the replaced manager took", name)
		}
	}
	if _, ok := next.AnswerActiveSite(report); !ok {
		t.Fatal("the successor does not answer")
	}
}
