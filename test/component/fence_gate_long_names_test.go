package component

import (
	"context"
	"strings"
	"testing"
	"time"
)

// gpt-auth F2 / opus-auth F1: a group whose names are long enough that its
// pods' generated names reach 63 characters, the kubelet's hostname limit.
// The API server truncates a generated name's base to 58 characters, so
// such a pod's hostname is still its whole name: the operator names the
// primary's pod in its answers (activePod), and an unaccepted answer that
// names this pod renews its lease. A group-wide TokenReview fault with cold
// caches therefore fences no healthy primary; before, the answers named no
// pod for such a group, an unaccepted answer renewed nothing, and the
// primary self-fenced at its lease.
func TestFenceGateSidecars_LongNamedPrimaryKeepsItsLeaseThroughAnAuthFault(t *testing.T) {
	pod := func(site string) string {
		name := ("mysql-warehouse-management-production-tenants-" + site + "-7c9d8f6b5d-")[:58] + "x2p4q"
		if len(name) != 63 {
			t.Fatalf("pod name %q has %d characters, want 63", name, len(name))
		}
		return name
	}
	auth := &gateAuth{}
	g := newSidecarGateNamed(t, pod("dc1"), pod("dc2"), auth)
	ctx := context.Background()
	run := func(d time.Duration) {
		for i := 0; time.Duration(i)*time.Second < d; i++ {
			if i%5 == 4 {
				g.checkAll()
			}
			g.watchAll()
			g.clock.Advance(time.Second)
			if i%2 == 1 {
				g.tm.Poll(ctx)
			}
		}
	}
	run(10 * time.Second)
	if a := g.tm.SidecarActiveSite(nil); a.ActiveSite != "dc1" || a.ActivePod != pod("dc1") {
		t.Fatalf("settled answer names %q/%q, want dc1 on its 63-character pod %s", a.ActiveSite, a.ActivePod, pod("dc1"))
	}

	auth.setDown(true)
	run(3 * gateTiming.LeaseTimeout)
	if g.dc1.fm.IsFenced() || g.dc1.db.superReadOnlyNow() {
		t.Fatal("the healthy primary fenced itself during the authentication fault: its answers named no pod it could renew from")
	}
	if !g.dc2Granted() && g.dc1MySQL.isReadOnly() {
		t.Fatal("no writable site")
	}
	if g.dc2Granted() {
		t.Fatal("dc2 was promoted while dc1 stayed healthy")
	}

	auth.setDown(false)
	run(10 * time.Second)
	if g.dc1.fm.IsFenced() {
		t.Fatal("dc1 fenced after authentication returned")
	}
	if a := g.tm.SidecarActiveSite(nil); !strings.HasPrefix(a.ActivePod, "mysql-warehouse") {
		t.Fatalf("answer names pod %q after recovery", a.ActivePod)
	}
}

func (m *fakeMySQLD) superReadOnlyNow() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.superReadOnly
}
