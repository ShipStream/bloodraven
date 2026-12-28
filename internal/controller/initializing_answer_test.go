package controller

import (
	"errors"
	"testing"

	"github.com/shipstream/bloodraven/internal/state"
)

// The operator marks its /active-site answers as initializing until it has
// classified every primary candidate once (#419), and never an answer that
// names a site or demotes one.
func TestActiveSiteAnswer_InitializingUntilClassified(t *testing.T) {
	dc1, dc2 := &mockMySQL{}, &mockMySQL{readOnly: true}
	tm, _, _ := newTestTopologyManager(dc1, dc2)
	if a := tm.SidecarActiveSite(nil); !a.Initializing || a.ActiveSite != "" {
		t.Fatalf("before the first poll: %+v, want initializing", a)
	}
	pollN(tm, 1)
	if a := tm.SidecarActiveSite(nil); !a.Initializing {
		t.Fatalf("one poll classifies nothing: %+v, want initializing", a)
	}
	tm.publishDemotion([]string{"dc1"}, "dc2")
	if a := tm.SidecarActiveSite(nil); a.Initializing || len(a.Demotes) != 1 {
		t.Fatalf("%+v: an answer that demotes a site is initializing", a)
	}
	tm.withdrawDemotion("dc1", "test")
	pollN(tm, 2)
	if a := tm.SidecarActiveSite(nil); a.Initializing || a.ActiveSite != "dc1" {
		t.Fatalf("after classification: %+v, want dc1 active and not initializing", a)
	}

	// A group without a writable site is classified all the same.
	ro1, ro2 := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "u:1-3"}, &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "u:1-4"}
	tm, _, _ = newTestTopologyManager(ro1, ro2)
	pollN(tm, 3)
	if a := tm.SidecarActiveSite(nil); a.Initializing {
		t.Fatalf("no writable site: %+v, want not initializing", a)
	}

	// A site that alternates between answers and errors is never
	// classified, and does not keep the group initializing.
	// One read-only answer would classify it: it alternates with writable ones.
	flap, other := &mockMySQL{}, &mockMySQL{readOnly: true}
	tm, _, _ = newTestTopologyManager(flap, other)
	budget := tm.cfg.FailureThreshold + tm.cfg.RecoveryThreshold
	for i := range budget {
		if a := tm.SidecarActiveSite(nil); !a.Initializing {
			t.Fatalf("a flapping site after %d probes: %+v, want initializing", i, a)
		}
		if i%2 == 0 {
			flap.setError(errors.New("connection refused"))
		} else {
			flap.setError(nil)
		}
		pollN(tm, 1)
	}
	if tm.sites[0].state != state.StateUnknown {
		t.Fatalf("the flapping site was classified %s; the test no longer exercises it", tm.sites[0].state)
	}
	if a := tm.SidecarActiveSite(nil); a.Initializing {
		t.Fatalf("a flapping site past its probe budget: %+v, want not initializing", a)
	}
}

// The answers are served while the poll loop runs (for the race detector).
func TestActiveSiteAnswer_ConcurrentWithThePoll(t *testing.T) {
	tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			tm.SidecarActiveSite(nil)
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	pollN(tm, 20)
	close(stop)
	<-done
}
