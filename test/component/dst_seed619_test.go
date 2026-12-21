package component

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// seed619Log records the operator's log lines in order and, at the lines
// that mark the grant and the start of dc1's recovery, how many fence
// writes dc1 had received.
type seed619Log struct {
	slog.Handler
	dc1 *mockMySQL

	mu sync.Mutex
	// fencesAtGrant / fencesAtRecovery: dc1's SetSuperReadOnly calls when
	// dc3's failover completed, and when dc1's recovery first started
	// after it (-1: not seen).
	fencesAtGrant    int
	fencesAtRecovery int
	// otherFences are the log lines of fence paths other than old-primary
	// recovery that named dc1 after dc3's grant.
	otherFences []string
}

func (l *seed619Log) Enabled(context.Context, slog.Level) bool { return true }

func (l *seed619Log) Handle(ctx context.Context, r slog.Record) error {
	attrs := map[string]string{}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.String()
		return true
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	granted := l.fencesAtGrant >= 0
	switch {
	case r.Message == "failover complete" && attrs["promotedSite"] == "dc3" && !granted:
		l.fencesAtGrant = l.dc1.callCount("SetSuperReadOnly")
	case r.Message == "initiating old primary recovery" && attrs["oldPrimary"] == "dc1" && granted && l.fencesAtRecovery < 0:
		l.fencesAtRecovery = l.dc1.callCount("SetSuperReadOnly")
	case granted && (attrs["site"] == "dc1" || attrs["fencedSite"] == "dc1" || attrs["oldPrimary"] == "dc1") &&
		(r.Message == "fencing returning old primary (split brain after failover)" ||
			r.Message == "split-brain auto-resolve: fencing non-preferred site per spec.splitBrainPolicy.sitePriorities" ||
			r.Message == "fenced old primary with super_read_only=ON"):
		l.otherFences = append(l.otherFences, r.Message)
	}
	if r.Level < slog.LevelWarn {
		return nil
	}
	return l.Handler.Handle(ctx, r)
}

// DST seed 619 (issue #394 item 5), pinned: a second emergency failover in
// a three-site group runs past a site that fenced itself during the first
// and is still recovering. dc1 was the primary; it was cut off from the
// operator, its sidecar fenced it, dc2 was promoted, and dc1 carries
// RecoveryInProgress. Then dc2 is cut off and fences itself too. Both are
// possible old primaries (dc1 is promotable and unreachable), so the
// operator demotes both and promotes dc3 once the gate has proven both
// (the lease bound, which dc3's sidecar vouches for); then both return.
// They stay cut off until the grant: a dc2 that returned first, fenced and
// GTID-complete, would be re-asserted as the last failover target instead,
// which is the better outcome and not this history.
//
// The DST reported FenceAfterPromote because old-primary recovery fenced
// dc1 after dc3's grant. That was its checker's artefact: dc1 was
// super_read_only on its own sidecar's fence when dc3 was granted, and
// nobody unfenced it. This pins the production behaviour the corrected
// checker accepts: dc1 is never unfenced (so it was super_read_only at
// dc3's grant), and the only fence writes dc1 receives after the grant are
// old-primary recovery's defensive fence and its rewire.
func TestDSTRegression_Seed619SecondFailoverOverSelfFencedRecoveringSite(t *testing.T) {
	// dc1: the self-fenced former primary, cut off from the operator.
	dc1 := &mockMySQL{readOnly: true, superReadOnly: true, err: errDown, gtidExecuted: "uuid1:1-10"}
	// dc2: the primary the first failover made.
	dc2 := &mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10,uuid2:1-5"}
	// dc3: a caught-up replica of dc2.
	dc3 := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10,uuid2:1-5"}

	logs := &seed619Log{
		Handler:          slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}),
		dc1:              dc1,
		fencesAtGrant:    -1,
		fencesAtRecovery: -1,
	}
	logger := slog.New(logs)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	sites := defaultTwoSiteConfig()
	sites = append(sites, controller.SiteTopologyConfig{
		Name: "dc3", Zone: "lion-dc3", LoadBalancerIP: "3.3.3.3", Role: state.SiteRolePrimaryCandidate,
		TaintSelector: taintSelector("dc3"), Host: "mysql-lion-dc3.default.svc.cluster.local",
	})
	cfg := controller.TopologyConfig{
		Name: "lion", Sites: sites, PollInterval: int64(2 * time.Second),
		FailureThreshold: 3, RecoveryThreshold: 2, FailoverCooldown: 0,
		// The gate is on, with the default timing of a three-site group.
		SidecarFence: sidecar.NewFenceTiming(20*time.Second, 5*time.Second, 2),
	}
	bootstrapCfg := controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "replpass"}
	tm := controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2, dc3},
		controller.NewFailoverControllerWithClock(logger, clk), nil, nil, bootstrapCfg,
		newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)
	tm.SetLastFailoverTarget("dc2")
	tm.SetRecoveryInProgress("dc1")
	// A process that has run for a while (a warm gate), as in the trial.
	tm.SetFenceGateCoverageForTest(clk.Now().Add(-time.Hour))

	// The sidecars: each asks /active-site every tick while it reaches the
	// operator, reports its pod fenced once it is, and echoes the token of
	// its own site's membership in a published demotion once it learned it
	// (as a fence confirmed after learning it).
	reachable := map[string]bool{"dc1": false, "dc2": true, "dc3": true}
	tokens := map[string]string{}
	mysqls := map[string]*mockMySQL{"dc1": dc1, "dc2": dc2, "dc3": dc3}
	askAll := func() {
		for _, site := range []string{"dc1", "dc2", "dc3"} {
			if !reachable[site] {
				continue
			}
			st := sidecar.FenceStateWritable
			if m := mysqls[site]; m.isSuperReadOnly() {
				st = sidecar.FenceStateFenced
			} else if m.isReadOnly() {
				st = sidecar.FenceStateReadOnly
			}
			report := &sidecar.SidecarReport{
				Site:           site,
				Protocol:       sidecar.FenceProtocol,
				ReachableForMs: time.Hour.Milliseconds(),
				Fence:          sidecar.FenceReport{State: st},
				Pod:            "mysql-lion-" + site + "-0",
			}
			if st == sidecar.FenceStateFenced {
				report.DemoteToken = tokens[site]
			}
			a := tm.SidecarActiveSite(report)
			if tok, member := a.DemotionOf(site); member {
				tokens[site] = tok
			}
		}
	}
	tick := func() {
		askAll()
		tm.ServeFenceWakeForSim(context.Background())
		clk.Advance(2 * time.Second)
		tm.Poll(context.Background())
	}

	for i := 0; i < 3; i++ {
		tick()
	}
	if got := tm.Status().ActiveSite; got != "dc2" {
		t.Fatalf("active site %q before the second fault, want dc2", got)
	}

	// dc2 is cut off from the operator; its sidecar fences it.
	dc2.setError(errDown)
	reachable["dc2"] = false
	for i := 0; i < 3; i++ {
		tick()
	}
	dc2.mu.Lock()
	dc2.readOnly, dc2.superReadOnly = true, true
	dc2.mu.Unlock()
	for i := 0; i < 2; i++ {
		tick()
	}
	if !dc3.isReadOnly() {
		t.Fatal("dc3 was granted writes while dc2 was cut off and its fence unproven")
	}

	// The operator promotes dc3 once dc1 and dc2 are proven fenced, while
	// both are still cut off.
	granted := -1
	for i := 0; i < 90 && granted < 0; i++ {
		tick()
		if !dc3.isReadOnly() {
			granted = i
		}
	}
	if granted < 0 {
		t.Fatalf("dc3 was not promoted within 180s of dc2's cut; active site %q", tm.Status().ActiveSite)
	}

	// Both return, fenced. The operator recovers them.
	dc1.setError(nil)
	dc2.setError(nil)
	reachable["dc1"], reachable["dc2"] = true, true
	for i := 0; i < 20; i++ {
		tick()
	}

	dc1.mu.Lock()
	unfenced := dc1.setSuperROFalseN + dc1.setReadOnlyFalseN
	dc1.mu.Unlock()
	if unfenced != 0 || !dc1.isSuperReadOnly() {
		t.Errorf("dc1 was unfenced (%d statements); it was not super_read_only throughout, and at dc3's grant", unfenced)
	}
	logs.mu.Lock()
	defer logs.mu.Unlock()
	if logs.fencesAtGrant < 0 {
		t.Fatal("dc3's failover never logged its completion")
	}
	if logs.fencesAtRecovery < 0 {
		t.Fatal("dc1's recovery never started after dc3's grant")
	}
	if logs.fencesAtRecovery != logs.fencesAtGrant {
		t.Errorf("dc1 got %d fence writes between dc3's grant and the start of its recovery", logs.fencesAtRecovery-logs.fencesAtGrant)
	}
	if len(logs.otherFences) != 0 {
		t.Errorf("dc1 was fenced after dc3's grant by paths other than old-primary recovery: %v", logs.otherFences)
	}
	if after := dc1.callCount("SetSuperReadOnly") - logs.fencesAtGrant; after == 0 {
		t.Error("old-primary recovery sent dc1 no defensive fence after dc3's grant")
	}
}
