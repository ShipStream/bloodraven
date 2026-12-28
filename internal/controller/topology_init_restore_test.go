package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/shipstream/bloodraven/internal/mysql"
)

func dnsCalls(d *mockDNS) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

// TestDNS_WithheldUntilInitRestoreSucceeds: while an initFromBackup
// restore has not succeeded the writable seed is the active site, but the
// group hostname must not point at it, through the poll-driven reconcile
// or a promotion-time write. The first poll after the restore succeeds
// publishes it, even with an updater that cannot read the record back.
func TestDNS_WithheldUntilInitRestoreSucceeds(t *testing.T) {
	ctx := context.Background()
	seed := &mockMySQL{readOnly: false}
	peer := &mockMySQL{readOnly: true}
	tm, _, dns := newTestTopologyManager(seed, peer)
	tm.SetAutoBootstrapSuppressed(true)
	tm.SetInitRestoreSeed("dc1")

	pollN(tm, 4)
	if err := tm.applyDNS(ctx, "dc1", "1.1.1.1"); err != nil {
		t.Fatalf("withheld applyDNS returned %v", err)
	}
	if got := tm.Status().ActiveSite; got != "dc1" {
		t.Fatalf("active site = %q, want the seed dc1", got)
	}
	if n := dnsCalls(dns); n != 0 {
		t.Fatalf("DNS written %d times while the restore was unfinished (last %q)", n, dns.getLastIP())
	}

	tm.SetAutoBootstrapSuppressed(false)
	if got := tm.initRestoreSeedSite(); got != "" {
		t.Fatalf("restore seed %q survived the restore", got)
	}
	pollN(tm, 1)
	if n, ip := dnsCalls(dns), dns.getLastIP(); n != 1 || ip != "1.1.1.1" {
		t.Fatalf("DNS after the restore succeeded: %d writes, last %q; want one write of the seed 1.1.1.1", n, ip)
	}
	pollN(tm, 2)
	if n := dnsCalls(dns); n != 1 {
		t.Fatalf("converged DNS rewritten: %d writes", n)
	}
}

// TestPrimaryReassert_InitRestoreSeed covers the seed of an unfinished
// initFromBackup restore that came back fenced (its mysqld or sidecar
// restarted, possibly while the operator was down) after part of the
// load landed: it holds user schemas, so the fresh-deploy seeding no
// longer applies, and its peers are the fresh servers they booted as, with
// first-boot transactions under their own server_uuid that the seed lacks.
func TestPrimaryReassert_InitRestoreSeed(t *testing.T) {
	no, yes := false, true
	const loaded = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-50"
	const peerSetup = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-3"
	for _, tc := range []struct {
		name        string
		suppressed  bool
		seed        string
		peerSchemas *bool
		peerRepl    *mysql.ReplicaStatus
		seedRepl    *mysql.ReplicaStatus
		want        bool
		wantDNS     int
	}{
		{name: "fenced seed with a partial load is lifted", suppressed: true, seed: "dc1", peerSchemas: &no, want: true},
		{name: "peer with user schemas needs a human", suppressed: true, seed: "dc1", peerSchemas: &yes},
		{name: "peer with replication history needs a human", suppressed: true, seed: "dc1", peerSchemas: &no, peerRepl: &mysql.ReplicaStatus{}},
		{name: "seed with replication configured is not the seed", suppressed: true, seed: "dc1", peerSchemas: &no, seedRepl: &mysql.ReplicaStatus{}},
		{name: "no recorded seed: observed site stays fenced", suppressed: true, peerSchemas: &no},
		// Nothing was cloned yet, and nothing can be without a writable
		// donor: the observed primary is lifted, and serves the group (#425).
		{name: "restore succeeded: observed primary beside a fresh peer", seed: "dc1", peerSchemas: &no, want: true, wantDNS: 1},
		{name: "restore succeeded: peer with user schemas needs a human", seed: "dc1", peerSchemas: &yes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: loaded, replicaStatusVal: tc.seedRepl}
			peer := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: peerSetup, hasUserSchemas: tc.peerSchemas, replicaStatusVal: tc.peerRepl}
			tm, _, dns := newTestTopologyManager(seed, peer)
			setWedgedTopology(tm, "")
			tm.mu.Lock()
			// What an operator restart rehydrates: observed, not named.
			tm.lastActiveSite, tm.lastActiveSiteNamed = "dc1", false
			tm.mu.Unlock()
			tm.SetAutoBootstrapSuppressed(tc.suppressed)
			tm.SetInitRestoreSeed(tc.seed)

			got := tm.checkPrimaryReassert(context.Background())
			ro, _ := seed.CheckReadOnly(context.Background())
			if got != tc.want || ro == tc.want {
				t.Fatalf("re-assert = %v, seed read-only = %v; want re-assert %v", got, ro, tc.want)
			}
			if pro, _ := peer.CheckReadOnly(context.Background()); !pro {
				t.Fatal("peer made writable")
			}
			if n := dnsCalls(dns); n != tc.wantDNS {
				t.Fatalf("re-assert published DNS %d times, want %d", n, tc.wantDNS)
			}
		})
	}
}

// TestPromotion_RefusedForNonSeedDuringInitRestore: nothing is cloned
// while an initFromBackup restore has not succeeded, so promoting a peer
// when the seed becomes unreachable would make an empty server the
// failover target the group serves once the restore succeeds.
func TestPromotion_RefusedForNonSeedDuringInitRestore(t *testing.T) {
	for _, tc := range []struct {
		name        string
		restore     bool
		wantPromote bool
	}{
		{name: "restore unfinished", restore: true},
		{name: "no restore (control)", wantPromote: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed := &mockMySQL{readOnly: false}
			peer := &mockMySQL{readOnly: true}
			tm, _, _ := newTestTopologyManager(seed, peer)
			if tc.restore {
				tm.SetAutoBootstrapSuppressed(true)
				tm.SetInitRestoreSeed("dc1")
			}
			pollN(tm, 2)
			seed.setError(errors.New("connection refused"))
			pollN(tm, 6)
			peer.mu.Lock()
			promoted := !peer.readOnly
			peer.mu.Unlock()
			if promoted != tc.wantPromote {
				t.Fatalf("peer promoted = %v, want %v", promoted, tc.wantPromote)
			}
			tm.mu.RLock()
			target := tm.lastFailoverTarget
			tm.mu.RUnlock()
			if !tc.wantPromote && target != "" {
				t.Fatalf("lastFailoverTarget = %q recorded during the restore", target)
			}
		})
	}
}

// The one promotion of an unfinished restore: its seed was fenced, and a peer
// does not answer. The promotion's STOP REPLICA and RESET REPLICA ALL end a
// replay channel on the seed, which costs the restore nothing: a replay ends
// itself on a server that turns read-only, so its Job failed before.
func TestPromotion_OfTheFencedInitRestoreSeed(t *testing.T) {
	seed, peer := &mockMySQL{readOnly: false}, &mockMySQL{readOnly: true}
	tm, _, _ := newTestTopologyManager(seed, peer)
	tm.SetAutoBootstrapSuppressed(true)
	tm.SetInitRestoreSeed("dc1")
	pollN(tm, 2)
	state := func() (readOnly, stopped, reset bool) {
		seed.mu.Lock()
		defer seed.mu.Unlock()
		return seed.readOnly, seed.stopReplicaCalls > 0, seed.resetReplicaCalls > 0
	}
	if _, stopped, reset := state(); stopped || reset {
		t.Fatal("the writable seed's channels were touched")
	}
	seed.mu.Lock()
	seed.readOnly, seed.superReadOnly = true, true
	seed.mu.Unlock()
	peer.setError(errors.New("connection refused"))
	pollN(tm, 6)
	if readOnly, stopped, reset := state(); readOnly || !stopped || !reset {
		t.Fatalf("read-only %v, STOP %v, RESET ALL %v; want the seed promoted", readOnly, stopped, reset)
	}
}

// The seed that wins a split brain is writable, so a replay on it runs. The
// loser is fenced, as often as it takes, and nothing else happens: a promotion
// would end that replay, and its record would keep the operator from choosing a
// seed again once the servers of a failed restore were replaced.
func TestSplitBrain_WonByTheInitRestoreSeedNeedsNoPromotion(t *testing.T) {
	for _, tc := range []struct {
		name       string
		restoring  bool
		fenceFails bool
		promoted   bool
	}{
		{"the seed wins", true, false, false},
		{"the seed wins, the first fences fail", true, true, false},
		{"no restore (control)", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			yes, no := true, false
			seed := &mockMySQL{gtidExecuted: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-9", hasUserSchemas: &yes, replayChannel: true}
			peer := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-3", hasUserSchemas: &no}
			tm, _, dns := newTestTopologyManagerWithBootstrap(seed, peer)
			tm.cfg.SitePriorities = []string{"dc1", "dc2"}
			if tc.restoring {
				tm.SetAutoBootstrapSuppressed(true)
				tm.SetInitRestoreSeed("dc1")
			} else {
				peer.hasUserSchemas = &yes // or it is cloned
			}
			pollN(tm, 2)
			set := func(m *mockMySQL, change func()) {
				m.mu.Lock()
				defer m.mu.Unlock()
				change()
			}
			set(peer, func() {
				peer.readOnly, peer.superReadOnly = false, false
				if tc.fenceFails {
					peer.superReadOnlyErr = errors.New("i/o timeout")
				}
			})
			if tc.fenceFails {
				pollN(tm, 6)
				set(peer, func() {
					if peer.readOnly || peer.superReadOnlyCalls < 2 {
						t.Fatalf("read-only %v after %d attempts at a fence that fails", peer.readOnly, peer.superReadOnlyCalls)
					}
				})
			}
			set(peer, func() { peer.superReadOnlyErr = nil })
			pollN(tm, 12)

			set(peer, func() {
				if !peer.readOnly || !tc.promoted && peer.stopReplicaCalls+peer.resetReplicaCalls != 0 {
					t.Fatalf("the loser: read-only %v, STOP %d, RESET ALL %d", peer.readOnly, peer.stopReplicaCalls, peer.resetReplicaCalls)
				}
			})
			set(seed, func() {
				if touched := seed.stopReplicaCalls+seed.resetReplicaCalls+seed.replayChannelRemovals != 0; seed.readOnly || touched != tc.promoted {
					t.Fatalf("the winner: read-only %v, channels touched %v, want %v", seed.readOnly, touched, tc.promoted)
				}
			})
			tm.mu.RLock()
			target := tm.lastFailoverTarget
			tm.mu.RUnlock()
			if (target != "") != tc.promoted {
				t.Fatalf("recorded failover to %q, want one: %v", target, tc.promoted)
			}
			if tc.promoted {
				return
			}
			if n := dnsCalls(dns); n != 0 || tm.Status().ActiveSite != "dc1" {
				t.Fatalf("%d DNS writes, active site %q", n, tm.Status().ActiveSite)
			}

			// The restore failed all the same, and its retry begins on new
			// data directories. Every server boots fenced.
			for _, m := range []*mockMySQL{seed, peer} {
				set(m, func() {
					m.readOnly, m.superReadOnly, m.replayChannel, m.gtidExecuted, m.hasUserSchemas = true, true, false, "", &no
				})
			}
			pollN(tm, 6)
			set(seed, func() {
				if seed.readOnly {
					t.Fatal("no seed was chosen for the retry")
				}
			})
			set(peer, func() {
				if !peer.readOnly {
					t.Fatal("two sites are writable after the wipe")
				}
			})
			if got := tm.initRestoreSeedSite(); got != "dc1" {
				t.Fatalf("seed = %q", got)
			}
		})
	}
}

// Neither the seed nor the loser holds data yet, so every other retry of the
// fence takes the group for a fresh deploy. Both fences of one poll fail; the
// next poll fences all the same.
func TestSplitBrain_TheEmptySeedsLoserIsFencedAtTheNextPoll(t *testing.T) {
	seed, peer := &mockMySQL{readOnly: true, superReadOnly: true}, &mockMySQL{readOnly: true, superReadOnly: true}
	tm, _, _ := newTestTopologyManagerWithBootstrap(seed, peer)
	tm.cfg.SitePriorities = []string{"dc1", "dc2"}
	tm.SetAutoBootstrapSuppressed(true)
	pollN(tm, 2)
	if got := tm.Status().ActiveSite; got != "dc1" || tm.initRestoreSeedSite() != "dc1" {
		t.Fatalf("active site %q, seed %q", got, tm.initRestoreSeedSite())
	}
	set := func(change func()) {
		peer.mu.Lock()
		defer peer.mu.Unlock()
		change()
	}
	before := 0
	set(func() {
		peer.readOnly, peer.superReadOnly, peer.superReadOnlyErr = false, false, errors.New("i/o timeout")
		before = peer.superReadOnlyCalls
	})
	pollN(tm, 2) // a site counts as writable from its second answer on
	set(func() {
		if calls := peer.superReadOnlyCalls - before; calls != 2 {
			t.Fatalf("%d fences in the poll that saw both sites writable, want both to fail", calls)
		}
		peer.superReadOnlyErr = nil
	})
	tm.mu.RLock()
	held := tm.splitBrainHeld
	tm.mu.RUnlock()
	if held != "" {
		t.Fatalf("%q is still remembered as a winner to promote", held)
	}
	pollN(tm, 1)
	set(func() {
		if !peer.readOnly {
			t.Fatal("the next poll did not fence the loser")
		}
	})
	pollN(tm, 2)
	if got := tm.Status().ActiveSite; got != "dc1" || tm.crossSiteRetryReady(true) {
		t.Fatalf("active site %q, retry still armed %v", got, tm.crossSiteRetryReady(true))
	}
}

// TestPromotion_RefusedBeforeTheInitRestoreSeedIsPublished: in a group
// created with initFromBackup the pods of the sites do not start together.
// A site that answers read-only while the others have not answered yet is
// not promoted: the seed step publishes the first writable site once every
// site answers. Promoting it recorded a failover, which ends the seed step
// for good, and the group never got a writable site (found by the
// end-to-end run of the move off v1.6.0, #243).
func TestPromotion_RefusedBeforeTheInitRestoreSeedIsPublished(t *testing.T) {
	for _, tc := range []struct {
		name        string
		restore     bool
		wantPromote bool
	}{
		{name: "restore unfinished, no seed yet", restore: true},
		{name: "no restore (control)", wantPromote: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// dc1, the default seed, has not answered yet; dc2 has.
			slow := &mockMySQL{readOnly: true, err: errors.New("connection refused")}
			early := &mockMySQL{readOnly: true}
			tm, _, _ := newTestTopologyManager(slow, early)
			if tc.restore {
				tm.SetAutoBootstrapSuppressed(true)
			}
			pollN(tm, 8)
			early.mu.Lock()
			promoted := !early.readOnly
			early.mu.Unlock()
			if promoted != tc.wantPromote {
				t.Fatalf("the site that answered first was promoted = %v, want %v", promoted, tc.wantPromote)
			}
			tm.mu.RLock()
			target := tm.lastFailoverTarget
			tm.mu.RUnlock()
			if !tc.wantPromote && target != "" {
				t.Fatalf("lastFailoverTarget = %q recorded before the seed was published: the seed step never runs again", target)
			}
		})
	}
}
