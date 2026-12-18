package controller

import (
	"context"
	"errors"
	"testing"
	"time"
)

// rxFixture is an eatFixture whose attempt to dc2 diverged: dc2 is
// read-only with a set that lost part of the watermark, dc1 (the recorded
// failover target) is read-only too, so the group has no writer.
func rxFixture(t *testing.T) (*eatFixture, *[]string) {
	t.Helper()
	f := newEatFixture(t)
	f.dc2.mu.Lock()
	f.dc2.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-4,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-2"
	f.dc2.mu.Unlock()
	f.tm.mu.Lock()
	f.tm.lastFailoverTarget = "dc1"
	f.tm.bootstrap = NewBootstrapController(testLogger())
	f.tm.bootstrapCfg.ReplUser = "repl"
	f.tm.mu.Unlock()
	var clones []string
	f.tm.SetRecloneRunnerForSim(func(donor, recipient string) bool {
		clones = append(clones, donor+"->"+recipient)
		// The launcher removes auto.cnf on the restart that installs a
		// clone: the recipient runs under a new server_uuid.
		f.dc2.mu.Lock()
		f.dc2.identity.ServerUUID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
		f.dc2.gtidExecuted = eatWatermark
		f.dc2.mu.Unlock()
		return true
	})
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != attemptUnresolved {
		t.Fatalf("setup: outcome %q, want unresolved (diverged)", got)
	}
	if f.tm.attemptHold() == "" {
		t.Fatal("setup: the diverged attempt holds nothing")
	}
	return f, &clones
}

// opus-verify F1 / integration F12, fix round 3 codex F4: an
// administrator's reclone of a diverged attempt's candidate runs past the
// attempt's hold, from the recorded failover target although no site is
// writable, through the production bootstrap (BootstrapReplica's donor
// check takes the read-only donor for this clone only), and the clone's
// new server_uuid supersedes the attempt. A poll during the clone's
// restart, which cannot reach the candidate, keeps the attempt
// supersedable (fix round 3, opus F3): no old primary is demoted for it.
func TestAttemptRecloneExit_AdminRecloneSupersedesDivergedAttempt(t *testing.T) {
	f, _ := rxFixture(t)
	f.tm.SetRecloneRunnerForSim(nil) // the production clone
	ctx := context.Background()
	f.tm.resolveEmergencyAttempts(ctx)
	restartPolled := false
	f.dc2.mu.Lock()
	f.dc2.onClone = func() {
		// The clone restarts the recipient: a poll's resolution cannot
		// reach it meanwhile.
		f.dc2.mu.Lock()
		f.dc2.pinErr = errors.New("connection refused")
		f.dc2.mu.Unlock()
		f.tm.resolveEmergencyAttempts(ctx)
		if got := f.tm.liveWriterAttempts(); len(got) != 0 {
			t.Errorf("during the clone's restart the attempt is a live writer again: %v", got)
		}
		restartPolled = true
		// The launcher removes auto.cnf on the restart that installs a
		// clone: the recipient runs under a new server_uuid.
		f.dc2.mu.Lock()
		f.dc2.pinErr = nil
		f.dc2.identity.ServerUUID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
		f.dc2.gtidExecuted = eatWatermark
		f.dc2.mu.Unlock()
	}
	f.dc2.mu.Unlock()
	if !f.tm.SetRecloneSiteFor("dc2", "") {
		t.Fatal("the request was not queued")
	}
	if !f.tm.recloneExitPending() {
		t.Fatal("the administrator's reclone of the candidate is not admitted past the hold")
	}
	if !f.tm.checkReclone(ctx) {
		t.Fatal("the reclone did not start")
	}
	f.tm.detachedWork.Wait()
	f.dc2.mu.Lock()
	clones, host := f.dc2.cloneCalls, f.dc2.clonePrimaryHost
	f.dc2.mu.Unlock()
	if clones != 1 || host != "mysql-dc1" {
		t.Fatalf("CLONE INSTANCE ran %d times from %q, want once from the read-only dc1 (bootstrap error: %v)", clones, host, f.tm.bootstrapErr)
	}
	if ro, _ := f.dc1.CheckReadOnly(ctx); !ro {
		t.Fatal("the donor was made writable")
	}
	if !restartPolled {
		t.Fatal("the clone's restart was not polled")
	}
	if got := f.resolve(t); got != AttemptSuperseded {
		t.Fatalf("outcome after the clone %q, want %q", got, AttemptSuperseded)
	}
	if hold := f.tm.attemptHold(); hold != "" {
		t.Fatalf("the group is still held after the attempt was superseded: %s", hold)
	}
}

// Every other clone still refuses a read-only donor: BootstrapReplica
// without the exit's authorization, or with an authorization that no
// longer holds.
func TestBootstrapReplica_ReadOnlyDonorOnlyWhenAuthorized(t *testing.T) {
	for _, tc := range []struct {
		name string
		auth func() bool
	}{
		{"no authorization", nil},
		{"the exit closed", func() bool { return false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			donor := &mockMySQL{readOnly: true, superReadOnly: true}
			replica := &mockMySQL{readOnly: true, superReadOnly: true}
			err := NewBootstrapController(testLogger()).BootstrapReplica(context.Background(), BootstrapOpts{
				Primary: donor, Replica: replica, PrimaryHost: "mysql-dc1", ReplicaSite: "dc2", ReplUser: "repl",
				ReadOnlyDonorAuthorized: tc.auth,
			})
			if err == nil || replica.cloneCalls != 0 {
				t.Fatalf("err %v, clones %d: a read-only donor was cloned from", err, replica.cloneCalls)
			}
		})
	}
}

// The exit admits only an administrator's request for the candidate of a
// supersedable attempt: a restore queue's or the operator's own request, a
// request for another site, and a request while the candidate is
// unreachable stay held.
func TestAttemptRecloneExit_OnlyTheAdministratorsRecloneOfTheCandidate(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, site, owner string
		unreachable       bool
	}{
		{name: "restore queue", site: "dc2", owner: "restore-token"},
		{name: "own transactions lost", site: "dc2", owner: recloneOwnerOwnLoss},
		{name: "another site", site: "dc1"},
		{name: "candidate unreachable", site: "dc2", unreachable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, clones := rxFixture(t)
			if tc.unreachable {
				f.dc2.mu.Lock()
				f.dc2.pinErr = errors.New("connection refused")
				f.dc2.mu.Unlock()
				if got := f.resolve(t); got != attemptUnresolved {
					t.Fatalf("outcome %q, want unresolved", got)
				}
			}
			f.tm.SetRecloneSiteFor(tc.site, tc.owner)
			if f.tm.recloneExitPending() {
				t.Fatal("the request is admitted past the attempt's hold")
			}
			f.tm.checkReclone(ctx)
			f.tm.mu.Lock()
			why := f.tm.bootstrapClaimRefusedForLocked(f.tm.recloneExitForLocked(tc.site, f.tm.recloneRequestSeq))
			f.tm.mu.Unlock()
			if len(*clones) != 0 || why == "" {
				t.Fatalf("clones %v, claim refusal %q: the hold admitted the clone", *clones, why)
			}
		})
	}
}

// A second attempt naming another candidate keeps the exit shut: the
// reclone of one candidate does not settle the other.
func TestAttemptRecloneExit_AnotherUnresolvedAttemptKeepsTheHold(t *testing.T) {
	f, clones := rxFixture(t)
	other := f.prepared()
	other.ID, other.AttemptAt = "attempt-2", other.AttemptAt.Add(-5*time.Second)
	other.Candidate = AttemptCandidate{Site: "dc1", Hostname: "mysql-dc1-a", ServerUUID: eatOtherUUID, BootTime: eatBoot, ConnID: 77}
	if err := f.store.WriteAttempt(context.Background(), AttemptStoreAnnotation, other); err != nil {
		t.Fatal(err)
	}
	if err := f.tm.RestoreAttempts(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.tm.SetRecloneSiteFor("dc2", "")
	if f.tm.recloneExitPending() {
		t.Fatal("the reclone of dc2 is admitted while an attempt to dc1 is unresolved")
	}
	f.tm.checkReclone(context.Background())
	if len(*clones) != 0 {
		t.Fatalf("clones %v", *clones)
	}
}

// DST seed 408074: a supersedable attempt does not keep the re-assert from
// lifting another site (the re-assert reads its candidate like any peer).
// A poll that cannot reach the candidate keeps it so (fix round 3, opus
// F3); evidence against it, the attempt's session listed past its KILL,
// makes it block the lift again.
func TestAttemptRecloneExit_SupersedableAttemptDoesNotBlockTheLift(t *testing.T) {
	f, _ := rxFixture(t)
	if got := f.tm.attemptBlocksLift("dc1"); got != "" {
		t.Fatalf("attemptBlocksLift(dc1) = %q for a supersedable attempt, want none", got)
	}
	if f.tm.attemptHold() == "" {
		t.Fatal("the supersedable attempt no longer holds the candidate's remedies")
	}
	f.dc2.mu.Lock()
	f.dc2.pinErr = errors.New("connection refused")
	f.dc2.mu.Unlock()
	if got := f.resolve(t); got != attemptUnresolved {
		t.Fatalf("outcome %q, want unresolved", got)
	}
	if got := f.tm.attemptBlocksLift("dc1"); got != "" {
		t.Fatalf("attemptBlocksLift(dc1) = %q with the candidate unreachable, want none", got)
	}
	f.dc2.mu.Lock()
	f.dc2.pinErr = nil
	f.dc2.listed[eatConnID] = true
	f.dc2.stuck = true
	f.dc2.mu.Unlock()
	f.tm.SetKillWaitSleepForSim(func(context.Context, time.Duration) error { f.clk.Advance(time.Second); return nil })
	if got := f.resolve(t); got != attemptUnresolved {
		t.Fatalf("outcome %q, want unresolved", got)
	}
	if got := f.tm.attemptBlocksLift("dc1"); got != "dc2" {
		t.Fatalf("attemptBlocksLift(dc1) = %q with the attempt's session listed, want dc2", got)
	}
}
