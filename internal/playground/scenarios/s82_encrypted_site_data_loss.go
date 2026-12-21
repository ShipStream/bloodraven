package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
	pglogs "github.com/shipstream/bloodraven/internal/playground/logs"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

const s82MarkerTable = "bloodraven_encrypted_loss_e2e.marker"

type s82RunState struct {
	active  string
	replica string
	marker  string
	// escrowBefore is the replica's escrow version before its volume is
	// lost; the site reseals on a newer one (its new data directory has
	// new keys).
	escrowBefore int32
	originalPVC  string
}

func init() {
	runner.Register(scenario82EncryptedSiteDataLoss())
}

// scenario82EncryptedSiteDataLoss covers #334: a Sealed site of an
// encrypted group loses its data volume. Before the fix the replacement
// pod ran mysqld --initialize on the read-only keyring, which aborted and
// left the volume unusable, and the site never came back: auto-clone only
// takes a site that answers, and the ordered update held the roll of a
// clone recipient that does not answer (CloneRecipientRollHeld).
//
// Now the launcher refuses to initialize on the sealed keyring and leaves
// the volume empty, the operator takes the site as empty from its pods'
// status, rolls it onto the writable keyring without a fence (there is no
// mysqld), and auto-clones it from the active site, which then reseals.
//
// Quarantined like the other encryption scenarios: it needs the TLS +
// spec.encryptionAtRest baseline of ./playground/enable-encryption.sh.
func scenario82EncryptedSiteDataLoss() runner.Scenario {
	state := &s82RunState{}
	return runner.Scenario{
		ID:    "82-encrypted-site-data-loss",
		Title: "A sealed replica that loses its data volume is auto-cloned and sealed again",
		Hypothesis: "Replacing the PVC of a Sealed, non-active primary candidate leaves its pod refusing to initialize the empty " +
			"data directory on the read-only keyring; the operator rolls it onto the writable keyring without a fence, " +
			"auto-clones it from the unchanged active site, and the site replicates and seals again on a newer escrow version.",
		Risk:    "high",
		DocLink: "playground/chaos-scenarios.md#82-encrypted-site-data-loss",
		Timeout: 15 * time.Minute,
		Quarantine: "requires the dedicated TLS + spec.encryptionAtRest baseline; " +
			"CI and local encryption jobs run this scenario explicitly",
		Precheck: s82Precheck(state),
		Steps: []runner.Step{
			s82SeedMarker(state),
			s82LoseReplicaVolume(state),
			s82VerifyRecovered(state),
		},
		// The injection scales the replica back up itself (env.Chaos.Revert
		// right after the wipe); the executor's revert of anything left on
		// the stack is the fallback. Nothing else outlives the scenario.
		Cleanup: func(context.Context, *runner.Env) error { return nil },
	}
}

func s82Precheck(state *s82RunState) func(context.Context, *runner.Env) error {
	return func(ctx context.Context, env *runner.Env) error {
		*state = s82RunState{}
		if err := AssertHealthyBaseline(ctx, env); err != nil {
			return err
		}
		mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
		if err != nil {
			return err
		}
		if err := s50RequireEncryptedBaseline(mfg); err != nil {
			return err
		}
		state.active = mfg.Status.ActiveSite
		if state.replica, err = PeerOf(mfg, state.active); err != nil {
			return err
		}
		s := mfg.Status.EncryptionAtRest.SiteEncryptionStatusByName(state.replica)
		if s == nil || s.KeyringVersion == 0 {
			return fmt.Errorf("replica %s has no escrow version recorded", state.replica)
		}
		state.escrowBefore = s.KeyringVersion
		return nil
	}
}

func s82SeedMarker(state *s82RunState) runner.Step {
	return runner.Step{
		Phase: runner.PhasePrecheck,
		Name:  "write a marker on the active primary and confirm it reaches the replica",
		Do: func(ctx context.Context, env *runner.Env) error {
			state.marker = fmt.Sprintf("encrypted-loss-%d", time.Now().UnixNano())
			if err := seedMarkerRow(ctx, env, state.active, s82MarkerTable, state.marker); err != nil {
				return err
			}
			return waitForMarkerOnSite(ctx, env, state.replica, s82MarkerTable, state.marker, 60*time.Second)
		},
	}
}

func s82LoseReplicaVolume(state *s82RunState) runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "replace the sealed replica's PVC; the operator rolls it unfenced and auto-clones it",
		Do: func(ctx context.Context, env *runner.Env) error {
			operatorLogs, err := env.Logs("operator")
			if err != nil {
				return fmt.Errorf("open operator log tailer: %w", err)
			}
			pvcName := pgkube.MysqlPVCName(env.FG, state.replica)
			if state.originalPVC, err = env.Kube.PVCUID(ctx, env.Namespace, pvcName); err != nil {
				return err
			}
			if err := env.Chaos.WipeSiteData(ctx, state.replica, env.FG); err != nil {
				return fmt.Errorf("wipe replica data: %w", err)
			}
			if err := env.Chaos.Revert(ctx); err != nil {
				return fmt.Errorf("restore replica deployment scale: %w", err)
			}
			for _, w := range []struct {
				what string
				pred pglogs.Predicate
			}{
				{"the ordered update rolls the never-initialized recipient without a fence",
					pglogs.Structured("ordered update: clone recipient never initialized its data directory on the sealed keyring; rolling it without a fence",
						map[string]string{"site": state.replica})},
				{"the auto-clone of the replica starts from the active site",
					pglogs.Structured("starting bootstrap", map[string]string{"source": "auto-clone", "donor": state.active, "recipient": state.replica})},
			} {
				logCtx, cancel := context.WithTimeout(ctx, 6*time.Minute)
				_, err := env.Wait.UntilLog(logCtx, operatorLogs, env.StartTime, w.what, w.pred)
				cancel()
				if err != nil {
					return err
				}
			}
			return nil
		},
	}
}

func s82VerifyRecovered(state *s82RunState) runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  "the replica replicates, holds the marker and seals again on a newer escrow",
		Do: func(ctx context.Context, env *runner.Env) error {
			waitCtx, cancel := context.WithTimeout(ctx, 6*time.Minute)
			defer cancel()
			_, err := env.Wait.UntilCR(waitCtx, env.Namespace, "replica replicating and sealed again",
				func(m *v1beta1.MysqlFailoverGroup) (bool, string, error) {
					if m.Status.ActiveSite != state.active {
						return false, "", fmt.Errorf("active site changed during the replica's volume loss: %q -> %q", state.active, m.Status.ActiveSite)
					}
					st := statusSiteByName(m, state.replica)
					if st == nil || m.Status.EncryptionAtRest == nil {
						return false, "status missing", nil
					}
					k := m.Status.EncryptionAtRest.SiteEncryptionStatusByName(state.replica)
					if k == nil {
						return false, "no keyring status", nil
					}
					if k.Phase == v1beta1.KeyringPhaseFailed {
						return false, "", fmt.Errorf("replica keyring failed: %s", k.Message)
					}
					desc := fmt.Sprintf("state=%s replication=%s keyring=%s v%d", st.State, st.Replication, k.Phase, k.KeyringVersion)
					return st.Replication == v1beta1.SiteReplicationHealthy && k.Phase == v1beta1.KeyringPhaseSealed && k.KeyringVersion > state.escrowBefore, desc, nil
				})
			if err != nil {
				return err
			}
			if err := waitForMarkerOnSite(ctx, env, state.replica, s82MarkerTable, state.marker, 90*time.Second); err != nil {
				return err
			}
			// A hold of the roll is not a failure: a crash-looping pod
			// briefly reports its mysql container running on each restart,
			// and a write gate that reads it then holds once, correctly,
			// before the next attempt rolls. Recovery within the deadline
			// above is what the scenario asserts; the holds are recorded.
			held := 0
			if events, err := env.Kube.RecentEvents(ctx, env.Namespace, 0); err == nil {
				for _, ev := range events {
					if ev.Reason == v1beta1.EventCloneRecipientRollHeld && strings.Contains(ev.Message, "site "+state.replica+":") &&
						!ev.LastTimestamp.Time.Before(env.StartTime) {
						held++
					}
				}
			}
			if held > 0 {
				env.Capture.Note(fmt.Sprintf("the roll of %s was held %d time(s) before it went ahead", state.replica, held))
			}
			env.Capture.Note(fmt.Sprintf("replica %s recovered: pvc %s replaced, escrow v%d -> newer, active %s unchanged",
				state.replica, state.originalPVC, state.escrowBefore, state.active))
			return nil
		},
	}
}
