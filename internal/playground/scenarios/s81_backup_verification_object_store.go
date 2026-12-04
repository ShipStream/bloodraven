package scenarios

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func init() {
	runner.Register(scenario81BackupVerificationObjectStore())
}

const (
	s81ID     = "81-backup-verification-object-store"
	s81DBName = "chaos_s81_backup"

	// S81ProfileEnv names the group's backup profile the scenario backs up
	// to. The profile is part of the install (a production group declares
	// its profiles up front), so the scenario does not patch the group.
	S81ProfileEnv = "BLOODRAVEN_CHAOS_BACKUP_PROFILE"
	// S81SkipReasonEnv, when set, is why the install has no such profile
	// (for example a storage backend the release under test does not
	// support yet). The scenario is then skipped with that reason.
	S81SkipReasonEnv = "BLOODRAVEN_CHAOS_BACKUP_SKIP_REASON"
	// s81DefaultProfile is the profile name without S81ProfileEnv.
	s81DefaultProfile = "object-store"
)

// scenario81BackupVerificationObjectStore takes a real MysqlBackup to the
// object store an install's backup profile points at and restores it with
// a pinned MysqlBackupVerification, then deletes both and waits for the
// operator's artifact cleanup. Unlike scenario 30 it brings no store of
// its own: it runs against whatever the profile names (S3 on EKS and ROSA,
// GCS or Azure Blob where the release supports them), which is what the
// managed-cloud smoke test needs to prove. An install without the profile
// skips the scenario, with the reason the install recorded.
func scenario81BackupVerificationObjectStore() runner.Scenario {
	var profile v1beta1.BackupProfile
	return runner.Scenario{
		ID:    s81ID,
		Title: "Backup to the install's object store and verify the restore",
		Hypothesis: "A MysqlBackup of the install's object-store profile succeeds with its artifact in that store, a pinned " +
			"MysqlBackupVerification restores it and finds the marker rows, and deleting the backup removes the artifact.",
		Risk:    "low",
		DocLink: "playground/chaos-scenarios.md#81-backup-verification-against-the-installs-object-store",
		Timeout: 25 * time.Minute,
		// Deleting the backup runs an artifact-cleanup Job (up to 5m).
		CleanupTimeout: 10 * time.Minute,
		Precheck: func(ctx context.Context, env *runner.Env) error {
			p, err := s81Profile(ctx, env)
			if err != nil {
				return err
			}
			profile = *p
			return assertReplicationRunningPrecheck(ctx, env)
		},
		Steps: []runner.Step{
			s81SeedMarkers(),
			s81CreateBackup(&profile),
			s81WaitBackup(&profile),
			s81CreateVerification(&profile),
			s81WaitVerification(),
		},
		Cleanup: func(ctx context.Context, env *runner.Env) error {
			var errs []string
			if err := deleteBackupCRs81(ctx, env); err != nil {
				errs = append(errs, err.Error())
			}
			if err := dropMarkerSchemaAndReplicate(ctx, env, s81DBName); err != nil {
				errs = append(errs, err.Error())
			}
			if len(errs) > 0 {
				return fmt.Errorf("s81 cleanup: %s", strings.Join(errs, "; "))
			}
			return nil
		},
	}
}

// s81Profile finds the profile the scenario uses, or skips the scenario.
func s81Profile(ctx context.Context, env *runner.Env) (*v1beta1.BackupProfile, error) {
	name := strings.TrimSpace(os.Getenv(S81ProfileEnv))
	if name == "" {
		name = s81DefaultProfile
	}
	mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
	if err != nil {
		return nil, err
	}
	return s81SelectProfile(mfg, name, strings.TrimSpace(os.Getenv(S81SkipReasonEnv)))
}

// s81SelectProfile returns the group's profile called name. Without it the
// scenario is skipped: with skipReason when the install gave one, else
// with what is missing. A PVC profile is refused, since the scenario is
// about object storage.
func s81SelectProfile(mfg *v1beta1.MysqlFailoverGroup, name, skipReason string) (*v1beta1.BackupProfile, error) {
	if mfg.Spec.Backup != nil {
		for i := range mfg.Spec.Backup.Profiles {
			p := &mfg.Spec.Backup.Profiles[i]
			if p.Name != name {
				continue
			}
			if p.Storage.Type == v1beta1.BackupStoragePVC {
				return nil, fmt.Errorf("precheck: backup profile %q stores to a PVC; this scenario needs an object store", name)
			}
			return p, nil
		}
	}
	if skipReason != "" {
		return nil, runner.Skip("%s", skipReason)
	}
	return nil, runner.Skip("group %s has no backup profile %q (set %s to the profile to use)", mfg.Name, name, S81ProfileEnv)
}

func s81SeedMarkers() runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "seed backup marker rows",
		Do: func(ctx context.Context, env *runner.Env) error {
			runStem := "s81-" + backupRunStamp(env)
			if err := ctxStash(ctx, env, "backupRunStem", runStem); err != nil {
				return err
			}
			active, replica, err := activeAndReplica(ctx, env)
			if err != nil {
				return err
			}
			primary, err := env.MySQL(active)
			if err != nil {
				return fmt.Errorf("open active mysql %s: %w", active, err)
			}
			for _, q := range []string{
				"CREATE DATABASE IF NOT EXISTS " + s81DBName,
				"DROP TABLE IF EXISTS " + s81DBName + ".marker",
				"CREATE TABLE " + s81DBName + ".marker (id INT PRIMARY KEY, run_id VARCHAR(64), payload VARCHAR(128))",
			} {
				if _, err := primary.Exec(ctx, q); err != nil {
					return fmt.Errorf("marker schema %q: %w", q, err)
				}
			}
			insert := "INSERT INTO " + s81DBName + ".marker (id, run_id, payload) VALUES (?, ?, ?)"
			for id, payload := range []string{"first", "second"} {
				if _, err := primary.Exec(ctx, insert, id+1, runStem, payload); err != nil {
					return fmt.Errorf("insert marker row %d: %w", id+1, err)
				}
			}
			return waitForReplicaGTID(ctx, env, active, replica)
		},
	}
}

func s81CreateBackup(profile *v1beta1.BackupProfile) runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "create MysqlBackup of the object-store profile",
		Do: func(ctx context.Context, env *runner.Env) error {
			name := "s81-backup-" + backupRunStamp(env)
			if err := ctxStash(ctx, env, "backupName", name); err != nil {
				return err
			}
			return createMysqlBackupForProfile(ctx, env, name, s81ID, profile.Name)
		},
	}
}

func s81WaitBackup(profile *v1beta1.BackupProfile) runner.Step {
	return runner.Step{
		Phase: runner.PhaseObserve,
		Name:  "wait MysqlBackup Succeeded with its artifact in the profile's store",
		Do: func(ctx context.Context, env *runner.Env) error {
			name := ctxFetch(env, "backupName")
			waitCtx, cancel := context.WithTimeout(ctx, 12*time.Minute)
			defer cancel()
			b, err := waitForBackupPhase(waitCtx, env, name, v1beta1.BackupPhaseSucceeded)
			if err != nil {
				return err
			}
			storage := b.Status.ArtifactStorage
			if storage == nil {
				return fmt.Errorf("backup status.artifactStorage is unset")
			}
			if storage.Type != profile.Storage.Type {
				return fmt.Errorf("backup artifactStorage.type=%q, want the profile's %q", storage.Type, profile.Storage.Type)
			}
			if !strings.Contains(storage.Location, name) {
				return fmt.Errorf("backup artifactStorage.location %q does not name the backup %s", storage.Location, name)
			}
			if err := ctxStash(ctx, env, "backupUID", string(b.UID)); err != nil {
				return err
			}
			env.Capture.Measure(fmt.Sprintf("backup %s: %s at %s", name, storage.Type, storage.Location))
			env.Capture.Note("backup succeeded: " + backupStatusSummary(b))
			return nil
		},
	}
}

func s81CreateVerification(profile *v1beta1.BackupProfile) runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "create pinned MysqlBackupVerification",
		Do: func(ctx context.Context, env *runner.Env) error {
			name := "s81-verify-" + backupRunStamp(env)
			if err := ctxStash(ctx, env, "verificationName", name); err != nil {
				return err
			}
			query := "SELECT COUNT(*) FROM " + s81DBName + ".marker WHERE run_id=" + quoteSQLString(ctxFetch(env, "backupRunStem"))
			return createMysqlBackupVerificationForProfile(ctx, env, name, ctxFetch(env, "backupName"), s81ID, profile.Name, nil, query, 2)
		},
	}
}

func s81WaitVerification() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  "wait MysqlBackupVerification Succeeded with the marker rows restored",
		Do: func(ctx context.Context, env *runner.Env) error {
			name := ctxFetch(env, "verificationName")
			waitCtx, cancel := context.WithTimeout(ctx, 12*time.Minute)
			defer cancel()
			vr, err := waitForVerificationPhase(waitCtx, env, name, v1beta1.VerificationPhaseSucceeded)
			if err != nil {
				return err
			}
			if vr.Status.BackupRef == nil || vr.Status.BackupRef.Name != ctxFetch(env, "backupName") {
				return fmt.Errorf("verification backupRef=%v, want %s", vr.Status.BackupRef, ctxFetch(env, "backupName"))
			}
			if uid := ctxFetch(env, "backupUID"); uid != "" && vr.Status.BackupRef.UID != "" && vr.Status.BackupRef.UID != uid {
				return fmt.Errorf("verification backupRef UID=%q, want %q", vr.Status.BackupRef.UID, uid)
			}
			if vr.Status.SanityCheck == nil || vr.Status.SanityCheck.Outcome != v1beta1.SanityCheckOutcomePassed || vr.Status.SanityCheck.Result != "2" {
				return fmt.Errorf("verification sanity=%v, want outcome=Passed result=2", vr.Status.SanityCheck)
			}
			if !conditionTrue(vr.Status.Conditions, v1beta1.ConditionVerified) {
				return fmt.Errorf("verification missing Verified=True condition: %s", conditionsSummary(vr.Status.Conditions))
			}
			env.Capture.Note("verification succeeded: " + verificationStatusSummary(vr))
			return nil
		},
	}
}

// deleteBackupCRs81 deletes the verification and the backup. Deleting the
// backup waits for the operator's artifact-cleanup Job, so a store the
// operator can write but not delete from fails here.
func deleteBackupCRs81(ctx context.Context, env *runner.Env) error {
	var errs []string
	if name := ctxFetch(env, "verificationName"); name != "" {
		if err := deleteAndWait(ctx, env, &v1beta1.MysqlBackupVerification{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: env.Namespace}}, "MysqlBackupVerification", name); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if name := ctxFetch(env, "backupName"); name != "" {
		if err := deleteAndWait(ctx, env, &v1beta1.MysqlBackup{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: env.Namespace}}, "MysqlBackup", name); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("delete backup CRs: %s", strings.Join(errs, "; "))
	}
	return nil
}
