package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

const keepBackupUsage = `Exempt a MysqlBackup from its profile's retention, or put it back under it.

Usage:
  kubectl bloodraven keep-backup <backup> [flags]

Sets spec.retentionPolicy to Keep: the profile's retention (keepLast,
keepWithinDays, keepFailed) never deletes the backup, and the backup takes
no keepLast or keepFailed slot from the profile's other backups. A kept
backup does not hold binary logs: point-in-time recovery from it works only
while the PITR archive still holds the binary logs written after it.

--release sets spec.retentionPolicy back to Profile. The backup is then
ranked by its completion time at once: one outside the profile's
retention is deleted, with its artifact unless its deletionPolicy is
Retain, at the next retention pass, within seconds, and one inside it can
push the oldest other backup out of keepLast. --release of a finished
backup therefore always needs --yes; the KeptPastRetention condition (the
last retention pass's judgement) is shown, not trusted. A backup that has
not finished is released without --yes.

Flags:
  --release              set spec.retentionPolicy back to Profile
  --yes                  with --release: confirm that retention may delete
                         this or another backup now
  --kubeconfig string    path to kubeconfig
  --context string       kubeconfig context
  --namespace, -n        namespace
`

func runKeepBackup(args []string, stdout, stderr *os.File) error {
	fs := flag.NewFlagSet("keep-backup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		cf      commonFlags
		release bool
		yes     bool
	)
	registerCommonFlags(fs, &cf)
	fs.BoolVar(&release, "release", false, "set spec.retentionPolicy back to Profile")
	fs.BoolVar(&yes, "yes", false, "with --release: confirm that retention may delete this or another backup now")
	fs.Usage = func() { fmt.Fprint(stderr, keepBackupUsage) }
	positional, err := parseFlagsAndArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 || positional[0] == "" {
		fmt.Fprint(stderr, keepBackupUsage)
		return fmt.Errorf("keep-backup requires exactly one positional argument (backup name)")
	}
	if yes && !release {
		return fmt.Errorf("--yes only applies to --release")
	}

	cl, ns, err := cf.newClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return setBackupRetentionPolicy(ctx, cl, stdout, ns, positional[0], release, yes)
}

// setBackupRetentionPolicy sets spec.retentionPolicy of the named backup
// to Keep, or to Profile with release.
//
// Releasing a finished backup always needs yes: it returns the backup to
// its profile's retention at once, which deletes it when it is outside the
// retention and can push another backup out of keepLast when it is
// inside. KeptPastRetention is shown as information, not used as the gate:
// it is only as fresh as the last retention pass, and time passing alone
// moves a backup out of keepWithinDays. A Pending or Running backup is
// released without yes: retention judges it when it finishes.
//
// The patch carries the resourceVersion read and strict field validation,
// so a CRD that predates the field refuses it instead of dropping it.
func setBackupRetentionPolicy(ctx context.Context, cl client.Client, stdout io.Writer, ns, name string, release, yes bool) error {
	var b v1beta1.MysqlBackup
	if err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &b); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("MysqlBackup %s/%s not found", ns, name)
		}
		return fmt.Errorf("get MysqlBackup: %w", err)
	}
	if !b.DeletionTimestamp.IsZero() {
		return fmt.Errorf("MysqlBackup %s/%s is being deleted; its retention policy no longer matters", ns, name)
	}
	want := v1beta1.BackupRetentionPolicyKeep
	if release {
		want = v1beta1.BackupRetentionPolicyProfile
	}
	if b.KeptByPolicy() == !release {
		fmt.Fprintf(stdout, "MysqlBackup %s/%s already has retentionPolicy %s\n", ns, name, want)
		return nil
	}
	finished := b.Status.Phase == v1beta1.BackupPhaseSucceeded || b.Status.Phase == v1beta1.BackupPhaseFailed
	if release && finished && !yes {
		return fmt.Errorf("releasing MysqlBackup %s/%s returns it to its profile's retention at once: retention deletes it, with its artifact unless its deletionPolicy is Retain, if it is outside the retention, and otherwise can push the oldest other backup out of keepLast. %s; re-run with --yes to release it",
			ns, name, lastRetentionJudgement(&b))
	}
	patch := client.MergeFromWithOptions(b.DeepCopy(), client.MergeFromWithOptimisticLock{})
	b.Spec.RetentionPolicy = want
	if err := cl.Patch(ctx, &b, patch, client.FieldValidation(metav1.FieldValidationStrict)); err != nil {
		switch {
		case apierrors.IsConflict(err):
			return fmt.Errorf("MysqlBackup %s/%s changed while it was read; run the command again", ns, name)
		case unknownFieldError(err):
			return fmt.Errorf("the API server refused spec.retentionPolicy on MysqlBackup %s/%s: its MysqlBackup CRD predates the field; upgrade the CRDs (%w)", ns, name, err)
		}
		return fmt.Errorf("patch MysqlBackup: %w", err)
	}
	fmt.Fprintf(stdout, "Set retentionPolicy %s on MysqlBackup %s/%s\n", want, ns, name)
	switch {
	case !release:
		fmt.Fprintf(stdout, "Check with: kubectl get mysqlbackup %s -n %s -o jsonpath='{.status.conditions[?(@.type==\"%s\")].message}'\n",
			name, ns, v1beta1.ConditionKeptPastRetention)
	case !finished:
		fmt.Fprintln(stdout, "The backup has not finished: retention judges it when it finishes.")
	}
	return nil
}

// lastRetentionJudgement describes b's KeptPastRetention condition, which
// the last retention pass of its profile wrote.
func lastRetentionJudgement(b *v1beta1.MysqlBackup) string {
	c := apiMeta.FindStatusCondition(b.Status.Conditions, v1beta1.ConditionKeptPastRetention)
	if c == nil {
		return "No retention pass has judged it yet"
	}
	return fmt.Sprintf("The last retention pass judged it %s=%s (%s, %s): %s",
		v1beta1.ConditionKeptPastRetention, c.Status, c.Reason, c.LastTransitionTime.UTC().Format(time.RFC3339), c.Message)
}

// unknownFieldError reports whether err is the API server's strict field
// validation refusing a field its schema does not have: BadRequest on a
// create, Invalid ("strict decoding error") on a patch.
func unknownFieldError(err error) bool {
	return (apierrors.IsBadRequest(err) || apierrors.IsInvalid(err)) && strings.Contains(err.Error(), "unknown field")
}
