package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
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
ranked by its completion time, so one that is outside the profile's
retention (condition KeptPastRetention=True) is deleted, with its artifact
unless its deletionPolicy is Retain, at the next retention pass, within
seconds. --release refuses that case without --yes.

Flags:
  --release              set spec.retentionPolicy back to Profile
  --yes                  with --release: confirm that retention may delete
                         the backup now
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
	fs.BoolVar(&yes, "yes", false, "with --release: confirm that retention may delete the backup now")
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
// to Keep, or to Profile with release. The patch carries the
// resourceVersion read, so a release is refused rather than applied to a
// backup that changed since its KeptPastRetention condition was checked.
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
	if release && !yes {
		if problem := releaseNeedsConfirmation(&b); problem != "" {
			return fmt.Errorf("%s; re-run with --yes to release it anyway", problem)
		}
	}
	patch := client.MergeFromWithOptions(b.DeepCopy(), client.MergeFromWithOptimisticLock{})
	b.Spec.RetentionPolicy = want
	if err := cl.Patch(ctx, &b, patch); err != nil {
		if apierrors.IsConflict(err) {
			return fmt.Errorf("MysqlBackup %s/%s changed while it was read; run the command again", ns, name)
		}
		return fmt.Errorf("patch MysqlBackup: %w", err)
	}
	if b.Spec.RetentionPolicy != want {
		return fmt.Errorf("the API server did not store spec.retentionPolicy %s on MysqlBackup %s/%s: its MysqlBackup CRD predates the field; upgrade the CRDs", want, ns, name)
	}
	fmt.Fprintf(stdout, "Set retentionPolicy %s on MysqlBackup %s/%s\n", want, ns, name)
	if !release {
		fmt.Fprintf(stdout, "Check with: kubectl get mysqlbackup %s -n %s -o jsonpath='{.status.conditions[?(@.type==\"%s\")].message}'\n",
			name, ns, v1beta1.ConditionKeptPastRetention)
	}
	return nil
}

// releaseNeedsConfirmation explains why releasing b may delete it at once:
// its KeptPastRetention condition says retention would delete it, or no
// retention pass has judged it yet. Empty when the condition says the
// profile's retention keeps it anyway.
func releaseNeedsConfirmation(b *v1beta1.MysqlBackup) string {
	c := apiMeta.FindStatusCondition(b.Status.Conditions, v1beta1.ConditionKeptPastRetention)
	switch {
	case c != nil && c.Status == metav1.ConditionFalse && c.ObservedGeneration == b.Generation:
		return ""
	case c != nil && c.Status == metav1.ConditionTrue:
		return fmt.Sprintf("MysqlBackup %s/%s is outside its profile's retention (%s=True), so retention deletes it, with its artifact unless its deletionPolicy is Retain, as soon as it is released",
			b.Namespace, b.Name, v1beta1.ConditionKeptPastRetention)
	default:
		return fmt.Sprintf("MysqlBackup %s/%s has no current %s condition, so it is unknown whether retention deletes it as soon as it is released", b.Namespace, b.Name, v1beta1.ConditionKeptPastRetention)
	}
}
