package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
)

const statusUsage = `Show health of one or every MysqlFailoverGroup in a namespace.

Usage:
  kubectl bloodraven status [group] [flags]

When a group name is given, prints a multi-line report; otherwise prints
a table of every MysqlFailoverGroup in the namespace. The report describes
the latest planned failover (what it waits for, its outcome, warnings and
next step) and a standing automation hold with the command that clears it.

Flags:
  --kubeconfig string   Path to kubeconfig
  --context string      Kubeconfig context to use
  --namespace, -n       Namespace (default: context namespace, or "default")
  --output, -o string   "table" (default), "wide", "json", or "yaml"
  --all-namespaces, -A  List groups across all namespaces (combines with
                        any --output value; -A is ignored when a positional
                        group name is given since the group is namespaced)
`

func runStatus(args []string, stdout, stderr *os.File) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		cf            commonFlags
		allNamespaces bool
	)
	registerCommonFlags(fs, &cf)
	fs.BoolVar(&allNamespaces, "all-namespaces", false, "list groups in every namespace")
	fs.BoolVar(&allNamespaces, "A", false, "list groups in every namespace (short)")
	fs.Usage = func() { fmt.Fprint(stderr, statusUsage) }
	positional, err := parseFlagsAndArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) > 1 {
		return fmt.Errorf("status takes at most one positional argument (group name); got %d", len(positional))
	}

	cl, ns, err := cf.newClient()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if len(positional) == 1 {
		var fg v1beta1.MysqlFailoverGroup
		key := client.ObjectKey{Namespace: ns, Name: positional[0]}
		if err := cl.Get(ctx, key, &fg); err != nil {
			return fmt.Errorf("get failover group %s/%s: %w", ns, positional[0], err)
		}
		return printGroupStatus(stdout, &fg, cf.output, cf.clusterArgs())
	}

	var list v1beta1.MysqlFailoverGroupList
	var listOpts []client.ListOption
	if !allNamespaces {
		listOpts = append(listOpts, client.InNamespace(ns))
	}
	if err := cl.List(ctx, &list, listOpts...); err != nil {
		return fmt.Errorf("list failover groups: %w", err)
	}
	sort.Slice(list.Items, func(i, j int) bool {
		if list.Items[i].Namespace != list.Items[j].Namespace {
			return list.Items[i].Namespace < list.Items[j].Namespace
		}
		return list.Items[i].Name < list.Items[j].Name
	})
	return printGroupList(stdout, list.Items, cf.output, allNamespaces)
}

// printGroupList renders the per-group summary table. Wide output adds
// columns for planned-failover state and last-failover age.
func printGroupList(out io.Writer, items []v1beta1.MysqlFailoverGroup, format string, allNamespaces bool) error {
	switch format {
	case "json":
		return encodeJSON(out, items)
	case "yaml":
		return encodeYAML(out, items)
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	wide := format == "wide"
	header := []string{}
	if allNamespaces {
		header = append(header, "NAMESPACE")
	}
	header = append(header, "NAME", "ACTIVE", "READY", "SITES")
	if wide {
		header = append(header, "PLANNED", "LAST-FAILOVER", "RECOVERY", "AGE")
	} else {
		header = append(header, "AGE")
	}
	fmt.Fprintln(tw, strings.Join(header, "\t"))

	for i := range items {
		fg := &items[i]
		row := []string{}
		if allNamespaces {
			row = append(row, fg.Namespace)
		}
		row = append(row,
			fg.Name,
			emptyDash(fg.Status.ActiveSite),
			readyString(fg),
			siteCountSummary(fg),
		)
		if wide {
			row = append(row,
				plannedFailoverSummary(fg),
				lastFailoverAge(fg),
				recoverySummary(fg),
				age(fg.CreationTimestamp.Time),
			)
		} else {
			row = append(row, age(fg.CreationTimestamp.Time))
		}
		fmt.Fprintln(tw, strings.Join(row, "\t"))
	}
	return tw.Flush()
}

// printGroupStatus renders the rich per-group report. JSON/YAML simply
// emit the CR.
//
// cluster is the --kubeconfig and --context flags of the invoking command
// (commonFlags.clusterArgs), carried into the commands it prints.
func printGroupStatus(out io.Writer, fg *v1beta1.MysqlFailoverGroup, format, cluster string) error {
	switch format {
	case "json":
		return encodeJSON(out, fg)
	case "yaml":
		return encodeYAML(out, fg)
	}

	fmt.Fprintf(out, "MysqlFailoverGroup: %s/%s\n", fg.Namespace, fg.Name)
	fmt.Fprintf(out, "  Active site: %s\n", emptyDash(fg.Status.ActiveSite))
	fmt.Fprintf(out, "  Ready: %s\n", readyString(fg))
	if fg.Spec.DNS.Hostname != "" {
		fmt.Fprintf(out, "  DNS: %s (TTL %ds)\n", fg.Spec.DNS.Hostname, fg.Spec.DNS.TTLSeconds)
	}
	if failoverRecord, _, _ := brcontroller.EffectiveFailoverRecord(fg, time.Now()); !failoverRecord.LastFailover.IsZero() {
		target := failoverRecord.LastFailoverTarget
		if target == "" {
			target = "?"
		}
		fmt.Fprintf(out, "  Last failover: %s ago, target %s\n", age(failoverRecord.LastFailover), target)
	}
	if fg.Status.UpdatePhase != "" {
		fmt.Fprintf(out, "  Update phase: %s\n", fg.Status.UpdatePhase)
	}
	if c := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionUpdating); c != nil && c.Reason == v1beta1.ReasonOrderedUpdateStalled {
		fmt.Fprintf(out, "  Update stalled: %s\n", c.Message)
	}
	if s := rolloutSummary(fg.Status.Rollout); s != "" {
		fmt.Fprintf(out, "  Rollout: %s\n", s)
	}

	fmt.Fprintln(out)
	fmt.Fprintln(out, "Sites:")
	siteTw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(siteTw, "  NAME\tROLE\tZONE\tSTATE\tREPL\tLAG\tRECOVERY\tLAST-SEEN")
	statusByName := map[string]v1beta1.SiteStatus{}
	for i := range fg.Status.Sites {
		statusByName[fg.Status.Sites[i].Name] = fg.Status.Sites[i]
	}
	for _, site := range fg.Spec.Sites {
		st := statusByName[site.Name]
		fmt.Fprintf(siteTw, "  %s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			site.Name,
			string(site.EffectiveRole()),
			site.Zone,
			emptyDash(string(st.State)),
			emptyDash(string(st.Replication)),
			lagString(st.SecondsBehindSource),
			emptyDash(string(st.RecoveryState)),
			timeAge(st.LastSeenTime),
		)
	}
	if err := siteTw.Flush(); err != nil {
		return err
	}
	printSiteReports(out, fg)

	if fg.Status.PlannedFailover != nil {
		fmt.Fprintln(out)
		printPlannedFailover(out, fg)
	}
	if brcontroller.PlannedHoldFrom(fg) != nil {
		fmt.Fprintln(out)
		printPlannedHold(out, fg, cluster)
	}
	if fg.Status.Restore != nil {
		fmt.Fprintln(out)
		printRestore(out, fg.Status.Restore)
	}
	if fg.Status.RestoreInPlace != nil {
		fmt.Fprintln(out)
		printRestoreInPlace(out, fg.Status.RestoreInPlace)
	}
	if len(fg.Status.BackupSchedules) > 0 {
		fmt.Fprintln(out)
		printBackupSchedules(out, fg.Status.BackupSchedules)
	}
	if fg.Spec.Backup != nil && fg.Spec.Backup.PITR != nil && fg.Spec.Backup.PITR.Enabled && fg.Status.PITR != nil {
		pitr := fg.Spec.Backup.PITR
		fmt.Fprintln(out)
		printPITRStatus(out, pitr.ProfileName, fg.Status.PITR)
	}
	if len(fg.Status.Conditions) > 0 {
		fmt.Fprintln(out)
		printConditions(out, fg.Status.Conditions)
	}
	return nil
}

// printSiteReports says, below the site table, what each site with a
// recovery report holds or lacks: the transactions it holds and the
// primary lacks (divergentGtid), and the transactions it issued itself
// and lacks (lostGtid), with the site that holds them (lostComparedTo):
// the primary, from which the site cannot replicate them, or another
// site. For the latter it also prints the operator's own
// account of the report, which says whether the site is being recloned
// and, if not, what the automatic reclone waits for: that is the message
// of the condition whose reason is OwnTransactionsLost, printed whole
// (the conditions table truncates it).
func printSiteReports(out io.Writer, fg *v1beta1.MysqlFailoverGroup) {
	var lines []string
	lost := false
	for _, s := range fg.Status.Sites {
		if s.DivergentGtid != "" {
			against := "the primary"
			if s.DivergenceComparedTo != "" {
				against = s.DivergenceComparedTo
			}
			lines = append(lines, fmt.Sprintf("  %s holds %s the primary lacks (compared with %s): %s",
				s.Name, transactionCount(s.DivergentTransactionCount), against, truncate(s.DivergentGtid, 200)))
		}
		if s.LostGtid != "" {
			lost = true
			held := ""
			switch {
			case s.LostComparedTo == "":
			case s.LostComparedTo == fg.Status.ActiveSite:
				held = fmt.Sprintf(", which the primary %s holds", s.LostComparedTo)
			default:
				held = fmt.Sprintf(", which %s holds and the primary does not", s.LostComparedTo)
			}
			lines = append(lines, fmt.Sprintf("  %s lacks %s it issued itself%s: %s",
				s.Name, transactionCount(s.LostTransactionCount), held, truncate(s.LostGtid, 200)))
		}
	}
	if len(lines) == 0 {
		return
	}
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Site reports:")
	for _, line := range lines {
		fmt.Fprintln(out, line)
	}
	if !lost {
		return
	}
	for _, ty := range []string{v1beta1.ConditionRecoveryPending, v1beta1.ConditionDegraded} {
		if c := apimeta.FindStatusCondition(fg.Status.Conditions, ty); c != nil && c.Status == metav1.ConditionTrue &&
			c.Reason == v1beta1.ReasonOwnTransactionsLost && c.Message != "" {
			fmt.Fprintf(out, "  Own transactions lost: %s\n", c.Message)
			return
		}
	}
}

// transactionCount renders a transaction count that may be absent.
func transactionCount(n *int64) string {
	switch {
	case n == nil:
		return "transactions"
	case *n == 1:
		return "1 transaction"
	}
	return fmt.Sprintf("%d transactions", *n)
}

func printPlannedFailover(out io.Writer, fg *v1beta1.MysqlFailoverGroup) {
	pf := fg.Status.PlannedFailover
	fmt.Fprintln(out, "Planned failover:")
	fmt.Fprintf(out, "  Phase: %s\n", emptyDash(string(pf.Phase)))
	if pf.RunID != "" {
		fmt.Fprintf(out, "  Run: %s (revision %d)\n", pf.RunID, pf.Revision)
	}
	marker, marked := plannedTerminalMarker(fg)
	if marked {
		fmt.Fprintf(out, "  Ended by terminal marker: %s (status writes stalled)\n", plannedOutcomeReason(marker.Outcome, marker.Reason))
	}
	if pf.SourceSite != "" || pf.TargetSite != "" {
		fmt.Fprintf(out, "  Source -> Target: %s -> %s\n", emptyDash(pf.SourceSite), emptyDash(pf.TargetSite))
	}
	outcome, reason := marker.Outcome, marker.Reason
	var warnings []v1beta1.PlannedFailoverWarning
	if r := pf.Result; r != nil {
		fmt.Fprintf(out, "  Outcome: %s\n", r.Outcome)
		if r.Reason != "" {
			fmt.Fprintf(out, "  Reason: %s\n", r.Reason)
		}
		warnings = r.Warnings
		if !marked {
			outcome, reason = r.Outcome, r.Reason
		}
	} else if marked {
		// The marker carries the warnings of a run whose terminal status
		// record has not landed.
		warnings = plannedMarkerWarnings(marker)
	}
	printPlannedWarnings(out, "  ", warnings)
	// An admission reason describes only the phase it was written in: a run
	// past admission keeps its block, but no longer waits for it. It is the
	// latest reason the operator recorded, not a live check, so it is shown
	// as the last recorded wait.
	if a := pf.Admission; a != nil && !marked {
		switch pf.Phase {
		case v1beta1.PlannedFailoverPhaseAdmitting:
			if a.WaitReason != "" {
				fmt.Fprintf(out, "  Last recorded wait: %s\n", describe(a.WaitReason, plannedWaitReasonText))
			}
			if a.DeadlineTime != nil {
				fmt.Fprintf(out, "  Admission deadline: %s (ends NotStarted:AdmissionTimeout)\n", a.DeadlineTime.Time.UTC().Format(time.RFC3339))
			}
		case v1beta1.PlannedFailoverPhaseDeferred:
			// A Deferred run re-tries admission on every pass; a refused
			// deployment admission reservation is recorded as a wait beside
			// the reason the run was deferred for, which it keeps.
			if a.WaitReason != "" {
				fmt.Fprintf(out, "  Last recorded wait: %s\n", describe(a.WaitReason, plannedWaitReasonText))
			}
			if a.DeferReason != "" {
				fmt.Fprintf(out, "  Deferred for: %s\n", describe(a.DeferReason, plannedDeferReasonText))
			}
		}
	}
	if pf.Message != "" {
		fmt.Fprintf(out, "  Message: %s\n", pf.Message)
	}
	if next := plannedOutcomeNextStep(outcome, reason, warnings, brcontroller.PlannedHoldFrom(fg)); next != "" {
		fmt.Fprintf(out, "  Next step: %s\n", next)
	}
	if !pf.StartTime.IsZero() {
		fmt.Fprintf(out, "  Started: %s ago\n", age(pf.StartTime.Time))
	}
	if r := pf.Result; r != nil {
		fmt.Fprintf(out, "  Completed: %s ago\n", age(r.CompletionTime.Time))
		if !pf.StartTime.IsZero() {
			if d := r.CompletionTime.Sub(pf.StartTime.Time); d >= 0 {
				fmt.Fprintf(out, "  Duration: %ds\n", int64(d.Seconds()))
			}
		}
	}
	if a := pf.Admission; a != nil && a.RetryTime != nil && pf.Phase == v1beta1.PlannedFailoverPhaseDeferred && !marked {
		passed := ""
		if !a.RetryTime.Time.After(time.Now()) {
			passed = " (passed; the run re-tries admission on every pass)"
		}
		fmt.Fprintf(out, "  Retry after: %s%s\n", a.RetryTime.Time.UTC().Format(time.RFC3339), passed)
	}
}

func printRestore(out io.Writer, r *v1beta1.RestoreStatus) {
	fmt.Fprintln(out, "Initial restore (initFromBackup):")
	fmt.Fprintf(out, "  Phase: %s\n", emptyDash(string(r.Phase)))
	if r.TargetSite != "" {
		fmt.Fprintf(out, "  Target site: %s\n", r.TargetSite)
	}
	if r.Message != "" {
		fmt.Fprintf(out, "  Message: %s\n", r.Message)
	}
	if r.StartTime != nil {
		fmt.Fprintf(out, "  Started: %s ago\n", age(r.StartTime.Time))
	}
	if r.CompletionTime != nil {
		what := "Completed"
		if r.Phase == v1beta1.BackupPhaseRunning {
			what = "Load finished"
		}
		fmt.Fprintf(out, "  %s: %s ago\n", what, age(r.CompletionTime.Time))
	}
	if p := r.Provenance; p != nil && p.Source != nil && p.Source.SizeBytes != nil && *p.Source.SizeBytes > 0 {
		fmt.Fprintf(out, "  Source size: %s\n", humanBytes(*p.Source.SizeBytes))
	}
}

func printRestoreInPlace(out io.Writer, r *v1beta1.RestoreInPlaceStatus) {
	fmt.Fprintln(out, "In-place restore:")
	fmt.Fprintf(out, "  Phase: %s\n", emptyDash(string(r.Phase)))
	if r.Scope != nil {
		scope := string(r.Scope.Type)
		if r.Scope.Schema != "" {
			scope += " " + r.Scope.Schema
		}
		fmt.Fprintf(out, "  Scope: %s\n", scope)
	}
	if r.TargetSite != "" {
		fmt.Fprintf(out, "  Target site: %s\n", r.TargetSite)
	}
	if r.Message != "" {
		fmt.Fprintf(out, "  Message: %s\n", r.Message)
	}
	if r.StartTime != nil {
		fmt.Fprintf(out, "  Started: %s ago\n", age(r.StartTime.Time))
	}
	if r.CompletionTime != nil {
		fmt.Fprintf(out, "  Completed: %s ago\n", age(r.CompletionTime.Time))
	}
}

func printBackupSchedules(out io.Writer, ss []v1beta1.BackupScheduleStatus) {
	fmt.Fprintln(out, "Backup schedules:")
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "  NAME\tLAST-RUN\tLAST-OK\tLAST-PHASE\tLAST-BACKUP\tATTEMPT")
	for _, s := range ss {
		fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\t%d\n",
			s.Name,
			timeAge(s.LastScheduleTime),
			timeAge(s.LastSuccessfulTime),
			emptyDash(string(s.LastBackupPhase)),
			emptyDash(s.LastBackupName),
			s.LastRetryAttempt,
		)
	}
	_ = tw.Flush()
}

func printPITRStatus(out io.Writer, profileName string, p *v1beta1.PITRStatus) {
	fmt.Fprintln(out, "PITR archive:")
	fmt.Fprintf(out, "  Profile: %s\n", profileName)
	if p.OldestArchivedTime != nil && p.NewestArchivedTime != nil {
		fmt.Fprintf(out, "  Window: %s -> %s (%s)\n",
			p.OldestArchivedTime.Time.UTC().Format(time.RFC3339),
			p.NewestArchivedTime.Time.UTC().Format(time.RFC3339),
			p.NewestArchivedTime.Time.Sub(p.OldestArchivedTime.Time).Round(time.Second),
		)
	}
	if p.ArchivedFileCount > 0 {
		fmt.Fprintf(out, "  Files: %d, %s on disk\n", p.ArchivedFileCount, humanBytes(p.ArchivedBytes))
	}
	if p.LastArchivedTime != nil {
		fmt.Fprintf(out, "  Last archived: %s ago\n", age(p.LastArchivedTime.Time))
	}
	if p.Message != "" {
		fmt.Fprintf(out, "  Message: %s\n", p.Message)
	}
}

func printConditions(out io.Writer, conds []metav1.Condition) {
	fmt.Fprintln(out, "Conditions:")
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "  TYPE\tSTATUS\tREASON\tMESSAGE")
	for _, c := range conds {
		fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\n",
			c.Type, string(c.Status), emptyDash(c.Reason), truncate(c.Message, 80))
	}
	_ = tw.Flush()
}
