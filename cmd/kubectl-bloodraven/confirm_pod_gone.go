package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
)

const confirmPodGoneUsage = `Confirm that mysqld of a lost primary's pod is stopped for good.

Usage:
  kubectl bloodraven confirm-pod-gone <group> --pod <pod> [flags]
  kubectl bloodraven confirm-pod-gone <group> --unknown-pod [flags]

A group stays read-only when the pod of its last primary was lost without
a report and no other site's sidecar runs: the pod may still take writes
on a node that is cut off. The Warning Event LastPrimaryPodUnproven names
the pod. A pendingProofs log field can also name a pod whose safety-net
clear or write grant blocks a release. A --pod confirmation covers only
that pod. An unnamed grant still needs a witness or explicit confirmation
with --unknown-pod --survivor that every other pod is permanently stopped.
On the active site the survivor must be the verified serving pod.

What proves it: the pod's node is powered off or destroyed, or on the node
the kubelet is stopped and none of the pod's containers runs. What does
not: the node is NotReady, or the pod is deleted or Terminating in the
Kubernetes API.

A wrong confirmation can leave two writable pods, and the writes of one
of them are lost.

Without --yes the plugin prints what the Kubernetes API knows and the
command that writes the confirmation, and stops.

Flags:
  --pod string          the pod whose mysqld is stopped
  --unknown-pod         the operator could not identify the pod: confirm
                        that every pod of the site but the survivor is stopped
  --survivor string     with --unknown-pod, the pod that answers now
                        (required with --yes)
  --site string         the pod's site (default: the last primary's site)
  --yes                 write the confirmation
  --kubeconfig string   path to kubeconfig
  --context string      kubeconfig context
  --namespace, -n       namespace
`

type confirmPodGoneOptions struct {
	site, pod, survivor string
	unknown, yes        bool
	// cluster are the flags that select the cluster, for the commands the
	// plugin prints (commonFlags.clusterArgs).
	cluster string
}

func runConfirmPodGone(args []string, stdout, stderr *os.File) error {
	fs := flag.NewFlagSet("confirm-pod-gone", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		cf commonFlags
		o  confirmPodGoneOptions
	)
	registerCommonFlags(fs, &cf)
	fs.StringVar(&o.pod, "pod", "", "the pod whose mysqld is stopped")
	fs.BoolVar(&o.unknown, "unknown-pod", false, "confirm every pod of the site but the survivor")
	fs.StringVar(&o.survivor, "survivor", "", "with --unknown-pod, the pod that answers now")
	fs.StringVar(&o.site, "site", "", "the pod's site; defaults to the last primary's site")
	fs.BoolVar(&o.yes, "yes", false, "write the confirmation")
	fs.Usage = func() { fmt.Fprint(stderr, confirmPodGoneUsage) }
	positional, err := parseFlagsAndArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 || positional[0] == "" {
		fmt.Fprint(stderr, confirmPodGoneUsage)
		return fmt.Errorf("confirm-pod-gone requires exactly one positional argument (group)")
	}
	switch {
	case (o.pod == "") == !o.unknown:
		return fmt.Errorf("give either --pod or --unknown-pod")
	case o.survivor != "" && !o.unknown:
		return fmt.Errorf("--survivor only applies to --unknown-pod")
	case o.unknown && o.yes && o.survivor == "":
		return fmt.Errorf("--unknown-pod --yes needs --survivor: name the pod that still runs (run the command without --yes to see the pods)")
	}
	o.cluster = cf.clusterArgs()
	cl, ns, err := cf.newClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return confirmPodGone(ctx, cl, stdout, ns, positional[0], o)
}

func confirmPodGone(ctx context.Context, cl client.Client, stdout io.Writer, ns, group string, o confirmPodGoneOptions) error {
	var fg v1beta1.MysqlFailoverGroup
	if err := cl.Get(ctx, client.ObjectKey{Namespace: ns, Name: group}, &fg); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("MysqlFailoverGroup %s/%s not found", ns, group)
		}
		return fmt.Errorf("get failover group: %w", err)
	}
	site, open, _ := brcontroller.LastWriterPods(&fg)
	if o.site == "" {
		o.site = site
	}
	if !groupHasSite(&fg, o.site) {
		return fmt.Errorf("site %q is not defined in spec.sites of %s/%s", o.site, ns, group)
	}
	grants := brcontroller.LastWriterGrants(&fg)
	// The operator checks the current writer identity and the pod
	// listing. An unnamed grant can cover every sibling, even on the
	// active site. Only the verified writer can be the survivor there.
	sibling := slices.ContainsFunc(grants, func(g brcontroller.LastWriterGrant) bool {
		if o.unknown {
			return g.Site == o.site && (g.Pod == "" || slices.Contains(g.PreviousPods, ""))
		}
		return g.Site == o.site && (g.Pod == "" || len(g.PreviousPods) > 0)
	})
	if gate := fg.Status.FenceGate; o.pod != "" && gate != nil && gate.LastPrimary != nil && gate.LastPrimary.Site == o.site && gate.LastPrimary.Pod == o.pod {
		sibling = false
	}
	if fg.Status.ActiveSite == o.site && !sibling {
		return fmt.Errorf("site %q is the active site of %s/%s: nothing waits for a confirmation", o.site, ns, group)
	}

	var list corev1.PodList
	if err := cl.List(ctx, &list, client.InNamespace(ns),
		client.MatchingLabels(brcontroller.SiteMySQLPodLabels(&fg, o.site))); err != nil {
		return fmt.Errorf("list the pods of site %s: %w", o.site, err)
	}
	var running []string
	for i := range list.Items {
		if podMayRun(&list.Items[i]) {
			running = append(running, list.Items[i].Name)
		}
	}
	fmt.Fprintf(stdout, "Group %s/%s, last primary's site %s\n", ns, group, emptyDash(site))
	fmt.Fprintf(stdout, "Pods that may still hold its writes: %s\n", strings.Join(writerNames(open), ", "))
	matchesGrant := false
	for _, g := range grants {
		origin := ""
		if g.By != "" {
			origin = " (" + g.By + ")"
		}
		name := g.Pod
		if name == "" {
			name = "(unidentified)"
		}
		fmt.Fprintf(stdout, "Unrecorded write grant for site %s, pod %s%s\n", g.Site, name, origin)
		if len(g.PreviousPods) > 0 {
			fmt.Fprintf(stdout, "Earlier pods still covered at %s: %s\n", g.Site, strings.Join(writerNames(g.PreviousPods), ", "))
		}
		if g.Site == o.site && (g.Pod == o.pod || slices.Contains(g.PreviousPods, o.pod)) {
			matchesGrant = true
		}
	}
	shown := map[string]bool{}
	for i := range list.Items {
		shown[list.Items[i].Name] = true
		fmt.Fprintln(stdout, "  "+describePod(ctx, cl, &list.Items[i]))
	}
	if o.pod != "" && !shown[o.pod] {
		fmt.Fprintf(stdout, "  %s: not in the Kubernetes API (that alone does not prove that its mysqld stopped)\n", o.pod)
	}
	const onlyTarget = "The operator checks for an unresolved promotion or an unidentified writer blocking a release."
	failed := fg.Status.FenceGate != nil && slices.ContainsFunc(fg.Status.FenceGate.UnresolvedFenceFailures,
		func(f v1beta1.PodFenceFailure) bool { return f.Site == o.site && f.Pod == o.pod })
	switch {
	case o.pod != "" && failed:
		fmt.Fprintf(stdout, "Pod %s reported that it could not fence. That blocks every failover past site %s until the pod is proven stopped.\n", o.pod, o.site)
	case o.pod != "" && !matchesGrant && !slices.Contains(open, o.pod):
		fmt.Fprintf(stdout, "Pod %s is not recorded as the last primary's. The operator checks whether a promotion or safety-net proof still depends on it.\n", o.pod)
	case o.unknown && !matchesGrant && (o.site != site || !slices.Contains(open, "")):
		fmt.Fprintf(stdout, "No unidentified pod of site %s is recorded as the last primary's. %s\n", o.site, onlyTarget)
	}

	if o.unknown && o.survivor == "" {
		if len(running) != 1 {
			return fmt.Errorf("site %s has %d running pods (%s); name the one that answers with --survivor", o.site, len(running), strings.Join(running, ", "))
		}
		o.survivor = running[0]
	}
	for _, p := range running {
		if p == o.pod || (o.unknown && p != o.survivor) {
			return fmt.Errorf("the Kubernetes API still runs pod %s; delete it first, so that no kubelet starts it again: kubectl%s delete pod %s -n %s --wait=false", p, o.cluster, p, ns)
		}
	}
	var value string
	var err error
	if o.unknown {
		value, err = brcontroller.ConfirmUnknownPodGoneValue(&fg, o.site, o.survivor)
	} else {
		value, err = brcontroller.ConfirmPodGoneValue(&fg, o.site, o.pod)
	}
	if err != nil {
		return err
	}
	what, which := "mysqld of pod "+o.pod+" is stopped and cannot start again", "--pod "+o.pod
	if o.unknown {
		what = "mysqld of every pod of site " + o.site + " but " + o.survivor + " is stopped and cannot start again"
		which = "--unknown-pod --survivor " + o.survivor
	}
	if !o.yes {
		return fmt.Errorf("nothing written. If %s (its node is powered off, or on the node the kubelet is stopped and no container of the pod runs), run:\n  kubectl bloodraven confirm-pod-gone%s %s -n %s --site %s %s --yes\nIf that is wrong, two pods can take writes and the writes of one are lost", what, o.cluster, group, ns, o.site, which)
	}

	patched := fg.DeepCopy()
	if patched.Annotations == nil {
		patched.Annotations = map[string]string{}
	}
	patched.Annotations[v1beta1.ConfirmPodGoneAnnotation] = value
	if err := cl.Patch(ctx, patched, client.MergeFromWithOptions(&fg, client.MergeFromWithOptimisticLock{})); err != nil {
		if apierrors.IsConflict(err) {
			return fmt.Errorf("%s/%s changed while it was read; run the command again", ns, group)
		}
		return fmt.Errorf("annotate failover group: %w", err)
	}
	fmt.Fprintf(stdout, "Annotated %s/%s with %s=%s\n", ns, group, v1beta1.ConfirmPodGoneAnnotation, value)
	fmt.Fprintf(stdout, "Once the pod has been silent for about a minute the operator accepts it (Event %s), or refuses it (Event %s, with the reason), and removes the annotation:\n  kubectl%s get events -n %s --field-selector involvedObject.name=%s\n",
		v1beta1.EventPodConfirmedGone, v1beta1.EventConfirmPodGoneRejected, o.cluster, ns, group)
	return nil
}

// podMayRun reports whether a kubelet may run the pod's containers or start
// them again.
func podMayRun(p *corev1.Pod) bool {
	return p.DeletionTimestamp == nil && p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed
}

func writerNames(open []string) []string {
	if len(open) == 0 {
		return []string{"none recorded"}
	}
	out := slices.Clone(open)
	for i, n := range out {
		if n == "" {
			out[i] = "a pod the operator could not identify (--unknown-pod)"
		}
	}
	return out
}

// describePod is one line on a pod and its node. The node is read best
// effort: an administrator of one namespace may not read nodes.
func describePod(ctx context.Context, cl client.Client, p *corev1.Pod) string {
	state := string(p.Status.Phase)
	if p.DeletionTimestamp != nil {
		state = "Terminating since " + p.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	node := "no node"
	if p.Spec.NodeName != "" {
		node = "node " + p.Spec.NodeName + " (" + nodeState(ctx, cl, p.Spec.NodeName) + ")"
	}
	return fmt.Sprintf("%s: %s, %s", p.Name, state, node)
}

func nodeState(ctx context.Context, cl client.Client, name string) string {
	var n corev1.Node
	if err := cl.Get(ctx, client.ObjectKey{Name: name}, &n); err != nil {
		if apierrors.IsNotFound(err) {
			return "not in the Kubernetes API"
		}
		return "state not readable"
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			if c.Status == corev1.ConditionTrue {
				return "Ready"
			}
			return "NotReady since " + c.LastTransitionTime.UTC().Format(time.RFC3339)
		}
	}
	return "state unknown"
}
