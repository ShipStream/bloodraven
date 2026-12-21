package controller

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// The operator's view of what a mysqld restart costs: every mysql
// container shutdown of a managed MySQL pod, how it ended, how long it took
// from the delete request, and how long the next container took to make
// its pod Ready. It reads the pod status the operator's cache already
// holds (a handler on the same cluster-wide Pod informer the reconciler
// lists through); it needs no watch and no RBAC of its own.

const (
	// shutdownDeadlineSkew is how far before the pod's deletion deadline
	// (DeletionTimestamp) a SIGKILL still counts as kubelet's deadline kill
	// (grace_expired): it absorbs clock skew between node and API server.
	shutdownDeadlineSkew = 2 * time.Second
	// maxStartToReady bounds a plausible start-to-ready time; a larger or
	// negative one comes from skewed or rewritten timestamps and is not
	// observed.
	maxStartToReady = 24 * time.Hour
	// exitCodeSIGKILL is a container's exit code after SIGKILL (128 + 9).
	exitCodeSIGKILL = 137
	// maxSeenShutdowns bounds the container instances remembered per pod.
	// A pod's status only ever shows its two newest (the current state and
	// the last termination), so older keys are never looked up again.
	maxSeenShutdowns = 4
)

// MySQLPodLifecycleObserver counts mysql container shutdowns and observes
// start-to-ready times from Pod updates (metrics.ObserveMySQLShutdown,
// metrics.ObserveMySQLStartToReady). Only the elected leader counts, so the
// series of a group come from one replica. Every replica keeps the
// baseline, from the informer's adds and the updates it sees before it is
// elected, without counting: a new leader counts only the transitions it
// observes while elected, never a container that had ended or a pod that
// was Ready before (the former leader counted those).
type MySQLPodLifecycleObserver struct {
	elected <-chan struct{}
	logger  *slog.Logger
	// groups, when set, is read to skip the pods whose series no topology
	// manager owns: a group that is gone or being deleted, a site no
	// longer in spec.sites, a pod of another incarnation of the group.
	// Their series were deleted with the manager (metrics.DeleteSiteGauges),
	// and counting the pods' shutdowns would create them again for good.
	groups client.Reader

	mu   sync.Mutex
	seen map[types.UID]*podSeen
}

// podSeen is what the observer already counted, or found already over,
// for one pod.
type podSeen struct {
	// shutdowns holds the keys (container IDs) of the newest mysql
	// containers whose shutdown was counted or had happened before the
	// observer counted, at most maxSeenShutdowns.
	shutdowns []string
	// readyContainer is the mysql container whose start-to-ready time was
	// observed, or that was Ready before the observer counted.
	readyContainer string
}

func (s *podSeen) shutdownSeen(key string) bool { return slices.Contains(s.shutdowns, key) }

// rememberShutdown records key, dropping the oldest beyond
// maxSeenShutdowns.
func (s *podSeen) rememberShutdown(key string) {
	if s.shutdownSeen(key) {
		return
	}
	s.shutdowns = append(s.shutdowns, key)
	if n := len(s.shutdowns) - maxSeenShutdowns; n > 0 {
		s.shutdowns = slices.Delete(s.shutdowns, 0, n)
	}
}

// NewMySQLPodLifecycleObserver returns an observer that counts nothing
// until elected is closed.
func NewMySQLPodLifecycleObserver(elected <-chan struct{}, logger *slog.Logger) *MySQLPodLifecycleObserver {
	return &MySQLPodLifecycleObserver{elected: elected, logger: logger, seen: map[types.UID]*podSeen{}}
}

// RegisterMySQLPodLifecycleObserver adds o as an event handler of c's Pod
// informer (the one the reconciler's cached Pod lists use) and has it
// read failover groups from c. It does not wait for the cache to start.
func RegisterMySQLPodLifecycleObserver(ctx context.Context, c ctrlcache.Cache, o *MySQLPodLifecycleObserver) error {
	informer, err := c.GetInformer(ctx, &corev1.Pod{}, ctrlcache.BlockUntilSynced(false))
	if err != nil {
		return fmt.Errorf("get pod informer: %w", err)
	}
	o.groups = c
	if _, err := informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    o.OnAdd,
		UpdateFunc: o.OnUpdate,
		DeleteFunc: o.OnDelete,
	}); err != nil {
		return fmt.Errorf("add pod event handler: %w", err)
	}
	return nil
}

func (o *MySQLPodLifecycleObserver) isElected() bool {
	if o.elected == nil {
		return true
	}
	select {
	case <-o.elected:
		return true
	default:
		return false
	}
}

// mysqlPodIdentity returns the namespace, group and site of a managed
// MySQL pod, and false for any other pod (a backup Job's has no site).
func mysqlPodIdentity(pod *corev1.Pod) (namespace, group, site string, ok bool) {
	l := pod.Labels
	if l[labelAppName] != "mysql" || l[labelManagedBy] != managerName {
		return "", "", "", false
	}
	group, site = l[v1beta1.FailoverGroupLabel], l[v1beta1.SiteLabel]
	if group == "" || site == "" {
		return "", "", "", false
	}
	return pod.Namespace, group, site, true
}

// mysqlContainerStatusOf returns the mysql container's status, or nil.
func mysqlContainerStatusOf(pod *corev1.Pod) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == mysqlContainerName {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

// terminatedKey identifies one terminated container instance.
func terminatedKey(t *corev1.ContainerStateTerminated, restartCount int32) string {
	if t.ContainerID != "" {
		return t.ContainerID
	}
	return "restart:" + strconv.Itoa(int(restartCount)) + ":" + t.FinishedAt.UTC().Format(time.RFC3339Nano)
}

// podRetired reports whether no topology manager owns the pod's series:
// its group is gone or being deleted, its site is no longer in the
// group's spec.sites, or it carries the group UID label of another
// incarnation of the group (a group deleted and created again under its
// name). A read that fails for another reason counts the pod.
func (o *MySQLPodLifecycleObserver) podRetired(pod *corev1.Pod, namespace, group, site string) bool {
	if o.groups == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var fg v1beta1.MysqlFailoverGroup
	err := o.groups.Get(ctx, types.NamespacedName{Namespace: namespace, Name: group}, &fg)
	if apierrors.IsNotFound(err) {
		return true
	}
	if err != nil {
		return false
	}
	if fg.DeletionTimestamp != nil {
		return true
	}
	if uid := pod.Labels[v1beta1.FailoverGroupUIDLabel]; uid != "" && uid != string(fg.UID) {
		return true
	}
	return !slices.ContainsFunc(fg.Spec.Sites, func(s v1beta1.SiteSpec) bool { return s.Name == site })
}

// entry returns the pod's record, creating it. o.mu must be held.
func (o *MySQLPodLifecycleObserver) entry(uid types.UID) *podSeen {
	s := o.seen[uid]
	if s == nil {
		s = &podSeen{}
		o.seen[uid] = s
	}
	return s
}

// OnAdd records the baseline of a pod the informer adds (at its start, or
// a new pod) and counts nothing.
func (o *MySQLPodLifecycleObserver) OnAdd(obj any) {
	if pod, ok := obj.(*corev1.Pod); ok {
		o.rememberBaseline(pod)
	}
}

// rememberBaseline records what pod's status shows as already over,
// without counting it: the mysql containers that ended, and the mysql
// container of a pod that is Ready.
func (o *MySQLPodLifecycleObserver) rememberBaseline(pod *corev1.Pod) {
	if _, _, _, ok := mysqlPodIdentity(pod); !ok {
		return
	}
	cs := mysqlContainerStatusOf(pod)
	if cs == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	seen := o.entry(pod.UID)
	if t := cs.LastTerminationState.Terminated; t != nil && cs.RestartCount > 0 {
		seen.rememberShutdown(terminatedKey(t, cs.RestartCount-1))
	}
	if t := cs.State.Terminated; t != nil {
		seen.rememberShutdown(terminatedKey(t, cs.RestartCount))
	}
	if ready := podConditionOf(pod, corev1.PodReady); ready != nil && ready.Status == corev1.ConditionTrue &&
		cs.State.Running != nil && cs.ContainerID != "" {
		seen.readyContainer = cs.ContainerID
	}
}

// shutdownEvent is one mysql container shutdown to count.
type shutdownEvent struct {
	trigger    string
	terminated *corev1.ContainerStateTerminated
	key        string
}

// OnUpdate counts the shutdowns and the Ready transition a pod update
// shows. An update that changes nothing (an informer resync) shows none.
func (o *MySQLPodLifecycleObserver) OnUpdate(oldObj, newObj any) {
	oldPod, ok1 := oldObj.(*corev1.Pod)
	newPod, ok2 := newObj.(*corev1.Pod)
	if !ok1 || !ok2 {
		return
	}
	namespace, group, site, ok := mysqlPodIdentity(newPod)
	if !ok {
		return
	}
	if !o.isElected() {
		o.rememberBaseline(newPod)
		return
	}
	newCS := mysqlContainerStatusOf(newPod)
	if newCS == nil {
		return
	}
	oldCS := mysqlContainerStatusOf(oldPod)

	var events []shutdownEvent
	// The current container ended: the pod is being deleted, failed
	// (eviction, node shutdown) or the container is about to restart.
	if t := newCS.State.Terminated; t != nil {
		key := terminatedKey(t, newCS.RestartCount)
		if oldCS == nil || oldCS.State.Terminated == nil || terminatedKey(oldCS.State.Terminated, oldCS.RestartCount) != key {
			trigger := metrics.ShutdownTriggerContainerRestart
			switch {
			case newPod.DeletionTimestamp != nil:
				trigger = metrics.ShutdownTriggerPodDeleted
			case newPod.Status.Phase == corev1.PodFailed:
				trigger = metrics.ShutdownTriggerPodFailed
			}
			events = append(events, shutdownEvent{trigger: trigger, terminated: t, key: key})
		}
	}
	// The container restarted in place: its previous instance ended.
	if t := newCS.LastTerminationState.Terminated; t != nil && oldCS != nil && newCS.RestartCount > oldCS.RestartCount {
		events = append(events, shutdownEvent{
			trigger: metrics.ShutdownTriggerContainerRestart, terminated: t, key: terminatedKey(t, newCS.RestartCount-1),
		})
	}

	readyAt, becameReady := readyTransition(oldPod, newPod)
	if len(events) == 0 && !becameReady {
		return
	}
	if o.podRetired(newPod, namespace, group, site) {
		return
	}

	o.mu.Lock()
	seen := o.entry(newPod.UID)
	var count []shutdownEvent
	for _, ev := range events {
		if seen.shutdownSeen(ev.key) {
			continue
		}
		seen.rememberShutdown(ev.key)
		count = append(count, ev)
	}
	var startToReady time.Duration
	observeReady := false
	if becameReady && newCS.State.Running != nil && !newCS.State.Running.StartedAt.IsZero() &&
		newCS.ContainerID != "" && seen.readyContainer != newCS.ContainerID {
		seen.readyContainer = newCS.ContainerID
		startToReady = readyAt.Sub(newCS.State.Running.StartedAt.Time)
		observeReady = startToReady >= 0 && startToReady <= maxStartToReady
	}
	o.mu.Unlock()

	for _, ev := range count {
		o.recordShutdown(newPod, namespace, group, site, ev.trigger, ev.terminated)
	}
	if observeReady {
		metrics.ObserveMySQLStartToReady(namespace, group, site, startToReady)
	}
}

// readyTransition returns when the pod became Ready, if this update is
// the one that made it Ready.
func readyTransition(oldPod, newPod *corev1.Pod) (time.Time, bool) {
	newReady := podConditionOf(newPod, corev1.PodReady)
	if newReady == nil || newReady.Status != corev1.ConditionTrue {
		return time.Time{}, false
	}
	if oldReady := podConditionOf(oldPod, corev1.PodReady); oldReady != nil && oldReady.Status == corev1.ConditionTrue {
		return time.Time{}, false
	}
	return newReady.LastTransitionTime.Time, !newReady.LastTransitionTime.IsZero()
}

// OnDelete counts a shutdown the pod's final state shows and no update
// did, and forgets the pod. A pod whose mysql container was still running
// in its last known state (a force delete, a lost node) is counted with
// outcome unknown: how it ended was never reported.
func (o *MySQLPodLifecycleObserver) OnDelete(obj any) {
	if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	o.mu.Lock()
	seen := o.seen[pod.UID]
	delete(o.seen, pod.UID)
	o.mu.Unlock()

	namespace, group, site, ok := mysqlPodIdentity(pod)
	if !ok || !o.isElected() {
		return
	}
	cs := mysqlContainerStatusOf(pod)
	if cs == nil {
		return
	}
	switch {
	case cs.State.Terminated != nil:
		key := terminatedKey(cs.State.Terminated, cs.RestartCount)
		if seen != nil && seen.shutdownSeen(key) {
			return
		}
		if o.podRetired(pod, namespace, group, site) {
			return
		}
		o.recordShutdown(pod, namespace, group, site, metrics.ShutdownTriggerPodDeleted, cs.State.Terminated)
	case cs.State.Running != nil:
		if o.podRetired(pod, namespace, group, site) {
			return
		}
		metrics.ObserveMySQLShutdown(namespace, group, site, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeUnknown, 0, false)
		o.logger.Warn("mysql container did not shut down cleanly",
			"fg", namespace+"/"+group, "site", site, "pod", pod.Name,
			"trigger", metrics.ShutdownTriggerPodDeleted, "outcome", metrics.ShutdownOutcomeUnknown)
	}
	// A container that is waiting (back-off) or never started has no
	// running mysqld to shut down.
}

// shutdownOutcome classifies how a mysql container ended. A SIGKILL is
// grace_expired only on a pod delete with a grace period and at the pod's
// deadline: the exit code alone does not say who killed it. The kubelet's
// final delete of a pod whose containers have stopped has grace 0 and moves
// the deadline to that request, so the object the informer's delete
// carries (DeletionGracePeriodSeconds 0) no longer shows the grace the
// container had; a SIGKILL seen only there is killed.
func shutdownOutcome(pod *corev1.Pod, trigger string, t *corev1.ContainerStateTerminated) string {
	switch {
	case t.Reason == "OOMKilled":
		return metrics.ShutdownOutcomeOOMKilled
	case t.ExitCode == 0:
		return metrics.ShutdownOutcomeClean
	case t.ExitCode == exitCodeSIGKILL || t.Signal == 9:
		if trigger == metrics.ShutdownTriggerPodDeleted && pod.DeletionTimestamp != nil &&
			pod.DeletionGracePeriodSeconds != nil && *pod.DeletionGracePeriodSeconds > 0 && !t.FinishedAt.IsZero() &&
			!t.FinishedAt.Time.Before(pod.DeletionTimestamp.Add(-shutdownDeadlineSkew)) {
			return metrics.ShutdownOutcomeGraceExpired
		}
		return metrics.ShutdownOutcomeKilled
	default:
		return metrics.ShutdownOutcomeError
	}
}

// shutdownDuration is the time from the pod's delete request (its
// deletion deadline less its grace period) to the container's exit, the
// preStop hook included. Only a pod delete with both times known has one.
func shutdownDuration(pod *corev1.Pod, trigger string, t *corev1.ContainerStateTerminated) (time.Duration, bool) {
	if trigger != metrics.ShutdownTriggerPodDeleted || pod.DeletionTimestamp == nil ||
		pod.DeletionGracePeriodSeconds == nil || t.FinishedAt.IsZero() {
		return 0, false
	}
	requested := pod.DeletionTimestamp.Add(-time.Duration(*pod.DeletionGracePeriodSeconds) * time.Second)
	d := t.FinishedAt.Sub(requested)
	if d < 0 {
		return 0, false
	}
	return d, true
}

func (o *MySQLPodLifecycleObserver) recordShutdown(pod *corev1.Pod, namespace, group, site, trigger string, t *corev1.ContainerStateTerminated) {
	outcome := shutdownOutcome(pod, trigger, t)
	d, haveDuration := shutdownDuration(pod, trigger, t)
	metrics.ObserveMySQLShutdown(namespace, group, site, trigger, outcome, d, haveDuration)
	if outcome == metrics.ShutdownOutcomeClean {
		return
	}
	attrs := []any{
		"fg", namespace + "/" + group, "site", site, "pod", pod.Name,
		"trigger", trigger, "outcome", outcome, "exitCode", t.ExitCode, "reason", t.Reason,
	}
	if haveDuration {
		attrs = append(attrs, "duration", d)
	}
	o.logger.Warn("mysql container did not shut down cleanly", attrs...)
}
