package controller

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// The reconciler's signals of sidecar report authentication
// (plans/final.md §1.4 and §1.7), decided on the same pass that builds the
// timing ceiling's observation:
//
//   - bloodraven_fence_gate_unauthenticated_pods and the per-pod Warning
//     SidecarReportsUnauthenticated: listed pods whose sidecar mounts the
//     aux token and that sent no accepted report for longer than the
//     grace;
//   - bloodraven_aux_pod_ip_signal_available and the Warning
//     SidecarPodIPSignalUnavailable: the group's accepted requests come
//     from other addresses than their pods' IPs (D1-a3).

// auxEventInterval is how often a standing authentication Warning is
// repeated, per group (and per pod for SidecarReportsUnauthenticated).
const auxEventInterval = time.Hour

// auxSignalRequeue is how soon a group with a standing or pending
// authentication signal is reconciled again: a report reaching the gate
// changes nothing the reconciler watches.
const auxSignalRequeue = time.Minute

// auxEventLimiter remembers when each authentication Warning was last
// emitted, so a standing one repeats at most once per auxEventInterval.
type auxEventLimiter struct {
	mu   sync.Mutex
	last map[string]time.Time
}

// allow reports whether the Warning keyed key may be emitted at now, and
// records it when it may.
func (l *auxEventLimiter) allow(key string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.last == nil {
		l.last = make(map[string]time.Time)
	}
	if t, ok := l.last[key]; ok && now.Sub(t) < auxEventInterval {
		return false
	}
	l.last[key] = now
	return true
}

// forget drops the keys of a group with prefix that are not in keep, so a
// condition that ended and comes back is evented at once.
func (l *auxEventLimiter) forget(prefix string, keep map[string]bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for k := range l.last {
		if strings.HasPrefix(k, prefix) && !keep[k] {
			delete(l.last, k)
		}
	}
}

// unauthenticatedPod is a listed pod whose sidecar's reports have not been
// accepted for longer than the grace.
type unauthenticatedPod struct {
	name   string
	reason string
	since  time.Duration
}

// unauthenticatedPods are the listed pods, running with a running sidecar
// that mounts the aux token, whose latest accepted report is older than
// grace (or that never sent one), once both the pod and the gate have run
// longer than grace. Sorted by name.
func unauthenticatedPods(obs ceilingObservation, grace time.Duration, now time.Time) []unauthenticatedPod {
	if !obs.running || obs.gate.CoveredFor <= grace {
		return nil
	}
	var out []unauthenticatedPod
	for i := range obs.pods {
		p := &obs.pods[i]
		if podTerminal(p) || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning || !sidecarRunning(p) || !sidecarHasAuxToken(&p.Spec) {
			continue
		}
		started := p.CreationTimestamp.Time
		if p.Status.StartTime != nil {
			started = p.Status.StartTime.Time
		}
		if now.Sub(started) <= grace {
			continue
		}
		if ago, ok := obs.gate.AcceptedAgo[p.Name]; ok && ago <= grace {
			continue
		}
		u := unauthenticatedPod{name: p.Name, reason: "no report from the pod's own address", since: now.Sub(started)}
		if rj, ok := obs.gate.Rejected[p.Name]; ok {
			u.reason, u.since = rj.Reason, rj.For
		}
		if ago, ok := obs.gate.AcceptedAgo[p.Name]; ok && ago < u.since {
			u.since = ago
		}
		out = append(out, u)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// auxSignals sets the group's authentication gauges and emits its standing
// Warnings. It returns how soon to reconcile again (0 for no need).
func (r *MysqlFailoverGroupReconciler) auxSignals(fg *v1beta1.MysqlFailoverGroup, obs ceilingObservation, grace time.Duration, now time.Time) time.Duration {
	if !obs.running {
		return 0
	}
	limiter := r.auxEventLimiterOf()
	prefix := fg.Namespace + "/" + fg.Name + "/"
	keep := map[string]bool{}
	requeue := time.Duration(0)

	pods := unauthenticatedPods(obs, grace, now)
	metrics.FenceGateUnauthenticatedPods.WithLabelValues(fg.Namespace, fg.Name).Set(float64(len(pods)))
	for _, u := range pods {
		key := prefix + "unauthenticated/" + u.name
		keep[key] = true
		if limiter.allow(key, now) && r.Recorder != nil {
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventSidecarReportsUnauthenticated,
				"the sidecar of pod %s has sent no /active-site report the operator accepted for %s (latest reason: %s); its fence evidence does not count. "+
					"Check the pod's /status operatorReport, its aux token projection and the operator's tokenreviews permission",
				u.name, u.since.Round(time.Second), u.reason)
		}
	}
	if len(pods) > 0 || pendingUnauthenticated(obs, grace, now) {
		requeue = auxSignalRequeue
	}

	available := obs.gate.PodIPSignalAvailable
	v := 0.0
	if available {
		v = 1
	}
	metrics.AuxPodIPSignalAvailable.WithLabelValues(fg.Namespace, fg.Name).Set(v)
	if !available {
		key := prefix + "pod-ip-signal"
		keep[key] = true
		requeue = auxSignalRequeue
		if limiter.allow(key, now) && r.Recorder != nil {
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventSidecarPodIPSignalUnavailable,
				"%s",
				"nearly every accepted sidecar report of this group arrives from an address that is not its pod's IP (SNAT, a service mesh, or a proxy in spec.sidecar.operatorEndpoint): "+
					"during a group-wide authentication fault this group's unverified pods are treated as legacy (the labelled ~30s deadline path), because a forged protocol 3 report cannot be told apart")
		}
	}
	limiter.forget(prefix, keep)
	return requeue
}

// pendingUnauthenticated reports whether a listed pod with the aux token
// has no recent accepted report yet but is still within the grace: the
// signal may stand on a later pass.
func pendingUnauthenticated(obs ceilingObservation, grace time.Duration, now time.Time) bool {
	for i := range obs.pods {
		p := &obs.pods[i]
		if podTerminal(p) || p.DeletionTimestamp != nil || !sidecarHasAuxToken(&p.Spec) {
			continue
		}
		if ago, ok := obs.gate.AcceptedAgo[p.Name]; !ok || ago > grace {
			return true
		}
	}
	return false
}

// auxEventLimiterOf is the reconciler's authentication Warning limiter.
func (r *MysqlFailoverGroupReconciler) auxEventLimiterOf() *auxEventLimiter {
	r.auxEventsOnce.Do(func() { r.auxEvents = &auxEventLimiter{} })
	return r.auxEvents
}

// auxSignalSweepInterval is how often the leader re-evaluates every running
// group's authentication signals and in-memory legacy evidence between
// reconciles.
const auxSignalSweepInterval = 30 * time.Second

// auxSignalSweeper re-evaluates, on the leader, the fence gate's signals of
// every group whose topology manager runs (gateSignals): the authentication
// gauges and Warnings and the in-memory legacy evidence. A reconcile
// evaluates them too, but a settled, quiet group is reconciled only when
// something it watches changes, and nothing it watches changes when a
// sidecar's token stops being accepted or its requests start arriving
// through SNAT (gpt-auth F3). When the timing record needs a change, the
// sweeper enqueues the group so the reconcile writes it. It runs only on
// the leader (NeedLeaderElection) and returns when its context ends.
type auxSignalSweeper struct {
	r        *MysqlFailoverGroupReconciler
	enqueue  chan<- event.GenericEvent
	interval time.Duration
	now      func() time.Time
}

// NeedLeaderElection: the topology managers whose gates it reads run on
// the leader only.
func (s *auxSignalSweeper) NeedLeaderElection() bool { return true }

// Start sweeps every interval until ctx ends.
func (s *auxSignalSweeper) Start(ctx context.Context) error {
	interval := s.interval
	if interval <= 0 {
		interval = auxSignalSweepInterval
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			s.sweep(ctx)
		}
	}
}

// sweep evaluates every running group once.
func (s *auxSignalSweeper) sweep(ctx context.Context) {
	r := s.r
	if r.Runner == nil {
		return
	}
	var groups v1beta1.MysqlFailoverGroupList
	if err := r.List(ctx, &groups); err != nil {
		if r.Logger != nil {
			r.Logger.Warn("aux signal sweep: groups not listed", "error", err)
		}
		return
	}
	now := time.Now
	if s.now != nil {
		now = s.now
	}
	for i := range groups.Items {
		if ctx.Err() != nil {
			return
		}
		fg := &groups.Items[i]
		if fg.DeletionTimestamp != nil || fg.Status.FenceGate == nil || fg.Status.FenceGate.SidecarTiming == nil {
			continue
		}
		nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
		gate, running := r.Runner.FenceGateView(nn)
		if !running {
			continue
		}
		_, change, _, err := r.gateSignals(ctx, fg, gate, running, now())
		if err != nil {
			r.ceilingLogger(nn).Warn("aux signal sweep: group not evaluated", "error", err)
			continue
		}
		if change != ceilingUnchanged && s.enqueue != nil {
			select {
			case s.enqueue <- event.GenericEvent{Object: fg}:
			default:
				// The queue is full: the next sweep enqueues it again.
			}
		}
	}
}
