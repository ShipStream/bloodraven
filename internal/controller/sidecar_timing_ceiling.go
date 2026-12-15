package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The sidecar fence timing ceiling: status.fenceGate.sidecarTiming
// (plans/final.md §4.4). The fence gate waits the longest lease, check
// interval and peer count any sidecar of the group may still run with,
// and trusts only witness sites every running sidecar template pings. The
// group reconciler keeps that record:
//
//   - it raises it before it writes a Deployment whose sidecar timing or
//     peer list differs from the live one, and does not write the template
//     when the raise is not confirmed;
//   - it initialises a missing record from the spec and every live pod, with
//     legacyPossible set (a group upgraded from a release before the record
//     may still run sidecars without the operator lease);
//   - it lowers the record to the spec, and only then clears legacyPossible,
//     once every pod of the group runs the current template and has
//     reported fence protocol 3 itself;
//   - it sets legacyPossible again when a pod runs long enough to have
//     reported without reporting protocol 3.

// errSidecarTimingRecordFailed: the ceiling could not be raised before a
// sidecar template write; the write is held.
var errSidecarTimingRecordFailed = errors.New("the sidecar fence timing ceiling could not be recorded")

// fenceCeilingFromStatus is the fence gate's view of
// status.fenceGate.sidecarTiming (TopologyConfig.SidecarFenceCeiling,
// WitnessSites, LegacyPossible). With no record (a group upgraded from a
// release before it, or one the reconciler has not recorded yet) a legacy
// sidecar is possible and every site is a witness: the gate then never
// proves an old primary fenced from the lease rule. With a record, its
// witness list is taken literally (empty is none).
func fenceCeilingFromStatus(fg *v1beta1.MysqlFailoverGroup) (sidecar.FenceTiming, []string, bool) {
	var rec *v1beta1.SidecarFenceTimingRecord
	if fg.Status.FenceGate != nil {
		rec = fg.Status.FenceGate.SidecarTiming
	}
	if rec == nil {
		return sidecar.FenceTiming{}, nil, true
	}
	witnesses := append([]string{}, rec.WitnessSites...)
	return recordTiming(rec), witnesses, rec.LegacyPossible
}

func recordTiming(rec *v1beta1.SidecarFenceTimingRecord) sidecar.FenceTiming {
	return sidecar.FenceTiming{
		LeaseTimeout:  rec.LeaseTimeout.Duration,
		CheckInterval: rec.PeerCheckInterval.Duration,
		Peers:         int(rec.Peers),
	}
}

// sidecarTemplate is the fence timing and peer sites a sidecar container
// runs with, read from its env.
type sidecarTemplate struct {
	timing sidecar.FenceTiming
	peers  []string
}

// sidecarTemplateOf reads the sidecar container's LEASE_TIMEOUT,
// PEER_CHECK_INTERVAL and PEER_ADDRESSES, clamped as the sidecar clamps
// them, and maps the peer addresses to fg's sites. ok is false when the
// pod spec has no sidecar container.
func sidecarTemplateOf(fg *v1beta1.MysqlFailoverGroup, spec *corev1.PodSpec) (sidecarTemplate, bool) {
	var c *corev1.Container
	for i := range spec.Containers {
		if spec.Containers[i].Name == sidecarContainerName {
			c = &spec.Containers[i]
		}
	}
	if c == nil {
		return sidecarTemplate{}, false
	}
	env := map[string]string{}
	for _, e := range c.Env {
		env[e.Name] = e.Value
	}
	lease, _ := time.ParseDuration(env["LEASE_TIMEOUT"])
	interval, _ := time.ParseDuration(env["PEER_CHECK_INTERVAL"])
	if lease <= 0 {
		lease = defaultSidecarLeaseTimeout
	}
	if interval <= 0 {
		interval = defaultSidecarPeerCheckInterval
	}
	bySite := map[string]string{}
	for _, s := range fg.Spec.Sites {
		bySite[fmt.Sprintf("%s:%d", internalSiteServiceHost(fg.Name, s.Name, fg.Namespace), sidecarPort)] = s.Name
	}
	var t sidecarTemplate
	n := 0
	for _, addr := range strings.Split(env["PEER_ADDRESSES"], ",") {
		addr = strings.TrimSpace(addr)
		if addr == "" {
			continue
		}
		n++
		if site, ok := bySite[addr]; ok {
			t.peers = append(t.peers, site)
		}
	}
	sort.Strings(t.peers)
	t.timing = sidecar.NewFenceTiming(lease, interval, n)
	return t, true
}

// witnessesAllowedBy narrows witnesses to the sites a template of site
// pings: a site the template does not ping cannot vouch for that site's
// pods. The template's own site stays (it is not its own witness).
func witnessesAllowedBy(witnesses []string, site string, t sidecarTemplate) []string {
	out := []string{}
	for _, w := range witnesses {
		if w == site || slices.Contains(t.peers, w) {
			out = append(out, w)
		}
	}
	return out
}

// allSiteNames are fg's sites, sorted.
func allSiteNames(fg *v1beta1.MysqlFailoverGroup) []string {
	out := make([]string, 0, len(fg.Spec.Sites))
	for _, s := range fg.Spec.Sites {
		out = append(out, s.Name)
	}
	sort.Strings(out)
	return out
}

// specCeiling is the record the spec alone gives: its timing, every site a
// witness.
func specCeiling(fg *v1beta1.MysqlFailoverGroup) (sidecar.FenceTiming, []string) {
	return sidecarFenceTiming(fg), allSiteNames(fg)
}

// raiseRecord is rec raised to t with its witnesses narrowed to w (nil
// keeps them), and whether it changed.
func raiseRecord(rec *v1beta1.SidecarFenceTimingRecord, t sidecar.FenceTiming, w []string, now time.Time) (*v1beta1.SidecarFenceTimingRecord, bool) {
	out := rec.DeepCopy()
	cur := recordTiming(rec)
	m := maxFenceTiming(cur, t)
	changed := m != cur
	out.LeaseTimeout = metav1.Duration{Duration: m.LeaseTimeout}
	out.PeerCheckInterval = metav1.Duration{Duration: m.CheckInterval}
	out.Peers = int32(m.Peers)
	if w != nil {
		narrowed := []string{}
		for _, s := range rec.WitnessSites {
			if slices.Contains(w, s) {
				narrowed = append(narrowed, s)
			}
		}
		if !slices.Equal(narrowed, rec.WitnessSites) && !(len(narrowed) == 0 && len(rec.WitnessSites) == 0) {
			out.WitnessSites = narrowed
			changed = true
		}
	}
	if changed {
		out.SettledSpecHash = ""
		out.UpdatedAt = metav1.NewTime(now.UTC().Truncate(time.Second))
	}
	return out, changed
}

func (r *MysqlFailoverGroupReconciler) ceilingLogger(nn types.NamespacedName) *slog.Logger {
	l := r.Logger
	if l == nil {
		l = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return l.With("fg", nn.String())
}

func ceilingFields(rec *v1beta1.SidecarFenceTimingRecord) []any {
	return []any{"leaseTimeout", rec.LeaseTimeout.Duration.String(), "peerCheckInterval", rec.PeerCheckInterval.Duration.String(),
		"peers", rec.Peers, "witnessSites", rec.WitnessSites, "legacyPossible", rec.LegacyPossible}
}

// updateSidecarTiming applies change to the live record and writes it with
// a status Update conditioned on the object's resourceVersion, so it never
// replaces another writer's status (the topology merge's fields are left
// as read). change returns nil to write nothing. It returns the record
// the API server accepted (nil when nothing was written).
func (r *MysqlFailoverGroupReconciler) updateSidecarTiming(ctx context.Context, nn types.NamespacedName,
	change func(fg *v1beta1.MysqlFailoverGroup, rec *v1beta1.SidecarFenceTimingRecord) *v1beta1.SidecarFenceTimingRecord) (*v1beta1.SidecarFenceTimingRecord, error) {
	var reader client.Reader = r.Client
	if r.APIReader != nil {
		reader = r.APIReader
	}
	var written *v1beta1.SidecarFenceTimingRecord
	err := k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		written = nil
		var fresh v1beta1.MysqlFailoverGroup
		if err := reader.Get(ctx, nn, &fresh); err != nil {
			return err
		}
		var cur *v1beta1.SidecarFenceTimingRecord
		if fresh.Status.FenceGate != nil {
			cur = fresh.Status.FenceGate.SidecarTiming
		}
		next := change(&fresh, cur)
		if next == nil {
			return nil
		}
		if fresh.Status.FenceGate == nil {
			fresh.Status.FenceGate = &v1beta1.FenceGateStatus{}
		}
		fresh.Status.FenceGate.SidecarTiming = next
		if err := r.Client.Status().Update(ctx, &fresh); err != nil {
			return err
		}
		if fresh.Status.FenceGate != nil && fresh.Status.FenceGate.SidecarTiming != nil {
			written = fresh.Status.FenceGate.SidecarTiming.DeepCopy()
		}
		return nil
	})
	return written, err
}

// raiseSidecarTimingForTemplate raises the ceiling before a Deployment
// write of site whose sidecar template (the rendered next) differs from the
// live one in its timing or its peers. It returns
// errSidecarTimingRecordFailed when the raise is not confirmed: the
// template must not be written. A record that is missing is initialised
// first (initialSidecarTiming).
func (r *MysqlFailoverGroupReconciler) raiseSidecarTimingForTemplate(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string,
	live *appsv1.Deployment, next *appsv1.Deployment) error {
	nextT, ok := sidecarTemplateOf(fg, &next.Spec.Template.Spec)
	if !ok {
		return nil
	}
	if live != nil {
		if liveT, ok := sidecarTemplateOf(fg, &live.Spec.Template.Spec); ok && liveT.timing == nextT.timing && slices.Equal(liveT.peers, nextT.peers) {
			return nil
		}
	}
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	log := r.ceilingLogger(nn)
	var initial *v1beta1.SidecarFenceTimingRecord
	if fg.Status.FenceGate == nil || fg.Status.FenceGate.SidecarTiming == nil {
		var err error
		if initial, err = r.initialSidecarTiming(ctx, fg); err != nil {
			return r.sidecarTimingHeld(fg, log, err)
		}
	}
	written, err := r.updateSidecarTiming(ctx, nn, func(fresh *v1beta1.MysqlFailoverGroup, cur *v1beta1.SidecarFenceTimingRecord) *v1beta1.SidecarFenceTimingRecord {
		base := cur
		if base == nil {
			base = initial
			if base == nil {
				return nil
			}
		}
		raised, changed := raiseRecord(base, nextT.timing, witnessesAllowedBy(base.WitnessSites, site, nextT), time.Now())
		if !changed && cur != nil {
			return nil
		}
		return raised
	})
	if err != nil {
		return r.sidecarTimingHeld(fg, log, err)
	}
	if written != nil {
		log.Info("fence gate timing ceiling raised", ceilingFields(written)...)
	}
	return nil
}

// sidecarTimingHeld logs and events a held template write.
func (r *MysqlFailoverGroupReconciler) sidecarTimingHeld(fg *v1beta1.MysqlFailoverGroup, log *slog.Logger, err error) error {
	log.Warn("sidecar template update held: the fence timing ceiling could not be recorded", "error", err)
	if r.Recorder != nil {
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventSidecarFenceTimingRecordFailed,
			"sidecar template update held: the fence timing ceiling (status.fenceGate.sidecarTiming) could not be recorded: %v", err)
	}
	return fmt.Errorf("%w: %v", errSidecarTimingRecordFailed, err)
}

// groupPods lists the pods of fg's sites.
func (r *MysqlFailoverGroupReconciler) groupPods(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) ([]corev1.Pod, error) {
	var reader client.Reader = r.Client
	if r.APIReader != nil {
		reader = r.APIReader
	}
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(fg.Namespace),
		client.MatchingLabels{labelAppName: "mysql", labelInstance: fg.Name}); err != nil {
		return nil, err
	}
	return pods.Items, nil
}

// initialSidecarTiming is the record of a group that has none: the
// elementwise maximum of the spec and every live pod's sidecar timing, the
// witnesses every live pod's template allows, and legacyPossible (a pod
// may run a sidecar from before the record). Missing data never adopts the
// spec alone: a pod list that fails fails the initialisation.
func (r *MysqlFailoverGroupReconciler) initialSidecarTiming(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (*v1beta1.SidecarFenceTimingRecord, error) {
	pods, err := r.groupPods(ctx, fg)
	if err != nil {
		return nil, fmt.Errorf("list the group's pods: %w", err)
	}
	t, witnesses := specCeiling(fg)
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		pt, ok := sidecarTemplateOf(fg, &p.Spec)
		if !ok {
			continue
		}
		t = maxFenceTiming(t, pt.timing)
		witnesses = witnessesAllowedBy(witnesses, p.Labels[v1beta1.SiteLabel], pt)
	}
	return &v1beta1.SidecarFenceTimingRecord{
		LeaseTimeout:      metav1.Duration{Duration: t.LeaseTimeout},
		PeerCheckInterval: metav1.Duration{Duration: t.CheckInterval},
		Peers:             int32(t.Peers),
		WitnessSites:      witnesses,
		LegacyPossible:    true,
		UpdatedAt:         metav1.NewTime(time.Now().UTC().Truncate(time.Second)),
	}, nil
}

// groupSpecHash is the settled hash of a group: each site's spec hash, in
// site order.
func groupSpecHash(siteHashes map[string]string) string {
	sites := make([]string, 0, len(siteHashes))
	for s := range siteHashes {
		sites = append(sites, s)
	}
	sort.Strings(sites)
	h := sha256.New()
	for _, s := range sites {
		fmt.Fprintf(h, "%s=%s\n", s, siteHashes[s])
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// maintainSidecarTiming keeps the ceiling between template writes: it
// initialises a missing record, raises it to every timing a sidecar
// reported to the running topology manager, sets legacyPossible again for
// a pod that has run long enough without reporting fence protocol 3, and
// lowers the record to the spec once the group has settled on it. A
// failure is logged and retried on the next reconcile; a missing record
// keeps the gate on its conservative defaults meanwhile.
func (r *MysqlFailoverGroupReconciler) maintainSidecarTiming(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) {
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	log := r.ceilingLogger(nn)
	pods, err := r.groupPods(ctx, fg)
	if err != nil {
		log.Warn("fence gate timing ceiling not maintained: could not list the group's pods", "error", err)
		return
	}
	var protocols map[string]int
	var coverage time.Time
	running := false
	var reported sidecar.FenceTiming
	if r.Runner != nil {
		protocols, coverage, running = r.Runner.FenceGatePodProtocols(nn)
		reported, _ = r.Runner.FenceGateReportedTiming(nn)
	}
	var initial *v1beta1.SidecarFenceTimingRecord
	if fg.Status.FenceGate == nil || fg.Status.FenceGate.SidecarTiming == nil {
		if initial, err = r.initialSidecarTiming(ctx, fg); err != nil {
			log.Warn("fence gate timing ceiling not initialised", "error", err)
			return
		}
	}
	// The spec hash every pod must run before the record is lowered: the
	// live Deployment's.
	siteHashes := map[string]string{}
	for _, s := range fg.Spec.Sites {
		var d appsv1.Deployment
		if err := r.Client.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, s.Name)}, &d); err != nil {
			siteHashes = nil
			break
		}
		siteHashes[s.Name] = d.Annotations[v1beta1.SpecHashAnnotation]
	}
	now := time.Now()
	var lowered bool
	written, err := r.updateSidecarTiming(ctx, nn, func(fresh *v1beta1.MysqlFailoverGroup, cur *v1beta1.SidecarFenceTimingRecord) *v1beta1.SidecarFenceTimingRecord {
		lowered = false
		rec := cur
		changed := false
		if rec == nil {
			if initial == nil {
				return nil
			}
			rec, changed = initial.DeepCopy(), true
		}
		if reported != (sidecar.FenceTiming{}) {
			var c bool
			if rec, c = raiseRecord(rec, reported, nil, now); c {
				changed = true
			}
		}
		check := maxFenceTiming(maxFenceTiming(recordTiming(rec), sidecarFenceTiming(fresh)), reported)
		grace := 2*check.CheckInterval + 30*time.Second
		settled := running && siteHashes != nil && len(pods) == len(fresh.Spec.Sites)
		for i := range pods {
			p := &pods[i]
			site := p.Labels[v1beta1.SiteLabel]
			proto, heard := protocols[p.Name]
			reportedV3 := heard && proto >= sidecar.FenceProtocolPodEvidence
			if !reportedV3 {
				settled = false
			}
			if siteHashes == nil || p.Annotations[v1beta1.SpecHashAnnotation] != siteHashes[site] || p.DeletionTimestamp != nil {
				settled = false
			}
			// A pod that ran long enough to have reported (and the
			// manager has listened that long) without reporting protocol 3
			// itself may run a sidecar without the operator lease.
			started := p.CreationTimestamp.Time
			if p.Status.StartTime != nil {
				started = p.Status.StartTime.Time
			}
			if running && !reportedV3 && !rec.LegacyPossible && p.DeletionTimestamp == nil &&
				now.Sub(started) > grace && now.Sub(coverage) > grace {
				rec = rec.DeepCopy()
				rec.LegacyPossible, rec.SettledSpecHash = true, ""
				rec.UpdatedAt = metav1.NewTime(now.UTC().Truncate(time.Second))
				changed = true
			}
		}
		if settled {
			specT, witnesses := specCeiling(fresh)
			hash := groupSpecHash(siteHashes)
			if recordTiming(rec) != specT || !slices.Equal(rec.WitnessSites, witnesses) || rec.LegacyPossible || rec.SettledSpecHash != hash {
				rec = &v1beta1.SidecarFenceTimingRecord{
					LeaseTimeout:      metav1.Duration{Duration: specT.LeaseTimeout},
					PeerCheckInterval: metav1.Duration{Duration: specT.CheckInterval},
					Peers:             int32(specT.Peers),
					WitnessSites:      witnesses,
					SettledSpecHash:   hash,
					UpdatedAt:         metav1.NewTime(now.UTC().Truncate(time.Second)),
				}
				changed, lowered = true, true
			}
		}
		if !changed {
			return nil
		}
		return rec
	})
	if err != nil {
		log.Warn("fence gate timing ceiling not maintained", "error", err)
		return
	}
	if written == nil {
		return
	}
	if lowered {
		log.Info("fence gate timing ceiling lowered", ceilingFields(written)...)
	} else {
		log.Info("fence gate timing ceiling raised", ceilingFields(written)...)
	}
}
