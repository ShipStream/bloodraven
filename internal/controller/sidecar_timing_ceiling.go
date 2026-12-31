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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/auxauth"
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

// groupPods lists the pods of fg's sites through reader.
func groupPods(ctx context.Context, reader client.Reader, fg *v1beta1.MysqlFailoverGroup) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(fg.Namespace),
		client.MatchingLabels{labelAppName: "mysql", labelInstance: fg.Name}); err != nil {
		return nil, err
	}
	if pods.Continue != "" {
		return nil, fmt.Errorf("incomplete pod list for group %s/%s", fg.Namespace, fg.Name)
	}
	return pods.Items, nil
}

// initialSidecarTiming is the record of a group that has none: the
// elementwise maximum of the spec and every live pod's sidecar timing, the
// witnesses every live pod's template allows, and legacyPossible (a pod
// may run a sidecar from before the record). Missing data never adopts the
// spec alone: a pod list that fails fails the initialisation.
func (r *MysqlFailoverGroupReconciler) initialSidecarTiming(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (*v1beta1.SidecarFenceTimingRecord, error) {
	pods, err := groupPods(ctx, r.uncachedReader(), fg)
	if err != nil {
		return nil, fmt.Errorf("list the group's pods: %w", err)
	}
	t, witnesses := specCeiling(fg)
	for i := range pods {
		p := &pods[i]
		if podTerminal(p) {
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

// podTerminal reports whether p's containers have all stopped for good
// (Succeeded or Failed, an evicted pod among them): it runs no mysqld and
// no sidecar, and pod garbage collection may keep it for long.
func podTerminal(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

// sidecarRunning reports whether p's sidecar container is running.
func sidecarRunning(p *corev1.Pod) bool {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == sidecarContainerName {
			return cs.State.Running != nil
		}
	}
	return false
}

// ceilingObservation is what the timing ceiling is decided on: the group's
// pods and its sites' Deployments (nil when missing), read through one
// reader, and the fence gate's evidence.
type ceilingObservation struct {
	pods        []corev1.Pod
	deployments map[string]*appsv1.Deployment
	gate        FenceGateView
	running     bool
}

// observeCeiling reads the group's pods and Deployments through reader.
func observeCeiling(ctx context.Context, reader client.Reader, fg *v1beta1.MysqlFailoverGroup, gate FenceGateView, running bool) (ceilingObservation, error) {
	obs := ceilingObservation{deployments: map[string]*appsv1.Deployment{}, gate: gate, running: running}
	pods, err := groupPods(ctx, reader, fg)
	if err != nil {
		return obs, fmt.Errorf("list the group's pods: %w", err)
	}
	obs.pods = pods
	for _, s := range fg.Spec.Sites {
		var d appsv1.Deployment
		err := reader.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, s.Name)}, &d)
		switch {
		case err == nil:
			obs.deployments[s.Name] = &d
		case apierrors.IsNotFound(err):
			obs.deployments[s.Name] = nil
		default:
			return obs, fmt.Errorf("read the Deployment of site %s: %w", s.Name, err)
		}
	}
	return obs, nil
}

// otherSites are fg's sites but site, sorted: the peers a site's sidecar
// template pings when it matches the spec.
func otherSites(fg *v1beta1.MysqlFailoverGroup, site string) []string {
	var out []string
	for _, s := range allSiteNames(fg) {
		if s != site {
			out = append(out, s)
		}
	}
	return out
}

// templateMatchesSpec reports whether a sidecar template of site runs the
// spec's timing, pings every other site, and mounts the aux token its
// reports are authenticated with.
func templateMatchesSpec(fg *v1beta1.MysqlFailoverGroup, site string, spec *corev1.PodSpec) bool {
	t, ok := sidecarTemplateOf(fg, spec)
	return ok && t.timing == sidecarFenceTiming(fg) && slices.Equal(t.peers, otherSites(fg, site)) && sidecarHasAuxToken(spec)
}

// sidecarHasAuxToken reports whether a pod spec's sidecar container
// mounts the projected aux token (auxauth.SidecarMountsAuxToken, the rule
// the operator's verifier binds a report with). A pod without it runs a
// template from before authenticated reports: its sidecar may be a legacy
// one, and cannot send an accepted report (legacyEvidence clause a).
func sidecarHasAuxToken(spec *corev1.PodSpec) bool {
	return auxauth.SidecarMountsAuxToken(spec)
}

// timingAtMost reports whether t is set and no part of it exceeds limit.
func timingAtMost(t, limit sidecar.FenceTiming) bool {
	return t != (sidecar.FenceTiming{}) && maxFenceTiming(limit, t) == limit
}

// ceilingSettle is whether the group has settled on the spec's sidecar
// timing (V3, V4): the record may be lowered to it, its witnesses widened
// to every site and legacyPossible cleared. hash is the settled spec hash;
// waiting says only the gate's evidence is missing (a report not heard
// yet, or a longer timing a pod that left reported, which ages out), so a
// later pass may settle without any watched object changing.
type ceilingSettle struct {
	settled bool
	hash    string
	waiting bool
}

// settleOf decides ceilingSettle. Every condition must hold:
//
//   - a topology manager runs the group (its gate is the evidence);
//   - every site's Deployment exists and its template's sidecar runs the
//     spec's timing and pings every other site;
//   - each site has exactly one pod that is not terminal (Succeeded or
//     Failed: an evicted pod runs nothing), no such pod is being deleted,
//     and none belongs to a site outside the spec;
//   - each of those pods runs its site's current spec hash and its own
//     sidecar env matches the spec;
//   - each of them sent an accepted report of fence protocol 3 or later
//     itself within the gate's window, with a timing no longer than the
//     spec's; every other pod the gate heard within the window (one that
//     left, or one the API no longer lists) did too, or ages out of the
//     window first; no pod the gate tracks reported a longer timing; and
//     no pod of the group asked without a report at a sidecar's cadence
//     within the window (a legacy sidecar, legacyCadence).
func settleOf(fg *v1beta1.MysqlFailoverGroup, obs ceilingObservation) ceilingSettle {
	if !obs.running {
		return ceilingSettle{}
	}
	specT := sidecarFenceTiming(fg)
	siteHashes := map[string]string{}
	for _, s := range fg.Spec.Sites {
		d := obs.deployments[s.Name]
		if d == nil || !templateMatchesSpec(fg, s.Name, &d.Spec.Template.Spec) {
			return ceilingSettle{}
		}
		siteHashes[s.Name] = d.Annotations[v1beta1.SpecHashAnnotation]
	}
	perSite := map[string]int{}
	listed := map[string]bool{}
	waiting := false
	v3 := func(gp FenceGatePod) bool {
		return gp.Protocol >= sidecar.FenceProtocolPodEvidence && timingAtMost(gp.Timing, specT)
	}
	for i := range obs.pods {
		p := &obs.pods[i]
		if podTerminal(p) {
			continue
		}
		site := p.Labels[v1beta1.SiteLabel]
		hash, known := siteHashes[site]
		if !known || p.DeletionTimestamp != nil || p.Annotations[v1beta1.SpecHashAnnotation] != hash ||
			!templateMatchesSpec(fg, site, &p.Spec) {
			return ceilingSettle{}
		}
		perSite[site]++
		listed[p.Name] = true
		if gp, heard := obs.gate.Pods[p.Name]; !heard || !v3(gp) {
			waiting = true
		}
	}
	for _, s := range fg.Spec.Sites {
		if perSite[s.Name] != 1 {
			return ceilingSettle{}
		}
	}
	for name, gp := range obs.gate.Pods {
		if !listed[name] && !v3(gp) {
			waiting = true
		}
	}
	if legacyCadence(obs) || (obs.gate.Reported != (sidecar.FenceTiming{}) && !timingAtMost(obs.gate.Reported, specT)) {
		waiting = true
	}
	if waiting {
		return ceilingSettle{waiting: true}
	}
	return ceilingSettle{settled: true, hash: groupSpecHash(siteHashes)}
}

// legacyCadence reports whether requests without a report are evidence of
// a legacy sidecar of the group (legacyEvidence clause b): a pod the API
// lists sent them from its own IP at a sidecar's cadence within the gate's
// window (FenceGateView.LegacyCadencePods). A request by hand (a runbook's
// curl), or requests from any client that is not a pod of the group (a
// monitoring job), are recorded nowhere.
func legacyCadence(obs ceilingObservation) bool {
	if len(obs.gate.LegacyCadencePods) == 0 {
		return false
	}
	listed := map[string]bool{}
	for i := range obs.pods {
		if !podTerminal(&obs.pods[i]) {
			listed[obs.pods[i].Name] = true
		}
	}
	for _, pod := range obs.gate.LegacyCadencePods {
		if listed[pod] {
			return true
		}
	}
	return false
}

// legacyEvidence reports positive evidence that a pod of the group runs a
// sidecar without the operator lease, by any of:
//
//   - (a) a listed pod that is not terminal whose sidecar container lacks
//     the aux token projection (a template from before authenticated
//     reports), at once: it may run a legacy sidecar, and cannot send an
//     accepted report. A terminating pod counts until it is terminal or
//     gone: its containers may still run, or its node may be unreachable
//     with them running;
//   - (b) requests with no report at all at a sidecar's cadence from a
//     listed pod's own IP (legacyCadence);
//   - (c) a running pod whose sidecar container runs, that the gate heard
//     of within the window (over SQL or a peer's relay) but that never
//     sent an accepted protocol 3 report of its own (not even one that
//     has aged out of the window since) and was not marked
//     unverifiedModern (an unaccepted protocol 3 report from its own IP)
//     within the window, or for its own incarnation (UID) at any time the
//     gate still remembers (a modern pod that went silent while the gate
//     still hears it over SQL is no legacy evidence), for longer than
//     grace since both the pod started and the gate began listening. A
//     pod the gate never heard is no evidence: silence (a pod
//     on a lost node, an evicted pod) says nothing about the sidecar it
//     runs.
func legacyEvidence(obs ceilingObservation, grace time.Duration, now time.Time) bool {
	for i := range obs.pods {
		p := &obs.pods[i]
		if !podTerminal(p) && !sidecarHasAuxToken(&p.Spec) {
			return true
		}
	}
	if !obs.running {
		return false
	}
	if legacyCadence(obs) {
		return true
	}
	if obs.gate.CoveredFor <= grace {
		return false
	}
	for i := range obs.pods {
		p := &obs.pods[i]
		if podTerminal(p) || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning || !sidecarRunning(p) {
			continue
		}
		gp, heard := obs.gate.Pods[p.Name]
		if !heard || gp.Authenticated || gp.UnverifiedModern || (gp.ModernUID != "" && gp.ModernUID == p.UID) {
			// Not heard (silence says nothing), a pod that sent an accepted
			// protocol 3 report, now or before its own reports aged out of
			// the window, or one whose unaccepted protocol 3 report came
			// from its own IP, within the window or, for this very pod
			// incarnation, before it: no legacy sidecar.
			continue
		}
		started := p.CreationTimestamp.Time
		if p.Status.StartTime != nil {
			started = p.Status.StartTime.Time
		}
		if now.Sub(started) > grace {
			return true
		}
	}
	return false
}

// sameCeilingRecord reports whether a and b record the same ceiling,
// whenever each was written (UpdatedAt aside).
func sameCeilingRecord(a, b *v1beta1.SidecarFenceTimingRecord) bool {
	return sameCeilingBound(a, b) && (a == nil || a.SettledSpecHash == b.SettledSpecHash)
}

// sameCeilingBound reports whether a and b bound the gate alike: the same
// timing, peers, witnesses and legacyPossible, whatever spec hash each
// settled on.
func sameCeilingBound(a, b *v1beta1.SidecarFenceTimingRecord) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.LeaseTimeout == b.LeaseTimeout && a.PeerCheckInterval == b.PeerCheckInterval && a.Peers == b.Peers &&
		slices.Equal(a.WitnessSites, b.WitnessSites) && a.LegacyPossible == b.LegacyPossible
}

// ceilingChange is what nextSidecarTiming changes in the record.
type ceilingChange int

const (
	ceilingUnchanged ceilingChange = iota
	// ceilingRaised: the timing raised, or the witnesses narrowed, only:
	// conservative even when decided from the cache.
	ceilingRaised
	// ceilingLegacySet: legacyPossible set again (with or without a raise).
	ceilingLegacySet
	// ceilingLowered: lowered to the settled spec record.
	ceilingLowered
)

// confirmed reports whether the change must be decided again on uncached
// reads before it is written (V28): lowering the record and changing
// legacyPossible do; a raise from the cache is conservative.
func (c ceilingChange) confirmed() bool { return c == ceilingLegacySet || c == ceilingLowered }

// nextSidecarTiming is the record cur becomes on obs (V3, V4, V5): raised to
// every timing a tracked pod reported, legacyPossible set again on positive
// evidence, and lowered to the spec record only once the group settled on
// it. It returns nil and ceilingUnchanged when the result records what cur
// does (UpdatedAt aside), so a settled record is never rewritten.
func nextSidecarTiming(fg *v1beta1.MysqlFailoverGroup, cur *v1beta1.SidecarFenceTimingRecord, obs ceilingObservation, now time.Time) (*v1beta1.SidecarFenceTimingRecord, ceilingChange, ceilingSettle) {
	settle := settleOf(fg, obs)
	if settle.settled {
		specT, witnesses := specCeiling(fg)
		next := &v1beta1.SidecarFenceTimingRecord{
			LeaseTimeout:      metav1.Duration{Duration: specT.LeaseTimeout},
			PeerCheckInterval: metav1.Duration{Duration: specT.CheckInterval},
			Peers:             int32(specT.Peers),
			WitnessSites:      witnesses,
			SettledSpecHash:   settle.hash,
			UpdatedAt:         metav1.NewTime(now.UTC().Truncate(time.Second)),
		}
		if sameCeilingRecord(next, cur) {
			return nil, ceilingUnchanged, settle
		}
		return next, ceilingLowered, settle
	}
	rec := cur
	change := ceilingUnchanged
	if obs.running && obs.gate.Reported != (sidecar.FenceTiming{}) {
		if raised, c := raiseRecord(rec, obs.gate.Reported, nil, now); c {
			rec, change = raised, ceilingRaised
		}
	}
	grace := ceilingLegacyGrace(fg, rec, obs)
	if !rec.LegacyPossible && legacyEvidence(obs, grace, now) {
		rec = rec.DeepCopy()
		rec.LegacyPossible, rec.SettledSpecHash = true, ""
		rec.UpdatedAt = metav1.NewTime(now.UTC().Truncate(time.Second))
		change = ceilingLegacySet
	}
	if change == ceilingUnchanged || sameCeilingRecord(rec, cur) {
		return nil, ceilingUnchanged, settle
	}
	return rec, change, settle
}

// ceilingLegacyGrace is how long a pod, and the gate, must have run before
// the absence of an accepted report from the pod counts (legacyEvidence
// clause c, unauthenticatedPods): two check intervals of the longest
// timing a sidecar may run, plus 30s.
func ceilingLegacyGrace(fg *v1beta1.MysqlFailoverGroup, rec *v1beta1.SidecarFenceTimingRecord, obs ceilingObservation) time.Duration {
	check := maxFenceTiming(maxFenceTiming(recordTiming(rec), sidecarFenceTiming(fg)), obs.gate.Reported)
	return 2*check.CheckInterval + 30*time.Second
}

// gateSignals is the half of maintainSidecarTiming that needs no write:
// from the cache, it hands the running gate the legacy evidence in memory
// and sets the group's authentication gauges and Warnings (auxSignals). It
// returns the observation, the change the record needs (written by
// maintainSidecarTiming, on a reconcile) and how soon to reconcile again.
// The aux signal sweeper runs it between reconciles too: nothing the
// reconciler watches changes when the gate's evidence does.
func (r *MysqlFailoverGroupReconciler) gateSignals(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, gate FenceGateView, running bool, now time.Time) (ceilingObservation, ceilingChange, time.Duration, error) {
	cached, err := observeCeiling(ctx, r.Client, fg, gate, running)
	if err != nil {
		return cached, ceilingUnchanged, 0, err
	}
	_, change, settle := nextSidecarTiming(fg, fg.Status.FenceGate.SidecarTiming, cached, now)
	requeue := time.Duration(0)
	if settle.waiting {
		requeue = ceilingSettleRequeue
	}
	// The gate uses the evidence at once, in memory, whether or not the
	// record can be written (status writes denied).
	grace := ceilingLegacyGrace(fg, fg.Status.FenceGate.SidecarTiming, cached)
	if running && r.Runner != nil {
		// Lease-only sidecars may never ask /active-site. Supply the
		// same API census to the startup check without another list.
		ev := LegacyEvidence{Evidence: legacyEvidence(cached, grace, now), Settled: settle.settled, GroupUID: fg.UID}
		ev.Listed = make([]ListedPod, 0, len(cached.pods))
		for i := range cached.pods {
			pod := &cached.pods[i]
			ev.Listed = append(ev.Listed, ListedPod{Site: pod.Labels[v1beta1.SiteLabel], Name: pod.Name, UID: pod.UID, Ending: pod.DeletionTimestamp != nil})
		}
		r.Runner.NoteLegacyEvidence(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, ev)
	}
	requeue = minPositiveDuration(requeue, r.auxSignals(fg, cached, grace, now))
	return cached, change, requeue, nil
}

// ceilingSettleRequeue is how soon a group whose ceiling waits only on the
// fence gate's evidence (ceilingSettle.waiting) is reconciled again:
// nothing the reconciler watches changes when a pod reports to the gate.
const ceilingSettleRequeue = 30 * time.Second

// maintainSidecarTiming keeps the ceiling between template writes: it
// initialises a missing record, raises it to every timing a pod the gate
// tracks reported, sets legacyPossible again on positive evidence of a
// legacy sidecar, and lowers the record to the spec once the group has
// settled on it (nextSidecarTiming). It decides from the cache and writes
// only a change: a lowering or a change of legacyPossible is decided again
// on uncached reads first (V28). A failure is logged and retried on the
// next reconcile; a missing record keeps the gate on its conservative
// defaults meanwhile. It returns when to reconcile again for a settle
// that waits only on the gate (0 for none).
func (r *MysqlFailoverGroupReconciler) maintainSidecarTiming(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) time.Duration {
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	log := r.ceilingLogger(nn)
	var gate FenceGateView
	running := false
	if r.Runner != nil {
		gate, running = r.Runner.FenceGateView(nn)
	}
	if fg.Status.FenceGate == nil || fg.Status.FenceGate.SidecarTiming == nil {
		initial, err := r.initialSidecarTiming(ctx, fg)
		if err != nil {
			log.Warn("fence gate timing ceiling not initialised", "error", err)
			return 0
		}
		written, err := r.updateSidecarTiming(ctx, nn, func(_ *v1beta1.MysqlFailoverGroup, cur *v1beta1.SidecarFenceTimingRecord) *v1beta1.SidecarFenceTimingRecord {
			if cur != nil {
				return nil
			}
			return initial
		})
		if err != nil {
			log.Warn("fence gate timing ceiling not maintained", "error", err)
			return 0
		}
		if written != nil {
			log.Info("fence gate timing ceiling raised", ceilingFields(written)...)
		}
		return 0
	}
	now := time.Now()
	cached, change, requeue, err := r.gateSignals(ctx, fg, gate, running, now)
	if err != nil {
		log.Warn("fence gate timing ceiling not maintained", "error", err)
		return 0
	}
	if change == ceilingUnchanged {
		return requeue
	}
	obs := cached
	if change.confirmed() {
		if obs, err = observeCeiling(ctx, r.uncachedReader(), fg, gate, running); err != nil {
			log.Warn("fence gate timing ceiling not maintained", "error", err)
			return requeue
		}
	}
	var applied ceilingChange
	var prev *v1beta1.SidecarFenceTimingRecord
	written, err := r.updateSidecarTiming(ctx, nn, func(fresh *v1beta1.MysqlFailoverGroup, cur *v1beta1.SidecarFenceTimingRecord) *v1beta1.SidecarFenceTimingRecord {
		applied, prev = ceilingUnchanged, cur.DeepCopy()
		if cur == nil {
			return nil
		}
		next, c, _ := nextSidecarTiming(fresh, cur, obs, now)
		if c.confirmed() && !change.confirmed() {
			// The fresh status asks for a change the cache did not: it is
			// decided on the next pass, from uncached reads.
			return nil
		}
		applied = c
		return next
	})
	if err != nil {
		log.Warn("fence gate timing ceiling not maintained", "error", err)
		return requeue
	}
	if written == nil {
		return requeue
	}
	if applied == ceilingLowered {
		if sameCeilingBound(prev, written) {
			// Only the settled spec hash moved (an image bump): the bound
			// the gate uses is unchanged, so nothing was lowered (N8).
			log.Debug("fence gate timing ceiling re-settled", append(ceilingFields(written), "settledSpecHash", written.SettledSpecHash)...)
			return 0
		}
		log.Info("fence gate timing ceiling lowered", ceilingFields(written)...)
		return 0
	}
	log.Info("fence gate timing ceiling raised", ceilingFields(written)...)
	return requeue
}
