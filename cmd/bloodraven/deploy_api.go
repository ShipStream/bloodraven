package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/metrics"
	authv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	authclient "k8s.io/client-go/kubernetes/typed/authentication/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type deployIdentity struct {
	namespace, serviceAccount string
	expires                   time.Time
}

type deployAPI struct {
	reader   client.Reader
	reviews  authclient.TokenReviewInterface
	leases   *controller.DeploymentLeaseManager
	leader   func() bool
	logger   *slog.Logger
	audience string
	now      func() time.Time
	mu       sync.Mutex
	tokens   map[[32]byte]deployIdentity
	// activeSample returns the topology manager's latest sample of the
	// group's active site (TopologyManagerRunner.ActiveSiteSample). Nil
	// serves the sample in status.sites[] only.
	activeSample func(types.NamespacedName) (controller.ActiveSiteSample, bool)
}

func newDeployAPI(reader client.Reader, reviews authclient.TokenReviewInterface, leases *controller.DeploymentLeaseManager, leader func() bool, logger *slog.Logger, audience string) *deployAPI {
	if audience == "" {
		audience = "bloodraven-deploy"
	}
	return &deployAPI{reader: reader, reviews: reviews, leases: leases, leader: leader, logger: logger, audience: audience, now: time.Now, tokens: make(map[[32]byte]deployIdentity)}
}

func (h *deployAPI) authenticate(ctx context.Context, header string) (deployIdentity, bool) {
	parts := strings.Fields(header)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || len(parts[1]) > 16384 {
		return deployIdentity{}, false
	}
	hash := sha256.Sum256([]byte(parts[1]))
	h.mu.Lock()
	identity, ok := h.tokens[hash]
	h.mu.Unlock()
	if ok && h.now().Before(identity.expires) {
		return identity, true
	}
	review, err := h.reviews.Create(ctx, &authv1.TokenReview{Spec: authv1.TokenReviewSpec{Token: parts[1], Audiences: []string{h.audience}}}, metav1.CreateOptions{})
	if err != nil || !review.Status.Authenticated || review.Status.Error != "" || !slices.Contains(review.Status.Audiences, h.audience) {
		return deployIdentity{}, false
	}
	name := strings.Split(review.Status.User.Username, ":")
	if len(name) != 4 || name[0] != "system" || name[1] != "serviceaccount" || len(validation.IsDNS1123Label(name[2])) != 0 || len(validation.IsDNS1123Subdomain(name[3])) != 0 {
		return deployIdentity{}, false
	}
	identity = deployIdentity{namespace: name[2], serviceAccount: name[3], expires: h.now().Add(15 * time.Second)}
	h.mu.Lock()
	for key, entry := range h.tokens {
		if !h.now().Before(entry.expires) {
			delete(h.tokens, key)
		}
	}
	// Bound retained credentials without letting untrusted tokens evict reviews.
	if len(h.tokens) < 1024 {
		h.tokens[hash] = identity
	}
	h.mu.Unlock()
	return identity, true
}

func deployJSON(w http.ResponseWriter, status int, value any) {
	w.WriteHeader(status)
	if value != nil {
		_ = json.NewEncoder(w).Encode(value)
	}
}

func deployError(w http.ResponseWriter, err error) {
	var leaseErr *controller.DeploymentLeaseError
	if errors.As(err, &leaseErr) {
		if leaseErr.Code == "held" && leaseErr.Holder != nil {
			deployJSON(w, leaseErr.Status, map[string]any{"error": "held", "holder": map[string]any{"operationId": leaseErr.Holder.OperationID, "instance": leaseErr.Holder.Instance, "expiresAt": leaseErr.Holder.ExpiresAt}})
			return
		}
		deployJSON(w, leaseErr.Status, leaseErr)
		return
	}
	deployJSON(w, 503, map[string]string{"error": "unavailable"})
}

func deployDecode(w http.ResponseWriter, r *http.Request, value any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(value)
	if err == nil {
		var extra any
		err = dec.Decode(&extra)
		if err == io.EOF {
			return true
		}
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		deployJSON(w, 413, map[string]string{"error": "request_too_large"})
	} else {
		deployJSON(w, 400, map[string]string{"error": "invalid_request"})
	}
	return false
}

func (h *deployAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := h.now()
	sw := &statusRecorder{ResponseWriter: w, status: 200}
	w = sw
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	handler, group, instance, namespace, operationID := "notfound", "", "", "", ""
	defer func() {
		duration := h.now().Sub(start)
		h.logger.Info("deploy api", "handler", handler, "group", group, "instance", instance, "namespace", namespace, "operationId", operationID, "status", sw.status, "duration_ms", duration.Milliseconds())
		metrics.HTTPRequestsTotal.WithLabelValues("deploy", handler, auxMetricMethod(r.Method), metrics.StatusClass(sw.status)).Inc()
		metrics.HTTPRequestDurationSeconds.WithLabelValues("deploy", handler, auxMetricMethod(r.Method)).Observe(duration.Seconds())
	}()
	if !h.leader() {
		deployJSON(w, 503, map[string]string{"error": "not_leader"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	identity, ok := h.authenticate(ctx, r.Header.Get("Authorization"))
	if !ok {
		deployJSON(w, 401, map[string]string{"error": "unauthorized"})
		return
	}
	path := strings.Split(strings.TrimPrefix(r.URL.Path, "/deploy/v1/"), "/")
	if len(path) < 2 || path[0] != "groups" || len(validation.IsDNS1123Subdomain(path[1])) != 0 {
		deployJSON(w, 404, map[string]string{"error": "not_found"})
		return
	}
	group = path[1]
	kind := ""
	switch {
	case len(path) == 2:
		handler = "group"
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			deployJSON(w, 405, map[string]string{"error": "method_not_allowed"})
			return
		}
	case len(path) == 3 && path[2] == "leases":
		handler = "grant"
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			deployJSON(w, 405, map[string]string{"error": "method_not_allowed"})
			return
		}
	case len(path) == 5 && path[2] == "leases":
		kind, operationID = path[3], path[4]
		handler = "renew"
		if r.Method == http.MethodDelete {
			handler = "release"
		} else if r.Method != http.MethodPut {
			w.Header().Set("Allow", "PUT, DELETE")
			deployJSON(w, 405, map[string]string{"error": "method_not_allowed"})
			return
		}
		if (kind != "migration" && kind != "failover-hold") || len(operationID) == 0 || len(operationID) > 128 {
			deployJSON(w, 400, map[string]string{"error": "invalid_request"})
			return
		}
	default:
		deployJSON(w, 404, map[string]string{"error": "not_found"})
		return
	}
	var req struct {
		Kind        string `json:"kind"`
		OperationID string `json:"operationId"`
		Instance    string `json:"instance"`
		TTLSeconds  int    `json:"ttlSeconds"`
	}
	if handler == "grant" {
		if !deployDecode(w, r, &req) {
			return
		}
		kind, operationID, instance = req.Kind, req.OperationID, req.Instance
		if (kind != "migration" && kind != "failover-hold") || len(operationID) == 0 || len(operationID) > 128 || len(validation.IsDNS1123Subdomain(instance)) != 0 {
			deployJSON(w, 400, map[string]string{"error": "invalid_request"})
			return
		}
	}
	// Resolve the namespace through authorization, never through group existence.
	var databases v1beta1.MysqlDatabaseList
	if err := h.reader.List(ctx, &databases); err != nil {
		deployError(w, err)
		return
	}
	var namespaces []string
	instancesByNamespace := map[string][]string{}
	for _, db := range databases.Items {
		if !db.DeletionTimestamp.IsZero() || db.Spec.FailoverGroupRef.Name != group || (instance != "" && db.Name != instance) {
			continue
		}
		for _, caller := range db.Spec.DeploymentClients {
			if caller.Namespace != identity.namespace || caller.ServiceAccount != identity.serviceAccount {
				continue
			}
			if _, seen := instancesByNamespace[db.Namespace]; !seen {
				namespaces = append(namespaces, db.Namespace)
			}
			instancesByNamespace[db.Namespace] = append(instancesByNamespace[db.Namespace], db.Name)
		}
	}
	if len(namespaces) == 0 {
		if handler == "grant" {
			metrics.DeployLeaseGrantsTotal.WithLabelValues("", kind, "unauthorized").Inc()
		}
		deployJSON(w, 403, map[string]string{"error": "forbidden"})
		return
	}
	var fg *v1beta1.MysqlFailoverGroup
	groupNamespace := ""
	if len(namespaces) == 1 {
		groupNamespace = namespaces[0]
		fg = &v1beta1.MysqlFailoverGroup{}
		if err := h.reader.Get(ctx, types.NamespacedName{Namespace: groupNamespace, Name: group}, fg); err != nil {
			deployError(w, err)
			return
		}
	} else {
		// A MysqlDatabase can name any group, so a database in a namespace
		// without that group must not make the caller's real one ambiguous.
		for _, ns := range namespaces {
			candidate := &v1beta1.MysqlFailoverGroup{}
			if err := h.reader.Get(ctx, types.NamespacedName{Namespace: ns, Name: group}, candidate); apierrors.IsNotFound(err) {
				continue
			} else if err != nil {
				deployError(w, err)
				return
			}
			if fg != nil {
				deployJSON(w, 403, map[string]string{"error": "forbidden"})
				return
			}
			fg, groupNamespace = candidate, ns
		}
		if fg == nil {
			deployJSON(w, 403, map[string]string{"error": "forbidden"})
			return
		}
	}
	instances := instancesByNamespace[groupNamespace]
	if len(instances) == 1 {
		instance = instances[0]
	}
	namespace = groupNamespace
	if !h.leader() {
		deployJSON(w, 503, map[string]string{"error": "not_leader"})
		return
	}
	switch handler {
	case "group":
		fresh, leases, err := h.leases.Snapshot(ctx, fg)
		if err != nil {
			deployError(w, err)
			return
		}
		reason, waived := h.leases.AdmissionReason(fresh)
		response := deployGroupResponse(fresh, leases, reason, waived)
		var live *controller.ActiveSiteSample
		if h.activeSample != nil {
			if s, ok := h.activeSample(client.ObjectKeyFromObject(fresh)); ok {
				live = &s
			}
		}
		response["activeSiteObservation"] = activeSiteObservation(fresh, live)
		deployJSON(w, 200, response)
	case "grant":
		result, err := h.leases.Grant(ctx, fg, kind, operationID, instance, identity.namespace, identity.serviceAccount, req.TTLSeconds)
		if err != nil {
			deployError(w, err)
			return
		}
		deployJSON(w, result.Status, map[string]any{"kind": result.Kind, "operationId": result.OperationID, "token": result.Token, "expiresAt": result.ExpiresAt, "topologyGeneration": result.TopologyGeneration})
	case "renew", "release":
		var renewal struct {
			Token      string `json:"token"`
			TTLSeconds int    `json:"ttlSeconds"`
		}
		if handler == "renew" {
			if !deployDecode(w, r, &renewal) {
				return
			}
		} else {
			renewal.Token = r.Header.Get("X-Lease-Token")
		}
		var err error
		var result controller.DeploymentLeaseResult
		for _, candidate := range instances {
			if handler == "renew" {
				result, err = h.leases.Renew(ctx, fg, kind, operationID, candidate, identity.namespace, identity.serviceAccount, renewal.Token, renewal.TTLSeconds)
			} else {
				err = h.leases.Release(ctx, fg, kind, operationID, candidate, identity.namespace, identity.serviceAccount, renewal.Token)
			}
			var leaseErr *controller.DeploymentLeaseError
			if !errors.As(err, &leaseErr) || leaseErr.Code != "token_mismatch" {
				instance = candidate
				break
			}
		}
		if err != nil {
			deployError(w, err)
			return
		}
		if handler == "release" {
			deployJSON(w, 204, nil)
		} else {
			deployJSON(w, 200, map[string]any{"expiresAt": result.ExpiresAt, "topologyGeneration": result.TopologyGeneration})
		}
	}
}

// deployGroupResponse is the GET body. waived is nonActiveRecovery: the
// sites whose recovery spec.deployment.admitDuringNonActiveRecovery waived,
// served as an empty list rather than null when there are none.
func deployGroupResponse(fg *v1beta1.MysqlFailoverGroup, leases []controller.DeploymentLeaseView, reason string, waived []controller.NonActiveSiteRecovery) map[string]any {
	if waived == nil {
		waived = []controller.NonActiveSiteRecovery{}
	}
	ready := apimeta.IsStatusConditionTrue(fg.Status.Conditions, v1beta1.ConditionReady)
	degraded := ""
	if c := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionDegraded); c != nil && c.Status == metav1.ConditionTrue {
		degraded = c.Reason
	}
	// replicationRunning: every non-active spec site has a status entry
	// whose replication is Healthy or Lagging (and no other non-active
	// entry reports otherwise). Lag is reported separately.
	replicating, recovery, lag := true, apimeta.IsStatusConditionTrue(fg.Status.Conditions, v1beta1.ConditionRecoveryPending), int64(0)
	statusByName := make(map[string]v1beta1.SiteStatus, len(fg.Status.Sites))
	for _, s := range fg.Status.Sites {
		statusByName[s.Name] = s
		if s.Name != fg.Status.ActiveSite {
			replicating = replicating && s.Replication.Running()
			if s.SecondsBehindSource != nil {
				lag = max(lag, *s.SecondsBehindSource)
			}
			// Only a follower has a source; see DeploymentUnstableReason.
			recovery = recovery || s.SourceConvergenceState == v1beta1.SourceConvergencePending || s.SourceConvergenceState == v1beta1.SourceConvergenceBlocked
		}
		recovery = recovery || s.RecoveryState != ""
	}
	for _, site := range fg.Spec.Sites {
		if site.Name == fg.Status.ActiveSite {
			continue
		}
		if s, ok := statusByName[site.Name]; !ok || !s.Replication.Running() {
			replicating = false
		}
	}
	planned := plannedFailoverOperation(fg)
	restore, dragonfly := "", ""
	if s := fg.Status.RestoreInPlace; s != nil {
		restore = string(s.Phase)
	}
	if d := fg.Status.Dragonfly; d != nil && d.Upgrade != nil {
		dragonfly = string(d.Upgrade.Phase)
	}
	return map[string]any{"group": fg.Name, "namespace": fg.Namespace, "activeSite": fg.Status.ActiveSite, "topologyGeneration": fg.Status.TopologyGeneration, "health": map[string]any{"ready": ready, "degradedReason": degraded, "replicationRunning": replicating, "replicationLagSeconds": lag, "recoveryPending": recovery}, "operations": map[string]any{"plannedFailover": planned, "updatePhase": fg.Status.UpdatePhase, "restoreInPlace": restore, "dragonflyUpgrade": dragonfly}, "stable": reason == "", "unstableReason": reason, "nonActiveRecovery": waived, "leases": leases}
}

// activeSiteObservation is the active site's server_uuid and executed
// GTID set, with observedAt, the time before which every transaction the
// site had committed is in the set. live is the topology manager's latest
// poll; it is used only when it names the same site as
// status.activeSite, so the fields never describe another site than
// activeSite. Otherwise the values come from status.sites[], written when
// the topology last changed, with observedAt from its lastSeenTime. Every
// field is empty when there is no active site or nothing was read. A live
// read that found an empty set keeps its observedAt; an empty set in
// status has none, because status does not tell it from a site that was
// not read.
func activeSiteObservation(fg *v1beta1.MysqlFailoverGroup, live *controller.ActiveSiteSample) map[string]string {
	out := map[string]string{"serverUUID": "", "gtidExecuted": "", "observedAt": ""}
	active := fg.Status.ActiveSite
	if active == "" {
		return out
	}
	if live != nil && live.Site == active {
		out["serverUUID"], out["gtidExecuted"] = live.ServerUUID, live.GtidExecuted
		out["observedAt"] = live.ObservedAt.UTC().Format(time.RFC3339Nano)
		return out
	}
	for _, s := range fg.Status.Sites {
		if s.Name != active {
			continue
		}
		out["serverUUID"] = s.ServerUUID
		if s.GtidExecuted != "" && s.LastSeenTime != nil {
			out["gtidExecuted"] = s.GtidExecuted
			out["observedAt"] = s.LastSeenTime.UTC().Format(time.RFC3339Nano)
		}
	}
	return out
}

// plannedFailoverOperation is operations.plannedFailover: the latest run's
// phase, its outcome once terminal, and a reason that belongs to that phase.
//
// A terminal marker naming the run ends it while status writes fail, so a
// matching marker wins over the block's (stale, live-looking) phase: the
// projection is the marker's terminal phase, outcome and reason. Otherwise
// a terminal run reports its result reason (empty when it has none, never an
// earlier admission reason), Admitting its latest wait reason, Deferred its
// defer reason, and any other live phase no reason.
//
// runID and waitReason are optional keys, present only when set: runID
// names the run (a block from an operator older than the run claim has
// none), and waitReason is admission.waitReason while the run waits for
// admission (Admitting, or Deferred while the deployment admission
// reservation is refused), always of type PlannedFailoverWaitReason, unlike
// reason, whose type depends on the phase.
func plannedFailoverOperation(fg *v1beta1.MysqlFailoverGroup) map[string]string {
	out := map[string]string{"phase": "", "outcome": "", "reason": ""}
	p := fg.Status.PlannedFailover
	if p == nil {
		return out
	}
	if p.RunID != "" {
		out["runID"] = p.RunID
	}
	if m, ok := controller.ParseTerminalMarker(fg.GetAnnotations()[v1beta1.PlannedFailoverTerminalAnnotation]); ok && p.RunID != "" && m.RunID == p.RunID {
		out["phase"] = string(v1beta1.PlannedFailoverPhaseFailed)
		if m.Outcome == v1beta1.PlannedFailoverOutcomeSucceeded {
			out["phase"] = string(v1beta1.PlannedFailoverPhaseSucceeded)
		}
		out["outcome"], out["reason"] = string(m.Outcome), string(m.Reason)
		return out
	}
	out["phase"] = string(p.Phase)
	switch p.Phase {
	case v1beta1.PlannedFailoverPhaseSucceeded, v1beta1.PlannedFailoverPhaseFailed:
		if p.Result != nil {
			out["outcome"], out["reason"] = string(p.Result.Outcome), string(p.Result.Reason)
		}
	case v1beta1.PlannedFailoverPhaseAdmitting:
		if p.Admission != nil {
			out["reason"] = string(p.Admission.WaitReason)
		}
	case v1beta1.PlannedFailoverPhaseDeferred:
		if p.Admission != nil {
			out["reason"] = string(p.Admission.DeferReason)
		}
	}
	if a := p.Admission; a != nil && a.WaitReason != "" &&
		(p.Phase == v1beta1.PlannedFailoverPhaseAdmitting || p.Phase == v1beta1.PlannedFailoverPhaseDeferred) {
		out["waitReason"] = string(a.WaitReason)
	}
	return out
}
