package controller

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// DeploymentLeaseView is the public, secret-free lease representation.
type DeploymentLeaseView struct {
	Kind               string    `json:"kind"`
	OperationID        string    `json:"operationId"`
	Instance           string    `json:"instance"`
	ExpiresAt          time.Time `json:"expiresAt"`
	TopologyGeneration int64     `json:"topologyGeneration"`
}

type DeploymentLeaseResult struct {
	DeploymentLeaseView
	Token  string `json:"token,omitempty"`
	Status int    `json:"-"`
}

type DeploymentLeaseError struct {
	Status             int                  `json:"-"`
	Code               string               `json:"error"`
	Reason             string               `json:"reason,omitempty"`
	Holder             *DeploymentLeaseView `json:"holder,omitempty"`
	RetryAfterSeconds  int                  `json:"retryAfterSeconds,omitempty"`
	TopologyGeneration int64                `json:"topologyGeneration,omitempty"`
}

func (e *DeploymentLeaseError) Error() string { return e.Code + ": " + e.Reason }

// deploymentLeaseRecordSchemaVersion is deploymentLeaseRecord.SchemaVersion
// (A-80). A record with another version is refused (errLeaseRecordVersion).
const deploymentLeaseRecordSchemaVersion = 1

type deploymentLeaseRecord struct {
	SchemaVersion int `json:"schemaVersion"`
	DeploymentLeaseView
	Namespace      string    `json:"namespace"`
	ServiceAccount string    `json:"serviceAccount"`
	TokenHash      string    `json:"tokenHash"`
	CreatedAt      time.Time `json:"createdAt"`
	State          string    `json:"state"`
	Reason         string    `json:"reason,omitempty"`
}

// deploymentGroupLock is one group's reference-counted admission mutex
// (groupLocks). Kept in the map only while at least one caller holds or waits
// on it, so deleted or idle groups do not accumulate entries.
type deploymentGroupLock struct {
	mu   sync.Mutex
	refs int
}

// DeploymentLeaseManager must be shared by the leader's HTTP API and controllers.
// Reader must bypass the informer cache. Per-group admission locks serialize
// admission and API writes for a single group without blocking other groups
// across network/API I/O (K119); Kubernetes resource versions fence competing
// writers.
type DeploymentLeaseManager struct {
	client   client.Client
	reader   client.Reader
	recorder record.EventRecorder
	// groupLocksMu guards groupLocks and planned. It is a leaf lock, never
	// held across API calls or network I/O.
	groupLocksMu sync.Mutex
	groupLocks   map[types.NamespacedName]*deploymentGroupLock
	now          func() time.Time
	planned      map[types.NamespacedName]string
	// pending is separate from admission: emergency topology changes never wait
	// for a lease read/write or the admission mutex.
	pending         sync.Map
	epoch           atomic.Uint64
	requireTopology atomic.Bool
	observed        sync.Map
	confirmed       sync.Map
	wake            chan struct{}
	// plannedClaimHeld reports whether a group's planned-failover claim slot
	// is held (a run, a provisional grant, or an automation hold). Nil means
	// no runner: only status is consulted.
	plannedClaimHeld atomic.Pointer[func(types.NamespacedName) bool]
	// plannedHoldHeld reports whether that slot holds an automation hold
	// (rather than a run's claim). Nil means no runner.
	plannedHoldHeld atomic.Pointer[func(types.NamespacedName) bool]
	// refusals reports a lease record of an unknown schemaVersion. Nil
	// means no runner.
	refusals atomic.Pointer[leaseRefusalReporter]
}

// The operations that take BeginPlanned's admission reservation. A refusal
// while another one holds the reservation carries the holder's name as
// its reason, so each name is the unstableReason the operation reports.
const (
	deploymentOperationPlannedFailover = v1beta1.UnstableReasonPlannedFailover
	deploymentOperationRestoreInPlace  = v1beta1.UnstableReasonRestoreInPlace
	deploymentOperationOrderedUpdate   = v1beta1.UnstableReasonOrderedUpdate
)

func NewDeploymentLeaseManager(c client.Client, reader client.Reader, recorder record.EventRecorder) *DeploymentLeaseManager {
	if reader == nil {
		reader = c
	}
	return &DeploymentLeaseManager{
		client:     c,
		reader:     reader,
		recorder:   recorder,
		now:        time.Now,
		groupLocks: make(map[types.NamespacedName]*deploymentGroupLock),
		planned:    make(map[types.NamespacedName]string),
		wake:       make(chan struct{}, 1),
	}
}

// lockGroup acquires the per-group admission mutex for nn and returns its
// release function. Never nest calls for the same group.
func (m *DeploymentLeaseManager) lockGroup(nn types.NamespacedName) func() {
	m.groupLocksMu.Lock()
	if m.groupLocks == nil {
		m.groupLocks = make(map[types.NamespacedName]*deploymentGroupLock)
	}
	l := m.groupLocks[nn]
	if l == nil {
		l = &deploymentGroupLock{}
		m.groupLocks[nn] = l
	}
	l.refs++
	m.groupLocksMu.Unlock()

	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		m.groupLocksMu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(m.groupLocks, nn)
		}
		m.groupLocksMu.Unlock()
	}
}

func (m *DeploymentLeaseManager) plannedOperation(nn types.NamespacedName) string {
	m.groupLocksMu.Lock()
	defer m.groupLocksMu.Unlock()
	return m.planned[nn]
}

func (m *DeploymentLeaseManager) setPlannedOperation(nn types.NamespacedName, operation string) {
	m.groupLocksMu.Lock()
	defer m.groupLocksMu.Unlock()
	if m.planned == nil {
		m.planned = make(map[types.NamespacedName]string)
	}
	m.planned[nn] = operation
}

func (m *DeploymentLeaseManager) clearPlannedOperation(nn types.NamespacedName) {
	m.groupLocksMu.Lock()
	defer m.groupLocksMu.Unlock()
	delete(m.planned, nn)
}

// SetClock is a test seam. Configure before serving requests.
func (m *DeploymentLeaseManager) SetClock(now func() time.Time) { m.now = now }

// SetPlannedClaimHeld injects the runner's planned-failover claim check, so
// admission and stability also exclude a provisional grant and a hold that
// status does not show yet.
func (m *DeploymentLeaseManager) SetPlannedClaimHeld(held func(types.NamespacedName) bool) {
	if held == nil {
		m.plannedClaimHeld.Store(nil)
		return
	}
	m.plannedClaimHeld.Store(&held)
}

// SetPlannedHoldHeld injects the runner's check that the claim slot holds
// an automation hold, which UnstableReason reports as
// AutomaticFailoverHeld rather than PlannedFailover.
func (m *DeploymentLeaseManager) SetPlannedHoldHeld(hold func(types.NamespacedName) bool) {
	if hold == nil {
		m.plannedHoldHeld.Store(nil)
		return
	}
	m.plannedHoldHeld.Store(&hold)
}

// claimHeld reports the injected planned-failover claim check for fg.
func (m *DeploymentLeaseManager) claimHeld(fg *v1beta1.MysqlFailoverGroup) bool {
	held := m.plannedClaimHeld.Load()
	return held != nil && (*held)(client.ObjectKeyFromObject(fg))
}

// holdClaimed reports the injected automation-hold check for fg.
func (m *DeploymentLeaseManager) holdClaimed(fg *v1beta1.MysqlFailoverGroup) bool {
	hold := m.plannedHoldHeld.Load()
	return hold != nil && (*hold)(client.ObjectKeyFromObject(fg))
}

// UnstableReason is DeploymentUnstableReason plus the planned-failover
// claim slot and the durable automation hold. A run's claim, held before
// status shows the run, is "PlannedFailover". A standing automation hold,
// loaded into the slot or only durable (before the slot has been hydrated
// from it), is "AutomaticFailoverHeld": unlike a run it does not end by
// itself.
func (m *DeploymentLeaseManager) UnstableReason(fg *v1beta1.MysqlFailoverGroup) string {
	return m.unstableReason(fg, DeploymentUnstableReason(fg))
}

// AdmissionReason is UnstableReason under the group's admission policy, the
// stability the deployment API serves and grants leases by. With
// spec.deployment.admitDuringNonActiveRecovery it waives the recovery of
// sites other than the active site (deploymentStability) and returns them
// when the group is stable only because of it. A waiver also requires that
// the operator records no group refusal (an unreadable payload, a workload
// it cannot update): a divergence or own-loss report outranks a refusal in
// Degraded, so the condition alone would not show it. Without the policy
// it is UnstableReason.
func (m *DeploymentLeaseManager) AdmissionReason(fg *v1beta1.MysqlFailoverGroup) (string, []NonActiveSiteRecovery) {
	reason, waived := deploymentStability(fg, fg.Spec.AdmitsDuringNonActiveRecovery())
	if reason = m.unstableReason(fg, reason); reason != "" {
		return reason, nil
	}
	if len(waived) > 0 {
		if refused := m.refusalReason(fg); refused != "" {
			return refused, nil
		}
	}
	return "", waived
}

// unstableReason overlays reason, a deploymentStability result with or
// without the admission policy, with the planned-failover claim slot, the
// automation hold and a workload refusal.
func (m *DeploymentLeaseManager) unstableReason(fg *v1beta1.MysqlFailoverGroup, reason string) string {
	switch reason {
	case v1beta1.UnstableReasonDeploymentRevocationPending, v1beta1.UnstableReasonInitializing, v1beta1.UnstableReasonNoPrimary, v1beta1.UnstableReasonPlannedFailover,
		v1beta1.ReasonRestoreDamagedPrimary, v1beta1.ReasonAwaitingPrimaryObservation:
		return reason
	}
	holdClaimed := m.holdClaimed(fg)
	if m.claimHeld(fg) && !holdClaimed {
		return v1beta1.UnstableReasonPlannedFailover
	}
	if holdClaimed || PlannedHoldFrom(fg) != nil {
		return v1beta1.UnstableReasonAutomaticFailoverHeld
	}
	if reason == "" && m.workloadRefused(fg) {
		// A refused workload is reported as Degraded only while no
		// higher-ranked reason holds the condition, and some of those
		// (replica-audit divergence) do not gate deployments; the standing
		// refusal gates on its own.
		return v1beta1.ReasonWorkloadSelectorMismatch
	}
	return reason
}

// workloadRefused reports whether fg has a standing workload selector
// refusal (workload_selector.go).
func (m *DeploymentLeaseManager) workloadRefused(fg *v1beta1.MysqlFailoverGroup) bool {
	report := m.refusals.Load()
	if report == nil || (*report).keys == nil {
		return false
	}
	return len((*report).keys(client.ObjectKeyFromObject(fg), workloadRefusalPrefix)) > 0
}

// refusalReason returns the Degraded reason of fg's group refusals, ranked
// as refusalReasonRank ranks them, from one read of the registry, or ""
// when there is none or no runner reports them. A refusal keyed as a
// workload's is a selector mismatch; any other key (an unreadable Lease
// record or terminal marker, or one added later) is reported as an
// unreadable payload, so an unrecognized refusal still refuses.
func (m *DeploymentLeaseManager) refusalReason(fg *v1beta1.MysqlFailoverGroup) string {
	report := m.refusals.Load()
	if report == nil || (*report).keys == nil {
		return ""
	}
	keys := (*report).keys(client.ObjectKeyFromObject(fg), "")
	if len(keys) == 0 {
		return ""
	}
	for _, k := range keys {
		if strings.HasPrefix(k, workloadRefusalPrefix) {
			return v1beta1.ReasonWorkloadSelectorMismatch
		}
	}
	return v1beta1.ReasonMetadataVersionUnsupported
}

func deploymentLeaseName(group, kind, operation string) string {
	name := "bloodraven-deploy-" + group + "-" + kind
	if operation != "" {
		h := sha256.Sum256([]byte(operation))
		name += "-" + hex.EncodeToString(h[:16])
	}
	if len(name) > 63 {
		h := sha256.Sum256([]byte(name))
		name = strings.TrimRight(name[:38], "-.") + "-" + hex.EncodeToString(h[:12])
	}
	return name
}

func leaseTokenHash(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

func (m *DeploymentLeaseManager) read(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, kind, operation string) (*coordinationv1.Lease, *deploymentLeaseRecord, error) {
	l := &coordinationv1.Lease{}
	name := deploymentLeaseName(fg.Name, kind, operation)
	err := m.reader.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: name}, l)
	if apierrors.IsNotFound(err) {
		// A refusal of a record this operator could not read ends with
		// the Lease that carried it.
		if report := m.refusals.Load(); report != nil {
			(*report).clear(client.ObjectKeyFromObject(fg), leaseRefusalKey(name))
		}
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if len(l.OwnerReferences) != 1 || l.OwnerReferences[0].UID != fg.UID {
		return nil, nil, fmt.Errorf("deployment Lease belongs to another group UID")
	}
	r, err := m.decodeRecord(fg, l)
	if err != nil {
		return nil, nil, err
	}
	return l, r, nil
}

// decodeRecord reads l's lease record. A record with a schemaVersion this
// operator does not know is refused, and reported as a group refusal
// (Degraded=True/MetadataVersionUnsupported and a Warning Event); a
// readable one clears that refusal.
func (m *DeploymentLeaseManager) decodeRecord(fg *v1beta1.MysqlFailoverGroup, l *coordinationv1.Lease) (*deploymentLeaseRecord, error) {
	raw := l.Annotations[v1beta1.DeploymentLeaseAnnotation]
	key := leaseRefusalKey(l.Name)
	var r deploymentLeaseRecord
	if err := json.Unmarshal([]byte(raw), &r); err != nil {
		return nil, fmt.Errorf("invalid deployment Lease: %w", err)
	}
	if r.SchemaVersion != deploymentLeaseRecordSchemaVersion {
		msg := fmt.Sprintf("deployment Lease %s has a %s record with schemaVersion %d, which this operator does not know (it reads %d); "+
			"lease requests for the group, the admission of planned operations (planned failover, ordered update, in-place restore) "+
			"and the reopening of admission after a topology change are refused until the Lease is deleted "+
			"or an operator release that reads it runs",
			l.Name, v1beta1.DeploymentLeaseAnnotation, r.SchemaVersion, deploymentLeaseRecordSchemaVersion)
		if report := m.refusals.Load(); report != nil {
			(*report).set(fg, key, v1beta1.ReasonMetadataVersionUnsupported, msg)
		}
		return nil, errLeaseRecordVersion{msg: msg}
	}
	if report := m.refusals.Load(); report != nil {
		(*report).clear(client.ObjectKeyFromObject(fg), key)
	}
	return &r, nil
}

// leaseRefusalPrefix prefixes the group refusal key of a Lease whose
// record this operator cannot read.
const leaseRefusalPrefix = "lease/"

func leaseRefusalKey(leaseName string) string { return leaseRefusalPrefix + leaseName }

// pruneLeaseRefusals clears fg's lease refusals whose Lease is gone. Only
// a successful decode of the same Lease clears a refusal otherwise, and a
// deleted Lease is never decoded again: Grant refuses while Degraded
// reports the refusal, before it reads any Lease, and housekeeping lists
// only the hold Leases that still exist. Read uncached, as every Lease
// read here is.
func (m *DeploymentLeaseManager) pruneLeaseRefusals(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	report := m.refusals.Load()
	if report == nil || (*report).keys == nil {
		return nil
	}
	nn := client.ObjectKeyFromObject(fg)
	for _, key := range (*report).keys(nn, leaseRefusalPrefix) {
		name := strings.TrimPrefix(key, leaseRefusalPrefix)
		err := m.reader.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: name}, &coordinationv1.Lease{})
		if apierrors.IsNotFound(err) {
			(*report).clear(nn, key)
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// errLeaseRecordVersion is a lease record with an unknown schemaVersion.
// The deployment API serves it as its structured refusal (Unwrap):
// 423 unstable with reason MetadataVersionUnsupported, the group's
// Degraded reason, rather than a generic 503.
type errLeaseRecordVersion struct{ msg string }

func (e errLeaseRecordVersion) Error() string { return e.msg }

func (e errLeaseRecordVersion) Unwrap() error {
	return &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: v1beta1.ReasonMetadataVersionUnsupported}
}

// leaseRefusalReporter is the runner's group refusal registry, as the
// lease manager uses it.
type leaseRefusalReporter struct {
	set   func(fg *v1beta1.MysqlFailoverGroup, key, reason, message string)
	clear func(nn types.NamespacedName, key string)
	keys  func(nn types.NamespacedName, prefix string) []string
}

// SetGroupRefusals injects the runner's group refusal registry
// (TopologyManagerRunner.SetGroupRefusal and ClearGroupRefusal), which
// reports a lease record of an unknown schemaVersion. Nil reports nothing.
func (m *DeploymentLeaseManager) SetGroupRefusals(r *TopologyManagerRunner) {
	if r == nil {
		m.refusals.Store(nil)
		return
	}
	m.refusals.Store(&leaseRefusalReporter{set: r.SetGroupRefusal, clear: r.ClearGroupRefusal, keys: r.GroupRefusalKeys})
}

func (m *DeploymentLeaseManager) write(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, l *coordinationv1.Lease, r *deploymentLeaseRecord, operation string) error {
	create := l == nil
	if create {
		l = &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: deploymentLeaseName(fg.Name, r.Kind, operation), Namespace: fg.Namespace,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: v1beta1.GroupVersion.String(), Kind: "MysqlFailoverGroup", Name: fg.Name, UID: fg.UID}}}}
	}
	r.SchemaVersion = deploymentLeaseRecordSchemaVersion
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if l.Annotations == nil {
		l.Annotations = make(map[string]string)
	}
	l.Annotations[v1beta1.DeploymentLeaseAnnotation] = string(b)
	if l.Labels == nil {
		l.Labels = make(map[string]string)
	}
	l.Labels[v1beta1.DeploymentKindLabel] = r.Kind
	l.Labels[v1beta1.DeploymentStateLabel] = r.State
	l.Spec.HolderIdentity = &r.OperationID
	now := metav1.NewMicroTime(m.now())
	l.Spec.RenewTime = &now
	// Kubernetes requires a positive duration. The record's state and exact
	// ExpiresAt, not this rounded projection, govern admission and fencing.
	ttl := int32(max(1, r.ExpiresAt.Sub(now.Time).Seconds()))
	l.Spec.LeaseDurationSeconds = &ttl
	if create {
		return m.client.Create(ctx, l)
	}
	return m.client.Update(ctx, l)
}

func (m *DeploymentLeaseManager) archive(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, r *deploymentLeaseRecord) error {
	// Revocation tombstones intentionally live until the owning group is deleted:
	// expiring them would let a delayed client reuse a revoked operation ID.
	l, _, err := m.read(ctx, fg, r.Kind, r.OperationID)
	if err != nil {
		return err
	}
	return m.write(ctx, fg, l, r, r.OperationID)
}

// current expires/revokes durably before allowing the slot to be reused.
func (m *DeploymentLeaseManager) current(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, kind string, operation ...string) (*coordinationv1.Lease, *deploymentLeaseRecord, error) {
	id := ""
	if kind == "failover-hold" && len(operation) > 0 {
		id = operation[0]
	}
	l, r, err := m.read(ctx, fg, kind, id)
	if err != nil || r == nil {
		return l, r, err
	}
	if r.State == "active" {
		reason := ""
		if m.now().After(r.ExpiresAt) {
			r.State = "expired"
		} else if _, pending := fg.Annotations[v1beta1.RevokeDeploymentLeasesAnnotation]; pending {
			reason = v1beta1.DeploymentLeaseRevokedByOperator
		} else if r.TopologyGeneration != fg.Status.TopologyGeneration {
			reason = v1beta1.DeploymentLeaseRevokedTopologyChanged
		}
		if reason != "" {
			r.State, r.Reason = "revoked", reason
		}
		if r.State != "active" {
			if err := m.write(ctx, fg, l, r, id); err != nil {
				return nil, nil, err
			}
			if r.State == "revoked" {
				m.revocation(fg, r)
			} else {
				metrics.DeployLeaseExpirationsTotal.WithLabelValues(fg.Name, kind).Inc()
			}
		}
	}
	active, age := 0.0, 0.0
	if r.State == "active" {
		active, age = 1, max(0, m.now().Sub(r.CreatedAt).Seconds())
	}
	if kind == "migration" {
		metrics.DeployLeasesActive.WithLabelValues(fg.Name, kind).Set(active)
		metrics.DeployLeaseAgeSeconds.WithLabelValues(fg.Name, kind).Set(age)
	}
	return l, r, nil
}

func (m *DeploymentLeaseManager) currentHolds(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) ([]DeploymentLeaseView, error) {
	var leases coordinationv1.LeaseList
	if err := m.reader.List(ctx, &leases, client.InNamespace(fg.Namespace), client.MatchingLabels{
		v1beta1.DeploymentKindLabel:  "failover-hold",
		v1beta1.DeploymentStateLabel: "active",
	}); err != nil {
		return nil, err
	}
	views := make([]DeploymentLeaseView, 0, len(leases.Items))
	oldestAge := 0.0
	for i := range leases.Items {
		l := &leases.Items[i]
		if len(l.OwnerReferences) != 1 || l.OwnerReferences[0].UID != fg.UID {
			continue
		}
		record, err := m.decodeRecord(fg, l)
		if err != nil {
			return nil, err
		}
		_, r, err := m.current(ctx, fg, "failover-hold", record.OperationID)
		if err != nil {
			return nil, err
		}
		if r != nil && r.State == "active" {
			views = append(views, r.DeploymentLeaseView)
			oldestAge = max(oldestAge, m.now().Sub(r.CreatedAt).Seconds())
		}
	}
	sort.Slice(views, func(i, j int) bool {
		if views[i].ExpiresAt.Equal(views[j].ExpiresAt) {
			return views[i].OperationID < views[j].OperationID
		}
		return views[i].ExpiresAt.Before(views[j].ExpiresAt)
	})
	metrics.DeployLeasesActive.WithLabelValues(fg.Name, "failover-hold").Set(float64(len(views)))
	metrics.DeployLeaseAgeSeconds.WithLabelValues(fg.Name, "failover-hold").Set(oldestAge)
	return views, nil
}

func (m *DeploymentLeaseManager) revocation(fg *v1beta1.MysqlFailoverGroup, r *deploymentLeaseRecord) {
	metrics.DeployLeaseRevocationsTotal.WithLabelValues(fg.Name, r.Kind, r.Reason).Inc()
	if m.recorder != nil {
		m.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventDeploymentLeaseRevoked, "%s lease for operation %s instance %s revoked: %s", r.Kind, r.OperationID, r.Instance, r.Reason)
	}
}

// orderedUpdateInProgress reports whether an ordered update is in
// progress: a phase is recorded, or the update is stalled waiting for a
// pod to become Ready (Updating=True/OrderedUpdateStalled). A stall clears
// the phase while the update has not finished, and it resumes by itself,
// so it stays as unstable for deployments and as exclusive of other
// operations as the phase it paused.
func orderedUpdateInProgress(fg *v1beta1.MysqlFailoverGroup) bool {
	if fg.Status.UpdatePhase != "" {
		return true
	}
	c := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionUpdating)
	return c != nil && c.Status == metav1.ConditionTrue && c.Reason == v1beta1.ReasonOrderedUpdateStalled
}

// DeploymentUnstableReason mirrors the companion API stability contract.
// It ignores spec.deployment: the rollout pacer and every other caller that
// needs the group fully redundant use it as it is. The deployment API
// applies the group's policy (DeploymentLeaseManager.AdmissionReason).
func DeploymentUnstableReason(fg *v1beta1.MysqlFailoverGroup) string {
	reason, _ := deploymentStability(fg, false)
	return reason
}

// NonActiveSiteRecovery is a site other than the active site whose recovery
// spec.deployment.admitDuringNonActiveRecovery waived, with the site's own
// reason: the first default per-site check it fails, an unstableReason
// value. It can differ from the unstableReason the group reports without
// the policy, which can come from a condition or another site.
type NonActiveSiteRecovery struct {
	Site   string `json:"site"`
	Reason string `json:"reason"`
}

// deploymentStability is DeploymentUnstableReason. With waive it applies
// spec.deployment.admitDuringNonActiveRecovery: the recovery of sites other
// than the active site (nonActiveRecoveries) no longer makes the group
// unstable, and those sites are returned when nothing else does. A waiver
// fails closed. Every check before the conditions is unchanged. The waiver
// rests on two independent kinds of evidence, both of which must allow it:
//   - status.topologyProblems (#366), the operator's attribution of every
//     cause behind Degraded, RecoveryPending and Bootstrapping, including
//     the causes a higher-ranked reason hides. It must be current
//     (attributionUnknown), and every cause in it must be one that does
//     not gate or one the policy waives on a waived site
//     (attributionAdmits). A True condition is then waived only when the
//     list attributes its reason. An attribution that is absent (an
//     operator from before it), stale (a write since that did not
//     refresh it, such as an older operator's after a rollback),
//     truncated or of an unknown layout waives nothing: the default
//     checks apply.
//   - every default per-site check runs on every site (siteChecks): a site
//     is waived only when each check it fails is one the policy waives,
//     so only the active site is writable and no site is unclassified.
//
// Ready=False is waived only for ReplicationUnhealthy that a waived core
// site explains.
func deploymentStability(fg *v1beta1.MysqlFailoverGroup, waive bool) (string, []NonActiveSiteRecovery) {
	if _, pending := fg.Annotations[v1beta1.RevokeDeploymentLeasesAnnotation]; pending {
		return v1beta1.UnstableReasonDeploymentRevocationPending, nil
	}
	if effectiveRestoreDamage(fg) != nil {
		return v1beta1.ReasonRestoreDamagedPrimary, nil
	}
	if reason := primaryObservationReason(fg); reason != "" {
		return reason, nil
	}
	if fg.Status.ActiveSite == "" {
		ready := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionReady)
		switch {
		case ready != nil && ready.Reason == v1beta1.ReasonInitializing:
			return v1beta1.UnstableReasonInitializing, nil
		case ready != nil && ready.Reason == v1beta1.ReasonPlannedWritePause:
			// The operator paused writes itself. The operation that did it
			// is the reason, as it is before and after the pause:
			// PlannedFailover or OrderedUpdate below, or NotReady when
			// status no longer shows either.
		default:
			return v1beta1.UnstableReasonNoPrimary, nil
		}
	}
	if plannedFailoverActive(fg) {
		return v1beta1.UnstableReasonPlannedFailover, nil
	}
	if orderedUpdateInProgress(fg) {
		return v1beta1.UnstableReasonOrderedUpdate, nil
	}
	if restoreInFlight(fg) || (fg.Status.Restore != nil && fg.Status.Restore.Phase != "" && fg.Status.Restore.Phase != v1beta1.BackupPhaseSucceeded && fg.Status.Restore.Phase != v1beta1.BackupPhaseFailed) {
		return v1beta1.UnstableReasonRestore, nil
	}
	if d := fg.Status.Dragonfly; d != nil && d.Upgrade != nil && d.Upgrade.Phase != "" && d.Upgrade.Phase != v1beta1.DragonflyUpgradePhaseSucceeded && d.Upgrade.Phase != v1beta1.DragonflyUpgradePhaseFailed {
		return v1beta1.UnstableReasonDragonflyUpgrade, nil
	}
	if d := fg.Status.Dragonfly; d != nil {
		if reason, ok := dragonflyUnstableReasons[d.Phase]; ok {
			return reason, nil
		}
	}
	if s := fg.Status.RestoreInPlace; s != nil && s.Phase != v1beta1.RestoreInPlaceSucceeded && s.Phase != v1beta1.RestoreInPlaceFailed && s.Phase != "" {
		return v1beta1.UnstableReasonRestoreInPlace, nil
	}
	// The sites whose recovery the policy waives. Without the policy, or
	// with nothing to waive, every check below is the default one.
	var waived []recoveringSite
	var attributed []v1beta1.TopologyProblem
	if waive && fg.Status.ActiveSite != "" && attributionUnknown(fg) == "" {
		attributed = fg.Status.TopologyProblems.Items
		if candidates := nonActiveRecoveries(fg); attributionAdmits(fg, attributed, candidates) {
			waived = candidates
		}
	}
	for _, name := range []string{v1beta1.ConditionDegraded, v1beta1.ConditionRecoveryPending, v1beta1.ConditionBootstrapping} {
		c := apimeta.FindStatusCondition(fg.Status.Conditions, name)
		if c != nil && c.Status == metav1.ConditionTrue {
			// Lag and a replica-audit divergence report do not make the
			// group unstable for deployments (problemDoesNotGate). Anything
			// they could hide is still checked below (Ready, per-site
			// replication and source convergence).
			if problemDoesNotGate(fg, name, c.Reason, "") {
				continue
			}
			// Every cause attributionAdmits let through is a waived
			// site's or does not gate: the condition is explained when the
			// list names its reason at all.
			if len(waived) > 0 && hasProblem(attributed, name, c.Reason) {
				continue
			}
			// RecoveryPending summarizes one site. When it names a
			// replica's divergence but another site's recovery is what
			// gates, report that site's state instead.
			if name == v1beta1.ConditionRecoveryPending && c.Reason == v1beta1.ReasonDivergentTransactions {
				if reason := gatingRecoveryState(fg); reason != "" {
					return reason, nil
				}
			}
			if c.Reason != "" {
				return c.Reason, nil
			}
			return name, nil
		}
	}
	readyWaived := false
	if c := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
		// Ready=False/ReplicationUnhealthy means a site is writable and a
		// core follower does not replicate or is not source-converged. It
		// is waived when a waived core site explains it; every core
		// follower that is not waived must then be converged below, as
		// Ready=True would have shown.
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != v1beta1.ReasonReplicationUnhealthy || !waivesCoreSite(fg, waived) {
			return v1beta1.UnstableReasonNotReady, nil
		}
		readyWaived = true
	}
	for _, configured := range fg.Spec.Sites {
		found := false
		for _, s := range fg.Status.Sites {
			if s.Name == configured.Name {
				found = true
				break
			}
		}
		if !found {
			return v1beta1.UnstableReasonSiteNotObserved, nil
		}
	}
	for _, s := range fg.Status.Sites {
		if isWaived(waived, s.Name) {
			// Every check it fails is one the policy waives
			// (nonActiveRecoveries), so the default checks below have
			// already been run on it.
			continue
		}
		if checks := siteChecks(fg, s, nil); len(checks) > 0 {
			return checks[0].reason, nil
		}
		if readyWaived && s.Name != fg.Status.ActiveSite && !isReadOnlyReader(fg, s.Name) && s.SourceConvergenceState != v1beta1.SourceConvergenceConverged {
			return v1beta1.UnstableReasonNotReady, nil
		}
	}
	if len(waived) == 0 {
		return "", nil
	}
	out := make([]NonActiveSiteRecovery, len(waived))
	for i, w := range waived {
		out[i] = NonActiveSiteRecovery{Site: w.status.Name, Reason: w.reason}
	}
	return "", out
}

// siteCheck is one default per-site check a site fails: the
// unstableReason it reports, and whether the admission policy may waive it
// on a site other than the active one.
type siteCheck struct {
	reason   string
	waivable bool
}

// siteChecks runs the default per-site stability checks on s and returns
// every one it fails, in the order the default contract reports them (it
// reports the first). waivable is evaluated against the group with the
// active site's server_uuids in activeUUIDs (nil when no caller needs
// it: then nothing is waivable).
//
// What the policy may waive, on a site other than the active one: being
// unreachable; a recovery state (RecoveryInProgress; RecoveryBlocked, an
// old primary's divergence, when divergenceOwn proves the set is not the
// active site's own; RecloneRequired when ownLossAttributed proves the
// loss against the active site); a source the operator could not correct
// for a reason that is the follower's (Pending/ProbeFailed,
// Pending/MutationFailed, Blocked/GTIDDiverged with divergenceOwn,
// Blocked/OwnTransactionsLost with ownLossAttributed); and replication
// that does not run. Never: the active site's checks, a writable or
// unclassified site, a post-restore reclone, a source correction the
// operator holds back itself (SourceMismatch, RestorePeerHold) or one that
// failed on the active site (ActiveProbeFailed), and any reason added
// later.
func siteChecks(fg *v1beta1.MysqlFailoverGroup, s v1beta1.SiteStatus, activeUUIDs map[string]bool) []siteCheck {
	active := s.Name == fg.Status.ActiveSite
	nonActive := !active && activeUUIDs != nil
	var out []siteCheck
	if active && s.State != v1beta1.SiteStateWritable {
		out = append(out, siteCheck{reason: v1beta1.UnstableReasonNoPrimary})
	}
	if !active && s.State != v1beta1.SiteStateReadOnly {
		out = append(out, siteCheck{reason: v1beta1.UnstableReasonSiteNotReady, waivable: nonActive && s.State == v1beta1.SiteStateUnreachable})
	}
	if !active && restoreReclonePending(fg, s.Name) {
		// Held out of failover and replication until its post-restore
		// reclone.
		out = append(out, siteCheck{reason: v1beta1.UnstableReasonRestoreReclonePending})
	}
	if s.RecoveryState != "" && !(s.RecoveryState == v1beta1.RecoveryStateBlocked && s.DivergenceDetectedBy == divergenceDetectedByAudit) {
		waivable := false
		if nonActive {
			switch s.RecoveryState {
			case v1beta1.RecoveryStateInProgress:
				waivable = true
			case v1beta1.RecoveryStateBlocked:
				waivable = divergenceOwn(s, activeUUIDs)
			case v1beta1.RecoveryStateRecloneRequired:
				waivable = ownLossAttributed(fg, s)
			}
		}
		out = append(out, siteCheck{reason: string(s.RecoveryState), waivable: waivable})
	}
	// Only a follower has a source. The active site's fields are cleared
	// when it becomes active; a status written by an older operator can
	// still carry its follower-era Pending (#319).
	if reason, ok := sourceConvergenceUnstableReasons[s.SourceConvergenceState]; ok && !active {
		waivable := false
		if nonActive {
			switch s.SourceConvergenceReason {
			case v1beta1.SourceReasonProbeFailed, v1beta1.SourceReasonMutationFailed:
				waivable = s.SourceConvergenceState == v1beta1.SourceConvergencePending
			case v1beta1.SourceReasonGTIDDiverged:
				waivable = s.SourceConvergenceState == v1beta1.SourceConvergenceBlocked && divergenceOwn(s, activeUUIDs)
			case v1beta1.SourceReasonOwnTransactionsLost:
				waivable = s.SourceConvergenceState == v1beta1.SourceConvergenceBlocked && ownLossAttributed(fg, s)
			}
		}
		out = append(out, siteCheck{reason: reason, waivable: waivable})
	}
	if !active && !s.Replication.Running() {
		out = append(out, siteCheck{reason: v1beta1.UnstableReasonReplicationNotRunning, waivable: nonActive})
	}
	return out
}

// recoveringSite is a site whose recovery the admission policy waives:
// its status entry and the reason it would otherwise gate with.
type recoveringSite struct {
	status v1beta1.SiteStatus
	reason string
}

// nonActiveRecoveries returns the sites other than the active site whose
// recovery spec.deployment.admitDuringNonActiveRecovery waives, in status
// order: a site of spec.sites that fails at least one default per-site
// check (siteChecks), every one of them a waivable one, whose latest probe
// answered read-only (an unreachable site may have answered writable
// before the debounce published it, and a former primary whose fence was
// never confirmed still shows its writable answer), and whose divergent
// or lost set, when it has one, is attributed (a divergent set the active
// site's own server_uuids appear in is the active site's loss, not this
// site's divergence). Nothing is waived when the active site's
// server_uuid is not known. A site with a clone attempt that has no
// recorded outcome is not waived, and nothing is when the record of those
// attempts cannot be read. The reason is the first check it fails, the
// one the default contract would report for it.
func nonActiveRecoveries(fg *v1beta1.MysqlFailoverGroup) []recoveringSite {
	activeUUIDs := activeSiteUUIDs(fg)
	if len(activeUUIDs) == 0 {
		return nil
	}
	cloning, ok := cloneAttemptsWithoutOutcome(fg)
	if !ok {
		return nil
	}
	var out []recoveringSite
	for _, s := range fg.Status.Sites {
		if s.Name == fg.Status.ActiveSite || fg.Spec.SiteByName(s.Name) == nil {
			continue
		}
		if cloning[s.Name] {
			// A clone was issued into the site and has no recorded
			// outcome yet (CloneServerUUIDAnnotation): it may still be
			// copying from the active site, or have failed before any
			// status write reported it.
			continue
		}
		if s.LastProbeAnswer != v1beta1.SiteProbeAnswerReadOnly {
			continue
		}
		if s.RecoveryState == v1beta1.RecoveryStateBlocked && !divergenceOwn(s, activeUUIDs) {
			continue
		}
		if s.LostGtid != "" && !ownLossAttributed(fg, s) {
			continue
		}
		checks := siteChecks(fg, s, activeUUIDs)
		if len(checks) == 0 {
			continue
		}
		all := true
		for _, c := range checks {
			all = all && c.waivable
		}
		if all {
			out = append(out, recoveringSite{status: s, reason: checks[0].reason})
		}
	}
	return out
}

// activeSiteUUIDs returns the server_uuids the active site runs and has
// run under: status.sites[].serverUUID and its entries of
// ServerUUIDHistoryAnnotation, lower-case.
func activeSiteUUIDs(fg *v1beta1.MysqlFailoverGroup) map[string]bool {
	out := map[string]bool{}
	for _, s := range fg.Status.Sites {
		if s.Name == fg.Status.ActiveSite && s.ServerUUID != "" {
			out[normalizeServerUUID(s.ServerUUID)] = true
		}
	}
	for _, uuid := range parseServerUUIDHistory(fg.Annotations[v1beta1.ServerUUIDHistoryAnnotation], nil, types.NamespacedName{})[fg.Status.ActiveSite] {
		out[normalizeServerUUID(uuid)] = true
	}
	return out
}

// divergenceOwn reports whether s's divergent set is known and holds no
// transaction under a server_uuid of the active site. One that does is a
// set the active site issued and no longer has: the active site lost its
// own transactions and s holds the only copy, which is not s's recovery.
func divergenceOwn(s v1beta1.SiteStatus, activeUUIDs map[string]bool) bool {
	if s.DivergentGtid == "" {
		return false
	}
	set, err := mysql.ParseGTIDSet(s.DivergentGtid)
	if err != nil || len(set) == 0 {
		return false
	}
	for sid := range set {
		uuid, _, _ := strings.Cut(sid, ":")
		if activeUUIDs[normalizeServerUUID(uuid)] {
			return false
		}
	}
	return true
}

// ownLossAttributed reports whether s's own-transaction loss is known and
// was found against the active site, which holds the transactions: the
// reclone repairs it. A loss held only by another site (the primary lacks
// the transactions too) or restored without its set is not attributed.
func ownLossAttributed(fg *v1beta1.MysqlFailoverGroup, s v1beta1.SiteStatus) bool {
	return s.LostGtid != "" && s.LostComparedTo == fg.Status.ActiveSite
}

// cloneAttemptsWithoutOutcome returns the sites CloneServerUUIDAnnotation
// records a clone attempt for: a clone issued into them whose outcome the
// operator has not settled. Every key counts, a record the operator would
// ignore (no serverUUID, a null value) included. ok is false when the
// annotation is not a JSON object of records (decodeCloneIdentities): a
// malformed one, null included, hides which sites it names.
func cloneAttemptsWithoutOutcome(fg *v1beta1.MysqlFailoverGroup) (sites map[string]bool, ok bool) {
	records, err := decodeCloneIdentities(fg.Annotations[v1beta1.CloneServerUUIDAnnotation])
	if err != nil {
		return nil, false
	}
	sites = make(map[string]bool, len(records))
	for site := range records {
		sites[site] = true
	}
	return sites, true
}

// attributionAdmits reports whether every cause in items, the current
// status.topologyProblems of fg, allows the waiver of candidates: it does
// not gate deployments (ReplicationLagging; a Degraded divergence report;
// a RecoveryPending divergence that the replica audit recorded), or it is
// attributed to a candidate with a reason the policy waives there:
//   - RecoveryPending: RecoveryInProgress, DivergentTransactions,
//     OwnTransactionsLost (the per-site checks decided the candidate's
//     recovery state is its own);
//   - Degraded: SiteUnhealthy, ReplicationBroken, ReplicationError,
//     ReplicationSourceMismatch, OwnTransactionsLost.
//
// Anything else refuses the waiver: a cause of the whole group (a topology
// alert, Initializing, a refusal, a safety fence), any cause on the active
// site or on a site that is not a candidate, a clone in progress or a
// failed one (BootstrapFailed: the active site is the clone's donor, so
// neither is the recipient's alone), RestoreReclonePending, and any reason
// a later release adds.
func attributionAdmits(fg *v1beta1.MysqlFailoverGroup, items []v1beta1.TopologyProblem, candidates []recoveringSite) bool {
	if len(candidates) == 0 {
		return false
	}
	for _, p := range items {
		if problemDoesNotGate(fg, p.Condition, p.Reason, p.Site) {
			continue
		}
		if p.Site == "" || p.Site == fg.Status.ActiveSite || !isWaived(candidates, p.Site) {
			return false
		}
		if !waivableProblems[p.Condition][p.Reason] {
			return false
		}
	}
	return true
}

// problemDoesNotGate is the one classification of what the default
// contract does not gate deployments on, for a True condition (site "")
// and for an attributed cause (its site) alike:
//   - Degraded=ReplicationLagging;
//   - Degraded=DivergentTransactions: a replica-audit divergence report is
//     an integrity warning about a site that keeps replicating, and an
//     old primary's block also shows in RecoveryPending, which gates;
//   - RecoveryPending=DivergentTransactions recorded by the replica audit:
//     on the cause's site, or, for the condition, on every site with a
//     recovery state (divergenceIsReplicaAuditOnly). A returning old
//     primary's report gates, as it always has.
//
// Everything else gates unless the waiver attributes it to a waived site
// (waivableProblems).
func problemDoesNotGate(fg *v1beta1.MysqlFailoverGroup, condition, reason, site string) bool {
	switch {
	case condition == v1beta1.ConditionDegraded && reason == v1beta1.ReasonReplicationLagging:
		return true
	case condition == v1beta1.ConditionDegraded && reason == v1beta1.ReasonDivergentTransactions:
		return true
	case condition == v1beta1.ConditionRecoveryPending && reason == v1beta1.ReasonDivergentTransactions:
		if site == "" {
			return divergenceIsReplicaAuditOnly(fg)
		}
		for _, s := range fg.Status.Sites {
			if s.Name == site {
				return s.RecoveryState == v1beta1.RecoveryStateBlocked && s.DivergenceDetectedBy == divergenceDetectedByAudit
			}
		}
	}
	return false
}

// waivableProblems are the causes, by condition and reason, the policy
// waives on a waived site (attributionAdmits).
var waivableProblems = map[string]map[string]bool{
	v1beta1.ConditionRecoveryPending: {
		v1beta1.ReasonRecoveryInProgress:    true,
		v1beta1.ReasonDivergentTransactions: true,
		v1beta1.ReasonOwnTransactionsLost:   true,
	},
	v1beta1.ConditionDegraded: {
		v1beta1.ReasonSiteUnhealthy:             true,
		v1beta1.ReasonReplicationBroken:         true,
		v1beta1.ReasonReplicationError:          true,
		v1beta1.ReasonReplicationSourceMismatch: true,
		v1beta1.ReasonOwnTransactionsLost:       true,
	},
}

// waivesCoreSite reports whether a waived site takes part in core
// readiness (any role but ReadOnly): only such a site can explain
// Ready=False/ReplicationUnhealthy.
func waivesCoreSite(fg *v1beta1.MysqlFailoverGroup, waived []recoveringSite) bool {
	for _, w := range waived {
		if !isReadOnlyReader(fg, w.status.Name) {
			return true
		}
	}
	return false
}

func isWaived(waived []recoveringSite, site string) bool {
	for _, w := range waived {
		if w.status.Name == site {
			return true
		}
	}
	return false
}

// isReadOnlyReader reports whether the spec names site as a ReadOnly
// reader, which core readiness leaves out.
func isReadOnlyReader(fg *v1beta1.MysqlFailoverGroup, site string) bool {
	s := fg.Spec.SiteByName(site)
	return s != nil && s.IsReadOnlyReader()
}

// dragonflyUnstableReasons maps each Dragonfly phase that makes the group
// unstable to its unstableReason. Disabled and Ready do not.
var dragonflyUnstableReasons = map[v1beta1.DragonflyPhase]string{
	v1beta1.DragonflyPhaseReconciling:            v1beta1.UnstableReasonDragonflyReconciling,
	v1beta1.DragonflyPhaseConfiguringReplication: v1beta1.UnstableReasonDragonflyConfiguringReplication,
	v1beta1.DragonflyPhaseDegraded:               v1beta1.UnstableReasonDragonflyDegraded,
	v1beta1.DragonflyPhasePromoting:              v1beta1.UnstableReasonDragonflyPromoting,
}

// sourceConvergenceUnstableReasons maps each source-convergence state that
// makes the group unstable to its unstableReason. Converged does not.
var sourceConvergenceUnstableReasons = map[v1beta1.SourceConvergenceState]string{
	v1beta1.SourceConvergencePending: v1beta1.UnstableReasonSourceConvergencePending,
	v1beta1.SourceConvergenceBlocked: v1beta1.UnstableReasonSourceConvergenceBlocked,
}

// divergenceIsReplicaAuditOnly reports whether every site in recovery
// carries a replica-audit divergence report, so RecoveryPending describes
// nothing but those. A report restored without provenance (an older CRD
// pruned the field) counts as an old primary's.
func divergenceIsReplicaAuditOnly(fg *v1beta1.MysqlFailoverGroup) bool {
	for _, s := range fg.Status.Sites {
		if s.RecoveryState == "" {
			continue
		}
		if s.RecoveryState != v1beta1.RecoveryStateBlocked || s.DivergenceDetectedBy != divergenceDetectedByAudit {
			return false
		}
	}
	return true
}

// gatingRecoveryState returns the recovery state of the first site whose
// recovery gates the deployment API (anything but a replica-audit
// divergence report), as a reason: "DivergentTransactions" for an old
// primary's block (or one without provenance), otherwise the state.
func gatingRecoveryState(fg *v1beta1.MysqlFailoverGroup) string {
	for _, s := range fg.Status.Sites {
		switch {
		case s.RecoveryState == "":
		case s.RecoveryState == v1beta1.RecoveryStateBlocked && s.DivergenceDetectedBy == divergenceDetectedByAudit:
		case s.RecoveryState == v1beta1.RecoveryStateBlocked:
			return v1beta1.ReasonDivergentTransactions
		default:
			return string(s.RecoveryState)
		}
	}
	return ""
}

func (m *DeploymentLeaseManager) fresh(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (*v1beta1.MysqlFailoverGroup, error) {
	fresh := &v1beta1.MysqlFailoverGroup{}
	if err := m.reader.Get(ctx, client.ObjectKeyFromObject(fg), fresh); err != nil {
		return nil, err
	}
	if fresh.UID != fg.UID {
		return nil, fmt.Errorf("failover group was replaced")
	}
	return fresh, nil
}

func (m *DeploymentLeaseManager) gate(fg *v1beta1.MysqlFailoverGroup) error {
	nn := client.ObjectKeyFromObject(fg)
	if _, pending := fg.Annotations[v1beta1.RevokeDeploymentLeasesAnnotation]; pending {
		return &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: v1beta1.UnstableReasonDeploymentRevocationPending, RetryAfterSeconds: 1}
	}
	reason := primaryObservationReason(fg)
	if effectiveRestoreDamage(fg) != nil {
		reason = v1beta1.ReasonRestoreDamagedPrimary
	}
	if reason != "" {
		return &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: reason, RetryAfterSeconds: 1}
	}
	if err := m.topologyGate(fg); err != nil {
		return err
	}
	if reason := m.plannedOperation(nn); reason != "" {
		return &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: reason, RetryAfterSeconds: 1}
	}
	return nil
}

func (m *DeploymentLeaseManager) topologyGate(fg *v1beta1.MysqlFailoverGroup) error {
	nn := client.ObjectKeyFromObject(fg)
	if _, pending := m.pending.Load(nn); pending {
		return &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: v1beta1.UnstableReasonTopologyPersistencePending, RetryAfterSeconds: 1}
	}
	if uid, observed := m.observed.Load(nn); m.requireTopology.Load() && (!observed || uid != fg.UID) {
		return &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: v1beta1.UnstableReasonTopologyNotObserved, RetryAfterSeconds: 1}
	}
	return nil
}

func sameDeploymentHolder(r *deploymentLeaseRecord, operation, instance, namespace, sa string) bool {
	return r.OperationID == operation && r.Instance == instance && r.Namespace == namespace && r.ServiceAccount == sa
}

func validDeploymentKind(kind string) bool { return kind == "migration" || kind == "failover-hold" }

func (m *DeploymentLeaseManager) Grant(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, kind, operationID, instance, namespace, serviceAccount string, ttl int) (DeploymentLeaseResult, error) {
	if !validDeploymentKind(kind) || operationID == "" || instance == "" || namespace == "" || serviceAccount == "" {
		return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 400, Code: "invalid_request"}
	}
	defer m.lockGroup(client.ObjectKeyFromObject(fg))()
	fg, err := m.fresh(ctx, fg)
	if err != nil {
		return DeploymentLeaseResult{}, err
	}
	if err := m.gate(fg); err != nil {
		metrics.DeployLeaseGrantsTotal.WithLabelValues(fg.Name, kind, "unstable").Inc()
		return DeploymentLeaseResult{}, err
	}
	if reason, _ := m.AdmissionReason(fg); reason != "" {
		metrics.DeployLeaseGrantsTotal.WithLabelValues(fg.Name, kind, "unstable").Inc()
		return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: reason, RetryAfterSeconds: 1}
	}
	if kind == "failover-hold" {
		_, migration, err := m.current(ctx, fg, "migration")
		if err != nil {
			return DeploymentLeaseResult{}, err
		}
		if migration == nil || migration.State != "active" || !sameDeploymentHolder(migration, operationID, instance, namespace, serviceAccount) {
			metrics.DeployLeaseGrantsTotal.WithLabelValues(fg.Name, kind, "unauthorized").Inc()
			return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 403, Code: "forbidden"}
		}
	}
	l, old, err := m.current(ctx, fg, kind, operationID)
	if err != nil {
		return DeploymentLeaseResult{}, err
	}
	status := 201
	created := m.now()
	if old != nil {
		if old.State == "active" {
			if !sameDeploymentHolder(old, operationID, instance, namespace, serviceAccount) {
				metrics.DeployLeaseGrantsTotal.WithLabelValues(fg.Name, kind, "conflict").Inc()
				return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 409, Code: "held", Holder: &old.DeploymentLeaseView}
			}
			status, created = 200, old.CreatedAt
		} else if old.OperationID != operationID && old.State == "revoked" {
			// Only revocations need to outlive the slot. Archiving released or
			// expired records would leak one Lease per historical operation ID
			// without gating anything: the tombstone check below rejects
			// "revoked" only.
			if err := m.archive(ctx, fg, old); err != nil {
				return DeploymentLeaseResult{}, err
			}
		}
	}
	// A revoked operation may never silently acquire a new fencing epoch.
	_, tombstone, err := m.read(ctx, fg, kind, operationID)
	if err != nil {
		return DeploymentLeaseResult{}, err
	}
	if old != nil && old.OperationID == operationID && old.State == "revoked" {
		tombstone = old
	}
	if tombstone != nil && tombstone.State == "revoked" {
		return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 409, Code: "revoked", Reason: tombstone.Reason, TopologyGeneration: fg.Status.TopologyGeneration}
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return DeploymentLeaseResult{}, err
	}
	token := hex.EncodeToString(secret)
	r := &deploymentLeaseRecord{DeploymentLeaseView: DeploymentLeaseView{Kind: kind, OperationID: operationID, Instance: instance, ExpiresAt: m.now().Add(time.Duration(max(5, min(120, ttl))) * time.Second), TopologyGeneration: fg.Status.TopologyGeneration}, Namespace: namespace, ServiceAccount: serviceAccount, TokenHash: leaseTokenHash(token), CreatedAt: created, State: "active"}
	leaseOperation := ""
	if kind == "failover-hold" {
		leaseOperation = operationID
	}
	if err := m.write(ctx, fg, l, r, leaseOperation); err != nil {
		return DeploymentLeaseResult{}, err
	}
	if kind == "failover-hold" {
		if _, err := m.currentHolds(ctx, fg); err != nil {
			return DeploymentLeaseResult{}, err
		}
	}
	// An emergency may have started while the API-server write was in flight.
	if err := m.gate(fg); err != nil {
		metrics.DeployLeaseGrantsTotal.WithLabelValues(fg.Name, kind, "unstable").Inc()
		return DeploymentLeaseResult{}, err
	}
	if err := m.validateWrite(ctx, fg, kind, operationID, true); err != nil {
		return DeploymentLeaseResult{}, err
	}
	metrics.DeployLeaseGrantsTotal.WithLabelValues(fg.Name, kind, "granted").Inc()
	if kind == "migration" {
		metrics.DeployLeasesActive.WithLabelValues(fg.Name, kind).Set(1)
	}
	return DeploymentLeaseResult{DeploymentLeaseView: r.DeploymentLeaseView, Token: token, Status: status}, nil
}

func (m *DeploymentLeaseManager) Renew(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, kind, operationID, instance, namespace, serviceAccount, token string, ttl int) (DeploymentLeaseResult, error) {
	defer m.lockGroup(client.ObjectKeyFromObject(fg))()
	return m.mutate(ctx, fg, kind, operationID, instance, namespace, serviceAccount, token, ttl, false)
}

func (m *DeploymentLeaseManager) Release(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, kind, operationID, instance, namespace, serviceAccount, token string) error {
	defer m.lockGroup(client.ObjectKeyFromObject(fg))()
	_, err := m.mutate(ctx, fg, kind, operationID, instance, namespace, serviceAccount, token, 0, true)
	return err
}

func (m *DeploymentLeaseManager) mutate(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, kind, operationID, instance, namespace, serviceAccount, token string, ttl int, release bool) (DeploymentLeaseResult, error) {
	if !validDeploymentKind(kind) {
		return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 400, Code: "invalid_request"}
	}
	fg, err := m.fresh(ctx, fg)
	if err != nil {
		return DeploymentLeaseResult{}, err
	}
	l, r, err := m.current(ctx, fg, kind, operationID)
	if err != nil {
		return DeploymentLeaseResult{}, err
	}
	if r == nil || r.OperationID != operationID {
		l, r, err = m.read(ctx, fg, kind, operationID)
		if err != nil {
			return DeploymentLeaseResult{}, err
		}
	}
	if r == nil {
		if release {
			return DeploymentLeaseResult{Status: 204}, nil
		}
		return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 404, Code: "not_found"}
	}
	if !sameDeploymentHolder(r, operationID, instance, namespace, serviceAccount) || subtle.ConstantTimeCompare([]byte(r.TokenHash), []byte(leaseTokenHash(token))) != 1 {
		return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 403, Code: "token_mismatch"}
	}
	if r.State == "revoked" {
		if release {
			return DeploymentLeaseResult{Status: 204}, nil
		}
		return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 409, Code: "revoked", Reason: r.Reason, TopologyGeneration: fg.Status.TopologyGeneration}
	}
	if r.State != "active" {
		if release {
			return DeploymentLeaseResult{Status: 204}, nil
		}
		return DeploymentLeaseResult{}, &DeploymentLeaseError{Status: 404, Code: "not_found"}
	}
	if release {
		r.State = "released"
	} else {
		if err := m.gate(fg); err != nil {
			return DeploymentLeaseResult{}, err
		}
		r.ExpiresAt = m.now().Add(time.Duration(max(5, min(120, ttl))) * time.Second)
	}
	if err := m.write(ctx, fg, l, r, ""); err != nil {
		return DeploymentLeaseResult{}, err
	}
	if release {
		if kind == "failover-hold" {
			if _, err := m.currentHolds(ctx, fg); err != nil {
				return DeploymentLeaseResult{}, err
			}
		} else {
			metrics.DeployLeasesActive.WithLabelValues(fg.Name, kind).Set(0)
		}
		return DeploymentLeaseResult{Status: 204}, nil
	}
	if err := m.gate(fg); err != nil {
		return DeploymentLeaseResult{}, err
	}
	if err := m.validateWrite(ctx, fg, kind, operationID, false); err != nil {
		return DeploymentLeaseResult{}, err
	}
	return DeploymentLeaseResult{DeploymentLeaseView: r.DeploymentLeaseView, Status: 200}, nil
}

// Reconciler-owned status writes do not take the admission mutex.
func (m *DeploymentLeaseManager) validateWrite(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, kind, operation string, grant bool) error {
	fresh, err := m.fresh(ctx, fg)
	if err != nil {
		return err
	}
	if _, pending := fresh.Annotations[v1beta1.RevokeDeploymentLeasesAnnotation]; pending {
		if _, _, err := m.current(ctx, fresh, kind, operation); err != nil {
			return err
		}
		return &DeploymentLeaseError{Status: 409, Code: "revoked", Reason: v1beta1.DeploymentLeaseRevokedByOperator, TopologyGeneration: fresh.Status.TopologyGeneration}
	}
	if fresh.Status.TopologyGeneration != fg.Status.TopologyGeneration {
		if _, _, err := m.current(ctx, fresh, kind, operation); err != nil {
			return err
		}
		return &DeploymentLeaseError{Status: 409, Code: "revoked", Reason: v1beta1.DeploymentLeaseRevokedTopologyChanged, TopologyGeneration: fresh.Status.TopologyGeneration}
	}
	if grant {
		if reason, _ := m.AdmissionReason(fresh); reason != "" {
			return &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: reason, RetryAfterSeconds: 1}
		}
	}
	return m.gate(fresh)
}

func (m *DeploymentLeaseManager) List(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) ([]DeploymentLeaseView, error) {
	_, views, err := m.Snapshot(ctx, fg)
	return views, err
}

// Snapshot returns a freshly read group and its leases from one observation.
// HTTP callers must use this group, not combine List with a separate group read.
// An in-memory operation reservation returns 423 until status can describe it.
func (m *DeploymentLeaseManager) Snapshot(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (*v1beta1.MysqlFailoverGroup, []DeploymentLeaseView, error) {
	snap, err := m.GroupSnapshot(ctx, fg)
	if err != nil {
		return nil, nil, err
	}
	return snap.Group, snap.Leases, nil
}

// DeploymentGroupSnapshot is one observation of a group for the
// deployment API: the group, its leases and its admission
// (AdmissionReason) decided on that group under the admission mutex.
type DeploymentGroupSnapshot struct {
	Group             *v1beta1.MysqlFailoverGroup
	Leases            []DeploymentLeaseView
	UnstableReason    string
	NonActiveRecovery []NonActiveSiteRecovery
}

// GroupSnapshot is Snapshot with the group's admission. The admission is
// decided after the Lease reads, which can clear a lease refusal the
// waiver consults, and a stable one is checked against the in-memory
// operation reservation then: a caller serves this result and does not
// decide admission again.
func (m *DeploymentLeaseManager) GroupSnapshot(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (DeploymentGroupSnapshot, error) {
	defer m.lockGroup(client.ObjectKeyFromObject(fg))()
	for attempt := 0; attempt < 3; attempt++ {
		fresh, err := m.fresh(ctx, fg)
		if err != nil {
			return DeploymentGroupSnapshot{}, err
		}
		if err := m.topologyGate(fresh); err != nil {
			return DeploymentGroupSnapshot{}, err
		}
		views, err := m.currentHolds(ctx, fresh)
		if err != nil {
			return DeploymentGroupSnapshot{}, err
		}
		_, r, err := m.current(ctx, fresh, "migration")
		if err != nil {
			return DeploymentGroupSnapshot{}, err
		}
		if r != nil && r.State == "active" {
			views = append([]DeploymentLeaseView{r.DeploymentLeaseView}, views...)
		}
		last, err := m.fresh(ctx, fresh)
		if err != nil {
			return DeploymentGroupSnapshot{}, err
		}
		if err := m.topologyGate(last); err != nil {
			return DeploymentGroupSnapshot{}, err
		}
		if last.ResourceVersion != fresh.ResourceVersion {
			continue
		}
		reason, waived := m.AdmissionReason(fresh)
		if reason == "" {
			if err := m.gate(fresh); err != nil {
				return DeploymentGroupSnapshot{}, err
			}
		}
		return DeploymentGroupSnapshot{Group: fresh, Leases: views, UnstableReason: reason, NonActiveRecovery: waived}, nil
	}
	return DeploymentGroupSnapshot{}, &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: v1beta1.UnstableReasonTopologyObservationChanged, RetryAfterSeconds: 1}
}

func (m *DeploymentLeaseManager) Hold(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (*DeploymentLeaseView, error) {
	defer m.lockGroup(client.ObjectKeyFromObject(fg))()
	fg, err := m.fresh(ctx, fg)
	if err != nil {
		return nil, err
	}
	return m.hold(ctx, fg)
}

func (m *DeploymentLeaseManager) hold(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (*DeploymentLeaseView, error) {
	holds, err := m.currentHolds(ctx, fg)
	if err != nil {
		return nil, err
	}
	if len(holds) == 0 {
		return nil, nil
	}
	return &holds[0], nil
}

// BeginPlanned atomically checks holds and reserves admission. The caller must
// persist its operation phase before EndPlanned, and never retain the mutex.
func (m *DeploymentLeaseManager) BeginPlanned(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, operation string) (*DeploymentLeaseView, error) {
	nn := client.ObjectKeyFromObject(fg)
	defer m.lockGroup(nn)()
	fg, err := m.fresh(ctx, fg)
	if err != nil {
		return nil, err
	}
	if _, pending := fg.Annotations[v1beta1.RevokeDeploymentLeasesAnnotation]; pending {
		return nil, m.gate(fg)
	}
	hold, err := m.hold(ctx, fg)
	if err != nil || hold != nil {
		return hold, err
	}
	if effectiveRestoreDamage(fg) != nil && operation != deploymentOperationRestoreInPlace {
		return nil, &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: v1beta1.ReasonRestoreDamagedPrimary}
	}
	// Another operation is refused while a planned-failover run owns the
	// sites, holds a (possibly provisional) claim, or a hold stands: the
	// durable hold counts on its own, so a hold is refused before the
	// claim slot has been hydrated from it (after a restart).
	if (operation != deploymentOperationPlannedFailover && (plannedFailoverOwnsSites(fg) || m.claimHeld(fg) || PlannedHoldFrom(fg) != nil)) ||
		(operation != deploymentOperationRestoreInPlace && inPlaceRestoreInFlight(fg)) ||
		(operation != deploymentOperationOrderedUpdate && orderedUpdateInProgress(fg)) {
		return nil, &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: v1beta1.UnstableReasonConcurrentOperation, RetryAfterSeconds: 1}
	}
	if _, pending := m.pending.Load(nn); pending {
		return nil, &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: v1beta1.UnstableReasonTopologyPersistencePending, RetryAfterSeconds: 1}
	}
	if current := m.plannedOperation(nn); current != "" {
		return nil, &DeploymentLeaseError{Status: 423, Code: "unstable", Reason: current}
	}
	m.setPlannedOperation(nn, operation)
	return nil, nil
}

func (m *DeploymentLeaseManager) EndPlanned(fg *v1beta1.MysqlFailoverGroup) {
	nn := client.ObjectKeyFromObject(fg)
	defer m.lockGroup(nn)()
	m.clearPlannedOperation(nn)
}

// TopologyPending closes admission without consulting leases or taking locks.
func (m *DeploymentLeaseManager) TopologyPending(nn types.NamespacedName) uint64 {
	epoch := m.epoch.Add(1)
	for {
		old, loaded := m.pending.LoadOrStore(nn, epoch)
		if !loaded || old.(uint64) >= epoch || m.pending.CompareAndSwap(nn, old, epoch) {
			break
		}
	}
	return epoch
}

// TopologyPersisted revokes old generations before reopening admission.
func (m *DeploymentLeaseManager) TopologyPersisted(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, epoch uint64) error {
	defer m.lockGroup(client.ObjectKeyFromObject(fg))()
	fg, err := m.fresh(ctx, fg)
	if err != nil {
		return err
	}
	if err := m.pruneLeaseRefusals(ctx, fg); err != nil {
		return err
	}
	if _, _, err := m.current(ctx, fg, "migration"); err != nil {
		return err
	}
	if _, err := m.currentHolds(ctx, fg); err != nil {
		return err
	}
	if m.pending.CompareAndDelete(client.ObjectKeyFromObject(fg), epoch) {
		m.observed.Store(client.ObjectKeyFromObject(fg), fg.UID)
	}
	return nil
}

func (m *DeploymentLeaseManager) Revoke(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, reason string) error {
	if reason != v1beta1.DeploymentLeaseRevokedTopologyChanged && reason != v1beta1.DeploymentLeaseRevokedByOperator {
		return fmt.Errorf("invalid revocation reason")
	}
	defer m.lockGroup(client.ObjectKeyFromObject(fg))()
	fg, err := m.fresh(ctx, fg)
	if err != nil {
		return err
	}
	return m.revoke(ctx, fg, reason)
}

// reconcileRevocation runs before operation-specific reconcile early returns.
// Admission stays closed until every revocation and annotation removal persist.
func (m *DeploymentLeaseManager) reconcileRevocation(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	defer m.lockGroup(client.ObjectKeyFromObject(fg))()
	fresh, err := m.fresh(ctx, fg)
	if err != nil {
		return err
	}
	request, pending := fresh.Annotations[v1beta1.RevokeDeploymentLeasesAnnotation]
	if !pending {
		// The informer can still carry a completed request, including after
		// an annotation removal committed but its response was lost.
		*fg = *fresh
		return nil
	}
	if err := m.revoke(ctx, fresh, v1beta1.DeploymentLeaseRevokedByOperator); err != nil {
		return err
	}
	fresh, err = m.fresh(ctx, fresh)
	if err != nil {
		return err
	}
	current, pending := fresh.Annotations[v1beta1.RevokeDeploymentLeasesAnnotation]
	if pending {
		if current != request {
			return fmt.Errorf("deployment lease revocation request changed")
		}
		patch := client.MergeFromWithOptions(fresh.DeepCopy(), client.MergeFromWithOptimisticLock{})
		delete(fresh.Annotations, v1beta1.RevokeDeploymentLeasesAnnotation)
		if err := m.client.Patch(ctx, fresh, patch); err != nil {
			return err
		}
	}
	*fg = *fresh
	return nil
}

// Caller holds fg's group admission lock and supplies an uncached group observation.
func (m *DeploymentLeaseManager) revoke(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, reason string) error {
	holds, err := m.currentHolds(ctx, fg)
	if err != nil {
		return err
	}
	for _, view := range append(holds, DeploymentLeaseView{Kind: "migration"}) {
		kind := view.Kind
		l, r, err := m.current(ctx, fg, kind, view.OperationID)
		if err != nil {
			return err
		}
		if r == nil || r.State != "active" {
			continue
		}
		r.State, r.Reason = "revoked", reason
		if err := m.write(ctx, fg, l, r, ""); err != nil {
			return err
		}
		m.revocation(fg, r)
		metrics.DeployLeasesActive.WithLabelValues(fg.Name, kind).Set(0)
	}
	return nil
}

type deploymentTopologyConfirmation struct {
	fg    *v1beta1.MysqlFailoverGroup
	epoch uint64
}

func (m *DeploymentLeaseManager) confirmTopology(fg *v1beta1.MysqlFailoverGroup, epoch uint64) {
	nn := client.ObjectKeyFromObject(fg)
	next := &deploymentTopologyConfirmation{fg: fg.DeepCopy(), epoch: epoch}
	for {
		old, loaded := m.confirmed.LoadOrStore(nn, next)
		if !loaded {
			break
		}
		previous := old.(*deploymentTopologyConfirmation)
		if previous.epoch > epoch {
			break
		}
		if m.confirmed.CompareAndSwap(nn, old, next) {
			break
		}
	}
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// Lease housekeeping is isolated from the topology polling loop: a stalled
// Lease API request must not delay the next emergency failover decision.
func (m *DeploymentLeaseManager) run(ctx context.Context, logger *slog.Logger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-m.wake:
		}
		m.confirmed.Range(func(key, value any) bool {
			confirmation := value.(*deploymentTopologyConfirmation)
			probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := m.TopologyPersisted(probeCtx, confirmation.fg, confirmation.epoch)
			cancel()
			if apierrors.IsNotFound(err) {
				m.confirmed.CompareAndDelete(key, value)
				m.observed.Delete(key)
				for _, kind := range []string{"migration", "failover-hold"} {
					metrics.DeployLeasesActive.DeleteLabelValues(confirmation.fg.Name, kind)
					metrics.DeployLeaseAgeSeconds.DeleteLabelValues(confirmation.fg.Name, kind)
				}
				return ctx.Err() == nil
			}
			if err != nil && ctx.Err() == nil {
				logger.Warn("deployment lease housekeeping failed", "group", confirmation.fg.Name, "error", err)
			}
			return ctx.Err() == nil
		})
	}
}
