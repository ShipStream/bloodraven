// Package auxauth authenticates sidecar reports on the operator's auxiliary
// /active-site endpoint: a projected ServiceAccount token of audience
// sidecar.AuxAudience, reviewed with a TokenReview and bound to the pod and
// site the report names. Only an accepted report is fence evidence; every
// caller still gets its answer.
package auxauth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	authclient "k8s.io/client-go/kubernetes/typed/authentication/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/auxreason"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Bounds of the verifier.
const (
	// ReviewTimeout bounds one request's authentication: half the
	// sidecar's 2s request timeout. A request that exceeds it is answered
	// as unverifiable.
	ReviewTimeout = time.Second
	// positiveTTL caps a positive cache entry, below the token's exp.
	positiveTTL = time.Hour
	// maxPositive bounds the bound cache: identities bound to a pod of a
	// group the operator runs, in the namespace queried. A full cache
	// refuses new entries and never evicts a valid one; no token of a pod
	// outside the managed groups ever takes a slot.
	maxPositive = 4096
	// maxUnbound bounds the unbound cache: identities a TokenReview
	// established that are not bound to a group pod yet (the pod is not
	// listed yet, or the token is of a pod of no managed group). A full
	// cache evicts its oldest entry, so tokens from outside the managed
	// groups churn among themselves and never hold the bound cache.
	maxUnbound = 512
	// negativeTTL and maxNegative bound the negative cache of definitive
	// review failures.
	negativeTTL = 10 * time.Second
	maxNegative = 1024
	// The TokenReview lanes of a cache miss: a per-pod allowance for a miss
	// whose token's (unverified) claims name a listed, non-terminal pod of
	// the queried group by name and UID, the reserved lane for a miss from
	// a listed pod IP of the group, and the shared lane for every other
	// miss. A pod's own sidecar needs one review per token (the kubelet
	// rotates it about every 48 minutes) and one after an operator restart,
	// so the per-pod allowance is generous for it, and no flood that does
	// not know a pod's UID can spend it: the sidecars of a group behind
	// SNAT or a mesh, whose requests never come from their pods' IPs, still
	// get their reviews during a flood.
	podLaneRate, podLaneBurst   = 0.5, 4
	reservedRate, reservedBurst = 20, 40
	sharedRate, sharedBurst     = 30, 60
	// maxPodLanes bounds the per-pod allowances; a full allowance is the
	// same as none, so those are dropped first. Past it, a pod shares one
	// of overflowLanes persistent allowances, chosen by its UID, so its
	// misses stay rate-limited.
	maxPodLanes   = 4096
	overflowLanes = 64
	// rejectLogInterval rate-limits the "aux report rejected" WARN per
	// claimed pod and reason; maxRejectLog bounds its memory.
	rejectLogInterval = 10 * time.Minute
	maxRejectLog      = 1024
)

// Extras of a pod-bound token in a TokenReview's user info.
const (
	extraPodName = "authentication.kubernetes.io/pod-name"
	extraPodUID  = "authentication.kubernetes.io/pod-uid"
)

// Result labels of metrics.AuxAuthTotal.
const (
	resultAccepted = "accepted"
	resultRejected = "rejected"
)

// Request is one /active-site request as the operator's handler received
// it.
type Request struct {
	Namespace, Group string
	// GroupUID is the UID of the group incarnation the answering manager
	// runs. A report binds only to a pod labelled with it
	// (v1beta1.FailoverGroupUIDLabel), and a cache entry validated for one
	// incarnation proves nothing for a group recreated under the same name
	// (a still-terminating pod of the old group never proves for the new
	// one). Empty, nothing binds: the report is unverifiable.
	GroupUID types.UID
	// Report is the sidecar's report (nil: a request without one).
	Report *sidecar.SidecarReport
	// Authorization is the request's Authorization header.
	Authorization string
	// Remote is the client's IP address.
	Remote string
	// Arrival is when the request arrived: the authentication is bounded
	// at ReviewTimeout from it.
	Arrival time.Time
}

// ListedPod is a MySQL pod of the group as the informer lists it.
type ListedPod struct {
	Name string
	Site string
	UID  types.UID
	// Ending: the pod has a deletion timestamp. Terminal: its phase is
	// Succeeded or Failed.
	Ending   bool
	Terminal bool
}

// Result is what the verifier established about a request.
type Result struct {
	// Accepted: the report was authenticated and bound to its pod.
	Accepted bool
	// Reason is why not (sidecar.Reject*), "" when accepted.
	Reason string
	// RemotePod is the group's non-terminal MySQL pod with Remote among
	// its IPs, "" when none (the pod the report names when several have
	// it). A capability signal and a lane priority, never authentication.
	RemotePod string
	// RemotePodUID is RemotePod's UID ("" when RemotePod is "").
	RemotePodUID types.UID
	// Listed are the group's MySQL pods the informer lists, its site pods
	// only (no backup, verification or restore Job pod), terminal ones
	// included (nil when the listing failed).
	Listed []ListedPod
}

// identity is a reviewed token's ServiceAccount and pod, cached by the
// token's hash.
type identity struct {
	namespace      string
	serviceAccount string
	podName        string
	podUID         string
	// group, groupUID and site are the failover group, its incarnation
	// and the site the binding was validated for (bindingValidated).
	group    string
	groupUID types.UID
	site     string
	expires  time.Time
	// bindingValidated: the binding was checked against the informer's
	// listing of the pod, as a pod of group at site. Only such an entry is
	// accepted once the pod is no longer listed (a force-deleted pod's last
	// reports), and only for that group incarnation and site: another group
	// of the namespace with a site of the same name never lists the pod,
	// and a group recreated under the same name is another incarnation.
	bindingValidated bool
}

// unboundEntry is an identity a review established that is not bound to
// a group pod yet, with when it was cached (the oldest is evicted first).
type unboundEntry struct {
	id    identity
	added uint64
}

// negative is a definitive review failure, cached briefly.
type negative struct {
	reason  string
	expires time.Time
}

// reviewOutcome is the shared result of one TokenReview flight.
type reviewOutcome struct {
	id     identity
	reason string
	// definitive: the failure is a property of the token (negative cache).
	definitive bool
	// detail is the review's status.error, for the rejection log.
	detail string
}

// Verifier authenticates /active-site reports.
type Verifier struct {
	reviews authclient.TokenReviewInterface
	pods    client.Reader
	logger  *slog.Logger
	now     func() time.Time
	timeout time.Duration

	mu sync.Mutex
	// positive holds bound identities only (bindingValidated), unbound the
	// reviewed ones not bound yet; unboundSeq orders unbound's entries.
	positive   map[[32]byte]identity
	unbound    map[[32]byte]unboundEntry
	unboundSeq uint64
	negative   map[[32]byte]negative
	logged     map[string]time.Time

	flights  singleflight.Group
	reserved *tokenBucket
	shared   *tokenBucket
	// podLanes are the per-pod allowances, by pod UID (under mu), and
	// overflow the shared allowances of pods past maxPodLanes.
	podLanes map[types.UID]*tokenBucket
	overflow [overflowLanes]*tokenBucket
}

// Config configures a Verifier.
type Config struct {
	// Reviews creates TokenReviews.
	Reviews authclient.TokenReviewInterface
	// Pods reads pods, from the informer cache.
	Pods   client.Reader
	Logger *slog.Logger
	// Now is the clock (nil: time.Now).
	Now func() time.Time
	// Timeout overrides ReviewTimeout (tests).
	Timeout time.Duration
}

// NewVerifier returns a Verifier.
func NewVerifier(cfg Config) *Verifier {
	v := &Verifier{
		reviews:  cfg.Reviews,
		pods:     cfg.Pods,
		logger:   cfg.Logger,
		now:      cfg.Now,
		timeout:  cfg.Timeout,
		positive: make(map[[32]byte]identity),
		unbound:  make(map[[32]byte]unboundEntry),
		negative: make(map[[32]byte]negative),
		logged:   make(map[string]time.Time),
		reserved: newTokenBucket(reservedRate, reservedBurst),
		shared:   newTokenBucket(sharedRate, sharedBurst),
		podLanes: make(map[types.UID]*tokenBucket),
	}
	if v.logger == nil {
		v.logger = slog.Default()
	}
	if v.now == nil {
		v.now = time.Now
	}
	if v.timeout <= 0 {
		v.timeout = ReviewTimeout
	}
	for i := range v.overflow {
		v.overflow[i] = newTokenBucket(podLaneRate, podLaneBurst)
	}
	return v
}

// TakeReserved spends a token of the reserved lane (the capability probe's
// canary review runs through it).
func (v *Verifier) TakeReserved() bool { return v.reserved.take(v.now()) }

// SiteDeploymentName is the name of a site's Deployment, which names its
// ReplicaSets' prefix. It must match the controller's resourceName.
func SiteDeploymentName(group, site string) string {
	return fmt.Sprintf("mysql-%s-%s", group, site)
}

// Verify authenticates req. It never calls the API for a request without
// a report, for a token the precheck rejects, or on a cache hit; a miss
// waits at most until req.Arrival plus the timeout. It takes no lock of
// the caller's and holds its own only for cache reads and writes.
func (v *Verifier) Verify(ctx context.Context, req Request) Result {
	pods, listErr := v.groupPods(ctx, req.Namespace, req.Group)
	res := Result{}
	if listErr == nil {
		res.Listed = make([]ListedPod, 0, len(pods))
		for i := range pods {
			res.Listed = append(res.Listed, ListedPod{Name: pods[i].Name, Site: pods[i].Labels[v1beta1.SiteLabel], UID: pods[i].UID,
				Ending: pods[i].DeletionTimestamp != nil, Terminal: podTerminal(&pods[i])})
			if podTerminal(&pods[i]) || !podHasIP(&pods[i], req.Remote) {
				// A terminal pod keeps its IP in status while the IP may
				// already serve another pod.
				continue
			}
			if res.RemotePod == "" || (req.Report != nil && pods[i].Name == req.Report.Pod) {
				res.RemotePod, res.RemotePodUID = pods[i].Name, pods[i].UID
			}
		}
	}
	var detail string
	res.Accepted, res.Reason, detail = v.authenticate(ctx, req, pods, listErr == nil, res.RemotePod)
	v.count(req, res, pods, detail)
	return res
}

// authenticate is Verify's decision: accepted, or the reason and the
// review's error text (when a TokenReview gave one).
func (v *Verifier) authenticate(ctx context.Context, req Request, pods []corev1.Pod, listed bool, remotePod string) (bool, string, string) {
	if req.Report == nil {
		return false, sidecar.RejectNoReport, ""
	}
	if strings.TrimSpace(req.Authorization) == "" {
		return false, sidecar.RejectNoToken, ""
	}
	scheme, token, ok := strings.Cut(strings.TrimSpace(req.Authorization), " ")
	token = strings.TrimSpace(token)
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" || len(token) > sidecar.MaxAuxTokenBytes {
		return false, sidecar.RejectMalformed, ""
	}
	now := v.now()
	claims, reason := precheck(token, now)
	if reason != "" {
		return false, reason, ""
	}
	key := sha256.Sum256([]byte(token))

	id, hit, inBound := v.cached(key, now)
	if hit {
		if p := findPod(pods, id.podName); p != nil && string(p.UID) != id.podUID {
			// The informer lists another pod of that name: the token's pod
			// is gone, and so is the entry.
			v.mu.Lock()
			delete(v.positive, key)
			delete(v.unbound, key)
			v.syncCacheGaugesLocked()
			v.mu.Unlock()
			hit, inBound = false, false
		}
	}
	if !hit {
		if reason, ok := v.negativeHit(key, now); ok {
			return false, reason, ""
		}
		out, ok := v.review(ctx, req, key, token, claims, v.lanes(req, claims, pods, remotePod))
		if !ok {
			return false, sidecar.RejectUnverifiable, ""
		}
		if out.reason != "" {
			return false, out.reason, out.detail
		}
		id = out.id
	}
	accepted, reason := v.bind(ctx, req, key, id, inBound, pods, listed)
	return accepted, reason, ""
}

// cached returns the cached identity for key, if it is live, and whether
// it is in the bound cache.
func (v *Verifier) cached(key [32]byte, now time.Time) (id identity, hit, inBound bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if id, ok := v.positive[key]; ok {
		if now.Before(id.expires) {
			return id, true, true
		}
		delete(v.positive, key)
		v.syncCacheGaugesLocked()
	}
	if e, ok := v.unbound[key]; ok {
		if now.Before(e.id.expires) {
			return e.id, true, false
		}
		delete(v.unbound, key)
		v.syncCacheGaugesLocked()
	}
	return identity{}, false, false
}

func (v *Verifier) negativeHit(key [32]byte, now time.Time) (string, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	n, ok := v.negative[key]
	if ok && !now.Before(n.expires) {
		delete(v.negative, key)
		v.syncCacheGaugesLocked()
		return "", false
	}
	return n.reason, ok
}

// lanes are the TokenReview lanes a miss may spend, in order: the
// allowance of the pod its token's claims name, when those claims name a
// listed, non-terminal MySQL pod of the queried group and namespace by
// name and UID and the report names the same pod; then the reserved lane
// when it comes from a listed pod IP of the group, or else the shared
// lane. The claims are not verified yet: they choose a lane, never an
// identity. A pod's UID is in no answer of the operator or a sidecar, so
// a flood that does not read the group's pods from the Kubernetes API
// cannot spend a pod's allowance.
func (v *Verifier) lanes(req Request, claims tokenClaims, pods []corev1.Pod, remotePod string) []*tokenBucket {
	out := make([]*tokenBucket, 0, 2)
	if pod := claimedPod(req, claims, pods); pod != nil {
		out = append(out, v.podLane(pod.UID))
	}
	if remotePod != "" {
		return append(out, v.reserved)
	}
	return append(out, v.shared)
}

// claimedPod is the listed, non-terminal pod a miss's unverified claims
// name, by namespace, name and UID, when the report names it too.
func claimedPod(req Request, claims tokenClaims, pods []corev1.Pod) *corev1.Pod {
	k := claims.Kube
	if req.Report == nil || k.Namespace != req.Namespace || k.Pod.Name == "" || k.Pod.UID == "" || k.Pod.Name != req.Report.Pod {
		return nil
	}
	p := findPod(pods, k.Pod.Name)
	if p == nil || podTerminal(p) || string(p.UID) != k.Pod.UID {
		return nil
	}
	return p
}

// podLane is the allowance of the pod with uid.
func (v *Verifier) podLane(uid types.UID) *tokenBucket {
	v.mu.Lock()
	defer v.mu.Unlock()
	if b, ok := v.podLanes[uid]; ok {
		return b
	}
	if len(v.podLanes) >= maxPodLanes {
		now := v.now()
		for k, b := range v.podLanes {
			if b.full(now) {
				delete(v.podLanes, k)
			}
		}
		if len(v.podLanes) >= maxPodLanes {
			// Every allowance is in use: the pod shares a persistent
			// overflow allowance, chosen by its UID, with the other pods
			// past the bound that hash to it. Each miss spends from it, so
			// the per-pod rate still holds for the share.
			h := fnv.New32a()
			_, _ = h.Write([]byte(uid))
			return v.overflow[h.Sum32()%overflowLanes]
		}
	}
	b := newTokenBucket(podLaneRate, podLaneBurst)
	v.podLanes[uid] = b
	return b
}

// review sends one TokenReview per token hash at a time (singleflight),
// through the first of the request's lanes that has room, and waits for it
// until the request's deadline. ok is false when the deadline passed
// first.
func (v *Verifier) review(ctx context.Context, req Request, key [32]byte, token string, claims tokenClaims, lanes []*tokenBucket) (reviewOutcome, bool) {
	arrival := req.Arrival
	if arrival.IsZero() {
		arrival = v.now()
	}
	deadline := arrival.Add(v.timeout)
	wait := deadline.Sub(v.now())
	if wait <= 0 {
		return reviewOutcome{}, false
	}
	ch := v.flights.DoChan(hex.EncodeToString(key[:]), func() (any, error) {
		now := v.now()
		if !slices.ContainsFunc(lanes, func(b *tokenBucket) bool { return b.take(now) }) {
			return reviewOutcome{reason: sidecar.RejectRateLimited}, nil
		}
		// The flight is not tied to one caller's request: a client that
		// hangs up does not fail the others that joined it.
		rctx, cancel := context.WithTimeout(context.Background(), v.timeout)
		defer cancel()
		out := v.doReview(rctx, token, claims)
		v.store(key, out)
		return out, nil
	})
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case r := <-ch:
		return r.Val.(reviewOutcome), true
	case <-timer.C:
		return reviewOutcome{}, false
	case <-ctx.Done():
		return reviewOutcome{}, false
	}
}

// doReview sends the TokenReview and reads the identity off it.
func (v *Verifier) doReview(ctx context.Context, token string, claims tokenClaims) reviewOutcome {
	start := time.Now()
	review, err := v.reviews.Create(ctx, &authv1.TokenReview{Spec: authv1.TokenReviewSpec{
		Token: token, Audiences: []string{sidecar.AuxAudience},
	}}, metav1.CreateOptions{})
	metrics.AuxTokenReviewDurationSeconds.Observe(time.Since(start).Seconds())
	if err != nil {
		// Transport errors, timeouts, 429 and 5xx say nothing about the
		// token: never cached.
		return reviewOutcome{reason: sidecar.RejectUnverifiable, detail: err.Error()}
	}
	out := identityFromReview(review, claims)
	if out.reason == "" {
		out.id.expires = time.Unix(claims.Expiry, 0)
		if capAt := v.now().Add(positiveTTL); capAt.Before(out.id.expires) {
			out.id.expires = capAt
		}
	}
	return out
}

// identityFromReview reads the pod-bound identity off a TokenReview's
// status: the user's pod extras, or (when absent) the token's own pod
// claims, which the review has just authenticated.
func identityFromReview(review *authv1.TokenReview, claims tokenClaims) reviewOutcome {
	st := review.Status
	if !st.Authenticated || st.Error != "" {
		// The API server puts every authenticator's error in status.error,
		// a definitive rejection (a bad signature, an expired or
		// invalidated token) and a check it could not complete (a webhook
		// authenticator or a lookup that failed) alike, so the text cannot
		// tell them apart. Only a review that names no error, which no
		// authenticator recognised, is cached; one with an error is
		// reviewed again on the next request, so a transient fault costs
		// no more than that request.
		return reviewOutcome{reason: sidecar.RejectInvalid, definitive: st.Error == "", detail: st.Error}
	}
	if !slices.Contains(st.Audiences, sidecar.AuxAudience) {
		return reviewOutcome{reason: sidecar.RejectWrongAudience, definitive: true}
	}
	parts := strings.Split(st.User.Username, ":")
	if len(parts) != 4 || parts[0] != "system" || parts[1] != "serviceaccount" || parts[2] == "" || parts[3] == "" {
		return reviewOutcome{reason: sidecar.RejectInvalid, definitive: true}
	}
	id := identity{namespace: parts[2], serviceAccount: parts[3]}
	if names := st.User.Extra[extraPodName]; len(names) == 1 {
		id.podName = names[0]
	}
	if uids := st.User.Extra[extraPodUID]; len(uids) == 1 {
		id.podUID = uids[0]
	}
	if id.podName == "" || id.podUID == "" {
		if claims.Kube.Namespace != id.namespace || claims.Kube.ServiceAccount.Name != id.serviceAccount {
			return reviewOutcome{reason: sidecar.RejectInvalid, definitive: true}
		}
		id.podName, id.podUID = claims.Kube.Pod.Name, claims.Kube.Pod.UID
	}
	if id.podName == "" || id.podUID == "" {
		// Not a pod-bound token: it cannot be bound to the pod a report
		// names.
		return reviewOutcome{reason: sidecar.RejectPodMismatch, definitive: true}
	}
	return reviewOutcome{id: id}
}

// IdentityFromReview is identityFromReview for the capability probe: the
// pod name of a reviewed token, or the reject reason.
func IdentityFromReview(review *authv1.TokenReview, token string) (pod, reason string) {
	claims, _ := decodeClaims(token)
	out := identityFromReview(review, claims)
	return out.id.podName, out.reason
}

// store caches a review's outcome: a positive one in the unbound cache
// (bind moves it to the bound cache once it is bound to a group pod), a
// definitive failure for negativeTTL. The unbound cache evicts its oldest
// entry when full; the negative cache refuses new entries.
func (v *Verifier) store(key [32]byte, out reviewOutcome) {
	now := v.now()
	v.mu.Lock()
	defer v.mu.Unlock()
	defer v.syncCacheGaugesLocked()
	switch {
	case out.reason == "":
		if _, ok := v.positive[key]; ok {
			// Bound already (a review that raced a bind of the same token).
			return
		}
		v.putUnboundLocked(key, out.id, now)
	case out.definitive:
		if _, ok := v.negative[key]; !ok && len(v.negative) >= maxNegative {
			for k, e := range v.negative {
				if !now.Before(e.expires) {
					delete(v.negative, k)
				}
			}
			if len(v.negative) >= maxNegative {
				return
			}
		}
		v.negative[key] = negative{reason: out.reason, expires: now.Add(negativeTTL)}
	}
}

// putUnboundLocked caches id as not bound yet, evicting the expired
// entries and then the oldest one when the cache is full. Callers hold
// v.mu.
func (v *Verifier) putUnboundLocked(key [32]byte, id identity, now time.Time) {
	if _, ok := v.unbound[key]; !ok && len(v.unbound) >= maxUnbound {
		var oldest [32]byte
		first := true
		var at uint64
		for k, e := range v.unbound {
			if !now.Before(e.id.expires) {
				delete(v.unbound, k)
				continue
			}
			if first || e.added < at {
				oldest, at, first = k, e.added, false
			}
		}
		if len(v.unbound) >= maxUnbound {
			delete(v.unbound, oldest)
		}
	}
	v.unboundSeq++
	v.unbound[key] = unboundEntry{id: id, added: v.unboundSeq}
}

// putBound caches id, bound to a pod of a group the operator runs, in the
// bound cache and drops it from the unbound one. A full bound cache first
// drops its expired entries, and then refuses (the identity stays in the
// unbound cache): a valid bound entry is never evicted, and every entry of
// the bound cache is bound, so nothing from outside the managed groups
// competes for a slot.
func (v *Verifier) putBound(key [32]byte, id identity) {
	now := v.now()
	v.mu.Lock()
	defer v.mu.Unlock()
	defer v.syncCacheGaugesLocked()
	if _, ok := v.positive[key]; !ok && len(v.positive) >= maxPositive {
		for k, e := range v.positive {
			if !now.Before(e.expires) {
				delete(v.positive, k)
			}
		}
		if len(v.positive) >= maxPositive {
			v.putUnboundLocked(key, id, now)
			return
		}
	}
	v.positive[key] = id
	delete(v.unbound, key)
}

// syncCacheGaugesLocked exports the caches' sizes
// (metrics.AuxTokenCacheEntries). Callers hold v.mu.
func (v *Verifier) syncCacheGaugesLocked() {
	metrics.AuxTokenCacheEntries.WithLabelValues("bound").Set(float64(len(v.positive)))
	metrics.AuxTokenCacheEntries.WithLabelValues("unbound").Set(float64(len(v.unbound)))
	metrics.AuxTokenCacheEntries.WithLabelValues("negative").Set(float64(len(v.negative)))
}

// bind checks that the identity is the pod and site the report names by the
// informer's listing. A binding failure is not negatively cached: the
// identity is, so it costs no API call, and a query-dependent failure must
// not deny the token's own sidecar. inBound: id came from the bound cache.
func (v *Verifier) bind(ctx context.Context, req Request, key [32]byte, id identity, inBound bool, pods []corev1.Pod, listed bool) (bool, string) {
	r := req.Report
	if id.namespace != req.Namespace || r.Pod == "" || r.Pod != id.podName {
		return false, sidecar.RejectPodMismatch
	}
	if req.GroupUID == "" {
		// No incarnation to bind to (a caller that does not know which
		// group it answers for).
		return false, sidecar.RejectUnverifiable
	}
	if id.bindingValidated && (id.group != req.Group || id.groupUID != req.GroupUID) {
		// Validated as a pod of another group of the namespace, or of an
		// earlier incarnation of this one (deleted and recreated under
		// the same name): a token of that pod proves nothing here, whether
		// the pod is gone or still listed (its labels match the new
		// group's while it terminates). A validated identity never moves
		// to another incarnation.
		return false, sidecar.RejectPodMismatch
	}
	pod := findPod(pods, id.podName)
	if pod == nil || !listed {
		// Not listed for the group: a deleted pod (accepted only on an
		// entry validated while it was listed, for this group incarnation
		// and site), a pod of something else, or one the informer has not
		// seen yet.
		if id.bindingValidated && id.site == r.Site {
			return true, ""
		}
		if id.bindingValidated {
			return false, sidecar.RejectSiteMismatch
		}
		var other corev1.Pod
		if err := v.pods.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: id.podName}, &other); err == nil && string(other.UID) == id.podUID {
			// The token's pod exists but is not a pod of this group.
			return false, sidecar.RejectPodMismatch
		}
		// Deleted before it was ever bound, not in the cache yet, or the
		// listing failed: nothing to bind it to now.
		return false, sidecar.RejectUnverifiable
	}
	if string(pod.UID) != id.podUID {
		return false, sidecar.RejectPodMismatch
	}
	if pod.Labels[v1beta1.FailoverGroupLabel] != req.Group || pod.Labels[v1beta1.SiteLabel] != r.Site {
		return false, sidecar.RejectSiteMismatch
	}
	if pod.Labels[v1beta1.FailoverGroupUIDLabel] != string(req.GroupUID) {
		// A pod of another incarnation of the group, still listed under
		// its name (a group deleted and recreated while the old pods
		// terminate, or an informer that lags), or one rendered before the
		// label existed. The label is in the same pod template render as
		// the aux token mount checked below
		// (deployment-pod-render-v10-sidecar-aux-token-group-uid), so a pod
		// without it has no token to send either.
		return false, sidecar.RejectPodMismatch
	}
	sa := pod.Spec.ServiceAccountName
	if sa == "" {
		sa = "default"
	}
	if sa != id.serviceAccount {
		return false, sidecar.RejectPodMismatch
	}
	owner := metav1.GetControllerOf(pod)
	if owner == nil || owner.Kind != "ReplicaSet" || !strings.HasPrefix(owner.Name, SiteDeploymentName(req.Group, r.Site)+"-") {
		return false, sidecar.RejectPodMismatch
	}
	if !SidecarMountsAuxToken(&pod.Spec) {
		return false, sidecar.RejectPodMismatch
	}
	// A validated entry of another group or incarnation was refused above,
	// so this only binds a new entry or moves one to another site of the
	// same incarnation.
	if !inBound || !id.bindingValidated || id.site != r.Site {
		id.bindingValidated, id.group, id.groupUID, id.site = true, req.Group, req.GroupUID, r.Site
		v.putBound(key, id)
	}
	return true, ""
}

// SitePodAppName is the app.kubernetes.io/name label of a group's MySQL
// site pods. The group label alone also selects its backup, verification
// and restore Job pods, which keep their IPs in status after they finish.
const SitePodAppName = "mysql"

// groupPods lists the group's MySQL site pods from the informer cache.
func (v *Verifier) groupPods(ctx context.Context, ns, group string) ([]corev1.Pod, error) {
	if v.pods == nil {
		return nil, errors.New("no pod reader")
	}
	var list corev1.PodList
	if err := v.pods.List(ctx, &list, client.InNamespace(ns), client.MatchingLabels{
		v1beta1.FailoverGroupLabel: group, "app.kubernetes.io/name": SitePodAppName}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

// podTerminal reports whether p's containers have all stopped for good
// (Succeeded or Failed, an evicted pod among them).
func podTerminal(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

func findPod(pods []corev1.Pod, name string) *corev1.Pod {
	for i := range pods {
		if pods[i].Name == name {
			return &pods[i]
		}
	}
	return nil
}

// count records the result in metrics.AuxAuthTotal and logs a rejected
// report, rate-limited per claimed pod and reason for a pod the group
// lists, and per group and reason for any other name, so names a client
// makes up cannot crowd a listed pod's line out of the limiter. A request
// without a report is counted, never logged: a runbook's curl is no event.
// detail is the TokenReview's error text, when it gave one.
func (v *Verifier) count(req Request, res Result, pods []corev1.Pod, detail string) {
	if res.Accepted {
		reason := auxreason.OK
		if p := findPod(pods, req.Report.Pod); p == nil || !podHasIP(p, req.Remote) {
			reason = auxreason.RemoteMismatch
		}
		metrics.AuxAuthTotal.WithLabelValues(resultAccepted, string(reason)).Inc()
		return
	}
	metrics.AuxAuthTotal.WithLabelValues(resultRejected, string(auxreason.Label(res.Reason))).Inc()
	if req.Report == nil {
		return
	}
	key := req.Namespace + "/" + req.Group + "//" + res.Reason
	if findPod(pods, req.Report.Pod) != nil {
		key = req.Namespace + "/" + req.Group + "/" + req.Report.Pod + "/" + res.Reason
	}
	now := v.now()
	v.mu.Lock()
	last, seen := v.logged[key]
	log := !seen || now.Sub(last) >= rejectLogInterval
	if log {
		if !seen && len(v.logged) >= maxRejectLog {
			for k, t := range v.logged {
				if now.Sub(t) >= rejectLogInterval {
					delete(v.logged, k)
				}
			}
			log = len(v.logged) < maxRejectLog
		}
		if log {
			v.logged[key] = now
		}
	}
	v.mu.Unlock()
	if log {
		attrs := []any{"namespace", req.Namespace, "group", req.Group,
			"site", req.Report.Site, "pod", req.Report.Pod, "reason", res.Reason}
		if detail != "" {
			attrs = append(attrs, "reviewError", detail)
		}
		v.logger.Warn("aux report rejected", attrs...)
	}
}
