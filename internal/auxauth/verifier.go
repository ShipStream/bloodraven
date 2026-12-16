// Package auxauth authenticates sidecar reports on the operator's
// auxiliary /active-site endpoint (plans/final.md §1.4): a projected
// ServiceAccount token of audience sidecar.AuxAudience, reviewed with a
// TokenReview and bound to the pod and site the report names. Only an
// accepted report is fence evidence; every caller still gets its answer.
package auxauth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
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
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Bounds of the verifier (plans/final.md §1.4).
const (
	// ReviewTimeout bounds one request's authentication: half the
	// sidecar's 2s request timeout. A request that exceeds it is answered
	// as unverifiable.
	ReviewTimeout = time.Second
	// positiveTTL caps a positive cache entry, below the token's exp.
	positiveTTL = time.Hour
	// maxPositive bounds the positive cache; a full cache refuses new
	// entries and never evicts a valid one.
	maxPositive = 4096
	// negativeTTL and maxNegative bound the negative cache of definitive
	// review failures.
	negativeTTL = 10 * time.Second
	maxNegative = 1024
	// The two TokenReview lanes [D1-a2]: misses from a listed pod IP of
	// the group, and every other miss.
	reservedRate, reservedBurst = 20, 40
	sharedRate, sharedBurst     = 30, 60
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
	reasonOK       = "ok"
	// reasonRemoteMismatch: accepted, but not from an IP of the token's
	// pod (SNAT, a mesh, a proxy). Observed, never rejected (§1.1).
	reasonRemoteMismatch = "remote-mismatch"
)

// Request is one /active-site request as the operator's handler received
// it.
type Request struct {
	Namespace, Group string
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

// ListedPod is a pod of the group as the informer lists it.
type ListedPod struct {
	Name string
	Site string
}

// Result is what the verifier established about a request.
type Result struct {
	// Accepted: the report was authenticated and bound to its pod.
	Accepted bool
	// Reason is why not (sidecar.Reject*), "" when accepted.
	Reason string
	// RemotePod is the group's pod with Remote among its IPs, "" when none.
	// A capability signal and a lane priority, never authentication.
	RemotePod string
	// Listed are the group's pods the informer lists (nil when the listing
	// failed).
	Listed []ListedPod
}

// identity is a reviewed token's ServiceAccount and pod, cached by the
// token's hash.
type identity struct {
	namespace      string
	serviceAccount string
	podName        string
	podUID         string
	site           string
	expires        time.Time
	// bindingValidated: the binding was checked against the informer's
	// listing of the pod. Only such an entry is accepted once the pod is
	// no longer listed (a force-deleted pod's last reports, M5).
	bindingValidated bool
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
}

// Verifier authenticates /active-site reports.
type Verifier struct {
	reviews authclient.TokenReviewInterface
	pods    client.Reader
	logger  *slog.Logger
	now     func() time.Time
	timeout time.Duration

	mu       sync.Mutex
	positive map[[32]byte]identity
	negative map[[32]byte]negative
	logged   map[string]time.Time

	flights  singleflight.Group
	reserved *tokenBucket
	shared   *tokenBucket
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
		negative: make(map[[32]byte]negative),
		logged:   make(map[string]time.Time),
		reserved: newTokenBucket(reservedRate, reservedBurst),
		shared:   newTokenBucket(sharedRate, sharedBurst),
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
			res.Listed = append(res.Listed, ListedPod{Name: pods[i].Name, Site: pods[i].Labels[v1beta1.SiteLabel]})
			if res.RemotePod == "" && podHasIP(&pods[i], req.Remote) {
				res.RemotePod = pods[i].Name
			}
		}
	}
	res.Accepted, res.Reason = v.authenticate(ctx, req, pods, listErr == nil, res.RemotePod)
	v.count(req, res, pods)
	return res
}

// authenticate is Verify's decision.
func (v *Verifier) authenticate(ctx context.Context, req Request, pods []corev1.Pod, listed bool, remotePod string) (bool, string) {
	if req.Report == nil {
		return false, sidecar.RejectNoReport
	}
	if strings.TrimSpace(req.Authorization) == "" {
		return false, sidecar.RejectNoToken
	}
	scheme, token, ok := strings.Cut(strings.TrimSpace(req.Authorization), " ")
	token = strings.TrimSpace(token)
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" || len(token) > sidecar.MaxAuxTokenBytes {
		return false, sidecar.RejectMalformed
	}
	now := v.now()
	claims, reason := precheck(token, now)
	if reason != "" {
		return false, reason
	}
	key := sha256.Sum256([]byte(token))

	id, hit := v.cached(key, now)
	if hit {
		if p := findPod(pods, id.podName); p != nil && string(p.UID) != id.podUID {
			// The informer lists another pod of that name: the token's pod
			// is gone, and so is the entry.
			v.mu.Lock()
			delete(v.positive, key)
			v.mu.Unlock()
			hit = false
		}
	}
	if !hit {
		if reason, ok := v.negativeHit(key, now); ok {
			return false, reason
		}
		out, ok := v.review(ctx, req, key, token, claims, remotePod)
		if !ok {
			return false, sidecar.RejectUnverifiable
		}
		if out.reason != "" {
			return false, out.reason
		}
		id = out.id
	}
	return v.bind(ctx, req, key, id, pods, listed)
}

// cached returns the positive cache entry for key, if it is live.
func (v *Verifier) cached(key [32]byte, now time.Time) (identity, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	id, ok := v.positive[key]
	if ok && !now.Before(id.expires) {
		delete(v.positive, key)
		return identity{}, false
	}
	return id, ok
}

func (v *Verifier) negativeHit(key [32]byte, now time.Time) (string, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	n, ok := v.negative[key]
	if ok && !now.Before(n.expires) {
		delete(v.negative, key)
		return "", false
	}
	return n.reason, ok
}

// review sends one TokenReview per token hash at a time (singleflight),
// through the request's lane, and waits for it until the request's
// deadline. ok is false when the deadline passed first.
func (v *Verifier) review(ctx context.Context, req Request, key [32]byte, token string, claims tokenClaims, remotePod string) (reviewOutcome, bool) {
	arrival := req.Arrival
	if arrival.IsZero() {
		arrival = v.now()
	}
	deadline := arrival.Add(v.timeout)
	wait := deadline.Sub(v.now())
	if wait <= 0 {
		return reviewOutcome{}, false
	}
	bucket := v.shared
	if remotePod != "" {
		bucket = v.reserved
	}
	ch := v.flights.DoChan(hex.EncodeToString(key[:]), func() (any, error) {
		if !bucket.take(v.now()) {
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
		return reviewOutcome{reason: sidecar.RejectUnverifiable}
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
		return reviewOutcome{reason: sidecar.RejectInvalid, definitive: true}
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

// store caches a review's outcome: a positive one up to its expiry, a
// definitive failure for negativeTTL. A full cache refuses new entries; a
// valid entry is never evicted to make room.
func (v *Verifier) store(key [32]byte, out reviewOutcome) {
	now := v.now()
	v.mu.Lock()
	defer v.mu.Unlock()
	switch {
	case out.reason == "":
		if _, ok := v.positive[key]; !ok && len(v.positive) >= maxPositive {
			for k, e := range v.positive {
				if !now.Before(e.expires) {
					delete(v.positive, k)
				}
			}
			if len(v.positive) >= maxPositive {
				return
			}
		}
		v.positive[key] = out.id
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

// bind checks that the identity is the pod and site the report names
// (M6). A binding failure is not negatively cached: the identity is, so it
// costs no API call, and a query-dependent failure must not deny the
// token's own sidecar.
func (v *Verifier) bind(ctx context.Context, req Request, key [32]byte, id identity, pods []corev1.Pod, listed bool) (bool, string) {
	r := req.Report
	if id.namespace != req.Namespace || r.Pod == "" || r.Pod != id.podName {
		return false, sidecar.RejectPodMismatch
	}
	pod := findPod(pods, id.podName)
	if pod == nil || !listed {
		// Not listed for the group: a deleted pod (accepted only on an
		// entry validated while it was listed), a pod of something else,
		// or one the informer has not seen yet.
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
	if !id.bindingValidated || id.site != r.Site {
		id.bindingValidated, id.site = true, r.Site
		v.mu.Lock()
		if _, ok := v.positive[key]; ok {
			v.positive[key] = id
		}
		v.mu.Unlock()
	}
	return true, ""
}

// groupPods lists the group's pods from the informer cache.
func (v *Verifier) groupPods(ctx context.Context, ns, group string) ([]corev1.Pod, error) {
	if v.pods == nil {
		return nil, errors.New("no pod reader")
	}
	var list corev1.PodList
	if err := v.pods.List(ctx, &list, client.InNamespace(ns), client.MatchingLabels{v1beta1.FailoverGroupLabel: group}); err != nil {
		return nil, err
	}
	return list.Items, nil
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
// report, rate-limited per claimed pod and reason. A request without a
// report is counted, never logged: a runbook's curl is no event.
func (v *Verifier) count(req Request, res Result, pods []corev1.Pod) {
	if res.Accepted {
		reason := reasonOK
		if p := findPod(pods, req.Report.Pod); p == nil || !podHasIP(p, req.Remote) {
			reason = reasonRemoteMismatch
		}
		metrics.AuxAuthTotal.WithLabelValues(resultAccepted, reason).Inc()
		return
	}
	metrics.AuxAuthTotal.WithLabelValues(resultRejected, res.Reason).Inc()
	if req.Report == nil {
		return
	}
	key := req.Namespace + "/" + req.Group + "/" + req.Report.Pod + "/" + res.Reason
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
		v.logger.Warn("aux report rejected", "namespace", req.Namespace, "group", req.Group,
			"site", req.Report.Site, "pod", req.Report.Pod, "reason", res.Reason)
	}
}
