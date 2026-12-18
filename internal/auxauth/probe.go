package auxauth

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	authzv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	authclient "k8s.io/client-go/kubernetes/typed/authentication/v1"
	authzclient "k8s.io/client-go/kubernetes/typed/authorization/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Checks a probe round can fail: the permission check, the canary review
// (an error, a timeout or a rejection), or a canary review that answered
// successfully but slower than a sidecar report's review may take.
const (
	checkPermission = "permission"
	checkCanary     = "canary"
	checkSlow       = "slow"
)

// Probe defaults [D1-a1].
const (
	// ProbeInterval is the time between rounds, jittered by ±10%.
	ProbeInterval = time.Minute
	// probeCallTimeout bounds each call of a round. A canary review that
	// answers within it, but after the deadline a sidecar report's review
	// has (reviewDeadline), is slow (checkSlow), not failed: it is told
	// apart from a review that does not answer at all.
	probeCallTimeout = 5 * time.Second
	// slowRoundsToFail is how many consecutive rounds must find the canary
	// slow before the probe reports authentication unavailable (opus-verify
	// F2): one TokenReview over the deadline (an etcd compaction, a busy
	// API server) is a blip that fails no sidecar's cached token, and must
	// not raise an ERROR and a Warning on every group. A round that fails
	// outright (permission, a review error or rejection) still reports at
	// once.
	slowRoundsToFail = 2
	// probeEventInterval rate-limits the Warning Event per group while
	// the failure lasts.
	probeEventInterval = time.Hour
	// DefaultProbeTokenFile is where the chart mounts the operator's own
	// aux-audience token (--aux-probe-token-file).
	DefaultProbeTokenFile = "/var/run/secrets/bloodraven/aux-probe/token"
)

// Probe checks, on the leader, that the operator can authenticate sidecar
// reports at all, before a failover needs a fresh review: a
// SelfSubjectAccessReview for creating TokenReviews, and a canary
// TokenReview of the operator pod's own aux-audience token, which must come
// back authenticated, with the audience and a pod identity. It proves the
// API path, the RBAC, audience support and the identity extraction end to
// end (not the per-pod binding, which needs a group pod). The warm token
// caches keep failover working while it alerts.
type Probe struct {
	// SSAR creates SelfSubjectAccessReviews.
	SSAR authzclient.SelfSubjectAccessReviewInterface
	// Reviews creates TokenReviews.
	Reviews authclient.TokenReviewInterface
	// TokenFile is the operator's own projected aux-audience token.
	TokenFile string
	// Verifier provides the reserved lane's bucket; the probe never
	// touches its caches. Nil: no bucket.
	Verifier *Verifier
	// Groups lists the managed groups, for the Warning Event.
	Groups   client.Reader
	Recorder record.EventRecorder
	Logger   *slog.Logger
	// Interval overrides ProbeInterval (tests).
	Interval time.Duration
	// Now is the clock (nil: time.Now).
	Now func() time.Time

	mu       sync.Mutex
	failing  bool
	reported bool
	// slowRounds counts the consecutive rounds whose canary was slow.
	slowRounds int
	events     map[types.NamespacedName]time.Time
}

// NeedLeaderElection: the probe runs on the leader only, the replica
// whose verifier answers sidecars.
func (p *Probe) NeedLeaderElection() bool { return true }

// Start runs a round at once and then every interval, jittered, until ctx
// ends.
func (p *Probe) Start(ctx context.Context) error {
	interval := p.Interval
	if interval <= 0 {
		interval = ProbeInterval
	}
	for {
		p.Round(ctx)
		wait := time.Duration(float64(interval) * (0.9 + 0.2*rand.Float64()))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

// Round runs one probe round and records its outcome. It returns the
// failed check and its reason ("" when both checks passed).
func (p *Probe) Round(ctx context.Context) (check, reason string) {
	start := time.Now()
	check, reason = p.check(ctx)
	metrics.AuxAuthProbeDurationSeconds.Observe(time.Since(start).Seconds())
	if check == "" && reason != "" {
		// Inconclusive (the reserved lane is busy): the state stands.
		return check, reason
	}
	p.record(ctx, check, reason)
	return check, reason
}

// check runs the two checks: checkPermission and checkCanary (checkSlow
// when the canary review succeeded after the review deadline).
func (p *Probe) check(ctx context.Context) (string, string) {
	cctx, cancel := context.WithTimeout(ctx, probeCallTimeout)
	defer cancel()
	ssar, err := p.SSAR.Create(cctx, &authzv1.SelfSubjectAccessReview{Spec: authzv1.SelfSubjectAccessReviewSpec{
		ResourceAttributes: &authzv1.ResourceAttributes{Group: "authentication.k8s.io", Resource: "tokenreviews", Verb: "create"},
	}}, metav1.CreateOptions{})
	if err != nil {
		return checkPermission, "access review failed: " + err.Error()
	}
	if !ssar.Status.Allowed {
		reason := "not allowed to create tokenreviews.authentication.k8s.io"
		if ssar.Status.Reason != "" {
			reason += ": " + ssar.Status.Reason
		}
		return checkPermission, reason
	}

	if p.TokenFile == "" {
		return checkCanary, "no --aux-probe-token-file: the operator has no aux-audience token of its own to review"
	}
	raw, err := os.ReadFile(p.TokenFile)
	if err != nil {
		return checkCanary, "read the probe token: " + err.Error()
	}
	token := strings.TrimSpace(string(raw))
	if token == "" || len(token) > sidecar.MaxAuxTokenBytes {
		return checkCanary, "the probe token file is empty or too large"
	}
	if p.Verifier != nil && !p.Verifier.TakeReserved() {
		return "", "reserved lane busy"
	}
	// The canary is measured against the deadline a sidecar report's
	// review has: a TokenReview API that answers, but slower than that,
	// fails every fresh review of a sidecar's token (checkSlow, once it
	// lasts). It runs under the round's call bound, so a slow answer is
	// told apart from none.
	deadline := p.reviewDeadline()
	rctx, rcancel := context.WithTimeout(ctx, probeCallTimeout)
	defer rcancel()
	start := time.Now()
	review, err := p.Reviews.Create(rctx, &authv1.TokenReview{Spec: authv1.TokenReviewSpec{
		Token: token, Audiences: []string{sidecar.AuxAudience},
	}}, metav1.CreateOptions{})
	took := time.Since(start)
	if err != nil {
		return checkCanary, "token review failed: " + err.Error()
	}
	if pod, why := IdentityFromReview(review, token); why != "" {
		switch why {
		case sidecar.RejectWrongAudience:
			return checkCanary, "the review did not confirm audience " + sidecar.AuxAudience
		case sidecar.RejectPodMismatch:
			return checkCanary, "the review carries no pod identity (neither pod extras nor pod claims)"
		default:
			msg := "the canary token was not authenticated"
			if review.Status.Error != "" {
				msg += ": " + review.Status.Error
			}
			return checkCanary, msg
		}
	} else if pod == "" {
		return checkCanary, "the review carries no pod identity"
	}
	if took > deadline {
		return checkSlow, fmt.Sprintf("the token review took %s, more than the %s a sidecar report's review may take", took.Round(time.Millisecond), deadline)
	}
	return "", ""
}

// reviewDeadline is how long a sidecar report's TokenReview may take: the
// verifier's bound (ReviewTimeout).
func (p *Probe) reviewDeadline() time.Duration {
	if p.Verifier != nil && p.Verifier.timeout > 0 {
		return p.Verifier.timeout
	}
	return ReviewTimeout
}

// record sets the gauge, logs, and raises the Warning Event on each
// managed group while the failure lasts (once an hour per group).
func (p *Probe) record(ctx context.Context, check, reason string) {
	logger := p.Logger
	if logger == nil {
		logger = slog.Default()
	}
	slow := check == checkSlow
	if slow {
		metrics.AuxAuthCanarySlow.WithLabelValues().Set(1)
	} else {
		metrics.AuxAuthCanarySlow.WithLabelValues().Set(0)
	}
	p.mu.Lock()
	if slow {
		p.slowRounds++
	} else {
		p.slowRounds = 0
	}
	if slow && p.slowRounds < slowRoundsToFail && !p.failing {
		// One slow canary: a blip until the next round confirms it. The
		// state (available: the canary did authenticate) stands; only the
		// slow gauge and a WARN say so.
		p.reported = true
		p.mu.Unlock()
		metrics.AuxAuthReady.WithLabelValues().Set(1)
		logger.Warn("aux authentication canary slow", "reason", reason)
		return
	}
	was, reported := p.failing, p.reported
	p.failing, p.reported = check != "", true
	p.mu.Unlock()
	if check == "" {
		metrics.AuxAuthReady.WithLabelValues().Set(1)
		if was || !reported {
			logger.Info("aux authentication available")
		}
		p.mu.Lock()
		p.events = nil
		p.mu.Unlock()
		return
	}
	metrics.AuxAuthReady.WithLabelValues().Set(0)
	logger.Error("aux authentication unavailable", "check", check, "reason", reason)
	p.raiseEvents(ctx, check, reason)
}

func (p *Probe) raiseEvents(ctx context.Context, check, reason string) {
	if p.Groups == nil || p.Recorder == nil {
		return
	}
	var groups v1beta1.MysqlFailoverGroupList
	if err := p.Groups.List(ctx, &groups); err != nil {
		return
	}
	now := time.Now()
	if p.Now != nil {
		now = p.Now()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.events == nil {
		p.events = make(map[types.NamespacedName]time.Time)
	}
	for i := range groups.Items {
		fg := &groups.Items[i]
		nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
		if last, ok := p.events[nn]; ok && now.Sub(last) < probeEventInterval {
			continue
		}
		p.events[nn] = now
		p.Recorder.Event(fg, corev1.EventTypeWarning, v1beta1.EventAuxAuthenticationUnavailable,
			fmt.Sprintf("The operator cannot authenticate sidecar reports (%s check: %s). Cached tokens keep working until they expire (up to an hour); after that, emergency failovers that need sidecar evidence wait until authentication works again.", check, reason))
	}
}
