package controller

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	authv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// The store-permission probe [D2-a3]: an emergency promotion is held until
// its attempt marker is durable in the group's annotation or its
// ConfigMap, so a revoked permission on both would hold every emergency
// failover. The probe asks the API server, every attemptStoreProbeInterval
// and on the leader only, whether this operator may write each store in
// every namespace that holds a group, and says so before a failover needs
// it: bloodraven_failover_attempt_store_ready, an ERROR log and a Warning
// Event on each group (FailoverAttemptStoreUnavailable, at most hourly).

// attemptStoreProbeInterval is how often the probe runs.
const attemptStoreProbeInterval = 60 * time.Second

// attemptStoreEventInterval rate-limits the probe's Event per group.
const attemptStoreEventInterval = time.Hour

// accessReviewer creates SelfSubjectAccessReviews
// (clientset.AuthorizationV1().SelfSubjectAccessReviews()). Every
// authenticated identity may (system:basic-user), so the probe needs no
// grant of its own.
type accessReviewer interface {
	Create(ctx context.Context, review *authv1.SelfSubjectAccessReview, opts metav1.CreateOptions) (*authv1.SelfSubjectAccessReview, error)
}

// attemptStoreVerb is one permission a store needs.
type attemptStoreVerb struct {
	group, resource, verb string
}

// attemptStoreVerbs is what each store's writes need: the annotation
// store reads the group uncached and patches it; the ConfigMap store
// reads, creates, updates and deletes the group's attempt ConfigMap.
var attemptStoreVerbs = map[AttemptStoreKind][]attemptStoreVerb{
	AttemptStoreAnnotation: {
		{v1beta1.GroupVersion.Group, "mysqlfailovergroups", "get"},
		{v1beta1.GroupVersion.Group, "mysqlfailovergroups", "patch"},
	},
	AttemptStoreConfigMap: {
		{"", "configmaps", "get"},
		{"", "configmaps", "create"},
		{"", "configmaps", "update"},
		{"", "configmaps", "delete"},
	},
}

// AttemptStoreProbe is the leader-only runnable of the probe.
type AttemptStoreProbe struct {
	client   client.Reader
	reviewer accessReviewer
	recorder record.EventRecorder
	logger   *slog.Logger
	interval time.Duration
	now      func() time.Time

	mu         sync.Mutex
	lastEvent  map[types.NamespacedName]time.Time
	namespaces map[string]bool
}

// NewAttemptStoreProbe returns the probe; add it to the manager (it needs
// leader election, the default for a Runnable).
func NewAttemptStoreProbe(c client.Reader, reviewer accessReviewer, recorder record.EventRecorder, logger *slog.Logger) *AttemptStoreProbe {
	if logger == nil {
		logger = slog.Default()
	}
	return &AttemptStoreProbe{client: c, reviewer: reviewer, recorder: recorder, logger: logger,
		interval: attemptStoreProbeInterval, now: time.Now}
}

// Start runs the probe until ctx ends: once at once, then every interval.
func (p *AttemptStoreProbe) Start(ctx context.Context) error {
	t := time.NewTicker(p.interval)
	defer t.Stop()
	for {
		p.ProbeOnce(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// ProbeOnce checks every namespace that holds a group once.
func (p *AttemptStoreProbe) ProbeOnce(ctx context.Context) {
	var groups v1beta1.MysqlFailoverGroupList
	if err := p.client.List(ctx, &groups); err != nil {
		p.logger.Warn("emergency promotion attempt store probe: groups not listed", "error", err)
		return
	}
	byNamespace := map[string][]v1beta1.MysqlFailoverGroup{}
	for _, fg := range groups.Items {
		byNamespace[fg.Namespace] = append(byNamespace[fg.Namespace], fg)
	}
	namespaces := make([]string, 0, len(byNamespace))
	for ns := range byNamespace {
		namespaces = append(namespaces, ns)
	}
	sort.Strings(namespaces)
	for _, ns := range namespaces {
		denied := map[AttemptStoreKind]string{}
		for _, kind := range attemptStoreKinds {
			why := p.storeDenied(ctx, ns, kind)
			ready := 1.0
			if why != "" {
				ready = 0
				denied[kind] = why
			}
			metrics.FailoverAttemptStoreReady.WithLabelValues(ns, string(kind)).Set(ready)
		}
		if len(denied) == 0 {
			continue
		}
		p.signal(ns, byNamespace[ns], denied)
	}
	p.forgetNamespaces(byNamespace)
}

// storeDenied returns why this operator may not write store kind in ns,
// "" when it may.
func (p *AttemptStoreProbe) storeDenied(ctx context.Context, ns string, kind AttemptStoreKind) string {
	var missing []string
	for _, v := range attemptStoreVerbs[kind] {
		review := &authv1.SelfSubjectAccessReview{Spec: authv1.SelfSubjectAccessReviewSpec{
			ResourceAttributes: &authv1.ResourceAttributes{Namespace: ns, Group: v.group, Resource: v.resource, Verb: v.verb},
		}}
		got, err := p.reviewer.Create(ctx, review, metav1.CreateOptions{})
		if err != nil {
			return fmt.Sprintf("the access review failed: %v", err)
		}
		if !got.Status.Allowed {
			missing = append(missing, v.verb+" "+v.resource)
		}
	}
	if len(missing) == 0 {
		return ""
	}
	return "denied: " + strings.Join(missing, ", ")
}

// signal logs and records a store that is unavailable in ns, at most once
// per attemptStoreEventInterval per group.
func (p *AttemptStoreProbe) signal(ns string, groups []v1beta1.MysqlFailoverGroup, denied map[AttemptStoreKind]string) {
	annotation, configMap := orAvailable(denied[AttemptStoreAnnotation]), orAvailable(denied[AttemptStoreConfigMap])
	now := p.now()
	p.mu.Lock()
	if p.lastEvent == nil {
		p.lastEvent = map[types.NamespacedName]time.Time{}
	}
	var due []v1beta1.MysqlFailoverGroup
	for _, fg := range groups {
		key := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
		if last, ok := p.lastEvent[key]; ok && now.Sub(last) < attemptStoreEventInterval {
			continue
		}
		p.lastEvent[key] = now
		due = append(due, fg)
	}
	p.mu.Unlock()
	if len(due) == 0 {
		p.logger.Debug("emergency promotion attempt store unavailable", "namespace", ns, "annotation", annotation, "configMap", configMap)
		return
	}
	p.logger.Error("emergency promotion attempt store unavailable", "namespace", ns, "annotation", annotation, "configMap", configMap)
	if p.recorder == nil {
		return
	}
	both := denied[AttemptStoreAnnotation] != "" && denied[AttemptStoreConfigMap] != ""
	consequence := "the other store still records attempts"
	if both {
		consequence = "no emergency failover can run until one of them is granted again"
	}
	for i := range due {
		p.recorder.Eventf(&due[i], corev1.EventTypeWarning, v1beta1.EventFailoverAttemptStoreUnavailable,
			"The operator may not write the emergency promotion attempt marker (annotation: %s; ConfigMap: %s): %s",
			annotation, configMap, consequence)
	}
}

func orAvailable(why string) string {
	if why == "" {
		return "available"
	}
	return why
}

// forgetNamespaces drops the gauges and rate limits of namespaces and
// groups that are gone.
func (p *AttemptStoreProbe) forgetNamespaces(current map[string][]v1beta1.MysqlFailoverGroup) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for ns := range p.namespaces {
		if _, ok := current[ns]; !ok {
			for _, kind := range attemptStoreKinds {
				metrics.FailoverAttemptStoreReady.DeleteLabelValues(ns, string(kind))
			}
		}
	}
	p.namespaces = map[string]bool{}
	live := map[types.NamespacedName]bool{}
	for ns, groups := range current {
		p.namespaces[ns] = true
		for _, fg := range groups {
			live[types.NamespacedName{Namespace: ns, Name: fg.Name}] = true
		}
	}
	for key := range p.lastEvent {
		if !live[key] {
			delete(p.lastEvent, key)
		}
	}
}
