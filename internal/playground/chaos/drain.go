package chaos

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
)

// drainRetryInterval is the pause between eviction rounds while a
// PodDisruptionBudget refuses one (HTTP 429), as kubectl drain retries.
const drainRetryInterval = 5 * time.Second

// DrainResult says what DrainNode evicted.
type DrainResult struct {
	// Evicted lists the evicted pods as namespace/name, sorted.
	Evicted []string
}

// DrainNode does what `kubectl drain --ignore-daemonsets
// --delete-emptydir-data --force` does: it cordons the node, evicts every
// drainable pod on it through the Eviction API (so PodDisruptionBudgets are
// honoured; a refused eviction is retried until ctx ends), and waits until
// those pods are gone. The reverter uncordons the node, unless it was
// already cordoned before the drain.
func (a *Actions) DrainNode(ctx context.Context, node string) (DrainResult, error) {
	cordoned, err := a.K.CordonNode(ctx, node)
	if err != nil {
		return DrainResult{}, err
	}
	if cordoned {
		a.push("uncordon node "+node, func(ctx context.Context) error {
			return a.K.UncordonChaosNode(ctx, node)
		})
	}
	pods, err := a.K.PodsOnNode(ctx, node)
	if err != nil {
		return DrainResult{}, err
	}
	pending := map[types.UID]corev1.Pod{}
	for _, p := range pgkube.DrainablePods(pods) {
		pending[p.UID] = p
	}
	var res DrainResult
	for _, p := range pending {
		res.Evicted = append(res.Evicted, p.Namespace+"/"+p.Name)
	}
	sort.Strings(res.Evicted)

	evicted := map[types.UID]bool{}
	for {
		var refused []string
		for uid, p := range pending {
			if evicted[uid] {
				continue
			}
			err := a.K.EvictPod(ctx, p.Namespace, p.Name)
			switch {
			case err == nil, apierrors.IsNotFound(err):
				evicted[uid] = true
			case apierrors.IsTooManyRequests(err):
				refused = append(refused, fmt.Sprintf("%s/%s: %v", p.Namespace, p.Name, err))
			default:
				return res, fmt.Errorf("evict %s/%s: %w", p.Namespace, p.Name, err)
			}
		}
		gone, err := a.podsGone(ctx, pending)
		if err != nil {
			return res, err
		}
		if gone && len(refused) == 0 {
			return res, nil
		}
		select {
		case <-ctx.Done():
			sort.Strings(refused)
			return res, fmt.Errorf("drain node %s: %w (evictions still refused: %v)", node, ctx.Err(), refused)
		case <-time.After(drainRetryInterval):
		}
	}
}

// podsGone reports whether every pod in pending has been deleted (or
// replaced by a pod of the same name with another UID).
func (a *Actions) podsGone(ctx context.Context, pending map[types.UID]corev1.Pod) (bool, error) {
	for uid, p := range pending {
		cur, err := a.K.GetPod(ctx, p.Namespace, p.Name)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("get pod %s/%s: %w", p.Namespace, p.Name, err)
		}
		if cur.UID == uid {
			return false, nil
		}
	}
	return true, nil
}

// UncordonChaosNodes uncordons every node a drain scenario cordoned (the
// ones carrying the chaos cordon annotation). The global recover runs it so
// a runner killed mid-scenario cannot leave a site unschedulable.
func (a *Actions) UncordonChaosNodes(ctx context.Context) error {
	nodes, err := a.K.ChaosCordonedNodes(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, n := range nodes {
		if err := a.K.UncordonChaosNode(ctx, n); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
