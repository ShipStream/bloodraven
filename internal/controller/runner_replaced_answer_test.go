package controller

import (
	"context"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// V11: the /active-site handler looks the manager up and calls it after
// releasing the runner's lock. A spec edit that replaces the manager in
// between (the production path: sync retires it, stops it, and the new
// manager inherits its fence gate) must leave the old one answering
// nothing (503) and recording nothing: it no longer holds the gate, and an
// answer without the publication lets a member drop its membership and
// renew its lease.
func TestRunner_ReplacedManagerDoesNotAnswerActiveSite(t *testing.T) {
	r, c, fg, _ := lifecycleRunner(t)
	mustSync(t, r)
	nn := FailoverGroupNamespacedName(fg)
	first := registeredManager(r, nn)
	if first == nil {
		t.Fatal("no manager registered")
	}
	var once sync.Once
	r.beforeActiveSiteAnswer = func() {
		once.Do(func() {
			var live v1beta1.MysqlFailoverGroup
			if err := c.Get(context.Background(), types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, &live); err != nil {
				t.Fatal(err)
			}
			live.Spec.PollInterval = &metav1.Duration{Duration: 3 * time.Second}
			live.Generation++
			if err := c.Update(context.Background(), &live); err != nil {
				t.Fatal(err)
			}
			mustSync(t, r)
		})
	}
	report := &sidecar.SidecarReport{Site: "dc2", Pod: "mysql-lion-dc2-a", Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}}
	if _, ok := r.SidecarActiveSite(nn, report); ok {
		t.Fatal("the manager the spec edit replaced answered /active-site")
	}
	second := registeredManager(r, nn)
	if second == nil || second == first {
		t.Fatal("setup: the spec edit did not replace the manager")
	}
	for name, tm := range map[string]*TopologyManager{"replaced": first.tm, "replacement": second.tm} {
		tm.fence.mu.Lock()
		_, recorded := tm.fence.pods["dc2"]["mysql-lion-dc2-a"]
		tm.fence.mu.Unlock()
		if recorded {
			t.Errorf("the %s manager's gate recorded the report the replaced manager took", name)
		}
	}
	// The sidecar asks again and the replacement answers.
	if _, ok := r.SidecarActiveSite(nn, report); !ok {
		t.Fatal("the replacement does not answer")
	}
}
