//go:build envtest

package envtest

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	coordinationv1 "k8s.io/api/coordination/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestDeploymentLeaseTerminalPersistence(t *testing.T) {
	for _, tc := range []struct{ state, reason string }{
		{"expired", ""},
		{"released", ""},
		{"revoked", "OperatorRevoked"},
		{"revoked", "TopologyChanged"},
	} {
		t.Run(tc.state+"/"+tc.reason, func(t *testing.T) {
			ns := createNamespace(t, "deploy-terminal")
			fg := newTestFG(ns)
			if err := k8sClient.Create(ctx, fg); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = k8sClient.Delete(ctx, fg) })
			fg.Status.TopologyGeneration = 7
			fg.Status.ActiveSite = "dc1"
			fg.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Healthy", LastTransitionTime: metav1.Now()}}
			fg.Status.Sites = []v1beta1.SiteStatus{
				{Name: "dc1", State: v1beta1.SiteStateWritable},
				{Name: "dc2", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy},
			}
			if err := k8sClient.Status().Update(ctx, fg); err != nil {
				t.Fatal(err)
			}
			now := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
			m := controller.NewDeploymentLeaseManager(k8sClient, k8sClient, nil)
			m.SetClock(func() time.Time { return now })
			grants := make(map[string]controller.DeploymentLeaseResult)
			for _, kind := range []string{"migration", "failover-hold"} {
				grant, err := m.Grant(ctx, fg, kind, "old-operation", "tenant", ns, "deployer", 5)
				if err != nil {
					t.Fatal(err)
				}
				grants[kind] = grant
			}
			expiresAt := grants["migration"].ExpiresAt
			now = expiresAt.Add(-500 * time.Millisecond)
			if hold, err := m.BeginPlanned(ctx, fg, "PlannedFailover"); err != nil || hold == nil {
				t.Fatalf("expected blocking hold before expiry: %v, %v", hold, err)
			}
			switch tc.state {
			case "expired":
				// Equality still holds; the one-second spec floor must not add grace.
				now = expiresAt
				if hold, err := m.BeginPlanned(ctx, fg, "PlannedFailover"); err != nil || hold == nil {
					t.Fatalf("expected blocking hold at equality: %v, %v", hold, err)
				}
				now = expiresAt.Add(time.Nanosecond)
				// Exercise the housekeeping path that failed against the live API.
				if err := m.TopologyPersisted(ctx, fg, 0); err != nil {
					t.Fatal(err)
				}
			case "released":
				for kind, grant := range grants {
					if err := m.Release(ctx, fg, kind, "old-operation", "tenant", ns, "deployer", grant.Token); err != nil {
						t.Fatal(err)
					}
				}
			case "revoked":
				if tc.reason == "TopologyChanged" {
					fg.Status.TopologyGeneration++
					if err := k8sClient.Status().Update(ctx, fg); err != nil {
						t.Fatal(err)
					}
					if err := m.TopologyPersisted(ctx, fg, 0); err != nil {
						t.Fatal(err)
					}
				} else if err := m.Revoke(ctx, fg, tc.reason); err != nil {
					t.Fatal(err)
				}
			}
			var leases coordinationv1.LeaseList
			if err := k8sClient.List(ctx, &leases, client.InNamespace(ns)); err != nil {
				t.Fatal(err)
			}
			if len(leases.Items) != 2 {
				t.Fatalf("stored leases = %d, want 2", len(leases.Items))
			}
			for _, lease := range leases.Items {
				var record struct {
					controller.DeploymentLeaseView
					State  string `json:"state"`
					Reason string `json:"reason"`
				}
				if err := json.Unmarshal([]byte(lease.Annotations["bloodraven.shipstream.io/deployment-lease"]), &record); err != nil {
					t.Fatal(err)
				}
				if lease.Spec.LeaseDurationSeconds == nil || *lease.Spec.LeaseDurationSeconds != 1 {
					t.Fatalf("%s: terminal duration must be 1", lease.Name)
				}
				if record.State != tc.state || record.Reason != tc.reason || !record.ExpiresAt.Equal(expiresAt) || record.TopologyGeneration != 7 || lease.Labels[v1beta1.DeploymentStateLabel] != tc.state {
					t.Fatalf("%s: terminal record = %+v", lease.Name, record)
				}
			}
			// A new manager must observe durable terminal states without waiting
			// for the projected Kubernetes duration or the original expiry.
			m = controller.NewDeploymentLeaseManager(k8sClient, k8sClient, nil)
			m.SetClock(func() time.Time { return now })
			if views, err := m.List(ctx, fg); err != nil || len(views) != 0 {
				t.Fatalf("terminal leases listed: %v, %v", views, err)
			}
			if hold, err := m.BeginPlanned(ctx, fg, "PlannedFailover"); err != nil || hold != nil {
				t.Fatalf("terminal hold blocked planned admission: %v, %v", hold, err)
			}
			m.EndPlanned(fg)
			// Archiving a revoked migration after its original expiry must also
			// be API-valid and retain the old operation's fencing tombstone.
			now = expiresAt.Add(24 * time.Hour)
			if _, err := m.Grant(ctx, fg, "migration", "new-operation", "tenant", ns, "deployer", 30); err != nil {
				t.Fatal(err)
			}
			m = controller.NewDeploymentLeaseManager(k8sClient, k8sClient, nil)
			m.SetClock(func() time.Time { return now })
			for kind, grant := range grants {
				_, err := m.Renew(ctx, fg, kind, "old-operation", "tenant", ns, "deployer", grant.Token, 30)
				var leaseErr *controller.DeploymentLeaseError
				if !errors.As(err, &leaseErr) {
					t.Fatalf("%s: expected ownership loss, got %v", kind, err)
				}
				if tc.state == "revoked" {
					if leaseErr.Status != 409 || leaseErr.Code != "revoked" || leaseErr.Reason != tc.reason || leaseErr.TopologyGeneration != fg.Status.TopologyGeneration {
						t.Fatalf("%s: lost revocation fencing: %v", kind, leaseErr)
					}
				} else if leaseErr.Status != 404 || leaseErr.Code != "not_found" {
					t.Fatalf("%s: expected not_found, got %v", kind, leaseErr)
				}
				if err := m.Release(ctx, fg, kind, "old-operation", "tenant", ns, "deployer", grant.Token); err != nil {
					t.Fatalf("%s: idempotent release: %v", kind, err)
				}
			}
			if tc.state == "revoked" {
				now = now.Add(time.Minute)
				_, err := m.Grant(ctx, fg, "migration", "old-operation", "tenant", ns, "deployer", 30)
				var leaseErr *controller.DeploymentLeaseError
				if !errors.As(err, &leaseErr) || leaseErr.Status != 409 || leaseErr.Code != "revoked" || leaseErr.Reason != tc.reason {
					t.Fatalf("revoked operation re-grant = %v", err)
				}
			}
		})
	}
}

// TestDeploymentAdmitDuringNonActiveRecoveryPersists pins #323 against the
// API server: spec.deployment.admitDuringNonActiveRecovery is stored (not
// pruned) and not defaulted, and the lease manager reads it from the group
// it fetches, so an unreachable follower refuses a grant until the policy
// is set and is then listed as waived.
func TestDeploymentAdmitDuringNonActiveRecoveryPersists(t *testing.T) {
	ns := createNamespace(t, "deploy-nonactive")
	fg := newTestFG(ns)
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, fg) })
	if fg.Spec.Deployment != nil {
		t.Fatalf("spec.deployment defaulted to %+v, want absent", fg.Spec.Deployment)
	}
	fg.Status.TopologyGeneration = 3
	fg.Status.ActiveSite = "dc1"
	fg.Status.Conditions = []metav1.Condition{
		{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonHealthy, LastTransitionTime: metav1.Now()},
		{Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonSiteUnhealthy, LastTransitionTime: metav1.Now()},
	}
	fg.Status.Sites = []v1beta1.SiteStatus{
		{Name: "dc1", State: v1beta1.SiteStateWritable, LastProbeAnswer: v1beta1.SiteProbeAnswerWritable, ServerUUID: "11111111-1111-4111-8111-111111111111"},
		{Name: "dc2", State: v1beta1.SiteStateUnreachable, Replication: v1beta1.SiteReplicationUnknown, LastProbeAnswer: v1beta1.SiteProbeAnswerReadOnly},
	}
	if err := k8sClient.Status().Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	m := controller.NewDeploymentLeaseManager(k8sClient, k8sClient, nil)
	m.SetClock(func() time.Time { return time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC) })
	_, err := m.Grant(ctx, fg, "migration", "op1", "tenant", ns, "deployer", 30)
	var leaseErr *controller.DeploymentLeaseError
	if !errors.As(err, &leaseErr) || leaseErr.Status != 423 || leaseErr.Reason != v1beta1.ReasonSiteUnhealthy {
		t.Fatalf("grant without the policy = %v, want 423 %s", err, v1beta1.ReasonSiteUnhealthy)
	}

	fg.Spec.Deployment = &v1beta1.DeploymentAPISpec{AdmitDuringNonActiveRecovery: true}
	if err := k8sClient.Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	stored := &v1beta1.MysqlFailoverGroup{}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(fg), stored); err != nil {
		t.Fatal(err)
	}
	if !stored.Spec.AdmitsDuringNonActiveRecovery() || stored.Status.Sites[1].LastProbeAnswer != v1beta1.SiteProbeAnswerReadOnly {
		t.Fatalf("spec.deployment = %+v after the round trip, want admitDuringNonActiveRecovery: true", stored.Spec.Deployment)
	}
	// Without the operator's attribution (status.topologyProblems) the
	// policy waives nothing.
	if reason, waived := m.AdmissionReason(stored); reason != v1beta1.ReasonSiteUnhealthy || waived != nil {
		t.Fatalf("AdmissionReason without an attribution = %q %+v, want %s", reason, waived, v1beta1.ReasonSiteUnhealthy)
	}
	// The topology manager's status write for the new generation attributes
	// the problem; its digest must survive the API server's round trip
	// (second-precision times, defaulting, pruning).
	apimeta.SetStatusCondition(&stored.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue,
		Reason: v1beta1.ReasonSiteUnhealthy, Message: "dc2 unreachable while dc1 is primary", ObservedGeneration: stored.Generation})
	seen := metav1.NewTime(time.Date(2026, 9, 9, 11, 59, 59, 123456789, time.UTC))
	stored.Status.Sites[1].LastSeenTime = &seen
	controller.StampTopologyProblemsForTest(stored, v1beta1.TopologyProblem{Condition: v1beta1.ConditionDegraded, Reason: v1beta1.ReasonSiteUnhealthy, Site: "dc2"})
	if err := k8sClient.Status().Update(ctx, stored); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(fg), stored); err != nil {
		t.Fatal(err)
	}
	if b := stored.Status.TopologyProblems; b == nil || len(b.Items) != 1 || b.Items[0].Site != "dc2" || b.Digest == "" {
		t.Fatalf("status.topologyProblems after the round trip = %+v", b)
	}
	reason, waived := m.AdmissionReason(stored)
	if reason != "" || len(waived) != 1 || waived[0].Site != "dc2" || waived[0].Reason != v1beta1.UnstableReasonSiteNotReady {
		t.Fatalf("AdmissionReason = %q %+v, want stable with dc2 waived", reason, waived)
	}
	if _, err := m.Grant(ctx, fg, "migration", "op1", "tenant", ns, "deployer", 30); err != nil {
		t.Fatalf("grant with the policy: %v", err)
	}

	// A rollback: an operator from before status.topologyProblems patches
	// the conditions and leaves the block it does not know in place. The
	// block no longer describes the status, so nothing is waived until
	// the current operator writes it again.
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(fg), stored); err != nil {
		t.Fatal(err)
	}
	older := stored.DeepCopy()
	apimeta.SetStatusCondition(&older.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue,
		Reason: v1beta1.ReasonSiteUnhealthy, Message: "dc2 unreachable while dc1 is primary (written by an older operator)", ObservedGeneration: stored.Generation})
	if err := k8sClient.Status().Patch(ctx, older, client.MergeFrom(stored)); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(fg), stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.TopologyProblems == nil {
		t.Fatal("setup: the patch removed status.topologyProblems")
	}
	if reason, waived := m.AdmissionReason(stored); reason != v1beta1.ReasonSiteUnhealthy || waived != nil {
		t.Fatalf("AdmissionReason after an older writer changed the conditions = %q %+v, want %s and nothing waived", reason, waived, v1beta1.ReasonSiteUnhealthy)
	}
}
