package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// stoppedEvidence builds one pod of a site Deployment on node n1 whose
// mysql container is in state, with its status last written at statusAt
// and node n1's heartbeat Lease last renewed at renewedAt (zero: no Lease),
// both as the API server records them in managedFields.
type stoppedEvidence struct {
	state     *corev1.ContainerState // nil: no mysql container status
	nodeName  string
	node      *corev1.Node // nil: the Node does not exist
	statusAt  time.Time    // zero: no status write recorded
	renewedAt time.Time    // zero: no Lease
	phase     corev1.PodPhase
}

func managedAt(at time.Time, subresource, apiVersion string) []metav1.ManagedFieldsEntry {
	if at.IsZero() {
		return nil
	}
	t := metav1.NewTime(at)
	return []metav1.ManagedFieldsEntry{{Manager: "kubelet", Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: apiVersion,
		Subresource: subresource, Time: &t, FieldsType: "FieldsV1", FieldsV1: &metav1.FieldsV1{Raw: []byte(`{}`)}}}
}

func readyNode(name string, ready corev1.ConditionStatus) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: ready}}}}
}

func (e stoppedEvidence) objects(t *testing.T) (*appsv1.Deployment, []client.Object) {
	t.Helper()
	fg := newTestFG()
	d := guardDeployment(fg, "dc2", true, "")
	pod := guardPod(d, "h1", false)
	pod.Spec.NodeName = e.nodeName
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning}
	if e.phase != "" {
		pod.Status.Phase = e.phase
	}
	if e.state != nil {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "mysql", State: *e.state}}
	}
	pod.ManagedFields = managedAt(e.statusAt, "status", "v1")
	objs := []client.Object{d, pod}
	if e.node != nil {
		objs = append(objs, e.node)
	}
	if !e.renewedAt.IsZero() && e.node != nil {
		objs = append(objs, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: e.node.Name, Namespace: nodeLeaseNamespace, ManagedFields: managedAt(e.renewedAt, "", "coordination.k8s.io/v1")},
		})
	}
	return d, objs
}

func TestDeploymentMySQLMayRun(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	waiting := &corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	terminated := &corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}
	running := &corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	for _, tc := range []struct {
		name   string
		e      stoppedEvidence
		proven bool
		why    string
	}{
		{name: "not bound to a node", e: stoppedEvidence{state: waiting}, proven: true},
		{name: "not bound and no status yet", e: stoppedEvidence{}, proven: true},
		{name: "its node was deleted", e: stoppedEvidence{state: running, nodeName: "gone"}, why: "is running"},
		{name: "its node was deleted, last report waiting", e: stoppedEvidence{state: waiting, nodeName: "gone"}, proven: true},
		{name: "running", e: stoppedEvidence{state: running, nodeName: "n1", node: readyNode("n1", corev1.ConditionTrue),
			statusAt: now, renewedAt: now.Add(time.Minute)}, why: "is running"},
		{name: "waiting, reported by a kubelet that kept renewing its Lease", e: stoppedEvidence{state: waiting, nodeName: "n1",
			node: readyNode("n1", corev1.ConditionTrue), statusAt: now, renewedAt: now.Add(20 * time.Second)}, proven: true},
		{name: "terminated, reported by a kubelet that kept renewing its Lease", e: stoppedEvidence{state: terminated, nodeName: "n1",
			node: readyNode("n1", corev1.ConditionTrue), statusAt: now, renewedAt: now.Add(kubeletStatusSettle)}, proven: true},
		{
			// The stale report: the kubelet restarted mysqld after it last
			// reported Waiting and lost the API server before it could
			// report Running. Its Lease stopped being renewed right after
			// the report, while the node is still Ready (the controller's
			// grace period has not run out).
			name: "waiting, last report as old as the kubelet's last heartbeat", e: stoppedEvidence{state: waiting, nodeName: "n1",
				node: readyNode("n1", corev1.ConditionTrue), statusAt: now, renewedAt: now.Add(5 * time.Second)},
			why: "has not renewed its node Lease",
		},
		{name: "waiting on a node that is not Ready", e: stoppedEvidence{state: waiting, nodeName: "n1",
			node: readyNode("n1", corev1.ConditionUnknown), statusAt: now, renewedAt: now.Add(time.Minute)}, why: "is not Ready"},
		{name: "no mysql container status on a bound pod", e: stoppedEvidence{nodeName: "n1",
			node: readyNode("n1", corev1.ConditionTrue), statusAt: now, renewedAt: now.Add(time.Minute)}, why: "has not reported its mysql container"},
		{name: "a state that is neither", e: stoppedEvidence{state: &corev1.ContainerState{}, nodeName: "n1",
			node: readyNode("n1", corev1.ConditionTrue), statusAt: now, renewedAt: now.Add(time.Minute)}, why: "state is unknown"},
		{name: "no recorded status write", e: stoppedEvidence{state: waiting, nodeName: "n1",
			node: readyNode("n1", corev1.ConditionTrue), renewedAt: now.Add(time.Minute)}, why: "last written is unknown"},
		{name: "no heartbeat Lease", e: stoppedEvidence{state: waiting, nodeName: "n1",
			node: readyNode("n1", corev1.ConditionTrue), statusAt: now}, why: "has no heartbeat Lease"},
		{name: "a pod that failed", e: stoppedEvidence{state: running, nodeName: "n1", phase: corev1.PodFailed}, proven: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, objs := tc.e.objects(t)
			c := fake.NewClientBuilder().WithScheme(testScheme()).WithReturnManagedFields().WithObjects(objs...).Build()
			// The fake client keeps what it is given, managedFields
			// included; confirm, so the test checks the rule and not a
			// stripped field.
			if !tc.e.statusAt.IsZero() {
				var pod corev1.Pod
				if err := c.Get(context.Background(), client.ObjectKeyFromObject(objs[1]), &pod); err != nil || lastWrite(pod.ManagedFields, "status").IsZero() {
					t.Fatalf("the fake client lost the pod's managedFields (err %v)", err)
				}
			}
			mayRun, err := deploymentMySQLMayRun(context.Background(), c, d)
			if err != nil {
				t.Fatal(err)
			}
			if tc.proven {
				if len(mayRun) != 0 {
					t.Fatalf("mayRun = %v, want no mysqld", mayRun)
				}
				return
			}
			if len(mayRun) != 1 || !strings.Contains(mayRun[0], tc.why) {
				t.Fatalf("mayRun = %v, want one pod because it %q", mayRun, tc.why)
			}
		})
	}
}

// Through the reconciler's inspector: a clone recipient whose pod last
// reported Waiting from a kubelet that has not been heard from since is a
// site whose mysqld may run.
func TestCloneUnsealRollState_StaleWaitingIsNotProofOfAStoppedMySQLD(t *testing.T) {
	fg := encTestFG()
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonClone},
	}}
	now := time.Now()
	d := guardDeployment(fg, "dc2", true, "mysql-lion-dc2-keyring-v1")
	pod := guardPod(d, "h1", false)
	pod.Spec.NodeName = "n1"
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "mysql",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}}}}
	pod.ManagedFields = managedAt(now, "status", "v1")
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "n1", Namespace: nodeLeaseNamespace,
		ManagedFields: managedAt(now.Add(2*time.Second), "", "coordination.k8s.io/v1")}}
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithReturnManagedFields().
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(fg, d, pod, readyNode("n1", corev1.ConditionTrue), lease).Build()
	r := &MysqlFailoverGroupReconciler{Client: c, Scheme: testScheme()}
	st, err := r.CloneUnsealRollState(context.Background(), client.ObjectKeyFromObject(fg), "dc2")
	if err != nil {
		t.Fatal(err)
	}
	if !st.AwaitingRoll || len(st.MySQLMayRun) != 1 || !strings.Contains(st.MySQLMayRun[0], "has not renewed its node Lease") {
		t.Fatalf("state = %+v, want the stale pod counted as a possibly running mysqld", st)
	}
}
