package component

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The administrator's way out when no evidence can end the wait for the last
// primary's pod (issue #423).

// confirmRig is a writerRig whose operator also serves the confirm-pod-gone
// annotation, every 30 s as the runner does.
type confirmRig struct {
	*writerRig
	rec *record.FakeRecorder
	// events are the Events emitted so far.
	events []string
}

func newConfirmRig(t *testing.T) *confirmRig {
	return &confirmRig{writerRig: newWriterRig(t, 10*time.Second), rec: record.NewFakeRecorder(1000)}
}

// lose has dc2 promoted with no witness left, cuts its pod off and starts a
// replacement.
func (r *confirmRig) lose() {
	r.t.Helper()
	r.failOver()
	r.op.tm.SetAttemptEvents(r.rec, r.object())
	r.observed()
	r.replaceDC2("mysql-dc2-b")
}

func (r *confirmRig) drain() []string {
	for {
		select {
		case e := <-r.rec.Events:
			r.events = append(r.events, e)
		default:
			return r.events
		}
	}
}

func (r *confirmRig) count(reason string) int {
	n := 0
	for _, e := range r.drain() {
		if strings.Contains(e, " "+reason+" ") {
			n++
		}
	}
	return n
}

func (r *confirmRig) annotate(value string) {
	r.t.Helper()
	cur := r.object()
	base := cur.DeepCopy()
	if cur.Annotations == nil {
		cur.Annotations = map[string]string{}
	}
	cur.Annotations[v1beta1.ConfirmPodGoneAnnotation] = value
	if err := r.client.Patch(context.Background(), cur, client.MergeFrom(base)); err != nil {
		r.t.Fatal(err)
	}
}

func (r *confirmRig) requested() bool {
	return r.object().Annotations[v1beta1.ConfirmPodGoneAnnotation] != ""
}

func (r *confirmRig) sync() {
	r.t.Helper()
	if err := controller.ServeConfirmPodGoneForSim(context.Background(), r.client, r.rec, r.nn(), r.op.tm); err != nil {
		r.t.Fatal(err)
	}
}

// runFor syncs and polls for d, or until dc2 is writable.
func (r *confirmRig) runFor(d time.Duration) time.Duration {
	r.t.Helper()
	start := r.clk.Now()
	next := start
	for r.clk.Now().Sub(start) < d && !r.dc2Writable() {
		if !r.clk.Now().Before(next) {
			r.sync()
			next = next.Add(30 * time.Second)
		}
		r.tick()
	}
	return r.clk.Now().Sub(start)
}

// mysqlPod is a running MySQL pod of the group.
func mysqlPod(name, site string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default",
		Labels: controller.SiteMySQLPodLabels(durableTestGroup(nil), site)}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
}

func (r *confirmRig) create(pod *corev1.Pod) {
	r.t.Helper()
	if err := r.client.Create(context.Background(), pod); err != nil {
		r.t.Fatal(err)
	}
}

func (r *confirmRig) value(pod string) string {
	r.t.Helper()
	v, err := controller.ConfirmPodGoneValue(r.object(), "dc2", pod)
	if err != nil {
		r.t.Fatal(err)
	}
	return v
}

// The primary's pod is lost without a report and no other site's sidecar
// runs. The group stays read-only and says which pod it waits for; the
// administrator's confirmation ends the wait, also when the operator restarts
// right after it took the confirmation.
func TestConfirmPodGone_LetsTheReplacementIn(t *testing.T) {
	for name, restart := range map[string]bool{"the same operator": false, "the operator restarts": true} {
		t.Run(name, func(t *testing.T) {
			r := newConfirmRig(t)
			r.lose()
			r.mustStayReadOnly(16*time.Minute, "mysql-dc2-a may still be writable")
			if n := r.count(v1beta1.EventLastPrimaryPodUnproven); n < 2 || n > 4 {
				t.Errorf("%d LastPrimaryPodUnproven Events in 16 minutes, want one every 5: %q", n, r.events)
			}
			if !strings.Contains(strings.Join(r.events, "\n"), "confirm-pod-gone lion -n default --site dc2 --pod mysql-dc2-a") {
				t.Errorf("no Event names the command: %q", r.events)
			}
			r.annotate(r.value("mysql-dc2-a"))
			if restart {
				for i := 0; i < 90 && r.requested(); i++ {
					r.sync()
					r.clk.Advance(time.Second)
				}
				if r.requested() || r.dc2Writable() {
					t.Fatalf("setup: the request is still there, or dc2 was promoted already (%v)", r.dc2Writable())
				}
				r.restart(false)
			}
			took := r.runFor(3 * time.Minute)
			if !r.dc2Writable() {
				t.Fatalf("mysql-dc2-b is still read-only: %q", r.drain())
			}
			t.Logf("writable %s after the confirmation", took)
			if r.requested() || r.count(v1beta1.EventPodConfirmedGone) != 1 {
				t.Errorf("the request must be removed with one PodConfirmedGone Event (still there: %v): %q", r.requested(), r.events)
			}
		})
	}
}

// The end is stored before the request goes: with the API server refusing
// writes the request stays, and no replacement gets in on an unstored end.
func TestConfirmPodGone_IsStoredBeforeTheRequestGoes(t *testing.T) {
	r := newConfirmRig(t)
	r.lose()
	r.mustStayReadOnly(2*time.Minute, "mysql-dc2-a may still be writable")
	r.annotate(r.value("mysql-dc2-a"))
	r.deny(true)
	for range 10 {
		r.sync()
		r.clk.Advance(30 * time.Second)
	}
	if !r.requested() || r.count(v1beta1.EventPodConfirmedGone) != 0 {
		t.Fatalf("the request was finished although nothing could be stored: %q", r.events)
	}
	r.deny(false)
	r.sync()
	if r.requested() || !strings.Contains(r.object().Annotations[v1beta1.LastWriterAnnotation], `"confirmed"`) {
		t.Fatalf("the request is not finished with the end stored: %v", r.object().Annotations)
	}
}

// A confirmation that is wrong, as far as the operator can tell, lets no pod
// in and is removed with the reason.
func TestConfirmPodGone_Refused(t *testing.T) {
	for _, tc := range []struct {
		name string
		do   func(r *confirmRig)
		why  string
	}{
		{"the pod is heard again", func(r *confirmRig) {
			// Heard shortly before the request: that waits.
			r.op.ask("dc2", "mysql-dc2-a", sidecar.FenceStateFenced, "", false)
			r.clk.Advance(20 * time.Second)
			r.annotate(r.value("mysql-dc2-a"))
			r.sync()
			if !r.requested() {
				r.t.Fatal("setup: the request was served at once")
			}
			r.clk.Advance(5 * time.Second)
			r.op.ask("dc2", "mysql-dc2-a", sidecar.FenceStateFenced, "", false)
		}, "it still runs"},
		{"the API still runs the pod", func(r *confirmRig) {
			r.create(mysqlPod("mysql-dc2-a", "dc2"))
			r.annotate(r.value("mysql-dc2-a"))
		}, "delete it first"},
		{"a pod nothing waits for", func(r *confirmRig) { r.annotate(r.value("mysql-dc2-z")) }, "not one that may hold"},
		{"another group's", func(r *confirmRig) {
			r.annotate(strings.Replace(r.value("mysql-dc2-a"), "confirm=lion", "confirm=tiger", 1))
		}, "does not name this group"},
		{"not a request", func(r *confirmRig) { r.annotate("dc2") }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newConfirmRig(t)
			r.lose()
			r.mustStayReadOnly(2*time.Minute, "mysql-dc2-a may still be writable")
			tc.do(r)
			r.runFor(5 * time.Minute)
			if r.dc2Writable() {
				t.Fatal("mysql-dc2-b got writes on a refused confirmation")
			}
			if r.requested() || r.count(v1beta1.EventConfirmPodGoneRejected) != 1 || !strings.Contains(strings.Join(r.events, "\n"), tc.why) {
				t.Errorf("want the request removed with one Event saying %q (still there: %v): %q", tc.why, r.requested(), r.events)
			}
		})
	}
}

// The pod was heard after the request, and has stopped since: the same
// command, run again, is another request.
func TestConfirmPodGone_AcceptedAfterARefusal(t *testing.T) {
	r := newConfirmRig(t)
	r.lose()
	r.mustStayReadOnly(2*time.Minute, "mysql-dc2-a may still be writable")
	r.op.ask("dc2", "mysql-dc2-a", sidecar.FenceStateFenced, "", false)
	r.clk.Advance(20 * time.Second)
	r.annotate(r.value("mysql-dc2-a"))
	r.sync()
	r.clk.Advance(5 * time.Second)
	r.op.ask("dc2", "mysql-dc2-a", sidecar.FenceStateFenced, "", false)
	r.sync()
	if r.requested() || r.count(v1beta1.EventConfirmPodGoneRejected) != 1 {
		t.Fatalf("setup: not refused: %q", r.events)
	}
	r.annotate(r.value("mysql-dc2-a"))
	r.runFor(3 * time.Minute)
	if !r.dc2Writable() {
		t.Fatalf("mysql-dc2-b is still read-only: %q", r.drain())
	}
}

// The write that stores the end lands and its answer is lost: the request is
// served all the same, once.
func TestConfirmPodGone_AnswerOfTheWriteLost(t *testing.T) {
	r := newConfirmRig(t)
	r.lose()
	r.mustStayReadOnly(2*time.Minute, "mysql-dc2-a may still be writable")
	r.annotate(r.value("mysql-dc2-a"))
	r.mu.Lock()
	r.lost = true
	r.mu.Unlock()
	for i := 0; i < 5 && r.requested(); i++ {
		r.sync()
		r.clk.Advance(30 * time.Second)
	}
	if r.requested() || r.count(v1beta1.EventPodConfirmedGone) != 1 || r.count(v1beta1.EventConfirmPodGoneRejected) != 0 {
		t.Fatalf("want one PodConfirmedGone Event (still there: %v): %q", r.requested(), r.events)
	}
	r.runFor(time.Minute)
	if !r.dc2Writable() {
		t.Fatalf("mysql-dc2-b is still read-only: %q", r.drain())
	}
}

// The active site's own pod is never confirmed gone: that would let a second
// pod in beside it.
func TestConfirmPodGone_RefusedForTheActiveSite(t *testing.T) {
	r := newConfirmRig(t)
	r.failOver()
	r.observed()
	r.annotate(r.value("mysql-dc2-a"))
	r.sync()
	if r.requested() || r.count(v1beta1.EventConfirmPodGoneRejected) != 1 {
		t.Fatalf("a confirmation for the active site was not refused: %q", r.events)
	}
}

// The operator could not identify the pod: an older operator recorded a
// failover and no pod. The confirmation speaks of every pod but the one that
// answers, about one record of the operator.
func TestConfirmPodGone_UnidentifiedPod(t *testing.T) {
	setup := func(t *testing.T) *confirmRig {
		r := newConfirmRig(t)
		at := r.clk.Now().Add(-time.Hour)
		cur := r.object()
		base := cur.DeepCopy()
		cur.Annotations = map[string]string{
			v1beta1.LastFailoverAnnotation:       at.Format(time.RFC3339),
			v1beta1.LastFailoverTargetAnnotation: "dc2",
		}
		if err := r.client.Patch(context.Background(), cur, client.MergeFrom(base)); err != nil {
			t.Fatal(err)
		}
		r.dc1.setError(errDown)
		r.replaceDC2("mysql-dc2-b")
		r.start(true)
		r.op.tm.SetAttemptEvents(r.rec, r.object())
		r.mustStayReadOnly(5*time.Minute, "an unidentified pod of dc2 may still be writable")
		if !strings.Contains(strings.Join(r.drain(), "\n"), "--unknown-pod") {
			t.Fatalf("no Event names the command: %q", r.events)
		}
		return r
	}
	value := func(r *confirmRig, survivor string) string {
		v, err := controller.ConfirmUnknownPodGoneValue(r.object(), "dc2", survivor)
		if err != nil {
			r.t.Fatal(err)
		}
		return v
	}
	t.Run("accepted", func(t *testing.T) {
		r := setup(t)
		r.create(mysqlPod("mysql-dc2-b", "dc2"))
		// Not a pod that could hold the writes.
		cache := mysqlPod("dragonfly-dc2-0", "dc2")
		cache.Labels = map[string]string{"app.kubernetes.io/name": "dragonfly", v1beta1.FailoverGroupLabel: "lion", v1beta1.SiteLabel: "dc2"}
		r.create(cache)
		r.annotate(value(r, "mysql-dc2-b"))
		took := r.runFor(3 * time.Minute)
		if !r.dc2Writable() {
			t.Fatalf("mysql-dc2-b is still read-only: %q", r.drain())
		}
		t.Logf("writable %s after the confirmation", took)
	})
	for name, change := range map[string]func(r *confirmRig) string{
		"the API runs another pod of the site": func(r *confirmRig) string {
			r.create(mysqlPod("mysql-dc2-c", "dc2"))
			return value(r, "mysql-dc2-b")
		},
		"another pod answers than the survivor": func(r *confirmRig) string { return value(r, "mysql-dc2-c") },
		"the record changed since": func(r *confirmRig) string {
			v := value(r, "mysql-dc2-b")
			return v[:strings.Index(v, "record=")] + "record=99" + v[strings.Index(v, ":id="):]
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := setup(t)
			r.annotate(change(r))
			r.runFor(3 * time.Minute)
			if r.dc2Writable() || r.requested() || r.count(v1beta1.EventConfirmPodGoneRejected) != 1 {
				t.Fatalf("not refused (writable %v, still there %v): %q", r.dc2Writable(), r.requested(), r.events)
			}
		})
	}
}

// The pod an unresolved promotion's writes went to is lost, and no witness
// bounds it. Its attempt names the command, and the confirmation resolves it.
func TestConfirmPodGone_ResolvesAnOpenAttempt(t *testing.T) {
	r := newConfirmRig(t)
	r.store = newAttemptMemStore()
	dc2 := newAttemptMySQL(r.dc2, attemptUUIDdc2)
	dc2.now, dc2.loseAns = r.clk.Now, true
	r.sites = []mysql.Checker{newAttemptMySQL(r.dc1, attemptUUIDdc1), dc2}
	r.failOver()
	r.op.tm.SetAttemptEvents(r.rec, r.object())
	if len(r.store.all()) == 0 {
		t.Fatal("setup: no unresolved attempt")
	}
	dc2.restart()
	r.replaceDC2("mysql-dc2-b")
	r.mustStayReadOnly(5*time.Minute, "the clears went to mysql-dc2-a, which may still be writable")
	if !strings.Contains(strings.Join(r.drain(), "\n"), "confirm-pod-gone lion -n default --site dc2 --pod mysql-dc2-a") {
		t.Errorf("no Event names the command: %q", r.events)
	}
	r.annotate(r.value("mysql-dc2-a"))
	took := r.runFor(3 * time.Minute)
	if !r.dc2Writable() {
		t.Fatalf("mysql-dc2-b is still read-only: %q", r.drain())
	}
	t.Logf("writable %s after the confirmation", took)
	if r.requested() {
		t.Error("the request is still there")
	}
}
