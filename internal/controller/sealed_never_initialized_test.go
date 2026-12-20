package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

// refusedTermination is the mysql container's end when the launcher
// refused to initialize an empty data directory on a sealed keyring.
func refusedTermination() *corev1.ContainerStateTerminated {
	return &corev1.ContainerStateTerminated{
		ExitCode: mysqlSealedUninitializedExitCode,
		Reason:   "Error",
		Message: mysqlSealedUninitializedReason + ": the data directory /var/lib/mysql is empty and the keyring " +
			"/run/mysql-keyring/keyring is read-only (the site is sealed); not starting mysqld\n",
	}
}

// sitePods lists the pods of site's Deployment.
func (f *cloneRollFixture) sitePods(site string) []corev1.Pod {
	f.t.Helper()
	d := siteDeployment(f.t, f.c, f.fg, site)
	var pods corev1.PodList
	if err := f.c.List(context.Background(), &pods, client.InNamespace(f.fg.Namespace), client.MatchingLabels(d.Spec.Selector.MatchLabels)); err != nil {
		f.t.Fatal(err)
	}
	return pods.Items
}

// setMySQLContainer replaces the mysql container status of every pod of
// site, as the kubelet reports it.
func (f *cloneRollFixture) setMySQLContainer(site string, cs corev1.ContainerStatus) {
	f.t.Helper()
	cs.Name = "mysql"
	for _, pod := range f.sitePods(site) {
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{cs}
		if err := f.c.Status().Update(context.Background(), &pod); err != nil {
			f.t.Fatal(err)
		}
	}
}

// loseVolumeWhileSealed is a PVC loss of follower-a while it is Sealed:
// its pod refuses to initialize the empty data directory on the read-only
// keyring, crash-loops, and its MySQL never answers.
func (f *cloneRollFixture) loseVolumeWhileSealed() {
	f.t.Helper()
	f.unreachable(true)
	f.h.tm.mu.Lock()
	f.h.tm.sites[1].state = state.StateUnreachable
	f.h.tm.mu.Unlock()
	f.setMySQLContainer("follower-a", corev1.ContainerStatus{
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: refusedTermination()},
		RestartCount:         3,
	})
}

// autoClonePoll is a Poll's auto-clone of an empty site, after the update
// check as in Poll.
func (f *cloneRollFixture) autoClonePoll() (donor, recipient string, started bool) {
	f.t.Helper()
	ctx := context.Background()
	donor, recipient = f.h.tm.detectEmptySite(ctx)
	if donor != "" && recipient != "" {
		started = f.h.tm.startBootstrapByName(ctx, donor, recipient, "auto-clone")
	}
	return donor, recipient, started
}

// #334: an encrypted site that loses its data volume while Sealed. Its pod
// refuses to initialize the empty data directory on the read-only keyring
// (the launcher's guard), so its MySQL never answers. The operator takes it
// as an empty site, unseals it for the clone, and the ordered update rolls
// it onto the writable keyring although it does not answer: every pod of it
// proves there is no mysqld to fence. The new pod initializes and answers,
// and the clone's keyring is then ready.
func TestSealedSiteThatLostItsVolume_IsAutoClonedThroughAnUnfencedRoll(t *testing.T) {
	ctx := context.Background()
	f := newCloneRollFixture(t)
	rec := f.r.Recorder.(*record.FakeRecorder)
	f.loseVolumeWhileSealed()
	drainEventsOf(rec)

	f.h.beginPoll()
	donor, recipient, started := f.autoClonePoll()
	if donor != "primary" || recipient != "follower-a" {
		t.Fatalf("detectEmptySite = %q -> %q, want the sealed site that lost its volume as the auto-clone recipient", donor, recipient)
	}
	if started {
		t.Fatal("the clone started before the recipient's keyring was writable")
	}
	f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonClone)

	// The new pod initializes its data directory and answers read-only.
	f.mu.Lock()
	f.onApply = func(string) { f.unreachable(false) }
	f.mu.Unlock()
	f.poll()
	if got := f.h.appliedSites(); got != "follower-a" {
		t.Fatalf("applied %q, want the never-initialized recipient rolled onto its writable keyring", got)
	}
	if held := eventsWith(drainEventsOf(rec), v1beta1.EventCloneRecipientRollHeld); len(held) != 0 {
		t.Fatalf("CloneRecipientRollHeld for a recipient with no mysqld: %v", held)
	}
	if !deploymentRendersUnsealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
		t.Fatal("follower-a's Deployment does not render the writable keyring")
	}
	if !deploymentRendersSealedKeyring(siteDeployment(t, f.c, f.fg, "primary")) {
		t.Fatal("the active site's Deployment changed")
	}
	if got := f.sim.crashes(); got != "" {
		t.Fatalf("the roll lost keys: %s", got)
	}
	if ready, err := f.r.RequestKeyringUnseal(ctx, f.nn, "follower-a"); err != nil || !ready {
		t.Fatalf("RequestKeyringUnseal after the roll = %v, %v; want the recipient ready for CLONE INSTANCE", ready, err)
	}
}

// The same site, through the documented cold reclone: before the fix the
// roll was held for good (CloneRecipientRollHeld) because the recipient's
// MySQL does not answer.
func TestSealedSiteThatLostItsVolume_ColdRecloneRollsIt(t *testing.T) {
	f := newCloneRollFixture(t)
	f.loseVolumeWhileSealed()
	f.mu.Lock()
	f.onApply = func(string) { f.unreachable(false) }
	f.mu.Unlock()
	f.h.tm.SetRecloneSite("follower-a")
	f.poll()
	if got := f.h.appliedSites(); got != "follower-a" {
		t.Fatalf("applied %q, want the never-initialized reclone recipient rolled", got)
	}
	f.follower().mu.Lock()
	fenced := f.follower().superReadOnly
	f.follower().mu.Unlock()
	if fenced {
		t.Fatal("a fence reached the recipient's MySQL, which never answered")
	}
}

// What does not prove that the recipient never ran a mysqld keeps the roll
// held and the site out of auto-clone: an unreachable site with any pod
// that did not refuse, or whose last end was something else.
func TestSealedSiteThatLostItsVolume_NoProofNoRoll(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(f *cloneRollFixture)
	}{
		{name: "mysql container running", setup: func(f *cloneRollFixture) {
			f.setMySQLContainer("follower-a", corev1.ContainerStatus{
				State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				LastTerminationState: corev1.ContainerState{Terminated: refusedTermination()},
			})
		}},
		{name: "another end (OOMKilled)", setup: func(f *cloneRollFixture) {
			f.setMySQLContainer("follower-a", corev1.ContainerStatus{
				State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}},
			})
		}},
		{name: "refusal exit code without its message", setup: func(f *cloneRollFixture) {
			f.setMySQLContainer("follower-a", corev1.ContainerStatus{
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: mysqlSealedUninitializedExitCode}},
			})
		}},
		{name: "refused a data directory that is not empty", setup: func(f *cloneRollFixture) {
			f.setMySQLContainer("follower-a", corev1.ContainerStatus{
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: mysqlSealedUninitializedExitCode,
					Message:  mysqlSealedUnusableReason + ": the data directory /var/lib/mysql has no mysql directory but is not empty\n"}},
			})
		}},
		{name: "no pods", setup: func(f *cloneRollFixture) {
			for _, pod := range f.sitePods("follower-a") {
				if err := f.c.Delete(context.Background(), &pod); err != nil {
					f.t.Fatal(err)
				}
			}
		}},
		{name: "an extra container mounts the data volume", setup: func(f *cloneRollFixture) {
			f.loseVolumeWhileSealed()
			for _, pod := range f.sitePods("follower-a") {
				pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: "backup-agent",
					VolumeMounts: []corev1.VolumeMount{{Name: mysqlDataVolumeName, MountPath: "/data"}}})
				if err := f.c.Update(context.Background(), &pod); err != nil {
					f.t.Fatal(err)
				}
			}
		}},
		{name: "a second pod of the site is running", setup: func(f *cloneRollFixture) {
			f.loseVolumeWhileSealed()
			pod := f.sitePods("follower-a")[0]
			other := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod.Name + "-old", Namespace: pod.Namespace,
				Labels: pod.Labels, UID: types.UID(string(pod.UID) + "-old")}, Spec: pod.Spec}
			if err := f.c.Create(context.Background(), other); err != nil {
				f.t.Fatal(err)
			}
			other.Status = corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{
				Name: "mysql", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}
			if err := f.c.Status().Update(context.Background(), other); err != nil {
				f.t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCloneRollFixture(t)
			rec := f.r.Recorder.(*record.FakeRecorder)
			f.unreachable(true)
			f.h.tm.mu.Lock()
			f.h.tm.sites[1].state = state.StateUnreachable
			f.h.tm.mu.Unlock()
			tc.setup(f)
			drainEventsOf(rec)

			f.h.beginPoll()
			if donor, recipient, _ := f.autoClonePoll(); donor != "" || recipient != "" {
				t.Fatalf("detectEmptySite = %q -> %q, want no auto-clone of an unreachable site without the proof", donor, recipient)
			}
			f.h.tm.SetRecloneSite("follower-a")
			f.poll()
			if got := f.h.appliedSites(); got != "" {
				t.Fatalf("applied %q to an unreachable recipient without the proof", got)
			}
			if held := eventsWith(drainEventsOf(rec), v1beta1.EventCloneRecipientRollHeld); len(held) != 1 || !strings.Contains(held[0], "does not answer") {
				t.Fatalf("CloneRecipientRollHeld = %v, want the hold", held)
			}
		})
	}
}

func TestPodRefusedSealedFirstBoot(t *testing.T) {
	sealedSpec := func(readOnly bool) corev1.PodSpec {
		return corev1.PodSpec{
			Volumes: []corev1.Volume{{Name: keyringVolumeName, VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: "escrow-v1"}}}},
			Containers: []corev1.Container{{Name: "mysql", VolumeMounts: []corev1.VolumeMount{
				{Name: keyringVolumeName, MountPath: "/run/mysql-keyring", ReadOnly: readOnly}}}},
		}
	}
	unsealedSpec := corev1.PodSpec{
		Volumes: []corev1.Volume{{Name: keyringVolumeName, VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}}},
		Containers: []corev1.Container{{Name: "mysql", VolumeMounts: []corev1.VolumeMount{
			{Name: keyringVolumeName, MountPath: "/run/mysql-keyring"}}}},
	}
	// withData adds containers that mount the data volume: a plain name is
	// a container ("init" is the operator's init container), "init:<name>"
	// an init container and "ephemeral:<name>" an ephemeral container.
	withData := func(spec corev1.PodSpec, names ...string) corev1.PodSpec {
		mounts := []corev1.VolumeMount{{Name: mysqlDataVolumeName, MountPath: "/var/lib/mysql"}}
		for _, n := range names {
			switch {
			case n == "init":
				spec.InitContainers = append(spec.InitContainers, corev1.Container{Name: n, VolumeMounts: mounts})
			case strings.HasPrefix(n, "init:"):
				spec.InitContainers = append(spec.InitContainers, corev1.Container{Name: strings.TrimPrefix(n, "init:"), VolumeMounts: mounts})
			case strings.HasPrefix(n, "ephemeral:"):
				spec.EphemeralContainers = append(spec.EphemeralContainers, corev1.EphemeralContainer{EphemeralContainerCommon: corev1.EphemeralContainerCommon{
					Name: strings.TrimPrefix(n, "ephemeral:"), VolumeMounts: mounts}})
			default:
				spec.Containers = append(spec.Containers, corev1.Container{Name: n, VolumeMounts: mounts})
			}
		}
		return spec
	}
	waiting := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	refused := corev1.ContainerState{Terminated: refusedTermination()}
	for _, tc := range []struct {
		name string
		spec corev1.PodSpec
		cs   *corev1.ContainerStatus
		want bool
	}{
		{name: "sealed, waiting after the refusal", spec: sealedSpec(true), cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: refused}, want: true},
		{name: "sealed, terminated by the refusal", spec: sealedSpec(true), cs: &corev1.ContainerStatus{State: refused}, want: true},
		{name: "sealed, running", spec: sealedSpec(true), cs: &corev1.ContainerStatus{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, LastTerminationState: refused}},
		{name: "sealed, never ended", spec: sealedSpec(true), cs: &corev1.ContainerStatus{State: waiting}},
		{name: "sealed, no container status", spec: sealedSpec(true)},
		{name: "sealed, other exit code", spec: sealedSpec(true), cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Message: refusedTermination().Message}}}},
		{name: "keyring Secret mounted writable", spec: sealedSpec(false), cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: refused}},
		{name: "unsealed rendering", spec: unsealedSpec, cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: refused}},
		{name: "no encryption", spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "mysql"}}}, cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: refused}},
		{name: "sealed, refused a directory that is not empty", spec: sealedSpec(true), cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: mysqlSealedUninitializedExitCode, Message: mysqlSealedUnusableReason + ": the data directory has files"}}}},
		{name: "sealed, the reason only quoted in the message", spec: sealedSpec(true), cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: mysqlSealedUninitializedExitCode, Message: "error: " + refusedTermination().Message}}}},
		{name: "sealed, the sidecar and init container mount the data volume", spec: withData(sealedSpec(true), "sidecar", "init"), cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: refused}, want: true},
		{name: "sealed, an extra container mounts the data volume", spec: withData(sealedSpec(true), "backup-agent"), cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: refused}},
		{name: "sealed, an extra init container mounts the data volume", spec: withData(sealedSpec(true), "init:seed"), cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: refused}},
		{name: "sealed, an ephemeral container mounts the data volume", spec: withData(sealedSpec(true), "ephemeral:debugger"), cs: &corev1.ContainerStatus{State: waiting, LastTerminationState: refused}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{Spec: tc.spec}
			if tc.cs != nil {
				cs := *tc.cs
				cs.Name = "mysql"
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "sidecar", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}, cs}
			}
			if got := podRefusedSealedFirstBoot(pod); got != tc.want {
				t.Fatalf("podRefusedSealedFirstBoot = %v, want %v", got, tc.want)
			}
		})
	}
}

// The real rendering: a pod of a sealed site's Deployment is one the proof
// accepts once its mysql container refused, and the same pod after the
// site rolled onto the writable keyring is not.
func TestPodRefusedSealedFirstBoot_RenderedPods(t *testing.T) {
	f := newCloneRollFixture(t)
	refused := corev1.ContainerStatus{Name: "mysql", LastTerminationState: corev1.ContainerState{Terminated: refusedTermination()},
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}}
	podOf := func(d *appsv1.Deployment) *corev1.Pod {
		return &corev1.Pod{Spec: *d.Spec.Template.Spec.DeepCopy(),
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{refused}}}
	}
	if !podRefusedSealedFirstBoot(podOf(siteDeployment(t, f.c, f.fg, "follower-a"))) {
		t.Fatal("a refused pod of the sealed rendering is not accepted")
	}
	f.loseVolumeWhileSealed()
	f.mu.Lock()
	f.onApply = func(string) { f.unreachable(false) }
	f.mu.Unlock()
	f.h.tm.SetRecloneSite("follower-a")
	f.poll()
	d := siteDeployment(t, f.c, f.fg, "follower-a")
	if !deploymentRendersUnsealedKeyring(d) {
		t.Fatal("follower-a did not roll onto the writable keyring")
	}
	if podRefusedSealedFirstBoot(podOf(d)) {
		t.Fatal("a pod of the writable rendering is accepted")
	}
}

// The refusal alone does not make the site an auto-clone recipient when
// the clone could not be trusted to it: a site whose keyring is Failed
// (its escrow would seed the writable pod), a group that updates with
// Recreate (no write gate re-proves the pods), or a gate that cannot read
// the site. None of them is unsealed; an administrator's reclone remains.
func TestSealedSiteThatLostItsVolume_NotAutoCloned(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(f *cloneRollFixture)
	}{
		{name: "keyring Failed", setup: func(f *cloneRollFixture) {
			fg := freshGroup(f.t, f.c, f.fg)
			fg.Status.EncryptionAtRest.SiteEncryptionStatusByName("follower-a").Phase = v1beta1.KeyringPhaseFailed
			if err := f.c.Status().Update(context.Background(), fg); err != nil {
				f.t.Fatal(err)
			}
		}},
		{name: "Recreate updates", setup: func(f *cloneRollFixture) {
			fg := freshGroup(f.t, f.c, f.fg)
			fg.Spec.UpdateStrategy.Type = v1beta1.UpdateStrategyRecreate
			if err := f.c.Update(context.Background(), fg); err != nil {
				f.t.Fatal(err)
			}
		}},
		{name: "the gate cannot read the site", setup: func(f *cloneRollFixture) {
			f.h.tm.SetKeyringGate(unreadableNeverInitializedGate{reconcilerKeyringGate{r: f.r, nn: f.nn}})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCloneRollFixture(t)
			f.loseVolumeWhileSealed()
			tc.setup(f)
			before := f.keyring("follower-a")
			f.h.beginPoll()
			if donor, recipient, _ := f.autoClonePoll(); donor != "" || recipient != "" {
				t.Fatalf("detectEmptySite = %q -> %q, want no auto-clone", donor, recipient)
			}
			if after := f.keyring("follower-a"); after.Phase != before.Phase || after.UnsealReason != before.UnsealReason {
				t.Fatalf("follower-a keyring %s/%s, was %s/%s: it was unsealed", after.Phase, after.UnsealReason, before.Phase, before.UnsealReason)
			}
		})
	}
}

// unreadableNeverInitializedGate is the reconciler's gate whose
// never-initialized read fails.
type unreadableNeverInitializedGate struct{ reconcilerKeyringGate }

func (unreadableNeverInitializedGate) SealedSiteNeverInitialized(context.Context, types.NamespacedName, string) (bool, error) {
	return false, errors.New("apiserver unavailable")
}

// Once the site's Deployment renders the writable keyring, the cached pod
// of the sealed rendering no longer vouches for the site: the rolled pod is
// cloned into only once it answers and is found empty.
func TestSealedSiteNeverInitialized_FalseOnceRolled(t *testing.T) {
	f := newCloneRollFixture(t)
	f.loseVolumeWhileSealed()
	ctx := context.Background()
	if never, err := f.r.SealedSiteNeverInitialized(ctx, f.nn, "follower-a"); err != nil || !never {
		t.Fatalf("SealedSiteNeverInitialized = %v, %v; want true for the refusing sealed site", never, err)
	}
	d := siteDeployment(t, f.c, f.fg, "follower-a")
	for i := range d.Spec.Template.Spec.Volumes {
		if d.Spec.Template.Spec.Volumes[i].Name == keyringVolumeName {
			d.Spec.Template.Spec.Volumes[i].VolumeSource = corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}
		}
	}
	if err := f.c.Update(ctx, d); err != nil {
		t.Fatal(err)
	}
	if never, err := f.r.SealedSiteNeverInitialized(ctx, f.nn, "follower-a"); err != nil || never {
		t.Fatalf("SealedSiteNeverInitialized = %v, %v; want false once the Deployment renders the writable keyring", never, err)
	}
}

// A recipient whose MySQL gave an SQL answer in this attempt ran a mysqld,
// so it is held like any recipient that does not answer, even when every
// pod reports the refusal: the reports are older than the answer.
func TestUnreachableCloneRecipient_AnsweredIsNeverRolledUnfenced(t *testing.T) {
	u := NewUpdateController(nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	st := CloneUnsealRollState{Held: true, AwaitingRoll: true, NeverInitialized: true}
	stillStands := func() (CloneUnsealRollState, error) { return st, nil }
	target := UpdateTarget{Name: "follower-a", CloneRecipient: true}
	probeErr := errors.New("connection refused")
	if fence, err := u.unreachableCloneRecipient(target, probeErr, stillStands, false); err != nil || fence == "" {
		t.Fatalf("no answer: fence %q, %v; want the unfenced roll", fence, err)
	}
	if fence, err := u.unreachableCloneRecipient(target, probeErr, stillStands, true); !errors.Is(err, errCloneRecipientUnreachable) || fence != "" {
		t.Fatalf("answered: fence %q, %v; want the roll held", fence, err)
	}
}
