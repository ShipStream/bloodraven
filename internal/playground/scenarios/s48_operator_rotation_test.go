package scenarios

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func TestS48PodHelpers(t *testing.T) {
	pod := &corev1.Pod{}
	if s48AllContainersReady(pod) || s48SidecarRestarts(pod) != -1 {
		t.Fatal("a pod without container statuses is neither ready nor has a sidecar")
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "mysql", Ready: true}, {Name: "sidecar", Ready: false, RestartCount: 2},
	}
	if s48AllContainersReady(pod) || s48SidecarRestarts(pod) != 2 {
		t.Fatalf("ready=%v restarts=%d", s48AllContainersReady(pod), s48SidecarRestarts(pod))
	}
	pod.Status.ContainerStatuses[1].Ready = true
	if !s48AllContainersReady(pod) {
		t.Fatal("all containers ready")
	}
}

// The kill script finds the sidecar's process by its command line and
// nothing else; run against a fake /proc, with kill replaced.
func TestS48SidecarKillScript(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash is not on PATH")
	}
	root := t.TempDir()
	write := func(pid, cmdline string) {
		dir := filepath.Join(root, pid)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cmdline"), []byte(strings.ReplaceAll(cmdline, " ", "\x00")+"\x00"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("1", "/pause")
	write("7", "mysqld --user=mysql")
	write("12", "/sidecar --fencing-lease-timeout=20s")
	script := strings.ReplaceAll(s48SidecarKillScript, "/proc/", root+"/")
	out, err := exec.Command("bash", "-c", "kill() { echo \"kill $*\"; }; "+script).CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "kill -KILL 12" {
		t.Fatalf("script = %q, %v; want only the sidecar (12) killed", out, err)
	}
	if err := os.RemoveAll(filepath.Join(root, "12")); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("bash", "-c", "kill() { echo \"kill $*\"; }; "+script).CombinedOutput(); err == nil {
		t.Fatalf("no sidecar process: script = %q, want an error", out)
	}
}

// The injection stands down for a rotation that has moved past Unsealed:
// its seal roll replacing the pod is the rotation completing (F10).
func TestS48RotationPastUnsealed(t *testing.T) {
	mfg := &v1beta1.MysqlFailoverGroup{}
	site := func(phase v1beta1.SiteKeyringPhase, reason v1beta1.KeyringUnsealReason, version int32) {
		mfg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{{
			Name: "pdx", Phase: phase, UnsealReason: reason, KeyringVersion: version,
		}}}
	}
	for _, tc := range []struct {
		phase   v1beta1.SiteKeyringPhase
		reason  v1beta1.KeyringUnsealReason
		version int32
		want    bool
	}{
		{v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonRotation, 3, false},
		{v1beta1.KeyringPhaseFailed, v1beta1.UnsealReasonRotation, 3, false},
		{v1beta1.KeyringPhaseEscrowed, v1beta1.UnsealReasonRotation, 4, true},
		{v1beta1.KeyringPhaseSealed, "", 3, false}, // still the pre-rotation seal
		{v1beta1.KeyringPhaseSealed, "", 4, true},
	} {
		site(tc.phase, tc.reason, tc.version)
		if got, _ := s48RotationPastUnsealed(mfg, "pdx", 3); got != tc.want {
			t.Errorf("%s/%s v%d: past Unsealed = %v, want %v", tc.phase, tc.reason, tc.version, got, tc.want)
		}
	}
	if got, _ := s48RotationPastUnsealed(mfg, "sea", 3); got {
		t.Error("a site without status is past Unsealed")
	}
}

// The injection acts only on a pod that runs both containers and is not
// Ready yet: the operator requests the rotation only once the pod is
// Ready (R2-4).
func TestS48InjectionWindowHelpers(t *testing.T) {
	pod := &corev1.Pod{}
	if s48PodReady(pod) || s48ContainerRunning(pod, "mysql") {
		t.Fatal("an empty pod is neither Ready nor running")
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "mysql", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
		{Name: "sidecar", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}},
	}
	if !s48ContainerRunning(pod, "mysql") || s48ContainerRunning(pod, "sidecar") {
		t.Fatal("container states misread")
	}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if !s48PodReady(pod) {
		t.Fatal("a Ready pod is not Ready")
	}
}

// A sampler without a sample fails the fence assertion instead of passing
// it, and one that only read the fence down fails it too (R2-4).
func TestS48FenceSamplerVerdict(t *testing.T) {
	if err := (&s48FenceSampler{}).verdict("pdx"); err == nil {
		t.Fatal("a sampler with no sample proved the fence")
	}
	if err := (&s48FenceSampler{samples: 3}).verdict("pdx"); err == nil {
		t.Fatal("a fence never read ON passed")
	}
	if err := (&s48FenceSampler{samples: 3, fenced: 1}).verdict("pdx"); err != nil {
		t.Fatal(err)
	}
}

func TestS52RequireHealthyPrimaryNote(t *testing.T) {
	mfg := &v1beta1.MysqlFailoverGroup{}
	mfg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{{
		Name: "pdx", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonRotation,
		Message: "keyring escrowed (v3); " + s52RotationWaitMarker,
	}}}
	if err := s52RequireHealthyPrimaryNote(mfg, "pdx"); err == nil {
		t.Fatal("a rotation waiting with the primary down must name the healthy-primary condition")
	}
	mfg.Status.EncryptionAtRest.Sites[0].Message += " (" + s52HealthyPrimaryNote + ")"
	if err := s52RequireHealthyPrimaryNote(mfg, "pdx"); err != nil {
		t.Fatal(err)
	}
	mfg.Status.EncryptionAtRest.Sites[0].Message = "the new master key is escrowed; waiting for MySQL to finish re-wrapping the tablespace keys"
	if err := s52RequireHealthyPrimaryNote(mfg, "pdx"); err != nil {
		t.Fatalf("a rotation past the operator's step is not checked: %v", err)
	}
}
