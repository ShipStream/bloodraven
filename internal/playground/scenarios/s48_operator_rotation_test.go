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
	if err != nil || strings.TrimSpace(string(out)) != "kill -TERM 12" {
		t.Fatalf("script = %q, %v; want only the sidecar (12) killed", out, err)
	}
	if err := os.RemoveAll(filepath.Join(root, "12")); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("bash", "-c", "kill() { echo \"kill $*\"; }; "+script).CombinedOutput(); err == nil {
		t.Fatalf("no sidecar process: script = %q, want an error", out)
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
