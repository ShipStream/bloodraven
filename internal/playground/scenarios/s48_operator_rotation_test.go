package scenarios

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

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

// The injection targets only the unseal roll's pod: another UID than the
// sealed pod, not terminating, mounting the writable keyring (R3-3).
func TestS48IsWritablePod(t *testing.T) {
	pod := func(uid string, keyring corev1.VolumeSource, deleting bool) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid)},
			Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "keyring", VolumeSource: keyring}}}}
		if deleting {
			now := metav1.Now()
			p.DeletionTimestamp = &now
		}
		return p
	}
	writable := corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}
	sealed := corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "mysql-lion-pdx-keyring-v3"}}
	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		{"unseal roll's pod", pod("new", writable, false), true},
		{"the sealed pod the rotation started from", pod("old", writable, false), false},
		{"a pod of the seal roll", pod("seal", sealed, false), false},
		{"terminating", pod("new", writable, true), false},
		{"no keyring volume", &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "x"}}, false},
	} {
		if got := s48IsWritablePod(tc.pod, "old"); got != tc.want {
			t.Errorf("%s: writable = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// The restart counts only on the injected pod itself, with its sidecar
// seen restarting and its mysqld the same container (R3-3).
func TestS48SidecarRestartConfirmed(t *testing.T) {
	pod := func(uid string, mysqlID string, mysqlRestarts, sidecarRestarts int32, ready bool) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid)}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
			{Name: "mysql", ContainerID: mysqlID, RestartCount: mysqlRestarts, Ready: ready},
			{Name: "sidecar", RestartCount: sidecarRestarts, Ready: ready},
		}}}
	}
	before := pod("p", "containerd://a", 0, 1, true)
	for _, tc := range []struct {
		name                     string
		after                    *corev1.Pod
		confirmed, mysqlRestarts bool
	}{
		{"restarted and ready", pod("p", "containerd://a", 0, 2, true), true, false},
		{"restarting, not ready yet", pod("p", "containerd://a", 0, 2, false), false, false},
		{"not restarted yet", pod("p", "containerd://a", 0, 1, true), false, false},
		{"mysqld restarted", pod("p", "containerd://a", 1, 2, true), false, true},
		{"mysql container replaced", pod("p", "containerd://b", 0, 2, true), false, true},
		{"another pod", pod("q", "containerd://a", 0, 2, true), false, false},
	} {
		confirmed, restarted := s48SidecarRestartConfirmed(before, tc.after)
		if confirmed != tc.confirmed || restarted != tc.mysqlRestarts {
			t.Errorf("%s: confirmed=%v mysqldRestarted=%v, want %v %v", tc.name, confirmed, restarted, tc.confirmed, tc.mysqlRestarts)
		}
	}
}

// A key outside the baseline, read once the sidecar restart is seen,
// means the operator's rotation started first (R3-3).
func TestS48NewOwnKeys(t *testing.T) {
	key := func(id int) string { return fmt.Sprintf("INNODBKey-3e11fa47-71ca-11e1-9e33-c80aa9429562-%d", id) }
	baseline := []string{key(1)}
	if got := s48NewOwnKeys(nil, baseline); got != nil {
		t.Fatalf("no keys: %v", got)
	}
	if got := s48NewOwnKeys([]string{key(1)}, baseline); got != nil {
		t.Fatalf("baseline only: %v", got)
	}
	if got := s48NewOwnKeys([]string{key(1), key(2)}, baseline); len(got) != 1 || got[0] != key(2) {
		t.Fatalf("rotation started: %v", got)
	}
}

// s48FakeKeyRows serves KEY_ID rows.
type s48FakeKeyRows struct {
	ids []string
	i   int
}

func (r *s48FakeKeyRows) Next() bool { r.i++; return r.i <= len(r.ids) }
func (r *s48FakeKeyRows) Scan(dest ...any) error {
	*(dest[0].(*string)) = r.ids[r.i-1]
	return nil
}
func (r *s48FakeKeyRows) Err() error { return nil }

// The keys are read one row each, never through a GROUP_CONCAT that
// group_concat_max_len (1024 bytes by default) would cut: a key past that
// length still counts as the rotation's (R4-2).
func TestS48OwnKeysReadEveryRow(t *testing.T) {
	if strings.Contains(strings.ToUpper(s48OwnKeysQuery), "GROUP_CONCAT") {
		t.Fatal("the key query aggregates; a long result is cut silently")
	}
	var ids []string
	total := 0
	for i := 1; total <= 2048; i++ {
		id := fmt.Sprintf("INNODBKey-3e11fa47-71ca-11e1-9e33-c80aa9429562-%d", i)
		ids = append(ids, id)
		total += len(id) + 1
	}
	got, err := s48ScanKeys(&s48FakeKeyRows{ids: ids})
	if err != nil || len(got) != len(ids) {
		t.Fatalf("scanned %d of %d keys (%v)", len(got), len(ids), err)
	}
	last := ids[len(ids)-1]
	if newKeys := s48NewOwnKeys(got, ids[:len(ids)-1]); len(newKeys) != 1 || newKeys[0] != last {
		t.Fatalf("the key past 1024 aggregate bytes was not seen: %v", newKeys)
	}
}

// A fast rotation that moved past Unsealed before its writable pod was
// reached is an outrun round, not a failure (R4-1).
func TestS48RotationPastUnsealed(t *testing.T) {
	mfg := &v1beta1.MysqlFailoverGroup{}
	for _, tc := range []struct {
		phase   v1beta1.SiteKeyringPhase
		reason  v1beta1.KeyringUnsealReason
		version int32
		want    bool
	}{
		{v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonRotation, 3, false},
		{v1beta1.KeyringPhaseEscrowed, v1beta1.UnsealReasonRotation, 4, true},
		{v1beta1.KeyringPhaseSealed, "", 3, false},
		{v1beta1.KeyringPhaseSealed, "", 4, true},
	} {
		mfg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{{
			Name: "pdx", Phase: tc.phase, UnsealReason: tc.reason, KeyringVersion: tc.version,
		}}}
		if got := s48RotationPastUnsealed(mfg, "pdx", 3); got != tc.want {
			t.Errorf("%s/%s v%d: past Unsealed = %v, want %v", tc.phase, tc.reason, tc.version, got, tc.want)
		}
	}
	if s48RotationPastUnsealed(mfg, "sea", 3) {
		t.Error("a site without status is past Unsealed")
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
