package controller

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// idAssignmentScenarios are the groups whose rendering spec.idAssignment
// can change: the sidecar gets fixed IDs with PITR or encryption at rest,
// and encryption at rest has its own launcher steps.
func idAssignmentScenarios() map[string]func() *v1beta1.MysqlFailoverGroup {
	pitrFG := func(storageType v1beta1.BackupStorageType) func() *v1beta1.MysqlFailoverGroup {
		return func() *v1beta1.MysqlFailoverGroup {
			fg := newTestFG()
			storage := v1beta1.BackupStorage{Type: storageType}
			if storageType == v1beta1.BackupStorageS3 {
				storage.S3 = &v1beta1.S3Storage{Bucket: "backups", CredentialsSecretName: "aws-creds"}
			} else {
				storage.PVC = &v1beta1.PVCStorage{ClaimName: "backups"}
			}
			fg.Spec.Backup = &v1beta1.BackupSpec{
				PITR: &v1beta1.PITRSpec{Enabled: true, ProfileName: "p"},
				Profiles: []v1beta1.BackupProfile{{Name: "p", Storage: storage,
					Encryption: &v1beta1.BackupEncryptionSpec{PassphraseSecretKeyRef: v1beta1.PassphraseSecretKeyRef{Name: "k", Key: "k"}}}},
			}
			return fg
		}
	}
	return map[string]func() *v1beta1.MysqlFailoverGroup{
		"plain":      newTestFG,
		"pitr-s3":    pitrFG(v1beta1.BackupStorageS3),
		"pitr-pvc":   pitrFG(v1beta1.BackupStoragePVC),
		"encryption": encTestFG,
	}
}

var (
	renderedSpecHash = regexp.MustCompile(`spec-hash":"[0-9a-f]+"`)
	renderedKeyName  = regexp.MustCompile(`pitr-key-[0-9a-f]+`)
)

// idAssignmentRender reconciles fg and returns, per site, its pod template
// as JSON and its spec hash. Both are computed from a fixed Secret digest
// and PITR key snapshot name: every reconciler draws its own HMAC keys, so
// two renders of the same group differ only there.
func idAssignmentRender(t *testing.T, fg *v1beta1.MysqlFailoverGroup) (templates, hashes map[string]string) {
	t.Helper()
	r, _ := encReconciler(t, scriptedKeyring(nil), fg)
	reconcileOnce(t, r)
	templates, hashes = map[string]string{}, map[string]string{}
	for _, site := range fg.Spec.Sites {
		d := getDeployment(t, r, site.Name)
		b, err := json.Marshal(d.Spec.Template)
		if err != nil {
			t.Fatal(err)
		}
		b = renderedSpecHash.ReplaceAll(b, []byte(`spec-hash":"X"`))
		b = renderedKeyName.ReplaceAll(b, []byte(`pitr-key-X`))
		templates[site.Name] = string(b)
		pitr, err := parsePITRRender(d.Annotations[v1beta1.PITRRenderAnnotation])
		if err != nil {
			t.Fatal(err)
		}
		if pitr.KeySecretName != "" {
			pitr.KeySecretName = "fixed"
		}
		hashes[site.Name] = ComputeSpecHash(fg, site, "fixed", pitr)
	}
	return templates, hashes
}

// TestIDAssignment_OperatorRendersAsBefore pins the no-roll half of the
// contract: an unset spec.idAssignment and an explicit Operator render the
// same pod templates and spec hashes, so neither the upgrade that adds the
// field nor writing its default rolls a site. (Both match the release
// before the field; that was checked against its renders when the field
// was added.)
func TestIDAssignment_OperatorRendersAsBefore(t *testing.T) {
	for name, build := range idAssignmentScenarios() {
		t.Run(name, func(t *testing.T) {
			unsetTemplates, unsetHashes := idAssignmentRender(t, build())
			fg := build()
			fg.Spec.IDAssignment = v1beta1.IDAssignmentOperator
			templates, hashes := idAssignmentRender(t, fg)
			for site := range unsetTemplates {
				if templates[site] != unsetTemplates[site] {
					t.Errorf("%s: idAssignment: Operator renders another pod template than an unset field\n unset:    %s\n Operator: %s", site, unsetTemplates[site], templates[site])
				}
				if hashes[site] != unsetHashes[site] {
					t.Errorf("%s: idAssignment: Operator moves the spec hash (%s -> %s): every site would roll", site, unsetHashes[site], hashes[site])
				}
			}
		})
	}
}

// restrictedV2Violations lists what OpenShift's restricted-v2 SCC rejects
// in a pod the operator renders for a group that sets no IDs itself: any
// uid, gid or fsGroup (the SCC assigns them from the namespace's range),
// privilege, added capabilities, host namespaces, host paths and host
// ports.
func restrictedV2Violations(spec corev1.PodSpec) []string {
	var out []string
	if sc := spec.SecurityContext; sc != nil {
		if sc.RunAsUser != nil {
			out = append(out, fmt.Sprintf("pod runAsUser %d", *sc.RunAsUser))
		}
		if sc.RunAsGroup != nil {
			out = append(out, fmt.Sprintf("pod runAsGroup %d", *sc.RunAsGroup))
		}
		if sc.FSGroup != nil {
			out = append(out, fmt.Sprintf("pod fsGroup %d", *sc.FSGroup))
		}
		if len(sc.SupplementalGroups) > 0 {
			out = append(out, fmt.Sprintf("pod supplementalGroups %v", sc.SupplementalGroups))
		}
	}
	if spec.HostNetwork || spec.HostPID || spec.HostIPC {
		out = append(out, "host namespace")
	}
	for _, v := range spec.Volumes {
		if v.HostPath != nil {
			out = append(out, "hostPath volume "+v.Name)
		}
	}
	containers := append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...)
	for _, c := range containers {
		for _, p := range c.Ports {
			if p.HostPort != 0 {
				out = append(out, fmt.Sprintf("%s: hostPort %d", c.Name, p.HostPort))
			}
		}
		sc := c.SecurityContext
		if sc == nil {
			continue
		}
		if sc.RunAsUser != nil {
			out = append(out, fmt.Sprintf("%s: runAsUser %d", c.Name, *sc.RunAsUser))
		}
		if sc.RunAsGroup != nil {
			out = append(out, fmt.Sprintf("%s: runAsGroup %d", c.Name, *sc.RunAsGroup))
		}
		if sc.Privileged != nil && *sc.Privileged {
			out = append(out, c.Name+": privileged")
		}
		if sc.AllowPrivilegeEscalation != nil && *sc.AllowPrivilegeEscalation {
			out = append(out, c.Name+": allowPrivilegeEscalation")
		}
		if sc.Capabilities != nil && len(sc.Capabilities.Add) > 0 {
			out = append(out, fmt.Sprintf("%s: adds capabilities %v", c.Name, sc.Capabilities.Add))
		}
	}
	return out
}

// TestIDAssignment_PlatformRendering pins the opt-in rendering: no ID in
// any pod, the platform launcher and its volume with encryption at rest,
// and a spec hash that moves only where the pod template does.
func TestIDAssignment_PlatformRendering(t *testing.T) {
	for name, build := range idAssignmentScenarios() {
		t.Run(name, func(t *testing.T) {
			unsetTemplates, unsetHashes := idAssignmentRender(t, build())
			fg := build()
			fg.Spec.IDAssignment = v1beta1.IDAssignmentPlatform
			templates, hashes := idAssignmentRender(t, fg)
			changes := fg.Spec.EncryptionEnabled() || (fg.Spec.Backup != nil && fg.Spec.Backup.PITR != nil)
			r, _ := encReconciler(t, scriptedKeyring(nil), fg)
			reconcileOnce(t, r)
			for _, site := range fg.Spec.Sites {
				pod := getDeployment(t, r, site.Name).Spec.Template.Spec
				if v := restrictedV2Violations(pod); len(v) > 0 {
					t.Errorf("%s: restricted-v2 would reject the pod: %s", site.Name, strings.Join(v, "; "))
				}
				if (templates[site.Name] != unsetTemplates[site.Name]) != changes {
					t.Errorf("%s: pod template changed = %v, want %v", site.Name, templates[site.Name] != unsetTemplates[site.Name], changes)
				}
				// The Deployment is only updated when the hash moves, so it
				// must move exactly when the template does.
				if (hashes[site.Name] != unsetHashes[site.Name]) != changes {
					t.Errorf("%s: spec hash moved = %v, want %v", site.Name, hashes[site.Name] != unsetHashes[site.Name], changes)
				}
				mysql := containerByName(pod.Containers, "mysql")
				runtime := findVolume(pod.Volumes, mysqlRuntimeVolumeName)
				if !fg.Spec.EncryptionEnabled() {
					if runtime != nil {
						t.Errorf("%s: the %s volume is rendered without encryption at rest", site.Name, mysqlRuntimeVolumeName)
					}
					continue
				}
				if runtime == nil || runtime.EmptyDir == nil || runtime.EmptyDir.Medium != corev1.StorageMediumDefault {
					t.Errorf("%s: want a disk-backed emptyDir %s for the launcher, got %+v", site.Name, mysqlRuntimeVolumeName, runtime)
				}
				var mounted bool
				for _, m := range mysql.VolumeMounts {
					mounted = mounted || (m.Name == mysqlRuntimeVolumeName && m.MountPath == mysqlRuntimeMountPath && !m.ReadOnly)
				}
				if !mounted {
					t.Errorf("%s: the mysql container does not mount %s at %s: %+v", site.Name, mysqlRuntimeVolumeName, mysqlRuntimeMountPath, mysql.VolumeMounts)
				}
				if !strings.Contains(strings.Join(mysql.Args, " "), "--plugin-dir=/opt/bloodraven/mysql/lib64/mysql/plugin") {
					t.Errorf("%s: mysqld does not get the launcher's plugin directory: %q", site.Name, mysql.Args)
				}
			}
		})
	}
}

// IDs the user sets still apply with Platform: on a platform that does
// not run every container with one uid, spec.podSecurityContext or
// spec.containerSecurityContext is how the sidecar gets mysqld's.
func TestIDAssignment_PlatformKeepsUserIDs(t *testing.T) {
	fg := encTestFG()
	fg.Spec.IDAssignment = v1beta1.IDAssignmentPlatform
	uid := int64(1000690000)
	fg.Spec.ContainerSecurityContext = &corev1.SecurityContext{RunAsUser: &uid}
	r, _ := encReconciler(t, scriptedKeyring(nil), fg)
	reconcileOnce(t, r)
	sc := sidecarContainer(t, r, "dc1").SecurityContext
	if sc == nil || sc.RunAsUser == nil || *sc.RunAsUser != uid || sc.RunAsGroup != nil {
		t.Fatalf("sidecar security context = %+v, want the user's runAsUser %d and no runAsGroup", sc, uid)
	}
}

func TestSidecarDefaultsMySQLIDs(t *testing.T) {
	for _, tc := range []struct {
		encryption, pitr bool
		mode             v1beta1.IDAssignment
		want             bool
	}{
		{want: false},
		{pitr: true, want: true},
		{encryption: true, want: true},
		{pitr: true, mode: v1beta1.IDAssignmentOperator, want: true},
		{pitr: true, mode: v1beta1.IDAssignmentPlatform, want: false},
		{encryption: true, mode: v1beta1.IDAssignmentPlatform, want: false},
	} {
		fg := newTestFG()
		if tc.encryption {
			fg = encTestFG()
		}
		fg.Spec.IDAssignment = tc.mode
		if got := sidecarDefaultsMySQLIDs(fg, tc.pitr); got != tc.want {
			t.Errorf("encryption=%v pitr=%v idAssignment=%q: got %v, want %v", tc.encryption, tc.pitr, tc.mode, got, tc.want)
		}
	}
}

func TestMergeSecurityContexts_PlatformIDs(t *testing.T) {
	pod, c := mergeSecurityContexts(false, nil, nil)
	if pod.RunAsUser == nil || *pod.RunAsUser != 27 || pod.RunAsGroup == nil || *pod.RunAsGroup != 27 || pod.FSGroup == nil || *pod.FSGroup != 27 {
		t.Fatalf("Operator defaults changed: %+v", pod)
	}
	platformPod, platformC := mergeSecurityContexts(true, nil, nil)
	if platformPod.RunAsUser != nil || platformPod.RunAsGroup != nil || platformPod.FSGroup != nil {
		t.Fatalf("Platform pod security context sets IDs: %+v", platformPod)
	}
	// Everything else stays hardened.
	if platformPod.RunAsNonRoot == nil || !*platformPod.RunAsNonRoot || platformPod.SeccompProfile == nil ||
		platformPod.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("Platform pod security context lost its hardening: %+v", platformPod)
	}
	cj, _ := json.Marshal(c)
	pj, _ := json.Marshal(platformC)
	if string(cj) != string(pj) {
		t.Fatalf("the container security context depends on idAssignment:\n%s\n%s", cj, pj)
	}
	uid, gid := int64(1000700000), int64(1000700000)
	userPod, _ := mergeSecurityContexts(true, &corev1.PodSecurityContext{RunAsUser: &uid, FSGroup: &gid}, nil)
	if userPod.RunAsUser == nil || *userPod.RunAsUser != uid || userPod.FSGroup == nil || *userPod.FSGroup != gid || userPod.RunAsGroup != nil {
		t.Fatalf("Platform dropped IDs the user set: %+v", userPod)
	}
}

func TestBackupJob_PlatformIDs(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	for name, build := range map[string]func() *v1beta1.MysqlFailoverGroup{"plain": fgWithBackup, "encrypted": fgWithEncryptedBackup} {
		t.Run(name, func(t *testing.T) {
			fg := build()
			fg.Spec.IDAssignment = v1beta1.IDAssignmentPlatform
			profile := fg.Spec.Backup.Profiles[0]
			job, err := BuildBackupJob(BackupJobInputs{DumpKeySecretName: testDumpKeySecret, FailoverGroup: fg, Profile: profile,
				Backup: backupCR("platform", fg.Name, profile.Name), SourceSite: "iad", CredsSecretName: "creds", ScriptsConfigMapName: "scripts"})
			if err != nil {
				t.Fatal(err)
			}
			if v := restrictedV2Violations(job.Spec.Template.Spec); len(v) > 0 {
				t.Fatalf("restricted-v2 would reject the backup Job's pod: %s", strings.Join(v, "; "))
			}
		})
	}
}

// The sealed rendering has the platform launcher's volume too.
func TestEncryptionFragments_PlatformIDs(t *testing.T) {
	for _, sealed := range []bool{false, true} {
		fg := encTestFG()
		operator := buildEncryptionFragments(fg, fg.Spec.Sites[0], sealed, "escrow-v1", false)
		fg.Spec.IDAssignment = v1beta1.IDAssignmentPlatform
		platform := buildEncryptionFragments(fg, fg.Spec.Sites[0], sealed, "escrow-v1", false)
		if findVolume(operator.PodVolumes, mysqlRuntimeVolumeName) != nil {
			t.Errorf("sealed=%v: the Operator rendering has the %s volume", sealed, mysqlRuntimeVolumeName)
		}
		if findVolume(platform.PodVolumes, mysqlRuntimeVolumeName) == nil {
			t.Errorf("sealed=%v: the Platform rendering lacks the %s volume", sealed, mysqlRuntimeVolumeName)
		}
		if len(platform.PodVolumes) != len(operator.PodVolumes)+1 || len(platform.MysqlVolumeMounts) != len(operator.MysqlVolumeMounts)+1 {
			t.Errorf("sealed=%v: Platform adds more than the %s volume and its mount", sealed, mysqlRuntimeVolumeName)
		}
	}
}
