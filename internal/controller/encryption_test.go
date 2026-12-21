package controller

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// encTestFG returns the standard two-site fixture with encryption and
// TLS enabled (encryption requires TLS).
func encTestFG() *v1beta1.MysqlFailoverGroup {
	fg := newTestFG()
	fg.Spec.TLS = &v1beta1.TLSSpec{
		SecretName: "mysql-tls",
	}
	fg.Spec.EncryptionAtRest = &v1beta1.EncryptionAtRestSpec{Enabled: true}
	return fg
}

func setSitePhase(fg *v1beta1.MysqlFailoverGroup, site string, phase v1beta1.SiteKeyringPhase, secret string) {
	if fg.Status.EncryptionAtRest == nil {
		fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{}
	}
	st := fg.Status.EncryptionAtRest
	for i := range st.Sites {
		if st.Sites[i].Name == site {
			st.Sites[i].Phase = phase
			st.Sites[i].KeyringSecret = secret
			return
		}
	}
	st.Sites = append(st.Sites, v1beta1.SiteEncryptionStatus{
		Name: site, Phase: phase, KeyringSecret: secret,
	})
}

// --- my.cnf ---------------------------------------------------------

func TestEncryptionMySQLSettings_Disabled(t *testing.T) {
	if got := encryptionMySQLSettings(newTestFG()); got != nil {
		t.Errorf("expected nil settings when encryption is off, got %v", got)
	}
}

func TestEncryptionMySQLSettings_Coverage(t *testing.T) {
	fg := encTestFG()
	got := encryptionMySQLSettings(fg)
	want := map[string]string{
		"default-table-encryption":         "ON",
		"table-encryption-privilege-check": "ON",
		"innodb-redo-log-encrypt":          "ON",
		"innodb-undo-log-encrypt":          "ON",
		"binlog-encryption":                "ON",
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("setting %s = %q, want %q", k, got[k], v)
		}
	}

	off := false
	fg.Spec.EncryptionAtRest.Coverage = &v1beta1.EncryptionCoverageSpec{RedoLog: &off}
	got = encryptionMySQLSettings(fg)
	if got["innodb-redo-log-encrypt"] != "OFF" {
		t.Errorf("redo log = %q, want OFF", got["innodb-redo-log-encrypt"])
	}
	if got["binlog-encryption"] != "ON" {
		t.Errorf("unset coverage should stay ON, got %q", got["binlog-encryption"])
	}
}

// TestEncryptionSettingsOverrideUserConf is the security-relevant one:
// the whole claim rests on these settings being what the spec asked for,
// so a spec.mysqlConf entry naming the same key must not win.
func TestEncryptionSettingsOverrideUserConf(t *testing.T) {
	fg := encTestFG()
	fg.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{
		"innodb_redo_log_encrypt":  "OFF",
		"binlog-encryption":        "OFF",
		"default_table_encryption": "OFF",
	}
	cnf := generateMyCnf(fg, pitrEnabled(fg), fg.Spec.Sites[0])
	for _, want := range []string{
		"innodb-redo-log-encrypt=ON",
		"binlog-encryption=ON",
		"default-table-encryption=ON",
	} {
		if !strings.Contains(cnf, want) {
			t.Errorf("generated my.cnf must contain %q despite a user override:\n%s", want, cnf)
		}
	}
}

// TestEncryptionSettingsResistPrefixedAndInjectedOverrides covers the
// spellings an exact-key override misses: MySQL option prefixes, which
// sort after the owned key and win as the last occurrence, and a line
// break in a value, which would write a directive of its own.
func TestEncryptionSettingsResistPrefixedAndInjectedOverrides(t *testing.T) {
	fg := encTestFG()
	fg.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{
		"loose_innodb_redo_log_encrypt":        "OFF",
		"skip-binlog-encryption":               "",
		"disable-default-table-encryption":     "",
		"max_connections":                      "777\ninnodb-undo-log-encrypt=OFF",
		"x\n[mysqld]\ninnodb-undo-log-encrypt": "OFF",
	}
	fg.Spec.Sites[0].MysqlConf = map[string]v1beta1.MysqlConfValue{"loose-skip-binlog-encryption": ""}
	cnf := generateMyCnf(fg, pitrEnabled(fg), fg.Spec.Sites[0])
	for _, forbidden := range []string{
		"loose-innodb-redo-log-encrypt", "skip-binlog-encryption", "disable-default-table-encryption",
		"innodb-undo-log-encrypt=OFF", "max-connections=777",
	} {
		if strings.Contains(cnf, forbidden) {
			t.Errorf("generated my.cnf must not contain %q:\n%s", forbidden, cnf)
		}
	}
	if strings.Count(cnf, "[mysqld]") != 1 {
		t.Errorf("generated my.cnf must have exactly one section header:\n%s", cnf)
	}
	if got := unsafeMySQLConfKeys(fg, fg.Spec.Sites[0]); len(got) != 2 {
		t.Errorf("unsafeMySQLConfKeys = %v, want the two line-break entries", got)
	}
	wantShadowed := []string{
		`"disable-default-table-encryption"`, `"loose-innodb-redo-log-encrypt"`,
		`"loose-skip-binlog-encryption"`, `"skip-binlog-encryption"`,
	}
	if got := shadowedMySQLConfKeys(fg, fg.Spec.Sites[0]); !slices.Equal(got, wantShadowed) {
		t.Errorf("shadowedMySQLConfKeys = %v, want %v", got, wantShadowed)
	}
}

// plugin-load-add appends rather than replaces, so the loose- spelling a
// group uses to load extra plugins must survive next to mysql_clone.so.
func TestGenerateMyCnf_KeepsLoosePluginLoadAdd(t *testing.T) {
	fg := encTestFG()
	fg.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{"loose_plugin_load_add": "auth_socket.so"}
	cnf := generateMyCnf(fg, pitrEnabled(fg), fg.Spec.Sites[0])
	for _, want := range []string{"loose-plugin-load-add=auth_socket.so\n", "plugin-load-add=mysql_clone.so\n"} {
		if !strings.Contains(cnf, want) {
			t.Errorf("generated my.cnf must contain %q:\n%s", want, cnf)
		}
	}
	if got := shadowedMySQLConfKeys(fg, fg.Spec.Sites[0]); len(got) != 0 {
		t.Errorf("shadowedMySQLConfKeys = %v, want none", got)
	}
}

func TestShadowsOwnedSetting(t *testing.T) {
	owned := map[string]string{"log-bin": "x", "skip-replica-start": "ON", "gtid-mode": "ON", "plugin-load-add": "mysql_clone.so"}
	for key, want := range map[string]bool{
		"log-bin":                         false,
		"skip-log-bin":                    true,
		"disable-log-bin":                 true,
		"loose-skip-log-bin":              true,
		"loose-gtid-mode":                 true,
		"skip-replica-start":              false,
		"skip-skip-replica-start":         true,
		"log-bin-trust-function-creators": false,
		"loose-log-bin-index":             false,
		"max-connections":                 false,
		"loose-plugin-load-add":           false,
		"skip-plugin-load-add":            true,
	} {
		if got := shadowsOwnedSetting(key, owned); got != want {
			t.Errorf("shadowsOwnedSetting(%q) = %v, want %v", key, got, want)
		}
	}
}

func TestGenerateMyCnf_NoEncryptionKeysWhenDisabled(t *testing.T) {
	cnf := generateMyCnf(newTestFG(), pitrEnabled(newTestFG()), newTestFG().Spec.Sites[0])
	for _, forbidden := range []string{"default-table-encryption", "binlog-encryption", "innodb-redo-log-encrypt"} {
		if strings.Contains(cnf, forbidden) {
			t.Errorf("my.cnf must not mention %q when encryption is disabled:\n%s", forbidden, cnf)
		}
	}
}

// --- component files ------------------------------------------------

func TestKeyringManifestIsValidJSON(t *testing.T) {
	var m map[string]any
	if err := json.Unmarshal([]byte(keyringManifestJSON()), &m); err != nil {
		t.Fatalf("manifest is not valid JSON: %v", err)
	}
	if m["components"] != "file://component_keyring_file" {
		t.Errorf("components = %v", m["components"])
	}
	if _, ok := m["read_local_manifest"]; ok {
		t.Error("global manifest must not set read_local_manifest; keep global-only loading simple")
	}
	var local map[string]any
	if err := json.Unmarshal([]byte(keyringLocalManifestJSON()), &local); err != nil {
		t.Fatalf("local manifest is not valid JSON: %v", err)
	}
	if local["components"] != "file://component_keyring_file" {
		t.Errorf("local components = %v", local["components"])
	}
	if _, ok := local["read_local_manifest"]; ok {
		t.Error("local manifest must not carry read_local_manifest (global-only field)")
	}
}

func TestConfigInitScriptPlantsLocalManifestWhenEncryptionOn(t *testing.T) {
	fg := encTestFG()
	script := configInitScript(fg, 101)
	if !strings.Contains(script, "/var/lib/mysql/mysqld.my") {
		t.Fatalf("encrypted config init must plant a local manifest:\n%s", script)
	}
	if !strings.Contains(script, "component_keyring_file") {
		t.Fatalf("local manifest snippet missing component URN:\n%s", script)
	}
	mounts := configInitVolumeMounts(fg)
	if findMount(mounts, "/var/lib/mysql") == nil {
		t.Fatal("encrypted config init must mount the datadir")
	}

	plain := configInitScript(newTestFG(), 101)
	if strings.Contains(plain, "mysqld.my") {
		t.Fatalf("unencrypted config init must not plant a keyring manifest:\n%s", plain)
	}
	if findMount(configInitVolumeMounts(newTestFG()), "/var/lib/mysql") != nil {
		t.Fatal("unencrypted config init must not mount the datadir")
	}
}

func TestKeyringComponentConfig(t *testing.T) {
	// component_keyring_file refuses to initialize unless BOTH keys are
	// present, and InnoDB then aborts startup. Assert on the decoded
	// shape rather than a string so a formatting change cannot silently
	// drop one.
	for _, readOnly := range []bool{true, false} {
		var m map[string]any
		raw := keyringComponentConfigJSON("/run/mysql-keyring/keyring", readOnly)
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatalf("component config is not valid JSON: %v\n%s", err, raw)
		}
		if m["path"] != "/run/mysql-keyring/keyring" {
			t.Errorf("path = %v", m["path"])
		}
		if m["read_only"] != readOnly {
			t.Errorf("read_only = %v, want %v", m["read_only"], readOnly)
		}
	}
}

func TestKeyringConfigMapData(t *testing.T) {
	if got := keyringConfigMapData(newTestFG(), false); got != nil {
		t.Errorf("expected no keyring keys when encryption is disabled, got %v", got)
	}
	sealed := keyringConfigMapData(encTestFG(), true)
	if !strings.Contains(sealed[keyringComponentKey], `"read_only": true`) {
		t.Errorf("sealed config should be read-only:\n%s", sealed[keyringComponentKey])
	}
	unsealed := keyringConfigMapData(encTestFG(), false)
	if !strings.Contains(unsealed[keyringComponentKey], `"read_only": false`) {
		t.Errorf("unsealed config should be writable:\n%s", unsealed[keyringComponentKey])
	}
}

func TestKeyringInitScript(t *testing.T) {
	// Fresh bootstrap needs a valid empty component_keyring_file
	// document. A zero-length file disables the component and makes
	// startup encryption abort with "Check keyring fail".
	//
	// The keyring DIRECTORY has to be writable by mysqld's uid, not just
	// the file: component_keyring_file stores a new key by creating a temp
	// file alongside the keyring and renaming over it. Preparing only the
	// file leaves a root-owned directory and MySQL fails --initialize with
	// an opaque "InnoDB Database creation was aborted with error Generic
	// error" (verified against mysql:9.7). Directory chmod/chown must run
	// only as root — a memory-backed emptyDir is already root-owned 0777,
	// and doing it unconditionally trips set -e in a non-root init container.
	cases := []struct {
		name     string
		seeded   bool
		want     []string
		prohibit []string
	}{
		{
			name:   "fresh bootstrap",
			seeded: false,
			want: []string{
				`{"version":"1.0","elements":[]}`,
				`chmod 700 "$data_dir"`,
				`chown 999:999 "$data_dir"`,
			},
			prohibit: []string{
				keyringSeedMountPath,
				"/run/mysql-keyring", // paths must be positional args
			},
		},
		{
			name:   "seeded unseal",
			seeded: true,
			want: []string{
				`cp "$seed_file" "$data_file"`,
				"chmod 600",
				`id -u`,
				"chown 999:999",
			},
			prohibit: []string{
				"/run/mysql-keyring",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := keyringInitScript(tc.seeded)
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					t.Errorf("missing %q:\n%s", want, got)
				}
			}
			for _, bad := range tc.prohibit {
				if strings.Contains(got, bad) {
					t.Errorf("must not contain %q:\n%s", bad, got)
				}
			}
		})
	}

	fresh := keyringInitScript(false)
	rootOnly := fresh[strings.Index(fresh, `if [ "$(id -u)" = "0" ]`):]
	for _, mustBeGuarded := range []string{
		`chown 999:999 "$data_dir"`,
		`chmod 700 "$data_dir"`,
	} {
		if !strings.Contains(rootOnly, mustBeGuarded) {
			t.Errorf("%q must be inside the root-only branch:\n%s", mustBeGuarded, fresh)
		}
	}
}

// --- pod fragments --------------------------------------------------

func findVolume(vols []corev1.Volume, name string) *corev1.Volume {
	for i := range vols {
		if vols[i].Name == name {
			return &vols[i]
		}
	}
	return nil
}

func findMount(mounts []corev1.VolumeMount, mountPath string) *corev1.VolumeMount {
	for i := range mounts {
		if mounts[i].MountPath == mountPath {
			return &mounts[i]
		}
	}
	return nil
}

func TestBuildEncryptionFragments_Disabled(t *testing.T) {
	frags := buildEncryptionFragments(newTestFG(), newTestFG().Spec.Sites[0], false, "", false)
	if len(frags.PodVolumes) != 0 || len(frags.MysqlVolumeMounts) != 0 ||
		len(frags.InitContainers) != 0 || len(frags.SidecarEnv) != 0 {
		t.Errorf("expected empty fragments when encryption is off: %+v", frags)
	}
}

func TestBuildEncryptionFragments_Sealed(t *testing.T) {
	fg := encTestFG()
	frags := buildEncryptionFragments(fg, fg.Spec.Sites[0], true, "mysql-lion-dc1-keyring-v2", false)

	vol := findVolume(frags.PodVolumes, keyringVolumeName)
	if vol == nil {
		t.Fatal("keyring volume missing")
	}
	if vol.Secret == nil {
		t.Fatal("sealed keyring must be a Secret projection, not an emptyDir — " +
			"a memory emptyDir would let mysqld write keys nobody escrowed")
	}
	if vol.Secret.SecretName != "mysql-lion-dc1-keyring-v2" {
		t.Errorf("sealed against %q", vol.Secret.SecretName)
	}
	if vol.Secret.DefaultMode == nil || *vol.Secret.DefaultMode != keyringSecretMode {
		t.Errorf("keyring mode = %v, want %o (mysqld's uid must be able to read it)", vol.Secret.DefaultMode, keyringSecretMode)
	}

	// A sealed site has no writable keyring, so it needs neither the
	// seeding init container nor an escrow credential.
	if len(frags.InitContainers) != 0 {
		t.Errorf("sealed site should not need a keyring-init container: %+v", frags.InitContainers)
	}
	if findVolume(frags.PodVolumes, keyringTokenVolumeName) != nil {
		t.Error("a sealed site must not carry an escrow token — there is nothing for it to escrow")
	}
	for _, e := range frags.SidecarEnv {
		if e.Name == "BLOODRAVEN_KEYRING_ESCROW" {
			t.Error("escrow must not be armed on a sealed site")
		}
	}

	mount := findMount(frags.MysqlVolumeMounts, fg.Spec.EffectiveKeyring().DataFileDir)
	if mount == nil || !mount.ReadOnly {
		t.Errorf("sealed keyring mount must be read-only: %+v", mount)
	}
}

func TestBuildEncryptionFragments_UnsealedFresh(t *testing.T) {
	t.Setenv("BLOODRAVEN_DEFAULT_ESCROW_URL", "")
	fg := encTestFG()
	frags := buildEncryptionFragments(fg, fg.Spec.Sites[0], false, "", false)

	vol := findVolume(frags.PodVolumes, keyringVolumeName)
	if vol == nil || vol.EmptyDir == nil {
		t.Fatalf("unsealed keyring must be an emptyDir: %+v", vol)
	}
	if vol.EmptyDir.Medium != corev1.StorageMediumMemory {
		t.Error("keyring emptyDir must be memory-backed — the whole point is that " +
			"key material never reaches a node disk")
	}
	if vol.EmptyDir.SizeLimit == nil {
		t.Error("memory-backed keyring volume must be size-limited")
	}

	if len(frags.InitContainers) != 1 || frags.InitContainers[0].Name != "keyring-init" {
		t.Fatalf("expected one keyring-init container: %+v", frags.InitContainers)
	}
	if findVolume(frags.PodVolumes, keyringSeedVolumeName) != nil {
		t.Error("a fresh bootstrap has nothing to seed from")
	}
	if tok := findVolume(frags.PodVolumes, keyringTokenVolumeName); tok == nil || tok.Secret == nil {
		t.Fatal("unsealed site needs the escrow token mounted")
	}

	env := map[string]string{}
	for _, e := range frags.SidecarEnv {
		env[e.Name] = e.Value
	}
	if env["BLOODRAVEN_KEYRING_ESCROW"] != "1" {
		t.Error("escrow must be armed on an unsealed site")
	}
	if env["BLOODRAVEN_KEYRING_FILE"] != "/run/mysql-keyring/keyring" {
		t.Errorf("keyring file env = %q", env["BLOODRAVEN_KEYRING_FILE"])
	}
	if env["BLOODRAVEN_KEYRING_ESCROW_URL"] != "https://bloodraven.shared-lion.svc.cluster.local:8443/keyring/escrow" {
		t.Errorf("escrow URL = %q", env["BLOODRAVEN_KEYRING_ESCROW_URL"])
	}
	if env["BLOODRAVEN_KEYRING_ESCROW_CA_FILE"] != "/etc/mysql/tls/ca.crt" {
		t.Errorf("escrow CA file = %q", env["BLOODRAVEN_KEYRING_ESCROW_CA_FILE"])
	}
	if _, ok := env["BLOODRAVEN_KEYRING_ROTATE"]; ok {
		t.Error("rotation must not be requested unless asked for")
	}
}

func TestBuildEncryptionFragments_DoesNotInterpolateKeyringPathIntoShell(t *testing.T) {
	fg := encTestFG()
	fg.Spec.EncryptionAtRest.Keyring = &v1beta1.KeyringSpec{DataFileDir: `/run/$(touch injected)`}
	frags := buildEncryptionFragments(fg, fg.Spec.Sites[0], false, "", false)
	init := frags.InitContainers[0]
	if strings.Contains(init.Args[0], "touch injected") {
		t.Fatalf("untrusted path was interpolated into shell script:\n%s", init.Args[0])
	}
	if init.Args[2] != `/run/$(touch injected)/keyring` {
		t.Fatalf("data path argument = %q", init.Args[2])
	}
}

func TestBuildEncryptionFragments_UnsealedSeeded(t *testing.T) {
	fg := encTestFG()
	frags := buildEncryptionFragments(fg, fg.Spec.Sites[0], false, "mysql-lion-dc1-keyring-v4", true)

	seed := findVolume(frags.PodVolumes, keyringSeedVolumeName)
	if seed == nil || seed.Secret == nil || seed.Secret.SecretName != "mysql-lion-dc1-keyring-v4" {
		t.Fatalf("unseal from an existing version must mount the seed: %+v", seed)
	}
	if len(frags.InitContainers) != 1 {
		t.Fatalf("expected keyring-init container: %+v", frags.InitContainers)
	}
	if m := findMount(frags.InitContainers[0].VolumeMounts, keyringSeedMountPath); m == nil {
		t.Error("keyring-init must mount the seed so it can copy the previous keyring in")
	}

	// The operator rotates a replica itself (issue #393): a rotation
	// unseal no longer asks the sidecar to.
	for _, e := range frags.SidecarEnv {
		if e.Name == "BLOODRAVEN_KEYRING_ROTATE" {
			t.Errorf("rotation unseal renders %s=%q; the sidecar must not be asked to rotate", e.Name, e.Value)
		}
	}
}

func TestBuildEncryptionFragments_ComponentFilePaths(t *testing.T) {
	fg := encTestFG()
	fg.Spec.EncryptionAtRest.Keyring = &v1beta1.KeyringSpec{
		MysqldDir: "/opt/mysql/bin",
		PluginDir: "/opt/mysql/lib/plugin",
	}
	frags := buildEncryptionFragments(fg, fg.Spec.Sites[0], true, "s", false)

	// Component sources for the launcher.
	src := findMount(frags.MysqlVolumeMounts, keyringComponentSrcMount)
	if src == nil {
		t.Fatal("component sources must be mounted for the launcher to copy")
	}
	if src.Name != "config" {
		t.Errorf("component sources should come from the per-site ConfigMap volume, got %q", src.Name)
	}
	cmd, args := mysqlLauncher(fg, []string{"--server-id=1"})
	if len(cmd) != 3 || cmd[0] != "/bin/bash" || cmd[1] != "-ec" {
		t.Fatalf("launcher command = %v, want bash -ec <script>", cmd)
	}
	script := cmd[2]
	for _, want := range []string{
		keyringComponentSrcMount,
		keyringManifestKey,
		keyringComponentKey,
		"/opt/mysql/bin/mysqld",
		mysqlRuntimeBinDir + "/mysqld",
		mysqlRuntimeBinDir + "/mysqld.my",
		"export PATH=",
		"/opt/mysql/lib/plugin/component_keyring_file.cnf",
		"/opt/bloodraven/mysql/lib/plugin",
		"/opt/bloodraven/mysql/share",
		mysqlImageEntrypoints[0],
		`exec "$entrypoint" "$0" "$@"`,
	} {
		if !strings.Contains(script, want) {
			t.Errorf("launcher script missing %q:\n%s", want, script)
		}
	}
	if len(args) < 4 || args[0] != "mysqld" || args[1] != "--basedir=/opt/mysql" ||
		args[2] != "--plugin-dir=/opt/mysql/lib/plugin" || args[3] != "--server-id=1" {
		t.Errorf("launcher args = %v, want mysqld with source-image paths before --server-id=1", args)
	}
}

func TestKeyringDigestStable(t *testing.T) {
	a := keyringDigest([]byte("abc"))
	if !strings.HasPrefix(a, "sha256:") {
		t.Errorf("digest = %q, want sha256: prefix", a)
	}
	if a != keyringDigest([]byte("abc")) {
		t.Error("digest must be deterministic")
	}
	if a == keyringDigest([]byte("abd")) {
		t.Error("digest must change with content")
	}
}

// --- spec hash ------------------------------------------------------

func TestComputeSpecHash_SealTransitionRollsPod(t *testing.T) {
	// Sealing changes the keyring volume from a memory emptyDir to a
	// Secret projection and flips read_only in the component config.
	// If the hash did not move, the ordered-update path would never roll
	// the pod and the site would sit "sealed" in status while still
	// running a writable keyring.
	base := encTestFG()
	setSitePhase(base, "dc1", v1beta1.KeyringPhaseUnsealed, "")
	unsealed := ComputeSpecHash(base, base.Spec.Sites[0], "", testPITRRender(base))

	sealed := encTestFG()
	setSitePhase(sealed, "dc1", v1beta1.KeyringPhaseSealed, "mysql-lion-dc1-keyring-v1")
	sealedHash := ComputeSpecHash(sealed, sealed.Spec.Sites[0], "", testPITRRender(sealed))

	if unsealed == sealedHash {
		t.Fatal("spec hash must change when a site is sealed")
	}

	// A new escrow version (rotation) must also roll the pod, otherwise
	// the pod keeps projecting the old Secret.
	v2 := encTestFG()
	setSitePhase(v2, "dc1", v1beta1.KeyringPhaseSealed, "mysql-lion-dc1-keyring-v2")
	if ComputeSpecHash(v2, v2.Spec.Sites[0], "", testPITRRender(v2)) == sealedHash {
		t.Fatal("spec hash must change when the escrow version changes")
	}
}

func TestComputeSpecHash_UnchangedWhenEncryptionDisabled(t *testing.T) {
	// Existing unencrypted clusters must not roll just because the
	// operator learned about encryption.
	a := ComputeSpecHash(newTestFG(), newTestFG().Spec.Sites[0], "", testPITRRender(newTestFG()))
	b := ComputeSpecHash(newTestFG(), newTestFG().Spec.Sites[0], "", testPITRRender(newTestFG()))
	if a != b {
		t.Fatal("hash must be stable")
	}
	if strings.Contains(a, "encryption") {
		t.Fatal("sanity: hash is a hex digest")
	}
}

func TestComputeSpecHash_EscrowURLChangeRollsEncryptedPods(t *testing.T) {
	fg := encTestFG()
	t.Setenv("BLOODRAVEN_DEFAULT_ESCROW_URL", "https://old.example/keyring/escrow")
	oldHash := ComputeSpecHash(fg, fg.Spec.Sites[0], "", testPITRRender(fg))
	t.Setenv("BLOODRAVEN_DEFAULT_ESCROW_URL", "https://new.example/keyring/escrow")
	if newHash := ComputeSpecHash(fg, fg.Spec.Sites[0], "", testPITRRender(fg)); newHash == oldHash {
		t.Fatal("changing the escrow endpoint must roll encrypted sidecars")
	}
}
