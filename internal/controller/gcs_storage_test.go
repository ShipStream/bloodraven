package controller

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

// gcsProfile is a GCS profile: Workload Identity through serviceAccount
// when secret is empty, else a service account key.
func gcsProfile(name, serviceAccount, secret string) v1beta1.BackupProfile {
	return v1beta1.BackupProfile{
		Name: name,
		Storage: v1beta1.BackupStorage{
			Type: v1beta1.BackupStorageGCS,
			GCS: &v1beta1.GCSStorage{
				Bucket: "lion-backups", Prefix: "/prod/", ServiceAccountName: serviceAccount, CredentialsSecretName: secret,
			},
		},
	}
}

func fgWithGCSProfile(p v1beta1.BackupProfile) *v1beta1.MysqlFailoverGroup {
	fg := fgWithBackup()
	fg.Spec.Backup.Profiles = append(fg.Spec.Backup.Profiles, p)
	return fg
}

func gcsBackupJob(t *testing.T, fg *v1beta1.MysqlFailoverGroup, profile v1beta1.BackupProfile, dumpKey string) *batchv1.Job {
	t.Helper()
	mb := &v1beta1.MysqlBackup{
		ObjectMeta: metav1.ObjectMeta{Name: "lion-gcs-1", Namespace: "ns", UID: "uid-gcs-1"},
		Spec:       v1beta1.MysqlBackupSpec{FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "lion"}, ProfileName: profile.Name},
	}
	job, err := BuildBackupJob(BackupJobInputs{
		DumpKeySecretName: dumpKey, FailoverGroup: fg, Profile: profile, Backup: mb, SourceSite: "pdx",
		CredsSecretName: "creds", ScriptsConfigMapName: "scripts",
	})
	if err != nil {
		t.Fatalf("BuildBackupJob: %v", err)
	}
	return job
}

func containerNamed(spec corev1.PodSpec, name string) *corev1.Container {
	for i := range spec.InitContainers {
		if spec.InitContainers[i].Name == name {
			return &spec.InitContainers[i]
		}
	}
	for i := range spec.Containers {
		if spec.Containers[i].Name == name {
			return &spec.Containers[i]
		}
	}
	return nil
}

// A plaintext GCS profile runs the staged layout: mysqlsh dumps to the
// staging volume and the operator image uploads without encryption, as
// "backup-upload", so the Job is not taken for an encrypted one.
func TestBuildBackupJob_GCSWorkloadIdentity(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	p := gcsProfile("nightly-gcs", "mysql-backup", "")
	fg := fgWithGCSProfile(p)
	job := gcsBackupJob(t, fg, p, "")
	spec := job.Spec.Template.Spec

	if spec.ServiceAccountName != "mysql-backup" {
		t.Errorf("ServiceAccountName = %q, want the profile's Workload Identity ServiceAccount", spec.ServiceAccountName)
	}
	if spec.AutomountServiceAccountToken == nil || *spec.AutomountServiceAccountToken {
		t.Error("the Job must still not mount the ServiceAccount token")
	}
	dump := containerNamed(spec, backupDumpInitContainerName)
	if dump == nil {
		t.Fatal("no mysqlsh-dump init container: the GCS Job is not staged")
	}
	if env := envMap(dump.Env); env["BLOODRAVEN_STORAGE_TYPE"] != "PVC" || !strings.HasPrefix(env["BLOODRAVEN_OUTPUT_URL"], backupStagingMountPath+"/") {
		t.Errorf("mysqlsh must dump to staging: %v", env)
	}
	upload := containerNamed(spec, backupUploadContainerName)
	if upload == nil {
		t.Fatalf("no %s container", backupUploadContainerName)
	}
	env := envMap(upload.Env)
	for k, want := range map[string]string{
		"BLOODRAVEN_STORAGE_TYPE":     "GCS",
		"BLOODRAVEN_GCS_BUCKET":       "lion-backups",
		"BLOODRAVEN_OUTPUT_URL":       "prod/ns_ns/lion-gcs-1",
		"BLOODRAVEN_UPLOAD_PLAINTEXT": "1",
	} {
		if env[k] != want {
			t.Errorf("uploader %s = %q, want %q", k, env[k], want)
		}
	}
	for _, k := range []string{"BLOODRAVEN_BACKUP_PASSPHRASE_FILE", "BLOODRAVEN_ENCRYPTION_ALGORITHM", "BLOODRAVEN_GCS_CREDS_DIR"} {
		if _, ok := env[k]; ok {
			t.Errorf("plaintext Workload Identity uploader sets %s", k)
		}
	}
	if encrypted, _ := backupJobEncryptionChoice(job); encrypted {
		t.Error("a plaintext GCS Job reads as encrypted")
	}
	if findVolume(spec.Volumes, gcsCredsVolumeName) != nil {
		t.Error("a Workload Identity profile mounts a credentials Secret")
	}

	storage, err := artifactStorageFromJob(job)
	if err != nil {
		t.Fatal(err)
	}
	if storage.Type != v1beta1.BackupStorageGCS || storage.Location != "gs://lion-backups/prod/ns_ns/lion-gcs-1/" || storage.Bucket != "lion-backups" {
		t.Errorf("recorded storage %+v", storage)
	}
	if problem := artifactIdentityProblem(&v1beta1.MysqlBackup{ObjectMeta: metav1.ObjectMeta{Name: "lion-gcs-1"}}, storage, job); problem != "" {
		t.Errorf("artifactIdentityProblem = %q", problem)
	}
}

func TestBuildBackupJob_GCSServiceAccountKeyEncrypted(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	p := gcsProfile("nightly-gcs", "", "gcs-key")
	p.Encryption = &v1beta1.BackupEncryptionSpec{PassphraseSecretKeyRef: v1beta1.PassphraseSecretKeyRef{Name: "backup-passphrase"}}
	fg := fgWithGCSProfile(p)
	job := gcsBackupJob(t, fg, p, testDumpKeySecret)
	spec := job.Spec.Template.Spec

	if spec.ServiceAccountName != "" {
		t.Errorf("a key-authenticated Job runs as %q", spec.ServiceAccountName)
	}
	upload := containerNamed(spec, backupEncryptUploadContainerName)
	if upload == nil {
		t.Fatal("an encrypted GCS profile has no encrypt-upload container")
	}
	env := envMap(upload.Env)
	if env["BLOODRAVEN_GCS_CREDS_DIR"] != backupGCSCredsMountPath || env["BLOODRAVEN_BACKUP_PASSPHRASE_FILE"] == "" {
		t.Errorf("uploader env %v", env)
	}
	if _, ok := env["BLOODRAVEN_UPLOAD_PLAINTEXT"]; ok {
		t.Error("an encrypted upload is marked plaintext")
	}
	v := findVolume(spec.Volumes, gcsCredsVolumeName)
	if v == nil || v.Secret.SecretName != "gcs-key" || len(v.Secret.Items) != 1 || v.Secret.Items[0].Key != "credentials.json" {
		t.Fatalf("credentials volume %+v", v)
	}
	for _, name := range []string{backupStampInitContainerName, backupEncryptUploadContainerName} {
		if findMount(containerNamed(spec, name).VolumeMounts, backupGCSCredsMountPath) == nil {
			t.Errorf("%s does not mount the GCS key", name)
		}
	}
	if findMount(containerNamed(spec, backupDumpInitContainerName).VolumeMounts, backupGCSCredsMountPath) != nil {
		t.Error("the mysqlsh dump container mounts the GCS key")
	}
}

func recordedGCSSeed(profile string) *v1beta1.MysqlBackup {
	seed := succeededSeedBackup()
	seed.Spec.ProfileName = profile
	seed.Status.ArtifactStorage = &v1beta1.BackupArtifactStorage{
		Type: v1beta1.BackupStorageGCS, Location: "gs://recorded-bucket/recorded/seed/",
		Bucket: "recorded-bucket", EndpointURL: "https://storage-psc.p.googleapis.com",
	}
	return seed
}

// requireGCSDownload checks a restore or verification pod reads a GCS dump
// through the decrypt-download step, at the recorded destination, with the
// profile's identity, and that mysqlsh loads from staging.
func requireGCSDownload(t *testing.T, what string, spec corev1.PodSpec, wantPlaintext bool) {
	t.Helper()
	dl := containerNamed(spec, "decrypt-download")
	if dl == nil {
		t.Fatalf("%s: no download step for a GCS dump", what)
	}
	env := envMap(dl.Env)
	for k, want := range map[string]string{
		"BLOODRAVEN_STORAGE_TYPE":     "GCS",
		"BLOODRAVEN_SOURCE_PREFIX":    "recorded/seed",
		"BLOODRAVEN_GCS_BUCKET":       "recorded-bucket",
		"BLOODRAVEN_GCS_ENDPOINT_URL": "https://storage-psc.p.googleapis.com",
	} {
		if env[k] != want {
			t.Errorf("%s: download %s = %q, want %q", what, k, env[k], want)
		}
	}
	if _, plaintext := env["BLOODRAVEN_UPLOAD_PLAINTEXT"]; plaintext != wantPlaintext {
		t.Errorf("%s: plaintext download = %v, want %v", what, plaintext, wantPlaintext)
	}
	if spec.ServiceAccountName != "mysql-backup" {
		t.Errorf("%s: pod runs as %q, want the profile's ServiceAccount", what, spec.ServiceAccountName)
	}
	main := containerNamed(spec, backupJobContainerName)
	if got := envMap(main.Env)["BLOODRAVEN_INPUT_URL"]; got != "/restore-decrypted" {
		t.Errorf("%s: mysqlsh loads from %q, want the staging directory", what, got)
	}
}

func TestRestoreJob_GCSBackupRef(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	fg := fgInitFromMysqlBackup()
	fg.Spec.Backup.Profiles = append(fg.Spec.Backup.Profiles, gcsProfile("nightly-gcs", "mysql-backup", ""))
	seed := recordedGCSSeed("nightly-gcs")
	r, _ := newReconciler(fg, seed)
	job, err := r.buildRestoreJob(context.Background(), fg, fg.Spec.Sites[0].Name, "creds")
	if err != nil {
		t.Fatal(err)
	}
	requireGCSDownload(t, "restore", job.Spec.Template.Spec, true)

	// A profile that now stores elsewhere no longer supplies the identity.
	fg.Spec.Backup.Profiles[len(fg.Spec.Backup.Profiles)-1] = v1beta1.BackupProfile{Name: "nightly-gcs", Storage: fg.Spec.Backup.Profiles[0].Storage}
	r, _ = newReconciler(fg, seed)
	if _, err := r.buildRestoreJob(context.Background(), fg, fg.Spec.Sites[0].Name, "creds"); err == nil || !strings.Contains(err.Error(), "GCS") {
		t.Fatalf("restore with the profile moved off GCS = %v, want a refusal", err)
	}
}

func TestVerificationJob_GCS(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	p := gcsProfile("nightly-gcs", "mysql-backup", "")
	fg := verifyFG()
	fg.Spec.Backup.Profiles = append(fg.Spec.Backup.Profiles, p)
	seed := recordedGCSSeed("nightly-gcs")
	job, err := buildVerificationJob(verificationJobInputs{FailoverGroup: fg, Profile: p, Backup: seed,
		Verification: verifyCR("verify", fg.Name, "nightly-gcs"), CredsSecretName: "creds", ScriptsConfigMapName: "scripts"})
	if err != nil {
		t.Fatal(err)
	}
	requireGCSDownload(t, "verification", job.Spec.Template.Spec, true)
	if !verificationJobReadsBackup(job, verificationBackupSnapshot(seed)) {
		t.Error("verificationJobReadsBackup does not recognize the GCS Job as reading the backup")
	}
}

func TestCleanupJob_GCS(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	p := gcsProfile("nightly-gcs", "", "gcs-key")
	fg := fgWithGCSProfile(p)
	seed := recordedGCSSeed("nightly-gcs")
	job, err := buildCleanupJob(cleanupJobInputs{FailoverGroup: fg, Profile: &p, Backup: seed})
	if err != nil {
		t.Fatal(err)
	}
	env := envMap(job.Spec.Template.Spec.Containers[0].Env)
	if env["BLOODRAVEN_STORAGE_TYPE"] != "GCS" || env["BLOODRAVEN_GCS_BUCKET"] != "recorded-bucket" ||
		env["BLOODRAVEN_OUTPUT_URL"] != "gs://recorded-bucket/recorded/seed/" || env["BLOODRAVEN_GCS_CREDS_DIR"] != backupGCSCredsMountPath {
		t.Errorf("cleanup env %v", env)
	}
	if _, err := buildCleanupJob(cleanupJobInputs{FailoverGroup: fg, Profile: &fg.Spec.Backup.Profiles[0], Backup: seed}); err == nil {
		t.Error("cleanup of a GCS artifact with an S3 profile was built")
	}
}

func TestPITRSidecarFragments_GCS(t *testing.T) {
	fg := fgWithBackup()
	fg.UID = "uid-lion"
	d, err := pitrarchive.NewGCSDestination("lion-backups", "prod", "")
	if err != nil {
		t.Fatal(err)
	}
	in := pitrRenderInputs{
		SchemaVersion: pitrRenderSchemaVersion, Enabled: true,
		Destination: d.String(), ArchiveID: pitrarchive.CreateArchiveID(fg.UID, d),
		StorageType: "GCS", Bucket: d.Bucket, KeyPrefix: d.KeyPrefix,
		EncryptionMode: string(v1beta1.EncryptionModeNone), CredentialsSecret: "gcs-key",
	}
	frags, err := buildPITRSidecarFragments(fg, in)
	if err != nil {
		t.Fatal(err)
	}
	env := envMap(frags.SidecarEnv)
	if env["BLOODRAVEN_PITR_STORAGE_TYPE"] != "GCS" || env["BLOODRAVEN_PITR_GCS_BUCKET"] != "lion-backups" || env["BLOODRAVEN_PITR_GCS_CREDS_DIR"] != pitrGCSCredsMountDir {
		t.Errorf("sidecar env %v", env)
	}
	v := findVolume(frags.PodVolumes, pitrGCSCredsVolumeName)
	if v == nil || v.Secret.Optional == nil || !*v.Secret.Optional || *v.Secret.DefaultMode != 0o444 {
		t.Fatalf("the archive's key Secret must be optional and readable by the sidecar: %+v", v)
	}
}

func TestPodIdentityRefusesTwoServiceAccounts(t *testing.T) {
	var p podIdentity
	key := &gcsAccess{CredentialsSecret: "k", ServiceAccountName: "ignored"}
	a := &gcsAccess{ServiceAccountName: "a"}
	if err := p.need(key, "keyed"); err != nil {
		t.Fatal(err)
	}
	if err := p.need(a, "dump"); err != nil {
		t.Fatal(err)
	}
	if err := p.need(&gcsAccess{ServiceAccountName: "a"}, "archive"); err != nil {
		t.Fatalf("the same ServiceAccount twice: %v", err)
	}
	if err := p.need(&gcsAccess{}, "archive"); err == nil || !strings.Contains(err.Error(), "default") {
		t.Fatalf("the default and a named ServiceAccount = %v, want a refusal", err)
	}
	var spec corev1.PodSpec
	p.apply(&spec)
	if spec.ServiceAccountName != "a" {
		t.Errorf("applied %q", spec.ServiceAccountName)
	}
}

// A GCS archive without a credentials Secret makes the MySQL pods run as
// the profile's ServiceAccount, so the archiver gets Workload Identity
// credentials; the name is part of the render, so changing it rolls.
func TestReconcileDeployment_GCSArchiveServiceAccount(t *testing.T) {
	ctx := context.Background()
	fg := renderFG()
	fg.Spec.Backup.Profiles = []v1beta1.BackupProfile{gcsProfile("a", "mysql-archiver", "")}
	bindAllTestPITRArchives(fg)
	render := testPITRRender(fg)
	if !render.Enabled || render.ServiceAccountName != "mysql-archiver" || render.StorageType != "GCS" {
		t.Fatalf("render %+v", render)
	}
	r, c := newReconciler(fg)
	site := fg.Spec.Sites[0]
	serverID, err := site.MySQLServerID()
	if err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileDeployment(ctx, fg, site, serverID, fg.Spec.Image, testGroupPITRRender(fg)); err != nil {
		t.Fatal(err)
	}
	var got appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Namespace: fg.Namespace, Name: resourceName(fg.Name, site.Name)}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Template.Spec.ServiceAccountName != "mysql-archiver" {
		t.Errorf("MySQL pods run as %q, want the archive profile's ServiceAccount", got.Spec.Template.Spec.ServiceAccountName)
	}
	before := ComputeSpecHash(fg, site, "", render)
	other := render
	other.ServiceAccountName = "other"
	if ComputeSpecHash(fg, site, "", other) == before {
		t.Error("changing the archive's ServiceAccount does not change the spec hash")
	}
}

func TestRestoreJob_GCSDirectSource(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	fg := fgWithBackup()
	fg.Spec.InitFromBackup = &v1beta1.InitFromBackupSpec{Source: v1beta1.RestoreSource{GCS: &v1beta1.GCSStorage{
		Bucket: "other-backups", Prefix: "/dr/orders-1/", ServiceAccountName: "mysql-restore",
	}}}
	r, _ := newReconciler(fg)
	job, err := r.buildRestoreJob(context.Background(), fg, fg.Spec.Sites[0].Name, "creds")
	if err != nil {
		t.Fatal(err)
	}
	spec := job.Spec.Template.Spec
	dl := containerNamed(spec, "decrypt-download")
	if dl == nil {
		t.Fatal("no download step")
	}
	env := envMap(dl.Env)
	if env["BLOODRAVEN_SOURCE_PREFIX"] != "dr/orders-1" || env["BLOODRAVEN_GCS_BUCKET"] != "other-backups" ||
		env["BLOODRAVEN_UPLOAD_PLAINTEXT"] != "1" || env["BLOODRAVEN_DOWNLOAD_MANIFEST_OPTIONAL"] != "1" {
		t.Errorf("download env %v", env)
	}
	if spec.ServiceAccountName != "mysql-restore" {
		t.Errorf("pod runs as %q", spec.ServiceAccountName)
	}

	fg.Spec.InitFromBackup.Source.GCS.Prefix = "/"
	if _, err := r.buildRestoreJob(context.Background(), fg, fg.Spec.Sites[0].Name, "creds"); err == nil {
		t.Error("a direct GCS source at the bucket root was accepted")
	}
}

// gcsArchiveIdentityCases pairs the identity of a GCS dump's profile with
// that of a GCS archive a point-in-time replay reads: the pod must run as
// the one Workload Identity ServiceAccount either needs, and a pod both
// need under different ServiceAccounts is refused (one pod runs as one
// ServiceAccount). A key on either side needs no ServiceAccount.
var gcsArchiveIdentityCases = []struct {
	name                   string
	dumpSA, dumpKey        string
	archiveSA, archiveKey  string
	wantSA, wantErrContain string
}{
	{name: "key dump, Workload Identity archive", dumpKey: "gcs-key", archiveSA: "mysql-archiver", wantSA: "mysql-archiver"},
	{name: "Workload Identity dump, key archive", dumpSA: "mysql-backup", archiveKey: "gcs-key", wantSA: "mysql-backup"},
	{name: "same ServiceAccount", dumpSA: "mysql-backup", archiveSA: "mysql-backup", wantSA: "mysql-backup"},
	{name: "different ServiceAccounts", dumpSA: "mysql-backup", archiveSA: "mysql-archiver", wantErrContain: "one pod runs as one ServiceAccount"},
	{name: "named dump ServiceAccount, default archive ServiceAccount", dumpSA: "mysql-backup", wantErrContain: "the namespace's default"},
}

// addGCSArchiveProfile adds a GCS "source-archive" profile under its own
// prefix and binds every archive, as a verified read binding leaves it.
func addGCSArchiveProfile(fg *v1beta1.MysqlFailoverGroup, serviceAccount, secret string) string {
	p := gcsProfile("source-archive", serviceAccount, secret)
	p.Storage.GCS.Prefix = "/source-group/"
	fg.Spec.Backup.Profiles = append(fg.Spec.Backup.Profiles, p)
	fg.Status.PITRArchiveBindings = nil
	bindAllTestPITRArchives(fg)
	return p.Name
}

func requireGCSArchiveIdentity(t *testing.T, spec corev1.PodSpec, wantSA, archiveKey string) {
	t.Helper()
	if spec.ServiceAccountName != wantSA {
		t.Errorf("pod runs as %q, want %q", spec.ServiceAccountName, wantSA)
	}
	dl := containerNamed(spec, restorePITRInitContainerName)
	if dl == nil {
		t.Fatal("no pitr-download init container")
	}
	_, keyed := envMap(dl.Env)["BLOODRAVEN_PITR_GCS_CREDS_DIR"]
	if keyed != (archiveKey != "") {
		t.Errorf("pitr-download reads the archive with a key = %v, want %v", keyed, archiveKey != "")
	}
}

// The archive's GCS identity reaches the restore pod: a point-in-time
// restore of a GCS dump from a GCS archive runs as the ServiceAccount the
// archive needs, and refuses two different ones.
func TestRestoreJob_GCSPITRArchiveIdentity(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	for _, tc := range gcsArchiveIdentityCases {
		t.Run(tc.name, func(t *testing.T) {
			fg := fgInitFromMysqlBackup()
			fg.Spec.Backup.Profiles = append(fg.Spec.Backup.Profiles, gcsProfile("nightly-gcs", tc.dumpSA, tc.dumpKey))
			fg.Spec.InitFromBackup.PointInTime = &v1beta1.PointInTimeSpec{
				StopTime: stopAt("2026-04-15T09:30:00Z"), ArchiveProfileName: addGCSArchiveProfile(fg, tc.archiveSA, tc.archiveKey),
			}
			r, _ := newReconciler(fg, recordedGCSSeed("nightly-gcs"))
			job, err := r.buildRestoreJob(context.Background(), fg, fg.Spec.Sites[0].Name, "creds")
			if tc.wantErrContain != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErrContain) {
					t.Fatalf("err = %v, want a refusal containing %q", err, tc.wantErrContain)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			requireGCSArchiveIdentity(t, job.Spec.Template.Spec, tc.wantSA, tc.archiveKey)
		})
	}
}

// The same through the verification builder, which shares the PITR
// fragments.
func TestVerificationJob_GCSPITRArchiveIdentity(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	for _, tc := range gcsArchiveIdentityCases {
		t.Run(tc.name, func(t *testing.T) {
			p := gcsProfile("nightly-gcs", tc.dumpSA, tc.dumpKey)
			fg := verifyFG()
			fg.Spec.Backup.Profiles = append(fg.Spec.Backup.Profiles, p)
			v := verifyCR("verify", fg.Name, "nightly-gcs")
			v.Spec.PointInTime = &v1beta1.PointInTimeVerificationSpec{
				Mode: v1beta1.PointInTimeModeLatest, ArchiveProfileName: addGCSArchiveProfile(fg, tc.archiveSA, tc.archiveKey),
			}
			job, err := buildVerificationJob(verificationJobInputs{FailoverGroup: fg, Profile: p, Backup: recordedGCSSeed("nightly-gcs"),
				Verification: v, CredsSecretName: "creds", ScriptsConfigMapName: "scripts"})
			if tc.wantErrContain != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErrContain) {
					t.Fatalf("err = %v, want a refusal containing %q", err, tc.wantErrContain)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			requireGCSArchiveIdentity(t, job.Spec.Template.Spec, tc.wantSA, tc.archiveKey)
		})
	}
}
