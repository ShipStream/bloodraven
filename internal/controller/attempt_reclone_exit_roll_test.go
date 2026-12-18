package controller

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// rxRoll puts an eatFixture's manager (attempt store, dc1 and dc2) under
// an encrypted group with OrderedUpdate: the real reconciler, its clone
// gate and keyring roll check, the runner's drift check, an ordered
// updater, and the production rollout wait (ReconcileSiteDeployment). Both
// sites start sealed. The fake API server bumps a Deployment's generation
// when its pod template changes, and a fake kubelet replaces the pod and
// completes the rollout.
type rxRoll struct {
	f      *eatFixture
	fg     *v1beta1.MysqlFailoverGroup
	nn     types.NamespacedName
	r      *MysqlFailoverGroupReconciler
	c      client.Client
	sim    *keyringPodSim
	runner *TopologyManagerRunner

	mu      sync.Mutex
	applied []string
}

func newRxRoll(t *testing.T, f *eatFixture) *rxRoll {
	t.Helper()
	ctx := context.Background()
	fg := encTestFG()
	keys := map[string][]byte{
		"dc1": []byte(`{"version":"1.0","elements":[{"id":"dc1-master"}]}`),
		"dc2": []byte(`{"version":"1.0","elements":[{"id":"dc2-master"}]}`),
	}
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{}
	for _, site := range []string{"dc1", "dc2"} {
		fg.Status.EncryptionAtRest.Sites = append(fg.Status.EncryptionAtRest.Sites, v1beta1.SiteEncryptionStatus{
			Name: site, Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: v1beta1.KeyringSecretName(fg.Name, site, 1),
			KeyringVersion: 1, KeyringDigest: keyringDigest(keys[site]),
		})
	}
	scheme := testScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(withTestPassphraseSecrets(append([]client.Object{newTestSecret()}, fg))...).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if d, ok := obj.(*appsv1.Deployment); ok {
					var cur appsv1.Deployment
					if err := cl.Get(ctx, client.ObjectKeyFromObject(d), &cur); err == nil &&
						!equality.Semantic.DeepEqual(cur.Spec.Template, d.Spec.Template) {
						d.Generation = cur.Generation + 1
					}
				}
				return cl.Update(ctx, obj, opts...)
			},
		}).Build()
	r := &MysqlFailoverGroupReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(1000),
		rolloutPollInterval: time.Millisecond}
	x := &rxRoll{f: f, fg: fg, nn: client.ObjectKeyFromObject(fg), r: r, c: c}
	x.sim = newKeyringPodSim(t, c, fg)
	r.keyringStatus = x.sim.fetch
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	for site, raw := range keys {
		if _, err := store.put(ctx, fg, site, raw); err != nil {
			t.Fatalf("escrow %s: %v", site, err)
		}
		x.sim.setLive(site, raw, true)
	}
	reconcileOnce(t, r)
	x.sim.startPod("dc1")
	x.sim.startPod("dc2")
	for _, site := range []string{"dc1", "dc2"} {
		if !deploymentRendersSealedKeyring(siteDeployment(t, c, fg, site)) {
			t.Fatalf("%s does not start sealed", site)
		}
	}

	tm := f.tm
	tm.updater = NewUpdateController(NewFailoverController(testLogger()), testLogger())
	tm.updater.tickInterval = time.Millisecond
	tm.updater.rolledSiteTimeout = 5 * time.Second
	tm.SetKeyringGate(reconcilerKeyringGate{r: r, nn: x.nn})
	tm.ApplyUpdate = func(ctx context.Context, site string) error {
		x.mu.Lock()
		x.applied = append(x.applied, site)
		x.mu.Unlock()
		go x.kubelet(t, ctx, site)
		return r.ReconcileSiteDeployment(ctx, x.nn, site)
	}
	tm.KeyringRollRefusal = func(ctx context.Context, site string) error {
		return r.SiteKeyringRollRefusal(ctx, x.nn, site)
	}
	x.runner = NewTopologyManagerRunner(c, nil, nil, record.NewFakeRecorder(100), testutil.TestLogger())
	return x
}

// kubelet replaces site's pod once its Deployment has a generation the
// Deployment controller has not observed, and completes the rollout.
func (x *rxRoll) kubelet(t *testing.T, ctx context.Context, site string) {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		var d appsv1.Deployment
		if err := x.c.Get(context.Background(), types.NamespacedName{Namespace: x.fg.Namespace, Name: resourceName(x.fg.Name, site)}, &d); err == nil &&
			d.Generation > d.Status.ObservedGeneration {
			if err := x.sim.startPodE(site); err != nil {
				t.Errorf("kubelet: %v", err)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func (x *rxRoll) appliedSites() string {
	x.mu.Lock()
	defer x.mu.Unlock()
	return strings.Join(x.applied, ",")
}

// poll is the part of a Poll the reclone exit lives in, in Poll's order:
// the attempts' resolution, the reclone request, the runner's drift check
// and the ordered update. It waits for what it started.
func (x *rxRoll) poll(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	tm := x.f.tm
	tm.mu.Lock()
	tm.pollSeq++
	tm.mu.Unlock()
	tm.resolveEmergencyAttempts(ctx)
	tm.checkReclone(ctx)
	x.runner.checkSpecDrift(ctx, freshGroup(t, x.c, x.fg), tm)
	tm.checkUpdate(ctx)
	tm.updateWorkers.Wait()
	tm.detachedWork.Wait()
}

// cloned reports how many CLONE INSTANCE statements the recipient took,
// and from which donor host.
func rxCloned(m *eatMySQL) (int, string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cloneCalls, m.clonePrimaryHost
}

// Review 4, codex F2: under OrderedUpdate with encryption at rest, the
// administrator's reclone that supersedes a diverged attempt needs its
// recipient's pod rolled onto the writable keyring, which only an update
// applies, and the ordered update cannot (no site is writable, and the
// attempt's hold refuses its claim). The reclone exit rolls the recipient
// itself, alone, fenced, and the clone then runs from the read-only
// recorded failover target and supersedes the attempt.
func TestRecloneExitRoll_ReadOnlyDonorSealedRecipient(t *testing.T) {
	f, _ := rxFixture(t)
	f.tm.SetRecloneRunnerForSim(nil) // the production clone
	x := newRxRoll(t, f)
	ctx := context.Background()
	f.dc2.mu.Lock()
	f.dc2.onClone = func() {
		f.dc2.mu.Lock()
		f.dc2.identity.ServerUUID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
		f.dc2.gtidExecuted = eatWatermark
		f.dc2.mu.Unlock()
	}
	f.dc2.mu.Unlock()
	if !f.tm.SetRecloneSite("dc2") {
		t.Fatal("the request was not queued")
	}
	for i := 0; i < 4; i++ {
		if n, _ := rxCloned(f.dc2); n > 0 {
			break
		}
		x.poll(t)
	}
	if got := x.appliedSites(); got != "dc2" {
		t.Fatalf("rolled %q, want the recipient dc2 alone", got)
	}
	if !deploymentRendersUnsealedKeyring(siteDeployment(t, x.c, x.fg, "dc2")) {
		t.Fatal("the recipient's Deployment does not render the writable keyring")
	}
	if !deploymentRendersSealedKeyring(siteDeployment(t, x.c, x.fg, "dc1")) {
		t.Fatal("the donor's Deployment changed")
	}
	if got := x.sim.crashes(); got != "" {
		t.Fatalf("the recipient's roll lost keys: %s", got)
	}
	if n, host := rxCloned(f.dc2); n != 1 || host != "mysql-dc1" {
		t.Fatalf("CLONE INSTANCE ran %d times from %q, want once from the read-only dc1 (bootstrap error: %v)", n, host, f.tm.bootstrapErr)
	}
	f.dc2.mu.Lock()
	starts := f.dc2.startReplicaCalls
	f.dc2.mu.Unlock()
	if starts != 1 {
		// The clone's own replication setup starts it once; the roll
		// never does.
		t.Fatalf("replication started %d times on the recipient, want once (by the clone)", starts)
	}
	if ro, _ := f.dc1.CheckReadOnly(ctx); !ro {
		t.Fatal("the donor was made writable")
	}
	if got := f.resolve(t); got != AttemptSuperseded {
		t.Fatalf("outcome after the clone %q, want %q", got, AttemptSuperseded)
	}
	if f.tm.isUpdating() {
		t.Fatal("the roll still holds the sites")
	}
}

// The other donor of the exit: an older attempt to dc2 proven landed waits
// behind a newer attempt to dc1 that diverged. The reclone of dc1 rolls dc1
// alone onto its writable keyring and clones it from the landed candidate
// dc2, read-only, which is then recorded.
func TestRecloneExitRoll_OlderLandedDonorSealedRecipient(t *testing.T) {
	f := newEatFixture(t)
	ctx := context.Background()
	older := f.prepared() // dc2: took writes, was fenced again partially
	newer := f.prepared() // dc1: diverged from its watermark
	newer.ID, newer.AttemptAt = "attempt-2", older.AttemptAt.Add(5*time.Second)
	newer.Candidate = AttemptCandidate{Site: "dc1", Hostname: "mysql-dc1-a", ServerUUID: eatOtherUUID, BootTime: eatBoot, ConnID: 77}
	newer.Members = []string{"dc2"}
	for _, a := range []EmergencyAttempt{older, newer} {
		if err := f.store.WriteAttempt(ctx, AttemptStoreAnnotation, a); err != nil {
			t.Fatal(err)
		}
	}
	landedSet := eatWatermark + ",8a94f357-aab4-11df-86ab-c80aa9429563:1-3"
	f.dc2.mu.Lock()
	f.dc2.gtidExecuted, f.dc2.superReadOnly = landedSet, false
	f.dc2.mu.Unlock()
	f.dc1.mu.Lock()
	f.dc1.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-9,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-2"
	f.dc1.onClone = func() {
		f.dc1.mu.Lock()
		f.dc1.identity.ServerUUID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
		f.dc1.gtidExecuted = landedSet
		f.dc1.mu.Unlock()
	}
	f.dc1.mu.Unlock()
	f.tm.mu.Lock()
	f.tm.bootstrap = NewBootstrapController(testLogger())
	f.tm.bootstrapCfg.ReplUser = "repl"
	f.tm.mu.Unlock()
	if err := f.tm.RestoreAttempts(ctx); err != nil {
		t.Fatal(err)
	}
	x := newRxRoll(t, f)
	if f.tm.resolveEmergencyAttempts(ctx) {
		t.Fatal("the older attempt was recorded behind the newer unresolved one")
	}
	if !f.tm.SetRecloneSite("dc1") {
		t.Fatal("the request was not queued")
	}
	for i := 0; i < 4; i++ {
		if n, _ := rxCloned(f.dc1); n > 0 {
			break
		}
		x.poll(t)
	}
	if got := x.appliedSites(); got != "dc1" {
		t.Fatalf("rolled %q, want the recipient dc1 alone", got)
	}
	if !deploymentRendersUnsealedKeyring(siteDeployment(t, x.c, x.fg, "dc1")) {
		t.Fatal("the recipient's Deployment does not render the writable keyring")
	}
	if !deploymentRendersSealedKeyring(siteDeployment(t, x.c, x.fg, "dc2")) {
		t.Fatal("the landed donor's Deployment changed")
	}
	if n, host := rxCloned(f.dc1); n != 1 || host != "mysql-dc2" {
		t.Fatalf("CLONE INSTANCE ran %d times from %q, want once from the landed candidate dc2 (bootstrap error: %v)", n, host, f.tm.bootstrapErr)
	}
	if ro, _ := f.dc2.CheckReadOnly(ctx); !ro {
		t.Fatal("the donor was made writable")
	}
	if !f.tm.resolveEmergencyAttempts(ctx) {
		t.Fatal("the landed attempt was not recorded once the diverged one was superseded")
	}
	if _, target, _ := f.record(); target != "dc2" {
		t.Fatalf("the record names %q, want dc2", target)
	}
}

// The roll is decided again right before the recipient's Deployment is
// written: a withdrawn request, a reclone the attempts no longer admit, a
// donor that moved, or a roll the gate no longer reports due, refuse it.
func TestRecloneExitRoll_CheckedAgainBeforeTheWrite(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*eatFixture, *rxRoll, uint64) {
		f, _ := rxFixture(t)
		x := newRxRoll(t, f)
		if !f.tm.SetRecloneSite("dc2") {
			t.Fatal("the request was not queued")
		}
		f.tm.mu.RLock()
		request := f.tm.recloneRequestSeq
		f.tm.mu.RUnlock()
		// The gate's first answer unseals dc2 for the clone; its
		// Deployment has not rolled.
		if ready, err := x.r.RequestKeyringUnseal(ctx, x.nn, "dc2"); err != nil || ready {
			t.Fatalf("RequestKeyringUnseal = %v, %v; want not ready", ready, err)
		}
		return f, x, request
	}
	t.Run("stands", func(t *testing.T) {
		f, _, request := setup(t)
		if _, err := f.tm.recloneExitRollCheck("dc2", "dc1", request)(ctx); err != nil {
			t.Fatalf("the roll is refused: %v", err)
		}
	})
	t.Run("request withdrawn", func(t *testing.T) {
		f, _, request := setup(t)
		f.tm.mu.Lock()
		f.tm.setReclonePendingLocked("", "")
		f.tm.mu.Unlock()
		if _, err := f.tm.recloneExitRollCheck("dc2", "dc1", request)(ctx); err == nil {
			t.Fatal("the roll stands for a withdrawn request")
		}
	})
	t.Run("attempt no longer admits it", func(t *testing.T) {
		f, _, request := setup(t)
		// The candidate stops answering: the exit closes.
		f.dc2.mu.Lock()
		f.dc2.pinErr = errors.New("connection refused")
		f.dc2.mu.Unlock()
		f.tm.resolveEmergencyAttempts(ctx)
		if _, err := f.tm.recloneExitRollCheck("dc2", "dc1", request)(ctx); err == nil {
			t.Fatal("the roll stands while the attempt does not admit the reclone")
		}
	})
	t.Run("donor moved", func(t *testing.T) {
		f, _, request := setup(t)
		if _, err := f.tm.recloneExitRollCheck("dc2", "dc3", request)(ctx); err == nil {
			t.Fatal("the roll stands for another donor")
		}
	})
	t.Run("roll no longer due", func(t *testing.T) {
		f, x, request := setup(t)
		if err := x.r.NotifyCloneComplete(ctx, x.nn, "dc2"); err != nil {
			t.Fatal(err)
		}
		if _, err := f.tm.recloneExitRollCheck("dc2", "dc1", request)(ctx); err == nil {
			t.Fatal("the roll stands after the clone hold was released")
		}
	})
}
