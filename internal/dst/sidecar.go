package dst

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The sidecar's self-fencing is the production mitigation for several
// windows the operator alone cannot close: a stale primary returning from a
// partition, an operator that dies mid-promotion, a site that can reach its
// peer but not the control plane. Representing it as a "rogue fence" fault
// modeled only its *effect*, and only at moments the schedule picked — never
// its decision, its lease arithmetic, or its interaction with a promotion in
// flight.
//
// So this file runs the real sidecar.FencingMonitor, one per site, on the
// trial's fake clock:
//
//   - the real Check → checkBloodraven / checkActiveSite / checkPeer /
//     checkPeerTopology / evaluate → doFence path, unmodified;
//   - the real sidecar.TopologyCache, including peer relay and Adopt's
//     newer-only rule;
//   - HTTP served in-process by simTransport, so the endpoints exercise the
//     real request construction, status-code handling, and JSON decoding
//     without a listener, a goroutine, or a nondeterministic wire.
//
// Check is driven synchronously once per poll from the harness goroutine
// rather than by FencingMonitor.Run, so ordering stays exact.

// simSidecar is one site's fencing actor.
type simSidecar struct {
	site string
	// pod is the pod the sidecar runs in (and names in its reports); a
	// replaced pod gets a new sidecar (tickSidecars).
	pod     string
	monitor *sidecar.FencingMonitor
	cache   *sidecar.TopologyCache
}

// buildSidecars creates one sidecar per site. Called once at setup; a site
// that crashes gets a fresh monitor on recovery (see tickSidecars), because
// a restarted container starts with an empty topology cache and a full lease
// grace period.
func (r *trialRunner) buildSidecars() {
	r.sidecars = make([]*simSidecar, len(r.trial.SiteNames))
	for i, name := range r.trial.SiteNames {
		r.sidecars[i] = r.newSidecar(name)
	}
	r.sidecarsStarted = true
}

func (r *trialRunner) newSidecar(site string) *simSidecar {
	s := &simSidecar{
		site:  site,
		pod:   r.podName(site),
		cache: &sidecar.TopologyCache{},
	}

	peers := make([]string, 0, len(r.trial.SiteNames)-1)
	for _, other := range r.trial.SiteNames {
		if other != site {
			peers = append(peers, sidecarAddr(other))
		}
	}

	fencer := &simFencer{c: r.cluster, site: site}
	s.monitor = sidecar.NewFencingMonitorFull(
		fencer,
		operatorAddr,
		peers,
		simPollInterval,
		time.Duration(r.trial.SidecarLeasePolls)*simPollInterval,
		r.logger.With("actor", "sidecar", "site", site),
		r.clk,
		&http.Client{Transport: &simTransport{r: r, from: site}},
	)
	// As RunDaemon: the sidecar can kill mysqld when a required fence does
	// not land (simKiller).
	s.monitor = s.monitor.WithKiller(&simKiller{c: r.cluster, site: site})
	if r.trial.SidecarTopology {
		// As RunDaemon: the safety net keeps MySQL super-fenced unless the
		// operator confirms this pod of this site active, and its clear is
		// a write grant (simFencer.ClearSuperReadOnly).
		s.monitor = s.monitor.WithTopology(site, "sim", "sim", s.cache).WithPod(s.pod).WithSafetyNet(fencer)
	}

	// Run seeds the lease timestamps before its first tick; the harness
	// drives Check directly, so it seeds them here instead.
	s.monitor.SeedStartupGrace(r.clk.Now())
	if !r.sidecarsStarted {
		// The trial's first sidecars stand for ones that ran long before
		// it, in contact with the operator: none has reported the operator
		// down to a peer recently. A sidecar rebuilt after a crash is a
		// restarted container and starts its run now.
		s.monitor.SetRunningSinceForSim(r.clk.Now().Add(-time.Hour))
	} else {
		// A restarted container runs the startup safety net before its
		// lease grace means anything (RunSafetyNet: fence, then clear only
		// on the operator's word for this pod). The harness runs no
		// Server, so the monitor's deferred safety net does it on its
		// first tick where MySQL answers, which is what RunDaemon hands
		// over when the startup check could not settle.
		s.monitor.ArmSafetyNet()
	}
	return s
}

// tickSidecars runs one fencing check per live site. The first site rotates
// deterministically each tick, covering both sides of peer-relay ordering
// without introducing scheduler nondeterminism. A crashed site runs nothing;
// the first tick after it comes back uses a fresh monitor, matching a
// restarted sidecar container.
func (r *trialRunner) tickSidecars(ctx context.Context) {
	n := len(r.trial.SiteNames)
	if n == 0 {
		return
	}
	start := (int(r.trial.Seed%uint64(n)) + r.sidecarTick) % n
	r.sidecarTick++
	for offset := 0; offset < n; offset++ {
		i := (start + offset) % n
		name := r.trial.SiteNames[i]
		if r.cluster.PodDown(name) || r.sidecarStopped(name) {
			// Mark it for reconstruction on return: a pod that is down,
			// or a sidecar container that stopped while mysqld runs on
			// (holdCutSidecarStopped) and starts again as a new one.
			r.sidecars[i] = nil
			continue
		}
		if r.sidecars[i] == nil || r.sidecars[i].pod != r.podName(name) {
			// A new container: after a crash, or in the pod that replaced
			// the old one (OpReplacePod replaces a pod without a crash).
			r.sidecars[i] = r.newSidecar(name)
		}
		r.sidecars[i].monitor.Check(ctx)
		r.sidecars[i].monitor.WatchdogCheck(ctx)
	}
	r.tickGhosts()
	r.tickTerminations(r.cluster.Poll())
}

// podName is the name of site's current pod: the same across container
// restarts (a crash and its recovery), the next one once the pod was
// replaced (replacePodName). It is the @@hostname the site's MySQL
// reports (session_identity.go).
func (r *trialRunner) podName(site string) string {
	return r.cluster.PodName(site)
}

// replacePodName gives site's next pod a new name.
func (r *trialRunner) replacePodName(site string) {
	r.cluster.NextPod(site)
	r.notePodActivity(site, r.cluster.Poll())
}

// notePodActivity records that at poll the operator may have heard of a
// pod of site other than the one it runs now (a pod replaced, a ghost
// relayed, a terminating pod's report): the re-assert's pod condition
// waits for such a pod to be out of the gate's window (checkWedge).
func (r *trialRunner) notePodActivity(site string, poll int) {
	if r.podActivity == nil {
		r.podActivity = make(map[string]int)
	}
	if poll > r.podActivity[site] {
		r.podActivity[site] = poll
	}
}

// noteUnaddressedAnswer judges an answer the running manager just gave that
// named site active without naming its pod. When the gate counted it (an
// accepted answer moves its unaddressed mark), a relay of it may renew any
// pod of the site, one the operator never heard too, so GhostFree, and the
// re-assert of a pod that is not the last primary's, counts its bound from
// it (seed 323078: a promotion recorded by its attempt's resolution, whose
// pod no confirmation read named, was named active without a pod until its
// pending window ran out, and the trial ended inside the bound): it is pod
// activity of this poll. Such an answer is the operator's only while a
// promotion it recorded names its target and no poll has read the target's
// pod yet, at most pendingPromotionTTL after the record; any other is
// UnaddressedAnswer (TestJudgeUnaddressedAnswer), and excuses no wedge: a
// regression that kept naming a site without its pod would otherwise push
// the re-assert's pod window past the end of every trial.
func (r *trialRunner) noteUnaddressedAnswer(site string) {
	now := r.clk.Now()
	if !r.tm.UnaddressedAtForSim(site).Equal(now) {
		return // not accepted: a relay of it renews no pod
	}
	pending, at, ttl := r.tm.PendingPromotionForSim()
	r.judgeUnaddressedAnswer(site, now, pending, at, ttl)
}

// judgeUnaddressedAnswer is noteUnaddressedAnswer's verdict on an accepted
// answer given at now, with the manager's pending promotion then.
func (r *trialRunner) judgeUnaddressedAnswer(site string, now time.Time, pending string, at time.Time, ttl time.Duration) {
	if pending == site && !at.IsZero() && !now.After(at.Add(ttl)) {
		r.notePodActivity(site, r.cluster.Poll())
		return
	}
	if r.unaddressedFlagged[site] {
		return
	}
	if r.unaddressedFlagged == nil {
		r.unaddressedFlagged = make(map[string]bool)
	}
	r.unaddressedFlagged[site] = true
	detail := fmt.Sprintf("an accepted answer named %s active without its pod at %s", site, now.Format(time.RFC3339))
	if pending == "" || at.IsZero() {
		detail += " with no promotion pending"
	} else {
		detail += fmt.Sprintf(" while the pending promotion names %s from %s (ttl %s)", pending, at.Format(time.RFC3339), ttl)
	}
	r.violations = append(r.violations, Violation{Invariant: "UnaddressedAnswer", Poll: r.cluster.Poll(), Detail: detail})
}

// serveFenceWake runs the operator's fence-gate wake, as Run's select would
// right after the sidecars' requests that signalled it. Only the plain
// emergency harness drives it: the actor harnesses poll their managers
// themselves.
func (r *trialRunner) serveFenceWake(ctx context.Context) {
	if r.pl != nil || r.cluster.OperatorDead() || r.tm == nil {
		return
	}
	if r.tm.ServeFenceWakeForSim(ctx) {
		r.fenceWakes++
	}
}

// servePromotionWake runs the operator's post-promotion wake poll, as Run's
// select would immediately after recordPromotion or checkPrimaryReassert.
// Only the plain emergency harness drives it directly.
func (r *trialRunner) servePromotionWake(ctx context.Context) {
	if r.pl != nil || r.cluster.OperatorDead() || r.tm == nil {
		return
	}
	r.tm.ServePromotionWakeForSim(ctx)
}

// ---------------------------------------------------------------------------
// The sidecar's view of its own MySQL
// ---------------------------------------------------------------------------

// simFencer implements sidecar.Fencer against one site.
//
// The sidecar shares a pod with its MySQL, so it is reachable whenever the
// site is up — an operator↔site partition does not blind it, and neither
// does an operator that has died. It does share the injected
// ambiguous/failing-mutation counters, which model the server itself being
// flaky: that is what makes the monitor's ambiguous-write path (doFence →
// fenceLanded) reachable at all.
type simFencer struct {
	c    *Cluster
	site string
}

var _ sidecar.Fencer = (*simFencer)(nil)

var errSidecarSiteDown = errors.New("dial tcp 127.0.0.1:3306: connect: connection refused (sim: local mysqld down)")

func (f *simFencer) IsReadOnly(_ context.Context) (bool, error) {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	s := f.c.byName[f.site]
	if s.crashed {
		return false, errSidecarSiteDown
	}
	return s.readOnly, nil
}

func (f *simFencer) IsSuperReadOnly(_ context.Context) (bool, error) {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	s := f.c.byName[f.site]
	if s.crashed {
		return false, errSidecarSiteDown
	}
	return s.superReadOnly, nil
}

// FenceSuperReadOnly is the sidecar's fence: production's decision
// (mysql.RunFence) over the model's server (simFenceSession,
// sidecar_rotation.go), so a trial exercises the same deferral behind a
// master key rotation that a pod does.
func (f *simFencer) FenceSuperReadOnly(ctx context.Context, mode mysql.FenceMode) (mysql.FenceOutcome, error) {
	out, err := mysql.RunFence(ctx, simFenceSession{f}, mode)
	if out.Kind == mysql.FenceDeferredRotation {
		f.c.mu.Lock()
		f.c.eventBy(f.site, EvSidecarFenceDeferred, mode.String(), "deferred", ActorSidecar)
		f.c.mu.Unlock()
	}
	return out, err
}

var _ sidecar.SuperReadOnlyClearer = (*simFencer)(nil)

// EvSidecarClear is a safety net's attempt to clear its site's fence on
// the operator's word, which the model refuses (ClearSuperReadOnly).
const EvSidecarClear EventKind = "sidecarSafetyNetClear"

// errSafetyNetClearNotModelled is the refusal of every safety-net clear.
var errSafetyNetClearNotModelled = errors.New("sim: the safety net's clear is not modelled")

// ClearSuperReadOnly is the safety net's clear of super_read_only and
// read_only when the operator names this pod of this site active and does
// not demote it. The model refuses it: the site stays as it is and the
// operator makes it writable itself (its re-assert or promotion), through
// every check it runs, so the trials' write grants are the operator's.
// The safety net's fence, which the gate's lease reasoning rests on (a
// restarted container's lease grace keeps no unconfirmed pod writable),
// is modelled. The clear's rule is the sidecar's own and its unit tests'
// (internal/sidecar); it does not re-check the site's history the way the
// operator's grants do.
func (f *simFencer) ClearSuperReadOnly(_ context.Context) error {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	f.c.eventBy(f.site, EvSidecarClear, "", "notModelled", ActorSidecar)
	return errSafetyNetClearNotModelled
}

var _ sidecar.PromotionSessionEnder = (*simFencer)(nil)

// EndPromotionSessions ends the operator's promotion sessions of the site:
// the model's only lasting one is a clear the server holds (OpHoldClear).
// One held before the server evaluated it is dropped. One the server
// evaluated installs its value before it ends: at once when its release is
// due by the next poll, and otherwise it is still listed past the bound
// (mysql.ErrPromotionSessionsListed), and the sidecar kills mysqld.
func (f *simFencer) EndPromotionSessions(_ context.Context) (mysql.PromotionSessionsEnded, error) {
	c := f.c
	c.mu.Lock()
	s := c.byName[f.site]
	if s.crashed {
		c.mu.Unlock()
		return mysql.PromotionSessionsEnded{}, errSidecarSiteDown
	}
	h := c.attempt.held[f.site]
	if h == nil || h.incarnation != s.incarnation {
		c.mu.Unlock()
		return mysql.PromotionSessionsEnded{}, nil
	}
	ended := mysql.PromotionSessionsEnded{IDs: []uint64{h.connID}}
	if !h.evaluated {
		delete(c.attempt.held, f.site)
		c.eventBy(f.site, EvKillConnection, fmt.Sprintf("id=%d", h.connID), "killed", ActorSidecar)
		c.mu.Unlock()
		return ended, nil
	}
	h.killed = true
	if h.releaseAt > c.poll+1 {
		c.eventBy(f.site, EvKillConnection, fmt.Sprintf("id=%d", h.connID), "stillListed", ActorSidecar)
		c.mu.Unlock()
		return ended, fmt.Errorf("%w: [%d]", mysql.ErrPromotionSessionsListed, h.connID)
	}
	c.eventBy(f.site, EvKillConnection, fmt.Sprintf("id=%d", h.connID), "installed", ActorSidecar)
	c.mu.Unlock()
	c.releaseHeldClear(f.site)
	return ended, nil
}

func (f *simFencer) KillConnections(_ context.Context) (int, error) {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	if f.c.byName[f.site].crashed {
		return 0, errSidecarSiteDown
	}
	f.c.eventBy(f.site, EvSidecarKill, "", "", ActorSidecar)
	return 0, nil
}

// simKiller is the sidecar's mysqld killer (sidecar.ProcKiller in
// production, which RunDaemon always wires): when a required fence write
// does not land, the sidecar kills mysqld, and the container starts it again
// read_only=ON (Cluster.SidecarKillMySQLD). Without it every failed or
// ambiguous fence write of a sidecar would end in a fence failure report,
// which production sends only when the kill fails too, and which blocks
// every promotion past the site until a human clears it.
type simKiller struct {
	c    *Cluster
	site string
}

var (
	_ sidecar.MySQLDKiller         = (*simKiller)(nil)
	_ sidecar.MySQLDProcessLister  = (*simKiller)(nil)
	_ sidecar.MySQLDProcessChecker = (*simKiller)(nil)
)

// mysqldProcess is the site's running mysqld, identified by its server
// incarnation (a pid's start time in production).
func mysqldProcess(inc int) sidecar.MySQLDProcess {
	return sidecar.MySQLDProcess{PID: 1, StartTime: uint64(inc)}
}

func (k *simKiller) MySQLDProcesses() ([]sidecar.MySQLDProcess, error) {
	k.c.mu.Lock()
	defer k.c.mu.Unlock()
	s := k.c.byName[k.site]
	if s.crashed {
		return nil, nil
	}
	return []sidecar.MySQLDProcess{mysqldProcess(s.incarnation)}, nil
}

func (k *simKiller) KillMySQLDProcesses() ([]sidecar.MySQLDProcess, error) {
	inc, ok := k.c.SidecarKillMySQLD(k.site)
	if !ok {
		return nil, nil
	}
	return []sidecar.MySQLDProcess{mysqldProcess(inc)}, nil
}

func (k *simKiller) KillMySQLD() (int, error) {
	procs, err := k.KillMySQLDProcesses()
	return len(procs), err
}

func (k *simKiller) MySQLDRunning() (bool, error) {
	procs, err := k.MySQLDProcesses()
	return len(procs) > 0, err
}

// EvSidecarKillMySQLD is a sidecar's kill of its site's mysqld; Detail
// names the incarnation killed.
const EvSidecarKillMySQLD EventKind = "sidecarKillMySQLD"

// mysqldRestartPolls is how long a mysqld its sidecar killed stays down
// before its container started it again: a container restart and the
// server's start take seconds.
const mysqldRestartPolls = 3

// SidecarKillMySQLD kills site's mysqld at its sidecar's request. The site
// is down (its connections broken, a new incarnation next) while its pod
// and sidecar run, and its container starts mysqld again
// mysqldRestartPolls later (Tick), booted read_only=ON with
// super_read_only OFF and its data kept. It returns the incarnation
// killed, and false when no mysqld ran.
func (c *Cluster) SidecarKillMySQLD(site string) (int, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[site]
	if s.crashed {
		return 0, false
	}
	killed := s.incarnation
	c.eventBy(site, EvSidecarKillMySQLD, fmt.Sprintf("incarnation=%d", killed), "", ActorSidecar)
	s.crashed, s.killed = true, true
	s.restartAt = c.poll + mysqldRestartPolls
	s.incarnation++
	return killed, true
}

// ---------------------------------------------------------------------------
// In-process HTTP
// ---------------------------------------------------------------------------

const operatorAddr = "bloodraven.sim:8080"

func sidecarAddr(site string) string { return site + ".sidecar.sim:8081" }

func siteFromSidecarAddr(addr string) string {
	return strings.TrimSuffix(addr, ".sidecar.sim:8081")
}

// simTransport serves the operator's auxiliary endpoints and every peer
// sidecar's endpoints from the model, in-process. from is the site whose
// sidecar is making the request, which is what decides reachability.
type simTransport struct {
	r    *trialRunner
	from string
}

var _ http.RoundTripper = (*simTransport)(nil)

// errSimUnreachable stands in for a dial failure. The monitor only ever
// checks err != nil, so the text is for repro logs.
var errSimUnreachable = errors.New("dial tcp: i/o timeout (sim: unreachable)")

// simResponse collects a handler's output. Hand-rolled rather than
// httptest.NewRecorder so package dst carries no dependency on httptest,
// whose init() registers command-line flags.
type simResponse struct {
	code   int
	header http.Header
	body   bytes.Buffer
}

func newSimResponse() *simResponse {
	return &simResponse{code: http.StatusOK, header: make(http.Header)}
}

func (w *simResponse) Header() http.Header         { return w.header }
func (w *simResponse) WriteHeader(code int)        { w.code = code }
func (w *simResponse) Write(b []byte) (int, error) { return w.body.Write(b) }
func (w *simResponse) writeString(s string)        { w.body.WriteString(s) }

func (w *simResponse) result() *http.Response {
	return &http.Response{
		StatusCode:    w.code,
		Status:        fmt.Sprintf("%d %s", w.code, http.StatusText(w.code)),
		Header:        w.header,
		Body:          io.NopCloser(bytes.NewReader(w.body.Bytes())),
		ContentLength: int64(w.body.Len()),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
	}
}

func (t *simTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := newSimResponse()
	switch req.URL.Host {
	case operatorAddr:
		if !t.operatorReachable() {
			return nil, errSimUnreachable
		}
		if err := t.serveOperator(rec, req.URL); err != nil {
			return nil, t.modelError(err)
		}
	default:
		peer := siteFromSidecarAddr(req.URL.Host)
		// byName is built once in NewCluster and never mutated, so this
		// membership check needs no lock.
		if _, ok := t.r.cluster.byName[peer]; !ok {
			return nil, t.modelError(fmt.Errorf("dst: sidecar request to unknown host %q", req.URL.Host))
		}
		if !t.peerReachable(peer) {
			return nil, errSimUnreachable
		}
		if err := t.servePeer(rec, req.URL, peer); err != nil {
			return nil, t.modelError(err)
		}
	}
	resp := rec.result()
	resp.Request = req
	return resp, nil
}

// modelError promotes a transport/schema gap to a harness violation before
// returning it to FencingMonitor. The monitor correctly treats HTTP errors as
// reachability failures, but an unmodeled endpoint must fail the trial loudly
// instead of masquerading as an ordinary partition.
func (t *simTransport) modelError(err error) error {
	t.r.cluster.mu.Lock()
	poll := t.r.cluster.poll
	t.r.cluster.mu.Unlock()
	t.r.violations = append(t.r.violations, Violation{Invariant: "ModelHole", Poll: poll, Detail: err.Error()})
	return err
}

// operatorReachable: the sidecar talks to the operator over the same network
// path the operator uses to reach this site's MySQL, so an operator↔site
// partition cuts both. A dead operator process answers nothing — which is
// the whole point of running these actors alongside mid-Execute crashes.
func (t *simTransport) operatorReachable() bool {
	if t.r.sidecarOpCut[t.from] || t.r.isolatedBy(t.from, holdCutSidecarOperator) {
		// Only the sidecar's path to the operator is cut (a RelayRenewed
		// ghost's asymmetric phase, pod_faults.go, or a held clear's
		// sidecar cut, emergency_attempt.go): two causes of their own,
		// so the end of one does not end the other.
		return false
	}
	c := t.r.cluster
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[t.from]
	return !c.operatorDead && !c.opLinkDown[t.from] && (!s.crashed || s.killed)
}

// peerReachable: sidecar-to-sidecar traffic follows the same directed
// site-to-site link replication does (from → peer). A peer whose sidecar
// container is stopped (holdCutSidecarStopped) answers nothing.
func (t *simTransport) peerReachable(peer string) bool {
	if t.r.sidecarStopped(peer) {
		return false
	}
	c := t.r.cluster
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[peer]
	return (!s.crashed || s.killed) && !c.dirLinkDown[dirKey(t.from, peer)]
}

// serveOperator mirrors the operator's auxiliary mux (cmd/bloodraven:
// newAuxMux). Only the two endpoints the FencingMonitor calls are served;
// the response shapes must be kept in step with that mux, which is why the
// activeSite payload uses the same key the real handler encodes.
func (t *simTransport) serveOperator(w *simResponse, u *url.URL) error {
	switch u.Path {
	case "/healthz":
		w.WriteHeader(http.StatusOK)
		w.writeString("ok")
		return nil
	case "/active-site":
		q := u.Query()
		if q.Get("namespace") == "" || q.Get("group") == "" {
			w.WriteHeader(http.StatusBadRequest)
			return nil
		}
		w.Header().Set("Content-Type", "application/json")
		if t.r.pl != nil && t.r.pl.noManager() {
			// As the operator's handler when runner.Status finds no
			// manager for the group (its start failed, or it is inside an
			// absence window): 503 with this trial's single group.
			w.WriteHeader(http.StatusServiceUnavailable)
			return json.NewEncoder(w).Encode(map[string]string{"error": "no active topology managers"})
		}
		// OpForgeReports: the attacker's forged reports land before this
		// sidecar's request (aux_auth.go).
		t.r.forgeReports(t.r.cluster.Poll())
		t.r.countRequest(t.from)
		if a, ok := t.r.takeStaleAnswer(t.from); ok {
			// OpStaleAnswerAtLift: the answer to a request the operator
			// served before it withdrew this site's demotion.
			return json.NewEncoder(w).Encode(a)
		}
		var report *sidecar.SidecarReport
		if rep, ok := sidecar.ParseSidecarReport(q); ok {
			// A ghost pod (OpGhostPod) is reached by its peers' sidecars
			// only; they relay it.
			rep.Peers = append(rep.Peers, t.r.ghostRelays(rep.Site)...)
			report = &rep
			t.r.noteSidecarReport(t.from, report)
		}
		// The operator's handler authenticates the report first
		// (aux_auth.go): only an accepted one is recorded.
		answer, ok := t.r.answerAux(report)
		if ok && report != nil && answer.Accepted {
			// The operator recorded the report: what it says about
			// writable sites, its own and its peers', is the
			// operator's evidence now (TwoWritersAtGrant).
			if report.Fence.State == sidecar.FenceStateWritable {
				t.r.cluster.NoteWritableEvidence(report.Site)
			}
			for _, p := range report.Peers {
				if p.Fence.State == sidecar.FenceStateWritable {
					t.r.cluster.NoteWritableEvidence(p.Site)
				}
			}
		}
		if !ok {
			// As the runner's handler for a manager that was stopped,
			// retired or replaced after the lookup: it answers nothing and
			// records nothing (503), and the sidecar asks again.
			w.WriteHeader(http.StatusServiceUnavailable)
			return json.NewEncoder(w).Encode(map[string]string{"error": "no active topology managers"})
		}
		return json.NewEncoder(w).Encode(answer)
	default:
		return fmt.Errorf("dst: unmodeled operator endpoint %q", u.Path)
	}
}

// servePeer mirrors sidecar.Server's peer routes (internal/sidecar/server.go:
// handlePeerPing, handlePeerActiveSite). The handlers themselves are
// unexported, so this is a copy; sidecar.TopologySnapshot is shared, so the
// JSON shape cannot drift even if these few lines do.
func (t *simTransport) servePeer(w *simResponse, u *url.URL, peer string) error {
	switch u.Path {
	case "/peer/ping":
		sc := t.r.sidecarFor(peer)
		if sc == nil {
			w.WriteHeader(http.StatusOK)
			w.writeString("pong")
			return nil
		}
		w.Header().Set("Content-Type", "application/json")
		return json.NewEncoder(w).Encode(sc.monitor.PeerPing())
	case "/peer/active-site":
		sc := t.r.sidecarFor(peer)
		if sc == nil {
			// The peer disappeared between the reachability check and topology
			// lookup; return no relay rather than dereferencing a stale actor.
			w.WriteHeader(http.StatusNoContent)
			return nil
		}
		// As relayView: a view that names an active site or a demotion
		// set is relayed, with its age on the peer's clock.
		snap := sc.cache.Snapshot()
		if (snap.ActiveSite == "" && len(snap.Demotes) == 0) || snap.ObservedAt.IsZero() {
			w.WriteHeader(http.StatusNoContent)
			return nil
		}
		age := t.r.clk.Now().Sub(snap.ObservedAt).Milliseconds()
		if age < 0 {
			age = 0
		}
		snap.AgeMs = &age
		w.Header().Set("Content-Type", "application/json")
		return json.NewEncoder(w).Encode(snap)
	default:
		return fmt.Errorf("dst: unmodeled peer endpoint %q", u.Path)
	}
}

// sidecarFor returns the named site's sidecar, or nil when its container is
// down.
func (r *trialRunner) sidecarFor(site string) *simSidecar {
	for i, name := range r.trial.SiteNames {
		if name == site {
			return r.sidecars[i]
		}
	}
	return nil
}

// selfFencedSites reports which sites' monitors currently consider
// themselves self-fenced, in declared order. Surfaced on TrialResult so a
// repro can tell an operator fence from a sidecar one at a glance.
func (r *trialRunner) selfFencedSites() []string {
	var out []string
	for i, name := range r.trial.SiteNames {
		if sc := r.sidecars[i]; sc != nil && sc.monitor.IsFenced() {
			out = append(out, name)
		}
	}
	return out
}
