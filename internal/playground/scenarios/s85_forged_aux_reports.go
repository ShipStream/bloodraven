package scenarios

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
	pgmetrics "github.com/shipstream/bloodraven/internal/playground/metrics"
	"github.com/shipstream/bloodraven/internal/playground/runner"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

func init() {
	runner.Register(scenario85ForgedAuxReports())
}

const (
	s85ID = "85-forged-aux-reports-rejected"
	// s85AuxPort is the operator's auxiliary endpoint (/active-site).
	s85AuxPort = 8082
	// s85ForgeInterval is how often the forger sends its set of forged
	// reports for the primary.
	s85ForgeInterval = 200 * time.Millisecond
	// s85FloodWorkers and s85FloodRate shape the bogus-token flood: up to
	// s85FloodRate requests a second, each with its own token, so none is
	// a negative-cache hit and each would need a TokenReview.
	s85FloodWorkers = 16
	s85FloodRate    = 1000
	// s85Before is how long forged traffic runs before the fault, with the
	// primary healthy: no promotion may come of it.
	s85Before = 10 * time.Second
	// s85CadencePolls are the report-less requests, one a second, from
	// outside the group.
	s85CadencePolls = 12
	// s85DB is the schema of the write load and the RTO probe.
	s85DB = "chaos_s85"
	// s85TrafficMaxGap is the longest the forger, or the flood, may go
	// without an answered request between the fault and the first write on
	// the new primary: one request that runs into its 3s client timeout,
	// and the forger's interval after it. A longer gap means the traffic
	// stalled (the port-forward, or the operator's endpoint), and the
	// failover was not measured under it.
	s85TrafficMaxGap = 4 * time.Second
)

// s85State is one run's forger, its flood, their counts, and the write load
// and probe that measure the failover.
type s85State struct {
	pf      *pgkube.PortForward
	base    string
	stop    context.CancelFunc
	wg      sync.WaitGroup
	sent    atomic.Int64
	ackedOK atomic.Int64 // forged reports the operator accepted or acknowledged
	primary string
	pod     string
	// forged and flood are when each answered request of the forger and
	// of the flood came back.
	forged, flood s85Answers
	load          *ackedWriter
	probe         *writeProbe
}

// s85Answers records when requests were answered.
type s85Answers struct {
	mu sync.Mutex
	at []time.Time
}

func (a *s85Answers) note(t time.Time) {
	a.mu.Lock()
	a.at = append(a.at, t)
	a.mu.Unlock()
}

func (a *s85Answers) coverage(from, to time.Time) (int, time.Duration) {
	a.mu.Lock()
	at := slices.Clone(a.at)
	a.mu.Unlock()
	return s85Coverage(at, from, to)
}

// s85Coverage counts the instants in [from, to] and returns the longest
// stretch of that window without one, its ends included: a window with no
// instant at all is one gap of its whole length.
func s85Coverage(at []time.Time, from, to time.Time) (int, time.Duration) {
	slices.SortFunc(at, func(a, b time.Time) int { return a.Compare(b) })
	n, last, gap := 0, from, time.Duration(0)
	for _, t := range at {
		if t.Before(from) || t.After(to) {
			continue
		}
		n++
		gap = max(gap, t.Sub(last))
		last = t
	}
	return n, max(gap, to.Sub(last))
}

// s85FastPathBound is the longest an emergency failover may take from the
// fault to the first write on the new primary and still be one the fence
// gate proved from the lost primary's pods. Without that proof the gate
// waits for the lease deadline: the request timeout, the lease, the fence
// budget and the slack after the demotion (the operator's leaseDeadline in
// fenceProof), 30s with the defaults, and the demotion itself comes only
// after detection. A failover over this bound took the lease path, so the
// forged reports or the flood cost the gate its pod proof. A scale to 0
// takes about 6 to 11s on the fast path.
func s85FastPathBound(t sidecar.FenceTiming) time.Duration {
	return t.RequestTimeout() + t.LeaseTimeout + t.FenceBudget() + fenceGateSlack
}

// s85Failover is the failover's measurement under the forged traffic.
type s85Failover struct {
	RTO, Bound                   time.Duration
	Forged, Flood                int
	ForgedMaxGap, FloodMaxGap    time.Duration
	RateLimitedBefore, RateLimit float64
}

// check fails a failover that took the lease path, or one the forged
// traffic did not run through.
func (f s85Failover) check() error {
	switch {
	case f.RTO >= f.Bound:
		return fmt.Errorf("the first write on the new primary came %s after the fault, not under the %s fast-path bound: the fence gate waited for the lease deadline", roundMs(f.RTO), f.Bound)
	case f.Forged == 0 || f.ForgedMaxGap > s85TrafficMaxGap:
		return fmt.Errorf("the forger was not sustained through the failover: %d answered, longest gap %s (bound %s)", f.Forged, roundMs(f.ForgedMaxGap), s85TrafficMaxGap)
	case f.Flood == 0 || f.FloodMaxGap > s85TrafficMaxGap:
		return fmt.Errorf("the flood was not sustained through the failover: %d answered, longest gap %s (bound %s)", f.Flood, roundMs(f.FloodMaxGap), s85TrafficMaxGap)
	case f.RateLimit <= f.RateLimitedBefore:
		return fmt.Errorf(`bloodraven_aux_auth_total{result="rejected",reason="rate-limited"} did not rise during the failover (%g, %g at the fault): the flood did not reach the review limit`, f.RateLimit, f.RateLimitedBefore)
	}
	return nil
}

func (f s85Failover) String() string {
	return fmt.Sprintf("failover under forged reports and a bogus-token flood: rto=%s (fast-path bound %s); forger answered %d, longest gap %s; flood answered %d, longest gap %s; rate-limited rejections +%g",
		roundMs(f.RTO), f.Bound, f.Forged, roundMs(f.ForgedMaxGap), f.Flood, roundMs(f.FloodMaxGap), f.RateLimit-f.RateLimitedBefore)
}

// scenario85ForgedAuxReports checks that /active-site reports carry no
// weight unless their projected ServiceAccount token was reviewed and
// bound to the pod they name (plans/final.md item 1). The forged requests
// go through a port-forward to the operator pod, so they arrive from an
// address that is no pod of the group, as from a throwaway pod.
//
// Hard assertions:
//   - a real token of the replica's pod (a TokenRequest bound to that pod,
//     what the kubelet projects) claiming the primary's pod is rejected
//     with pod-mismatch, and claiming the primary's site with
//     site-mismatch;
//   - report-less requests at a sidecar's cadence from outside the group
//     leave legacyPossible false;
//   - forged termination, token-echo, fence, witness and writable reports
//     for the primary, sent for s85Before with the primary healthy, cause
//     no failover, and none is accepted or acknowledged;
//   - with s01's write load and probe, the forger and a flood of bogus
//     tokens running, an s01-style kill (scale to 0) fails over to one
//     writer, and the new primary acknowledges its first write under
//     s85FastPathBound of the fault: the fence gate proved the lost
//     primary's fence from its pods and did not wait for the lease
//     deadline;
//   - the forger and the flood were answered all through that window
//     (no gap over s85TrafficMaxGap), and the flood was rate-limited in
//     it;
//   - bloodraven_aux_auth_total{result="rejected"} rises, and the flood
//     shows as reason="rate-limited".
func scenario85ForgedAuxReports() runner.Scenario {
	st := &s85State{}
	return runner.Scenario{
		ID:    s85ID,
		Title: "Forged and mis-bound /active-site reports are rejected and do not move a failover",
		Hypothesis: "Unauthenticated /active-site reports, a valid token of another pod, report-less polling from outside the group " +
			"and a flood of bogus tokens change no fence-gate verdict: no failover while the primary is healthy, and under the " +
			"sustained flood a failover whose first write comes before the lease deadline could, to one writer, with the rejections counted.",
		Risk:    "low",
		DocLink: "site/content/docs/4.configuration/9.security-model.md",
		// s01's budget (its load and measurement included) plus the
		// forged traffic before the fault and the cadence polls.
		Timeout:        4*time.Minute + fenceGateArmedWait + s85Before + s85CadencePolls*time.Second,
		CleanupTimeout: s01RepairTimeout + 2*time.Minute,
		Precheck: func(ctx context.Context, env *runner.Env) error {
			*st = s85State{}
			if err := AssertWarmFenceGate(ctx, env); err != nil {
				return err
			}
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			if s85LegacyPossible(mfg) {
				return fmt.Errorf("status.fenceGate.sidecarTiming.legacyPossible is set before the run; let the group settle")
			}
			return nil
		},
		Steps: []runner.Step{
			s85Open(st),
			s85MisboundTokens(st),
			s85ReportlessCadence(st),
			s85StartLoad(st),
			s85ForgeWhileHealthy(st),
			s85MarkFault(),
			injectScaleZero(),
			observeFailover(),
			s85MeasureFailover(st),
			s85StopForging(st),
			verifyFailoverMetric(),
			s85VerifyRejectionsCounted(),
			s85VerifyNoLegacy(),
		},
		Cleanup: func(ctx context.Context, env *runner.Env) error {
			st.halt()
			if st.pf != nil {
				st.pf.Stop()
			}
			if st.load == nil {
				return s08AutoRecloneCleanup(ctx, env)
			}
			// As s01's: the kill under load can leave the old primary
			// diverged.
			st.load.stop()
			st.probe.stop()
			if err := repairDivergentSites(ctx, env, s01RepairTimeout); err != nil {
				return fmt.Errorf("s85 cleanup: %w", err)
			}
			if err := dropMarkerSchemaAndReplicate(ctx, env, s85DB); err != nil {
				return fmt.Errorf("s85 cleanup: %w", err)
			}
			return nil
		},
	}
}

func s85LegacyPossible(mfg *v1beta1.MysqlFailoverGroup) bool {
	return mfg.Status.FenceGate != nil && mfg.Status.FenceGate.SidecarTiming != nil && mfg.Status.FenceGate.SidecarTiming.LegacyPossible
}

// s85Open port-forwards the operator's auxiliary port and notes the
// primary's site and pod.
func s85Open(st *s85State) runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "port-forward the operator's /active-site endpoint",
		Do: func(ctx context.Context, env *runner.Env) error {
			op, err := env.Kube.NewestLivePod(ctx, env.Namespace, pgmetrics.OperatorPodSelector)
			if err != nil {
				return fmt.Errorf("find operator pod: %w", err)
			}
			pf, err := env.Kube.PortForwardPod(ctx, env.Namespace, op, s85AuxPort)
			if err != nil {
				return fmt.Errorf("port-forward %s:%d: %w", op, s85AuxPort, err)
			}
			st.pf = pf
			st.base = fmt.Sprintf("http://127.0.0.1:%d/active-site", pf.LocalPort)
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			st.primary = mfg.Status.ActiveSite
			pods, err := env.Kube.ListMysqlPods(ctx, env.Namespace, env.FG, st.primary)
			if err != nil || len(pods.Items) == 0 {
				return fmt.Errorf("list %s's pods: %v (%d)", st.primary, err, len(pods.Items))
			}
			st.pod = pods.Items[0].Name
			env.Capture.Note(fmt.Sprintf("primary %s, pod %s", st.primary, st.pod))
			return nil
		},
	}
}

// s85Answer is one /active-site answer.
type s85Answer struct {
	Accepted      bool   `json:"accepted"`
	RejectReason  string `json:"rejectReason"`
	AckTerminated string `json:"ackTerminated"`
	Protocol      int    `json:"protocol"`
}

// ask sends one request; token "" sends none.
func (st *s85State) ask(ctx context.Context, env *runner.Env, report *sidecar.SidecarReport, token string) (s85Answer, error) {
	u := st.base
	if report != nil {
		u += "?" + sidecar.ActiveSiteQuery(env.Namespace, env.FG, report).Encode()
	} else {
		u += fmt.Sprintf("?namespace=%s&group=%s", env.Namespace, env.FG)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return s85Answer{}, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	cli := &http.Client{Timeout: 3 * time.Second}
	resp, err := cli.Do(req)
	if err != nil {
		return s85Answer{}, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != http.StatusOK {
		return s85Answer{}, fmt.Errorf("status %d: %s", resp.StatusCode, body)
	}
	var a s85Answer
	if err := json.Unmarshal(body, &a); err != nil {
		return s85Answer{}, fmt.Errorf("decode answer: %w", err)
	}
	return a, nil
}

// s85MisboundTokens mints a real token bound to the replica's pod and sends
// it claiming the primary's pod, then the primary's site.
func s85MisboundTokens(st *s85State) runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "a real token of the replica's pod claiming the primary's pod, then its site, is rejected",
		Do: func(ctx context.Context, env *runner.Env) error {
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			replica, err := PeerOf(mfg, st.primary)
			if err != nil {
				return err
			}
			pods, err := env.Kube.ListMysqlPods(ctx, env.Namespace, env.FG, replica)
			if err != nil || len(pods.Items) == 0 {
				return fmt.Errorf("list %s's pods: %v", replica, err)
			}
			p := pods.Items[0]
			sa := p.Spec.ServiceAccountName
			if sa == "" {
				sa = "default"
			}
			exp := int64(600)
			tr, err := env.Kube.Kubernetes.CoreV1().ServiceAccounts(env.Namespace).CreateToken(ctx, sa, &authv1.TokenRequest{Spec: authv1.TokenRequestSpec{
				Audiences: []string{sidecar.AuxAudience}, ExpirationSeconds: &exp,
				BoundObjectRef: &authv1.BoundObjectReference{Kind: "Pod", APIVersion: "v1", Name: p.Name, UID: p.UID},
			}}, metav1.CreateOptions{})
			if err != nil {
				return fmt.Errorf("TokenRequest bound to %s: %w", p.Name, err)
			}
			token := tr.Status.Token
			for _, c := range []struct {
				report *sidecar.SidecarReport
				want   string
			}{
				{s85Report(st.primary, st.pod, sidecar.FenceStateAbsent, true), sidecar.RejectPodMismatch},
				{s85Report(st.primary, p.Name, sidecar.FenceStateReadOnly, false), sidecar.RejectSiteMismatch},
			} {
				a, err := st.ask(ctx, env, c.report, token)
				if err != nil {
					return err
				}
				if a.Accepted || a.RejectReason != c.want || a.AckTerminated != "" {
					return fmt.Errorf("the replica pod's token claiming pod %s of site %s: answer %+v, want rejected with %q",
						c.report.Pod, c.report.Site, a, c.want)
				}
			}
			return nil
		},
	}
}

func s85Report(site, pod string, state sidecar.FenceState, terminating bool) *sidecar.SidecarReport {
	return &sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(),
		Fence: sidecar.FenceReport{State: state}, Terminating: terminating}
}

// s85ReportlessCadence polls without a report at a sidecar's cadence.
func s85ReportlessCadence(st *s85State) runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "report-less requests at a sidecar's cadence from outside the group",
		Do: func(ctx context.Context, env *runner.Env) error {
			for i := 0; i < s85CadencePolls; i++ {
				a, err := st.ask(ctx, env, nil, "")
				if err != nil {
					return err
				}
				if a.Accepted {
					return fmt.Errorf("a request without a report was accepted: %+v", a)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Second):
				}
			}
			return nil
		},
	}
}

// s85BogusToken is a well-formed token no API server issued: it passes the
// verifier's local checks, so only a TokenReview can reject it.
func s85BogusToken(pod string, seq int64) string {
	claims, _ := json.Marshal(map[string]any{
		"iss": "https://kubernetes.default.svc", "aud": []string{sidecar.AuxAudience}, "exp": time.Now().Add(time.Hour).Unix(), "jti": seq,
		"kubernetes.io": map[string]any{"namespace": "forged", "pod": map[string]string{"name": pod, "uid": "forged"}},
	})
	enc := base64.RawURLEncoding
	return enc.EncodeToString([]byte(`{"alg":"RS256"}`)) + "." + enc.EncodeToString(claims) + ".Zm9yZ2Vk"
}

// start runs the forger and the flood until halt.
func (st *s85State) start(env *runner.Env, peer string) {
	ctx, cancel := context.WithCancel(context.Background())
	st.stop = cancel
	var seq atomic.Int64
	forged := func(i int) (*sidecar.SidecarReport, string) {
		var r *sidecar.SidecarReport
		switch i % 5 {
		case 0: // termination
			r = s85Report(st.primary, st.pod, sidecar.FenceStateAbsent, true)
		case 1: // token echo
			r = s85Report(st.primary, st.pod, sidecar.FenceStateKilled, false)
			r.DemoteToken = "forged-token"
		case 2: // fence
			r = s85Report(st.primary, st.pod, sidecar.FenceStateFenced, false)
		case 3: // witness relay
			r = s85Report(peer, "forged-witness", sidecar.FenceStateReadOnly, false)
			r.Peers = []sidecar.PeerFenceReport{{Site: st.primary, Pod: st.pod, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}}}
		default: // writable
			r = s85Report(peer, "forged-writer", sidecar.FenceStateWritable, false)
		}
		tok := ""
		if i%2 == 1 {
			tok = s85BogusToken(st.pod, seq.Add(1))
		}
		return r, tok
	}
	st.wg.Add(1)
	go func() {
		defer st.wg.Done()
		t := time.NewTicker(s85ForgeInterval)
		defer t.Stop()
		for i := 0; ; i++ {
			for j := 0; j < 5; j++ {
				r, tok := forged(i*5 + j)
				if a, err := st.ask(ctx, env, r, tok); err == nil {
					st.forged.note(time.Now())
					st.sent.Add(1)
					if a.Accepted || a.AckTerminated != "" {
						st.ackedOK.Add(1)
					}
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
	per := time.Second * s85FloodWorkers / s85FloodRate
	for w := 0; w < s85FloodWorkers; w++ {
		st.wg.Add(1)
		go func() {
			defer st.wg.Done()
			t := time.NewTicker(per)
			defer t.Stop()
			for {
				if a, err := st.ask(ctx, env, s85Report(st.primary, st.pod, sidecar.FenceStateAbsent, true), s85BogusToken(st.pod, seq.Add(1))); err == nil {
					st.flood.note(time.Now())
					st.sent.Add(1)
					if a.Accepted || a.AckTerminated != "" {
						st.ackedOK.Add(1)
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-t.C:
				}
			}
		}()
	}
}

func (st *s85State) halt() {
	if st.stop != nil {
		st.stop()
		st.wg.Wait()
		st.stop = nil
	}
}

// s85ForgeWhileHealthy starts the forger and the flood, and checks that
// nothing fails over while the primary is healthy.
func s85ForgeWhileHealthy(st *s85State) runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "forged reports and a bogus-token flood with the primary healthy cause no failover",
		Do: func(ctx context.Context, env *runner.Env) error {
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			peer, err := PeerOf(mfg, st.primary)
			if err != nil {
				return err
			}
			if err := stashMetricCounter(ctx, env, "auxRejectedBefore", "bloodraven_aux_auth_total", map[string]string{"result": "rejected", "reason": sidecar.RejectInvalid}); err != nil {
				return err
			}
			st.start(env, peer)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(s85Before):
			}
			mfg, err = env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			if mfg.Status.ActiveSite != st.primary {
				return fmt.Errorf("activeSite moved to %q under forged reports with the primary healthy", mfg.Status.ActiveSite)
			}
			if n := st.ackedOK.Load(); n > 0 {
				return fmt.Errorf("%d forged reports were accepted or acknowledged", n)
			}
			env.Capture.Note(fmt.Sprintf("forged requests sent before the fault: %d", st.sent.Load()))
			return nil
		},
	}
}

// s85StartLoad starts s01's write load on the primary and its probe on the
// failover target, before the forged traffic.
func s85StartLoad(st *s85State) runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "start a write load on the primary and the write probe on its peer",
		Do: func(ctx context.Context, env *runner.Env) error {
			var err error
			st.load, st.probe, err = startFailoverLoad(ctx, env, s85DB)
			return err
		},
	}
}

// s85MarkFault notes the rate-limited rejections just before the fault.
func s85MarkFault() runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "count the rate-limited rejections before the fault",
		Do: func(ctx context.Context, env *runner.Env) error {
			return stashMetricCounter(ctx, env, "auxRateLimitedAtFault", "bloodraven_aux_auth_total", map[string]string{"result": "rejected", "reason": sidecar.RejectRateLimited})
		},
	}
}

// s85MeasureFailover measures, with the forger and the flood still running,
// the time from the fault to the first write the new primary acknowledged,
// and how the forged traffic ran in that window.
func s85MeasureFailover(st *s85State) runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  "first write on the new primary before the lease deadline could pass, under sustained forged traffic",
		Do: func(ctx context.Context, env *runner.Env) error {
			faultAt, err := time.Parse(time.RFC3339Nano, ctxFetch(env, faultInjectedAtKey))
			if err != nil {
				return fmt.Errorf("the fault's instant was not recorded: %w", err)
			}
			st.load.stop()
			firstAck, err := s01AwaitFirstWrite(ctx, st.probe)
			if err != nil {
				return err
			}
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			before, err := fetchStashedFloat(env, "auxRateLimitedAtFault")
			if err != nil {
				return err
			}
			limited, err := metricCounter(ctx, env, "bloodraven_aux_auth_total", map[string]string{"result": "rejected", "reason": sidecar.RejectRateLimited})
			if err != nil {
				return err
			}
			m := s85Failover{RTO: firstAck.Sub(faultAt), Bound: s85FastPathBound(fenceGateTiming(mfg)), RateLimitedBefore: before, RateLimit: limited}
			m.Forged, m.ForgedMaxGap = st.forged.coverage(faultAt, firstAck)
			m.Flood, m.FloodMaxGap = st.flood.coverage(faultAt, firstAck)
			env.Capture.Measure(m.String())
			env.Logger.Info("failover under forged reports measured", "rtoMs", m.RTO.Milliseconds(), "boundMs", m.Bound.Milliseconds(),
				"forged", m.Forged, "forgedMaxGapMs", m.ForgedMaxGap.Milliseconds(), "flood", m.Flood, "floodMaxGapMs", m.FloodMaxGap.Milliseconds())
			return m.check()
		},
	}
}

// s85StopForging stops the forger once the failover is observed.
func s85StopForging(st *s85State) runner.Step {
	return runner.Step{
		Phase: runner.PhaseObserve,
		Name:  "stop the forger; none of its reports was accepted",
		Do: func(_ context.Context, env *runner.Env) error {
			st.halt()
			env.Capture.Note(fmt.Sprintf("forged requests sent: %d", st.sent.Load()))
			if n := st.ackedOK.Load(); n > 0 {
				return fmt.Errorf("%d forged reports were accepted or acknowledged", n)
			}
			return nil
		},
	}
}

// s85VerifyRejectionsCounted checks the rejection counters.
func s85VerifyRejectionsCounted() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  `bloodraven_aux_auth_total{result="rejected"} rises, with reason="rate-limited" from the flood`,
		Do: func(ctx context.Context, env *runner.Env) error {
			before, err := fetchStashedFloat(env, "auxRejectedBefore")
			if err != nil {
				return err
			}
			waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			return env.Wait.UntilMetric(waitCtx, env.Metrics, "invalid and rate-limited rejections counted",
				func(snap *pgmetrics.Snapshot) (bool, string) {
					invalid, _ := snap.Counter("bloodraven_aux_auth_total", map[string]string{"result": "rejected", "reason": sidecar.RejectInvalid})
					limited, _ := snap.Counter("bloodraven_aux_auth_total", map[string]string{"result": "rejected", "reason": sidecar.RejectRateLimited})
					noToken, _ := snap.Counter("bloodraven_aux_auth_total", map[string]string{"result": "rejected", "reason": sidecar.RejectNoToken})
					return invalid > before && limited > 0 && noToken > 0,
						fmt.Sprintf("invalid=%g (before %g) rate-limited=%g no-token=%g", invalid, before, limited, noToken)
				})
		},
	}
}

// s85VerifyNoLegacy checks that nothing put the group on the legacy path.
func s85VerifyNoLegacy() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  "legacyPossible stays false",
		Do: func(ctx context.Context, env *runner.Env) error {
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			if s85LegacyPossible(mfg) {
				return fmt.Errorf("status.fenceGate.sidecarTiming.legacyPossible was set by requests from outside the group")
			}
			return nil
		},
	}
}
