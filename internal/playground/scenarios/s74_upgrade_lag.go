package scenarios

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brmysql "github.com/shipstream/bloodraven/internal/mysql"
	pglogs "github.com/shipstream/bloodraven/internal/playground/logs"
	pgmysql "github.com/shipstream/bloodraven/internal/playground/mysql"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

const (
	// s74LagHoldSeconds exceeds ExecuteHandoff's 30s PreFenceCatchUp budget
	// and WaitForRelayLogDrain's 30s timeout: HEAD refuses pre-fence without
	// fencing the source, while a #202-style handoff times out its relay-log
	// drain and promotes early with missing acknowledged writes.
	s74LagHoldSeconds = 45
	// s74LagReleaseSeconds fits comfortably inside both 30s handoff catch-up
	// budgets while holding the candidate ~10s behind the fenced source so
	// post-fence catch-up waits for real acknowledged writes to apply.
	s74LagReleaseSeconds = 10
	s74LagPollInterval   = 250 * time.Millisecond
	s74LagRefusalTimeout = 5 * time.Minute
)

// s74LagRefusal records a pre-fence catch-up refusal logged by the upgraded
// operator for the playground group's lagging candidate.
type s74LagRefusal struct {
	At                  time.Time `json:"at"`
	Error               string    `json:"error"`
	MissingTransactions int64     `json:"missingTransactions,omitempty"`
	SourceWritableAfter bool      `json:"sourceWritableAfter"`
	SeqAtRefusal        int       `json:"seqAtRefusal,omitempty"`
	AckSeqAfterRefusal  int       `json:"ackSeqAfterRefusal,omitempty"`
	FreshAckAfter       bool      `json:"freshAckAfter"`
}

// s74HandoffLogEvent is one fenced or caught-up structured log line emitted by
// the upgraded operator's maintenance handoff for the playground group.
type s74HandoffLogEvent struct {
	At         time.Time `json:"at"`
	SourceGtid string    `json:"sourceGtid"`
}

// s74CausalFenceSample proves a lower bound on candidate lag at the fence by
// reading the frozen source (F, S_ids), then the candidate (C, R, C_ids), and
// rechecking the source is still super_read_only with unchanged F.
type s74CausalFenceSample struct {
	FenceEpoch                 int       `json:"fenceEpoch,omitempty"`
	BeforeSourceReadAt         time.Time `json:"beforeSourceReadAt"`
	AfterSourceReadAt          time.Time `json:"afterSourceReadAt"`
	AfterCandidateReadAt       time.Time `json:"afterCandidateReadAt"`
	AfterSourceRecheckAt       time.Time `json:"afterSourceRecheckAt"`
	SourceSite                 string    `json:"sourceSite"`
	CandidateSite              string    `json:"candidateSite"`
	SourceServerUUID           string    `json:"sourceServerUUID"`
	CandidateServerUUID        string    `json:"candidateServerUUID"`
	FencedSourceGtid           string    `json:"fencedSourceGtid"`
	CandidateExecutedGtid      string    `json:"candidateExecutedGtid"`
	CandidateRetrievedGtid     string    `json:"candidateRetrievedGtid"`
	MissingTransactions        int64     `json:"missingTransactions"`
	ExtraTransactions          int64     `json:"extraTransactions"`
	ReceivedBacklogTx          int64     `json:"receivedBacklogTx"`
	UnreceivedTx               int64     `json:"unreceivedTx"`
	SecondsBehindSource        *int64    `json:"secondsBehindSource,omitempty"`
	SourceDelaySeconds         int64     `json:"sourceDelaySeconds"`
	SourceRowCount             int       `json:"sourceRowCount"`
	CandidateRowCount          int       `json:"candidateRowCount"`
	MissingRunIDs              []int     `json:"missingRunIDs,omitempty"`
	WitnessAckIDs              []int     `json:"witnessAckIDs,omitempty"`
	UnchangedAfterCandidateEnd bool      `json:"unchangedAfterCandidateEnd"`
}

// s74LagReport captures the full lagging-follower handoff experiment state for
// verification and upgrade-client.json.
type s74LagReport struct {
	SourceSite              string                 `json:"sourceSite,omitempty"`
	CandidateSite           string                 `json:"candidateSite,omitempty"`
	ExpectedSourceHost      string                 `json:"expectedSourceHost,omitempty"`
	SourcePodUIDBefore      string                 `json:"sourcePodUIDBefore,omitempty"`
	CandidatePodUIDBefore   string                 `json:"candidatePodUIDBefore,omitempty"`
	CandidatePodUIDAfter    string                 `json:"candidatePodUIDAfter,omitempty"`
	SourceServerUUID        string                 `json:"sourceServerUUID,omitempty"`
	CandidateServerUUID     string                 `json:"candidateServerUUID,omitempty"`
	HoldDelaySeconds        int                    `json:"holdDelaySeconds,omitempty"`
	ReleaseDelaySeconds     int                    `json:"releaseDelaySeconds,omitempty"`
	MutationAttempted       bool                   `json:"mutationAttempted,omitempty"`
	SQLStopAttempted        bool                   `json:"sqlStopAttempted,omitempty"`
	ArmedAt                 *time.Time             `json:"armedAt,omitempty"`
	PersistenceVerifiedAt   *time.Time             `json:"persistenceVerifiedAt,omitempty"`
	PersistedDelaySeconds   int64                  `json:"persistedDelaySeconds,omitempty"`
	EarlyFenceObserved      bool                   `json:"earlyFenceObserved,omitempty"`
	EarlyFenceAt            *time.Time             `json:"earlyFenceAt,omitempty"`
	PreFenceRefusals        []s74LagRefusal        `json:"preFenceRefusals,omitempty"`
	ReleasedAt              *time.Time             `json:"releasedAt,omitempty"`
	ReleasedDelaySeconds    int64                  `json:"releasedDelaySeconds,omitempty"`
	FencedLogEvents         []s74HandoffLogEvent   `json:"fencedLogEvents,omitempty"`
	CaughtUpLogEvents       []s74HandoffLogEvent   `json:"caughtUpLogEvents,omitempty"`
	MatchedFencedLog        *s74HandoffLogEvent    `json:"matchedFencedLog,omitempty"`
	MatchedCaughtUpLog      *s74HandoffLogEvent    `json:"matchedCaughtUpLog,omitempty"`
	FencedToCaughtUpMs      *int64                 `json:"fencedToCaughtUpMs,omitempty"`
	PromotionTarget         string                 `json:"promotionTarget,omitempty"`
	PromotionGtidExecuted   string                 `json:"promotionGtidExecuted,omitempty"`
	FencedLogsBeforeRelease int                    `json:"fencedLogsBeforeRelease,omitempty"`
	CausalFenceSample       *s74CausalFenceSample  `json:"causalFenceSample,omitempty"`
	CausalFenceSamples      []s74CausalFenceSample `json:"causalFenceSamples,omitempty"`
	CausalSampleAttempts    int                    `json:"causalSampleAttempts,omitempty"`
	CausalSampleFailures    int                    `json:"causalSampleFailures,omitempty"`
	LastCausalSampleError   string                 `json:"lastCausalSampleError,omitempty"`
	ControllerError         string                 `json:"controllerError,omitempty"`
}

// s74HandoffLogAcc retains matched handoff log events incrementally so they
// cannot be lost if the tailer's bounded ring buffer wraps.
type s74HandoffLogAcc struct {
	seen     map[string]bool
	lastTS   time.Time
	refusals []s74LagRefusal
	fenced   []s74HandoffLogEvent
	caughtUp []s74HandoffLogEvent
}

func newS74HandoffLogAcc() *s74HandoffLogAcc {
	return &s74HandoffLogAcc{seen: map[string]bool{}}
}

func (a *s74HandoffLogAcc) ingest(lines []pglogs.Match, fgKey, candidate string, since time.Time) {
	if a.seen == nil {
		a.seen = map[string]bool{}
	}
	for _, m := range lines {
		if !since.IsZero() && m.Time.Before(since) {
			continue
		}
		if !a.lastTS.IsZero() && m.Time.Before(a.lastTS) {
			continue
		}
		if m.Time.After(a.lastTS) {
			a.lastTS = m.Time
		}
		// Fast prefilter before JSON/slog token parsing (avoids reparsing the
		// entire 8k-line ring buffer every 250ms).
		if !strings.Contains(m.Line, "maintenance handoff") {
			continue
		}
		fields, ok := pglogs.Fields(m.Line)
		if !ok {
			continue
		}
		if fields["fg"] != fgKey || fields["candidate"] != candidate {
			continue
		}
		msg := fields["msg"]
		dedupKey := m.Time.UTC().Format(time.RFC3339Nano) + "|" + msg + "|" + fields["sourceGtid"] + "|" + fields["error"]
		if a.seen[dedupKey] {
			continue
		}
		a.seen[dedupKey] = true

		switch msg {
		case "maintenance handoff refused; source not fenced":
			errText := fields["error"]
			if strings.Contains(errText, "did not reach the source GTID set before fencing") {
				if n, ok := s74ParseMissingTxCount(errText); ok && n > 0 {
					a.refusals = append(a.refusals, s74LagRefusal{
						At:                  m.Time.UTC(),
						Error:               errText,
						MissingTransactions: n,
					})
				}
			}
		case "maintenance handoff: fenced source":
			if gtid := strings.TrimSpace(fields["sourceGtid"]); gtid != "" {
				a.fenced = append(a.fenced, s74HandoffLogEvent{At: m.Time.UTC(), SourceGtid: gtid})
			}
		case "maintenance handoff: candidate caught up to fenced source":
			if gtid := strings.TrimSpace(fields["sourceGtid"]); gtid != "" {
				a.caughtUp = append(a.caughtUp, s74HandoffLogEvent{At: m.Time.UTC(), SourceGtid: gtid})
			}
		}
	}
}

type s74LagController struct {
	env    *runner.Env
	run    *s74Run
	tailer *pglogs.Tailer
	logAcc *s74HandoffLogAcc

	mu     sync.Mutex
	report s74LagReport
	err    error

	cancel context.CancelFunc
	done   chan struct{}
}

func s74SelectLagSites(fg *v1beta1.MysqlFailoverGroup, base pacedGroupSample) (source, candidate, sourcePodUID, candidatePodUID string, err error) {
	source = fg.Status.ActiveSite
	if source == "" {
		return "", "", "", "", fmt.Errorf("group %s has no activeSite before upgrade", fg.Name)
	}
	var candidates []string
	for _, s := range fg.Spec.Sites {
		if s.Name == source {
			continue
		}
		if s.EffectiveRole() == v1beta1.SiteRolePrimaryCandidate {
			candidates = append(candidates, s.Name)
		}
	}
	if len(candidates) != 1 {
		return "", "", "", "", fmt.Errorf("group %s has %d non-active PrimaryCandidate sites (%v), want exactly 1", fg.Name, len(candidates), candidates)
	}
	candidate = candidates[0]
	if len(base.Pods[source]) != 1 || len(base.Pods[candidate]) != 1 {
		return "", "", "", "", fmt.Errorf("group %s pods before upgrade: %s=%d, %s=%d (want 1 each)",
			fg.Name, source, len(base.Pods[source]), candidate, len(base.Pods[candidate]))
	}
	return source, candidate, base.Pods[source][0].UID, base.Pods[candidate][0].UID, nil
}

// s74ArmLag applies the initial SOURCE_DELAY=45s on the playground group's
// promotable standby after baseline health and writer startup, right before
// the upgrade starts. Cleanup responsibility is registered before the first
// mutating SQL statement so any subsequent failure restores replication.
func s74ArmLag(ctx context.Context, env *runner.Env, run *s74Run) error {
	fg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
	if err != nil {
		return fmt.Errorf("read %s before arming lag: %w", env.FG, err)
	}
	source, candidate, sourceUID, candidateUID, err := s74SelectLagSites(fg, run.base.Groups[env.FG])
	if err != nil {
		return err
	}
	expectedSource := playgroundInternalSiteHost(env.FG, source, env.Namespace)

	srcClient, err := pgmysql.Open(ctx, env.Kube, env.Namespace, env.FG, source, env.Creds)
	if err != nil {
		return fmt.Errorf("open pre-upgrade source %s: %w", source, err)
	}
	defer func() { _ = srcClient.Close() }()
	candClient, err := pgmysql.Open(ctx, env.Kube, env.Namespace, env.FG, candidate, env.Creds)
	if err != nil {
		return fmt.Errorf("open pre-upgrade candidate %s: %w", candidate, err)
	}
	defer func() { _ = candClient.Close() }()

	srcUUID, err := s74QueryServerUUID(ctx, srcClient)
	if err != nil {
		return fmt.Errorf("read source %s server_uuid: %w", source, err)
	}
	ro, err := srcClient.ReadOnly(ctx)
	if err != nil {
		return fmt.Errorf("read source %s read_only: %w", source, err)
	}
	sro, err := srcClient.SuperReadOnly(ctx)
	if err != nil {
		return fmt.Errorf("read source %s super_read_only: %w", source, err)
	}
	if ro || sro {
		return fmt.Errorf("pre-upgrade source %s is read-only (read_only=%t super_read_only=%t)", source, ro, sro)
	}

	candUUID, err := s74QueryServerUUID(ctx, candClient)
	if err != nil {
		return fmt.Errorf("read candidate %s server_uuid: %w", candidate, err)
	}
	candRO, hasChannel, initialDelay, err := s70ReplicaDelay(ctx, candClient)
	if err != nil {
		return fmt.Errorf("read candidate %s initial delay: %w", candidate, err)
	}
	if !candRO || !hasChannel {
		return fmt.Errorf("pre-upgrade candidate %s is not a read-only replica (read_only=%t hasChannel=%t)", candidate, candRO, hasChannel)
	}
	if initialDelay != 0 {
		return fmt.Errorf("pre-upgrade candidate %s already has SOURCE_DELAY=%d (want 0)", candidate, initialDelay)
	}
	rs, err := candClient.ShowReplicaStatus(ctx)
	if err != nil {
		return fmt.Errorf("show replica status on candidate %s: %w", candidate, err)
	}
	if !rs.Configured || !rs.IORunning || !rs.SQLRunning || canonicalMySQLHost(rs.SourceHost) != expectedSource {
		return fmt.Errorf("pre-upgrade candidate %s is not replicating cleanly from %s (status=%+v)", candidate, expectedSource, rs)
	}

	// Register cleanup ownership BEFORE the first mutating SQL statement so any
	// failure below (verify, status wait, or upgrade abort) restores the site.
	run.lag = &s74LagController{
		env:    env,
		run:    run,
		logAcc: newS74HandoffLogAcc(),
		report: s74LagReport{
			SourceSite:            source,
			CandidateSite:         candidate,
			ExpectedSourceHost:    expectedSource,
			SourcePodUIDBefore:    sourceUID,
			CandidatePodUIDBefore: candidateUID,
			SourceServerUUID:      srcUUID,
			CandidateServerUUID:   candUUID,
			HoldDelaySeconds:      s74LagHoldSeconds,
			ReleaseDelaySeconds:   s74LagReleaseSeconds,
			MutationAttempted:     true,
		},
	}

	if err := s74SetSQLDelay(ctx, candClient, s74LagHoldSeconds, func() {
		run.lag.mu.Lock()
		run.lag.report.SQLStopAttempted = true
		run.lag.mu.Unlock()
	}); err != nil {
		return fmt.Errorf("arm SOURCE_DELAY=%ds on %s: %w", s74LagHoldSeconds, candidate, err)
	}
	candRO, hasChannel, armedDelay, err := s70ReplicaDelay(ctx, candClient)
	if err != nil {
		return fmt.Errorf("verify SOURCE_DELAY=%ds on %s: %w", s74LagHoldSeconds, candidate, err)
	}
	if !candRO || !hasChannel || armedDelay != s74LagHoldSeconds {
		return fmt.Errorf("candidate %s delay after arm = %d (ro=%t channel=%t), want %d", candidate, armedDelay, candRO, hasChannel, s74LagHoldSeconds)
	}
	rs, err = candClient.ShowReplicaStatus(ctx)
	if err != nil || !rs.IORunning || !rs.SQLRunning {
		return fmt.Errorf("candidate %s replication threads not running after arming delay (status=%+v, err=%v)", candidate, rs, err)
	}

	// Wait for the pre-upgrade operator to publish candidate replication as
	// running after the brief SQL thread bounce so baseline status stays clean.
	if err := waitOperatorSeesReplicating(ctx, env, candidate, 6*time.Second, 90*time.Second); err != nil {
		return fmt.Errorf("operator did not see %s replicating after arming SOURCE_DELAY=%ds: %w", candidate, s74LagHoldSeconds, err)
	}

	armedAt := time.Now().UTC()
	run.lag.mu.Lock()
	run.lag.report.ArmedAt = &armedAt
	run.lag.mu.Unlock()
	env.Capture.Measure(fmt.Sprintf("armed SOURCE_DELAY=%ds on %s (source=%s, server_uuid=%s) before upgrade",
		s74LagHoldSeconds, candidate, source, candUUID))
	return nil
}

// s74SetSQLDelay changes SOURCE_DELAY on a read-only replica by stopping only
// the SQL thread on a pinned connection, leaving the IO receiver running.
// If CHANGE or START fails, recovery restarts SQL_THREAD on a fresh pooled
// connection with an independent bounded context and joins any recovery error.
func s74SetSQLDelay(ctx context.Context, c *pgmysql.SiteClient, seconds int, onStopAttempt func()) (retErr error) {
	connCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	conn, err := c.DB.Conn(connCtx)
	if err != nil {
		return fmt.Errorf("pin mysql connection: %w", err)
	}
	defer func() { _ = conn.Close() }()

	if onStopAttempt != nil {
		onStopAttempt()
	}
	if _, err := conn.ExecContext(connCtx, "STOP REPLICA SQL_THREAD"); err != nil {
		return fmt.Errorf("STOP REPLICA SQL_THREAD: %w", err)
	}
	sqlStopped := true
	defer func() {
		if !sqlStopped {
			return
		}
		// Use a fresh pooled connection (not the possibly failed pinned conn)
		// and a bounded independent context so cancellation cannot skip restart.
		rCtx, rCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer rCancel()
		ro, hasCh, _, rerr := s70ReplicaDelay(rCtx, c)
		if rerr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("recovery probe after partial SQL delay change: %w", rerr))
			return
		}
		if ro && hasCh {
			if _, serr := c.DB.ExecContext(rCtx, "START REPLICA SQL_THREAD"); serr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("recovery START REPLICA SQL_THREAD: %w", serr))
			}
		}
	}()

	if _, err := conn.ExecContext(connCtx, fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_DELAY = %d", seconds)); err != nil {
		return fmt.Errorf("CHANGE REPLICATION SOURCE TO SOURCE_DELAY = %d: %w", seconds, err)
	}
	if _, err := conn.ExecContext(connCtx, "START REPLICA SQL_THREAD"); err != nil {
		return fmt.Errorf("START REPLICA SQL_THREAD: %w", err)
	}
	sqlStopped = false
	return nil
}

func (lc *s74LagController) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	lc.cancel = cancel
	lc.done = make(chan struct{})

	// Follow only the upgraded operator pod (running run.targetImage), starting
	// from run.upgradeAt so v1.7.0 logs can never match.
	targetImage := lc.run.targetImage
	tailer := pglogs.New(pglogs.Source{
		Namespace: lc.env.OperatorNS(),
		Container: pacedOperatorContainer,
		SinceTime: lc.run.upgradeAt,
		Resolve: func(rctx context.Context) (string, error) {
			return s74ResolveUpgradedOperatorPod(rctx, lc.env, targetImage)
		},
	}, 8192)
	lc.tailer = tailer
	tailer.Start(ctx, lc.env.Kube)

	go func() {
		defer close(lc.done)
		err := lc.loop(ctx)
		if err != nil && ctx.Err() == nil {
			lc.mu.Lock()
			lc.err = err
			lc.report.ControllerError = err.Error()
			lc.mu.Unlock()
		}
	}()
}

func (lc *s74LagController) Stop() {
	if lc == nil || lc.cancel == nil {
		return
	}
	lc.cancel()
	<-lc.done
}

// DrainLogs gives the operator log tailer a short window to deliver the
// caught-up log line matching the captured causal fence sample before Stop().
func (lc *s74LagController) DrainLogs(ctx context.Context) {
	if lc == nil || lc.tailer == nil {
		return
	}
	fgKey := lc.env.Namespace + "/" + lc.env.FG
	lc.mu.Lock()
	candidate := lc.report.CandidateSite
	sample := lc.report.CausalFenceSample
	lc.mu.Unlock()

	deadline := time.Now().Add(5 * time.Second)
	for {
		lc.syncLogs(fgKey, candidate)
		lc.mu.Lock()
		caughtUpEvs := append([]s74HandoffLogEvent(nil), lc.report.CaughtUpLogEvents...)
		lc.mu.Unlock()

		matched := sample == nil
		if sample != nil {
			for _, ev := range caughtUpEvs {
				if ok, err := s74GTIDEqual(ev.SourceGtid, sample.FencedSourceGtid); err == nil && ok {
					matched = true
					break
				}
			}
		}
		if matched || time.Now().After(deadline) || ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (lc *s74LagController) syncLogs(fgKey, candidate string) (refusals []s74LagRefusal, fenced []s74HandoffLogEvent, caughtUp []s74HandoffLogEvent) {
	if lc.tailer == nil {
		return nil, nil, nil
	}
	lines := lc.tailer.Snapshot()
	lc.mu.Lock()
	defer lc.mu.Unlock()
	if lc.logAcc == nil {
		lc.logAcc = newS74HandoffLogAcc()
	}
	lc.logAcc.ingest(lines, fgKey, candidate, lc.run.upgradeAt)
	lc.report.FencedLogEvents = append([]s74HandoffLogEvent(nil), lc.logAcc.fenced...)
	lc.report.CaughtUpLogEvents = append([]s74HandoffLogEvent(nil), lc.logAcc.caughtUp...)
	return append([]s74LagRefusal(nil), lc.logAcc.refusals...),
		append([]s74HandoffLogEvent(nil), lc.logAcc.fenced...),
		append([]s74HandoffLogEvent(nil), lc.logAcc.caughtUp...)
}

func (lc *s74LagController) Err() error {
	if lc == nil {
		return nil
	}
	lc.mu.Lock()
	defer lc.mu.Unlock()
	return lc.err
}

func (lc *s74LagController) Snapshot() s74LagReport {
	if lc == nil {
		return s74LagReport{}
	}
	lc.mu.Lock()
	defer lc.mu.Unlock()
	cp := lc.report
	cp.PreFenceRefusals = append([]s74LagRefusal(nil), lc.report.PreFenceRefusals...)
	cp.FencedLogEvents = append([]s74HandoffLogEvent(nil), lc.report.FencedLogEvents...)
	cp.CaughtUpLogEvents = append([]s74HandoffLogEvent(nil), lc.report.CaughtUpLogEvents...)
	if len(lc.report.CausalFenceSamples) > 0 {
		cp.CausalFenceSamples = make([]s74CausalFenceSample, len(lc.report.CausalFenceSamples))
		for i, s := range lc.report.CausalFenceSamples {
			s.MissingRunIDs = append([]int(nil), s.MissingRunIDs...)
			s.WitnessAckIDs = append([]int(nil), s.WitnessAckIDs...)
			cp.CausalFenceSamples[i] = s
		}
	}
	if lc.report.CausalFenceSample != nil {
		s := *lc.report.CausalFenceSample
		s.MissingRunIDs = append([]int(nil), s.MissingRunIDs...)
		s.WitnessAckIDs = append([]int(nil), s.WitnessAckIDs...)
		cp.CausalFenceSample = &s
	}
	return cp
}

func s74ResolveUpgradedOperatorPod(ctx context.Context, env *runner.Env, targetImage string) (string, error) {
	pods, err := env.Kube.Kubernetes.CoreV1().Pods(env.OperatorNS()).List(ctx, metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/name=bloodraven,app.kubernetes.io/instance=bloodraven",
	})
	if err != nil {
		return "", err
	}
	var fallback string
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning {
			continue
		}
		for _, c := range p.Spec.Containers {
			if c.Name != pacedOperatorContainer {
				continue
			}
			if targetImage != "" && c.Image != targetImage {
				continue
			}
			for _, cond := range p.Status.Conditions {
				if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
					return p.Name, nil
				}
			}
			if fallback == "" {
				fallback = p.Name
			}
		}
	}
	if fallback != "" {
		return fallback, nil
	}
	return "", fmt.Errorf("no running upgraded operator pod found (image=%q)", targetImage)
}

func (lc *s74LagController) openSiteClientWithRetry(ctx context.Context, site string, timeout time.Duration) (*pgmysql.SiteClient, error) {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		oCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		c, err := pgmysql.Open(oCtx, lc.env.Kube, lc.env.Namespace, lc.env.FG, site, lc.env.Creds)
		cancel()
		if err == nil {
			return c, nil
		}
		lastErr = err
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("open %s within %s: %w", site, timeout, lastErr)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func (lc *s74LagController) loop(ctx context.Context) error {
	lc.mu.Lock()
	source := lc.report.SourceSite
	candidate := lc.report.CandidateSite
	expectedSource := lc.report.ExpectedSourceHost
	candUIDBefore := lc.report.CandidatePodUIDBefore
	srcUUID := lc.report.SourceServerUUID
	candUUID := lc.report.CandidateServerUUID
	lc.mu.Unlock()

	// Phase 1: wait for candidate's pod to be replaced during playground's roll.
	newCandUID, err := lc.waitCandidatePodReplaced(ctx, candidate, candUIDBefore)
	if err != nil {
		return err
	}
	lc.mu.Lock()
	lc.report.CandidatePodUIDAfter = newCandUID
	lc.mu.Unlock()

	srcClient, err := lc.openSiteClientWithRetry(ctx, source, time.Minute)
	if err != nil {
		return fmt.Errorf("open source %s after candidate roll: %w", source, err)
	}
	defer func() { _ = srcClient.Close() }()

	candClient, err := lc.openSiteClientWithRetry(ctx, candidate, time.Minute)
	if err != nil {
		return fmt.Errorf("open replaced candidate %s: %w", candidate, err)
	}
	defer func() { _ = candClient.Close() }()

	if err := lc.verifyDelayPersisted(ctx, candClient, candidate, candUUID, expectedSource); err != nil {
		return err
	}
	persistedAt := time.Now().UTC()
	lc.mu.Lock()
	lc.report.PersistenceVerifiedAt = &persistedAt
	lc.report.PersistedDelaySeconds = s74LagHoldSeconds
	lc.mu.Unlock()
	lc.env.Capture.Measure(fmt.Sprintf("verified SOURCE_DELAY=%ds persisted across %s pod replacement (uid %s -> %s)",
		s74LagHoldSeconds, candidate, candUIDBefore, newCandUID))

	// Phase 2: observe pre-fence refusal (while watching for an early fence,
	// which happens on a #202-style handoff).
	fgKey := lc.env.Namespace + "/" + lc.env.FG
	refusalDeadline := time.Now().Add(s74LagRefusalTimeout)
	earlyFence := false
	lastCRCheck := time.Time{}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		refusals, fencedEvs, _ := lc.syncLogs(fgKey, candidate)

		// Detect an early fence either from operator logs (fenced before any
		// pre-fence refusal) or from live MySQL super_read_only.
		logEarlyFence := len(fencedEvs) > 0 && (len(refusals) == 0 || fencedEvs[0].At.Before(refusals[0].At))
		probeCtx, probeCancel := context.WithTimeout(ctx, 4*time.Second)
		sro, sroErr := srcClient.SuperReadOnly(probeCtx)
		probeCancel()
		if logEarlyFence || (sroErr == nil && sro && len(refusals) == 0) {
			if !earlyFence {
				now := time.Now().UTC()
				if logEarlyFence {
					now = fencedEvs[0].At
				}
				earlyFence = true
				lc.mu.Lock()
				lc.report.EarlyFenceObserved = true
				lc.report.EarlyFenceAt = &now
				lc.mu.Unlock()
				lc.env.Capture.Note(fmt.Sprintf("early fence observed on %s before any pre-fence refusal at %s", source, now.Format(time.RFC3339Nano)))
			}
			lc.tryCaptureCausalSample(ctx, srcClient, candClient, source, candidate, srcUUID, candUUID, expectedSource, 1)
			// Never lower SOURCE_DELAY after an early fence; stay in observation
			// mode until promotion or rollout failure.
			break
		}

		// Also notice if activeSite already moved before any refusal (e.g. an
		// instant early promotion before our 250ms probe saw super_read_only).
		if len(refusals) == 0 && time.Since(lastCRCheck) >= time.Second {
			lastCRCheck = time.Now()
			crCtx, crCancel := context.WithTimeout(ctx, 4*time.Second)
			fg, fgErr := lc.env.Kube.GetMFGNamed(crCtx, lc.env.Namespace, lc.env.FG)
			crCancel()
			if fgErr == nil && fg.Status.ActiveSite != "" && fg.Status.ActiveSite != source {
				now := time.Now().UTC()
				earlyFence = true
				lc.mu.Lock()
				lc.report.EarlyFenceObserved = true
				lc.report.EarlyFenceAt = &now
				lc.mu.Unlock()
				lc.env.Capture.Note(fmt.Sprintf("activeSite flipped to %s before any pre-fence refusal", fg.Status.ActiveSite))
				break
			}
		}

		// Once we have a pre-fence refusal, verify source stayed writable and
		// a newly started client write ACKs after the refusal, then release
		// SOURCE_DELAY 45 -> 10 once.
		if len(refusals) > 0 {
			if err := lc.verifyRefusalAndRelease(ctx, srcClient, candClient, source, candidate, refusals); err != nil {
				return err
			}
			break
		}

		if time.Now().After(refusalDeadline) {
			return fmt.Errorf("timed out after %s waiting for pre-fence handoff refusal on %s (candidate=%s, SOURCE_DELAY=%ds)",
				s74LagRefusalTimeout, fgKey, candidate, s74LagHoldSeconds)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s74LagPollInterval):
		}
	}

	// Phase 3 (or early-fence observation): poll source for super_read_only to
	// capture causal post-fence lag samples per fence episode (so a rollback +
	// retry captures the retry's sample independently even if GTID is unchanged),
	// and keep ingesting handoff logs until Stop() is called.
	fenceEpoch := 0
	prevFenced := earlyFence
	if earlyFence {
		fenceEpoch = 1
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		lc.syncLogs(fgKey, candidate)

		probeCtx, probeCancel := context.WithTimeout(ctx, 4*time.Second)
		sro, sroErr := srcClient.SuperReadOnly(probeCtx)
		probeCancel()
		if sroErr == nil {
			if sro {
				if !prevFenced {
					fenceEpoch++
					prevFenced = true
				}
				lc.tryCaptureCausalSample(ctx, srcClient, candClient, source, candidate, srcUUID, candUUID, expectedSource, fenceEpoch)
			} else {
				prevFenced = false
			}
		}

		if earlyFence {
			crCtx, crCancel := context.WithTimeout(ctx, 4*time.Second)
			fg, fgErr := lc.env.Kube.GetMFGNamed(crCtx, lc.env.Namespace, lc.env.FG)
			crCancel()
			if fgErr == nil && fg.Status.ActiveSite != "" && fg.Status.ActiveSite != source {
				return fmt.Errorf("early promotion of %s occurred before any pre-fence refusal (activeSite=%s, expected refusal while SOURCE_DELAY=%ds)",
					candidate, fg.Status.ActiveSite, s74LagHoldSeconds)
			}
		}

		interval := s74LagPollInterval
		if earlyFence {
			interval = time.Second
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval):
		}
	}
}

func (lc *s74LagController) waitCandidatePodReplaced(ctx context.Context, candidate, uidBefore string) (string, error) {
	for {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		listCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		pods, err := lc.env.Kube.ListMysqlPods(listCtx, lc.env.Namespace, lc.env.FG, candidate)
		cancel()
		if err == nil && len(pods.Items) == 1 {
			p := &pods.Items[0]
			ready := false
			for _, c := range p.Status.Conditions {
				if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
					ready = true
				}
			}
			if string(p.UID) != uidBefore && ready && p.DeletionTimestamp == nil {
				return string(p.UID), nil
			}
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func (lc *s74LagController) verifyDelayPersisted(ctx context.Context, candClient *pgmysql.SiteClient, candidate, wantUUID, expectedSource string) error {
	deadline := time.Now().Add(2 * time.Minute)
	var last string
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		pCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		uuid, uErr := s74QueryServerUUID(pCtx, candClient)
		ro, hasCh, delay, dErr := s70ReplicaDelay(pCtx, candClient)
		rs, rErr := candClient.ShowReplicaStatus(pCtx)
		cancel()

		switch {
		case uErr != nil:
			last = fmt.Sprintf("server_uuid: %v", uErr)
		case uuid != wantUUID:
			return fmt.Errorf("replaced candidate %s changed server_uuid from %s to %s", candidate, wantUUID, uuid)
		case dErr != nil:
			last = fmt.Sprintf("delay: %v", dErr)
		case hasCh && delay != s74LagHoldSeconds:
			return fmt.Errorf("SOURCE_DELAY did not persist across %s pod restart: got %d, want %d", candidate, delay, s74LagHoldSeconds)
		case rErr != nil:
			last = fmt.Sprintf("replica status: %v", rErr)
		case ro && hasCh && delay == s74LagHoldSeconds && rs.Configured && rs.IORunning && rs.SQLRunning && canonicalMySQLHost(rs.SourceHost) == expectedSource:
			return nil
		default:
			last = fmt.Sprintf("ro=%t ch=%t delay=%d io=%t sql=%t source=%q", ro, hasCh, delay, rs.IORunning, rs.SQLRunning, rs.SourceHost)
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("replaced candidate %s did not settle with persisted SOURCE_DELAY=%ds: %s", candidate, s74LagHoldSeconds, last)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func (lc *s74LagController) verifyRefusalAndRelease(ctx context.Context, srcClient, candClient *pgmysql.SiteClient, source, candidate string, refusals []s74LagRefusal) error {
	// Verify source is still writable (refusal happened before fencing).
	pCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	ro, roErr := srcClient.ReadOnly(pCtx)
	sro, sroErr := srcClient.SuperReadOnly(pCtx)
	cancel()
	if roErr != nil || sroErr != nil {
		return fmt.Errorf("probe source %s writability after pre-fence refusal: roErr=%v sroErr=%v", source, roErr, sroErr)
	}
	if ro || sro {
		return fmt.Errorf("source %s was read-only after pre-fence refusal (read_only=%t super_read_only=%t)", source, ro, sro)
	}

	// Require a fresh successful journal read before taking the sequence
	// watermark, so a transient read error cannot leave a stale watermark that
	// accepts pre-refusal ACKs.
	var lastReadErr error
	watermarkOK := false
	watermarkDeadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(watermarkDeadline) {
		rCtx, rCancel := context.WithTimeout(ctx, 3*time.Second)
		err := lc.run.writer.read(rCtx, lc.env)
		rCancel()
		if err == nil {
			watermarkOK = true
			break
		}
		lastReadErr = err
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	if !watermarkOK {
		return fmt.Errorf("could not read tenant writer journal after pre-fence refusal to establish sequence watermark: %w", lastReadErr)
	}
	seqAtRefusal := lc.run.writer.maxSeq()

	ackSeq := 0
	ackDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(ackDeadline) {
		readCtx, readCancel := context.WithTimeout(ctx, 3*time.Second)
		if err := lc.run.writer.read(readCtx, lc.env); err != nil {
			lastReadErr = err
		}
		readCancel()
		if seq, ok := lc.run.writer.ackSeqAfter(seqAtRefusal); ok {
			ackSeq = seq
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}

	freshAck := ackSeq > seqAtRefusal
	// Record the verification result on the observed refusal(s) whose wait just
	// passed; only the latest refusal triggered this sequence check.
	latestIdx := len(refusals) - 1
	refusals[latestIdx].SourceWritableAfter = true
	refusals[latestIdx].SeqAtRefusal = seqAtRefusal
	refusals[latestIdx].AckSeqAfterRefusal = ackSeq
	refusals[latestIdx].FreshAckAfter = freshAck
	lc.mu.Lock()
	lc.report.PreFenceRefusals = refusals
	lc.mu.Unlock()

	if !freshAck {
		return fmt.Errorf("no newly started tenant write ACKed after pre-fence refusal (seqWatermark=%d, lastJournalReadErr=%v)", seqAtRefusal, lastReadErr)
	}

	// Recheck candidate still holds SOURCE_DELAY=45s as a read-only replica,
	// then drop it once to SOURCE_DELAY=10s (SQL thread only).
	cCtx, cCancel := context.WithTimeout(ctx, 10*time.Second)
	candRO, hasCh, delay, dErr := s70ReplicaDelay(cCtx, candClient)
	cCancel()
	if dErr != nil {
		return fmt.Errorf("recheck candidate %s delay before release: %w", candidate, dErr)
	}
	if !candRO || !hasCh || delay != s74LagHoldSeconds {
		return fmt.Errorf("candidate %s unexpected state before release: ro=%t ch=%t delay=%d (want %d)", candidate, candRO, hasCh, delay, s74LagHoldSeconds)
	}
	// Record how many operator fenced logs existed BEFORE lowering SOURCE_DELAY
	// (avoids runner-vs-kubelet clock skew when verifying no fence occurred
	// between refusal and delay release).
	fgKey := lc.env.Namespace + "/" + lc.env.FG
	_, fencedBeforeRelease, _ := lc.syncLogs(fgKey, candidate)

	if err := s74SetSQLDelay(ctx, candClient, s74LagReleaseSeconds, func() {
		lc.mu.Lock()
		lc.report.SQLStopAttempted = true
		lc.mu.Unlock()
	}); err != nil {
		return fmt.Errorf("release SOURCE_DELAY %d->%d on %s: %w", s74LagHoldSeconds, s74LagReleaseSeconds, candidate, err)
	}
	vCtx, vCancel := context.WithTimeout(ctx, 10*time.Second)
	candRO, hasCh, newDelay, vErr := s70ReplicaDelay(vCtx, candClient)
	rs, rErr := candClient.ShowReplicaStatus(vCtx)
	vCancel()
	if vErr != nil || rErr != nil || !candRO || !hasCh || newDelay != s74LagReleaseSeconds || !rs.IORunning || !rs.SQLRunning {
		return fmt.Errorf("candidate %s state after release to %ds invalid: ro=%t ch=%t delay=%d io=%t sql=%t err=%v/%v",
			candidate, s74LagReleaseSeconds, candRO, hasCh, newDelay, rs.IORunning, rs.SQLRunning, vErr, rErr)
	}

	now := time.Now().UTC()
	lc.mu.Lock()
	lc.report.FencedLogsBeforeRelease = len(fencedBeforeRelease)
	lc.report.ReleasedAt = &now
	lc.report.ReleasedDelaySeconds = newDelay
	lc.mu.Unlock()
	lc.env.Capture.Measure(fmt.Sprintf("pre-fence handoff refusal observed (%d tx missing, source stayed writable, fresh ACK seq=%d > %d); lowered %s SOURCE_DELAY %ds -> %ds",
		refusals[latestIdx].MissingTransactions, ackSeq, seqAtRefusal, candidate, s74LagHoldSeconds, s74LagReleaseSeconds))
	return nil
}

func (lc *s74LagController) tryCaptureCausalSample(ctx context.Context, srcClient, candClient *pgmysql.SiteClient, source, candidate, srcUUID, candUUID, expectedSource string, fenceEpoch int) {
	// Skip re-sampling if we already captured a positive-deficit sample for
	// THIS fence episode and frozen GTID set, while still sampling any new
	// fence episode after a rollback + retry (even with the same GTID set).
	pCtx, pCancel := context.WithTimeout(ctx, 3*time.Second)
	curGtid, gErr := srcClient.GtidExecuted(pCtx)
	pCancel()
	if gErr == nil && curGtid != "" {
		lc.mu.Lock()
		alreadyHave := false
		for _, prev := range lc.report.CausalFenceSamples {
			if prev.FenceEpoch == fenceEpoch && prev.MissingTransactions > 0 {
				if eq, err := s74GTIDEqual(prev.FencedSourceGtid, curGtid); err == nil && eq {
					alreadyHave = true
					break
				}
			}
		}
		lc.mu.Unlock()
		if alreadyHave {
			return
		}
	}

	sCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	sample, err := s74CaptureCausalFenceSample(sCtx, srcClient, candClient, source, candidate, srcUUID, candUUID, expectedSource, lc.run.writer.id)
	lc.mu.Lock()
	lc.report.CausalSampleAttempts++
	if err != nil {
		lc.report.CausalSampleFailures++
		lc.report.LastCausalSampleError = err.Error()
		lc.mu.Unlock()
		return
	}
	sample.FenceEpoch = fenceEpoch
	stored := s74RecordCausalSample(&lc.report, *sample)
	lc.mu.Unlock()
	if stored {
		lc.env.Capture.Measure(fmt.Sprintf("causal post-fence lag sample captured (epoch=%d): %s missing >= %d tx (%d run rows) behind frozen %s (delay=%ds, receivedBacklog=%d, unreceived=%d)",
			fenceEpoch, candidate, sample.MissingTransactions, len(sample.MissingRunIDs), source, sample.SourceDelaySeconds, sample.ReceivedBacklogTx, sample.UnreceivedTx))
	}
}

// s74RecordCausalSample stores one causal sample per distinct (FenceEpoch,
// FencedSourceGtid) pair (keeping the first positive-deficit sample per pair)
// and updates CausalFenceSample to the latest captured sample.
func s74RecordCausalSample(report *s74LagReport, sample s74CausalFenceSample) bool {
	for i := range report.CausalFenceSamples {
		if report.CausalFenceSamples[i].FenceEpoch == sample.FenceEpoch {
			if eq, err := s74GTIDEqual(report.CausalFenceSamples[i].FencedSourceGtid, sample.FencedSourceGtid); err == nil && eq {
				if report.CausalFenceSamples[i].MissingTransactions > 0 {
					return false
				}
				if sample.MissingTransactions <= 0 {
					return false
				}
				report.CausalFenceSamples[i] = sample
				cp := sample
				report.CausalFenceSample = &cp
				return true
			}
		}
	}
	report.CausalFenceSamples = append(report.CausalFenceSamples, sample)
	cp := sample
	report.CausalFenceSample = &cp
	return true
}

func s74CaptureCausalFenceSample(ctx context.Context, srcClient, candClient *pgmysql.SiteClient, source, candidate, wantSrcUUID, wantCandUUID, expectedSource, runID string) (*s74CausalFenceSample, error) {
	beforeSrc := time.Now().UTC()
	gotSrcUUID, err := s74QueryServerUUID(ctx, srcClient)
	if err != nil || gotSrcUUID != wantSrcUUID {
		return nil, fmt.Errorf("source uuid mismatch: got %q want %q err=%v", gotSrcUUID, wantSrcUUID, err)
	}
	sro1, err := srcClient.SuperReadOnly(ctx)
	if err != nil || !sro1 {
		return nil, fmt.Errorf("source not super_read_only: %t err=%v", sro1, err)
	}
	fencedGtid, err := srcClient.GtidExecuted(ctx)
	if err != nil || fencedGtid == "" {
		return nil, fmt.Errorf("read frozen source gtid: %q err=%v", fencedGtid, err)
	}
	srcIDs, err := s74QueryRunIDs(ctx, srcClient, runID)
	if err != nil {
		return nil, fmt.Errorf("read frozen source run IDs: %w", err)
	}
	afterSrc := time.Now().UTC()

	gotCandUUID, err := s74QueryServerUUID(ctx, candClient)
	if err != nil || gotCandUUID != wantCandUUID {
		return nil, fmt.Errorf("candidate uuid mismatch: got %q want %q err=%v", gotCandUUID, wantCandUUID, err)
	}
	candRO, hasCh, delay, err := s70ReplicaDelay(ctx, candClient)
	if err != nil || !candRO || !hasCh {
		return nil, fmt.Errorf("candidate not read-only replica: ro=%t ch=%t err=%v", candRO, hasCh, err)
	}
	rs, err := candClient.ShowReplicaStatus(ctx)
	if err != nil || !rs.Configured || canonicalMySQLHost(rs.SourceHost) != expectedSource {
		return nil, fmt.Errorf("candidate replica status invalid: %+v err=%v", rs, err)
	}
	candGtid, err := candClient.GtidExecuted(ctx)
	if err != nil {
		return nil, fmt.Errorf("read candidate gtid: %w", err)
	}
	candIDs, err := s74QueryRunIDs(ctx, candClient, runID)
	if err != nil {
		return nil, fmt.Errorf("read candidate run IDs: %w", err)
	}
	afterCand := time.Now().UTC()

	// Recheck source is still fenced with the exact same frozen GTID set.
	gotSrcUUID2, err := s74QueryServerUUID(ctx, srcClient)
	if err != nil || gotSrcUUID2 != wantSrcUUID {
		return nil, fmt.Errorf("source recheck uuid mismatch: got %q want %q err=%v", gotSrcUUID2, wantSrcUUID, err)
	}
	sro2, err := srcClient.SuperReadOnly(ctx)
	if err != nil || !sro2 {
		return nil, fmt.Errorf("source recheck not super_read_only: %t err=%v", sro2, err)
	}
	fencedGtid2, err := srcClient.GtidExecuted(ctx)
	if err != nil {
		return nil, fmt.Errorf("recheck frozen source gtid: %w", err)
	}
	afterRecheck := time.Now().UTC()

	unchanged, err := s74GTIDEqual(fencedGtid, fencedGtid2)
	if err != nil || !unchanged {
		return nil, fmt.Errorf("frozen source gtid changed between reads: %q vs %q (err=%v)", fencedGtid, fencedGtid2, err)
	}

	sample, err := s74EvaluateCausalFence(fencedGtid, candGtid, rs.RetrievedGtidSet, srcIDs, candIDs)
	if err != nil {
		return nil, err
	}
	sample.BeforeSourceReadAt = beforeSrc
	sample.AfterSourceReadAt = afterSrc
	sample.AfterCandidateReadAt = afterCand
	sample.AfterSourceRecheckAt = afterRecheck
	sample.SourceSite = source
	sample.CandidateSite = candidate
	sample.SourceServerUUID = wantSrcUUID
	sample.CandidateServerUUID = wantCandUUID
	sample.SecondsBehindSource = rs.SecondsBehindSrc
	sample.SourceDelaySeconds = delay
	sample.UnchangedAfterCandidateEnd = true
	return sample, nil
}

// s74EvaluateCausalFence computes the GTID and row deficits between frozen
// source F and strictly-later candidate C. Pure function for unit testing.
func s74EvaluateCausalFence(fencedRaw, candRaw, retrievedRaw string, srcIDs, candIDs map[int]bool) (*s74CausalFenceSample, error) {
	fSet, err := brmysql.ParseGTIDSet(strings.ReplaceAll(fencedRaw, "\n", ""))
	if err != nil {
		return nil, fmt.Errorf("parse fenced source GTID %q: %w", fencedRaw, err)
	}
	cSet, err := brmysql.ParseGTIDSet(strings.ReplaceAll(candRaw, "\n", ""))
	if err != nil {
		return nil, fmt.Errorf("parse candidate GTID %q: %w", candRaw, err)
	}
	rSet, err := brmysql.ParseGTIDSet(strings.ReplaceAll(retrievedRaw, "\n", ""))
	if err != nil {
		return nil, fmt.Errorf("parse candidate retrieved GTID %q: %w", retrievedRaw, err)
	}
	missing := fSet.Subtract(cSet)
	extra := cSet.Subtract(fSet)
	unreceived := missing.Subtract(rSet)
	receivedBacklog := missing.TransactionCount() - unreceived.TransactionCount()

	var missingIDs []int
	for id := range srcIDs {
		if !candIDs[id] {
			missingIDs = append(missingIDs, id)
		}
	}
	sort.Ints(missingIDs)

	return &s74CausalFenceSample{
		FencedSourceGtid:       strings.ReplaceAll(strings.TrimSpace(fencedRaw), "\n", ""),
		CandidateExecutedGtid:  strings.ReplaceAll(strings.TrimSpace(candRaw), "\n", ""),
		CandidateRetrievedGtid: strings.ReplaceAll(strings.TrimSpace(retrievedRaw), "\n", ""),
		MissingTransactions:    missing.TransactionCount(),
		ExtraTransactions:      extra.TransactionCount(),
		ReceivedBacklogTx:      receivedBacklog,
		UnreceivedTx:           unreceived.TransactionCount(),
		SourceRowCount:         len(srcIDs),
		CandidateRowCount:      len(candIDs),
		MissingRunIDs:          missingIDs,
	}, nil
}

// s74ParseHandoffLogs scans operator log lines from since onward for
// playground's maintenance handoff refusal, fenced, and caught-up records.
func s74ParseHandoffLogs(lines []pglogs.Match, fgKey, candidate string, since time.Time) (refusals []s74LagRefusal, fenced, caughtUp []s74HandoffLogEvent) {
	acc := newS74HandoffLogAcc()
	acc.ingest(lines, fgKey, candidate, since)
	return acc.refusals, acc.fenced, acc.caughtUp
}

func s74ParseMissingTxCount(errText string) (int64, bool) {
	const needle = " transactions missing"
	idx := strings.Index(errText, needle)
	if idx <= 0 {
		return 0, false
	}
	prefix := strings.TrimSpace(errText[:idx])
	lastSpace := strings.LastIndexByte(prefix, ' ')
	if lastSpace >= 0 {
		prefix = prefix[lastSpace+1:]
	}
	n, err := strconv.ParseInt(prefix, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

func s74GTIDEqual(aRaw, bRaw string) (bool, error) {
	a, err := brmysql.ParseGTIDSet(strings.ReplaceAll(aRaw, "\n", ""))
	if err != nil {
		return false, err
	}
	b, err := brmysql.ParseGTIDSet(strings.ReplaceAll(bRaw, "\n", ""))
	if err != nil {
		return false, err
	}
	return a.Subtract(b).IsEmpty() && b.Subtract(a).IsEmpty(), nil
}

func s74QueryServerUUID(ctx context.Context, c *pgmysql.SiteClient) (string, error) {
	var u string
	err := s74ReadRetry(func() error {
		return c.DB.QueryRowContext(ctx, "SELECT @@global.server_uuid").Scan(&u)
	})
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(u), nil
}

func s74QueryRunIDs(ctx context.Context, c *pgmysql.SiteClient, runID string) (map[int]bool, error) {
	var seen map[int]bool
	err := s74ReadRetry(func() error {
		rows, err := c.DB.QueryContext(ctx, "SELECT attempt FROM "+s74WriteTable+" WHERE run_id = ?", runID)
		if err != nil {
			return err
		}
		defer rows.Close()
		out := map[int]bool{}
		for rows.Next() {
			var id int
			if err := rows.Scan(&id); err != nil {
				return err
			}
			out[id] = true
		}
		if err := rows.Err(); err != nil {
			return err
		}
		seen = out
		return nil
	})
	return seen, err
}

func s74ReadRetry(fn func() error) error {
	err := fn()
	if errors.Is(err, gomysql.ErrInvalidConn) || errors.Is(err, driver.ErrBadConn) {
		err = fn()
	}
	return err
}

// s74FinalizeLagReport matches the completed post-release fenced + caught-up
// log pair for the promotion watermark, selects the causal sample captured
// within that specific handoff attempt, and attaches witness ACK IDs.
func s74FinalizeLagReport(report *s74LagReport, ackIDs []int, promotionTarget, promotionGtid string) {
	report.PromotionTarget = strings.TrimSpace(promotionTarget)
	report.PromotionGtidExecuted = strings.ReplaceAll(strings.TrimSpace(promotionGtid), "\n", "")
	report.MatchedFencedLog = nil
	report.MatchedCaughtUpLog = nil
	report.FencedToCaughtUpMs = nil

	// Determine the target GTID we are matching (prefer PromotionGtidExecuted;
	// fall back to CausalFenceSample's frozen GTID for failure diagnostics).
	targetGtid := report.PromotionGtidExecuted
	if targetGtid == "" && report.CausalFenceSample != nil {
		targetGtid = report.CausalFenceSample.FencedSourceGtid
	}
	report.CausalFenceSample = nil

	// Find the latest post-release fenced + caught-up pair matching targetGtid
	// (with no intervening fence between MatchedFencedLog and MatchedCaughtUpLog).
	var refusalFloor time.Time
	for _, r := range report.PreFenceRefusals {
		if r.MissingTransactions > 0 && r.SourceWritableAfter && r.FreshAckAfter {
			refusalFloor = r.At
		}
	}
	startIdx := max(report.FencedLogsBeforeRelease, 0)
	var prevFenceAt time.Time
	if targetGtid != "" {
		for i := len(report.FencedLogEvents) - 1; i >= startIdx; i-- {
			fev := report.FencedLogEvents[i]
			if !refusalFloor.IsZero() && fev.At.Before(refusalFloor) {
				continue
			}
			if report.ReleasedAt != nil && fev.At.Before(*report.ReleasedAt) {
				continue
			}
			if ok, err := s74GTIDEqual(fev.SourceGtid, targetGtid); err != nil || !ok {
				continue
			}
			var nextFenceAt time.Time
			if i+1 < len(report.FencedLogEvents) {
				nextFenceAt = report.FencedLogEvents[i+1].At
			}
			var matchedCU *s74HandoffLogEvent
			for j := range report.CaughtUpLogEvents {
				cev := report.CaughtUpLogEvents[j]
				if cev.At.Before(fev.At) {
					continue
				}
				if !nextFenceAt.IsZero() && !cev.At.Before(nextFenceAt) {
					continue
				}
				if ok, err := s74GTIDEqual(cev.SourceGtid, targetGtid); err == nil && ok {
					cp := cev
					matchedCU = &cp
					break
				}
			}
			if matchedCU != nil {
				fcp := fev
				report.MatchedFencedLog = &fcp
				report.MatchedCaughtUpLog = matchedCU
				if i > 0 {
					prevFenceAt = report.FencedLogEvents[i-1].At
				}
				break
			}
		}
	}

	// Select the causal sample belonging to the matched handoff attempt.
	// On a single clean fence, SetSuperReadOnly happens ~20-100ms before the
	// fenced log flushes, so allow 2s before MatchedFencedLog.At. When an
	// earlier fence existed, allow zero backward slack before MatchedFencedLog
	// so a rapid retry can never borrow a sample from the previous attempt.
	// Clear CausalFenceSample when no sample matches the winning attempt.
	if report.MatchedFencedLog != nil && report.MatchedCaughtUpLog != nil {
		windowStart := report.MatchedFencedLog.At.Add(-2 * time.Second)
		if !prevFenceAt.IsZero() {
			windowStart = report.MatchedFencedLog.At
		}
		windowEnd := report.MatchedCaughtUpLog.At.Add(time.Second)
		var matchedSample *s74CausalFenceSample
		for i := len(report.CausalFenceSamples) - 1; i >= 0; i-- {
			s := report.CausalFenceSamples[i]
			if eq, err := s74GTIDEqual(s.FencedSourceGtid, targetGtid); err != nil || !eq {
				continue
			}
			if !s.BeforeSourceReadAt.IsZero() {
				if s.BeforeSourceReadAt.Before(windowStart) || s.BeforeSourceReadAt.After(windowEnd) {
					continue
				}
			}
			cp := s
			matchedSample = &cp
			break
		}
		report.CausalFenceSample = matchedSample
	}

	if report.MatchedFencedLog != nil && report.MatchedCaughtUpLog != nil {
		ms := report.MatchedCaughtUpLog.At.Sub(report.MatchedFencedLog.At).Milliseconds()
		report.FencedToCaughtUpMs = &ms
	}

	if report.CausalFenceSample == nil {
		return
	}
	ackSet := make(map[int]bool, len(ackIDs))
	for _, id := range ackIDs {
		ackSet[id] = true
	}
	var witness []int
	for _, id := range report.CausalFenceSample.MissingRunIDs {
		if ackSet[id] {
			witness = append(witness, id)
		}
	}
	sort.Ints(witness)
	report.CausalFenceSample.WitnessAckIDs = witness
}

// s74VerifyLagHandoff enforces every ordered-update lagging-follower handoff
// invariant (#202, #303) on the finalized lag report.
func s74VerifyLagHandoff(report s74LagReport) error {
	var problems []error
	if report.ControllerError != "" {
		problems = append(problems, fmt.Errorf("lag controller error: %s", report.ControllerError))
	}
	if report.ArmedAt == nil {
		problems = append(problems, errors.New("SOURCE_DELAY was never armed before the upgrade"))
	}
	if report.PersistenceVerifiedAt == nil || report.PersistedDelaySeconds != s74LagHoldSeconds {
		problems = append(problems, fmt.Errorf("SOURCE_DELAY=%ds persistence across candidate pod restart was not verified (got %d)", s74LagHoldSeconds, report.PersistedDelaySeconds))
	} else if report.ArmedAt != nil && report.PersistenceVerifiedAt.Before(*report.ArmedAt) {
		problems = append(problems, fmt.Errorf("persistence verified (%s) before arming (%s)", report.PersistenceVerifiedAt, report.ArmedAt))
	}
	if report.EarlyFenceObserved {
		problems = append(problems, fmt.Errorf("early fence observed on %s before any pre-fence refusal (regression to #202-style handoff)", report.SourceSite))
	}

	var qualifyingRefusal *s74LagRefusal
	for i := range report.PreFenceRefusals {
		r := &report.PreFenceRefusals[i]
		if r.MissingTransactions > 0 && r.SourceWritableAfter && r.FreshAckAfter && r.AckSeqAfterRefusal > r.SeqAtRefusal {
			qualifyingRefusal = r
		}
	}
	if len(report.PreFenceRefusals) == 0 {
		problems = append(problems, fmt.Errorf("no pre-fence catch-up refusal observed while %s held SOURCE_DELAY=%ds", report.CandidateSite, s74LagHoldSeconds))
	} else if qualifyingRefusal == nil {
		problems = append(problems, fmt.Errorf("pre-fence refusal did not prove source remained writable with a newly started ACK after refusal: %+v", report.PreFenceRefusals))
	}

	// Reject any operator fenced log emitted before the qualifying pre-fence
	// refusal or before delay release (catches a delayed early fence log).
	if report.FencedLogsBeforeRelease > 0 {
		problems = append(problems, fmt.Errorf("%d operator fenced log(s) observed before SOURCE_DELAY was lowered from %ds to %ds",
			report.FencedLogsBeforeRelease, s74LagHoldSeconds, s74LagReleaseSeconds))
	}
	for _, ev := range report.FencedLogEvents {
		if qualifyingRefusal != nil && ev.At.Before(qualifyingRefusal.At) {
			problems = append(problems, fmt.Errorf("operator fenced source at %s before qualifying pre-fence refusal at %s", ev.At, qualifyingRefusal.At))
			break
		}
		if report.ReleasedAt != nil && ev.At.Before(*report.ReleasedAt) {
			problems = append(problems, fmt.Errorf("operator fenced source at %s before SOURCE_DELAY was lowered at %s", ev.At, report.ReleasedAt))
			break
		}
	}

	if report.ReleasedAt == nil || report.ReleasedDelaySeconds != s74LagReleaseSeconds {
		problems = append(problems, fmt.Errorf("SOURCE_DELAY was not lowered from %ds to %ds after pre-fence refusal", s74LagHoldSeconds, s74LagReleaseSeconds))
	} else if report.PersistenceVerifiedAt != nil && report.ReleasedAt.Before(*report.PersistenceVerifiedAt) {
		problems = append(problems, fmt.Errorf("SOURCE_DELAY lowered (%s) before persistence verification (%s)", report.ReleasedAt, report.PersistenceVerifiedAt))
	}

	s := report.CausalFenceSample
	if s == nil {
		problems = append(problems, fmt.Errorf("no causal post-fence lag sample captured (attempts=%d failures=%d lastErr=%q)",
			report.CausalSampleAttempts, report.CausalSampleFailures, report.LastCausalSampleError))
		return errors.Join(problems...)
	}
	if report.ReleasedAt != nil && !s.BeforeSourceReadAt.IsZero() && s.BeforeSourceReadAt.Before(*report.ReleasedAt) {
		problems = append(problems, fmt.Errorf("causal fence sample (%s) predates SOURCE_DELAY release (%s)", s.BeforeSourceReadAt, report.ReleasedAt))
	}
	if !s.UnchangedAfterCandidateEnd {
		problems = append(problems, errors.New("causal fence sample source GTID changed during sampling"))
	}
	if s.ExtraTransactions > 0 {
		problems = append(problems, fmt.Errorf("candidate held %d unexpected transactions not in fenced source GTID", s.ExtraTransactions))
	}
	if s.MissingTransactions <= 0 {
		problems = append(problems, fmt.Errorf("candidate was not behind fenced source at fence time (missingTransactions=%d)", s.MissingTransactions))
	}
	if len(s.WitnessAckIDs) == 0 {
		problems = append(problems, fmt.Errorf("no client-acknowledged write ID was proven unapplied on candidate %s after the fence (sourceRows=%d candidateRows=%d missingRunIDs=%d)",
			s.CandidateSite, s.SourceRowCount, s.CandidateRowCount, len(s.MissingRunIDs)))
	}
	if report.MatchedFencedLog == nil {
		problems = append(problems, fmt.Errorf("operator log missing post-release 'maintenance handoff: fenced source' matching frozen GTID %s", s.FencedSourceGtid))
	}
	if report.MatchedCaughtUpLog == nil {
		problems = append(problems, fmt.Errorf("operator log missing 'maintenance handoff: candidate caught up to fenced source' matching frozen GTID %s after fence", s.FencedSourceGtid))
	}
	if report.MatchedFencedLog != nil && report.MatchedCaughtUpLog != nil && !s.BeforeSourceReadAt.IsZero() {
		windowStart := report.MatchedFencedLog.At.Add(-2 * time.Second)
		for _, ev := range report.FencedLogEvents {
			if ev.At.Before(report.MatchedFencedLog.At) {
				windowStart = report.MatchedFencedLog.At
				break
			}
		}
		if s.BeforeSourceReadAt.Before(windowStart) || s.BeforeSourceReadAt.After(report.MatchedCaughtUpLog.At.Add(time.Second)) {
			problems = append(problems, fmt.Errorf("causal fence sample (%s) falls outside the matched handoff window [%s, %s]",
				s.BeforeSourceReadAt, report.MatchedFencedLog.At, report.MatchedCaughtUpLog.At))
		}
	}
	if report.PromotionGtidExecuted == "" {
		problems = append(problems, errors.New("status.lastFailover.promotionGtidExecuted is missing or empty after handoff"))
	} else {
		if report.PromotionTarget == "" {
			problems = append(problems, errors.New("status.lastFailover.target is missing or empty after handoff"))
		} else if report.CandidateSite != "" && report.PromotionTarget != report.CandidateSite {
			problems = append(problems, fmt.Errorf("status.lastFailover.target=%q, want promoted candidate %q", report.PromotionTarget, report.CandidateSite))
		}
		eq, err := s74GTIDEqual(report.PromotionGtidExecuted, s.FencedSourceGtid)
		if err != nil || !eq {
			problems = append(problems, fmt.Errorf("status.lastFailover.promotionGtidExecuted (%s) != frozen fenced source GTID (%s) (err=%v)",
				report.PromotionGtidExecuted, s.FencedSourceGtid, err))
		}
	}
	return errors.Join(problems...)
}

// s74LagCleanupAction classifies what lag cleanup should do on the recorded
// candidate site without touching unrelated delays or promoted primaries.
type s74LagCleanupAction int

const (
	s74LagCleanupSkip s74LagCleanupAction = iota
	s74LagCleanupReset
	s74LagCleanupUnexpectedDelay
)

func s74ClassifyLagCleanup(readOnly, hasChannel bool, delay int64, sqlRunning, mutationAttempted, sqlStopAttempted bool, gotUUID, wantUUID, gotSource, wantSource string) s74LagCleanupAction {
	if !mutationAttempted || !readOnly || !hasChannel {
		return s74LagCleanupSkip
	}
	if wantUUID != "" && gotUUID != wantUUID {
		return s74LagCleanupSkip
	}
	if wantSource != "" && canonicalMySQLHost(gotSource) != wantSource {
		return s74LagCleanupSkip
	}
	if delay == s74LagHoldSeconds || delay == s74LagReleaseSeconds {
		return s74LagCleanupReset
	}
	if delay > 0 {
		return s74LagCleanupUnexpectedDelay
	}
	if !sqlRunning && sqlStopAttempted {
		return s74LagCleanupReset
	}
	return s74LagCleanupSkip
}

// s74CleanupLag clears any remaining SOURCE_DELAY (or stopped SQL thread) left
// by an aborted or failed run on the recorded candidate site only. Transient
// connection errors are retried within a bounded window and unresolved errors
// are surfaced so cleanup never silently leaves the injected delay in place.
func s74CleanupLag(ctx context.Context, env *runner.Env, run *s74Run) error {
	if run == nil || run.lag == nil {
		return nil
	}
	snap := run.lag.Snapshot()
	if !snap.MutationAttempted || snap.CandidateSite == "" {
		return nil
	}

	site := snap.CandidateSite
	deadline := time.Now().Add(30 * time.Second)
	var lastErr error
	for {
		done, err := s74TryCleanupLagOnce(ctx, env, snap, site)
		if done {
			return err
		}
		lastErr = err
		if time.Now().After(deadline) || ctx.Err() != nil {
			return lastErr
		}
		select {
		case <-ctx.Done():
			return lastErr
		case <-time.After(2 * time.Second):
		}
	}
}

func s74TryCleanupLagOnce(ctx context.Context, env *runner.Env, snap s74LagReport, site string) (done bool, err error) {
	cCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	c, err := pgmysql.Open(cCtx, env.Kube, env.Namespace, env.FG, site, env.Creds)
	if err != nil {
		return false, fmt.Errorf("open candidate %s for lag cleanup: %w", site, err)
	}
	defer func() { _ = c.Close() }()

	gotUUID, uErr := s74QueryServerUUID(cCtx, c)
	ro, hasCh, delay, dErr := s70ReplicaDelay(cCtx, c)
	rs, rErr := c.ShowReplicaStatus(cCtx)
	if uErr != nil || dErr != nil || rErr != nil {
		return false, fmt.Errorf("probe candidate %s for lag cleanup: uuidErr=%v delayErr=%v replErr=%v", site, uErr, dErr, rErr)
	}
	switch s74ClassifyLagCleanup(ro, hasCh, delay, rs.SQLRunning, snap.MutationAttempted, snap.SQLStopAttempted, gotUUID, snap.CandidateServerUUID, rs.SourceHost, snap.ExpectedSourceHost) {
	case s74LagCleanupSkip:
		return true, nil
	case s74LagCleanupUnexpectedDelay:
		return true, fmt.Errorf("lag cleanup refused to overwrite unexpected SOURCE_DELAY=%ds on %s (scenario only owns %ds/%ds)",
			delay, site, s74LagHoldSeconds, s74LagReleaseSeconds)
	case s74LagCleanupReset:
		if err := s74SetSQLDelay(cCtx, c, 0, nil); err != nil {
			return false, fmt.Errorf("lag cleanup on %s: %w", site, err)
		}
		ro2, hasCh2, delay2, vErr := s70ReplicaDelay(cCtx, c)
		rs2, rsErr := c.ShowReplicaStatus(cCtx)
		if vErr != nil || rsErr != nil || !ro2 || !hasCh2 || delay2 != 0 || !rs2.IORunning || !rs2.SQLRunning {
			return false, fmt.Errorf("verify lag cleanup on %s failed: ro=%t ch=%t delay=%d io=%t sql=%t err=%v/%v",
				site, ro2, hasCh2, delay2, rs2.IORunning, rs2.SQLRunning, vErr, rsErr)
		}
		env.Capture.Note(fmt.Sprintf("lag cleanup cleared SOURCE_DELAY on %s", site))
		return true, nil
	}
	return true, nil
}
