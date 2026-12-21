package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brmysql "github.com/shipstream/bloodraven/internal/mysql"
	pgmysql "github.com/shipstream/bloodraven/internal/playground/mysql"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

const (
	s74WriterLabel = "playground.bloodraven.shipstream.io/upgrade-writer"
	s74WriteTable  = "upgrade_e2e.client_writes"
	s74WritePause  = "0.5"
	s74ReportFile  = "upgrade-client.json"
)

// Every attempt gets a new connection through the application Service and
// an autocommitted INSERT. The log is the client's independent journal.
// Only errors that establish the INSERT was never sent or was rejected
// are classified as rejected. A timeout or lost reply can hide a commit.
const s74WriterScript = `
set -eu
trap 'exit 143' TERM
sql() {
  timeout --kill-after=1s 4s mysql --no-defaults --skip-reconnect --protocol=TCP \
    --host="$PRIMARY_HOST" --user="$MYSQL_USER" --connect-timeout=2 --batch -e "$1"
}
sql 'CREATE TABLE IF NOT EXISTS ` + s74WriteTable + ` (
       run_id CHAR(36) NOT NULL, attempt BIGINT UNSIGNED NOT NULL,
       PRIMARY KEY (run_id, attempt)
     ) ENGINE=InnoDB'
i=0
while [ ! -e /tmp/stop-writer ]; do
  i=$((i + 1))
  started=$(date +%s%3N)
  printf 'BEGIN %s %s\n' "$i" "$started"
  if output=$(sql "SET autocommit=1; INSERT INTO ` + s74WriteTable + ` VALUES ('$RUN_ID', $i)" 2>&1); then
    outcome=ack
  else
    rc=$?
    case "$output" in
      'ERROR 2002 '*|'ERROR 2003 '*|'ERROR 2005 '*|'ERROR 1045 '*|'ERROR 1290 '*) outcome=rejected ;;
      *) outcome=ambiguous ;;
    esac
    output="exit $rc: $output"
  fi
  printf 'END %s %s %s %s\n' "$i" "$(date +%s%3N)" "$outcome" "${output//$'\n'/ }"
  sleep ` + s74WritePause + `
done
printf 'STOP %s\n' "$i"
`

type s74Attempt struct {
	Sequence int
	Start    time.Time
	End      *time.Time
	Outcome  string
	Error    string `json:",omitempty"`
}

type s74Writer struct {
	id, pod, host string

	mu       sync.Mutex
	attempts []s74Attempt
	stopped  bool
}

func s74StartWriter(ctx context.Context, env *runner.Env, run *s74Run) error {
	fg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
	if err != nil {
		return err
	}
	id := uuid.NewString()
	w := &s74Writer{id: id, pod: "upgrade-writer-" + id, host: s75ServiceHost(env, s75PrimaryServiceName(env))}
	deadline := int64(50 * 60)
	automount := false
	// Use the tenant created on the source release. An administrative
	// account could write through a read_only fence that rejects apps.
	credential := func(key string) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "upgrade-e2e-tenant-owner"}, Key: key,
		}}
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: w.pod, Labels: map[string]string{s74WriterLabel: "true"}},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, ActiveDeadlineSeconds: &deadline,
			AutomountServiceAccountToken: &automount, ImagePullSecrets: fg.Spec.ImagePullSecrets,
			Tolerations: []corev1.Toleration{{Key: v1beta1.ReadOnlyTaintKey(env.Namespace, env.FG), Operator: corev1.TolerationOpExists}},
			Containers: []corev1.Container{{
				Name: "writer", Image: fg.Spec.Image, ImagePullPolicy: corev1.PullIfNotPresent,
				Command: []string{"bash", "-c", s74WriterScript},
				Env: []corev1.EnvVar{
					{Name: "PRIMARY_HOST", Value: w.host},
					{Name: "RUN_ID", Value: id},
					{Name: "MYSQL_USER", ValueFrom: credential("username")},
					{Name: "MYSQL_PWD", ValueFrom: credential("password")},
				},
			}},
		},
	}
	run.writer = w
	if err := env.Kube.CreatePod(ctx, env.Namespace, pod); err != nil {
		return fmt.Errorf("create in-cluster upgrade writer: %w", err)
	}
	return w.wait(ctx, env, func() bool { return w.hasAckAfter(time.Time{}) })
}

func (w *s74Writer) hasAckAfter(at time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, a := range w.attempts {
		if a.Outcome == "ack" && !a.Start.Before(at) {
			return true
		}
	}
	return false
}

func (w *s74Writer) maxSeq() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.attempts) == 0 {
		return 0
	}
	return w.attempts[len(w.attempts)-1].Sequence
}

func (w *s74Writer) ackSeqAfter(minSeq int) (int, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, a := range w.attempts {
		if a.Outcome == "ack" && a.Sequence > minSeq {
			return a.Sequence, true
		}
	}
	return 0, false
}

func (w *s74Writer) isStopped() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stopped
}

func (w *s74Writer) snapshot() ([]s74Attempt, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]s74Attempt(nil), w.attempts...), w.stopped
}

func (w *s74Writer) wait(ctx context.Context, env *runner.Env, ready func() bool) error {
	waitCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		err := w.read(waitCtx, env)
		if err == nil && ready() {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("writer %s did not reach the requested checkpoint (last journal read: %v): %w", w.pod, err, waitCtx.Err())
		case <-time.After(time.Second):
		}
	}
}

func (w *s74Writer) read(ctx context.Context, env *runner.Env) error {
	raw, err := env.Kube.Kubernetes.CoreV1().Pods(env.Namespace).GetLogs(w.pod, &corev1.PodLogOptions{Container: "writer"}).DoRaw(ctx)
	if err != nil {
		return err
	}
	attempts, stopped, err := s74ParseJournal(string(raw))
	w.mu.Lock()
	if len(attempts) >= len(w.attempts) {
		w.attempts, w.stopped = attempts, stopped && err == nil
	}
	w.mu.Unlock()
	return err
}

func s74ParseJournal(raw string) ([]s74Attempt, bool, error) {
	var attempts []s74Attempt
	stopped := false
	for line := range strings.SplitSeq(strings.TrimSuffix(raw, "\n"), "\n") {
		if line == "" {
			continue
		}
		fields := strings.SplitN(line, " ", 5)
		invalid := fmt.Errorf("malformed upgrade writer journal entry %q", line)
		if len(fields) < 2 || stopped {
			return attempts, stopped, invalid
		}
		seq, err := strconv.Atoi(fields[1])
		if err != nil {
			return attempts, stopped, invalid
		}
		pending := len(attempts) > 0 && attempts[len(attempts)-1].End == nil
		if fields[0] == "STOP" && len(fields) == 2 && seq == len(attempts) && !pending {
			stopped = true
			continue
		}
		if len(fields) < 3 {
			return attempts, stopped, invalid
		}
		ms, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil || ms <= 0 {
			return attempts, stopped, invalid
		}
		at := time.UnixMilli(ms).UTC()
		switch {
		case fields[0] == "BEGIN" && len(fields) == 3 && !pending && seq == len(attempts)+1:
			attempts = append(attempts, s74Attempt{Sequence: seq, Start: at, Outcome: "ambiguous"})
		case fields[0] == "END" && len(fields) == 5 && pending && seq == len(attempts):
			a := &attempts[len(attempts)-1]
			if at.Before(a.Start) || (fields[3] != "ack" && fields[3] != "rejected" && fields[3] != "ambiguous") {
				return attempts, stopped, invalid
			}
			a.End, a.Outcome, a.Error = &at, fields[3], fields[4]
		default:
			return attempts, stopped, invalid
		}
	}
	return attempts, stopped, nil
}

func (w *s74Writer) stop(ctx context.Context, env *runner.Env) error {
	// Exec only controls the journal boundary. Every SQL connection originates in the pod.
	req := env.Kube.Kubernetes.CoreV1().RESTClient().Post().Namespace(env.Namespace).
		Resource("pods").Name(w.pod).SubResource("exec").VersionedParams(&corev1.PodExecOptions{
		Container: "writer", Command: []string{"touch", "/tmp/stop-writer"}, Stderr: true,
	}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(env.Kube.Config, http.MethodPost, req.URL())
	if err != nil {
		return fmt.Errorf("create exec client for writer %s: %w", w.pod, err)
	}
	stopCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var stderr bytes.Buffer
	if err := executor.StreamWithContext(stopCtx, remotecommand.StreamOptions{Stderr: &stderr}); err != nil {
		return fmt.Errorf("stop writer %s: %w (%s)", w.pod, err, stderr.String())
	}
	return w.wait(ctx, env, func() bool { return w.isStopped() })
}

func s74VerifyWrites(ctx context.Context, env *runner.Env, run *s74Run) error {
	w := run.writer
	if err := w.wait(ctx, env, func() bool { return w.hasAckAfter(run.healthyAt) }); err != nil {
		return err
	}
	if err := w.stop(ctx, env); err != nil {
		return err
	}
	attempts, _ := w.snapshot()
	coverageErr := s74CheckWriteCoverage(attempts, run.observer.Samples(), env.FG, run.base.Groups[env.FG].ActiveSite, run.upgradeAt, run.healthyAt)
	dataErr := s74CheckReplicatedWrites(ctx, env, run)
	if err := errors.Join(coverageErr, dataErr); err != nil {
		return err
	}
	env.Capture.Measure(fmt.Sprintf("upgrade client acknowledged %d writes, all present at every site with identical GTID sets and zero errant GTIDs; longest gap between ACKs %s", len(s74AckIDs(attempts)), s74MaxAckGap(attempts)))
	return nil
}

func s74CheckWriteCoverage(attempts []s74Attempt, samples []pacedSample, group, initialSite string, upgradeAt, healthyAt time.Time) error {
	before, after := false, false
	for _, a := range attempts {
		if a.Outcome == "ack" && a.End != nil {
			before = before || !a.End.After(upgradeAt)
			after = after || !a.Start.Before(healthyAt)
		}
	}
	if !before || !after {
		return fmt.Errorf("missing client ACK before upgrade (%t) or after all groups became healthy (%t)", before, after)
	}
	h := s74HandoffWindow(samples, group, initialSite, upgradeAt, healthyAt)
	if h == nil {
		return fmt.Errorf("no sampled handoff of %s from %s during the upgrade", group, initialSite)
	}
	for _, a := range attempts {
		if a.End != nil && !a.Start.Before(upgradeAt) && !a.Start.After(h.FirstNew) && !a.End.Before(h.LastOld) {
			return nil
		}
	}
	return fmt.Errorf("no client attempt overlapped the handoff observation window %s through %s", h.LastOld, h.FirstNew)
}

type s74Handoff struct {
	From, To          string
	LastOld, FirstNew time.Time
}

// Report the observation bracket, since the exact handoff instant is unknown.
func s74HandoffWindow(samples []pacedSample, group, initialSite string, upgradeAt, healthyAt time.Time) *s74Handoff {
	if initialSite == "" || upgradeAt.IsZero() {
		return nil
	}
	lastOld := upgradeAt
	for _, sample := range samples {
		g := sample.Groups[group]
		at := g.StatusObservedAt
		if at.Before(upgradeAt) || (!healthyAt.IsZero() && at.After(healthyAt)) || g.ActiveSite == "" {
			continue
		}
		if g.ActiveSite == initialSite {
			lastOld = at
			continue
		}
		return &s74Handoff{From: initialSite, To: g.ActiveSite, LastOld: lastOld, FirstNew: at}
	}
	return nil
}

func s74AckIDs(attempts []s74Attempt) []int {
	var ids []int
	for _, a := range attempts {
		if a.Outcome == "ack" {
			ids = append(ids, a.Sequence)
		}
	}
	return ids
}

func s74MaxAckGap(attempts []s74Attempt) time.Duration {
	var previous time.Time
	var longest time.Duration
	for _, a := range attempts {
		if a.Outcome != "ack" || a.End == nil {
			continue
		}
		if !previous.IsZero() {
			longest = max(longest, a.End.Sub(previous))
		}
		previous = *a.End
	}
	return longest
}

type s74SiteConvergence struct {
	Site                  string `json:"site"`
	Role                  string `json:"role"`
	ServerUUID            string `json:"serverUUID,omitempty"`
	GtidExecuted          string `json:"gtidExecuted,omitempty"`
	MissingTransactions   int64  `json:"missingTransactions"`
	ErrantTransactions    int64  `json:"errantTransactions"`
	MissingGtid           string `json:"missingGtid,omitempty"`
	ErrantGtid            string `json:"errantGtid,omitempty"`
	RowCount              int    `json:"rowCount"`
	MissingAckIDs         []int  `json:"missingAckIDs,omitempty"`
	MissingRunIDs         []int  `json:"missingRunIDs,omitempty"`
	ExtraRunIDs           []int  `json:"extraRunIDs,omitempty"`
	SourceDelaySeconds    int64  `json:"sourceDelaySeconds"`
	DelayMeasured         bool   `json:"delayMeasured,omitempty"`
	ReplicaReadOnly       bool   `json:"replicaReadOnly,omitempty"`
	ReplicaHasChannel     bool   `json:"replicaHasChannel,omitempty"`
	DivergentGtid         string `json:"divergentGtid,omitempty"`
	DivergentTransactions int64  `json:"divergentTransactions,omitempty"`
	RecoveryState         string `json:"recoveryState,omitempty"`
	Error                 string `json:"error,omitempty"`
}

func s74CheckReplicatedWrites(ctx context.Context, env *runner.Env, run *s74Run) error {
	checkCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	fg, err := env.Kube.GetMFGNamed(checkCtx, env.Namespace, env.FG)
	if err != nil {
		return err
	}
	active := fg.Status.ActiveSite
	if fg.Status.LastFailover != nil {
		run.promotionTarget = fg.Status.LastFailover.Target
		run.promotionGtid = fg.Status.LastFailover.PromotionGtidExecuted
	} else {
		run.promotionTarget = ""
		run.promotionGtid = ""
	}
	clients := make(map[string]*pgmysql.SiteClient, len(fg.Spec.Sites))
	var openProblems []error
	for _, site := range fg.Spec.Sites {
		c, err := pgmysql.Open(checkCtx, env.Kube, env.Namespace, env.FG, site.Name, env.Creds)
		if err != nil {
			openProblems = append(openProblems, fmt.Errorf("open final site %s: %w", site.Name, err))
			continue
		}
		defer func() { _ = c.Close() }()
		clients[site.Name] = c
	}
	if clients[active] == nil || len(fg.Spec.Sites) < 2 {
		return errors.Join(append(openProblems, fmt.Errorf("need final writer and at least one replica, active=%q, open=%d/%d", active, len(clients), len(fg.Spec.Sites)))...)
	}

	var problems []error
	problems = append(problems, openProblems...)

	for _, site := range fg.Spec.Sites {
		c := clients[site.Name]
		if c == nil {
			continue
		}
		query := "SELECT @@global.read_only AND @@global.super_read_only"
		role := "fenced replica"
		if site.Name == active {
			query = "SELECT NOT (@@global.read_only OR @@global.super_read_only)"
			role = "writable primary"
		}
		valid, err := c.ScalarInt(checkCtx, query)
		if err != nil {
			problems = append(problems, fmt.Errorf("check final site %s is a %s: %w", site.Name, role, err))
		} else if valid != 1 {
			problems = append(problems, fmt.Errorf("final site %s did not have the MySQL flags of a %s", site.Name, role))
		}
	}

	attempts, _ := run.writer.snapshot()
	ackIDs := s74AckIDs(attempts)
	sourceHost := playgroundInternalSiteHost(env.FG, active, env.Namespace)

	// Take a quiescent snapshot across all sites; retry briefly if the writer's
	// barrier moves between the initial read and the post-replica recheck.
	var (
		writerBarrier string
		writerUUID    string
		writerIDs     map[int]bool
		siteSnaps     map[string]s74SiteConvergence
		siteIDMaps    map[string]map[int]bool
		replicaErrs   map[string]error
	)
	retryDeadline := time.Now().Add(30 * time.Second)
	for {
		gtid, err := clients[active].GtidExecuted(checkCtx)
		if err != nil || gtid == "" {
			return errors.Join(append(problems, fmt.Errorf("read final writer %s GTID barrier: set=%q, error=%v", active, gtid, err))...)
		}
		wUUID, err := s74QueryServerUUID(checkCtx, clients[active])
		if err != nil {
			return errors.Join(append(problems, fmt.Errorf("read final writer %s server_uuid: %w", active, err))...)
		}
		wIDs, err := s74QueryRunIDs(checkCtx, clients[active], run.writer.id)
		if err != nil {
			return errors.Join(append(problems, fmt.Errorf("read final writer %s run IDs: %w", active, err))...)
		}

		// Wait on all replicas concurrently so two replicas do not exhaust the
		// shared context budget sequentially.
		var wg sync.WaitGroup
		var mu sync.Mutex
		snaps := map[string]s74SiteConvergence{
			active: {
				Site:         active,
				Role:         "writable primary",
				ServerUUID:   wUUID,
				GtidExecuted: strings.ReplaceAll(strings.TrimSpace(gtid), "\n", ""),
				RowCount:     len(wIDs),
			},
		}
		idMaps := map[string]map[int]bool{active: wIDs}
		rErrs := map[string]error{}

		for _, site := range fg.Spec.Sites {
			if site.Name == active {
				continue
			}
			c := clients[site.Name]
			if c == nil {
				continue
			}
			wg.Add(1)
			go func(siteName string, c *pgmysql.SiteClient) {
				defer wg.Done()
				sc := s74SiteConvergence{Site: siteName, Role: "fenced replica"}
				var rErrsLocal []error
				if bErr := s74CheckReplicaBarrier(checkCtx, c, sourceHost, gtid); bErr != nil {
					rErrsLocal = append(rErrsLocal, bErr)
				}
				if u, err := s74QueryServerUUID(checkCtx, c); err == nil && u != "" {
					sc.ServerUUID = u
				} else {
					rErrsLocal = append(rErrsLocal, fmt.Errorf("read server_uuid: %v", err))
				}
				if g, err := c.GtidExecuted(checkCtx); err == nil && strings.TrimSpace(g) != "" {
					sc.GtidExecuted = strings.ReplaceAll(strings.TrimSpace(g), "\n", "")
				} else {
					rErrsLocal = append(rErrsLocal, fmt.Errorf("read gtid_executed (set=%q): %v", g, err))
				}
				if ro, hasCh, delay, err := s70ReplicaDelay(checkCtx, c); err == nil {
					sc.DelayMeasured = true
					sc.ReplicaReadOnly = ro
					sc.ReplicaHasChannel = hasCh
					sc.SourceDelaySeconds = delay
				} else {
					rErrsLocal = append(rErrsLocal, fmt.Errorf("read SOURCE_DELAY: %w", err))
				}
				ids, idErr := s74QueryRunIDs(checkCtx, c, run.writer.id)
				if idErr == nil {
					sc.RowCount = len(ids)
				} else {
					rErrsLocal = append(rErrsLocal, fmt.Errorf("read run IDs: %w", idErr))
				}
				joined := errors.Join(rErrsLocal...)
				if joined != nil {
					sc.Error = joined.Error()
				}
				mu.Lock()
				snaps[siteName] = sc
				if idErr == nil {
					idMaps[siteName] = ids
				}
				if joined != nil {
					rErrs[siteName] = joined
				}
				mu.Unlock()
			}(site.Name, c)
		}
		wg.Wait()

		// Recheck the writer's GTID after reading every replica so a moving
		// writer barrier never falsely flags a replica as holding errant GTIDs.
		gtidAfter, errAfter := clients[active].GtidExecuted(checkCtx)
		wUUIDAfter, uErrAfter := s74QueryServerUUID(checkCtx, clients[active])
		sameBarrier := errAfter == nil && uErrAfter == nil && wUUIDAfter == wUUID
		if sameBarrier {
			sameBarrier, _ = s74GTIDEqual(gtid, gtidAfter)
		}

		writerBarrier, writerUUID, writerIDs = gtid, wUUID, wIDs
		siteSnaps, siteIDMaps, replicaErrs = snaps, idMaps, rErrs
		if sameBarrier || time.Now().After(retryDeadline) || checkCtx.Err() != nil {
			if !sameBarrier {
				problems = append(problems, fmt.Errorf("final writer %s GTID barrier moved during convergence check (%q -> %q)", active, gtid, gtidAfter))
			}
			break
		}
		select {
		case <-checkCtx.Done():
			break
		case <-time.After(time.Second):
		}
	}

	run.finalWriter, run.barrier = active, writerBarrier
	_ = writerUUID

	// Read fresh CR status to verify zero divergence reported on every site.
	freshFG, fgErr := env.Kube.GetMFGNamed(checkCtx, env.Namespace, env.FG)
	if fgErr != nil {
		problems = append(problems, fmt.Errorf("read fresh %s status: %w", env.FG, fgErr))
		freshFG = fg
	} else {
		problems = append(problems, s74CheckCRConvergence(freshFG, active))
		if freshFG.Status.LastFailover != nil {
			run.promotionTarget = freshFG.Status.LastFailover.Target
			run.promotionGtid = freshFG.Status.LastFailover.PromotionGtidExecuted
		} else {
			run.promotionTarget = ""
			run.promotionGtid = ""
		}
	}

	crBySite := map[string]v1beta1.SiteStatus{}
	for _, st := range freshFG.Status.Sites {
		crBySite[st.Name] = st
	}

	convergence := make([]s74SiteConvergence, 0, len(fg.Spec.Sites))
	for _, site := range fg.Spec.Sites {
		sc, ok := siteSnaps[site.Name]
		if !ok {
			sc = s74SiteConvergence{Site: site.Name, Error: "client unavailable"}
		}
		if st, exists := crBySite[site.Name]; exists {
			sc.DivergentGtid = st.DivergentGtid
			if st.DivergentTransactionCount != nil {
				sc.DivergentTransactions = *st.DivergentTransactionCount
			}
			sc.RecoveryState = string(st.RecoveryState)
		}
		if rErr := replicaErrs[site.Name]; rErr != nil {
			problems = append(problems, fmt.Errorf("final replica %s: %w", site.Name, rErr))
		}
		if site.Name != active {
			if err := s74ValidateReplicaConvergence(sc); err != nil {
				problems = append(problems, fmt.Errorf("final replica %s: %w", site.Name, err))
			}
		}
		if sc.GtidExecuted == "" {
			problems = append(problems, fmt.Errorf("site %s returned empty gtid_executed", site.Name))
		} else {
			missingTx, missingGtid, errantTx, errantGtid, gErr := s74CompareGTIDSets(writerBarrier, sc.GtidExecuted)
			if gErr != nil {
				problems = append(problems, fmt.Errorf("compare GTIDs for %s: %w", site.Name, gErr))
			} else {
				sc.MissingTransactions, sc.MissingGtid = missingTx, missingGtid
				sc.ErrantTransactions, sc.ErrantGtid = errantTx, errantGtid
				if missingTx > 0 {
					problems = append(problems, fmt.Errorf("site %s is missing %d transactions relative to final writer %s (%s)", site.Name, missingTx, active, missingGtid))
				}
				if errantTx > 0 {
					problems = append(problems, fmt.Errorf("site %s holds %d errant transactions absent from final writer %s (%s)", site.Name, errantTx, active, errantGtid))
				}
			}
		}
		if ids, have := siteIDMaps[site.Name]; have {
			if missingAck := s74MissingIDs(ackIDs, ids); len(missingAck) > 0 {
				sc.MissingAckIDs = missingAck
				problems = append(problems, fmt.Errorf("site %s: run %s is missing %d acknowledged IDs (first: %v)", site.Name, run.writer.id, len(missingAck), missingAck[:min(20, len(missingAck))]))
			}
			if site.Name != active {
				missingRun, extraRun := s74DiffRunIDs(writerIDs, ids)
				sc.MissingRunIDs, sc.ExtraRunIDs = missingRun, extraRun
				if len(missingRun) > 0 || len(extraRun) > 0 {
					problems = append(problems, fmt.Errorf("site %s run %s ID set diverges from final writer %s (missing=%d first=%v, extra=%d first=%v)",
						site.Name, run.writer.id, active, len(missingRun), missingRun[:min(20, len(missingRun))], len(extraRun), extraRun[:min(20, len(extraRun))]))
				}
			}
		}
		convergence = append(convergence, sc)
	}
	run.convergence = convergence
	return errors.Join(problems...)
}

func s74ValidateReplicaConvergence(sc s74SiteConvergence) error {
	var problems []error
	if sc.ServerUUID == "" {
		problems = append(problems, errors.New("server_uuid measurement missing"))
	}
	if !sc.DelayMeasured {
		problems = append(problems, errors.New("SOURCE_DELAY measurement missing"))
	} else {
		if !sc.ReplicaReadOnly || !sc.ReplicaHasChannel {
			problems = append(problems, fmt.Errorf("expected read-only configured replica (readOnly=%t hasChannel=%t)", sc.ReplicaReadOnly, sc.ReplicaHasChannel))
		}
		if sc.SourceDelaySeconds != 0 {
			problems = append(problems, fmt.Errorf("still has SOURCE_DELAY=%d (want 0)", sc.SourceDelaySeconds))
		}
	}
	return errors.Join(problems...)
}

func s74CompareGTIDSets(writerRaw, siteRaw string) (missingTx int64, missingGtid string, errantTx int64, errantGtid string, err error) {
	writerSet, err := brmysql.ParseGTIDSet(strings.ReplaceAll(writerRaw, "\n", ""))
	if err != nil {
		return 0, "", 0, "", fmt.Errorf("parse writer GTID %q: %w", writerRaw, err)
	}
	siteSet, err := brmysql.ParseGTIDSet(strings.ReplaceAll(siteRaw, "\n", ""))
	if err != nil {
		return 0, "", 0, "", fmt.Errorf("parse site GTID %q: %w", siteRaw, err)
	}
	missing := writerSet.Subtract(siteSet)
	errant := siteSet.Subtract(writerSet)
	return missing.TransactionCount(), missing.String(), errant.TransactionCount(), errant.String(), nil
}

func s74DiffRunIDs(writerIDs, siteIDs map[int]bool) (missing, extra []int) {
	for id := range writerIDs {
		if !siteIDs[id] {
			missing = append(missing, id)
		}
	}
	for id := range siteIDs {
		if !writerIDs[id] {
			extra = append(extra, id)
		}
	}
	sort.Ints(missing)
	sort.Ints(extra)
	return missing, extra
}

func s74CheckCRConvergence(fg *v1beta1.MysqlFailoverGroup, active string) error {
	var problems []error
	if fg.Status.ActiveSite != active {
		problems = append(problems, fmt.Errorf("CR status.activeSite=%q, want %q", fg.Status.ActiveSite, active))
	}
	byName := make(map[string]v1beta1.SiteStatus, len(fg.Status.Sites))
	for _, st := range fg.Status.Sites {
		byName[st.Name] = st
	}
	for _, specSite := range fg.Spec.Sites {
		st, ok := byName[specSite.Name]
		if !ok {
			problems = append(problems, fmt.Errorf("CR status.sites missing spec site %s", specSite.Name))
			continue
		}
		var divCount int64
		if st.DivergentTransactionCount != nil {
			divCount = *st.DivergentTransactionCount
		}
		if st.DivergentGtid != "" || divCount > 0 {
			problems = append(problems, fmt.Errorf("CR status reports divergence on site %s (%d tx: %s)", specSite.Name, divCount, st.DivergentGtid))
		}
		if st.RecoveryState == v1beta1.RecoveryStateBlocked {
			problems = append(problems, fmt.Errorf("CR status reports site %s in RecoveryBlocked", specSite.Name))
		}
	}
	for _, c := range fg.Status.Conditions {
		if c.Type == v1beta1.ConditionDegraded && c.Status == metav1.ConditionTrue && c.Reason == v1beta1.ReasonDivergentTransactions {
			problems = append(problems, fmt.Errorf("CR condition Degraded=True with reason %s (%s)", c.Reason, c.Message))
		}
	}
	return errors.Join(problems...)
}

func s74CheckReplicaBarrier(ctx context.Context, c *pgmysql.SiteClient, source, gtid string) error {
	rc, err := c.ScalarInt(ctx, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, 60)", gtid)
	if err != nil || rc != 0 {
		return fmt.Errorf("failed GTID barrier (result %d, error %v)", rc, err)
	}
	// A reconnect can briefly outlast catch-up. Bound this independently
	// from the GTID barrier and never retry a missing acknowledged ID.
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for {
		status, err := c.ShowReplicaStatus(waitCtx)
		if err == nil && status.Configured && status.IORunning && status.SQLRunning && canonicalMySQLHost(status.SourceHost) == source {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("expected healthy replication from %s (status %+v, error %v): %w", source, status, err, waitCtx.Err())
		case <-time.After(time.Second):
		}
	}
}

func s74MissingIDs(expected []int, seen map[int]bool) []int {
	var missing []int
	for _, id := range expected {
		if !seen[id] {
			missing = append(missing, id)
		}
	}
	return missing
}

func s74OperatorImage(ctx context.Context, env *runner.Env) (string, error) {
	dep, err := env.Kube.GetDeployment(ctx, env.OperatorNS(), pacedOperatorDeployment)
	if err != nil {
		return "", err
	}
	c, err := pacedOperatorContainerOf(dep)
	if err != nil {
		return "", err
	}
	return c.Image, nil
}

func s74TargetRevision() string {
	if sha := os.Getenv("GITHUB_SHA"); sha != "" {
		return sha
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				return setting.Value
			}
		}
	}
	return ""
}

func s74WriteReport(env *runner.Env, run *s74Run, failure error) error {
	report := struct {
		SourceChart, TargetRevision, SourceOperatorImage, TargetOperatorImage string
		UpgradeStarted, AllGroupsHealthy                                      time.Time
		RunID, ServiceHost, Failure, JournalError                             string
		ClientPauseSeconds, ClientTimeoutSeconds, ObserverCadenceSeconds      float64
		Handoff                                                               *s74Handoff
		LagHandoff                                                            *s74LagReport        `json:",omitempty"`
		SiteConvergence                                                       []s74SiteConvergence `json:",omitempty"`
		LongestAckGapMilliseconds                                             int64
		AcknowledgedWrites, ObserverReadFailures                              int
		ObserverLastError                                                     string
		JournalStopped                                                        bool
		Attempts                                                              []s74Attempt
		Source                                                                pacedSample
		Samples                                                               []pacedSample
		FinalWriter, GTIDBarrier                                              string
	}{
		SourceChart: os.Getenv("BLOODRAVEN_UPGRADE_FROM"), TargetRevision: s74TargetRevision(),
		SourceOperatorImage: run.sourceImage, TargetOperatorImage: run.targetImage,
		UpgradeStarted: run.upgradeAt, AllGroupsHealthy: run.healthyAt,
		ClientPauseSeconds: 0.5, ClientTimeoutSeconds: 4, ObserverCadenceSeconds: 1,
		JournalError: run.journalError, Source: run.base,
		FinalWriter: run.finalWriter, GTIDBarrier: run.barrier,
		SiteConvergence: run.convergence,
	}
	if failure != nil {
		report.Failure = failure.Error()
	}
	var ackIDs []int
	if w := run.writer; w != nil {
		attempts, stopped := w.snapshot()
		ackIDs = s74AckIDs(attempts)
		report.RunID, report.ServiceHost, report.Attempts, report.JournalStopped = w.id, w.host, attempts, stopped
		report.AcknowledgedWrites = len(ackIDs)
		report.LongestAckGapMilliseconds = s74MaxAckGap(attempts).Milliseconds()
	}
	if run.lag != nil {
		snap := run.lag.Snapshot()
		s74FinalizeLagReport(&snap, ackIDs, run.promotionTarget, run.promotionGtid)
		report.LagHandoff = &snap
	}
	if run.observer != nil {
		report.Samples = run.observer.Samples()
		report.Handoff = s74HandoffWindow(report.Samples, env.FG, run.base.Groups[env.FG].ActiveSite, run.upgradeAt, run.healthyAt)
		n, err := run.observer.Failures()
		report.ObserverReadFailures = n
		if err != nil {
			report.ObserverLastError = err.Error()
		}
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	return env.Capture.WriteFile(s74ReportFile, data)
}
