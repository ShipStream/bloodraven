package component

import (
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

// A server that hangs (SIGSTOP, a stalled volume) answers nothing: every
// read of it runs out its connection's 4s deadline. When it hangs right
// after it answered a poll's liveness probe, the rest of that poll used to
// read it again and again (source convergence, the GTID audit, old-primary
// recovery, the empty-site check), 4s each, before the first failed probe
// could count: about 16s on top of the detection (scenario 57, 2 of 47 CI
// runs over its 35s budget).

// hungReadCost is what one read of a hung server costs the poll loop
// (internal/mysql statusNetTimeout).
const hungReadCost = 4 * time.Second

// hangingMySQL is a mockMySQL whose reads hang once freeze has been
// reached. A hung read advances the fake clock by hungReadCost and fails
// like the driver's read deadline.
type hangingMySQL struct {
	*mockMySQL
	clk *clock.FakeClock

	mu   sync.Mutex
	hung bool
	// freezeAfter hangs the server right after it answered this statement
	// that many times more.
	freezeAfter map[string]int
	// failOnce makes the next call of a statement fail with that error.
	failOnce map[string]error
	hungFor  []string
	// hungIn is the poll step (a TopologyManager method) each read of
	// hungFor belongs to.
	hungIn []string
}

// pollSteps are the steps of a poll a hung read is attributed to, by the
// method that is on its call stack.
var pollSteps = []string{"checkSourceConvergence", "auditFollowerDivergence", "checkRecoveryWithConvergence", "detectEmptySite"}

func pollStep() string {
	stack := string(debug.Stack())
	for _, step := range pollSteps {
		if strings.Contains(stack, ")."+step+"(") {
			return step
		}
	}
	return "probe"
}

func (m *hangingMySQL) before(ctx context.Context, stmt string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.hung {
		m.hungFor = append(m.hungFor, stmt)
		m.hungIn = append(m.hungIn, pollStep())
		cost := hungReadCost
		if deadline, ok := ctx.Deadline(); ok {
			// The caller's deadline ends the read when it comes first.
			cost = min(cost, time.Until(deadline).Round(500*time.Millisecond))
		}
		m.clk.Advance(cost)
		return fmt.Errorf("%s: %w", stmt, mysqldriver.ErrInvalidConn)
	}
	if err := m.failOnce[stmt]; err != nil {
		delete(m.failOnce, stmt)
		return err
	}
	if n, ok := m.freezeAfter[stmt]; ok {
		if n <= 1 {
			m.hung = true
			delete(m.freezeAfter, stmt)
		} else {
			m.freezeAfter[stmt] = n - 1
		}
	}
	return nil
}

func (m *hangingMySQL) freezeAfterNext(stmt string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.freezeAfter = map[string]int{stmt: n}
}

func (m *hangingMySQL) failNextWith(stmt string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failOnce = map[string]error{stmt: err}
}

func (m *hangingMySQL) setHung(hung bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hung = hung
}

// takeHungReads returns the reads that hung since the last call.
func (m *hangingMySQL) takeHungReads() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := m.hungFor
	m.hungFor, m.hungIn = nil, nil
	return out
}

func (m *hangingMySQL) hungSteps() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.hungIn)
}

func (m *hangingMySQL) CheckReadOnly(ctx context.Context) (bool, error) {
	if err := m.before(ctx, "CheckReadOnly"); err != nil {
		return false, err
	}
	return m.mockMySQL.CheckReadOnly(ctx)
}

func (m *hangingMySQL) GetGtidExecuted(ctx context.Context) (string, error) {
	if err := m.before(ctx, "GetGtidExecuted"); err != nil {
		return "", err
	}
	return m.mockMySQL.GetGtidExecuted(ctx)
}

func (m *hangingMySQL) ShowReplicaStatus(ctx context.Context) (*mysql.ReplicaStatus, error) {
	if err := m.before(ctx, "ShowReplicaStatus"); err != nil {
		return nil, err
	}
	return m.mockMySQL.ShowReplicaStatus(ctx)
}

func (m *hangingMySQL) HasUserSchemas(ctx context.Context) (bool, error) {
	if err := m.before(ctx, "HasUserSchemas"); err != nil {
		return false, err
	}
	return m.mockMySQL.HasUserSchemas(ctx)
}

type hangHarness struct {
	*testHarness
	primary *hangingMySQL
	standby *hangingMySQL
	readers []*hangingMySQL
}

// newHangHarness is a group with primary dc1, standby dc2 and readers,
// with every follow-up step of a poll enabled (bootstrap configured, so
// recovery and the empty-site check run).
func newHangHarness(t *testing.T, readers int) *hangHarness {
	t.Helper()
	logger := newQuietLogger()
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	sites := defaultTwoSiteConfig()
	mk := func(readOnly bool) *hangingMySQL {
		m := &mockMySQL{readOnly: readOnly, superReadOnly: readOnly, gtidExecuted: "uuid1:1-10"}
		if readOnly {
			m.replicaStatus = &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: sites[0].Host}
		}
		return &hangingMySQL{mockMySQL: m, clk: clk}
	}
	h := &hangHarness{primary: mk(false), standby: mk(true)}
	checkers := []mysql.Checker{h.primary, h.standby}
	for i := 0; i < readers; i++ {
		r := mk(true)
		name := fmt.Sprintf("reader%d", i+1)
		sites = append(sites, controller.SiteTopologyConfig{Name: name, Zone: "lion-" + name,
			Role: state.SiteRoleReadOnly, Host: "mysql-lion-" + name + ".default.svc.cluster.local"})
		h.readers = append(h.readers, r)
		checkers = append(checkers, r)
	}
	cfg := controller.TopologyConfig{
		Name: "lion", Sites: sites, PollInterval: int64(2 * time.Second),
		FailureThreshold: 3, RecoveryThreshold: 2, FailoverCooldown: 0,
	}
	hub, dns, tainter := platform.NewHub(logger), &mockDNS{}, newMockTainter()
	tm := controller.NewTopologyManagerWithClock(cfg, checkers, controller.NewFailoverController(logger), nil,
		controller.NewBootstrapController(logger), controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "replpass"},
		tainter, hub, dns, logger, clk)
	h.testHarness = &testHarness{tm: tm, dc1MySQL: h.primary.mockMySQL, dc2MySQL: h.standby.mockMySQL,
		tainter: tainter, dns: dns, hub: hub, logger: logger, clock: clk}
	// Past the first audit, with replication debounced healthy.
	for i := 0; i < 4; i++ {
		h.step()
	}
	return h
}

// stopChannel leaves a follower's channel configured (from source, or its
// present one when empty) with its applier stopped.
func (m *hangingMySQL) stopChannel(source string) {
	m.mockMySQL.mu.Lock()
	defer m.mockMySQL.mu.Unlock()
	m.replicaStatus.SQLRunning = false
	if source != "" {
		m.replicaStatus.SourceHost = source
	}
}

// dropChannel leaves a read-only site without a channel, holding gtid.
func (m *hangingMySQL) dropChannel(gtid string) {
	m.mockMySQL.mu.Lock()
	defer m.mockMySQL.mu.Unlock()
	m.replicaStatus = nil
	m.gtidExecuted = gtid
}

// step is one round of Run's loop: a poll, then the poll interval. It
// returns how long the poll took.
func (h *hangHarness) step() time.Duration {
	start := h.clock.Now()
	h.tm.PollAsRunForSim(context.Background())
	took := h.clock.Since(start)
	h.clock.Advance(2 * time.Second)
	return took
}

func (h *hangHarness) siteState(site string) v1beta1.SiteState {
	for _, s := range h.tm.Status().Sites {
		if s.Name == site {
			return s.State
		}
	}
	return v1beta1.SiteStateUnknown
}

// A primary that hangs right after it answered a poll's probe costs that
// poll one read timeout, whichever step reads it first, and is declared
// unreachable after three failed probes, as before.
func TestHungPrimary_AfterProbeCostsOneReadTimeout(t *testing.T) {
	for _, tc := range []struct {
		name string
		// arrange prepares the followers before the freeze.
		arrange func(h *hangHarness)
		// stmt and n: the primary hangs after answering stmt n times more.
		stmt string
		n    int
		// step is the one the lost read must belong to.
		step string
	}{
		{name: "healthy followers, hung before convergence confirms it", stmt: "CheckReadOnly", n: 1, step: "checkSourceConvergence"},
		{name: "healthy followers, hung in the audit", stmt: "CheckReadOnly", n: 3, step: "auditFollowerDivergence"},
		{name: "one follower to converge, hung in its GTID check", stmt: "CheckReadOnly", n: 2, step: "checkSourceConvergence",
			arrange: func(h *hangHarness) { h.standby.stopChannel("") }},
		{name: "two followers to converge, hung in the first one's GTID check", stmt: "CheckReadOnly", n: 2, step: "checkSourceConvergence",
			arrange: func(h *hangHarness) {
				h.standby.stopChannel("")
				h.readers[0].stopChannel("")
			}},
		{name: "a follower without a channel, hung in recovery", stmt: "CheckReadOnly", n: 4, step: "checkRecoveryWithConvergence",
			arrange: func(h *hangHarness) { h.standby.dropChannel("uuid1:1-10") }},
		{name: "two schemaless followers with foreign transactions, hung in the empty-site check", stmt: "CheckReadOnly", n: 5, step: "detectEmptySite",
			arrange: func(h *hangHarness) {
				h.readers[0].dropChannel("uuid8:1-3")
				h.readers[1].dropChannel("uuid9:1-3")
				none := false
				h.readers[0].hasUserSchemas, h.readers[1].hasUserSchemas = &none, &none
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHangHarness(t, 2)
			// The next audit pass is due.
			h.clock.Advance(time.Minute)
			if tc.arrange != nil {
				tc.arrange(h)
			}
			h.primary.freezeAfterNext(tc.stmt, tc.n)
			frozen := h.clock.Now()

			took := h.step()
			steps := h.primary.hungSteps()
			reads := h.primary.takeHungReads()
			if len(reads) == 0 || steps[0] != tc.step {
				t.Fatalf("setup: the primary hung in %v (%v), want first in %s", steps, reads, tc.step)
			}
			if len(reads) != 1 || took > hungReadCost {
				t.Errorf("the poll read the hung primary %d times (%v) and took %s; want one read and at most %s", len(reads), reads, took, hungReadCost)
			}
			if got := h.siteState("dc1"); got != v1beta1.SiteStateWritable {
				t.Fatalf("dc1 = %s after a poll whose probe it answered, want Writable: a failed later read is no failed probe", got)
			}

			for probe := 1; probe <= 3; probe++ {
				if probe == 3 {
					// The lost read, two failed probes and three poll
					// intervals; the third probe is the last thing left.
					if d := h.clock.Since(frozen); d > 3*hungReadCost+3*2*time.Second {
						t.Errorf("the third failed probe started %s after the freeze, want at most 18s", d)
					}
				}
				h.step()
				if reads := h.primary.takeHungReads(); probe < 3 && (len(reads) != 1 || reads[0] != "CheckReadOnly") {
					t.Errorf("failed probe %d: the poll read the hung primary %v, want its probe alone", probe, reads)
				}
				want := v1beta1.SiteStateWritable
				if probe == 3 {
					want = v1beta1.SiteStateUnreachable
				}
				if got := h.siteState("dc1"); got != want {
					t.Fatalf("dc1 = %s after %d failed probes, want %s", got, probe, want)
				}
			}
		})
	}
}

// A primary that is slow for one read, or for up to two probes, keeps its
// role: nothing but three failed probes in a row counts against it.
func TestHungPrimary_SlowButLiveIsNotFailedOver(t *testing.T) {
	h := newHangHarness(t, 1)
	for round := 0; round < 6; round++ {
		h.clock.Advance(time.Minute)
		h.primary.freezeAfterNext("CheckReadOnly", 1)
		h.step()
		h.step()
		h.step()
		h.primary.setHung(false)
		h.step()
		if got := h.siteState("dc1"); got != v1beta1.SiteStateWritable {
			t.Fatalf("round %d: dc1 = %s, want Writable", round, got)
		}
	}
	if !h.standby.isReadOnly() {
		t.Error("the standby was promoted beside a live primary")
	}
}

// The mark a failed read leaves ends with its poll, and only a server that
// did not answer leaves one: a SQL error is an answer.
func TestHungPrimary_FailedReadDefersOnlyItsPoll(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		skips bool
	}{
		{name: "no answer", err: mysqldriver.ErrInvalidConn, skips: true},
		{name: "SQL error", err: &mysqldriver.MySQLError{Number: 1227, Message: "access denied"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHangHarness(t, 0)
			h.standby.dropChannel("uuid1:1-10")
			// Recovery's comparison reads the primary's set and fails.
			h.primary.failNextWith("GetGtidExecuted", tc.err)
			before := h.primary.callCount("CheckReadOnly")
			h.step()
			// The probe, convergence and recovery confirm the primary; the
			// empty-site check after them does only when it still answers.
			want := 4
			if tc.skips {
				want = 3
			}
			if got := h.primary.callCount("CheckReadOnly") - before; got != want {
				t.Errorf("the poll confirmed the primary %d times, want %d", got, want)
			}
			// Recovery's own retry delay, then the follower is rejoined.
			h.clock.Advance(time.Minute)
			h.step()
			h.step()
			if h.standby.callCount("StartReplica") == 0 {
				t.Error("the follower was never rejoined after the failed read")
			}
		})
	}
}

// downReaderHarness is a hang harness whose reader hangs and is
// Unreachable, with its probe backoff elapsed.
func downReaderHarness(t *testing.T) (*hangHarness, *hangingMySQL) {
	t.Helper()
	h := newHangHarness(t, 1)
	reader := h.readers[0]
	reader.setHung(true)
	for i := 0; i < 8; i++ {
		h.step()
	}
	if got := h.siteState("reader1"); got != v1beta1.SiteStateUnreachable {
		t.Fatalf("setup: reader1 = %s, want Unreachable", got)
	}
	return h, reader
}

// While a primary's failure is being counted, the due probe of a reader
// that is already Unreachable and hangs costs the poll 2s, not its full 4s
// timeout: it would only delay the next count (scenario 58).
func TestHungReader_BrieflyProbedWhilePrimaryFailureIsCounted(t *testing.T) {
	h, reader := downReaderHarness(t)
	h.primary.setError(errDown)
	h.step() // the first failed probe; the reader may be due here
	reader.takeHungReads()
	h.clock.Advance(time.Minute) // the reader's backoff has elapsed
	if took := h.step(); took != 2*time.Second {
		t.Errorf("the second failed probe's poll took %s, want 2s", took)
	}
	if reads := reader.takeHungReads(); !slices.Equal(reads, []string{"CheckReadOnly"}) {
		t.Errorf("the second failed probe's poll read the hung reader %v, want its probe alone", reads)
	}
	h.step()
	// The reader's backoff goes on from the brief probe. The failover at
	// the third count reads every site's set beside the promotion
	// (readOwnLossWitnesses); that is no probe.
	if reads := reader.takeHungReads(); slices.Contains(reads, "CheckReadOnly") {
		t.Errorf("the hung reader was probed again at the third count (reads %v)", reads)
	}
	if got := h.siteState("dc1"); got != v1beta1.SiteStateUnreachable {
		t.Errorf("dc1 = %s after three failed probes, want Unreachable", got)
	}

	reader.setHung(false)
	h.clock.Advance(time.Minute)
	for i := 0; i < 3; i++ {
		h.step()
	}
	if got := h.siteState("reader1"); got != v1beta1.SiteStateReadOnly {
		t.Errorf("reader1 = %s once it answers again, want ReadOnly", got)
	}
}

// A down reader that comes back writable while a primary's failure is
// counted is seen by the poll that decides the failover: it is fenced
// before the standby is promoted, never beside it.
func TestDownReader_BackWritableIsFencedBeforeThePromotion(t *testing.T) {
	h, reader := downReaderHarness(t)
	h.primary.setError(errDown)
	h.step()
	h.step()
	reader.setHung(false)
	reader.setReadOnly(false)
	h.clock.Advance(time.Minute) // its probe is due at the deciding poll
	for i := 0; i < 6; i++ {
		h.step()
		if !h.standby.isReadOnly() && !reader.isReadOnly() {
			t.Fatalf("poll %d: the standby was promoted while reader1 was writable", i+1)
		}
	}
	if !reader.isReadOnly() {
		t.Error("the writable reader was never fenced")
	}
	if h.standby.isReadOnly() {
		t.Error("the standby was never promoted once the reader was fenced")
	}
}
