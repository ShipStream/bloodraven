package pitrreplay

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/shipstream/bloodraven/internal/pitrplan"
)

// Outcome is what a replay left behind, as the exit code of
// `bloodraven pitr-replay`. restore.py acts on it.
type Outcome int

const (
	// Replayed: the target has exactly the plan, and the channel is gone.
	Replayed Outcome = 0
	// Unknown: it failed, and the channel may still be there.
	Unknown Outcome = 1
	// Serial: nothing was started, and the channel is not there. The plan is
	// to be replayed serially.
	Serial Outcome = 3
	// Failed: it failed after it started, or was stopped. The channel is
	// confirmed gone.
	Failed Outcome = 4
)

// Options describe one replay.
type Options struct {
	// CoverageFile is coverage.json, whose files are in Dir.
	CoverageFile, Dir string

	TargetHost     string
	TargetPort     int
	User, Password string
	// TargetTLS verifies the target; nil is as restore.py without spec.tls.
	TargetTLS *tls.Config
	// ServerUUID and Base are what restore.py proved about the target.
	ServerUUID string
	Base       pitrplan.Set

	// AdvertiseHost and ListenPort are where the target reaches this process.
	AdvertiseHost string
	ListenPort    int
	// Certificate is what it serves there, and SourceCA the file on the
	// target that verifies it. Without them the certificate is made up and
	// not verified.
	Certificate *tls.Certificate
	SourceCA    string

	// RelayBudget is how many bytes of relay log the target may hold.
	RelayBudget int64
	// AvoidServerIDs are ids of servers that may later replicate from the
	// target.
	AvoidServerIDs []uint32

	Logf func(format string, args ...any)

	hooks hooks
}

// hooks let tests leave out a rule to show what it is for, or disturb a
// stream.
type hooks struct {
	noBoundary   bool
	keepServerID bool
	// tolerate replays on a target whose settings, filters or tables forbid it.
	tolerate bool
	// resumeInside goes on after a connection was lost inside a transaction.
	resumeInside bool
	// before is called before a transaction is sent, beat after a heartbeat
	// was, event sees every event before it is sent, and step every stage of
	// the channel's life. An error of the first three ends the connection.
	before func(index int64) error
	beat   func() error
	event  func(index int64, raw []byte) error
	step   func(name string)
}

func (h hooks) at(step string) {
	if h.step != nil {
		h.step(step)
	}
}

const (
	startTimeout = 30 * time.Second
	// The removal of the channel can take a minute: STOP REPLICA waits that
	// long for the rest of a transaction.
	teardownTimeout = 3 * time.Minute
	drainWait       = 5 * time.Second
)

var (
	// stopTimeout is how long everything may take once the process was told to
	// stop, and stopRead how long a reading of the channel may, which leaves
	// time for the removal over a new connection.
	stopTimeout = 20 * time.Second
	stopRead    = 5 * time.Second
	// stalledAfter is how long nothing may be executed before the log says so.
	stalledAfter = 10 * time.Minute
)

var errStopped = errors.New("told to stop")

// replay is a run of Run.
type replay struct {
	Options
	ctx    context.Context
	work   context.Context // ends stopTimeout after ctx
	reads  context.Context // ends stopRead after ctx
	target *target
	source *source
	plan   *plan
	want   pitrplan.Set // base and plan
	facts  facts
}

// Run replays the plan into the target through the channel bloodraven_pitr
// and removes the channel. Ending ctx stops it. The error says why the
// outcome is not Replayed.
func Run(ctx context.Context, opts Options) (Outcome, error) {
	r := &replay{Options: opts, ctx: ctx,
		target: newTarget(opts.TargetHost, opts.TargetPort, opts.User, opts.Password, opts.ServerUUID, opts.TargetTLS)}
	defer r.target.close()
	defer r.outlast()()
	outcome, err := r.prepare()
	if outcome != Replayed {
		if r.source != nil {
			r.source.close()
		}
		return outcome, err
	}
	// From here on the target may have the channel.
	if err := r.start(); err != nil {
		if r.source.refuse() {
			return r.fallBack(err)
		}
		return r.fail(err)
	}
	r.Logf("BLOODRAVEN_PITR_PARALLEL_START workers=%s transactions=%d bytes=%d relayBound=%d sourceServerID=%d",
		r.facts.workers, r.plan.transactions, r.plan.bytes, r.RelayBudget, r.source.serverID)
	began := time.Now()
	if err := r.watch(); err != nil {
		return r.fail(err)
	}
	r.hooks.at("executed")
	outcome, err = r.finish()
	if outcome == Replayed {
		r.Logf("BLOODRAVEN_PITR_PARALLEL_DONE transactions=%d bytes=%d seconds=%.1f", r.plan.transactions, r.plan.bytes, time.Since(began).Seconds())
	}
	return outcome, err
}

// outlast sets the contexts for what goes on after ctx is over. The channel is
// removed over the connection it was read over, so a reading is not cut at
// once.
func (r *replay) outlast() (end func()) {
	after := func(d time.Duration) (context.Context, func()) {
		ctx, cancel := context.WithCancel(context.WithoutCancel(r.ctx))
		stop := context.AfterFunc(r.ctx, func() { time.AfterFunc(d, cancel) })
		return ctx, func() { stop(); cancel() }
	}
	var endWork, endReads func()
	r.work, endWork = after(stopTimeout)
	r.reads, endReads = after(stopRead)
	return func() { endReads(); endWork() }
}

// stopped is err, or that the process was told to stop when that is what cut a
// statement off.
func (r *replay) stopped(err error) error {
	if err != nil && r.ctx.Err() != nil {
		return fmt.Errorf("%w (%w)", errStopped, err)
	}
	return err
}

// prepare decides whether the plan can be replayed through the channel, and
// opens the source. It returns Replayed to go on. It changes nothing on the
// target.
func (r *replay) prepare() (Outcome, error) {
	serial := func(err error) (Outcome, error) {
		if r.ctx.Err() != nil {
			// The channel was never created. Unless that was confirmed
			// absent, which only a completed read does, say no more.
			return Unknown, errStopped
		}
		return Serial, err
	}
	if err := r.target.connect(r.ctx); err != nil {
		return serial(err)
	}
	channels, err := r.target.status(r.ctx, "")
	if err != nil {
		return serial(err)
	}
	if slices.ContainsFunc(channels, func(c map[string]string) bool { return c["Channel_Name"] == channel }) {
		return Unknown, fmt.Errorf("the target already has the replication channel %s", channel)
	}
	serial = func(err error) (Outcome, error) {
		if r.ctx.Err() != nil {
			return Failed, fmt.Errorf("%w before the replay started", errStopped)
		}
		return Serial, err
	}
	if r.facts, err = r.target.examine(r.ctx, r.hooks.tolerate); err != nil {
		return serial(err)
	}
	if r.plan, err = loadPlan(r.CoverageFile, r.Dir); err != nil {
		return serial(err)
	}
	if r.Base.Overlaps(r.plan.gtids) {
		return serial(errors.New("the target already has some of the planned transactions"))
	}
	r.want = r.Base.Union(r.plan.gtids)
	chunk := chunkFor(r.RelayBudget)
	if err := r.plan.scan(r.ctx, chunk); err != nil {
		return serial(err)
	}
	engines, err := r.target.otherEngines(r.ctx)
	if err != nil {
		return serial(err)
	}
	if err := r.plan.checkEngines(engines); err != nil && !r.hooks.tolerate {
		return serial(err)
	}
	if r.facts.relayFile < chunk {
		return serial(fmt.Errorf("max_relay_log_size, or max_binlog_size when that is 0, is %d: smaller relay log files than the %d bytes that the replay plans with", r.facts.relayFile, chunk))
	}
	// Every relay log file starts with the set of what was received before. A
	// large transaction can make the target begin a file by itself, which
	// makes two for one boundary.
	overhead := 2 * int64(2048+len(r.want.String()))
	// The files are the one with the last transaction, one to get rid of it,
	// and another one if the connection is lost before anything is in that.
	// The last one counts twice, in the target's report and as in flight.
	if bound := r.plan.bound + 4*overhead + relayReserve; bound > r.RelayBudget {
		return serial(fmt.Errorf("the target's relay log would need %d bytes, more than the %d allowed", bound, r.RelayBudget))
	}
	if r.plan.largest > r.facts.maxPacket {
		return serial(fmt.Errorf("an event of %d bytes is larger than replica_max_allowed_packet", r.plan.largest))
	}
	serverID, err := freeServerID(r.plan.serverIDs, append(slices.Clone(r.AvoidServerIDs), r.facts.serverID))
	if err != nil {
		return serial(err)
	}
	certificate := r.Certificate
	if certificate == nil {
		made, err := selfSigned()
		if err != nil {
			return serial(err)
		}
		certificate = &made
	}
	r.source = &source{plan: r.plan, base: r.Base, serverID: serverID, budget: r.RelayBudget, chunk: chunk, overhead: overhead,
		logf: r.Logf, changed: make(chan struct{}), hooks: r.hooks}
	if err := r.source.listen(r.ListenPort, r.facts.version, *certificate); err != nil {
		return serial(err)
	}
	executed, err := r.target.executed(r.ctx)
	if err != nil {
		return serial(err)
	}
	if !executed.Equal(r.Base) {
		return serial(fmt.Errorf("the target's gtid_executed is %s, not %s", bounded(executed), bounded(r.Base)))
	}
	if r.ctx.Err() != nil {
		return serial(nil)
	}
	return Replayed, nil
}

// freeServerID picks an id that no server of the plan or the group has.
func freeServerID(used map[uint32]bool, avoid []uint32) (uint32, error) {
	for id := uint32(math.MaxUint32 - 1); id > math.MaxUint32-1024; id-- {
		if !used[id] && !slices.Contains(avoid, id) {
			return id, nil
		}
	}
	return 0, errors.New("no server_id is free for the source")
}

// start creates and starts the channel, and returns once the target asks for
// the stream.
func (r *replay) start() error {
	// Statements that change the channel get their answer although r.ctx is
	// over, if it comes in time.
	ctx, cancel := context.WithTimeout(r.work, queryTimeout)
	defer cancel()
	if err := r.target.createChannel(ctx, r.AdvertiseHost, r.ListenPort, r.SourceCA, r.facts.heartbeatSeconds, r.hooks.tolerate); err != nil {
		return err
	}
	r.hooks.at("created")
	if r.ctx.Err() != nil {
		return errStopped
	}
	deadline := time.Now().Add(startTimeout)
	r.source.expect(deadline)
	if err := r.target.startChannel(ctx, r.source.user, r.source.password); err != nil {
		return err
	}
	r.hooks.at("started")
	for {
		if r.source.progress().admitted {
			return nil
		}
		st, err := r.target.channelStatus(r.reads)
		if err != nil {
			return r.stopped(err)
		}
		// refuse is false if the target just made it.
		if st.receiver == "No" && r.source.refuse() {
			return fmt.Errorf("the target cannot connect to %s port %d: %s", r.AdvertiseHost, r.ListenPort, st.receiverError)
		}
		if time.Now().After(deadline) && r.source.refuse() {
			return fmt.Errorf("the target did not connect to %s port %d within %s: %s", r.AdvertiseHost, r.ListenPort, startTimeout, st.receiverError)
		}
		if err := r.sleep(200 * time.Millisecond); err != nil {
			return err
		}
	}
}

func (r *replay) sleep(d time.Duration) error {
	select {
	case <-r.ctx.Done():
		return errStopped
	case <-time.After(d):
		return nil
	}
}

// watch reads the channel until the target has executed the whole plan.
func (r *replay) watch() error {
	ctx := r.reads
	logged, checked := time.Now(), time.Time{}
	executed, moved, stalled := int64(-1), time.Now(), false
	var complete time.Time
	for {
		st, err := r.target.channelStatus(ctx)
		if err != nil {
			return r.stopped(err)
		}
		if !r.want.Contains(st.executed) {
			return fmt.Errorf("the target executed transactions that are not planned: %s", bounded(st.executed.Subtract(r.want)))
		}
		st.observation.executed = st.executed.Subtract(r.Base).Count()
		r.source.observe(st.observation)
		p := r.source.progress()
		if p.err != nil {
			return p.err
		}
		if st.applier != "Yes" {
			return fmt.Errorf("the applier stopped: %s; %s", st.applierError, r.target.workerError(ctx))
		}
		if p.done && st.executed.Equal(r.want) {
			if st.retrieved.Equal(r.plan.gtids) {
				return nil
			}
			if complete.IsZero() {
				complete = time.Now()
			}
			if time.Since(complete) > startTimeout {
				return fmt.Errorf("the target executed everything, but received only %s", bounded(st.retrieved))
			}
		}
		if st.receiver == "No" {
			return fmt.Errorf("the receiver stopped: %s", st.receiverError)
		}
		if time.Since(checked) > time.Second {
			if err := r.checkWritable(ctx); err != nil {
				return r.stopped(err)
			}
			checked = time.Now()
		}
		if n := st.observation.executed; n != executed {
			executed, moved, stalled = n, time.Now(), false
		} else if !stalled && time.Since(moved) > stalledAfter {
			// Not a failure: from here a long statement looks like a worker
			// that hangs, and the Job has a deadline.
			stalled = true
			r.Logf("BLOODRAVEN_PITR_PARALLEL_STALLED executed=%d of %d transactions, and none in the last %s. A long statement, such as an index build, can be the reason. Workers: %s",
				executed, r.plan.transactions, stalledAfter, r.target.workers(ctx))
		}
		if time.Since(logged) > 30*time.Second {
			r.Logf("BLOODRAVEN_PITR_PARALLEL_PROGRESS transactions=%d sent=%d executed=%d relayLogBytes=%d", r.plan.transactions, p.sent, st.observation.executed, st.space)
			logged = time.Now()
		}
		pause := 250 * time.Millisecond
		if p.waiting || p.done {
			pause = 50 * time.Millisecond
		}
		if err := r.sleep(pause); err != nil {
			return err
		}
	}
}

// checkWritable fails when somebody fenced the target. That ends a serial
// replay too, but a channel would go on.
func (r *replay) checkWritable(ctx context.Context) error {
	v, err := r.target.values(ctx, "@@GLOBAL.super_read_only")
	if err != nil {
		return err
	}
	if v[0] != "0" {
		return errors.New("super_read_only was turned on during the replay")
	}
	return nil
}

// finish removes the channel after the whole plan was executed, and proves
// the result.
func (r *replay) finish() (Outcome, error) {
	ctx, cancel := context.WithTimeout(r.work, teardownTimeout)
	defer cancel()
	defer r.source.close()
	// Errors are read between the end of the channel's threads and the end
	// of the channel, which takes them with it.
	err := r.target.exec(ctx, "STOP REPLICA"+forChannel)
	r.hooks.at("stopped")
	if err == nil {
		var st channelStatus
		if st, err = r.target.channelStatus(ctx); err == nil && st.applierError != "" {
			err = fmt.Errorf("the applier stopped: %s; %s", st.applierError, r.target.workerError(ctx))
		}
	}
	if err == nil {
		err = r.checkWritable(ctx)
	}
	if err != nil {
		return r.fail(err)
	}
	if err := r.target.removeChannel(ctx); err != nil {
		return Unknown, fmt.Errorf("everything was executed, but the channel %s could not be removed: %w", channel, err)
	}
	executed, err := r.target.executed(ctx)
	if err != nil {
		return Failed, err
	}
	if !executed.Equal(r.want) {
		return Failed, fmt.Errorf("gtid_executed is %s after the replay, not %s", bounded(executed), bounded(r.want))
	}
	return Replayed, nil
}

// removeAfter removes the channel after a failure. It returns an error when
// the channel may still be there, or may still come.
func (r *replay) removeAfter(ctx context.Context, cause error) error {
	if err := r.target.removeChannel(ctx); err != nil {
		return fmt.Errorf("%w (and the channel %s could not be removed: %w)", cause, channel, err)
	}
	if r.target.unanswered {
		return fmt.Errorf("%w (and the target may still create the channel %s)", cause, channel)
	}
	return nil
}

// fail removes the channel after a failure.
func (r *replay) fail(cause error) (Outcome, error) {
	ctx, cancel := context.WithTimeout(r.work, teardownTimeout)
	defer cancel()
	r.source.drain(drainWait)
	defer r.source.close()
	if err := r.removeAfter(ctx, cause); err != nil {
		return Unknown, err
	}
	return Failed, cause
}

// fallBack removes the channel, of which the target got nothing, and proves
// that.
func (r *replay) fallBack(cause error) (Outcome, error) {
	ctx, cancel := context.WithTimeout(r.work, teardownTimeout)
	defer cancel()
	// Joined before the removal, so that nothing can start late.
	r.source.close()
	if err := r.removeAfter(ctx, cause); err != nil {
		return Unknown, err
	}
	if r.ctx.Err() != nil {
		return Failed, cause
	}
	executed, err := r.target.executed(ctx)
	if err != nil {
		return Failed, errors.Join(cause, err)
	}
	if !executed.Equal(r.Base) {
		return Failed, fmt.Errorf("%w, and gtid_executed changed to %s", cause, bounded(executed))
	}
	return Serial, cause
}
