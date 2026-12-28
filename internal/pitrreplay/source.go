package pitrreplay

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/server"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/pitrplan"
)

const (
	maxChunk = 64 << 20
	// relayReserve covers what the source does not count: headers of relay
	// log files, their encryption, and file system blocks.
	relayReserve = 1 << 20
)

// stuckAfter is how long the target may keep relay log it has executed before
// the replay gives up. Time in which the applier has anything left to do does
// not count, however long that takes. The scan has proved that the plan fits,
// so this ends a wait that should not be possible.
var stuckAfter = time.Minute

// chunkFor is how much goes into one relay log file. MySQL deletes only whole
// files, and never the one with the last transaction.
func chunkFor(budget int64) int64 { return min(maxChunk, budget/4) }

// wayOut ends the messages of failures that another restore can get past. How
// to prepare the target for one depends on the group, and the operator says it.
const wayOut = "If this happens again, the annotation " + v1beta1.PITRReplayModeAnnotation + ": " + v1beta1.PITRReplayModeSerial + " on the group makes a restore replay without this connection"

// observation is one reading of the target's channel.
type observation struct {
	at       time.Time // before the server was asked
	space    int64     // Relay_Log_Space
	file     string    // Source_Log_File
	pos      int64     // Read_Source_Log_Pos
	executed int64     // planned transactions in gtid_executed
}

var (
	errRefused  = errors.New("the replay does not start")
	errDraining = errors.New("the replay is being stopped")
	errReplaced = errors.New("the target opened a newer connection")
)

// source serves the plan. The target asks for it on one connection at a time.
// When it reconnects with everything that was sent, the new stream goes on from
// there. A connection that was lost inside a transaction ends the replay: the
// relay log then has the beginning of that transaction, and MySQL 9.7.4 aborts
// when a worker that has executed some of it comes to the next GTID event
// (Gtid_log_event::do_apply_event reports the rollback with a GTID whose sidno
// is not resolved yet). The serial replay does not survive a lost connection
// either.
type source struct {
	plan     *plan
	base     pitrplan.Set
	serverID uint32 // of the source, and of every event it sends
	budget   int64
	chunk    int64
	overhead int64 // relay log a boundary costs
	logf     func(format string, args ...any)
	hooks    hooks

	mu       sync.Mutex
	closed   bool      // no dump is accepted any more
	admitted bool      // a dump was accepted
	startBy  time.Time // for the first dump
	err      error
	current  *stream
	latest   observation
	changed  chan struct{} // closed at every change of what waits look at
	done     bool          // everything was sent on the current stream
	sent     int64         // transactions, over all streams
	names    int64         // boundaries so far, for unique names
	streams  int64
	waiting  bool
	conns    map[net.Conn]bool

	listener net.Listener
	server   *server.Server
	uuid     string
	user     string
	password string
	wg       sync.WaitGroup
}

func (s *source) notifyLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *source) observe(o observation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.latest = o
	s.notifyLocked()
}

type progress struct {
	sent          int64
	done, waiting bool
	admitted      bool
	err           error
}

func (s *source) progress() progress {
	s.mu.Lock()
	defer s.mu.Unlock()
	return progress{sent: s.sent, done: s.done, waiting: s.waiting, admitted: s.admitted, err: s.err}
}

// expect sets the time after which no first stream is admitted.
func (s *source) expect(by time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startBy = by
}

// refuse closes the source unless a stream was started. After true none ever
// will be.
func (s *source) refuse() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.admitted {
		return false
	}
	s.closed = true
	return true
}

// drain ends the current stream after the transaction it is sending, so that
// STOP REPLICA does not wait a minute for the rest of it. It returns when the
// stream ended or after wait.
func (s *source) drain(wait time.Duration) {
	s.mu.Lock()
	s.closed = true
	current := s.current
	s.notifyLocked()
	s.mu.Unlock()
	if current == nil {
		return
	}
	select {
	case <-current.ended:
	case <-time.After(wait):
	}
}

// close ends the listener and every connection, and waits for them.
func (s *source) close() {
	s.mu.Lock()
	s.closed = true
	for c := range s.conns {
		_ = c.Close()
	}
	s.notifyLocked()
	s.mu.Unlock()
	if s.listener != nil {
		_ = s.listener.Close()
	}
	s.wg.Wait()
}

// stream is one answer to a COM_BINLOG_DUMP_GTID. The goroutine that runs it
// is the only one that writes to the connection, heartbeats included.
type stream struct {
	s         *source
	write     func(event []byte) error // event has headroom bytes in front
	heartbeat time.Duration
	started   time.Time
	cancel    context.CancelCauseFunc
	ended     chan struct{}

	buf  []byte
	last time.Time // of the last packet

	name      string // of the receiver's position, "" while unknown
	formatted bool   // the receiver has a FORMAT_DESCRIPTION of this stream
	pos       int64  // what the receiver has computed as its position
	checksums bool   // whether the receiver expects them now

	bytes      int64 // of the transactions sent
	inFile     int64 // of those, since the last boundary
	boundaries []boundary
}

// boundary is where a new relay log file begins, which only a Rotate does.
type boundary struct {
	name  string
	bytes int64 // sent before it
	pos   int64
}

// headroom is what the packet header and the OK byte take in front of an event.
const headroom = 5

// serve runs the stream for a receiver that has the transactions in have. It
// returns when the connection is over. interrupt closes the connection, which
// is what ends a write that blocks, once ctx is over or another stream takes
// its place.
func (s *source) serve(ctx context.Context, have pitrplan.Set, heartbeat time.Duration, write func([]byte) error, interrupt func()) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(ctx, interrupt)()
	st := &stream{s: s, write: write, heartbeat: heartbeat, cancel: cancel, ended: make(chan struct{}),
		// Until the first FORMAT_DESCRIPTION, because it asked for them.
		checksums: true}
	if err := s.admit(ctx, st); err != nil {
		return err
	}
	defer func() {
		s.mu.Lock()
		if s.current == st {
			s.done = false
		}
		s.mu.Unlock()
		close(st.ended)
	}()
	err := st.run(ctx, have)
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if errors.Is(err, errDraining) {
		return err
	}
	var broken *connectionError
	if !errors.As(err, &broken) {
		// The files or the target are not what the plan says. No later
		// stream is better.
		s.mu.Lock()
		s.err = err
		s.closed = true
		s.notifyLocked()
		s.mu.Unlock()
	}
	return err
}

// admit makes st the only stream.
func (s *source) admit(ctx context.Context, st *stream) error {
	for {
		s.mu.Lock()
		if !s.admitted && !s.startBy.IsZero() && time.Now().After(s.startBy) {
			// The replay falls back to serial, whether it noticed or not.
			s.closed = true
		}
		if s.err != nil || s.closed {
			err := s.err
			s.mu.Unlock()
			if err == nil {
				err = errRefused
			}
			return err
		}
		old := s.current
		if old == nil || old.isOver() {
			s.current, s.done, s.admitted = st, false, true
			s.streams++
			// An observation from before may count bytes of the old
			// connection as missing that arrive after it.
			st.started, st.last = time.Now(), time.Now()
			s.notifyLocked()
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		old.cancel(errReplaced)
		select {
		case <-old.ended:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

func (st *stream) isOver() bool {
	select {
	case <-st.ended:
		return true
	default:
		return false
	}
}

// connectionError is a failure of the connection, after which the receiver
// may come back.
type connectionError struct{ err error }

func (e *connectionError) Error() string { return "connection to the target: " + e.err.Error() }
func (e *connectionError) Unwrap() error { return e.err }

func (st *stream) run(ctx context.Context, have pitrplan.Set) error {
	s := st.s
	if !have.Contains(s.base) {
		return fmt.Errorf("the target asks with %s, which lacks some of the %s it had before the replay", bounded(have), bounded(s.base))
	}
	// Whatever it has beyond the base must be the beginning of the plan.
	extra := have.Subtract(s.base)
	skip := extra.Count()
	s.mu.Lock()
	sent := s.sent
	s.mu.Unlock()
	if skip > sent {
		return fmt.Errorf("the target has %d transactions of %s, but only %d were sent", skip, bounded(extra), sent)
	}
	if skip < sent && !s.hooks.resumeInside {
		return fmt.Errorf("the connection to the target was lost inside a transaction: %d were sent, and it has %d completely. MySQL can crash on what is left of the next one in its relay log. %s", sent, skip, wayOut)
	}
	s.logf("the target asks for the replay; it has %d of %d transactions", skip, s.plan.transactions)
	index := int64(0)
	for i := range s.plan.segments {
		seg := &s.plan.segments[i]
		if skip-index >= seg.transactions {
			if !extra.Contains(seg.gtids) {
				return fmt.Errorf("the target has %d transactions, but not the first ones of the plan: %s", skip, bounded(extra))
			}
			index += seg.transactions
			continue
		}
		if err := st.segment(ctx, seg, extra, skip, &index); err != nil {
			var broken *connectionError
			if errors.Is(err, errDraining) || ctx.Err() != nil || errors.As(err, &broken) {
				return err
			}
			return fmt.Errorf("%s: %w", seg.name, err)
		}
	}
	s.mu.Lock()
	s.done = true
	s.mu.Unlock()
	for {
		if err := st.pause(ctx, time.Hour); err != nil {
			return err
		}
	}
}

// segment sends the planned transactions of one segment, except the first
// skip ones of the plan.
func (st *stream) segment(ctx context.Context, seg *segment, extra pitrplan.Set, skip int64, index *int64) error {
	f, err := openBinlog(seg.path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := newEventReader(f, seg.start)
	var found, planned int64
	sending, inside, needBoundary := false, false, true
	for r.offset+r.size < seg.end {
		kind, err := r.next()
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := st.beat(); err != nil {
			return err
		}
		if bookkeeping(kind) {
			inside, sending = false, false
			continue
		}
		if !isGTIDEvent(kind) && !inside {
			continue
		}
		raw, err := r.raw()
		if err != nil {
			return err
		}
		body, err := f.body(raw)
		if err != nil {
			return fmt.Errorf("offset %d: %w", r.offset, err)
		}
		if isGTIDEvent(kind) {
			g, err := eventGTID(kind, body)
			if err != nil {
				return fmt.Errorf("offset %d: %w", r.offset, err)
			}
			if inside = seg.gtids.Has(g); !inside {
				// The logical clock of what follows counts the transaction
				// left out here.
				sending, needBoundary = false, true
				continue
			}
			found++
			*index++
			if sending = *index > skip; sending == extra.Has(g) {
				return fmt.Errorf("the target has %d transactions, but not the first ones of the plan: %s", skip, bounded(extra))
			}
			if sending {
				if err := st.admitTransaction(ctx, f, r.offset, *index, &needBoundary); err != nil {
					return err
				}
			}
		}
		planned += r.size
		if !sending {
			continue
		}
		// The receiver drops events that carry its own server_id. A restored
		// group often has the ids of the group it was restored from.
		if !st.s.hooks.keepServerID {
			binary.LittleEndian.PutUint32(raw[serverIDOffset:], st.s.serverID)
		}
		if f.checksums {
			setChecksum(raw)
		}
		if st.s.hooks.event != nil {
			if err := st.s.hooks.event(*index, raw); err != nil {
				return &connectionError{err}
			}
		}
		if err := st.send(raw); err != nil {
			return err
		}
		st.bytes += r.size
		st.inFile += r.size
		st.pos += r.size
	}
	if found != seg.transactions || planned != seg.bytes {
		return fmt.Errorf("found %d transactions with %d bytes, and %d with %d bytes before", found, planned, seg.transactions, seg.bytes)
	}
	return nil
}

// admitTransaction waits until the relay log has room for transaction index
// and starts a new relay log file when one is due.
func (st *stream) admitTransaction(ctx context.Context, f *binlogFile, offset, index int64, needBoundary *bool) error {
	s := st.s
	if s.hooks.before != nil {
		if err := s.hooks.before(index); err != nil {
			return &connectionError{err}
		}
	}
	size := s.plan.size(index)
	if st.inFile > 0 && st.inFile+size > s.chunk {
		*needBoundary = true
	}
	rotated := false
	var idleSince time.Time // of the observations, so that late ones do not count
	for {
		s.mu.Lock()
		o, closed, changed, streams := s.latest, s.closed, s.changed, s.streams
		fits := false
		if o.at.After(st.started) && !closed {
			// The Rotate that makes the target delete a file needs room too.
			need := st.inFlight(o) + size + max(relayReserve, s.overhead)
			if *needBoundary {
				need += s.overhead
			}
			fits = o.space+need <= s.budget
			// The target has nothing left to receive or to execute, so
			// nothing but the end of a relay log file frees space.
			idle := o.executed >= index-1 && (st.name == "" || o.file == st.name)
			switch {
			case !idle:
				idleSince = time.Time{}
			case idleSince.IsZero():
				idleSince = o.at
			}
			if idle && !fits && !rotated && o.space+s.overhead <= s.budget {
				// Everything is executed, but MySQL deletes a file only
				// when it has moved on to the next one.
				rotated, idleSince = true, time.Time{}
				s.mu.Unlock()
				if err := st.boundary(f, offset); err != nil {
					return err
				}
				*needBoundary = false
				continue
			}
		}
		s.waiting = !fits && !closed
		if fits {
			s.sent = max(s.sent, index)
		}
		s.mu.Unlock()
		switch {
		case closed:
			return errDraining
		case fits:
			if *needBoundary {
				*needBoundary = false
				return st.boundary(f, offset)
			}
			return nil
		case !idleSince.IsZero() && o.at.Sub(idleSince) > stuckAfter:
			return fmt.Errorf("no relay log space for the next transaction: it has %d bytes, and of the %d allowed the target keeps %d, although it has executed everything it received (after %d lost connections). %s",
				size, s.budget, o.space, streams-1, wayOut)
		}
		if err := st.pauseUntil(ctx, changed, time.Minute); err != nil {
			return err
		}
	}
}

// inFlight returns how much more the target may write to its relay log than it
// had at o. It counts this stream only: the target's receiver writes everything
// it has read before it connects again, so what earlier streams sent is in
// Relay_Log_Space by the time of any observation that counts. Until the target
// names a file of this stream, all of the stream is in flight.
func (st *stream) inFlight(o observation) int64 {
	var received int64
	at := slices.IndexFunc(st.boundaries, func(b boundary) bool { return b.name == o.file })
	if at >= 0 {
		st.boundaries = st.boundaries[at:]
		b := st.boundaries[0]
		received = min(max(b.bytes+o.pos-b.pos, 0), st.bytes)
	}
	return st.bytes - received + int64(len(st.boundaries))*st.s.overhead
}

// boundary starts a new relay log file on the target. The dependencies that
// binlog transactions declare hold within one file only, and a Rotate makes
// the applier finish everything before it starts on what follows.
func (st *stream) boundary(f *binlogFile, offset int64) error {
	if st.s.hooks.noBoundary && st.formatted {
		st.inFile = 0
		return nil
	}
	if err := st.rotate(offset); err != nil {
		return err
	}
	format := append([]byte(nil), f.format...)
	binary.LittleEndian.PutUint32(format[serverIDOffset:], st.s.serverID)
	binary.LittleEndian.PutUint32(format[logPosOffset:], 0)  // not the start of the file
	binary.LittleEndian.PutUint16(format[flagsOffset:], 0)   // not in use
	binary.LittleEndian.PutUint32(format[createdOffset:], 0) // no restart of the source
	setChecksum(format)
	st.checksums, st.formatted = f.checksums, true
	return st.send(format)
}

// rotate gives the receiver a new position, with which it begins a relay log
// file.
func (st *stream) rotate(offset int64) error {
	st.s.mu.Lock()
	st.s.names++
	st.name = fmt.Sprintf("replay.%09d", st.s.names)
	st.s.mu.Unlock()
	st.pos, st.inFile = offset, 0
	st.boundaries = append(st.boundaries, boundary{name: st.name, bytes: st.bytes, pos: offset})
	body := binary.LittleEndian.AppendUint64(nil, uint64(offset)) //nolint:gosec // an offset
	return st.artificial(replication.ROTATE_EVENT, append(body, st.name...))
}

// artificial sends an event that is in no file.
func (st *stream) artificial(kind replication.EventType, body []byte) error {
	raw := append(make([]byte, headerSize), body...)
	if st.checksums {
		raw = append(raw, 0, 0, 0, 0)
	}
	raw[kindOffset] = byte(kind)
	binary.LittleEndian.PutUint32(raw[serverIDOffset:], st.s.serverID)
	binary.LittleEndian.PutUint32(raw[sizeOffset:], uint32(len(raw))) //nolint:gosec // short
	binary.LittleEndian.PutUint16(raw[flagsOffset:], artificialFlag)
	if st.checksums {
		setChecksum(raw)
	}
	return st.send(raw)
}

func (st *stream) send(raw []byte) error {
	if cap(st.buf) < headroom+len(raw) {
		st.buf = make([]byte, 0, max(headroom+len(raw), 1<<16))
	}
	st.buf = append(append(st.buf[:0], make([]byte, headroom)...), raw...)
	if err := st.write(st.buf); err != nil {
		return &connectionError{err}
	}
	st.last = time.Now()
	return nil
}

// beat sends a heartbeat when nothing was sent for half the period the
// receiver asked for. Its position must not be below what the receiver has
// computed. A Rotate would set one, but it begins a relay log file, and while
// nothing is executed none goes away, however often the receiver connects
// again. So a stream that has to wait before its first boundary goes on with
// what the receiver says it has, and sends a Rotate only when that is nothing.
func (st *stream) beat() error {
	if st.heartbeat <= 0 || time.Since(st.last) < st.heartbeat/2 {
		return nil
	}
	if st.name == "" {
		st.s.mu.Lock()
		o := st.s.latest
		st.s.mu.Unlock()
		if !o.at.After(st.started) {
			st.last = time.Now() // nothing to say yet, half a period later again
			return nil
		}
		if o.file == "" {
			return st.rotate(4)
		}
		st.name, st.pos = o.file, o.pos
	}
	body := append([]byte{1, byte(len(st.name))}, st.name...)
	body = append(body, 2, 9, 0xfe)
	body = binary.LittleEndian.AppendUint64(body, uint64(st.pos)) //nolint:gosec // an offset
	if err := st.artificial(replication.HEARTBEAT_LOG_EVENT_V2, append(body, 0)); err != nil {
		return err
	}
	if st.s.hooks.beat != nil {
		if err := st.s.hooks.beat(); err != nil {
			return &connectionError{err}
		}
	}
	return nil
}

// pause waits, sending heartbeats, until something changed or d is over.
func (st *stream) pause(ctx context.Context, d time.Duration) error {
	st.s.mu.Lock()
	closed, changed := st.s.closed, st.s.changed
	st.s.mu.Unlock()
	if closed {
		return errDraining
	}
	return st.pauseUntil(ctx, changed, d)
}

func (st *stream) pauseUntil(ctx context.Context, changed <-chan struct{}, d time.Duration) error {
	if st.heartbeat > 0 {
		d = min(d, max(st.heartbeat/2-time.Since(st.last), 0))
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-changed:
		return st.beat()
	case <-t.C:
		return st.beat()
	}
}

// bounded shortens a set for a message.
func bounded(s pitrplan.Set) string {
	text := s.String()
	if len(text) > 300 {
		text = text[:300] + "…"
	}
	return `"` + text + `"`
}
