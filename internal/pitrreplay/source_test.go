package pitrreplay

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"

	"github.com/shipstream/bloodraven/internal/pitrplan"
	"github.com/shipstream/bloodraven/internal/sidecar/binlogtest"
)

// replica is what a MySQL replica makes of a stream: relay log files, a
// position, and an applier that a test can hold.
type replica struct {
	t *testing.T
	s *source

	mu       sync.Mutex
	files    []relayFile
	name     string
	pos      int64
	gtids    []string // received completely
	open     string   // received in part
	executed int
	base     int64
	hold     bool
	largest  int64
	kinds    []replication.EventType
	names    map[string]bool
	servers  map[uint32]bool
	beats    int
	slow     time.Duration
	lag      time.Duration // of what it reports
	keeps    bool          // relay log that it has executed
}

type relayFile struct {
	bytes int64
	last  int // number of transactions up to its end
}

const relayHeader = 600

func (r *replica) write(packet []byte) error {
	r.mu.Lock()
	slow := r.slow
	r.mu.Unlock()
	time.Sleep(slow)
	raw := packet[headroom:]
	kind := replication.EventType(raw[kindOffset])
	r.mu.Lock()
	defer r.mu.Unlock()
	if int(binary.LittleEndian.Uint32(raw[sizeOffset:])) != len(raw) || !checksumOK(raw) {
		r.t.Errorf("%s with a wrong size or checksum", kind)
	}
	r.servers[binary.LittleEndian.Uint32(raw[serverIDOffset:])] = true
	body := raw[headerSize : len(raw)-4]
	if kind != replication.HEARTBEAT_LOG_EVENT_V2 {
		r.kinds = append(r.kinds, kind)
	}
	switch kind {
	case replication.ROTATE_EVENT:
		r.pos, r.name = int64(binary.LittleEndian.Uint64(body)), string(body[8:])
		if r.names[r.name] {
			r.t.Errorf("the name %s was used before", r.name)
		}
		r.names[r.name] = true
		r.files = append(r.files, relayFile{bytes: relayHeader, last: len(r.gtids)})
		if r.open != "" {
			r.t.Errorf("a Rotate inside %s", r.open)
		}
	case replication.FORMAT_DESCRIPTION_EVENT:
		if binary.LittleEndian.Uint32(raw[createdOffset:]) != 0 || binary.LittleEndian.Uint32(raw[logPosOffset:]) != 0 {
			r.t.Error("FORMAT_DESCRIPTION looks like a restart of the source")
		}
	case replication.HEARTBEAT_LOG_EVENT_V2:
		r.beats++
		if want := append(append([]byte{1, byte(len(r.name))}, r.name...), 2, 9, 0xfe); !bytes.HasPrefix(body, want) || int64(binary.LittleEndian.Uint64(body[len(want):])) != r.pos {
			r.t.Errorf("heartbeat %q while the replica is at %s:%d", body, r.name, r.pos)
		}
	default:
		if isGTIDEvent(kind) {
			g, err := eventGTID(kind, body)
			if err != nil {
				r.t.Error(err)
			}
			if r.open != "" {
				r.t.Errorf("%s begins inside %s", g, r.open)
			}
			r.open = g.String()
		}
		r.pos += int64(len(raw))
		f := &r.files[len(r.files)-1]
		f.bytes += int64(len(raw))
		if kind == replication.XID_EVENT || r.open != "" && kind == replication.QUERY_EVENT && !bytes.HasSuffix(body, []byte("BEGIN")) {
			r.gtids, r.open = append(r.gtids, r.open), ""
			f.last = len(r.gtids)
		}
	}
	r.largest = max(r.largest, r.space())
	return nil
}

// space purges as MySQL does: a file goes once a transaction of a later one
// was executed.
func (r *replica) space() (n int64) {
	for !r.keeps && len(r.files) > 1 && r.executed > r.files[0].last {
		r.files = r.files[1:]
	}
	for _, f := range r.files {
		n += f.bytes
	}
	return n
}

// run applies and reports until ctx ends.
func (r *replica) run(ctx context.Context) {
	for ctx.Err() == nil {
		at := time.Now()
		r.mu.Lock()
		if !r.hold {
			r.executed = len(r.gtids)
		}
		o := observation{at: at, space: r.space(), file: r.name, pos: r.pos, executed: r.base + int64(r.executed)}
		lag := r.lag
		r.mu.Unlock()
		time.Sleep(lag)
		r.s.observe(o)
		time.Sleep(time.Millisecond)
	}
}

func (r *replica) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.gtids...)
}

func testSource(p *plan, budget int64) *source {
	return &source{plan: p, base: pitrplan.MustParseSet("cccccccc-0000-0000-0000-000000000003:1-9"), serverID: 4294967294,
		budget: budget, chunk: chunkFor(budget), overhead: 1024, changed: make(chan struct{}), logf: func(string, ...any) {}}
}

func testReplica(t *testing.T, s *source, base int64) *replica {
	t.Helper()
	r := &replica{t: t, s: s, base: base, names: map[string]bool{}, servers: map[uint32]bool{}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return r
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// serveAll runs one stream until everything was sent.
func serveAll(t *testing.T, s *source, r *replica, have pitrplan.Set) error {
	t.Helper()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	end := errors.New("test is over")
	result := make(chan error, 1)
	go func() { result <- s.serve(ctx, have, time.Second, r.write, func() {}) }()
	for {
		select {
		case err := <-result:
			return err
		case <-time.After(2 * time.Millisecond):
		}
		if s.progress().done {
			cancel(end)
			if err := <-result; !errors.Is(err, end) {
				return err
			}
			return nil
		}
	}
}

func sequence(sid string, from, to int64) (out []string) {
	for n := from; n <= to; n++ {
		out = append(out, fmt.Sprintf("%s:%d", sid, n))
	}
	return out
}

func TestStreamSendsThePlanOnly(t *testing.T) {
	one := binlogtest.File{ServerID: 101, Txns: append(rowTxns(sidA, 1, 4, 101, 100), rowTxns(sidB, 1, 2, 202, 100)...)}.MustBytes()
	two := binlogtest.File{ServerID: 202, Previous: sidA + ":1-4," + sidB + ":1-2", Txns: rowTxns(sidB, 3, 5, 202, 100)}.MustBytes()
	s := testSource(scanned(t, sidA+":3,"+sidB+":5", one, two), 16<<20)
	r := testReplica(t, s, 0)
	if err := serveAll(t, s, r, s.base); err != nil {
		t.Fatal(err)
	}
	want := append(append(sequence(sidA, 1, 2), sequence(sidA, 4, 4)...), sequence(sidB, 1, 4)...)
	if got := r.got(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if len(r.servers) != 1 || !r.servers[s.serverID] {
		t.Errorf("server ids %v", r.servers)
	}
	// A boundary at each file, and after the hole at A:3.
	var shape strings.Builder
	for _, k := range r.kinds {
		switch {
		case k == replication.ROTATE_EVENT:
			shape.WriteByte('R')
		case k == replication.FORMAT_DESCRIPTION_EVENT:
			shape.WriteByte('F')
		case isGTIDEvent(k):
			shape.WriteByte('t')
		}
	}
	if shape.String() != "RFttRFtttRFtt" {
		t.Errorf("stream %s", shape.String())
	}
}

func TestStreamResumes(t *testing.T) {
	one := binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 10, 101, 100)}.MustBytes()
	two := binlogtest.File{ServerID: 101, Previous: sidA + ":1-10", Txns: rowTxns(sidA, 11, 20, 101, 100)}.MustBytes()
	p := scanned(t, "", one, two)
	for _, c := range []struct {
		have string
		sent int64
		want string // of the error
	}{
		{"", 0, ""},
		{":1-7", 7, ""},
		{":1-10", 10, ""},
		{":1-13", 13, ""},
		// The relay log can have the beginning of the next one.
		{":1-7", 8, "lost inside a transaction: 8 were sent, and it has 7"},
		{"", 1, "lost inside a transaction"},
		{":1-20", 20, ""},
		{":1-7", 6, "only 6 were sent"},
		{":2-7", 6, "not the first ones"},
		{":1-6:8", 7, "not the first ones"},
		{":1-9:11", 10, "not the first ones"},
		{":1-10:12", 11, "not the first ones"},
		{":21", 1, "not the first ones"},
	} {
		s := testSource(p, 16<<20)
		s.sent = c.sent
		have := pitrplan.Set{}
		if c.have != "" {
			have = pitrplan.MustParseSet(sidA + c.have)
		}
		r := testReplica(t, s, have.Count())
		err := serveAll(t, s, r, s.base.Union(have))
		if c.want != "" {
			if err == nil || !strings.Contains(err.Error(), c.want) || s.progress().err == nil {
				t.Errorf("%s after %d: %v", c.have, c.sent, err)
			}
			// It stays refused.
			if err := s.serve(context.Background(), s.base, 0, r.write, func() {}); err == nil {
				t.Errorf("%s: a second try was served", c.have)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.have, err)
		}
		if got, want := r.got(), sequence(sidA, have.Count()+1, 20); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s: got %v, want %v", c.have, got, want)
		}
	}
	s := testSource(p, 16<<20)
	if err := s.serve(context.Background(), pitrplan.Set{}, 0, testReplica(t, s, 0).write, func() {}); err == nil || !strings.Contains(err.Error(), "lacks some") {
		t.Errorf("a target without its own transactions: %v", err)
	}
}

// TestStreamBoundsRelayLog streams transactions of very different sizes to an
// applier that stops and goes. The relay log must stay under the budget, and
// the stream must not get stuck.
func TestStreamBoundsRelayLog(t *testing.T) {
	const budget = 24 << 20
	random := rand.New(rand.NewSource(7))
	var files [][]byte
	n, previous := int64(1), ""
	for range 3 {
		var txns []binlogtest.Txn
		for range 30 {
			size := random.Intn(200 << 10)
			if random.Intn(4) == 0 {
				size = (1 + random.Intn(8)) << 20
			}
			txns = append(txns, rowTxns(sidA, n, n, 101, size)...)
			n++
		}
		files = append(files, binlogtest.File{ServerID: 101, Previous: previous, Txns: txns}.MustBytes())
		previous = fmt.Sprintf("%s:1-%d", sidA, n-1)
	}
	p, err := loadPlan(stage(t, "", files...))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.scan(context.Background(), chunkFor(budget)); err != nil {
		t.Fatal(err)
	}
	if p.bound+relayReserve+2048 > budget || p.bytes < 2*budget {
		t.Fatalf("the fixture has a bound of %d and %d bytes", p.bound, p.bytes)
	}
	s := testSource(p, budget)
	r := testReplica(t, s, 0)
	stop := make(chan struct{})
	go func() {
		for hold := true; ; hold = !hold {
			r.mu.Lock()
			// The first hold lasts until the relay log has filled up.
			r.hold = hold || r.largest < budget/2
			r.mu.Unlock()
			select {
			case <-stop:
				return
			case <-time.After(15 * time.Millisecond):
			}
		}
	}()
	err = serveAll(t, s, r, s.base)
	close(stop)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(r.got()); int64(got) != p.transactions {
		t.Fatalf("%d of %d transactions", got, p.transactions)
	}
	if r.largest > budget || r.largest < budget/2 {
		t.Fatalf("the relay log grew to %d bytes with a budget of %d", r.largest, int64(budget))
	}
	t.Logf("%d bytes, relay log at most %d", p.bytes, r.largest)
}

// TestStreamBoundsRelayLogAcrossReconnects loses the connection before every
// second large transaction, twice in a row, with an applier that is held most of the
// time and a target that reports late.
func TestStreamBoundsRelayLogAcrossReconnects(t *testing.T) {
	const budget = 16 << 20
	var txns []binlogtest.Txn
	for n := int64(1); n <= 40; n++ {
		size := 300 << 10
		if n%5 == 0 {
			size = 6 << 20
		}
		txns = append(txns, rowTxns(sidA, n, n, 101, size)...)
	}
	p := scanned(t, "", binlogtest.File{ServerID: 101, Txns: txns}.MustBytes())
	s := testSource(p, budget)
	cuts := map[int64]int{}
	s.hooks.before = func(i int64) error {
		if i%10 == 0 && cuts[i] < 2 {
			cuts[i]++
			return errors.New("cut by the test")
		}
		return nil
	}
	r := testReplica(t, s, 0)
	r.mu.Lock()
	r.lag = 40 * time.Millisecond
	r.mu.Unlock()
	stop := make(chan struct{})
	go func() {
		for hold := true; ; hold = !hold {
			r.mu.Lock()
			r.hold = hold
			r.mu.Unlock()
			wait := 20 * time.Millisecond
			if hold {
				wait = 400 * time.Millisecond
			}
			select {
			case <-stop:
				return
			case <-time.After(wait):
			}
		}
	}()
	defer close(stop)
	for {
		have := s.base
		for _, g := range r.got() {
			have = have.Union(pitrplan.MustParseSet(g))
		}
		err := serveAll(t, s, r, have)
		if err == nil {
			break
		}
		var broken *connectionError
		if !errors.As(err, &broken) {
			t.Fatal(err)
		}
	}
	if got := len(r.got()); int64(got) != p.transactions || s.streams != 9 {
		t.Errorf("%d transactions over %d connections", got, s.streams)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.largest > budget || r.largest < budget/2 {
		t.Errorf("the relay log grew to %d bytes with a budget of %d", r.largest, budget)
	}
	t.Logf("relay log at most %d", r.largest)
}

// TestStreamEndsWhenCutInsideATransaction: what the target has of it must not
// be followed by anything.
func TestStreamEndsWhenCutInsideATransaction(t *testing.T) {
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 10, 101, 100)}.MustBytes()), 16<<20)
	s.hooks.event = func(i int64, raw []byte) error {
		if i == 6 && replication.EventType(raw[kindOffset]) == replication.XID_EVENT {
			return errors.New("cut by the test")
		}
		return nil
	}
	r := testReplica(t, s, 0)
	var broken *connectionError
	if err := serveAll(t, s, r, s.base); !errors.As(err, &broken) || s.progress().err != nil {
		t.Fatalf("the cut: %v", err)
	}
	r.mu.Lock()
	before := len(r.kinds)
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := s.serve(ctx, s.base.Union(pitrplan.MustParseSet(sidA+":1-5")), time.Second, r.write, func() {})
	for _, want := range []string{"lost inside a transaction", "bloodraven.shipstream.io/pitr-replay-mode: serial"} {
		if err == nil || s.progress().err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "mpty the target") {
			t.Errorf("%v, want %q and no advice on the target", err, want)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.kinds) != before {
		t.Errorf("the target was sent %v", r.kinds[before:])
	}
}

// TestStreamGivesUpWithoutRelayLogSpace: a target that never frees what it has
// executed does not hold the restore until its deadline.
func TestStreamGivesUpWithoutRelayLogSpace(t *testing.T) {
	stuck := stuckAfter
	stuckAfter = 100 * time.Millisecond
	defer func() { stuckAfter = stuck }()
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 12, 101, 3<<20)}.MustBytes()), 16<<20)
	r := testReplica(t, s, 0)
	r.mu.Lock()
	r.keeps = true
	r.mu.Unlock()
	err := serveAll(t, s, r, s.base)
	for _, want := range []string{"no relay log space for the next transaction", "0 lost connections", "bloodraven.shipstream.io/pitr-replay-mode: serial"} {
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "mpty the target") {
			t.Errorf("%v, want %q and no advice on the target", err, want)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.largest > 16<<20 {
		t.Errorf("the relay log grew to %d bytes", r.largest)
	}
}

// TestStreamWaitsForABusyApplier: an index build can take hours. As long as the
// target has anything left to execute, the wait has no limit.
func TestStreamWaitsForABusyApplier(t *testing.T) {
	stuck := stuckAfter
	stuckAfter = 100 * time.Millisecond
	defer func() { stuckAfter = stuck }()
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 12, 101, 3<<20)}.MustBytes()), 16<<20)
	r := testReplica(t, s, 0)
	hold := func(on bool) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.hold = on
	}
	hold(true)
	result := make(chan error, 1)
	go func() { result <- serveAll(t, s, r, s.base) }()
	waitFor(t, "the source to wait for room", func() bool { return s.progress().waiting })
	select {
	case err := <-result:
		t.Fatalf("the source gave up on a busy target: %v", err)
	case <-time.After(20 * stuckAfter):
	}
	if !s.progress().waiting {
		t.Fatal("the source did not wait")
	}
	hold(false)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if got := len(r.got()); int64(got) != s.plan.transactions {
		t.Fatalf("%d transactions arrived", got)
	}
}

func TestStreamHeartbeats(t *testing.T) {
	p := scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 6, 101, 3<<20)}.MustBytes())
	s := testSource(p, 8<<20)
	r := testReplica(t, s, 0)
	r.mu.Lock()
	r.hold = true
	r.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- s.serve(ctx, s.base, 20*time.Millisecond, r.write, func() {}) }()
	beats := func(n int) func() bool {
		return func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.beats >= n }
	}
	waitFor(t, "heartbeats at the gate", beats(5))
	if s.progress().done || !s.progress().waiting {
		t.Fatal("the gate is open")
	}
	r.mu.Lock()
	r.hold, r.beats = false, 0
	r.mu.Unlock()
	waitFor(t, "the end", func() bool { return s.progress().done })
	waitFor(t, "heartbeats after the end", beats(5))
	cancel()
	<-result
}

// TestStreamWaitsAfterAReconnect: a stream that has to wait before its first
// transaction gives the target no new position. Every Rotate is a relay log
// file that stays until something is executed, however many streams there are.
func TestStreamWaitsAfterAReconnect(t *testing.T) {
	const budget = 16 << 20
	data := binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 12, 101, 3<<20)}.MustBytes()
	small := binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 6, 101, 100)}.MustBytes()
	for name, c := range map[string]struct {
		data []byte
		done bool // everything arrived before the connection was lost
	}{"at a closed gate": {data, false}, "with everything received": {small, true}} {
		t.Run(name, func(t *testing.T) {
			s := testSource(scanned(t, "", c.data), budget)
			r := testReplica(t, s, 0)
			r.mu.Lock()
			r.hold = true
			r.mu.Unlock()
			for range 30 {
				have := s.base
				for _, g := range r.got() {
					have = have.Union(pitrplan.MustParseSet(g))
				}
				r.mu.Lock()
				rotates := len(r.names)
				r.beats = 0
				r.mu.Unlock()
				reconnect := !have.Equal(s.base)
				ctx, cancel := context.WithCancelCause(context.Background())
				result := make(chan error, 1)
				go func() { result <- s.serve(ctx, have, 10*time.Millisecond, r.write, func() {}) }()
				waitFor(t, "heartbeats", func() bool {
					p := s.progress()
					r.mu.Lock()
					defer r.mu.Unlock()
					return r.beats >= 5 && (p.waiting || p.done)
				})
				if p := s.progress(); p.done != c.done {
					t.Fatalf("done is %v", p.done)
				}
				r.mu.Lock()
				rotates = len(r.names) - rotates
				r.mu.Unlock()
				if reconnect && rotates != 0 {
					t.Errorf("%d Rotates while it waited", rotates)
				}
				cancel(&connectionError{errors.New("cut by the test")})
				<-result
			}
			r.mu.Lock()
			r.hold = false
			r.mu.Unlock()
			have := s.base
			for _, g := range r.got() {
				have = have.Union(pitrplan.MustParseSet(g))
			}
			if err := serveAll(t, s, r, have); err != nil {
				t.Fatal(err)
			}
			if got := len(r.got()); int64(got) != s.plan.transactions {
				t.Errorf("%d transactions arrived", got)
			}
			if r.largest > budget {
				t.Errorf("the relay log grew to %d bytes", r.largest)
			}
		})
	}
}

// TestFirstBoundaryNeedsRoom: the relay log file that a new stream begins
// starts with a set that can be large.
func TestFirstBoundaryNeedsRoom(t *testing.T) {
	const budget, size = 16 << 20, 3 << 20
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 2, 101, size)}.MustBytes()), budget)
	s.overhead, s.sent = 2<<20, 1
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := make(chan replication.EventType, 100)
	result := make(chan error, 1)
	go func() {
		result <- s.serve(ctx, s.base.Union(pitrplan.MustParseSet(sidA+":1")), 0, func(b []byte) error {
			events <- replication.EventType(b[headroom:][kindOffset])
			return nil
		}, func() {})
	}()
	waitFor(t, "the stream", func() bool { return s.progress().admitted })
	// The first transaction is not executed yet, so there is something to
	// wait for.
	// It stays free for the Rotate with which the target deletes a file.
	space := budget - s.plan.size(2) - s.overhead - s.overhead + 1
	s.observe(observation{at: time.Now(), space: space})
	select {
	case kind := <-events:
		t.Fatalf("%s with too little room", kind)
	case <-time.After(300 * time.Millisecond):
	}
	s.observe(observation{at: time.Now(), space: space - 1})
	waitFor(t, "the transaction", func() bool { return s.progress().done })
	cancel()
	<-result
}

// TestIdleRotationNeedsRoom: the Rotate that makes the target delete a file
// begins another one, for every stream that comes to this point.
func TestIdleRotationNeedsRoom(t *testing.T) {
	const budget = 16 << 20
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 2, 101, 3<<20)}.MustBytes()), budget)
	s.sent = 1
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := make(chan replication.EventType, 100)
	result := make(chan error, 1)
	go func() {
		result <- s.serve(ctx, s.base.Union(pitrplan.MustParseSet(sidA+":1")), 0, func(b []byte) error {
			events <- replication.EventType(b[headroom:][kindOffset])
			return nil
		}, func() {})
	}()
	waitFor(t, "the stream", func() bool { return s.progress().admitted })
	space := budget - s.overhead + 1
	s.observe(observation{at: time.Now(), space: space, executed: 1})
	select {
	case kind := <-events:
		t.Fatalf("%s with too little room", kind)
	case <-time.After(300 * time.Millisecond):
	}
	s.observe(observation{at: time.Now(), space: space - 1, executed: 1})
	select {
	case kind := <-events:
		if kind != replication.ROTATE_EVENT {
			t.Fatal(kind)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no Rotate with enough room")
	}
	cancel()
	<-result
}

// TestAdmissionEndsWithTheDeadline: the replay that did not start in time is
// repeated serially, so the target must not get a stream just after.
func TestAdmissionEndsWithTheDeadline(t *testing.T) {
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 5, 101, 10)}.MustBytes()), 16<<20)
	r := testReplica(t, s, 0)
	s.expect(time.Now().Add(-time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.serve(ctx, s.base, time.Second, r.write, func() {}); !errors.Is(err, errRefused) || s.progress().admitted || !s.refuse() {
		t.Fatalf("a stream after the deadline: %v", err)
	}
	// It is for the first stream only.
	s = testSource(s.plan, 16<<20)
	r = testReplica(t, s, 0)
	s.expect(time.Now().Add(time.Minute))
	if err := serveAll(t, s, r, s.base); err != nil {
		t.Fatal(err)
	}
	s.expect(time.Now().Add(-time.Millisecond))
	if err := serveAll(t, s, r, s.base.Union(s.plan.gtids)); err != nil {
		t.Fatalf("a reconnect after the deadline: %v", err)
	}
}

// TestStreamWaitsWithoutAPosition: a target that never got one gets a Rotate,
// but only once it is known that it has none.
func TestStreamWaitsWithoutAPosition(t *testing.T) {
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 2, 101, 100)}.MustBytes()), 16<<20)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := make(chan replication.EventType, 1000)
	result := make(chan error, 1)
	go func() {
		result <- s.serve(ctx, s.base, 10*time.Millisecond, func(b []byte) error {
			events <- replication.EventType(b[headroom:][kindOffset])
			return nil
		}, func() {})
	}()
	select {
	case kind := <-events:
		t.Fatalf("%s before the target was asked", kind)
	case <-time.After(200 * time.Millisecond):
	}
	s.observe(observation{at: time.Now(), space: 16 << 20, executed: -1})
	for _, want := range []replication.EventType{replication.ROTATE_EVENT, replication.HEARTBEAT_LOG_EVENT_V2, replication.HEARTBEAT_LOG_EVENT_V2} {
		select {
		case kind := <-events:
			if kind != want {
				t.Fatalf("%s, want %s", kind, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no %s", want)
		}
	}
	cancel()
	<-result
}

func TestStreamDrainEndsAtATransaction(t *testing.T) {
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 200, 101, 10)}.MustBytes()), 16<<20)
	r := testReplica(t, s, 0)
	r.slow = 2 * time.Millisecond
	result := make(chan error, 1)
	go func() { result <- s.serve(context.Background(), s.base, time.Second, r.write, func() {}) }()
	waitFor(t, "some transactions", func() bool { return len(r.got()) > 3 })
	s.drain(10 * time.Second)
	if err := <-result; !errors.Is(err, errDraining) {
		t.Fatal(err)
	}
	if r.open != "" || len(r.gtids) >= 200 || s.progress().err != nil {
		t.Fatalf("ended inside %q after %d transactions: %v", r.open, len(r.gtids), s.progress().err)
	}
	if err := s.serve(context.Background(), s.base, 0, r.write, func() {}); !errors.Is(err, errRefused) {
		t.Fatalf("a stream after the drain: %v", err)
	}
}

func TestOneStreamAtATime(t *testing.T) {
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 50, 101, 10)}.MustBytes()), 16<<20)
	if !s.refuse() {
		t.Fatal("refused although nothing asked")
	}
	s.closed = false
	r := testReplica(t, s, 0)
	first := make(chan error, 1)
	go func() { first <- s.serve(context.Background(), s.base, time.Second, r.write, func() {}) }()
	waitFor(t, "the first stream", func() bool { return s.progress().done })
	if s.refuse() {
		t.Fatal("refused after a stream was started")
	}
	r2 := testReplica(t, s, 50)
	if err := serveAll(t, s, r2, s.base.Union(s.plan.gtids)); err != nil {
		t.Fatal(err)
	}
	if err := <-first; !errors.Is(err, errReplaced) {
		t.Fatalf("the first stream: %v", err)
	}
	if len(r2.got()) != 0 {
		t.Fatalf("sent again: %v", r2.got())
	}
}
