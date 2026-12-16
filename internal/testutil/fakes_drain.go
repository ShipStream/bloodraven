package testutil

import (
	"context"
	"slices"
	"sync"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// FakeAppSessions models the session list of one MySQL server for the
// post-fence drains: the cohort drain (mysql.AppSessionDrainer, through
// DrainAppSessions) and the kill-everything pass that preceded it
// (KillAppConnections, CountAppConnections). Both run the same model, so a
// test can show what each would do with the same clients.
//
// Sessions get increasing ids, as a server process hands them out. A
// killed session shows the command Killed until it ends: by default at the
// start of the next pass, or after KillLinger further passes, or only when
// the test ends it (Hold). Reconnecting clients (AddReconnectingClient)
// open a new session at the start of every pass in which they have none.
// The cohort decision itself is mysql.DrainCohort.ObserveDrainPass, the
// production code.
type FakeAppSessions struct {
	mu         sync.Mutex
	serverUUID string
	hostname   string
	boot       int64
	nextID     uint64
	sessions   map[uint64]*fakeAppSession
	clients    []*fakeReconnectingClient
	killLinger int
	// reconnectAtOnce makes a reconnecting client open its new session
	// the moment its session is killed, inside the pass.
	reconnectAtOnce bool
	passes          int
	killed          []uint64
	// identityErr fails the identity read of every drain pass while set.
	identityErr error
}

type fakeAppSession struct {
	user, command, program string
	killedAt               int // pass of the KILL; 0 = not killed
	held                   bool
}

type fakeReconnectingClient struct {
	user, program string
	churn         bool
	session       uint64 // 0 = none
}

// NewFakeAppSessions returns a server with no sessions.
func NewFakeAppSessions(serverUUID, hostname string) *FakeAppSessions {
	return &FakeAppSessions{serverUUID: serverUUID, hostname: hostname, boot: 1_700_000_000, nextID: 100,
		sessions: map[uint64]*fakeAppSession{}}
}

// Connect opens a session and returns its id. program is its program_name
// connection attribute ("" for none).
func (f *FakeAppSessions) Connect(user, program string) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connectLocked(user, "Sleep", program)
}

// ConnectThread opens a server thread or replication session with the given
// user and command (system user/Connect, repl/Binlog Dump GTID, ...).
func (f *FakeAppSessions) ConnectThread(user, command string) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connectLocked(user, command, "")
}

func (f *FakeAppSessions) connectLocked(user, command, program string) uint64 {
	f.nextID++
	f.sessions[f.nextID] = &fakeAppSession{user: user, command: command, program: program}
	return f.nextID
}

// AddReconnectingClient adds a client that keeps one session open: it
// connects now, and again at the start of every pass after its session was
// killed or ended. With churn it also replaces its session at the start of
// every pass, as a pool with a short connection lifetime does. It returns
// the id of the session it opened now.
func (f *FakeAppSessions) AddReconnectingClient(user, program string, churn bool) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := &fakeReconnectingClient{user: user, program: program, churn: churn}
	c.session = f.connectLocked(user, "Sleep", program)
	f.clients = append(f.clients, c)
	return c.session
}

// SetKillLinger makes a killed session end only after n further passes.
func (f *FakeAppSessions) SetKillLinger(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.killLinger = n
}

// SetReconnectAtOnce makes reconnecting clients reconnect the moment their
// session is killed, before the pass that killed it ends (a pool that
// redials on the error), instead of at the start of the next pass.
func (f *FakeAppSessions) SetReconnectAtOnce(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reconnectAtOnce = on
}

// Hold keeps session id connected after it is killed, until End.
func (f *FakeAppSessions) Hold(id uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s := f.sessions[id]; s != nil {
		s.held = true
	}
}

// End ends a session.
func (f *FakeAppSessions) End(id uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.sessions, id)
}

// Restart models a new server process: every session ends, ids start
// again from a low number (so they collide with the old ones) and the boot
// time moves.
func (f *FakeAppSessions) Restart() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sessions = map[uint64]*fakeAppSession{}
	f.nextID = 0
	f.boot += 3600
	for _, c := range f.clients {
		c.session = 0
	}
}

// SetIdentityErr fails the identity read of every drain pass while err is
// non-nil.
func (f *FakeAppSessions) SetIdentityErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.identityErr = err
}

// Connected reports whether session id is still connected.
func (f *FakeAppSessions) Connected(id uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.sessions[id]
	return ok
}

// Killed returns the ids of every successful KILL, in order (a session
// killed twice appears twice).
func (f *FakeAppSessions) Killed() []uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.killed)
}

// Passes returns how many drain or kill passes ran.
func (f *FakeAppSessions) Passes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.passes
}

// beginPassLocked advances the model to a new pass: killed sessions whose
// rollback is over end, and reconnecting clients without a session
// connect.
func (f *FakeAppSessions) beginPassLocked() {
	f.passes++
	for id, s := range f.sessions {
		if s.killedAt > 0 && !s.held && f.passes > s.killedAt+f.killLinger {
			delete(f.sessions, id)
		}
	}
	for _, c := range f.clients {
		cur, ok := f.sessions[c.session]
		switch {
		case !ok || cur.killedAt > 0:
			c.session = f.connectLocked(c.user, "Sleep", c.program)
		case c.churn:
			delete(f.sessions, c.session)
			c.session = f.connectLocked(c.user, "Sleep", c.program)
		}
	}
}

func (f *FakeAppSessions) killLocked(id uint64) bool {
	s, ok := f.sessions[id]
	if !ok {
		return false
	}
	s.command = "Killed"
	if s.killedAt == 0 {
		s.killedAt = f.passes
	}
	f.killed = append(f.killed, id)
	if f.reconnectAtOnce {
		for _, c := range f.clients {
			if c.session == id {
				c.session = f.connectLocked(c.user, "Sleep", c.program)
			}
		}
	}
	return true
}

func (f *FakeAppSessions) listLocked() []mysql.ProcessSession {
	ids := make([]uint64, 0, len(f.sessions))
	for id := range f.sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]mysql.ProcessSession, 0, len(ids))
	for _, id := range ids {
		s := f.sessions[id]
		out = append(out, mysql.ProcessSession{ID: id, User: s.user, Command: s.command, ProgramName: s.program})
	}
	return out
}

// DrainAppSessions implements mysql.AppSessionDrainer over the model.
func (f *FakeAppSessions) DrainAppSessions(_ context.Context, c *mysql.DrainCohort) (mysql.DrainPass, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beginPassLocked()
	if f.identityErr != nil {
		return mysql.DrainPass{}, f.identityErr
	}
	id := mysql.DrainIdentity{ServerUUID: f.serverUUID, Hostname: f.hostname, BootUnix: f.boot}
	kill, pass := c.ObserveDrainPass(id, f.listLocked())
	for _, sid := range kill {
		if f.killLocked(sid) {
			c.MarkKilled(sid)
			pass.Killed++
		}
	}
	return pass, nil
}

// KillAppConnections is the kill-everything pass the drain used before the
// cohort (mysql's Checker.KillAppConnections): it kills every session but
// replication feeds, sessions already Killed included, and counts each.
func (f *FakeAppSessions) KillAppConnections(context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beginPassLocked()
	n := 0
	for _, s := range f.listLocked() {
		if s.Command == "Binlog Dump" || s.Command == "Binlog Dump GTID" {
			continue
		}
		if f.killLocked(s.ID) {
			n++
		}
	}
	return n, nil
}

// CountAppConnections counts what mysql's Checker.CountAppConnections
// counts: every session but replication feeds, Killed and Daemon ones and
// 'system user' threads.
func (f *FakeAppSessions) CountAppConnections(context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, s := range f.listLocked() {
		switch s.Command {
		case "Binlog Dump", "Binlog Dump GTID", "Killed", "Daemon":
			continue
		}
		if s.User == "system user" {
			continue
		}
		n++
	}
	return n, nil
}

// DrainSession is a pinned mysql.Session whose cohort drain runs on a
// FakeAppSessions model. Check, when set, runs first and fails the pass
// with its error: a test double passes the pinned session's liveness
// there (a server that is down, or not the one pinned).
type DrainSession struct {
	mysql.Session
	Sessions *FakeAppSessions
	Check    func(ctx context.Context) error
}

var _ mysql.AppSessionDrainer = DrainSession{}

// DrainAppSessions implements mysql.AppSessionDrainer.
func (s DrainSession) DrainAppSessions(ctx context.Context, c *mysql.DrainCohort) (mysql.DrainPass, error) {
	if s.Check != nil {
		if err := s.Check(ctx); err != nil {
			return mysql.DrainPass{}, err
		}
	}
	return s.Sessions.DrainAppSessions(ctx, c)
}

// FakeMySQLWithSessions is a FakeMySQL whose pinned sessions drain a
// FakeAppSessions model, and whose kill and count passes run on it too.
type FakeMySQLWithSessions struct {
	*FakeMySQL
	Sessions *FakeAppSessions
}

// PinSession returns a DrainSession over the FakeMySQL's own session.
func (m FakeMySQLWithSessions) PinSession(ctx context.Context) (mysql.Session, error) {
	inner, err := m.FakeMySQL.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return DrainSession{Session: inner, Sessions: m.Sessions}, nil
}

// KillAppConnections runs the kill-everything pass on the model.
func (m FakeMySQLWithSessions) KillAppConnections(ctx context.Context) (int, error) {
	if _, err := m.FakeMySQL.KillAppConnections(ctx); err != nil {
		return 0, err
	}
	return m.Sessions.KillAppConnections(ctx)
}

// CountAppConnections counts on the model.
func (m FakeMySQLWithSessions) CountAppConnections(ctx context.Context) (int, error) {
	return m.Sessions.CountAppConnections(ctx)
}
