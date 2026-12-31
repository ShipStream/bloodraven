package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// The emergency path's catch-up gate (issue #202). An emergency failover
// fences the old primary best effort. When the old primary answers that
// fence it is alive, and it is the only copy of every transaction it
// committed that the candidate's receiver has not fetched yet: a flapping
// or overloaded primary, a partition between the sites that the operator
// is not part of, or a primary that came back between the poll that
// declared it unreachable and the fence. Draining the candidate's relay
// log applies only what it already received, so promoting it then
// discards those transactions although their only holder answers. The
// gate waits, with the old primary fenced, until the candidate executes
// the old primary's whole fenced set, and otherwise gives up the attempt
// without touching the candidate.
const (
	// defaultEmergencyCatchUp bounds the gate. The old primary refuses
	// writes for the whole wait, so this is also the write pause an
	// aborted attempt costs. It matches the relay-log drain bound and the
	// maintenance handoff's fenced budget.
	defaultEmergencyCatchUp = 30 * time.Second
	// defaultEmergencyCatchUpPoll is how often the candidate is probed.
	defaultEmergencyCatchUpPoll = 100 * time.Millisecond
	// defaultEmergencyOldPrimaryLoss is how long the fenced old primary may
	// fail its probes in a row before the gate stops waiting for it and
	// the promotion goes ahead, as it does when the fence fails: a dead
	// primary cannot send the candidate anything more.
	defaultEmergencyOldPrimaryLoss = 5 * time.Second
)

// FailoverOptions adjusts one emergency failover (ExecuteWithOptions).
// Zero values use the defaults.
type FailoverOptions struct {
	// OldPrimarySite names the old primary in log lines and errors when
	// OldPrimaries is empty.
	OldPrimarySite string
	// OldPrimaries are the members of the emergency failover's demotion
	// set (old_primary_set.go), in catch-up precedence. When empty, the
	// oldPrimary argument with OldPrimarySite and OldPrimaryGone is the one
	// member.
	OldPrimaries []OldPrimary
	// AllowDivergentOldPrimary skips the catch-up gate. Only split-brain
	// auto-resolution sets it: both sides accepted writes, so the winner
	// can never contain the loser's set, and
	// spec.splitBrainPolicy.sitePriorities has already chosen to leave the
	// loser's transactions behind for old-primary recovery to report.
	AllowDivergentOldPrimary bool
	// CatchUp bounds the gate, from the end of the fence to the proof.
	CatchUp time.Duration
	// PollInterval is how often the candidate is probed while waiting.
	PollInterval time.Duration
	// OldPrimaryLossWindow is how long the fenced old primary may fail its
	// probes before the gate stops waiting for it.
	OldPrimaryLossWindow time.Duration
	// PublishDemotion, when set, publishes the demotion of every member
	// before any fence write (plans/final.md D13): a member's sidecar then
	// learns it is demoted whatever the operator's own fence does.
	PublishDemotion func()
	// OldPrimaryFenceGate, when set, is the fence gate's verdict over every
	// member, for a candidate whose own pod is selfPod ("" when unknown):
	// that pod never counts as another writable pod of the candidate's
	// site. It is asked before the candidate is touched, again after the
	// relay-log drain, and a last time on the promotion's pinned
	// connection immediately before the clears (V14), whether or not the
	// operator's own fence of a member was confirmed: that fence may have
	// landed on a replacement pod. Unless it proves every member fenced,
	// no write is granted and an *OldPrimaryFenceUnprovenError is returned.
	// See old_primary_fence.go.
	OldPrimaryFenceGate func(selfPod string) fenceProof
	// CandidatePodGate is the part of that verdict about the candidate's own
	// site, asked instead of OldPrimaryFenceGate when there is no member.
	CandidatePodGate func(selfPod string) fenceProof
	// When a candidate depends on a retained grant, refresh its lookup
	// before the gate and withdraw its evidence hold only on the final
	// pinned check. No I/O follows that check before leadership.
	refreshCandidate func()
	admitCandidate   func(selfPod string) error
	// CandidatePod is the candidate's own pod as the decision knew it (a
	// split-brain winner's writable pod, or the pod the last poll read), for
	// the gate's checks before the promotion identified the candidate itself;
	// "" when not known.
	CandidatePod string
	// OnlyPod is the only pod the promotion may make writable: the one the
	// decision was made for; "" is any.
	OnlyPod string
	// ObserveOldPrimary receives each identity read of a member on its
	// pinned session: the fence gate's SQL census.
	ObserveOldPrimary func(site string, probe mysql.IdentityProbe, start, end time.Time)
	// ObservePromoted receives the promotion's confirmation read: the
	// candidate's identity once it answers writable on the promotion's
	// pinned connection (identified false when the session cannot tell
	// its pod).
	ObservePromoted func(probe mysql.IdentityProbe, identified bool, start, end time.Time)
	// ObserveCandidate receives the promotion's first read of the
	// candidate, before STOP REPLICA (identified false when the session
	// cannot tell its server): a candidate that already answers writable
	// (a split-brain winner) is granted no writes by the promotion.
	ObserveCandidate func(probe mysql.IdentityProbe, identified bool)
	// BeforeOldPrimaryRelease runs before a refused failover gives a
	// member its writes back, once the release found the server it fenced.
	BeforeOldPrimaryRelease func(site string)
	// ReleaseCheck checks a refused failover's release against the
	// current observations and the start of this attempt's proof.
	// Fenced members are site/hostname when identified, otherwise
	// site alone. Only the addressed server's stale view is exempt.
	ReleaseCheck func(site string, started time.Time, fenced ...string) ReleaseBlockers
	releaseStart time.Time
	// OldPrimaryGone: the fence gate already proved, before this attempt,
	// that no mysqld of the old primary's site runs (every pod terminated,
	// killed or absent). Nothing is sent to the old primary: no probe,
	// fence write, connection kill or catch-up, each of which could only
	// wait out its timeout. OldPrimaryFenceGate is still asked before the
	// candidate is touched and again after the relay-log drain. With
	// OldPrimaries, each member carries its own Gone.
	OldPrimaryGone bool
}

// OldPrimary is one member of an emergency failover's demotion set.
type OldPrimary struct {
	Site    string
	Checker mysql.Checker
	// Gone: the fence gate proved, before this attempt, that no mysqld of
	// the site runs; the failover sends it nothing.
	Gone bool
}

// members returns the failover's old primaries: opts.OldPrimaries, or the
// single oldPrimary.
func (o FailoverOptions) members(oldPrimary mysql.Checker) []OldPrimary {
	if len(o.OldPrimaries) > 0 {
		return o.OldPrimaries
	}
	if oldPrimary == nil {
		return nil
	}
	return []OldPrimary{{Site: o.OldPrimarySite, Checker: oldPrimary, Gone: o.OldPrimaryGone}}
}

// OldPrimaryFenceUnprovenError is an emergency failover held back because
// the old primary did not answer its fence and its sidecar has not been
// proven to have fenced it yet. Nothing was sent to the candidate.
type OldPrimaryFenceUnprovenError struct {
	OldPrimarySite string
	Reason         string
	Blocked        bool
	RetryAt        time.Time
}

func (e *OldPrimaryFenceUnprovenError) Error() string {
	if e.OldPrimarySite == "" {
		return "emergency failover held back: " + e.Reason
	}
	return fmt.Sprintf("emergency failover held back: the old primary %s is not proven fenced: %s", e.OldPrimarySite, e.Reason)
}

func (o FailoverOptions) withDefaults() FailoverOptions {
	if o.CatchUp <= 0 {
		o.CatchUp = defaultEmergencyCatchUp
	}
	if o.PollInterval <= 0 {
		o.PollInterval = defaultEmergencyCatchUpPoll
	}
	if o.OldPrimaryLossWindow <= 0 {
		o.OldPrimaryLossWindow = defaultEmergencyOldPrimaryLoss
	}
	return o
}

// Old-primary outcomes of a refused emergency failover
// (CandidateNotCaughtUpError.OldPrimary).
const (
	// OldPrimaryUnfenced: it was writable before the failover fenced it,
	// and its writes were given back.
	OldPrimaryUnfenced = "unfenced"
	// OldPrimaryLeftFenced: it was read-only before the failover fenced it
	// (its sidecar's fence, or the read_only every mysqld boots with), so
	// the failover did not lift anything; the primary re-assert decides.
	OldPrimaryLeftFenced = "leftFenced"
	// OldPrimaryLeftFencedBesideAnother: it was writable before the
	// failover fenced it, and stays fenced because another old primary
	// (CandidateNotCaughtUpError.Keeps) was writable too and got its
	// writes back: two writers are a split brain, not a state a refused
	// failover restores (V19). It may hold transactions no other site has;
	// it is not to be recloned before they are compared.
	OldPrimaryLeftFencedBesideAnother = "leftFencedBesideAnother"
	// OldPrimaryNotReleased: it was writable before the fence, but the
	// release found it restarted, without transactions it held at the
	// fence, or could not unfence it; the error says which.
	OldPrimaryNotReleased = "notReleased"
)

// CandidateNotCaughtUpError is an emergency failover refused by the
// catch-up gate: the old primary answered the fence, and the candidate did
// not execute the old primary's fenced GTID set. Nothing was sent to the
// candidate. OldPrimary says what was done with the old primary's fence.
type CandidateNotCaughtUpError struct {
	Candidate      string
	OldPrimarySite string
	// MissingTransactions and MissingGtid are what the candidate lacked at
	// its last successful read (MissingGtid truncated for long sets); both
	// are zero when the candidate's or the old primary's set was never
	// read.
	MissingTransactions int64
	MissingGtid         string
	// Waited is how long the gate waited, on the controller's clock.
	Waited time.Duration
	// Reason is why the gate ended: the candidate's applier stopped, its
	// receiver stopped short of the set, a set could not be read or
	// parsed, the budget ran out, or the caller was cancelled.
	Reason string
	// OldPrimary is one of OldPrimaryUnfenced, OldPrimaryLeftFenced,
	// OldPrimaryLeftFencedBesideAnother or OldPrimaryNotReleased.
	OldPrimary string
	// Keeps names the old primary whose writes were to go back, for
	// OldPrimaryLeftFencedBesideAnother, and KeepsReleased whether its
	// release confirmed it (Sol-9): a release that refused (another
	// server, lost transactions, a restart) or failed gave nobody writes.
	Keeps         string
	KeepsReleased bool
	// Err is Reason with the release outcome appended.
	Err error
}

func (e *CandidateNotCaughtUpError) Error() string {
	return fmt.Sprintf("emergency failover to %s refused: the old primary %s answered the fence and the candidate has not caught up with it: %v",
		e.Candidate, e.OldPrimarySite, e.Err)
}

func (e *CandidateNotCaughtUpError) Unwrap() error { return e.Err }

// OldPrimaryRunningAgainError is an emergency failover attempt that left
// the old primary alone (FailoverOptions.OldPrimaryGone) and stopped,
// before promoting anything, because the fence gate no longer proves its
// mysqld stopped: a newer report says it may run. The next attempt fences
// it itself and, if it answers, waits for the candidate to catch up.
type OldPrimaryRunningAgainError struct {
	OldPrimarySite string
}

func (e *OldPrimaryRunningAgainError) Error() string {
	return fmt.Sprintf("emergency failover stopped: the old primary %s's mysqld may be running again; the next attempt fences it", e.OldPrimarySite)
}

// OldPrimaryNotFencedError is an emergency failover refused because the
// old primary answered writable after its fence failed: promoting the
// candidate would leave two writable primaries, and the candidate without
// whatever the old primary committed since it last replicated.
type OldPrimaryNotFencedError struct {
	OldPrimarySite string
	Err            error
}

func (e *OldPrimaryNotFencedError) Error() string {
	return fmt.Sprintf("emergency failover refused: the old primary %s still answers writable and could not be fenced: %v", e.OldPrimarySite, e.Err)
}

func (e *OldPrimaryNotFencedError) Unwrap() error { return e.Err }

// SetCatchUpSleepForSim replaces the wait between the catch-up gate's
// probes. The deterministic simulation advances its fake clock there, so
// the gate spends simulated time and no wall-clock time. Call it before the
// controller is used.
func (f *FailoverController) SetCatchUpSleepForSim(fn func(ctx context.Context, d time.Duration) error) {
	f.catchUpSleep = fn
}

func (f *FailoverController) clk() clock.Clock {
	if f.clock == nil {
		return clock.RealClock{}
	}
	return f.clock
}

func (f *FailoverController) sleepCatchUp(ctx context.Context, d time.Duration) error {
	if f.catchUpSleep != nil {
		return f.catchUpSleep(ctx, d)
	}
	t := f.clk().NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C():
		return nil
	}
}

// sessionIdentity is what a pinned session read of a server's identity
// gave: its flags, its pod (hostname, "" when the session cannot identify
// the server: a test fake or the simulation) and its server_uuid ("" when
// not read).
type sessionIdentity struct {
	probe      mysql.IdentityProbe
	identified bool
	// sroKnown: super_read_only was read (always with identified); a fake
	// session without that read reports read_only alone.
	sroKnown   bool
	serverUUID string
}

// probeSessionIdentity reads the server's flags and hostname on sess in
// one statement. A session that cannot identify its server
// (mysql.ErrSessionUnsupported) falls back to its read_only and
// super_read_only reads on the same session: the server is the pinned one,
// only its pod is unknown.
func probeSessionIdentity(ctx context.Context, sess mysql.Session) (sessionIdentity, error) {
	var id sessionIdentity
	err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		p, err := sess.ProbeIdentity(probeCtx)
		if err == nil {
			id.probe, id.identified, id.sroKnown = p, true, true
			return nil
		}
		if !errors.Is(err, mysql.ErrSessionUnsupported) {
			return err
		}
		ro, err := sess.CheckReadOnly(probeCtx)
		if err != nil {
			return err
		}
		sro, err := sess.CheckSuperReadOnly(probeCtx)
		switch {
		case errors.Is(err, mysql.ErrSessionUnsupported):
			sro = false
		case err != nil:
			return err
		default:
			id.sroKnown = true
		}
		id.probe = mysql.IdentityProbe{ReadOnly: ro || sro, SuperReadOnly: sro}
		return nil
	})
	return id, err
}

// sameServer reports whether b is the server a identified: the same pod
// and the same server_uuid, or, for sessions that cannot read a
// server_uuid at all (a test fake), the same pod. Two unidentified reads (a
// session that cannot tell) are taken as the same server: the session was
// pinned to one. A pair where only one read has the server_uuid (the
// other's read failed) is no match (serverMatch).
func sameServer(a, b sessionIdentity) bool {
	same, _ := serverMatch(a, b)
	return same
}

// serverMatch is sameServer, and whether the answer is unknown rather than
// another server: the pods match but only one of the two reads has the
// server_uuid, so the pod name alone would decide, and a replacement pod
// whose name the hostname shares (a truncated one) cannot be told from the
// server (Sol-4).
func serverMatch(a, b sessionIdentity) (same, unknown bool) {
	if a.identified != b.identified {
		return false, false
	}
	if a.identified && a.probe.Hostname != b.probe.Hostname {
		return false, false
	}
	if a.serverUUID != "" && b.serverUUID != "" {
		return strings.EqualFold(a.serverUUID, b.serverUUID), false
	}
	if a.identified && (a.serverUUID == "") != (b.serverUUID == "") {
		return false, true
	}
	return true, false
}

// fencedOldPrimary is one member the attempt's own fence reached: its
// pinned session (kept for the catch-up's reads), what it was before the
// fence, and the server it fenced.
type fencedOldPrimary struct {
	OldPrimary
	sess        mysql.Session
	wasWritable bool
	fenced      bool
	id          sessionIdentity
	// held is the member's GTID set at the fence, the set a release
	// requires it still holds.
	held mysql.GTIDSet
}

func (m *fencedOldPrimary) close() {
	if m.sess != nil {
		_ = m.sess.Close()
		m.sess = nil
	}
}

// fenceOldPrimaryPinned is the emergency path's fence of one member, all on
// one pinned session so every step reaches the same server (plans/final.md
// §4.3e):
//
//  1. identify the server (flags and @@hostname) and read its GTID set;
//  2. SET super_read_only=ON;
//  3. read the identity back: the member is fenced only when the same
//     server answers super_read_only=1;
//  4. kill its application sessions on that connection.
//
// A failed pin or identity read means not fenced: the fence gate decides.
// A fence that returns an error is read back too, because the statement
// may have applied (a timeout) or been blocked on a live server: the same
// server answering writable refuses the failover (OldPrimaryNotFencedError);
// read_only without super_read_only (what mysqld boots with) is not fenced.
// The member's session stays open in the result for the catch-up's reads.
func (f *FailoverController) fenceOldPrimaryPinned(ctx context.Context, m OldPrimary, opts FailoverOptions) (*fencedOldPrimary, error) {
	res := &fencedOldPrimary{OldPrimary: m}
	observe := func(id sessionIdentity, start time.Time) {
		if opts.ObserveOldPrimary != nil && id.identified {
			opts.ObserveOldPrimary(m.Site, id.probe, start, f.clk().Now())
		}
	}
	err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		sess, err := m.Checker.PinSession(probeCtx)
		if err != nil {
			return err
		}
		res.sess = sess
		return nil
	})
	if err != nil {
		f.logger.Warn("failed to fence old primary (may be unreachable)", "oldPrimary", m.Site, "error", err)
		return res, nil
	}
	start := f.clk().Now()
	before, probeErr := probeSessionIdentity(ctx, res.sess)
	if probeErr != nil {
		// Unknown: the fence is still sent, best effort (a hung server
		// may take it when it resumes); only a read-back proves it.
		before = sessionIdentity{}
	} else {
		observe(before, start)
	}
	res.wasWritable = probeErr == nil && before.probe.Writable()
	uuidReadFailed := false
	if probeErr == nil {
		err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			snap, err := res.sess.ReadGTIDSnapshot(probeCtx)
			if err == nil {
				before.serverUUID = snap.ServerUUID
				if set, perr := mysql.ParseGTIDSet(snap.GtidExecuted); perr == nil {
					res.held = set
				}
			}
			return err
		})
		uuidReadFailed = err != nil && !errors.Is(err, mysql.ErrSessionUnsupported)
	}
	// Sent even when the server already answers super_read_only=1: the
	// write is idempotent, and it is this attempt's own fence.
	fenceErr := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		return res.sess.SetSuperReadOnly(probeCtx, true)
	})
	if probeErr != nil {
		// The server never answered the identity read: whatever the fence
		// did, nothing here says which server took it.
		f.logger.Warn("failed to fence old primary (may be unreachable)", "oldPrimary", m.Site, "error", errors.Join(probeErr, fenceErr))
		res.close()
		return res, nil
	}
	if before.identified && uuidReadFailed {
		// The server_uuid read before the fence failed: read it on the
		// same pinned session (the same server), so a later re-pin is
		// compared with it rather than with the pod name alone (Sol-4).
		_ = withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			snap, err := res.sess.ReadGTIDSnapshot(probeCtx)
			if err == nil {
				before.serverUUID = snap.ServerUUID
			}
			return err
		})
	}
	start = f.clk().Now()
	after, err := probeSessionIdentity(ctx, res.sess)
	if err == nil {
		after.serverUUID = before.serverUUID
	} else {
		// The read-back failed: the connection may have broken under the
		// fence (the member's sidecar kills every session when it fences;
		// a read cancelled at its timeout closes the connection), which
		// says nothing about the server. Read it back on a new pinned
		// connection; the switch below still requires the same server.
		res.close()
		sess, id, rerr := f.repinFencedMember(ctx, m, opts)
		if rerr != nil {
			f.logger.Warn("failed to fence old primary (may be unreachable)", "oldPrimary", m.Site, "error", errors.Join(fenceErr, err, rerr))
			return res, nil
		}
		res.sess, after = sess, id
	}
	observe(after, start)
	if !after.sroKnown && after.probe.ReadOnly {
		// A session that cannot read super_read_only (a test fake): it
		// cannot tell the fence from the read_only mysqld boots with, so
		// a read-only answer after the fence counts as the fence, as it
		// did before identity reads existed. A real session always reads
		// super_read_only.
		after.probe.SuperReadOnly = true
	}
	if !after.identified && fenceErr == nil {
		// A session that cannot identify its server (a test fake, the
		// simulation): the fence succeeded on the pinned server, which is
		// all such a session can say, as before identity reads existed.
		after.probe.SuperReadOnly, after.probe.ReadOnly = true, true
	}
	switch {
	case !sameServer(before, after):
		f.logger.Warn("failed to fence old primary (may be unreachable)", "oldPrimary", m.Site,
			"error", fmt.Errorf("the session reached pod %q, then %q", before.probe.Hostname, after.probe.Hostname))
		res.close()
		return res, nil
	case after.probe.Writable() && fenceErr != nil:
		res.close()
		return res, &OldPrimaryNotFencedError{OldPrimarySite: m.Site, Err: fenceErr}
	case !after.probe.SuperReadOnly:
		cause := fenceErr
		if cause == nil {
			cause = errors.New("super_read_only did not read back ON")
		}
		f.logger.Warn("failed to fence old primary (may be unreachable)", "oldPrimary", m.Site, "error", cause)
		if after.probe.Writable() {
			res.close()
			return res, &OldPrimaryNotFencedError{OldPrimarySite: m.Site, Err: cause}
		}
		res.close()
		return res, nil
	}
	res.fenced, res.id = true, after
	f.logger.Info("fenced old primary with super_read_only=ON", "oldPrimary", m.Site, "pod", after.probe.Hostname)
	var killed int
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		killed, err = res.sess.KillAppSessions(probeCtx)
		return err
	}); err != nil {
		f.logger.Warn("failed to kill app connections on old primary", "oldPrimary", m.Site, "error", err)
	} else {
		f.logger.Info("killed app connections on old primary", "oldPrimary", m.Site, "count", killed)
	}
	return res, nil
}

// repinFencedMember pins a new session to member m and reads the server's
// identity on it (flags, pod, and server_uuid from the GTID snapshot), so a
// caller can require sameServer with the server it fenced. It retries for
// opts.OldPrimaryLossWindow, every opts.PollInterval, while the pin or the
// read fails: one broken connection is not evidence about the server.
func (f *FailoverController) repinFencedMember(ctx context.Context, m OldPrimary, opts FailoverOptions) (mysql.Session, sessionIdentity, error) {
	clk := f.clk()
	start := clk.Now()
	for {
		sess, id, _, err := pinIdentifiedSession(ctx, m.Checker)
		if err == nil {
			return sess, id, nil
		}
		if ctx.Err() != nil || clk.Since(start) >= opts.OldPrimaryLossWindow {
			return nil, sessionIdentity{}, fmt.Errorf("re-pin: %w", err)
		}
		if serr := f.sleepCatchUp(ctx, opts.PollInterval); serr != nil {
			return nil, sessionIdentity{}, fmt.Errorf("re-pin: %w", errors.Join(err, serr))
		}
	}
}

// pinIdentifiedSession pins one new session to c and reads, on it, the
// server's flags and pod (probeSessionIdentity) and its server_uuid and
// GTID_EXECUTED (one snapshot read; a session that cannot read the
// server_uuid reads the set alone). It returns the open session, the
// identity and the raw set; on an error nothing stays open.
func pinIdentifiedSession(ctx context.Context, c mysql.Checker) (mysql.Session, sessionIdentity, string, error) {
	var sess mysql.Session
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		sess, err = c.PinSession(probeCtx)
		return err
	}); err != nil {
		return nil, sessionIdentity{}, "", err
	}
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		_ = sess.Close()
		return nil, sessionIdentity{}, "", err
	}
	var raw string
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		snap, err := sess.ReadGTIDSnapshot(probeCtx)
		if errors.Is(err, mysql.ErrSessionUnsupported) {
			raw, err = sess.GetGtidExecuted(probeCtx)
			return err
		}
		id.serverUUID, raw = snap.ServerUUID, snap.GtidExecuted
		return err
	}); err != nil {
		_ = sess.Close()
		return nil, sessionIdentity{}, "", err
	}
	if !id.sroKnown && id.probe.ReadOnly {
		// A session that cannot read super_read_only (a test fake): as in
		// the fence's read-back, read-only counts as the fence.
		id.probe.SuperReadOnly = true
	}
	return sess, id, raw, nil
}

// catchUpIdentityUnknownError: a new connection to a fenced member reaches
// its pod, but only one of the fence's and the connection's reads has the
// server_uuid, so the pod name alone would say it is the fenced server
// (Sol-4). A server answers there: the catch-up does not count the member
// lost on it (which would promote without its transactions), and reads
// nothing from it; it waits, within its budget, and refuses at its end.
type catchUpIdentityUnknownError struct{ pod string }

func (e *catchUpIdentityUnknownError) Error() string {
	return fmt.Sprintf("re-pin the fenced old primary: pod %q answers, but its server_uuid cannot be compared with the fenced server's", e.pod)
}

// catchUpAnotherServerError: a fenced member's address now reaches another
// server than the one the fence reached, so the fenced server is lost from
// it (the catch-up counts the member lost at once).
type catchUpAnotherServerError struct {
	pod, fencedPod string
}

func (e *catchUpAnotherServerError) Error() string {
	return fmt.Sprintf("the old primary's address now reaches another server (pod %q, fenced pod %q)", e.pod, e.fencedPod)
}

// catchUpNotFencedError: a re-pinned connection reached the fenced server,
// but it no longer holds the fence or exactly its fenced set; the catch-up
// refuses the failover.
type catchUpNotFencedError struct {
	reason string
}

func (e *catchUpNotFencedError) Error() string { return e.reason }

// catchUpMember is what the catch-up gate reads of a fenced old primary: the
// member's pinned session (plans/final.md §4.3e). A Session never
// reconnects, the driver closes a connection whose read was cancelled, and
// the member's sidecar kills every session when it fences; so a failed read
// drops the session, and the next read pins a new one. A new session counts
// only once it proves it reaches the server the fence reached (the same pod
// and server_uuid), which still answers super_read_only=1 and, once the
// fenced set is known, holds exactly that set: fewer transactions is a
// server that restarted on older data, more is one that took writes after
// its fence, and either refuses the failover (catchUpNotFencedError). A new
// session that reaches another server loses the member
// (catchUpAnotherServerError). Every other failure is a failed read, which
// the gate counts against opts.OldPrimaryLossWindow as before.
type catchUpMember struct {
	f    *FailoverController
	m    *fencedOldPrimary
	opts FailoverOptions
}

// session returns the member's pinned session, pinning and proving a new
// one when the last failed. fenced is the fenced set (nil until read). A
// new session comes with the GTID set its proof read (raw, repinned true):
// that read is the iteration's read of the member (Sol-4), so a connection
// that breaks again right after a successful proof does not count it as a
// failed read.
func (r *catchUpMember) session(ctx context.Context, fenced mysql.GTIDSet) (sess mysql.Session, raw string, repinned bool, err error) {
	if r.m.sess != nil {
		return r.m.sess, "", false, nil
	}
	start := r.f.clk().Now()
	sess, id, raw, err := pinIdentifiedSession(ctx, r.m.Checker)
	if err != nil {
		return nil, "", false, fmt.Errorf("re-pin the fenced old primary: %w", err)
	}
	if r.opts.ObserveOldPrimary != nil && id.identified {
		r.opts.ObserveOldPrimary(r.m.Site, id.probe, start, r.f.clk().Now())
	}
	reject := func(err error) (mysql.Session, string, bool, error) {
		_ = sess.Close()
		return nil, "", false, err
	}
	if same, unknown := serverMatch(r.m.id, id); !same {
		if unknown {
			// Not evidence that the address reaches another server, nor
			// proof that it reaches the fenced one: the catch-up neither
			// reads the server's set from it nor counts the server lost
			// (catchUpIdentityUnknownError).
			return reject(&catchUpIdentityUnknownError{pod: id.probe.Hostname})
		}
		return reject(&catchUpAnotherServerError{pod: id.probe.Hostname, fencedPod: r.m.id.probe.Hostname})
	}
	if !id.probe.SuperReadOnly {
		return reject(&catchUpNotFencedError{reason: "the fenced old primary no longer answers super_read_only=1 on a new connection: it is not fenced"})
	}
	if fenced != nil {
		set, perr := mysql.ParseGTIDSet(raw)
		if perr != nil {
			return reject(fmt.Errorf("%w %q: %v", errUnparseableGTID, truncateGtidHint(raw), perr))
		}
		if missing := fenced.Subtract(set); !missing.IsEmpty() {
			return reject(&catchUpNotFencedError{reason: fmt.Sprintf(
				"the fenced old primary no longer holds %d transactions of its fenced set on a new connection (%s): it restarted on older data",
				missing.TransactionCount(), truncateGtidHint(missing.String()))})
		}
		if extra := set.Subtract(fenced); !extra.IsEmpty() {
			return reject(&catchUpNotFencedError{reason: fmt.Sprintf(
				"the fenced old primary's GTID set grew by %d transactions after its fence (%s): it is not fenced",
				extra.TransactionCount(), truncateGtidHint(extra.String()))})
		}
	}
	r.f.logger.Debug("emergency failover: catch-up re-pinned the fenced old primary", "oldPrimary", r.m.Site, "pod", id.probe.Hostname)
	r.m.sess = sess
	return sess, raw, true, nil
}

// readSet reads the member's GTID_EXECUTED (the catch-up's first read).
func (r *catchUpMember) readSet(ctx context.Context) (string, mysql.GTIDSet, error) {
	sess, raw, repinned, err := r.session(ctx, nil)
	if err != nil {
		return "", nil, err
	}
	if repinned {
		set, perr := mysql.ParseGTIDSet(raw)
		if perr != nil {
			return raw, nil, fmt.Errorf("%w %q: %v", errUnparseableGTID, truncateGtidHint(raw), perr)
		}
		return raw, set, nil
	}
	raw, set, err := readGTIDSetRaw(ctx, sess)
	if err != nil && !errors.Is(err, errUnparseableGTID) {
		r.m.close()
	}
	return raw, set, err
}

// alive probes the member while the candidate catches up with fenced. A
// new session's proof (same server, super_read_only=1, exactly the fenced
// set) is the probe.
func (r *catchUpMember) alive(ctx context.Context, fenced mysql.GTIDSet) error {
	sess, _, repinned, err := r.session(ctx, fenced)
	if err != nil {
		return err
	}
	if repinned {
		return nil
	}
	// The session it has: the same checks a new session's proof makes, so
	// a fence lifted under a live connection (and the writes taken since)
	// is found too, not only on a re-pin.
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		r.m.close()
		return err
	}
	if !id.sroKnown && id.probe.ReadOnly {
		id.probe.SuperReadOnly = true // a test fake that cannot read it
	}
	if !id.probe.SuperReadOnly {
		return &catchUpNotFencedError{reason: "the fenced old primary no longer answers super_read_only=1: it is not fenced"}
	}
	if fenced == nil {
		return nil
	}
	raw, set, err := readGTIDSetRaw(ctx, sess)
	switch {
	case errors.Is(err, errUnparseableGTID):
		return fmt.Errorf("%w %q", errUnparseableGTID, truncateGtidHint(raw))
	case err != nil:
		r.m.close()
		return err
	}
	if missing := fenced.Subtract(set); !missing.IsEmpty() {
		return &catchUpNotFencedError{reason: fmt.Sprintf(
			"the fenced old primary no longer holds %d transactions of its fenced set (%s): it restarted on older data",
			missing.TransactionCount(), truncateGtidHint(missing.String()))}
	}
	if extra := set.Subtract(fenced); !extra.IsEmpty() {
		return &catchUpNotFencedError{reason: fmt.Sprintf(
			"the fenced old primary's GTID set grew by %d transactions after its fence (%s): it is not fenced",
			extra.TransactionCount(), truncateGtidHint(extra.String()))}
	}
	return nil
}

// catchUpOutcome is how the emergency catch-up gate ended without a refusal.
type catchUpOutcome int

const (
	// catchUpReached: the candidate executes the old primary's fenced set.
	catchUpReached catchUpOutcome = iota
	// catchUpOldPrimaryLost: the old primary stopped answering; the
	// promotion goes ahead with what the candidate has.
	catchUpOldPrimaryLost
)

// catchUpRefusal is the gate's refusal before the old primary's fence is
// released (CandidateNotCaughtUpError without the release outcome).
type catchUpRefusal struct {
	reason  string
	missing mysql.GTIDSet
	waited  time.Duration
}

// waitForEmergencyCatchUp reads the fenced old primary's GTID_EXECUTED and
// polls the candidate until its GTID_EXECUTED contains that set. The fence
// stops the set from growing, so the wait ends whenever the candidate's
// replication works. It ends early, refused, when the candidate's applier
// reports an error or its receiver has stopped short of the set: neither
// recovers by itself. It ends without a refusal when the old primary stops
// answering for opts.OldPrimaryLossWindow. The budget is measured on the
// controller's clock and, as a backstop, on a real-time context.
func (f *FailoverController) waitForEmergencyCatchUp(ctx context.Context, candidate mysql.Checker, oldPrimary *catchUpMember, candidateSite string, opts FailoverOptions) (string, mysql.GTIDSet, catchUpOutcome, *catchUpRefusal) {
	clk := f.clk()
	start := clk.Now()
	waitCtx, cancel := context.WithTimeout(ctx, opts.CatchUp)
	defer cancel()
	var (
		fencedRaw  string
		fencedSet  mysql.GTIDSet
		haveFenced bool
		have       mysql.GTIDSet
		lastErr    error
		lostSince  time.Time
		lostKnown  bool
	)
	refuse := func(reason string) (string, mysql.GTIDSet, catchUpOutcome, *catchUpRefusal) {
		var missing mysql.GTIDSet
		if haveFenced && have != nil {
			missing = fencedSet.Subtract(have)
		}
		return fencedRaw, fencedSet, catchUpReached, &catchUpRefusal{reason: reason, missing: missing, waited: clk.Since(start)}
	}
	lost := func(err error) (string, mysql.GTIDSet, catchUpOutcome, *catchUpRefusal) {
		f.logger.Warn("emergency failover: old primary stopped answering during catch-up; promoting without it",
			"candidate", candidateSite, "oldPrimary", opts.OldPrimarySite, "error", err)
		return fencedRaw, fencedSet, catchUpOldPrimaryLost, nil
	}
	for {
		var oldErr error
		if !haveFenced {
			raw, set, err := oldPrimary.readSet(waitCtx)
			switch {
			case err == nil:
				fencedRaw, fencedSet, haveFenced = raw, set, true
			default:
				oldErr, lastErr = err, fmt.Errorf("read fenced old primary GTID set: %w", err)
			}
		} else {
			oldErr = oldPrimary.alive(waitCtx, fencedSet)
		}
		var another *catchUpAnotherServerError
		var notFenced *catchUpNotFencedError
		switch {
		case oldErr == nil:
		case errors.Is(oldErr, errUnparseableGTID):
			return refuse(fmt.Sprintf("the fenced old primary's GTID set is unparseable: %v", oldErr))
		case errors.As(oldErr, &notFenced):
			return refuse(notFenced.reason)
		case errors.As(oldErr, &another):
			return lost(oldErr)
		}

		if haveFenced {
			_, set, err := readGTIDSetRaw(waitCtx, candidate)
			switch {
			case err == nil:
				have, lastErr = set, nil
				if have.Contains(fencedSet) {
					f.logger.Info("emergency failover: candidate caught up with fenced old primary",
						"candidate", candidateSite, "oldPrimary", opts.OldPrimarySite,
						"oldPrimaryGtid", truncateGtidSet(fencedRaw), "waitedMs", clk.Since(start).Milliseconds())
					return fencedRaw, fencedSet, catchUpReached, nil
				}
			case errors.Is(err, errUnparseableGTID):
				return refuse(fmt.Sprintf("the candidate's GTID set is unparseable: %v", err))
			default:
				lastErr = fmt.Errorf("read candidate GTID set: %w", err)
			}
			if have != nil {
				var rs *mysql.ReplicaStatus
				if err := withMySQLSafetyTimeout(waitCtx, func(probeCtx context.Context) error {
					var err error
					rs, err = candidate.ShowReplicaStatus(probeCtx)
					return err
				}); err == nil && rs != nil {
					if rs.LastSQLError != "" {
						return refuse(fmt.Sprintf("the candidate's applier stopped: %d: %s", rs.LastSQLErrno, rs.LastSQLError))
					}
					if !rs.IORunning && !rs.IOConnecting {
						received := have
						if retrieved, err := mysql.ParseGTIDSet(rs.RetrievedGtidSet); err == nil {
							received = have.Union(retrieved)
						}
						if !received.Contains(fencedSet) {
							reason := "the candidate's receiver is stopped and has not received the set"
							if rs.LastIOError != "" {
								reason += fmt.Sprintf(" (%d: %s)", rs.LastIOErrno, rs.LastIOError)
							}
							return refuse(reason)
						}
					}
				}
			}
		}

		var unknownID *catchUpIdentityUnknownError
		switch {
		case oldErr == nil, errors.As(oldErr, &unknownID):
			// A server answered: a proof, or one that cannot be compared
			// with the fenced server, which is no evidence it is gone.
			lostKnown = false
		case waitCtx.Err() != nil:
			// The wait's own deadline or cancellation, not evidence about
			// the old primary.
		case !lostKnown:
			lostSince, lostKnown = clk.Now(), true
		case clk.Since(lostSince) >= opts.OldPrimaryLossWindow:
			return lost(oldErr)
		}

		if errors.Is(ctx.Err(), context.Canceled) {
			return refuse(fmt.Sprintf("cancelled: %v", ctx.Err()))
		}
		if clk.Since(start) >= opts.CatchUp || waitCtx.Err() != nil {
			break
		}
		if err := f.sleepCatchUp(waitCtx, opts.PollInterval); err != nil {
			if errors.Is(ctx.Err(), context.Canceled) {
				return refuse(fmt.Sprintf("cancelled: %v", ctx.Err()))
			}
			break
		}
	}
	switch {
	case !haveFenced:
		return refuse(fmt.Sprintf("timed out after %s: %v", opts.CatchUp, lastErr))
	case have == nil:
		return refuse(fmt.Sprintf("timed out after %s: %v", opts.CatchUp, lastErr))
	}
	missing := fencedSet.Subtract(have)
	return refuse(fmt.Sprintf("timed out after %s with %d transactions missing (%s)",
		opts.CatchUp, missing.TransactionCount(), truncateGtidHint(missing.String())))
}

// refuseEmergencyFailover gives every member back the writes this
// failover's fence took, if it had them (releaseFence, on the server it
// fenced), and builds the refusal of refused's catch-up. A member that was
// read-only before the fence keeps it.
func (f *FailoverController) refuseEmergencyFailover(ctx context.Context, candidateSite string, refused *fencedOldPrimary, fenced []*fencedOldPrimary,
	held mysql.GTIDSet, r *catchUpRefusal, opts FailoverOptions) error {
	e := &CandidateNotCaughtUpError{
		Candidate:           candidateSite,
		OldPrimarySite:      refused.Site,
		MissingTransactions: r.missing.TransactionCount(),
		Waited:              r.waited,
		Reason:              r.reason,
	}
	if !r.missing.IsEmpty() {
		e.MissingGtid = truncateGtidSet(r.missing.String())
	}
	cause := errors.New(r.reason)
	// The writes go back to one member at most: the first in the catch-up
	// precedence (the target, the last primary) that was writable before
	// the fence. Two members writable before it were a split brain (a pod
	// that booted writable, say), which the fences ended and the refusal
	// must not restore: the others stay fenced, for old-primary recovery
	// and the split-brain policy. A DST finding of the #394 work
	// (TestDSTRegression_RefusedFailoverRestoresOneWriter).
	var keeps *fencedOldPrimary
	for _, m := range fenced {
		if m.wasWritable {
			keeps = m
			break
		}
	}
	// The members this failover fenced are read-only by its own fence:
	// what the topology manager last saw of them (writable, before the
	// fence) does not hold a release.
	fencedSites := make([]string, 0, len(fenced))
	for _, m := range fenced {
		if m.fenced {
			member := m.Site
			if m.id.identified {
				member += "/" + m.id.probe.Hostname
			}
			fencedSites = append(fencedSites, member)
		}
	}
	// The keeper is first in the order below, so its release has returned
	// before any other member is logged as left fenced beside it. A
	// release that did not confirm the unfence gave nobody writes (Sol-9):
	// no other member is released instead, since a release whose unfence
	// failed may still have applied it.
	keepsReleased := false
	for _, m := range fenced {
		if m == refused || !m.wasWritable {
			continue
		}
		if m != keeps {
			f.logLeftFencedBesideAnother(candidateSite, m.Site, keeps.Site, keepsReleased, cause)
			continue
		}
		// Logged by the release; the refusal names the member whose
		// catch-up failed. releaseFence returns cause itself only when it
		// unfenced the member.
		keepsReleased = f.releaseMember(ctx, candidateSite, m, m.held, cause, opts, fencedSites) == cause
	}
	if refused.wasWritable && keeps != refused {
		f.logLeftFencedBesideAnother(candidateSite, refused.Site, keeps.Site, keepsReleased, cause)
		e.OldPrimary, e.Keeps, e.KeepsReleased, e.Err = OldPrimaryLeftFencedBesideAnother, keeps.Site, keepsReleased, cause
		return e
	}
	if !refused.wasWritable {
		f.logger.Warn("emergency failover aborted; old primary left fenced: it was read-only before the failover fenced it",
			"candidate", candidateSite, "oldPrimary", refused.Site, "error", cause)
		e.OldPrimary, e.Err = OldPrimaryLeftFenced, cause
		return e
	}
	released := f.releaseMember(ctx, candidateSite, refused, held, cause, opts, fencedSites)
	e.Err = released
	if released == cause {
		e.OldPrimary = OldPrimaryUnfenced
	} else {
		e.OldPrimary = OldPrimaryNotReleased
	}
	return e
}

// logLeftFencedBesideAnother logs a member that was writable before the
// fence and stays fenced after a refusal, because another old primary
// (keeps) keeps, or gets back, its writes: two writers are a split brain,
// not a state a refused failover restores.
func (f *FailoverController) logLeftFencedBesideAnother(candidateSite, site, keeps string, keepsReleased bool, cause error) {
	f.logger.Warn("emergency failover aborted; old primary left fenced: another old primary keeps its writes",
		"candidate", candidateSite, "oldPrimary", site, "keeps", keeps, "keepsReleased", keepsReleased, "error", cause)
}

// releaseMember lifts the fence this failover set on member m, on the
// server it fenced (releaseFence).
func (f *FailoverController) releaseMember(ctx context.Context, candidateSite string, m *fencedOldPrimary, held mysql.GTIDSet, cause error, opts FailoverOptions, fencedSites []string) error {
	if held == nil {
		held = mysql.GTIDSet{}
	}
	m.close()
	var before func()
	if opts.BeforeOldPrimaryRelease != nil {
		before = func() { opts.BeforeOldPrimaryRelease(m.Site) }
	}
	var blockedBy func(context.Context) ReleaseBlockers
	if opts.ReleaseCheck != nil {
		blockedBy = func(context.Context) ReleaseBlockers {
			return opts.ReleaseCheck(m.Site, opts.releaseStart, fencedSites...)
		}
	}
	return f.releaseFenceUnless(ctx, handoffRollbackTimeout, emergencyFenceRelease, candidateSite, m.Site, m.Checker, m.id, held, cause, before, blockedBy)
}
