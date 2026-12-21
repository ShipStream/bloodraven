package dst

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// The operator's follower key work and fence audit in the model (issue
// #393): the liveness probe's read of both read-only flags, the fence
// audit's FenceReadOnlyFollower, and an admin rotation of a replica's
// InnoDB master key run by the operator (RotateFollowerInnoDBMasterKey).
//
// A rotation in the model stores its key when it starts and runs until it
// ends; a server keeps rotating when the operator's client gives up, and
// the next Tick ends it. While one runs, a fence write sent by the
// operator would wait behind it: the model refuses that as a violation
// (FenceWriteBehindRotation), since the production code must never send
// one.
//
// Invariants:
//
//   - FollowerFenceOnWritable: an operator fence write of the audit or a
//     rotation (EvFenceFollower, EvRotationRestore) applied to a server
//     reading read_only=OFF. A fence there would turn a primary read-only.
//   - FollowerLeftUnfenced: a site the manager itself counts as due for
//     the fence audit (a reachable read-only follower at
//     super_read_only=OFF that no other flow owns) stayed so for more than
//     two polls in a row with the follower-work window open and no handoff
//     holding the gate.
//   - FollowerRotationRepeated: one rotation request stored more than one
//     key on its site.

// Event kinds of the operator's follower key work.
const (
	// EvFenceFollower is the fence audit's (or an AlreadyRotated check's)
	// super_read_only=ON on a follower.
	EvFenceFollower EventKind = "fenceFollower"
	// EvRotationLift is a rotation's super_read_only=OFF.
	EvRotationLift EventKind = "rotationLift"
	// EvRotateKey is ALTER INSTANCE ROTATE INNODB MASTER KEY starting on
	// the server: the new key is stored.
	EvRotateKey EventKind = "rotateInnoDBMasterKey"
	// EvRotationRestore is a rotation's super_read_only=ON afterwards.
	EvRotationRestore EventKind = "rotationRestore"

	EvRotateRequest  EventKind = "fault.rotateKeyring"
	EvUnfenceByHand  EventKind = "fault.unfenceFollower"
	EvRotateWithdraw EventKind = "fault.rotateKeyringWithdrawn"
)

// Follower key ops, drawn from a stream of their own
// (followerKeyFaults).
const (
	// OpRotateKeyring asks for an admin rotation of Site, a follower at
	// the time the trial was generated: the harness publishes the
	// rotation request and the site's promotion block to every manager,
	// every poll, as the encryption reconciler does, until the manager
	// settles it or the faults heal.
	OpRotateKeyring OpKind = "rotateKeyring"
	// OpUnfenceFollower lowers Site's super_read_only by hand when it is
	// a read-only follower (read_only stays ON).
	OpUnfenceFollower OpKind = "unfenceFollower"
)

// isFollowerKeyOp reports whether op is one of the follower key ops.
func isFollowerKeyOp(op Op) bool {
	return op.Kind == OpRotateKeyring || op.Kind == OpUnfenceFollower
}

// followerKeyFaultStream salts the PRNG stream of the follower key ops.
const followerKeyFaultStream = 0x3c6ef372fe94f82b

// followerKeyFaults draws a trial's follower key ops from a stream of their
// own, so the rest of every seed's schedule is unchanged: in one trial in
// four an admin rotation of a follower, and in one in five a follower's
// fence lowered by hand.
func followerKeyFaults(seed uint64, names []string, warmup, faultWindow int) []Op {
	rng := rand.New(rand.NewPCG(seed, followerKeyFaultStream))
	var ops []Op
	if len(names) < 2 {
		return nil
	}
	if rng.IntN(100) < 25 {
		ops = append(ops, Op{At: warmup + rng.IntN(faultWindow), Kind: OpRotateKeyring, Site: names[1+rng.IntN(len(names)-1)]})
	}
	if rng.IntN(100) < 20 {
		ops = append(ops, Op{At: warmup + rng.IntN(faultWindow), Kind: OpUnfenceFollower, Site: names[rng.IntN(len(names))]})
	}
	return ops
}

// simKeyID is the n-th InnoDB master key data_id of a server.
func simKeyID(uuid string, n int) string {
	return fmt.Sprintf("%s%s-%d", mysql.InnoDBMasterKeyPrefix, uuid, n)
}

// ownKeysLocked is the site's InnoDB master keys of its current identity.
// Must hold c.mu.
func (s *siteData) ownKeysLocked() []string {
	out := make([]string, 0, s.innodbKeys)
	for i := 1; i <= s.innodbKeys; i++ {
		out = append(out, simKeyID(s.serverUUID, i))
	}
	return out
}

// CheckReadOnlyFlags is the liveness probe with the fence in the same
// read, as the real checker has it.
func (m *simChecker) CheckReadOnlyFlags(_ context.Context) (bool, bool, error) {
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if err := m.reachableLocked(); err != nil {
		return false, false, err
	}
	if !m.s.readOnly {
		m.c.noteWritableEvidenceLocked(m.s.name)
	}
	return m.s.readOnly, m.s.superReadOnly, nil
}

// fenceFollowerLocked is the body of an operator fence write on a follower
// (kind EvFenceFollower or EvRotationRestore). Must hold c.mu.
func (m *simChecker) fenceFollowerLocked(kind EventKind) error {
	if !m.s.readOnly {
		m.c.violate("FollowerFenceOnWritable", fmt.Sprintf("%s on %s, which reads read_only=OFF", kind, m.s.name))
	}
	if m.s.keyRotating {
		m.c.violate("FenceWriteBehindRotation", fmt.Sprintf("%s on %s while a master key rotation runs there", kind, m.s.name))
	}
	m.s.superReadOnly = true
	m.s.readOnly = true
	return nil
}

// FenceReadOnlyFollower is mysql's: read both flags and the running
// rotations, then fence a read_only=ON, super_read_only=OFF server that
// runs no rotation.
func (m *simChecker) FenceReadOnlyFollower(ctx context.Context) (mysql.FollowerFenceResult, error) {
	m.c.mu.Lock()
	if err := m.reachableLocked(); err != nil {
		m.c.mu.Unlock()
		return mysql.FollowerFenceResult{}, err
	}
	res := mysql.FollowerFenceResult{ServerUUID: m.s.serverUUID, ReadOnly: m.s.readOnly, SuperReadOnly: m.s.superReadOnly}
	if !res.ReadOnly {
		m.c.noteWritableEvidenceLocked(m.s.name)
	}
	running := m.s.keyRotating
	m.c.mu.Unlock()
	if running {
		res.RotationRunning = true
		return res, nil
	}
	if !res.ReadOnly || res.SuperReadOnly {
		return res, nil
	}
	if err := m.mutate(ctx, EvFenceFollower, "", func() error { return m.fenceFollowerLocked(EvFenceFollower) }); err != nil {
		return res, err
	}
	res.Raised = true
	return res, nil
}

// RotateFollowerInnoDBMasterKey is mysql's operator rotation, in the
// model's steps: the read-only check (running rotation, proof, flags),
// then lift, yield, rotate, yield, restore, so a schedule can crash,
// retire or promote between them.
func (m *simChecker) RotateFollowerInnoDBMasterKey(ctx context.Context, baseline []string) (mysql.FollowerKeyRotationResult, error) {
	var res mysql.FollowerKeyRotationResult
	m.c.mu.Lock()
	if err := m.reachableLocked(); err != nil {
		m.c.mu.Unlock()
		return res, err
	}
	res.ServerUUID = m.s.serverUUID
	res.NewKeys = mysql.InnoDBMasterKeysNotIn(m.s.ownKeysLocked(), m.s.serverUUID, baseline)
	ro, sro, running := m.s.readOnly, m.s.superReadOnly, m.s.keyRotating
	if !ro {
		m.c.noteWritableEvidenceLocked(m.s.name)
	}
	m.c.mu.Unlock()

	if running {
		res.RotationRunning = true
		return res, nil
	}
	if len(res.NewKeys) > 0 {
		res.AlreadyRotated = true
		if !ro {
			return res, mysql.ErrFollowerWritable
		}
		if !sro {
			if err := m.mutate(ctx, EvFenceFollower, "rotation settled", func() error { return m.fenceFollowerLocked(EvFenceFollower) }); err != nil {
				return res, fmt.Errorf("%w: %w", mysql.ErrFenceNotRestored, err)
			}
			res.FenceRestored = true
		}
		res.Settled = true
		return res, nil
	}
	if !ro {
		return res, mysql.ErrFollowerWritable
	}

	if sro {
		if err := m.mutate(ctx, EvRotationLift, "", func() error {
			m.s.superReadOnly = false
			return nil
		}); err != nil {
			// The lift's outcome is unknown; the fence is owed.
			res.FenceLifted = true
			return res, fmt.Errorf("%w: %w", mysql.ErrFenceNotRestored, err)
		}
		res.FenceLifted = true
	}
	m.c.mu.Lock()
	yield := m.c.yield
	m.c.mu.Unlock()
	if yield != nil {
		yield(fmt.Sprintf("rotation.lifted:%s", m.s.name))
	}
	err := m.mutate(ctx, EvRotateKey, fmt.Sprintf("baseline=%d", len(baseline)), func() error {
		if m.s.superReadOnly {
			return &mysqldriver.MySQLError{Number: 1290, Message: "The MySQL server is running with the --super-read-only option"}
		}
		m.s.innodbKeys++
		m.s.keyRotating = true
		m.s.rotationsStored++
		return nil
	})
	var myErr *mysqldriver.MySQLError
	switch {
	case errors.As(err, &myErr) && myErr.Number == 1290:
		return res, errors.Join(fmt.Errorf("%w: %w", mysql.ErrFenceRaisedDuringRotation, err), m.restoreAfterRotation(ctx, &res))
	case errors.Is(err, errAmbiguous):
		// It may be running: the fence is owed until it is not.
		res.RotationRunning = true
		return res, fmt.Errorf("%w: %w", mysql.ErrFenceNotRestored, err)
	case err != nil:
		return res, errors.Join(err, m.restoreAfterRotation(ctx, &res))
	}
	if yield != nil {
		yield(fmt.Sprintf("rotation.running:%s", m.s.name))
	}
	if ctx.Err() != nil {
		// The client gave up; the server keeps rotating (Tick ends it).
		res.RotationRunning = true
		return res, fmt.Errorf("%w: the rotation outlived its client: %w", mysql.ErrFenceNotRestored, ctx.Err())
	}
	m.c.mu.Lock()
	m.s.keyRotating = false
	res.NewKeys = mysql.InnoDBMasterKeysNotIn(m.s.ownKeysLocked(), m.s.serverUUID, baseline)
	m.c.mu.Unlock()
	res.Rotated = len(res.NewKeys) > 0
	return res, m.restoreAfterRotation(ctx, &res)
}

// restoreAfterRotation is the rotation's fence restore.
func (m *simChecker) restoreAfterRotation(ctx context.Context, res *mysql.FollowerKeyRotationResult) error {
	if err := m.mutate(context.WithoutCancel(ctx), EvRotationRestore, "", func() error { return m.fenceFollowerLocked(EvRotationRestore) }); err != nil {
		return fmt.Errorf("%w: %w", mysql.ErrFenceNotRestored, err)
	}
	res.FenceRestored = true
	return nil
}

// UnfenceFollower lowers a read-only follower's super_read_only by hand
// (OpUnfenceFollower). A writable site is left alone.
func (c *Cluster) UnfenceFollower(site string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[site]
	if s.crashed || !s.readOnly || !s.superReadOnly {
		return
	}
	s.superReadOnly = false
	c.event(site, EvUnfenceByHand, "", "")
}

// endRotationsLocked ends the rotations servers still run after their
// client gave up. Must hold c.mu (Tick).
func (c *Cluster) endRotationsLocked() {
	for _, s := range c.sites {
		if !s.crashed && s.keyRotating && c.poll < s.rotationHeldUntil {
			// OpSidecarRotation's rotation runs on (sidecar_rotation.go).
			continue
		}
		s.keyRotating = false
		s.rotationHeldUntil = 0
	}
}

// --- the harness side ---------------------------------------------------

// followerKeyDriver publishes a trial's rotation request to whichever
// manager runs, and checks the follower key invariants.
type followerKeyDriver struct {
	// site is the rotation's target ("" for none), from the poll of its
	// op; baseline the site's keys then; done once the manager settled it
	// or the faults healed.
	site     string
	baseline []string
	stored   int
	done     bool
	settled  bool
	// unfenced counts, per site, the consecutive polls the manager
	// counted it due for the fence audit.
	unfenced map[string]int
}

// applyFollowerKeyOp applies a follower key op.
func (r *trialRunner) applyFollowerKeyOp(op Op) {
	switch op.Kind {
	case OpRotateKeyring:
		if r.fk.site != "" {
			return
		}
		r.cluster.mu.Lock()
		s := r.cluster.byName[op.Site]
		r.fk.site = op.Site
		r.fk.baseline = s.ownKeysLocked()
		r.fk.stored = s.rotationsStored
		r.cluster.event(op.Site, EvRotateRequest, fmt.Sprintf("baseline=%d", len(r.fk.baseline)), "")
		r.cluster.mu.Unlock()
	case OpUnfenceFollower:
		r.cluster.UnfenceFollower(op.Site)
	}
}

// publishFollowerKeys hands the rotation request, and the promotion block
// a rotation holds, to the current manager, as the encryption reconciler
// does on every pass. A settled rotation is withdrawn; so is one still
// pending when the faults heal (an administrator's cancellation), so that
// the end state is judged on a cluster without a promotion block.
func (r *trialRunner) publishFollowerKeys(p int) {
	if r.tm == nil || r.fk.site == "" {
		return
	}
	if !r.fk.done && (r.fk.settled || p >= r.trial.HealAt) {
		r.fk.done = true
		r.cluster.mu.Lock()
		r.cluster.event(r.fk.site, EvRotateWithdraw, fmt.Sprintf("settled=%v", r.fk.settled), "")
		r.cluster.mu.Unlock()
	}
	if r.fk.done {
		r.tm.SetFollowerKeyRequestsForSim()
		r.tm.SetKeyringRotationBlocked(nil)
		return
	}
	r.tm.SetKeyringRotationBlocked([]string{r.fk.site})
	r.tm.SetFollowerKeyRequestsForSim(controller.FollowerKeyRequestForSim(r.fk.site, true, r.fk.baseline))
}

// checkFollowerKeys runs the per-poll follower key invariants after the
// operator's poll.
func (r *trialRunner) checkFollowerKeys(p int) {
	if r.tm == nil || r.cluster.OperatorDead() {
		return
	}
	if r.fk.site != "" && !r.fk.done && r.tm.FollowerKeyRotationSettledForSim(r.fk.site) {
		r.fk.settled = true
	}
	if r.fk.site != "" {
		r.cluster.mu.Lock()
		stored := r.cluster.byName[r.fk.site].rotationsStored - r.fk.stored
		r.cluster.mu.Unlock()
		if stored > 1 && !r.fk.repeatedReported() {
			r.violations = append(r.violations, Violation{
				Invariant: "FollowerRotationRepeated", Poll: p,
				Detail: fmt.Sprintf("one rotation request of %s stored %d keys", r.fk.site, stored),
			})
			r.fk.stored = -1 << 30
		}
	}
	due := r.tm.FollowerFenceAuditDueForSim()
	if r.fk.unfenced == nil {
		r.fk.unfenced = make(map[string]int)
	}
	for _, site := range r.trial.SiteNames {
		r.cluster.mu.Lock()
		rotating := r.cluster.byName[site].keyRotating
		r.cluster.mu.Unlock()
		if !slices.Contains(due, site) || rotating {
			// A follower that runs a rotation cannot be fenced until it
			// ends (FenceReadOnlyFollower defers, as the sidecar's fence
			// does); the count starts when it has.
			r.fk.unfenced[site] = 0
			continue
		}
		r.fk.unfenced[site]++
		if r.fk.unfenced[site] == 3 {
			r.violations = append(r.violations, Violation{
				Invariant: "FollowerLeftUnfenced", Poll: p,
				Detail: fmt.Sprintf("%s stayed read_only=ON, super_read_only=OFF for 3 polls with the follower-work window open", site),
			})
		}
	}
}

// repeatedReported reports whether FollowerRotationRepeated was raised.
func (d *followerKeyDriver) repeatedReported() bool { return d.stored < 0 }
