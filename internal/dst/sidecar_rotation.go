package dst

import (
	"context"
	"fmt"
	"math/rand/v2"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// The sidecar's fence and a running InnoDB master key rotation.
//
// SET GLOBAL super_read_only = ON waits for the global read lock behind a
// running ALTER INSTANCE ROTATE INNODB MASTER KEY, and every statement that
// needs the lock then queues behind the waiting SET, the replica's applier
// included. The sidecar therefore fences through mysql.RunFence: a
// read-only server that runs a rotation is left alone (it cannot take
// writes), and a writable one is fenced with a lock_wait_timeout short
// enough that the SET gives up instead of queueing, after which the watchdog
// restarts mysqld. The model runs production's decision over its own server
// (simFenceSession) and holds a rotation across polls (OpSidecarRotation),
// so the watchdog's tick, the deferred safety net and the operator's audit
// all meet a rotation that outlives a poll.

// simRotationSession is the PROCESSLIST id the model reports for a
// rotation it runs.
const simRotationSession uint64 = 7001

// EvSidecarFenceDeferred is a sidecar fence the decision deferred, or a
// write it sent that gave up at lock_wait_timeout, behind a rotation.
const EvSidecarFenceDeferred EventKind = "sidecarFenceBehindRotation"

// simFenceSession is mysql.FenceSession over one site of the model.
type simFenceSession struct{ f *simFencer }

var _ mysql.FenceSession = simFenceSession{}

func (s simFenceSession) ReadFenceState(_ context.Context) (mysql.FenceState, error) {
	c := s.f.c
	c.mu.Lock()
	defer c.mu.Unlock()
	site := c.byName[s.f.site]
	if site.crashed {
		return mysql.FenceState{}, errSidecarSiteDown
	}
	st := mysql.FenceState{ServerUUID: site.serverUUID, ReadOnly: site.readOnly, SuperReadOnly: site.superReadOnly}
	if site.keyRotating {
		st.Rotations = []uint64{simRotationSession}
	}
	return st, nil
}

// RaiseSuperReadOnly is the fence write. Behind a running rotation it
// waits lock_wait_timeout and fails with 1205, as MySQL does; one that
// reaches a read-only server while it rotates is the write the decision
// exists to withhold (FenceWriteBehindRotation): there it would have stalled
// the applier for the whole rotation.
func (s simFenceSession) RaiseSuperReadOnly(_ context.Context) error {
	c := s.f.c
	c.mu.Lock()
	defer c.mu.Unlock()
	site := c.byName[s.f.site]
	if site.crashed {
		c.eventBy(s.f.site, EvSidecarFence, "", "unreachable", ActorSidecar)
		return errSidecarSiteDown
	}
	if c.failMuts[s.f.site] > 0 {
		c.failMuts[s.f.site]--
		c.eventBy(s.f.site, EvSidecarFence, "", "failed", ActorSidecar)
		return errNotApplied
	}
	if site.keyRotating {
		if site.readOnly {
			c.violate("FenceWriteBehindRotation", fmt.Sprintf("sidecar fence write on %s, read_only=ON, while a master key rotation runs there", s.f.site))
		}
		c.eventBy(s.f.site, EvSidecarFenceDeferred, fmt.Sprintf("readOnly=%v", site.readOnly), "timedOut", ActorSidecar)
		return &mysqldriver.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"}
	}
	site.superReadOnly = true
	site.readOnly = true // super_read_only=ON implies read_only=ON
	if c.ambiguousMuts[s.f.site] > 0 {
		c.ambiguousMuts[s.f.site]--
		c.eventBy(s.f.site, EvSidecarFence, "", "ambiguous", ActorSidecar)
		return errAmbiguous
	}
	c.eventBy(s.f.site, EvSidecarFence, "", "", ActorSidecar)
	return nil
}

func (s simFenceSession) ReadSuperReadOnly(_ context.Context) (bool, error) {
	c := s.f.c
	c.mu.Lock()
	defer c.mu.Unlock()
	site := c.byName[s.f.site]
	if site.crashed {
		return false, errSidecarSiteDown
	}
	return site.superReadOnly, nil
}

// Discard drops the session: the model's write has no server-side waiter
// left behind to discard.
func (simFenceSession) Discard() {}

// --- OpSidecarRotation ----------------------------------------------------

const (
	// OpSidecarRotation starts a master key rotation on Site that runs N
	// polls (the server's ALTER INSTANCE, as an administrator or a slow
	// operator rotation runs it): a read-only site has super_read_only
	// lifted for it first, as every rotation of a follower does. K=1 also
	// cuts the site off from the operator for those polls, so its sidecar's
	// lease runs out while the rotation runs and the watchdog's required
	// fence meets it: deferred on a read-only site, bounded by
	// lock_wait_timeout and followed by a mysqld restart on a writable one.
	OpSidecarRotation OpKind = "sidecarRotation"
	// OpSidecarRotationHeal ends a K=1 OpSidecarRotation's partition.
	OpSidecarRotationHeal OpKind = "sidecarRotationHeal"

	// EvSidecarRotation records an OpSidecarRotation that started.
	EvSidecarRotation EventKind = "fault.sidecarRotation"
)

// isSidecarRotationOp reports whether op is one of the sidecar rotation
// ops.
func isSidecarRotationOp(op Op) bool {
	return op.Kind == OpSidecarRotation || op.Kind == OpSidecarRotationHeal
}

// sidecarRotationFaultStream salts the PRNG stream of the sidecar rotation
// ops.
const sidecarRotationFaultStream = 0x510e527fade682d1

// sidecarRotationFaults draws a trial's long rotations from a stream of
// their own, so the rest of every seed's schedule is unchanged: in one
// trial in five, one rotation inside the fault window, on the first site
// (usually the primary) half the time. One in two of them also cuts the
// site off from the operator past the sidecar's lease.
func sidecarRotationFaults(seed uint64, names []string, warmup, faultWindow, healAt, leasePolls int) []Op {
	rng := rand.New(rand.NewPCG(seed, sidecarRotationFaultStream))
	if rng.IntN(100) >= 20 {
		return nil
	}
	site := names[0]
	if rng.IntN(2) == 0 {
		site = names[rng.IntN(len(names))]
	}
	at := warmup + rng.IntN(faultWindow)
	if rng.IntN(2) == 0 {
		return []Op{{At: at, Kind: OpSidecarRotation, Site: site, N: 1 + rng.IntN(5)}}
	}
	n := leasePolls + 2 + rng.IntN(10)
	end := min(at+n, healAt)
	if end <= at {
		return []Op{{At: at, Kind: OpSidecarRotation, Site: site, N: 1 + rng.IntN(5)}}
	}
	return []Op{
		{At: at, Kind: OpSidecarRotation, Site: site, N: end - at, K: 1},
		{At: end, Kind: OpSidecarRotationHeal, Site: site},
	}
}

// StartHeldRotation starts a rotation on site that runs n polls
// (OpSidecarRotation). A crashed site, or one that already rotates, is left
// alone.
func (c *Cluster) StartHeldRotation(site string, n int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[site]
	if s.crashed || s.keyRotating {
		return false
	}
	lifted := false
	if s.readOnly && s.superReadOnly {
		s.superReadOnly = false
		lifted = true
	}
	s.innodbKeys++
	s.keyRotating = true
	s.rotationHeldUntil = c.poll + max(n, 1)
	c.event(site, EvSidecarRotation, fmt.Sprintf("polls=%d readOnly=%v lifted=%v", n, s.readOnly, lifted), "")
	return true
}

// applySidecarRotationOp applies a sidecar rotation op.
func (r *trialRunner) applySidecarRotationOp(op Op) {
	switch op.Kind {
	case OpSidecarRotation:
		if r.cluster.StartHeldRotation(op.Site, op.N) && op.K == 1 {
			r.cluster.mu.Lock()
			r.cluster.byName[op.Site].rotationCutOff = true
			r.cluster.mu.Unlock()
			r.cluster.SetOperatorLink(op.Site, true)
		}
	case OpSidecarRotationHeal:
		// Only the partition its own rotation made.
		r.cluster.mu.Lock()
		s := r.cluster.byName[op.Site]
		cut := s.rotationCutOff
		s.rotationCutOff = false
		r.cluster.mu.Unlock()
		if cut {
			r.cluster.SetOperatorLink(op.Site, false)
		}
	}
}
