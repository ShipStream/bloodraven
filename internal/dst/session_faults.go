package dst

import (
	"errors"
	"math/rand/v2"
)

// OpBreakPinnedSession breaks the connection of a pinned session to Site:
// the Nth statement sent on any pinned session to the site, counted from
// the op, finds its connection broken (errConnBroken) and the session is
// dead afterwards; the server is untouched and a new pin reaches it. In
// production a read cancelled at its timeout closes the connection, and a
// sidecar's fence eviction kills sessions it does not spare (#394, V2). The
// emergency catch-up must re-pin the fenced old primary and prove it is the
// same server, still fenced with the fenced set, rather than count it lost
// and promote without its transactions. The other pinned paths (the
// planned failover, the ordered update's handoff, the re-assert) end their
// step on it as on any transport failure (K079).
const OpBreakPinnedSession OpKind = "breakPinnedSession"

// EvPinBreak records that an armed OpBreakPinnedSession broke a statement's
// connection.
const EvPinBreak EventKind = "fault.pinBreak"

// errConnBroken is the driver's error for a connection that broke under a
// statement (go-sql-driver/mysql's ErrInvalidConn text).
var errConnBroken = errors.New("invalid connection (sim: the pinned session's connection broke)")

// ArmPinBreak arms OpBreakPinnedSession on site for its nth pinned-session
// statement from now (n < 1 counts as 1).
func (c *Cluster) ArmPinBreak(site string, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pinBreak == nil {
		c.pinBreak = make(map[string]int)
	}
	c.pinBreak[site] = max(n, 1)
}

// takePinBreak counts one pinned-session statement on site and reports
// whether it is the one an armed OpBreakPinnedSession breaks.
func (c *Cluster) takePinBreak(site string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.pinBreak[site]
	if !ok {
		return false
	}
	if n > 1 {
		c.pinBreak[site] = n - 1
		return false
	}
	delete(c.pinBreak, site)
	c.event(site, EvPinBreak, "", "")
	return true
}

// sessionFaultStream salts the PRNG stream of the session faults.
const sessionFaultStream = 0x3c6ef372fe94f82b

// sessionFaults draws a trial's pinned-session breaks from a stream of
// their own, so the rest of every seed's schedule is unchanged: in one
// trial in four, one OpBreakPinnedSession inside the fault window, on the
// first site (usually the primary, so usually the old primary of an
// emergency failover) three times in four, breaking its 1st to 10th pinned
// statement: the fence, its read-back, the eviction, or a catch-up read.
func sessionFaults(seed uint64, names []string, warmup, faultWindow int) []Op {
	rng := rand.New(rand.NewPCG(seed, sessionFaultStream))
	if rng.IntN(100) >= 25 {
		return nil
	}
	site := names[0]
	if rng.IntN(4) == 0 {
		site = names[rng.IntN(len(names))]
	}
	return []Op{{At: warmup + rng.IntN(faultWindow), Kind: OpBreakPinnedSession, Site: site, N: 1 + rng.IntN(10)}}
}

// isSessionFaultOp reports whether op is a session fault.
func isSessionFaultOp(op Op) bool { return op.Kind == OpBreakPinnedSession }
