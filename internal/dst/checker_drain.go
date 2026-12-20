package dst

import (
	"context"
	"fmt"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// The cohort drain (mysql.AppSessionDrainer) on the simulated pinned
// session. The model has no application sessions, so every drain's cohort
// is empty and its first pass completes, as the old empty kill pass did;
// what the model does keep is the pass's shape: it is a statement on the
// pinned incarnation (it fails once that server is gone), it consumes the
// crash countdown and it is recorded as EvKillConns, which the invariants
// attribute per actor, exactly like Checker.KillAppConnections. The server
// identity it reports moves with the incarnation, so a cohort taken on one
// incarnation ends as serverRestarted on the next, as on a real server.

var _ mysql.AppSessionDrainer = (*simSession)(nil)

// DrainAppSessions implements mysql.AppSessionDrainer.
func (s *simSession) DrainAppSessions(ctx context.Context, c *mysql.DrainCohort) (mysql.DrainPass, error) {
	if err := s.open(); err != nil {
		return mysql.DrainPass{}, err
	}
	id, err := s.m.drainIdentity()
	if err != nil {
		return mysql.DrainPass{}, s.note(err)
	}
	// The kill statement of the pass: reachability on the pinned
	// incarnation, the crash countdown and the event. It kills nothing
	// because the model has no application sessions.
	if _, err := s.m.KillAppConnections(ctx); err != nil {
		return mysql.DrainPass{}, s.note(err)
	}
	_, pass := c.ObserveDrainPass(id, nil)
	return pass, nil
}

// drainIdentity is the identity the pinned server reports: its
// server_uuid, and a hostname and boot time per incarnation.
func (m *simChecker) drainIdentity() (mysql.DrainIdentity, error) {
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if err := m.reachableLocked(); err != nil {
		return mysql.DrainIdentity{}, err
	}
	return mysql.DrainIdentity{
		ServerUUID: m.s.serverUUID,
		Hostname:   fmt.Sprintf("%s-%d", m.s.name, m.s.incarnation),
		// Incarnations are far apart in boot time.
		BootUnix: 1_000_000 + int64(m.s.incarnation)*1_000,
	}, nil
}
