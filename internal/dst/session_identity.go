package dst

import (
	"context"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// The simulated sessions' part of mysql.Session's identity and kill
// methods (fence gate, plans/final.md §4.3).
//
// The simulation does not model pod hostnames yet: a session cannot say
// which pod its server runs in, so ProbeIdentity reports
// mysql.ErrSessionUnsupported, and the operator falls back to its
// unidentified reads (CheckReadOnly, CheckSuperReadOnly) on the same
// pinned session, as it does for test fakes. The pinned session still
// guarantees one server incarnation. The simChecker does not implement
// mysql.IdentityProber either, so the topology poll keeps its
// CheckReadOnly probe and the SQL census stays off in the simulation.

// ProbeIdentity reports that the simulated server's pod is not known.
func (s *simSession) ProbeIdentity(context.Context) (mysql.IdentityProbe, error) {
	if err := s.open(); err != nil {
		return mysql.IdentityProbe{}, err
	}
	return mysql.IdentityProbe{}, mysql.ErrSessionUnsupported
}

// KillAppSessions ends the pinned server's application sessions, as
// KillAppConnections does on it.
func (s *simSession) KillAppSessions(ctx context.Context) (int, error) {
	if err := s.open(); err != nil {
		return 0, err
	}
	n, err := s.m.KillAppConnections(ctx)
	return n, s.note(err)
}

// ProbeIdentity reports that the restore harness's server is not
// identified.
func (s *restoreSimSession) ProbeIdentity(context.Context) (mysql.IdentityProbe, error) {
	return mysql.IdentityProbe{}, mysql.ErrSessionUnsupported
}

// KillAppSessions ends the server's application sessions.
func (s *restoreSimSession) KillAppSessions(ctx context.Context) (int, error) {
	return s.m.KillAppConnections(ctx)
}
