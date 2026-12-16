package dst

import (
	"context"
	"fmt"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// Pod identity (fence gate, plans/final.md §4.3).
//
// Every simulated server runs in a pod with a name, and @@hostname is that
// name, as in a StatefulSet-less Deployment pod whose hostname is the pod
// name. The name is the site's pod generation (siteData.pod): the same
// across a crash and its recovery (a container restart in the same pod),
// and the next one once the pod is replaced (OpTerminatePod, OpGhostPod,
// OpReplacePod). The sidecar of the pod names the same pod in its reports
// (sidecar.go: newSidecar), so the operator's SQL census and the sidecars'
// fence evidence name one pod the same way, as in production.
//
// The pooled simChecker implements mysql.IdentityProber, so the topology
// poll runs the SQL census; a pinned simSession reads the identity of the
// incarnation it pinned. The restore-guard harness's server
// (restoreSimSession) is not a pod of a failover group and stays
// unidentified.

// podHostname is the name of site s's current pod, which its MySQL reports
// as @@hostname. Callers hold c.mu.
func podHostname(s *siteData) string {
	return fmt.Sprintf("mysql-%s-%d", s.name, s.pod)
}

// PodName returns the name of the named site's current pod.
func (c *Cluster) PodName(site string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return podHostname(c.byName[site])
}

// nextPod gives site's next pod a new name (a pod replacement) and returns
// it. Callers hold c.mu.
func (c *Cluster) nextPodLocked(s *siteData) string {
	s.pod++
	return podHostname(s)
}

// NextPod gives the named site's next pod a new name and returns it.
func (c *Cluster) NextPod(site string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nextPodLocked(c.byName[site])
}

// ProbeIdentity reads read_only, super_read_only and @@hostname in one
// statement on a pooled connection: whichever pod the site runs now.
func (m *simChecker) ProbeIdentity(context.Context) (mysql.IdentityProbe, error) {
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if err := m.reachableLocked(); err != nil {
		return mysql.IdentityProbe{}, err
	}
	if !m.s.readOnly {
		m.c.noteWritableEvidenceLocked(m.s.name)
	}
	return mysql.IdentityProbe{
		ReadOnly:      m.s.readOnly,
		SuperReadOnly: m.s.superReadOnly,
		Hostname:      podHostname(m.s),
	}, nil
}

var _ mysql.IdentityProber = (*simChecker)(nil)

// ProbeIdentity reads the pinned server's identity. A pinned connection
// reaches the incarnation it pinned or nothing, so the pod it names is the
// pod the session's other statements reached.
func (s *simSession) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	if err := s.open(); err != nil {
		return mysql.IdentityProbe{}, err
	}
	p, err := s.m.ProbeIdentity(ctx)
	return p, s.note(err)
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
