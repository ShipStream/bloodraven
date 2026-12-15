package mysql

import (
	"context"
	"fmt"
	"strings"
)

// IdentityProbe is one read of a server's write fences and of the pod it
// runs in: @@global.read_only, @@global.super_read_only and @@hostname, in
// one statement, so the three describe the same server at the same moment.
//
// In Kubernetes @@hostname is the pod's name, truncated by the kubelet to
// 63 characters: a hostname of 63 characters or more may name another pod
// with the same prefix, and the operator does not take it as a pod's
// identity (the fence gate's census and ActivePod).
type IdentityProbe struct {
	ReadOnly      bool
	SuperReadOnly bool
	Hostname      string
}

// Writable reports whether the server takes writes from ordinary sessions.
func (p IdentityProbe) Writable() bool { return !p.ReadOnly }

// IdentityProber is the optional part of a Checker that reads an
// IdentityProbe on a pooled connection. A Checker without it (a test fake)
// tells the operator nothing about which pod answered.
type IdentityProber interface {
	ProbeIdentity(ctx context.Context) (IdentityProbe, error)
}

// AppSessionKiller is the optional part of a Checker that ends the
// application sessions of the server on one connection (KillAppSessions).
// A Checker without it falls back to KillAppConnections.
type AppSessionKiller interface {
	KillAppSessions(ctx context.Context) (int, error)
}

const identityProbeQuery = "SELECT @@global.read_only, @@global.super_read_only, @@hostname"

func probeIdentity(ctx context.Context, r sqlRunner) (IdentityProbe, error) {
	var ro, sro int
	var host string
	if err := r.QueryRowContext(ctx, identityProbeQuery).Scan(&ro, &sro, &host); err != nil {
		return IdentityProbe{}, fmt.Errorf("query read_only, super_read_only and hostname: %w", err)
	}
	return IdentityProbe{ReadOnly: ro == 1, SuperReadOnly: sro == 1, Hostname: strings.TrimSpace(host)}, nil
}

// ProbeIdentity reads the server's fences and hostname on a pooled
// connection: the topology poll's probe.
func (m *checker) ProbeIdentity(ctx context.Context) (IdentityProbe, error) {
	return probeIdentity(ctx, m.db)
}

// ProbeIdentity reads the fences and hostname of the server the session is
// pinned to.
func (s *connSession) ProbeIdentity(ctx context.Context) (IdentityProbe, error) {
	return probeIdentity(ctx, s.conn)
}

// ProbeIdentity sends the probe through the Checker when it implements
// IdentityProber, and otherwise returns ErrSessionUnsupported: the server
// is then not identified.
func (s checkerSession) ProbeIdentity(ctx context.Context) (IdentityProbe, error) {
	p, ok := s.c.(IdentityProber)
	if !ok {
		return IdentityProbe{}, ErrSessionUnsupported
	}
	return p.ProbeIdentity(ctx)
}
