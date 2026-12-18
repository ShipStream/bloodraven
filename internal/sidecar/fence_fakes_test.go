package sidecar

import (
	"context"

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// funcFenceSession is internalmysql.FenceSession over a test fake's
// closures, so every fake's FenceSuperReadOnly runs the production
// decisions (internalmysql.RunFence): what is read, whether a write is
// sent, and how its outcome is typed.
type funcFenceSession struct {
	read    func(ctx context.Context) (internalmysql.FenceState, error)
	raise   func(ctx context.Context) error
	readSRO func(ctx context.Context) (bool, error)
}

func (s funcFenceSession) ReadFenceState(ctx context.Context) (internalmysql.FenceState, error) {
	return s.read(ctx)
}
func (s funcFenceSession) RaiseSuperReadOnly(ctx context.Context) error { return s.raise(ctx) }
func (s funcFenceSession) ReadSuperReadOnly(ctx context.Context) (bool, error) {
	return s.readSRO(ctx)
}
func (s funcFenceSession) Discard() {}

// fenceVia runs the fence on a fake: read is its probe (flags and
// rotations), raise its write, readSRO its super_read_only read.
func fenceVia(ctx context.Context, mode internalmysql.FenceMode,
	read func(context.Context) (internalmysql.FenceState, error),
	raise func(context.Context) error,
	readSRO func(context.Context) (bool, error),
) (internalmysql.FenceOutcome, error) {
	return internalmysql.RunFence(ctx, funcFenceSession{read: read, raise: raise, readSRO: readSRO}, mode)
}

// flagsReader is a fake's probe from its read_only and super_read_only
// reads, with no rotation running.
func flagsReader(ro, sro func(context.Context) (bool, error)) func(context.Context) (internalmysql.FenceState, error) {
	return func(ctx context.Context) (internalmysql.FenceState, error) {
		r, err := ro(ctx)
		if err != nil {
			return internalmysql.FenceState{}, err
		}
		s, err := sro(ctx)
		if err != nil {
			return internalmysql.FenceState{}, err
		}
		return internalmysql.FenceState{ReadOnly: r, SuperReadOnly: s}, nil
	}
}

// The fakes' FenceSuperReadOnly: each runs RunFence over its own reads
// and its raw write (rawSet, the shape of the SetSuperReadOnly they had
// before the fence was typed).

func (m *daemonFakeMySQL) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	return fenceVia(ctx, mode, flagsReader(m.IsReadOnly, m.IsSuperReadOnly), m.rawSet, m.IsSuperReadOnly)
}

func (h hangingMysql) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	return fenceVia(ctx, mode, flagsReader(h.IsReadOnly, h.IsSuperReadOnly), h.rawSet, h.IsSuperReadOnly)
}

func (m *fenceCounter) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	return fenceVia(ctx, mode, flagsReader(m.IsReadOnly, m.IsSuperReadOnly), m.rawSet, m.IsSuperReadOnly)
}

// netMysqlState is netMysql's probe: its flags and listed rotations.
func netMysqlState(m *netMysql, sro func(context.Context) (bool, error)) func(context.Context) (internalmysql.FenceState, error) {
	return func(ctx context.Context) (internalmysql.FenceState, error) {
		ro, err := m.IsReadOnly(ctx)
		if err != nil {
			return internalmysql.FenceState{}, err
		}
		s, err := sro(ctx)
		if err != nil {
			return internalmysql.FenceState{}, err
		}
		return internalmysql.FenceState{ReadOnly: ro, SuperReadOnly: s, Rotations: m.rotations, RotationsErr: m.rotationsErr}, nil
	}
}

func (m *netMysql) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	return fenceVia(ctx, mode, netMysqlState(m, m.IsSuperReadOnly), m.rawSet, m.IsSuperReadOnly)
}

// hookMysql's own, so its write and super_read_only read run its hooks.
func (m *hookMysql) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	return fenceVia(ctx, mode, netMysqlState(m.netMysql, m.IsSuperReadOnly), m.rawSet, m.IsSuperReadOnly)
}

func (f *fakeMysqlForKeyring) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	sro := func(context.Context) (bool, error) { return false, nil }
	return fenceVia(ctx, mode, flagsReader(f.IsReadOnly, sro), f.rawSet, sro)
}

func (m *mockMysqlQuerier) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	sro := func(context.Context) (bool, error) { return m.superReadOnly, nil }
	return fenceVia(ctx, mode, flagsReader(m.IsReadOnly, sro), m.rawSet, sro)
}
