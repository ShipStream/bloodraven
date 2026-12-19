package component

import (
	"context"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// sidecarFenceSession is mysql.FenceSession over a component test's fake
// mysqld, so the fakes' sidecar fences run production's decision
// (mysql.RunFence). The fakes run no master key rotation.
type sidecarFenceSession struct {
	readOnly      func(context.Context) (bool, error)
	superReadOnly func(context.Context) (bool, error)
	raise         func(context.Context) error
}

func (s sidecarFenceSession) ReadFenceState(ctx context.Context) (mysql.FenceState, error) {
	ro, err := s.readOnly(ctx)
	if err != nil {
		return mysql.FenceState{}, err
	}
	sro, err := s.superReadOnly(ctx)
	if err != nil {
		return mysql.FenceState{}, err
	}
	return mysql.FenceState{ReadOnly: ro, SuperReadOnly: sro}, nil
}

func (s sidecarFenceSession) RaiseSuperReadOnly(ctx context.Context) error { return s.raise(ctx) }

func (s sidecarFenceSession) ReadSuperReadOnly(ctx context.Context) (bool, error) {
	return s.superReadOnly(ctx)
}

func (sidecarFenceSession) Discard() {}
