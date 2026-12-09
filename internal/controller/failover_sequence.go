package controller

import (
	"sync"

	"github.com/shipstream/bloodraven/api/v1beta1"
)

// FailoverSequencer numbers one failover group's failover records in one
// operator process. The runner gives every topology manager of the group
// (a replacement and the retiring managers it replaces) the same one, so
// two promotions of one process never share a number, whichever manager
// recorded them, and a number a retired manager gave is never given again.
// It starts above every number the group's durable copies hold (restore
// observes FailoverSequenceFloor) and rises with every number observed
// since (a carried record, a stored record another process numbered).
type FailoverSequencer struct {
	mu   sync.Mutex
	high int64
}

// NewFailoverSequencer returns a sequencer that has seen no number.
func NewFailoverSequencer() *FailoverSequencer {
	return &FailoverSequencer{}
}

// observe raises the highest number seen to n; an invalid n changes
// nothing.
func (s *FailoverSequencer) observe(n int64) {
	if !validFailoverSequence(n) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.high = max(s.high, n)
}

// next returns the next number, or 0 when the highest seen is already
// v1beta1.MaxFailoverSequence: the record is then left unnumbered rather
// than given a number the API refuses or one already given.
func (s *FailoverSequencer) next() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.high >= v1beta1.MaxFailoverSequence {
		return 0
	}
	s.high++
	return s.high
}

// highest is the highest number given or observed.
func (s *FailoverSequencer) highest() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.high
}
