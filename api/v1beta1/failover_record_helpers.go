package v1beta1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// MaxFailoverSequence is the highest failover record sequence the API
// accepts (status.lastFailover.sequence and every copy of it): 2^53-1, the
// largest integer every JSON reader holds exactly. A stored number above it
// is malformed, and an operator that reached it numbers no further record.
const MaxFailoverSequence int64 = 1<<53 - 1

// LastFailoverTime returns status.lastFailover.time, nil without a record.
func (s *MysqlFailoverGroupStatus) LastFailoverTime() *metav1.Time {
	if s.LastFailover == nil {
		return nil
	}
	return s.LastFailover.Time
}

// LastFailoverTarget returns status.lastFailover.target, "" without a
// record.
func (s *MysqlFailoverGroupStatus) LastFailoverTarget() string {
	if s.LastFailover == nil {
		return ""
	}
	return s.LastFailover.Target
}

// PromotionGtidExecuted returns status.lastFailover.promotionGtidExecuted,
// "" without a record.
func (s *MysqlFailoverGroupStatus) PromotionGtidExecuted() string {
	if s.LastFailover == nil {
		return ""
	}
	return s.LastFailover.PromotionGtidExecuted
}

// LastFailoverSequence returns status.lastFailover.sequence, 0 without a
// record or without a sequence.
func (s *MysqlFailoverGroupStatus) LastFailoverSequence() int64 {
	if s.LastFailover == nil {
		return 0
	}
	return s.LastFailover.Sequence
}

// SetLastFailoverSequence sets status.lastFailover.sequence; without a
// record it does nothing.
func (s *MysqlFailoverGroupStatus) SetLastFailoverSequence(seq int64) {
	if s.LastFailover != nil {
		s.LastFailover.Sequence = seq
	}
}

// SetLastFailover replaces status.lastFailover, without a sequence (see
// SetLastFailoverSequence). A record with no time, no target and no
// watermark is no record: it clears the field.
func (s *MysqlFailoverGroupStatus) SetLastFailover(t *metav1.Time, target, promotionGtidExecuted string) {
	if t == nil && target == "" && promotionGtidExecuted == "" {
		s.LastFailover = nil
		return
	}
	s.LastFailover = &FailoverRecord{
		FailoverRecordRef:     FailoverRecordRef{Time: t, Target: target},
		PromotionGtidExecuted: promotionGtidExecuted,
	}
}
