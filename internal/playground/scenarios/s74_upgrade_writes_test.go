package scenarios

import (
	"slices"
	"testing"
	"time"
)

func TestS74WriteJournal(t *testing.T) {
	log := "BEGIN 1 1000\nEND 1 1010 ack \n" +
		"BEGIN 2 1510\nEND 2 5510 ambiguous lost connection\n" +
		"BEGIN 3 6010\nEND 3 6020 rejected read only\n" +
		"BEGIN 4 6520\nEND 4 6530 ack \nSTOP 4\n"
	attempts, stopped, err := s74ParseJournal(log)
	if err != nil || !stopped {
		t.Fatalf("parse completed journal: stopped=%t, %v", stopped, err)
	}
	if got := s74AckIDs(attempts); !slices.Equal(got, []int{1, 4}) {
		t.Fatalf("acknowledged IDs = %v, want [1 4]", got)
	}
	if attempts[1].Error != "lost connection" || attempts[2].Outcome != "rejected" {
		t.Fatalf("incorrect failure evidence: %+v", attempts)
	}
	if got := s74MaxAckGap(attempts); got != 5520*time.Millisecond {
		t.Fatalf("longest gap = %v, want 5520ms", got)
	}

	pending, stopped, err := s74ParseJournal("BEGIN 1 1000\n")
	if err != nil || stopped || len(pending) != 1 || pending[0].Outcome != "ambiguous" || pending[0].End != nil {
		t.Fatalf("unfinished attempt: %+v, stopped=%t, err=%v", pending, stopped, err)
	}
}

func TestS74RejectsIncompleteJournal(t *testing.T) {
	for name, log := range map[string]string{
		"truncated prefix":  "BEGIN 2 1000\n",
		"duplicate ID":      "BEGIN 1 1000\nEND 1 1010 ack \nBEGIN 1 1500\n",
		"mismatched end":    "BEGIN 1 1000\nEND 2 1010 ack \n",
		"missing result":    "BEGIN 1 1000\nSTOP 1\n",
		"wrong final count": "STOP 2\n",
		"sequence gap":      "BEGIN 1 1000\nEND 1 1010 ack \nBEGIN 3 2000\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := s74ParseJournal(log); err == nil {
				t.Fatal("accepted malformed journal")
			}
		})
	}
}

func TestS74WriteCoverage(t *testing.T) {
	at := func(ms int64) time.Time { return time.UnixMilli(ms) }
	upgrade, healthy := at(2000), at(5000)
	ackBefore, ambiguous, ackAfter := at(1500), at(3200), at(6010)
	before := s74Attempt{Start: at(1400), End: &ackBefore, Outcome: "ack"}
	during := s74Attempt{Start: at(3000), End: &ambiguous, Outcome: "ambiguous"}
	after := s74Attempt{Start: at(6000), End: &ackAfter, Outcome: "ack"}
	samples := []pacedSample{
		{Groups: map[string]pacedGroupSample{"playground": {ActiveSite: "iad", StatusObservedAt: at(3100)}}},
		{Groups: map[string]pacedGroupSample{"playground": {ActiveSite: "pdx", StatusObservedAt: at(3500)}}},
	}
	if h := s74HandoffWindow(samples, "playground", "iad", upgrade, healthy); h == nil || h.From != "iad" || h.To != "pdx" || !h.LastOld.Equal(at(3100)) || !h.FirstNew.Equal(at(3500)) {
		t.Fatalf("wrong handoff bracket: %+v", h)
	}
	for _, tt := range []struct {
		name     string
		attempts []s74Attempt
		samples  []pacedSample
		wantOK   bool
	}{
		{"spans handoff", []s74Attempt{before, during, after}, samples, true},
		{"no pre-upgrade ack", []s74Attempt{during, after}, samples, false},
		{"no post-upgrade ack", []s74Attempt{before, during}, samples, false},
		{"no attempt across handoff", []s74Attempt{before, after}, samples, false},
		{"no handoff sample", []s74Attempt{before, during, after}, samples[:1], false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := s74CheckWriteCoverage(tt.attempts, tt.samples, "playground", "iad", upgrade, healthy)
			if (err == nil) != tt.wantOK {
				t.Fatalf("coverage check = %v, want success %t", err, tt.wantOK)
			}
		})
	}
}

func TestS74MissingAcknowledgedIDs(t *testing.T) {
	// The second row might be an ambiguous commit. Its presence cannot
	// stand in for a missing ACK even if the total row count matches.
	seen := map[int]bool{1: true, 2: true, 4: true}
	if got := s74MissingIDs([]int{1, 3, 4}, seen); !slices.Equal(got, []int{3}) {
		t.Fatalf("missing IDs = %v, want [3]", got)
	}
	if got := s74MissingIDs([]int{1, 4}, seen); len(got) != 0 {
		t.Fatalf("missing IDs = %v, want none", got)
	}
}
