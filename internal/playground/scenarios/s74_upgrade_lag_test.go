package scenarios

import (
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	pglogs "github.com/shipstream/bloodraven/internal/playground/logs"
)

func TestS74SelectLagSites(t *testing.T) {
	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "playground"},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Sites: []v1beta1.SiteSpec{
				{Name: "iad", Role: v1beta1.SiteRolePrimaryCandidate},
				{Name: "pdx", Role: v1beta1.SiteRolePrimaryCandidate},
				{Name: "reader", Role: v1beta1.SiteRoleReadOnly},
			},
		},
		Status: v1beta1.MysqlFailoverGroupStatus{ActiveSite: "pdx"},
	}
	base := pacedGroupSample{
		Pods: map[string][]pacedPod{
			"iad":    {{UID: "uid-iad"}},
			"pdx":    {{UID: "uid-pdx"}},
			"reader": {{UID: "uid-reader"}},
		},
	}
	src, cand, srcUID, candUID, err := s74SelectLagSites(fg, base)
	if err != nil {
		t.Fatalf("s74SelectLagSites: %v", err)
	}
	if src != "pdx" || cand != "iad" || srcUID != "uid-pdx" || candUID != "uid-iad" {
		t.Fatalf("got (%s,%s,%s,%s), want (pdx,iad,uid-pdx,uid-iad)", src, cand, srcUID, candUID)
	}

	// Extra PrimaryCandidate must fail loudly rather than picking arbitrarily.
	fg.Spec.Sites = append(fg.Spec.Sites, v1beta1.SiteSpec{Name: "ord", Role: v1beta1.SiteRolePrimaryCandidate})
	if _, _, _, _, err := s74SelectLagSites(fg, base); err == nil {
		t.Fatal("expected error when group has two non-active PrimaryCandidate sites")
	}
}

func TestS74ParseHandoffLogsAndRingRetention(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	refusalLine := `{"time":"2026-12-14T01:01:00Z","level":"WARN","msg":"maintenance handoff refused; source not fenced","fg":"bloodraven-playground/playground","candidate":"pdx","error":"maintenance handoff: candidate pdx did not reach the source GTID set before fencing: timed out after 30s with 42 transactions missing (11111111-1111-1111-1111-111111111111:10-51)"}`
	lines := []pglogs.Match{
		// Before since: ignored.
		{Time: t0.Add(-5 * time.Second), Line: refusalLine},
		// Wrong group (paced-a): ignored.
		{Time: t0.Add(10 * time.Second), Line: `{"msg":"maintenance handoff refused; source not fenced","fg":"bloodraven-playground/paced-a","candidate":"pdx","error":"maintenance handoff: candidate pdx did not reach the source GTID set before fencing: timed out after 30s with 9 transactions missing (x)"}`},
		// Generic refusal (not catch-up timeout): ignored.
		{Time: t0.Add(15 * time.Second), Line: `{"msg":"maintenance handoff refused; source not fenced","fg":"bloodraven-playground/playground","candidate":"pdx","error":"maintenance handoff: probe source: i/o timeout"}`},
		// Valid pre-fence refusal + duplicate from reconnect.
		{Time: t0.Add(60 * time.Second), Line: refusalLine},
		{Time: t0.Add(60 * time.Second), Line: refusalLine},
		// Slog text format fenced + caught-up pair.
		{Time: t0.Add(90 * time.Second), Line: `level=INFO msg="maintenance handoff: fenced source" fg=bloodraven-playground/playground candidate=pdx sourceGtid=11111111-1111-1111-1111-111111111111:1-120`},
		{Time: t0.Add(100 * time.Second), Line: `level=INFO msg="maintenance handoff: candidate caught up to fenced source" fg=bloodraven-playground/playground candidate=pdx sourceGtid=11111111-1111-1111-1111-111111111111:1-120`},
	}

	refusals, fenced, caughtUp := s74ParseHandoffLogs(lines, "bloodraven-playground/playground", "pdx", t0)
	if len(refusals) != 1 || refusals[0].MissingTransactions != 42 {
		t.Fatalf("refusals = %+v, want 1 refusal with 42 missing tx", refusals)
	}
	if len(fenced) != 1 || fenced[0].SourceGtid != "11111111-1111-1111-1111-111111111111:1-120" {
		t.Fatalf("fenced = %+v, want 1 fenced event", fenced)
	}
	if len(caughtUp) != 1 || caughtUp[0].SourceGtid != "11111111-1111-1111-1111-111111111111:1-120" {
		t.Fatalf("caughtUp = %+v, want 1 caught-up event", caughtUp)
	}

	// Accumulator retains earlier matched events even after the ring drops them.
	acc := newS74HandoffLogAcc()
	acc.ingest(lines[:5], "bloodraven-playground/playground", "pdx", t0)
	acc.ingest(lines[5:], "bloodraven-playground/playground", "pdx", t0)
	if len(acc.refusals) != 1 || len(acc.fenced) != 1 || len(acc.caughtUp) != 1 {
		t.Fatalf("accumulator lost evicted events: refusals=%d fenced=%d caughtUp=%d",
			len(acc.refusals), len(acc.fenced), len(acc.caughtUp))
	}
}

func TestS74WriterSequenceWatermark(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	end := t0.Add(10 * time.Millisecond)
	w := &s74Writer{
		attempts: []s74Attempt{
			{Sequence: 1, Start: t0, End: &end, Outcome: "ack"},
			{Sequence: 2, Start: t0, End: &end, Outcome: "rejected"},
		},
	}
	if got := w.maxSeq(); got != 2 {
		t.Fatalf("maxSeq = %d, want 2", got)
	}
	// Earlier ACK (seq 1) must NOT satisfy watermark seq 2.
	if seq, ok := w.ackSeqAfter(2); ok {
		t.Fatalf("unexpected ACK seq %d after watermark 2", seq)
	}
	// New attempt seq 3 rejected still must not satisfy watermark 2.
	w.attempts = append(w.attempts, s74Attempt{Sequence: 3, Start: t0, End: &end, Outcome: "rejected"})
	if seq, ok := w.ackSeqAfter(2); ok {
		t.Fatalf("unexpected ACK seq %d after rejected seq 3", seq)
	}
	// New attempt seq 4 ACKed satisfies watermark 2.
	w.attempts = append(w.attempts, s74Attempt{Sequence: 4, Start: t0, End: &end, Outcome: "ack"})
	if seq, ok := w.ackSeqAfter(2); !ok || seq != 4 {
		t.Fatalf("ackSeqAfter(2) = (%d, %t), want (4, true)", seq, ok)
	}
}

func TestS74EvaluateCausalFenceAndVerify(t *testing.T) {
	const u = "11111111-1111-1111-1111-111111111111"
	sample, err := s74EvaluateCausalFence(
		u+":1-120",
		u+":1-100",
		u+":1-115",
		map[int]bool{1: true, 2: true, 3: true, 4: true},
		map[int]bool{1: true, 2: true},
	)
	if err != nil {
		t.Fatalf("s74EvaluateCausalFence: %v", err)
	}
	sample.UnchangedAfterCandidateEnd = true
	if sample.MissingTransactions != 20 || sample.ExtraTransactions != 0 || sample.ReceivedBacklogTx != 15 || sample.UnreceivedTx != 5 {
		t.Fatalf("unexpected tx counts: %+v", sample)
	}
	if !slices.Equal(sample.MissingRunIDs, []int{3, 4}) {
		t.Fatalf("missingRunIDs = %v, want [3 4]", sample.MissingRunIDs)
	}

	t0 := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	armedAt := t0
	persistedAt := t0.Add(20 * time.Second)
	refusalAt := t0.Add(50 * time.Second)
	releasedAt := t0.Add(52 * time.Second)
	fencedAt := t0.Add(65 * time.Second)
	caughtUpAt := t0.Add(75 * time.Second)

	validReport := func() s74LagReport {
		s := *sample
		s.BeforeSourceReadAt = fencedAt.Add(200 * time.Millisecond)
		s.MissingRunIDs = append([]int(nil), sample.MissingRunIDs...)
		r := s74LagReport{
			SourceSite:            "iad",
			CandidateSite:         "pdx",
			MutationAttempted:     true,
			ArmedAt:               &armedAt,
			PersistenceVerifiedAt: &persistedAt,
			PersistedDelaySeconds: s74LagHoldSeconds,
			PreFenceRefusals: []s74LagRefusal{{
				At:                  refusalAt,
				MissingTransactions: 25,
				SourceWritableAfter: true,
				SeqAtRefusal:        100,
				AckSeqAfterRefusal:  102,
				FreshAckAfter:       true,
			}},
			ReleasedAt:           &releasedAt,
			ReleasedDelaySeconds: s74LagReleaseSeconds,
			FencedLogEvents:      []s74HandoffLogEvent{{At: fencedAt, SourceGtid: u + ":1-120"}},
			CaughtUpLogEvents:    []s74HandoffLogEvent{{At: caughtUpAt, SourceGtid: u + ":1-120"}},
			CausalFenceSample:    &s,
			CausalFenceSamples:   []s74CausalFenceSample{s},
		}
		s74FinalizeLagReport(&r, []int{1, 2, 3}, "pdx", u+":1-120")
		return r
	}

	r := validReport()
	if err := s74VerifyLagHandoff(r); err != nil {
		t.Fatalf("valid report failed verification: %v", err)
	}
	if !slices.Equal(r.CausalFenceSample.WitnessAckIDs, []int{3}) {
		t.Fatalf("witnessAckIDs = %v, want [3]", r.CausalFenceSample.WitnessAckIDs)
	}
	if r.FencedToCaughtUpMs == nil || *r.FencedToCaughtUpMs != 10000 {
		t.Fatalf("fencedToCaughtUpMs = %v, want 10000", r.FencedToCaughtUpMs)
	}

	// Failure cases covering H2, H3, M3, and causal sample invariants.
	for name, mutate := range map[string]func(*s74LagReport){
		"early fence flag": func(r *s74LagReport) { r.EarlyFenceObserved = true },
		"early fence log before refusal": func(r *s74LagReport) {
			r.FencedLogEvents = append([]s74HandoffLogEvent{{At: refusalAt.Add(-5 * time.Second), SourceGtid: u + ":1-90"}}, r.FencedLogEvents...)
		},
		"delayed fence log between refusal and release": func(r *s74LagReport) {
			r.FencedLogsBeforeRelease = 0
			r.FencedLogEvents = append([]s74HandoffLogEvent{{At: refusalAt.Add(time.Second), SourceGtid: u + ":1-105"}}, r.FencedLogEvents...)
		},
		"fenced log before delay release": func(r *s74LagReport) {
			r.FencedLogsBeforeRelease = 1
		},
		"causal sample before delay release": func(r *s74LagReport) {
			r.CausalFenceSample.BeforeSourceReadAt = releasedAt.Add(-time.Second)
		},
		"no refusal": func(r *s74LagReport) { r.PreFenceRefusals = nil },
		"refusal without post-refusal ACK sequence": func(r *s74LagReport) {
			r.PreFenceRefusals[0].AckSeqAfterRefusal = r.PreFenceRefusals[0].SeqAtRefusal
		},
		"released before persistence verified": func(r *s74LagReport) {
			earlier := persistedAt.Add(-time.Second)
			r.ReleasedAt = &earlier
		},
		"zero lag": func(r *s74LagReport) {
			r.CausalFenceSample.MissingTransactions = 0
		},
		"no witness ACK": func(r *s74LagReport) {
			r.CausalFenceSample.WitnessAckIDs = nil
		},
		"extra candidate tx": func(r *s74LagReport) {
			r.CausalFenceSample.ExtraTransactions = 1
		},
		"missing caught-up log": func(r *s74LagReport) {
			r.MatchedCaughtUpLog = nil
		},
		"empty promotion watermark": func(r *s74LagReport) {
			r.PromotionGtidExecuted = ""
		},
		"empty promotion target": func(r *s74LagReport) {
			r.PromotionTarget = ""
		},
		"wrong promotion target": func(r *s74LagReport) {
			r.PromotionTarget = "iad"
		},
		"promotion watermark mismatch": func(r *s74LagReport) {
			r.PromotionGtidExecuted = u + ":1-100"
		},
	} {
		t.Run(name, func(t *testing.T) {
			bad := validReport()
			mutate(&bad)
			if err := s74VerifyLagHandoff(bad); err == nil {
				t.Fatalf("case %q unexpectedly passed verification", name)
			}
		})
	}

	// Rollback + retry: retaining samples per fence episode lets finalization
	// select the retry sample matching the completed promotion watermark, and
	// rejects combining attempt 1's sample with attempt 2's caught-up log even
	// when both attempts share the same frozen GTID set.
	t.Run("rollback then retry selects promoted attempt", func(t *testing.T) {
		r := validReport()
		attempt1 := *r.CausalFenceSample
		attempt1.FenceEpoch = 1
		attempt1.FencedSourceGtid = u + ":1-110"
		attempt1.BeforeSourceReadAt = fencedAt.Add(-10 * time.Second)
		attempt1.MissingRunIDs = []int{2}
		attempt2 := *r.CausalFenceSample
		attempt2.FenceEpoch = 2
		attempt2.FencedSourceGtid = u + ":1-120"
		attempt2.BeforeSourceReadAt = fencedAt.Add(200 * time.Millisecond)
		attempt2.MissingRunIDs = []int{3, 4}

		r.CausalFenceSamples = nil
		r.CausalFenceSample = nil
		if !s74RecordCausalSample(&r, attempt1) {
			t.Fatal("expected attempt1 to be stored")
		}
		if s74RecordCausalSample(&r, attempt1) {
			t.Fatal("expected duplicate positive sample for attempt1 to be skipped")
		}
		if !s74RecordCausalSample(&r, attempt2) {
			t.Fatal("expected retry attempt2 to be stored alongside attempt1")
		}
		s74FinalizeLagReport(&r, []int{1, 2, 3}, "pdx", u+":1-120")
		if err := s74VerifyLagHandoff(r); err != nil {
			t.Fatalf("retry report failed verification: %v", err)
		}
		if r.CausalFenceSample.FencedSourceGtid != u+":1-120" {
			t.Fatalf("selected sample GTID = %q, want %s:1-120", r.CausalFenceSample.FencedSourceGtid, u)
		}
	})

	for _, gap := range []time.Duration{20 * time.Second, time.Second} {
		t.Run("same-GTID retry rejects attempt 1 sample paired with attempt 2 catch-up/"+gap.String(), func(t *testing.T) {
			r := validReport()
			fence1At := fencedAt
			fence2At := fencedAt.Add(gap)
			catchUp2At := fence2At.Add(10 * time.Second)
			r.FencedLogEvents = []s74HandoffLogEvent{
				{At: fence1At, SourceGtid: u + ":1-120"},
				{At: fence2At, SourceGtid: u + ":1-120"},
			}
			r.CaughtUpLogEvents = []s74HandoffLogEvent{
				{At: catchUp2At, SourceGtid: u + ":1-120"},
			}
			attempt1 := *r.CausalFenceSample
			attempt1.FenceEpoch = 1
			attempt1.BeforeSourceReadAt = fence1At.Add(200 * time.Millisecond)
			r.CausalFenceSamples = []s74CausalFenceSample{attempt1}
			r.CausalFenceSample = &attempt1

			s74FinalizeLagReport(&r, []int{1, 2, 3}, "pdx", u+":1-120")
			if err := s74VerifyLagHandoff(r); err == nil {
				t.Fatalf("gap=%s: accepted causal sample from attempt 1 paired with catch-up from attempt 2", gap)
			}
		})
	}

	t.Run("missing catchup clears selection", func(t *testing.T) {
		r := validReport()
		if r.CausalFenceSample == nil {
			t.Fatal("expected validReport to have a selected sample")
		}
		r.CaughtUpLogEvents = nil
		s74FinalizeLagReport(&r, []int{1, 2, 3}, "pdx", u+":1-120")
		if r.CausalFenceSample != nil {
			t.Fatalf("expected CausalFenceSample to be cleared when catch-up log is missing, got %+v", r.CausalFenceSample)
		}
		if len(r.CausalFenceSamples) != 1 {
			t.Fatalf("expected CausalFenceSamples diagnostic slice to remain intact, got len=%d", len(r.CausalFenceSamples))
		}
		if err := s74VerifyLagHandoff(r); err == nil {
			t.Fatal("expected report with missing catch-up log to fail verification")
		}
	})
}

func TestS74CompareGTIDAndAmbiguousRunIDParity(t *testing.T) {
	const u1 = "11111111-1111-1111-1111-111111111111"
	const u2 = "22222222-2222-2222-2222-222222222222"

	// Exact equality across formatting/newline differences.
	miss, _, errant, _, err := s74CompareGTIDSets(u1+":1-10,\n"+u2+":1-5", u2+":1-5,"+u1+":1-10")
	if err != nil || miss != 0 || errant != 0 {
		t.Fatalf("equal sets: miss=%d errant=%d err=%v", miss, errant, err)
	}

	// Old primary holding errant GTIDs absent from new primary (the #202 signature).
	miss, _, errant, errantGtid, err := s74CompareGTIDSets(u1+":1-10,"+u2+":1-5", u1+":1-15,"+u2+":1-5")
	if err != nil || miss != 0 || errant != 5 || !strings.Contains(errantGtid, "11-15") {
		t.Fatalf("errant GTIDs: miss=%d errant=%d gtid=%q err=%v", miss, errant, errantGtid, err)
	}

	// Ambiguous write committed only on old primary must be caught by full run-ID parity.
	missingRun, extraRun := s74DiffRunIDs(
		map[int]bool{1: true, 2: true, 4: true},
		map[int]bool{1: true, 2: true, 3: true, 4: true},
	)
	if len(missingRun) != 0 || !slices.Equal(extraRun, []int{3}) {
		t.Fatalf("ambiguous divergence: missing=%v extra=%v, want [] [3]", missingRun, extraRun)
	}
}

func TestS74ValidateReplicaConvergence(t *testing.T) {
	good := s74SiteConvergence{
		Site:               "iad",
		ServerUUID:         "11111111-1111-1111-1111-111111111111",
		DelayMeasured:      true,
		ReplicaReadOnly:    true,
		ReplicaHasChannel:  true,
		SourceDelaySeconds: 0,
	}
	if err := s74ValidateReplicaConvergence(good); err != nil {
		t.Fatalf("valid replica failed: %v", err)
	}
	for name, mutate := range map[string]func(*s74SiteConvergence){
		"missing uuid":         func(s *s74SiteConvergence) { s.ServerUUID = "" },
		"delay not measured":   func(s *s74SiteConvergence) { s.DelayMeasured = false },
		"channel absent":       func(s *s74SiteConvergence) { s.ReplicaHasChannel = false },
		"replica not readonly": func(s *s74SiteConvergence) { s.ReplicaReadOnly = false },
		"nonzero delay":        func(s *s74SiteConvergence) { s.SourceDelaySeconds = 10 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := good
			mutate(&bad)
			if err := s74ValidateReplicaConvergence(bad); err == nil {
				t.Fatalf("case %q unexpectedly passed replica convergence validation", name)
			}
		})
	}
}

func TestS74CheckCRConvergence(t *testing.T) {
	baseFG := func() *v1beta1.MysqlFailoverGroup {
		return &v1beta1.MysqlFailoverGroup{
			Spec: v1beta1.MysqlFailoverGroupSpec{
				Sites: []v1beta1.SiteSpec{{Name: "iad"}, {Name: "pdx"}, {Name: "reader"}},
			},
			Status: v1beta1.MysqlFailoverGroupStatus{
				ActiveSite: "pdx",
				Sites: []v1beta1.SiteStatus{
					{Name: "iad", State: v1beta1.SiteStateReadOnly},
					{Name: "pdx", State: v1beta1.SiteStateWritable},
					{Name: "reader", State: v1beta1.SiteStateReadOnly},
				},
			},
		}
	}
	if err := s74CheckCRConvergence(baseFG(), "pdx"); err != nil {
		t.Fatalf("clean CR failed: %v", err)
	}

	divFG := baseFG()
	divFG.Status.Sites[0].DivergentGtid = "11111111-1111-1111-1111-111111111111:50-55"
	divCount := int64(6)
	divFG.Status.Sites[0].DivergentTransactionCount = &divCount
	if err := s74CheckCRConvergence(divFG, "pdx"); err == nil {
		t.Fatal("expected error for site with divergentGtid")
	}

	blockedFG := baseFG()
	blockedFG.Status.Sites[0].RecoveryState = v1beta1.RecoveryStateBlocked
	if err := s74CheckCRConvergence(blockedFG, "pdx"); err == nil {
		t.Fatal("expected error for RecoveryBlocked site")
	}

	degradedFG := baseFG()
	degradedFG.Status.Conditions = []metav1.Condition{{
		Type:   v1beta1.ConditionDegraded,
		Status: metav1.ConditionTrue,
		Reason: v1beta1.ReasonDivergentTransactions,
	}}
	if err := s74CheckCRConvergence(degradedFG, "pdx"); err == nil {
		t.Fatal("expected error for Degraded/DivergentTransactions condition")
	}
}

func TestS74ClassifyLagCleanup(t *testing.T) {
	const (
		candUUID = "22222222-2222-2222-2222-222222222222"
		wantSrc  = "mysql-playground-iad-internal.bloodraven-playground.svc.cluster.local"
	)
	if got := s74ClassifyLagCleanup(true, true, 45, true, true, true, candUUID, candUUID, wantSrc, wantSrc); got != s74LagCleanupReset {
		t.Fatalf("delay=45: got %v, want reset", got)
	}
	if got := s74ClassifyLagCleanup(true, true, 10, true, true, true, candUUID, candUUID, wantSrc, wantSrc); got != s74LagCleanupReset {
		t.Fatalf("delay=10: got %v, want reset", got)
	}
	if got := s74ClassifyLagCleanup(true, true, 0, false, true, true, candUUID, candUUID, wantSrc, wantSrc); got != s74LagCleanupReset {
		t.Fatalf("stopped SQL thread after STOP attempted: got %v, want reset", got)
	}
	if got := s74ClassifyLagCleanup(true, true, 0, false, true, false, candUUID, candUUID, wantSrc, wantSrc); got != s74LagCleanupSkip {
		t.Fatalf("stopped SQL thread when STOP was never attempted: got %v, want skip", got)
	}
	if got := s74ClassifyLagCleanup(true, true, 30, true, true, true, candUUID, candUUID, wantSrc, wantSrc); got != s74LagCleanupUnexpectedDelay {
		t.Fatalf("foreign delay=30: got %v, want unexpected-delay", got)
	}
	if got := s74ClassifyLagCleanup(true, true, 45, true, false, false, candUUID, candUUID, wantSrc, wantSrc); got != s74LagCleanupSkip {
		t.Fatalf("mutation not attempted: got %v, want skip", got)
	}
	if got := s74ClassifyLagCleanup(true, true, 0, true, true, true, candUUID, candUUID, wantSrc, wantSrc); got != s74LagCleanupSkip {
		t.Fatalf("healthy delay=0: got %v, want skip", got)
	}
	if got := s74ClassifyLagCleanup(false, false, 0, false, true, true, candUUID, candUUID, "", wantSrc); got != s74LagCleanupSkip {
		t.Fatalf("promoted primary: got %v, want skip", got)
	}
	if got := s74ClassifyLagCleanup(true, true, 45, true, true, true, "other-uuid", candUUID, wantSrc, wantSrc); got != s74LagCleanupSkip {
		t.Fatalf("changed server_uuid: got %v, want skip", got)
	}
	if got := s74ClassifyLagCleanup(true, true, 45, true, true, true, candUUID, candUUID, "mysql-playground-pdx-internal.bloodraven-playground.svc.cluster.local", wantSrc); got != s74LagCleanupSkip {
		t.Fatalf("changed source host: got %v, want skip", got)
	}
}
