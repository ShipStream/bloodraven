package state

import (
	"sort"
	"strings"
	"testing"
)

func obs(name string, role SiteRole, s SiteState) SiteObservation {
	return SiteObservation{Name: name, Role: role, State: s}
}

func TestEvalCrossSite_TwoSite(t *testing.T) {
	pc := SiteRolePrimaryCandidate
	tests := []struct {
		name           string
		observations   []SiteObservation
		priorities     []string
		wantCandidates []string
		wantSplit      bool
		wantAlert      bool
		wantReason     string
	}{
		{
			name:         "normal primary/replica",
			observations: []SiteObservation{obs("iad", pc, StateWritable), obs("pdx", pc, StateReadOnly)},
			wantReason:   "Healthy",
		},
		{
			name:           "primary unreachable emits replica as candidate",
			observations:   []SiteObservation{obs("iad", pc, StateUnreachable), obs("pdx", pc, StateReadOnly)},
			wantCandidates: []string{"pdx"},
			wantReason:     "SiteUnhealthy",
		},
		{
			name:         "replica unreachable alerts only",
			observations: []SiteObservation{obs("iad", pc, StateWritable), obs("pdx", pc, StateUnreachable)},
			wantAlert:    true,
			wantReason:   "SiteUnhealthy",
		},
		{
			name:         "split brain flagged",
			observations: []SiteObservation{obs("iad", pc, StateWritable), obs("pdx", pc, StateWritable)},
			wantSplit:    true,
			wantAlert:    true,
			wantReason:   "SplitBrain",
		},
		{
			name:         "no primary both read only alerts only",
			observations: []SiteObservation{obs("iad", pc, StateReadOnly), obs("pdx", pc, StateReadOnly)},
			wantAlert:    true,
			wantReason:   "NoPrimary",
		},
		{
			name:         "total loss",
			observations: []SiteObservation{obs("iad", pc, StateUnreachable), obs("pdx", pc, StateUnreachable)},
			wantAlert:    true,
			wantReason:   "TotalLoss",
		},
		{
			name:         "all unknown candidates are not healthy",
			observations: []SiteObservation{obs("iad", pc, StateUnknown), obs("pdx", pc, StateUnknown)},
			wantReason:   "Initializing",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := EvalCrossSite(tt.observations, tt.priorities)
			if !equalStrings(a.PromotionCandidates, tt.wantCandidates) {
				t.Errorf("candidates: got %v, want %v", a.PromotionCandidates, tt.wantCandidates)
			}
			if a.SplitBrain != tt.wantSplit {
				t.Errorf("splitBrain: got %v, want %v", a.SplitBrain, tt.wantSplit)
			}
			if (a.Alert != "") != tt.wantAlert {
				t.Errorf("alert: got %q, wantAlert=%v", a.Alert, tt.wantAlert)
			}
			if a.Reason != tt.wantReason {
				t.Errorf("reason: got %q, want %q", a.Reason, tt.wantReason)
			}
		})
	}
}

func TestEvalCrossSite_ThreeSite(t *testing.T) {
	pc := SiteRolePrimaryCandidate
	dr := SiteRoleDROnly

	t.Run("healthy primary with two replicas", func(t *testing.T) {
		a := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateWritable),
			obs("pdx", pc, StateReadOnly),
			obs("lhr", dr, StateReadOnly),
		}, nil)
		if a.Reason != "Healthy" || len(a.PromotionCandidates) != 0 || a.Alert != "" {
			t.Fatalf("expected healthy, got %+v", a)
		}
	})

	t.Run("primary unreachable lists every primary-candidate replica (declared order)", func(t *testing.T) {
		a := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateUnreachable),
			obs("pdx", pc, StateReadOnly),
			obs("fra", pc, StateReadOnly),
			obs("lhr", dr, StateReadOnly),
		}, nil)
		if got := a.PromotionCandidates; !equalStrings(got, []string{"pdx", "fra"}) {
			t.Fatalf("expected candidates=[pdx fra], got %v", got)
		}
	})

	t.Run("primary unreachable with only dr-only reachable = no primary", func(t *testing.T) {
		a := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateUnreachable),
			obs("pdx", pc, StateUnreachable),
			obs("lhr", dr, StateReadOnly),
		}, nil)
		if len(a.PromotionCandidates) != 0 || a.Reason != "NoPrimary" {
			t.Fatalf("expected NoPrimary with no candidates, got %+v", a)
		}
	})

	t.Run("priority list orders candidates ahead of declared order", func(t *testing.T) {
		a := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateUnreachable),
			obs("pdx", pc, StateReadOnly),
			obs("fra", pc, StateReadOnly),
		}, []string{"fra", "pdx"})
		if !equalStrings(a.PromotionCandidates, []string{"fra", "pdx"}) {
			t.Fatalf("expected candidates=[fra pdx] per priority, got %v", a.PromotionCandidates)
		}
	})

	t.Run("three-way split brain flagged", func(t *testing.T) {
		a := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateWritable),
			obs("pdx", pc, StateWritable),
			obs("fra", pc, StateWritable),
		}, nil)
		if !a.SplitBrain || a.Reason != "SplitBrain" {
			t.Fatalf("expected SplitBrain, got %+v", a)
		}
		if !strings.Contains(a.Alert, "3") {
			t.Fatalf("alert should mention 3 writable sites: %q", a.Alert)
		}
	})

	t.Run("degraded alert names all unreachable sites", func(t *testing.T) {
		a := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateWritable),
			obs("pdx", pc, StateUnreachable),
			obs("fra", pc, StateUnreachable),
		}, nil)
		if a.Reason != "SiteUnhealthy" {
			t.Fatalf("expected Degraded, got %+v", a)
		}
		if !strings.Contains(a.Alert, "pdx") || !strings.Contains(a.Alert, "fra") {
			t.Fatalf("alert should list every unreachable site: %q", a.Alert)
		}
	})
}

func TestEvalCrossSite_ReadOnlyReaderIsolation(t *testing.T) {
	pc := SiteRolePrimaryCandidate
	reader := SiteRoleReadOnly
	dr := SiteRoleDROnly

	tests := []struct {
		name       string
		obs        []SiteObservation
		wantReason string
		wantFence  []string
	}{
		{
			name: "reader outage does not degrade healthy core",
			obs: []SiteObservation{
				obs("iad", pc, StateWritable), obs("pdx", pc, StateReadOnly), obs("reader", reader, StateUnreachable),
			},
			wantReason: "Healthy",
		},
		{
			name: "writable reader is fenced but not split brain",
			obs: []SiteObservation{
				obs("iad", pc, StateWritable), obs("pdx", pc, StateReadOnly), obs("reader", reader, StateWritable),
			},
			wantReason: "SiteUnhealthy",
			wantFence:  []string{"reader"},
		},
		{
			name: "writable dr-only degrades healthy candidate topology",
			obs: []SiteObservation{
				obs("iad", pc, StateWritable), obs("pdx", pc, StateReadOnly), obs("dr", dr, StateWritable),
			},
			wantReason: "SiteUnhealthy",
			wantFence:  []string{"dr"},
		},
		{
			name: "sole writable reader is fenced before no-primary handling",
			obs: []SiteObservation{
				obs("iad", pc, StateReadOnly), obs("pdx", pc, StateReadOnly), obs("reader", reader, StateWritable),
			},
			wantReason: "SiteUnhealthy",
			wantFence:  []string{"reader"},
		},
		{
			name: "writable dr only is fenced before no-primary handling",
			obs: []SiteObservation{
				obs("iad", pc, StateReadOnly), obs("pdx", pc, StateReadOnly), obs("dr", dr, StateWritable),
			},
			wantReason: "SiteUnhealthy",
			wantFence:  []string{"dr"},
		},
		{
			name: "writable reader blocks promotion until fence is confirmed",
			obs: []SiteObservation{
				obs("iad", pc, StateUnreachable), obs("pdx", pc, StateReadOnly), obs("reader", reader, StateWritable),
			},
			wantReason: "SiteUnhealthy",
			wantFence:  []string{"reader"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := EvalCrossSite(tt.obs, nil)
			if got.Reason != tt.wantReason || !equalStrings(got.FenceSites, tt.wantFence) {
				t.Fatalf("EvalCrossSite() = %+v, want reason=%s fence=%v", got, tt.wantReason, tt.wantFence)
			}
			if got.SplitBrain {
				t.Fatal("non-promotable writable site must not create split brain")
			}
			if len(got.FenceSites) > 0 && len(got.PromotionCandidates) > 0 {
				t.Fatalf("fencing and promotion must not be emitted together: %+v", got)
			}
		})
	}
}

func pendingObs(name string) SiteObservation {
	return SiteObservation{Name: name, Role: SiteRolePrimaryCandidate, State: StateUnknown, PendingWritable: true}
}

// Unknown is the state every site starts in after an operator start, until
// the debounce classifies it (issue #216).
func TestEvalCrossSite_Unclassified(t *testing.T) {
	pc := SiteRolePrimaryCandidate
	dr := SiteRoleDROnly
	reader := SiteRoleReadOnly
	tests := []struct {
		name           string
		obs            []SiteObservation
		wantReason     string
		wantAlert      string // substring; "" means no alert
		wantCandidates []string
		wantFence      []string
	}{
		{
			name:       "first poll: writable primary awaiting confirmation, read-only standby",
			obs:        []SiteObservation{pendingObs("iad"), obs("pdx", pc, StateReadOnly)},
			wantReason: "Initializing",
		},
		{
			name:       "candidate whose probes have only failed so far",
			obs:        []SiteObservation{obs("iad", pc, StateUnknown), obs("pdx", pc, StateReadOnly)},
			wantReason: "Initializing",
		},
		{
			name:       "genuine all read-only is still NoPrimary",
			obs:        []SiteObservation{obs("iad", pc, StateReadOnly), obs("pdx", pc, StateReadOnly), obs("reader", reader, StateUnknown)},
			wantReason: "NoPrimary",
			wantAlert:  "NO PRIMARY: both sites are read-only",
		},
		{
			name:       "PendingWritable is ignored once a site is classified",
			obs:        []SiteObservation{{Name: "iad", Role: pc, State: StateReadOnly, PendingWritable: true}, obs("pdx", pc, StateReadOnly)},
			wantReason: "NoPrimary",
			wantAlert:  "NO PRIMARY",
		},
		{
			name:       "an unclassified dr-only site cannot be the primary",
			obs:        []SiteObservation{obs("iad", pc, StateReadOnly), obs("pdx", pc, StateReadOnly), obs("lhr", dr, StateUnknown)},
			wantReason: "NoPrimary",
			wantAlert:  "NO PRIMARY",
		},
		{
			name:       "no site is promoted over a writable answer",
			obs:        []SiteObservation{pendingObs("iad"), obs("pdx", pc, StateUnreachable), obs("fra", pc, StateReadOnly)},
			wantReason: "Initializing",
		},
		{
			name:           "an unclassified site that never answered does not delay failover",
			obs:            []SiteObservation{obs("iad", pc, StateUnreachable), obs("pdx", pc, StateReadOnly), obs("fra", pc, StateUnknown)},
			wantReason:     "SiteUnhealthy",
			wantCandidates: []string{"pdx"},
		},
		{
			name: "a site still unclassified after its probe budget no longer reads as Initializing",
			obs: []SiteObservation{
				{Name: "iad", Role: pc, State: StateUnknown, ClassificationOverdue: true},
				obs("pdx", pc, StateReadOnly),
			},
			wantReason: "NoPrimary",
			wantAlert:  "iad not classified",
		},
		{
			name: "an overdue writable answer still holds back promotion over it",
			obs: []SiteObservation{
				{Name: "iad", Role: pc, State: StateUnknown, PendingWritable: true, ClassificationOverdue: true},
				obs("pdx", pc, StateUnreachable), obs("fra", pc, StateReadOnly),
			},
			wantReason: "NoPrimary",
			wantAlert:  "iad not classified",
		},
		{
			name: "an overdue site does not hide another site still being classified",
			obs: []SiteObservation{
				{Name: "iad", Role: pc, State: StateUnknown, ClassificationOverdue: true},
				obs("pdx", pc, StateUnknown), obs("fra", pc, StateReadOnly),
			},
			wantReason: "Initializing",
		},
		{
			name:       "threshold-confirmed total loss is unaffected",
			obs:        []SiteObservation{obs("iad", pc, StateUnreachable), obs("pdx", pc, StateUnreachable)},
			wantReason: "TotalLoss",
			wantAlert:  "TOTAL LOSS",
		},
		{
			name:       "writable answer while the peer is confirmed unreachable",
			obs:        []SiteObservation{pendingObs("iad"), obs("pdx", pc, StateUnreachable)},
			wantReason: "Initializing",
		},
		{
			name:       "confirmed writable plus a writable answer is not hidden",
			obs:        []SiteObservation{obs("iad", pc, StateWritable), pendingObs("pdx")},
			wantReason: "SplitBrain",
			wantAlert:  "SPLIT BRAIN: 2 sites are writable (iad, pdx); pdx not yet confirmed",
		},
		{
			name:       "two writable answers before either is confirmed",
			obs:        []SiteObservation{pendingObs("iad"), pendingObs("pdx"), obs("fra", pc, StateReadOnly)},
			wantReason: "SplitBrain",
			wantAlert:  "SPLIT BRAIN: 2 sites are writable (iad, pdx); iad, pdx not yet confirmed",
		},
		{
			name:       "confirmed primary with a peer that never answered stays healthy",
			obs:        []SiteObservation{obs("iad", pc, StateWritable), obs("pdx", pc, StateUnknown)},
			wantReason: "Healthy",
		},
		{
			name:       "writable reader is still fenced first",
			obs:        []SiteObservation{pendingObs("iad"), obs("pdx", pc, StateReadOnly), obs("reader", reader, StateWritable)},
			wantReason: "SiteUnhealthy",
			wantAlert:  "requires fencing (reader)",
			wantFence:  []string{"reader"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := EvalCrossSite(tt.obs, nil)
			if got.Reason != tt.wantReason {
				t.Fatalf("reason = %q, want %q (%+v)", got.Reason, tt.wantReason, got)
			}
			if tt.wantAlert == "" && got.Alert != "" || !strings.Contains(got.Alert, tt.wantAlert) {
				t.Fatalf("alert = %q, want %q", got.Alert, tt.wantAlert)
			}
			if !equalStrings(got.PromotionCandidates, tt.wantCandidates) {
				t.Fatalf("candidates = %v, want %v", got.PromotionCandidates, tt.wantCandidates)
			}
			if !equalStrings(got.FenceSites, tt.wantFence) {
				t.Fatalf("fence = %v, want %v", got.FenceSites, tt.wantFence)
			}
			// Only confirmed states may drive split-brain fencing or resolution.
			if got.SplitBrain {
				t.Fatal("SplitBrain set without two confirmed writable sites")
			}
		})
	}
}

func TestRankPromotionCandidates(t *testing.T) {
	pc := SiteRolePrimaryCandidate
	dr := SiteRoleDROnly
	readOnly := []SiteObservation{
		obs("iad", pc, StateReadOnly),
		obs("pdx", pc, StateReadOnly),
		obs("fra", dr, StateReadOnly),
	}

	t.Run("no priority list preserves declared order", func(t *testing.T) {
		got := RankPromotionCandidates(readOnly, nil)
		if !equalStrings(got, []string{"iad", "pdx"}) {
			t.Fatalf("expected [iad pdx], got %v", got)
		}
	})

	t.Run("priority list reorders, dr-only filtered", func(t *testing.T) {
		got := RankPromotionCandidates(readOnly, []string{"pdx"})
		if !equalStrings(got, []string{"pdx", "iad"}) {
			t.Fatalf("expected [pdx iad], got %v", got)
		}
	})

	t.Run("priority list entries pointing at unknown or dr-only sites are ignored", func(t *testing.T) {
		got := RankPromotionCandidates(readOnly, []string{"ghost", "fra", "iad"})
		if !equalStrings(got, []string{"iad", "pdx"}) {
			t.Fatalf("expected [iad pdx], got %v", got)
		}
	})

	t.Run("promotion-blocked sites are omitted", func(t *testing.T) {
		blocked := []SiteObservation{
			obs("iad", pc, StateReadOnly),
			{Name: "pdx", Role: pc, State: StateReadOnly, PromotionBlocked: true},
		}
		got := RankPromotionCandidates(blocked, []string{"pdx", "iad"})
		if !equalStrings(got, []string{"iad"}) {
			t.Fatalf("expected [iad], got %v", got)
		}
	})
}

func TestEvalCrossSite_PromotionBlocked(t *testing.T) {
	pc := SiteRolePrimaryCandidate
	t.Run("some remain", func(t *testing.T) {
		got := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateUnreachable),
			{Name: "pdx", Role: pc, State: StateReadOnly, PromotionBlocked: true},
			obs("fra", pc, StateReadOnly),
		}, nil)
		if got.Reason != "SiteUnhealthy" {
			t.Fatalf("reason = %q, want Degraded", got.Reason)
		}
		if !equalStrings(got.PromotionCandidates, []string{"fra"}) {
			t.Fatalf("candidates = %v, want [fra]", got.PromotionCandidates)
		}
	})
	t.Run("none remain", func(t *testing.T) {
		got := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateUnreachable),
			{Name: "pdx", Role: pc, State: StateReadOnly, PromotionBlocked: true},
		}, nil)
		if got.Reason != "NoPrimary" {
			t.Fatalf("reason = %q, want NoPrimary", got.Reason)
		}
		if len(got.PromotionCandidates) != 0 {
			t.Fatalf("candidates = %v, want empty", got.PromotionCandidates)
		}
		if !strings.Contains(got.Alert, "UnsealReason=Rotation") || !strings.Contains(got.Alert, "pdx") {
			t.Fatalf("alert = %q, want rotation refusal naming pdx", got.Alert)
		}
	})
	t.Run("pending reclone", func(t *testing.T) {
		got := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateUnreachable),
			{Name: "pdx", Role: pc, State: StateReadOnly, PromotionBlocked: true, PromotionBlockedReason: PromotionBlockedPendingReclone},
		}, nil)
		if got.Reason != "NoPrimary" || len(got.PromotionCandidates) != 0 {
			t.Fatalf("got reason %q candidates %v, want NoPrimary with none", got.Reason, got.PromotionCandidates)
		}
		if !strings.Contains(got.Alert, "pending post-restore reclone") || !strings.Contains(got.Alert, "pdx") ||
			strings.Contains(got.Alert, "UnsealReason=Rotation") {
			t.Fatalf("alert = %q, want a pending-reclone refusal naming pdx", got.Alert)
		}
		// With no writable primary a planned failover (kubectl bloodraven
		// promote) cannot run; the alert must point to the remedies that can
		// without embedding a manual status-patch command.
		if strings.Contains(got.Alert, "kubectl bloodraven promote") ||
			strings.Contains(got.Alert, "--subresource=status") ||
			strings.Contains(got.Alert, "--subresource status") {
			t.Fatalf("alert = %q, must not embed a status-patch or promote command", got.Alert)
		}
		if !strings.Contains(got.Alert, "bring the primary back") ||
			!strings.Contains(got.Alert, "#break-glass-releasing-the-reclone-queue") {
			t.Fatalf("alert = %q, want the bring-back remedy and break-glass runbook anchor", got.Alert)
		}
	})
	t.Run("own transactions lost", func(t *testing.T) {
		got := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateUnreachable),
			{Name: "pdx", Role: pc, State: StateReadOnly, PromotionBlocked: true, PromotionBlockedReason: PromotionBlockedOwnTransactionsLost},
		}, nil)
		if got.Reason != "NoPrimary" || len(got.PromotionCandidates) != 0 {
			t.Fatalf("got reason %q candidates %v, want NoPrimary with none", got.Reason, got.PromotionCandidates)
		}
		if !strings.Contains(got.Alert, "refusing to promote pdx (lacks transactions it issued itself") ||
			strings.Contains(got.Alert, "UnsealReason=Rotation") || strings.Contains(got.Alert, "post-restore") {
			t.Fatalf("alert = %q, want the own-transactions-lost refusal naming pdx only", got.Alert)
		}
	})
	t.Run("a clean candidate is promoted past one that lost its own transactions", func(t *testing.T) {
		got := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateUnreachable),
			{Name: "pdx", Role: pc, State: StateReadOnly, PromotionBlocked: true, PromotionBlockedReason: PromotionBlockedOwnTransactionsLost},
			obs("fra", pc, StateReadOnly),
		}, []string{"pdx", "fra"})
		if !equalStrings(got.PromotionCandidates, []string{"fra"}) {
			t.Fatalf("candidates = %v, want [fra]", got.PromotionCandidates)
		}
	})
	t.Run("both reasons", func(t *testing.T) {
		got := EvalCrossSite([]SiteObservation{
			obs("iad", pc, StateUnreachable),
			{Name: "pdx", Role: pc, State: StateReadOnly, PromotionBlocked: true},
			{Name: "fra", Role: pc, State: StateReadOnly, PromotionBlocked: true, PromotionBlockedReason: PromotionBlockedPendingReclone},
		}, nil)
		want := "NO PRIMARY: refusing to promote pdx (UnsealReason=Rotation)"
		if !strings.HasPrefix(got.Alert, want) || !strings.Contains(got.Alert, "refusing to promote fra (pending post-restore reclone") {
			t.Fatalf("alert = %q, want both refusals", got.Alert)
		}
	})
}

func TestResolveSplitBrain(t *testing.T) {
	pc := SiteRolePrimaryCandidate
	dr := SiteRoleDROnly
	writable := []SiteObservation{
		obs("iad", pc, StateWritable),
		obs("pdx", pc, StateWritable),
		obs("fra", dr, StateWritable),
	}

	t.Run("priority list picks winner", func(t *testing.T) {
		winner, losers := ResolveSplitBrain(writable, []string{"pdx", "iad"})
		if winner != "pdx" {
			t.Fatalf("expected winner pdx, got %q", winner)
		}
		sort.Strings(losers)
		if strings.Join(losers, ",") != "fra,iad" {
			t.Fatalf("expected losers fra,iad, got %v", losers)
		}
	})

	t.Run("no priority list yields no winner (manual resolution)", func(t *testing.T) {
		winner, losers := ResolveSplitBrain(writable, nil)
		if winner != "" || len(losers) != 0 {
			t.Fatalf("expected no winner without priorities, got winner=%q losers=%v", winner, losers)
		}
	})

	t.Run("priority list referencing only unknown sites yields no winner", func(t *testing.T) {
		winner, losers := ResolveSplitBrain(writable, []string{"ghost"})
		if winner != "" || len(losers) != 0 {
			t.Fatalf("expected no winner when list has no match, got winner=%q losers=%v", winner, losers)
		}
	})

	t.Run("only dr-only writable yields no winner", func(t *testing.T) {
		drOnly := []SiteObservation{obs("fra", dr, StateWritable)}
		winner, losers := ResolveSplitBrain(drOnly, nil)
		if winner != "" || len(losers) != 0 {
			t.Fatalf("expected no winner, got winner=%q losers=%v", winner, losers)
		}
	})
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
