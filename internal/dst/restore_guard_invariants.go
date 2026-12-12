package dst

import (
	"fmt"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
)

func (s *restoreGuardSim) violate(step int, invariant, format string, args ...any) {
	s.violations = append(s.violations, Violation{
		Invariant: invariant,
		Poll:      step,
		Detail:    fmt.Sprintf(format, args...),
	})
}

// checkStep enforces all Proposal 21 damage-guard invariants after each step.
func (s *restoreGuardSim) checkStep(step int) {
	fg := s.getRawFG()

	// 1. If authorizedRelease just occurred, verify the release proof actually held.
	if s.authorizedRelease && s.releaseKind != "" {
		// Execution-stopped proof must hold at release time: no running loader
		// pods and no non-terminal loader Jobs.
		if s.hasRunningLoaderPod() {
			s.violate(step, "ReleaseWithoutExecutionStopped",
				"damage released (%s) while a restore loader pod is still non-terminal", s.releaseKind)
		}
		if s.hasNonTerminalLoaderJob() {
			s.violate(step, "ReleaseWithoutExecutionStopped",
				"damage released (%s) while a restore loader Job is still non-terminal", s.releaseKind)
		}
		// Only check once at the transition step.
		s.releaseKind = ""
	}

	// 2. While ground-truth primaryDamaged is true, EVERY damage guard must hold.
	if s.primaryDamaged {
		// 2a. Partial data cannot be served: primary pod MUST NOT carry role=primary.
		if s.primaryEverFenced {
			if pod := s.primaryPod(); pod != nil && pod.Labels[v1beta1.RoleLabel] == "primary" {
				s.violate(step, "NoPartialDataServed",
					"primary pod %s regained role=primary while damaged (status.restoreDamage=%+v)",
					pod.Name, fg.Status.RestoreDamage)
			}
		}

		// 2b. When the operator is alive and has stepped this tick, offline_mode
		// must be ON and event_scheduler must be OFF on the damaged primary.
		if !s.opDead && s.primaryEverFenced {
			pm := s.sites[s.primarySite]
			pm.mu.Lock()
			offline, sched := pm.offlineMode, pm.eventScheduler
			pm.mu.Unlock()
			if !offline || sched != "OFF" {
				s.violate(step, "OfflineFenceHeldWhileDamaged",
					"damaged primary %s fence lapsed while operator alive: offline_mode=%v event_scheduler=%q",
					s.primarySite, offline, sched)
			}
		}

		// 2c. Topology stays frozen and healthy peers are protected: no peer may
		// become writable (promoted) or be recloned from the damaged primary, and
		// while the reclone queue holds them (Armed/Held), peers' IO threads must
		// stay stopped. (When #233 settles Discarded because the primary's GTID
		// set never changed, Proposal 21 permits peers to replicate from the
		// fenced primary that accepts no writes.)
		peersHeld := fg.Status.RestoreReclones != nil &&
			(fg.Status.RestoreReclones.Phase == v1beta1.RestoreReclonesArmed ||
				fg.Status.RestoreReclones.Phase == v1beta1.RestoreReclonesHeld)
		for name, m := range s.sites {
			if name == s.primarySite {
				continue
			}
			m.mu.Lock()
			ro, ioRun, recloned := m.readOnly, m.ioRunning, m.recloneCalled
			m.mu.Unlock()
			if !ro {
				s.violate(step, "TopologyFrozenWhileDamaged",
					"peer %s became writable (promoted) while primary %s is damaged", name, s.primarySite)
			}
			if recloned {
				s.violate(step, "HealthyPeersProtectedWhileDamaged",
					"peer %s was recloned from damaged primary %s before authorized release", name, s.primarySite)
			}
			if s.peersEverStopped && peersHeld && ioRun {
				s.violate(step, "HealthyPeersProtectedWhileDamaged",
					"peer %s resumed replication IO thread while held and primary %s is damaged", name, s.primarySite)
			}
		}

		// 2d. Deployment leases must remain refused while damaged.
		if reason := controller.DeploymentUnstableReason(fg); reason == "" {
			s.violate(step, "LeasesRefusedWhileDamaged",
				"DeploymentUnstableReason returned empty while primary %s is damaged (annotations=%v status=%+v)",
				s.primarySite, fg.Annotations, fg.Status)
		}

		// 2e. Durable protection must survive status loss: either status.restoreDamage
		// or the durable RestoreDamageAnnotation must be present once write-ahead landed.
		if fg.Status.RestoreDamage == nil && fg.Annotations[v1beta1.RestoreDamageAnnotation] == "" {
			// Note: if an operator crashed right between writing status.restoreDamage
			// and writing RestoreDamageAnnotation, and status was subsequently wiped,
			// that is only possible if status was lost before the annotation landed.
			// Otherwise, the annotation must be present.
			if s.res.StatusLosses == 0 {
				s.violate(step, "DamageRecordNotClearedWithoutProof",
					"status.restoreDamage and durable marker both absent without authorized release")
			}
		}
	}
}

// checkEnd verifies post-heal liveness: after HealAt and an active authorized
// exit op (repair or accept), if the trial ever reached write-ahead, the
// authorized exit must have cleared the damage record and released the primary
// fences.
func (s *restoreGuardSim) checkEnd() {
	if !s.everWriteAhead {
		return
	}
	hasAuthorizedExit := false
	for _, op := range s.trial.RestoreGuard.ActiveOps() {
		if op.At >= s.trial.HealAt && (op.Kind == OpRestoreRepair || (op.Kind == OpRestoreAcceptDamaged && op.N == 0)) {
			hasAuthorizedExit = true
			break
		}
	}
	if !hasAuthorizedExit {
		return
	}
	fg := s.getRawFG()
	if s.primaryDamaged || fg.Status.RestoreDamage != nil {
		phase := ""
		if fg.Status.RestoreInPlace != nil {
			phase = string(fg.Status.RestoreInPlace.Phase)
		}
		s.violate(s.trial.Polls, "AuthorizedReleaseRestoresService",
			"damage record still present at end of trial after %s exit (phase=%q hasDamage=%v)",
			s.trial.RestoreGuard.ExitKind, phase, fg.Status.RestoreDamage != nil)
		return
	}
	pm := s.sites[s.primarySite]
	pm.mu.Lock()
	offline, sched := pm.offlineMode, pm.eventScheduler
	pm.mu.Unlock()
	if offline || sched != "ON" {
		s.violate(s.trial.Polls, "AuthorizedReleaseRestoresService",
			"primary %s fences did not release after %s exit: offline_mode=%v event_scheduler=%q",
			s.primarySite, s.trial.RestoreGuard.ExitKind, offline, sched)
	}
	if pod := s.primaryPod(); pod != nil && pod.Labels[v1beta1.RoleLabel] != "primary" {
		s.violate(s.trial.Polls, "AuthorizedReleaseRestoresService",
			"primary pod %s role label = %q after %s exit, want \"primary\"",
			pod.Name, pod.Labels[v1beta1.RoleLabel], s.trial.RestoreGuard.ExitKind)
	}
}
