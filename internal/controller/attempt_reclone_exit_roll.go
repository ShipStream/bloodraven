package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// The keyring roll of the administrator's reclone that supersedes an
// emergency promotion attempt.
//
// With encryption at rest a clone recipient must run the writable keyring
// before CLONE INSTANCE (RequestKeyringUnseal): its pod rolls onto it.
// Under OrderedUpdate that roll is a Deployment change only the ordered
// update applies (the group reconciler leaves an existing Deployment to
// it), and the ordered update needs an active site and a claim that every
// unresolved attempt refuses (orderedUpdateClaimRefusedLocked). The reclone
// the attempts admit (attempt_reclone_exit.go) runs while no site may be
// writable, past that hold, so without this roll it would wait for ever
// for the roll that resolves its own attempt.
//
// The roll is the one the ordered update makes of a clone recipient
// (UpdateTarget.CloneRecipient), scoped to the recipient alone: no other
// site is rolled or handed off, and replication is not started on it. It
// starts only while the clone it is for waits for it (the gate reports the
// recipient Unsealed for the clone with a Deployment that has not rolled,
// recorded this poll by noteCloneUnsealWait), the recipient's Deployment
// drifts (so the group reconciler leaves it to an update: OrderedUpdate),
// and nothing else holds the sites (bootstrapClaimRefusedForLocked with the
// exit, no ordered update pending). Right before the Deployment write it
// is decided again (cloneRecipientWriteGate, with recloneExitRollCheck):
// the recipient fenced on one pinned session; the request still the
// pending administrator's request the attempts admit; the donor confirmed
// again as the same site (recloneDonor); the gate still reporting the roll
// due; and the fence confirmed on the same server. Its wait for the pod
// fences the recipient again, so no clone is claimed while it runs.

// recloneExitRollDeferred is how long the next roll of a recipient waits
// after one that did not complete.
const recloneExitRollDeferred = cloneRecipientHoldRetry

// startRecloneExitRoll starts the keyring roll of recipient for the
// administrator's reclone request request from donor, when it is due and
// nothing else holds the sites. It reports whether a roll started.
func (tm *TopologyManager) startRecloneExitRoll(ctx context.Context, donor, recipient *siteTracker, request uint64) bool {
	if tm.updater == nil || tm.ApplyUpdate == nil || donor == nil || recipient == nil {
		return false
	}
	tm.mu.Lock()
	in := tm.cloneUnseal
	due := in != nil && in.site == recipient.name && in.donor == donor.name && in.source == "reclone" &&
		slices.Contains(tm.specDriftSites, recipient.name) &&
		!tm.clock.Now().Before(tm.recloneExitRollRetryAt)
	exit := tm.recloneExitForLocked(recipient.name, request)
	refused := ""
	switch {
	case !due:
	case exit == "":
		refused = "the attempts no longer admit the reclone"
	case tm.recloneExitRoll != "" || tm.deploymentUpdatePending:
		refused = "an ordered update or another keyring roll is in progress"
	case tm.bootstrapAdmissionRefusedLocked(recipient.name) != "":
		refused = tm.bootstrapAdmissionRefusedLocked(recipient.name)
	default:
		refused = tm.bootstrapClaimRefusedForLocked(exit)
	}
	if !due || refused != "" {
		tm.mu.Unlock()
		if due {
			tm.logger.Debug("reclone of the emergency promotion attempt's candidate: keyring roll not started",
				"site", recipient.name, "reason", refused)
		}
		return false
	}
	// A writable donor is the active primary the roll watches, as an
	// ordered update does; a read-only donor serves nothing to lose.
	var primary mysql.Checker
	if tm.activeSiteLocked() == donor.name {
		primary = donor.mysql
	}
	tm.recloneExitRoll = recipient.name
	tm.deploymentUpdatePending = true
	tm.updateWorkers.Add(1)
	tm.mu.Unlock()

	target := UpdateTarget{
		Name: recipient.name, Host: recipient.host, Checker: recipient.mysql, Promotable: recipient.isPromotable(),
		Drifted: true, CloneRecipient: true,
		PodReady:            tm.podReadyProbe(recipient.name),
		KeyringRollBlocked:  tm.keyringRollProbe(recipient.name),
		CloneRecipientValid: tm.recloneExitRollCheck(recipient.name, donor.name, request),
		CloneRecipientHeld:  tm.cloneRecipientHeldHook(recipient.name),
	}
	tm.logger.Warn("reclone of the emergency promotion attempt's candidate: rolling it onto the writable keyring; the ordered update cannot while the attempt holds the group",
		"site", recipient.name, "donor", donor.name)
	applyUpdate := tm.ApplyUpdate
	go func() {
		defer tm.updateWorkers.Done()
		// The roll's phase is published while it runs (the group
		// reconciler leaves the Deployments alone meanwhile).
		tm.emitStatusSnapshot()
		// The deployment API's lease admission, as for an ordered update: no
		// application deployment is granted while a site's pod rolls, and
		// the roll waits for one already granted.
		var err error
		if endDeploymentUpdate, allowed := tm.beginDeploymentUpdate(ctx); !allowed {
			err = errors.New("the deployment API's lease admission refused the roll (an application deployment holds the group, or the group could not be read)")
		} else {
			err = tm.updater.RollCloneRecipient(ctx, target, primary, applyUpdate)
			endDeploymentUpdate()
		}
		tm.mu.Lock()
		tm.recloneExitRoll = ""
		tm.deploymentUpdatePending = false
		if err != nil {
			tm.recloneExitRollRetryAt = tm.clock.Now().Add(recloneExitRollDeferred)
		} else {
			tm.specDriftSites = slices.DeleteFunc(tm.specDriftSites, func(s string) bool { return s == recipient.name })
		}
		tm.mu.Unlock()
		var keyringHeld *KeyringRollHeldError
		var cloneHeld *CloneRecipientHeldError
		switch {
		case err == nil:
			tm.logger.Info("reclone of the emergency promotion attempt's candidate: rolled onto the writable keyring",
				"site", recipient.name)
		case errors.As(err, &keyringHeld), errors.As(err, &cloneHeld):
			// Logged (and reported) by the updater.
		default:
			tm.logger.Warn("reclone of the emergency promotion attempt's candidate: keyring roll did not complete",
				"site", recipient.name, "error", err, "retryIn", recloneExitRollDeferred.String())
		}
		tm.emitStatusSnapshot()
	}()
	return true
}

// recloneExitRollCheck is the UpdateTarget.CloneRecipientValid check of a
// reclone exit's keyring roll, asked once the recipient is fenced and
// right before its Deployment is written: the manager is not stopping; the
// pending reclone request is still request, an administrator's, which the
// attempts admit; no in-place restore holds the recipient; the donor
// confirmed now (recloneDonor) is still donor; and the gate still reports
// the recipient Unsealed for the clone with a Deployment that has not
// rolled.
func (tm *TopologyManager) recloneExitRollCheck(recipient, donor string, request uint64) func(context.Context) (CloneUnsealRollState, error) {
	return func(ctx context.Context) (CloneUnsealRollState, error) {
		tm.mu.RLock()
		retired := tm.retired
		exit := tm.recloneExitForLocked(recipient, request)
		restoreHold := tm.bootstrapAdmissionRefusedLocked(recipient)
		tm.mu.RUnlock()
		switch {
		case retired:
			return CloneUnsealRollState{}, errors.New("the topology manager is stopping")
		case exit == "":
			return CloneUnsealRollState{}, fmt.Errorf("the reclone of %s was withdrawn or replaced, or the emergency promotion attempts no longer admit it", recipient)
		case restoreHold != "":
			return CloneUnsealRollState{}, fmt.Errorf("%s cannot be cloned: %s", recipient, restoreHold)
		}
		confirmed, err := tm.recloneDonor(ctx, recipient, true)
		if err != nil {
			return CloneUnsealRollState{}, fmt.Errorf("the reclone's donor cannot be confirmed: %w", err)
		}
		if confirmed.name != donor {
			return CloneUnsealRollState{}, fmt.Errorf("the reclone's donor moved from %s to %s", donor, confirmed.name)
		}
		inspector, ok := tm.getKeyringGate().(CloneUnsealInspector)
		if !ok {
			return CloneUnsealRollState{}, fmt.Errorf("no clone gate can confirm that %s waits for a roll", recipient)
		}
		nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
		st, err := inspector.CloneUnsealRollState(ctx, nn, recipient)
		if err != nil {
			return st, fmt.Errorf("cannot confirm that %s waits for a roll: %w", recipient, err)
		}
		if !st.AwaitingRoll {
			return st, fmt.Errorf("%s is no longer Unsealed for a clone with a Deployment that has not rolled", recipient)
		}
		return st, nil
	}
}
