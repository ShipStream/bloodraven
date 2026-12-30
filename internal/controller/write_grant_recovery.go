package controller

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/leaderlease"
)

// blockedByGrantLocked is shared by the cheap drift check and the final
// maintenance claims. Callers hold tm.mu. Announce one wait per grant,
// including when an otherwise healthy primary keeps serving.
func (tm *TopologyManager) blockedByGrantLocked() string {
	h := tm.lockFenceHolder()
	now := h.clock.Now()
	site := h.pendingGrantSiteLocked("", now)
	if site == "" {
		h.fence.grantWarning = unprovenWait{}
		h.fence.mu.Unlock()
		return ""
	}
	g := h.fence.unrecorded[site]
	warning := &h.fence.grantWarning
	key := site + "/" + g.pod + "/" + g.by
	if g.withdrawal != nil {
		key += "/withdrawal"
	}
	emit := tm.currentActiveSiteLocked() != "" && (warning.key != key || now.Sub(warning.emitted) >= attemptEventInterval)
	if emit {
		*warning = unprovenWait{key: key, emitted: now}
	}
	h.fence.mu.Unlock()

	why := fmt.Sprintf("site %q still has an unrecorded write grant for %s", site, writerOpenText([]string{g.pod})[0])
	if g.by != "" {
		why += " (" + g.by + ")"
	}
	if emit {
		remedy := "restore contact with the granted pod so its fence can be verified, or prove its end"
		if g.withdrawal != nil {
			remedy = "restore API access to patch the group so the operator can persist the withdrawal"
		} else if g.includes("") {
			remedy = "restore API pod listing, pod contact and a peer witness, or confirm every pod except the survivor permanently stopped with --unknown-pod --survivor"
		} else if g.siteWide() {
			remedy = "restore API pod listing and contact with each possible writer, or confirm each permanently stopped pod"
		}
		tm.logger.Warn("maintenance deferred: an unrecorded write grant is outstanding", "fg", tm.cfg.Name, "site", site, "pod", g.pod, "by", g.by, "remedy", remedy)
		if tm.attempt.recorder != nil && tm.attempt.object != nil {
			tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventWriteGrantPending, "%s. Planned failovers and ordered updates wait. To retire the grant, %s.", why, remedy)
		}
	}
	return why
}

// grantCheck carries a single observation through the conditional write.
// A poll uses the proof driver's authority and publication. An operation
// releasing its own source has already stopped sending target clears.
type grantCheck struct {
	site        string
	grant       unrecordedGrant
	added       time.Time
	token       string
	source, by  string
	active, pod string // only when a serving writer must also be verified
	epoch       uint64
	probeFailed bool
	listedAt    time.Time
	groupUID    types.UID
}

// Called before the pin and again at the write serializer. Callers hold
// mu then fence.mu. A release never borrows another operation's admission.
func (tm *TopologyManager) grantAuthorityLocked(c grantCheck) bool {
	if tm.retired || tm.stopped.Load() || tm.heir.Load() != nil || tm.fence.writer.foreign ||
		tm.fence.writer.site == "" || tm.topologyFrozen || tm.predecessorUpdateInFlight ||
		tm.promotionUnobservedLocked() || tm.attemptHoldLocked() != "" || tm.authorityEpoch != c.epoch ||
		tm.fence.unrecorded[c.site] != c.grant || !c.grant.writeAhead || c.grant.taken || c.grant.withdrawal != nil ||
		tm.promotionAwaitingPoll == c.site ||
		tm.keyringRotationBlockedLocked(c.site) || tm.fence.intent.member(c.site) != nil ||
		!tm.grantPublicationLocked(c) {
		return false
	}
	if failed, _ := tm.failedLocked(c.site); failed {
		return false
	}
	if c.by != "" {
		if c.by != c.grant.by || c.source == "" || c.source == c.site {
			return false
		}
		if c.by == holdOwnerHandoff {
			h := tm.fence.holds[c.source]
			return h != nil && h.owner == holdOwnerHandoff && h.running
		}
		claim, held := tm.plannedSlot.snapshot()
		return held && claim.mode == claimModeRun && !claim.needsReprove && claim.promotion == nil &&
			holdOwnerPlanned+claim.runID == c.by && claim.source == c.source && claim.target == c.site
	}
	if tm.autoBootstrapSuppressed || tm.deploymentChanging != 0 || tm.deploymentUpdateRunning ||
		tm.plannedClaimHeldLocked() || !bootstrapIdlePhase(tm.bootstrapPhase) || tm.awaitingPrimaryObservation ||
		c.source == "" || tm.proofAuthorityLocked() != c.source || tm.currentActiveSiteLocked() != c.active {
		return false
	}
	if c.active == "" {
		// Retirement authorizes no clear. The re-assertion must still
		// prove all peers and the source before it can publish a name.
		return tm.getSite(c.source) != nil
	}
	s := tm.getSite(c.active)
	return s != nil && !s.probeFailed && s.lastAnswerWritable && c.pod != "" && s.polledPod == c.pod &&
		s.writablePod == c.pod && tm.fence.writer.site == c.active && slices.Contains(tm.fence.writer.pods, c.pod) &&
		!tm.stoppedLocked(c.active, c.pod)
}

// The driver can rotate a token in place, or transfer the publication
// to another manager. Keep only values across I/O, never a live hold.
func (tm *TopologyManager) grantPublicationLocked(c grantCheck) bool {
	h := tm.fence.holds[c.site]
	if h == nil {
		return c.token == ""
	}
	return h.token == c.token && h.added.Equal(c.added)
}

func (tm *TopologyManager) grantCheckLocked(site, source, by string) (grantCheck, bool) {
	g, ok := tm.fence.unrecorded[site]
	s := tm.getSite(site)
	if !ok || s == nil {
		return grantCheck{}, false
	}
	// A flags-only poll cannot trigger an identifying pin. The release
	// operation has its own direct read and authority, independent of a poll.
	c := grantCheck{site: site, source: source, by: by, grant: g, epoch: tm.authorityEpoch, probeFailed: s.probeFailed || s.polledPod == ""}
	if h := tm.fence.holds[site]; h != nil {
		c.token, c.added = h.token, h.added
	}
	if by == "" {
		c.source = tm.proofAuthorityLocked()
		c.active = tm.currentActiveSiteLocked()
		if active := tm.getSite(c.active); active != nil {
			c.pod = active.polledPod
		}
	}
	return c, tm.grantAuthorityLocked(c)
}

// A token proof is tied to the specific pod, not the site endpoint.
func (tm *TopologyManager) grantPodProofLocked(c grantCheck) bool {
	p := tm.fence.pods[c.site][c.grant.pod]
	if p == nil || c.grant.siteWide() || c.token == "" {
		return false
	}
	if tm.stoppedLocked(c.site, c.grant.pod) {
		return true
	}
	m := demotionMember{site: c.site, token: c.token, added: c.added}
	ok, _, _ := tm.podProofLocked(c.grant.pod, p, &m, false)
	// A running pod may still take an earlier safety-net clear.
	// As in recordSidecarReportLocked, subtract the request timeout
	// to bound when it confirmed this fence. A fresh token can settle
	// this grant without discharging any release obligations.
	// A transient stop can restart in the same pod. Even a relayed
	// stop may prove the demotion, but it cannot echo this token.
	confirmed := p.tokenSeen.Add(-tm.cfg.SidecarFence.RequestTimeout())
	return ok && p.tokenProof == m.token && p.proofStands(p.tokenSeen) && !confirmed.Before(tm.grantProofAfterLocked(c, c.grant.pod))
}

// Both kinds of proof must follow any clear that could still be sent.
// A foreign clock can lag arbitrarily. Even a warm successor dates the
// last possible send from its own first sight of the restored record.
func (tm *TopologyManager) grantProofAfterLocked(c grantCheck, pod string) time.Time {
	p := tm.fence.releaseProofs[c.site]
	after := laterClearTime(tm.clearFloorLocked(), p.compactedUntil)
	after = laterClearTime(after, c.grant.at)
	if c.grant.clearsAcknowledged() {
		after = laterClearTime(after, c.grant.sender.acknowledgedAt)
	}
	after = laterClearTime(after, laterClearTime(p.pods[pod].until, p.pods[""].until))
	if !c.grant.restoredAt.IsZero() {
		base := laterClearTime(c.grant.at, c.grant.restoredAt)
		after = laterClearTime(after, base.Add(leaderlease.LeaseDuration+attemptWriteBound+fenceGateSlack))
	}
	return after
}

func (tm *TopologyManager) grantSQLAfterLocked(c grantCheck) time.Time {
	after := tm.grantProofAfterLocked(c, c.grant.pod)
	if c.site == c.active {
		// Answers naming the verified serving pod can continue.
		after = tm.grantProofAfterLocked(c, "")
	} else {
		after = laterClearTime(after, c.added)
		after = laterClearTime(after, tm.peerAnswerDeadlineLocked(c.site))
	}
	if c.grant.siteWide() {
		// Start the API read only after the siblings' deadlines too.
		for name, r := range tm.fence.releaseProofs[c.site].pods {
			if c.site != c.active || name != c.pod {
				after = laterClearTime(after, r.until)
			}
		}
	}
	return after
}

// verifyGrantServer compares the endpoint's UUID with the pinned server
// and checks flags and pod identity on that pin. A replacement at the
// pooled endpoint cannot vouch for the lost writer.
func (tm *TopologyManager) verifyGrantServer(ctx context.Context, site, pod string, writer, releasing bool) (string, time.Time, bool) {
	s := tm.getSite(site)
	snap, known, err := readSiteGTIDSnapshot(ctx, s.mysql)
	if err != nil || !known {
		return "", time.Time{}, false
	}
	sess, err := s.mysql.PinSession(ctx)
	if err != nil {
		return "", time.Time{}, false
	}
	defer func() { _ = sess.Close() }()
	start := tm.clock.Now()
	id, err := identifyServer(ctx, sess)
	if !id.identified {
		return "", time.Time{}, false
	}
	// The direct flags read counts for release decisions even if the
	// UUID check following it fails to establish grant ownership.
	actual := tm.observeSQL(site, id.probe, start, tm.clock.Now())
	uuid := normalizeServerUUID(id.serverUUID)
	if err != nil || uuid == "" || uuid != normalizeServerUUID(snap.ServerUUID) ||
		actual == "" || (pod != "" && actual != pod) {
		return "", time.Time{}, false
	}
	if writer {
		return actual, start, id.probe.Writable() && !id.probe.SuperReadOnly
	}
	// A crash between clears leaves read_only ON and super_read_only
	// OFF. Under release authority that proves the grant did not enable
	// writes. Re-assertion independently raises and verifies the fence.
	return actual, start, id.probe.ReadOnly && (releasing || id.probe.SuperReadOnly)
}

// driveGrantProof consumes the shared driver's jobs. Keep at most one
// API/SQL worker beside a poll. A failed site backs off so others progress.
func (tm *TopologyManager) driveGrantProof(ctx context.Context, jobs []writerProofWork) {
	if !tm.writerDurable() || ctx.Err() != nil || !slices.ContainsFunc(jobs, func(w writerProofWork) bool { return w.grant }) ||
		tm.predecessorMutating() || !tm.leadershipValid(tm.clock.Now()).ok || !tm.grantChecking.CompareAndSwap(false, true) {
		return
	}
	tm.mu.RLock()
	tm.fence.mu.Lock()
	var c grantCheck
	var ok bool
	now := tm.clock.Now()
	for _, job := range jobs {
		if !job.grant || now.Before(tm.fence.grantRetry[job.site]) {
			continue
		}
		c, ok = tm.grantCheckLocked(job.site, "", "")
		if ok && c.token == job.token && (job.local || c.token != "") &&
			(tm.grantPodProofLocked(c) || !now.Before(tm.grantSQLAfterLocked(c))) {
			break
		}
		ok = false
	}
	tm.fence.mu.Unlock()
	tm.mu.RUnlock()
	if !ok {
		tm.grantChecking.Store(false)
		return
	}
	run := func() {
		defer tm.grantChecking.Store(false)
		tm.tryGrantCheck(ctx, c)
	}
	// Simulated stores and SQL run inline for deterministic scheduling.
	if tm.inlineWriter() {
		run()
		return
	}
	tm.detachedWork.Add(1)
	go func() { defer tm.detachedWork.Done(); run() }()
}

// settleReleaseGrant runs under an existing rollback or abort claim.
// The final release snapshot still blocks on any unsatisfied obligation.
func (tm *TopologyManager) settleReleaseGrant(ctx context.Context, source, site, by string) {
	if !tm.writerDurable() || ctx.Err() != nil || !tm.leadershipValid(tm.clock.Now()).ok || tm.predecessorMutating() {
		return
	}
	tm.mu.RLock()
	tm.fence.mu.Lock()
	c, ok := tm.grantCheckLocked(site, source, by)
	tm.fence.mu.Unlock()
	tm.mu.RUnlock()
	if ok {
		tm.tryGrantCheck(ctx, c)
	}
}

func (tm *TopologyManager) tryGrantCheck(ctx context.Context, c grantCheck) {
	tm.fence.mu.Lock()
	proof := c.by == "" && tm.grantPodProofLocked(c)
	start := tm.clock.Now()
	ready := !start.Before(tm.grantSQLAfterLocked(c)) && (c.token == "" || start.After(c.added))
	tm.fence.mu.Unlock()
	if !proof && !ready {
		return
	}
	checkCtx, cancel := context.WithTimeout(ctx, attemptWriteBound)
	defer cancel()
	peer, readAt, ok := "", start, true
	needPeer := !proof
	if c.grant.siteWide() {
		ok = tm.readGrantListing(checkCtx, &c, start)
		if ok {
			tm.fence.mu.Lock()
			needPeer = !tm.grantSiteProvenLocked(c, tm.clock.Now())
			tm.fence.mu.Unlock()
		}
	}
	if ok && needPeer && c.probeFailed && c.by == "" {
		ok = false // skip the pin and back off so another grant can progress
	} else if ok && needPeer {
		pod := c.grant.pod
		if c.grant.siteWide() {
			pod = ""
		}
		peer, readAt, ok = tm.verifyGrantServer(checkCtx, c.site, pod, false, c.active == "")
	}
	if ok && c.active != "" {
		_, _, ok = tm.verifyGrantServer(checkCtx, c.active, c.pod, true, false)
	}
	if ok && tm.commitGrantCheck(checkCtx, c, peer, readAt) {
		return
	}
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	if h.fence.grantRetry == nil {
		h.fence.grantRetry = make(map[string]time.Time)
	}
	h.fence.grantRetry[c.site] = h.clock.Now().Add(max(5*time.Second, 2*h.cfg.PollIntervalDuration()))
}

// commitGrantCheck repeats the authority and exclusion checks after I/O,
// then serializes a single conditional write of the unchanged primary's
// writer set minus just the proven grant.
func (tm *TopologyManager) commitGrantCheck(ctx context.Context, c grantCheck, peer string, start time.Time) bool {
	if !tm.failoverStateWriteMu.TryLock() {
		return false
	}
	defer tm.failoverStateWriteMu.Unlock()
	tm.mu.Lock()
	tm.fence.mu.Lock()
	now := tm.clock.Now()
	valid := ctx.Err() == nil && tm.leadershipValid(now).ok && tm.grantAuthorityLocked(c)
	if valid && peer != "" && c.by == "" {
		s := tm.getSite(c.site)
		valid = s != nil && !s.probeFailed && s.polledPod != ""
	}
	if valid && c.grant.siteWide() {
		if peer != "" && !start.Before(tm.grantProofAfterLocked(c, peer)) {
			p := tm.fence.releaseProofs[c.site]
			r := p.pods[peer]
			if !r.writable && !r.probeStart.Before(start) {
				r.grantReadAt = start
				p.setPod(peer, r, now)
				tm.putReleaseProofLocked(c.site, p)
			}
		}
		valid = !start.Before(tm.grantSQLAfterLocked(c))
	} else if valid && peer == "" {
		valid = tm.grantPodProofLocked(c)
	} else if valid {
		valid = !start.Before(tm.grantSQLAfterLocked(c)) && tm.writersExcludedLocked(c.site, peer, "", "", now).ok
		if contact := tm.fence.pods[c.site][peer]; contact == nil || contact.nonProvingAt.After(start) {
			valid = false
		}
	}
	if valid && c.grant.siteWide() {
		valid = tm.grantSiteProvenLocked(c, now)
	}
	if valid {
		valid = len(writableSites(tm.possibleWritersLocked(now), c.source)) == 0
	}
	var write LastWriterWrite
	if valid {
		j := tm.writerContentLocked(tm.fence.writer.event)
		j.Grants = slices.DeleteFunc(j.Grants, func(g lastWriterGrantJSON) bool { return g.Site == c.site })
		write, valid = tm.beginWriterContentLocked(j, "")
	}
	tm.fence.mu.Unlock()
	tm.mu.Unlock()
	if !valid {
		return false
	}
	err, _ := tm.failoverState.(LastWriterRecorder).RecordLastWriter(ctx, FailoverRecord{}, write)
	tm.noteWriterWrite(write, err)
	if err != nil {
		return false
	}
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	if h.fence.unrecorded[c.site] != c.grant || !h.grantEndStoredLocked(c.site, c.grant.pod) {
		return false
	}
	for _, name := range c.grant.previousPods() {
		if !h.grantEndStoredLocked(c.site, name) {
			return false
		}
	}
	h.dropGrantLocked(c.site)
	h.reconcileProofsLocked(h.clock.Now())
	return true
}

// Publication lifetime follows the remaining evidence independently.
func (tm *TopologyManager) dropGrantLocked(site string) {
	delete(tm.fence.unrecorded, site)
	delete(tm.fence.grantRetry, site)
	if p := tm.fence.releaseProofs[site]; p.keepGrantPods {
		p.keepGrantPods = false
		for name, r := range p.pods {
			r.grantReadAt = time.Time{}
			p.pods[name] = r
		}
		tm.putReleaseProofLocked(site, p)
	}
}

// A direct read during a planned run is evidence for later releases,
// including when the run refuses the server or the gate changed hands.
func (tm *TopologyManager) observeGrantProbe(site string, id sessionIdentity, start time.Time) string {
	if id.identified {
		return tm.observeSQL(site, id.probe, start, tm.clock.Now())
	}
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	h.noteReleaseProbeLocked(site, "", start, !id.probe.ReadOnly)
	return ""
}

// resetForeignGrantProofLocked runs after the predecessor's release
// records and demotions have moved. Keep its per-pod answers outstanding.
// A site-wide proof or token from before the grant cannot settle them or
// the grant, even if it names the same pod. Keep demoting without a gap.
func (tm *TopologyManager) resetForeignGrantProofLocked(site string) {
	now := tm.clock.Now()
	// Keep the original UID and any listing veto. Absence proved for
	// the predecessor cannot cover this grant, even for the same UID.
	for k, v := range tm.fence.podLookups {
		if k.site == site {
			v.gone, v.token = time.Time{}, ""
			tm.fence.podLookups[k] = v
		}
	}
	tm.restoreGrantLookupLocked(site, tm.fence.unrecorded[site])
	tm.forgetReleaseProofLocked(site)
	p := tm.fence.releaseProofs[site]
	// A covering verdict may already have compacted the old listing
	// away. Its listed bit cannot attest to a foreign writer's pods.
	p.listed, p.floorDone = false, false
	p.keepGrantPods = tm.fence.unrecorded[site].siteWide()
	tm.putReleaseProofLocked(site, p)
	tm.noteReleaseRunningLocked(site, now, true)
	m, hold := tm.fence.intent.member(site), tm.fence.holds[site]
	if m == nil && hold == nil {
		return
	}
	token := newDemoteToken(now)
	if m != nil {
		*m = demotionMember{site: site, token: token, added: now}
		delete(tm.fence.provenLogged, site)
	}
	if hold != nil {
		fresh := *hold
		fresh.added, fresh.token = now, token
		tm.fence.holds[site] = &fresh
	}
}

// readGrantListing runs outside both locks after the clear bound. An
// informer can add suspects, but its delivery time says nothing about
// when it read the API. Never reuse a successful read on another check.
func (tm *TopologyManager) readGrantListing(ctx context.Context, c *grantCheck, start time.Time) bool {
	if tm.listGrantPods == nil {
		return false
	}
	uid, listed, err := tm.listGrantPods(ctx)
	if err != nil || uid == "" || listed == nil || ctx.Err() != nil {
		return false
	}
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if uid != tm.groupUID || tm.fence.unrecorded[c.site] != c.grant || !tm.grantPublicationLocked(*c) {
		return false
	}
	for _, pod := range listed {
		if pod.Name == "" || pod.Site == "" {
			return false
		}
		if pod.Site == c.site {
			tm.listReleasePodLocked(c.site, pod.Name, start)
		}
	}
	if start.Before(tm.grantSQLAfterLocked(*c)) {
		return false
	}
	c.groupUID, c.listedAt = uid, start
	return true
}

func (tm *TopologyManager) grantPodListedLocked(site, pod string) bool {
	if pod == "" {
		return false
	}
	return tm.fence.listed[pod].site == site || tm.fence.releaseProofs[site].pods[pod].listed ||
		tm.fence.ended[podKey{site, pod}].clear.listed
}

// grantSiteProvenLocked checks all the identities an unnamed grant can
// cover. The active writer has its own pin and is never demoted. The
// other pods need a pinned read after the last possible clear, a standing
// end, or the same witnessed silence the release gate accepts.
func (tm *TopologyManager) grantSiteProvenLocked(c grantCheck, now time.Time) bool {
	p := tm.fence.releaseProofs[c.site]
	if c.groupUID == "" || c.groupUID != tm.groupUID || c.listedAt.IsZero() || c.listedAt.Before(tm.grantSQLAfterLocked(c)) || !p.compactedUntil.IsZero() {
		return false
	}
	if failed, _ := tm.failedLocked(c.site); failed {
		return false
	}
	ghost, _, _ := tm.ghostFreeLocked(c.site, now, now)
	allEnded, ended := true, false
	covered := func(name string) bool {
		if name == "" || (c.active == c.site && name == c.pod) {
			return true
		}
		if tm.stoppedLocked(c.site, name) {
			ended = true
			return true
		}
		allEnded = false
		r := p.pods[name]
		if r.writable {
			return false
		}
		after := tm.grantProofAfterLocked(c, name)
		if c.token != "" {
			after = laterClearTime(after, c.added)
		}
		if c.listedAt.Before(after) {
			return false
		}
		if !r.grantReadAt.IsZero() && !r.grantReadAt.Before(after) {
			contact := tm.fence.pods[c.site][name]
			if contact != nil && !contact.nonProvingAt.After(r.grantReadAt) {
				return true
			}
		}
		if tm.leaseCoversLocked(c.site, name, after) {
			return true
		}
		// A cached expiry may predate this proof. Re-evaluate the
		// silence itself with the current witness.
		return ghost && !now.Before(after) && tm.podSilentLocked(c.site, name, now)
	}
	for name := range p.pods {
		if !covered(name) {
			return false
		}
	}
	for name := range tm.fence.pods[c.site] {
		if !covered(name) {
			return false
		}
	}
	for name, lp := range tm.fence.listed {
		if lp.site == c.site && !covered(name) {
			return false
		}
	}
	for k, e := range tm.fence.ended {
		if k.site == c.site && e.clear.listed && !covered(k.pod) {
			return false
		}
	}
	for _, name := range c.grant.previousPods() {
		if !covered(name) {
			return false
		}
	}
	if !covered(c.grant.pod) {
		return false
	}
	return ghost || (!c.grant.includes("") && allEnded && ended)
}
