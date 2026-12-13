package controller

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

const (
	sealPending   = "Pending"
	sealRotating  = "Rotating"
	sealArchiving = "AwaitingArchive"
	sealSucceeded = "Succeeded"
	sealFailed    = "Failed"

	// Unlike promotion, a requested seal has time for the pinned connection,
	// both server checks and the file reads around FLUSH.
	binlogSealSQLTimeout = 10 * time.Second
	binlogSealPoll       = 5 * time.Second
	binlogSealCooldown   = time.Minute
	binlogSealDeadline   = 10 * time.Minute
)

type binlogSealer interface {
	SealBinaryLog(context.Context, string, string) error
}

type sealEvidenceSource interface {
	GetBinlogSealEvidence(context.Context, string, string) (*mysql.BinlogSealEvidence, error)
}

type sealSite struct {
	mysql    binlogSealer
	evidence sealEvidenceSource
}

type binlogSealWorker struct {
	runner    *TopologyManagerRunner
	key       types.NamespacedName
	uid       types.UID
	sites     map[string]sealSite
	authority func(*v1beta1.MysqlFailoverGroup) bool

	// Only the run loop uses this hint. A new active file on the same
	// server will be younger than the observed one.
	nextPeriodic       time.Time
	periodicGeneration int64
	periodicUUID       string
}

func (r *TopologyManagerRunner) newBinlogSealWorker(fg *v1beta1.MysqlFailoverGroup, tm *TopologyManager, checkers []mysql.Checker, sidecars []*mysql.SidecarClient) *binlogSealWorker {
	key := client.ObjectKeyFromObject(fg)
	w := &binlogSealWorker{runner: r, key: key, uid: fg.UID, sites: make(map[string]sealSite)}
	for i, site := range fg.Spec.Sites {
		if sql, ok := checkers[i].(binlogSealer); ok && sidecars[i] != nil {
			w.sites[site.Name] = sealSite{mysql: sql, evidence: sidecars[i]}
		}
	}
	w.authority = func(cur *v1beta1.MysqlFailoverGroup) bool {
		if r.PlannedClaimHeld(key) {
			return false
		}
		tm.mu.RLock()
		defer tm.mu.RUnlock()
		active := tm.getSite(cur.Status.ActiveSite)
		return tm.activeSiteLocked() == cur.Status.ActiveSite && active != nil &&
			active.serverUUID != "" && active.serverUUID == sealPrimaryUUID(cur) &&
			tm.topologyGeneration == cur.Status.TopologyGeneration &&
			tm.lastFailoverSequence <= FailoverSequenceFloor(cur)
	}
	return w
}

func (w *binlogSealWorker) due(fg *v1beta1.MysqlFailoverGroup, now time.Time) bool {
	if !sealWorkNeeded(fg) {
		return false
	}
	var req *v1beta1.BinlogSealRequestStatus
	if st := fg.Status.BinlogSeal; st != nil {
		req = st.Request
	}
	return (req != nil && sealInFlight(req)) || sealNewID(fg.Annotations[v1beta1.BinlogSealAnnotation], req) ||
		fg.Generation != w.periodicGeneration || sealPrimaryUUID(fg) != w.periodicUUID || !now.Before(w.nextPeriodic)
}

func (w *binlogSealWorker) run(ctx context.Context) {
	tick := time.NewTicker(binlogSealPoll)
	defer tick.Stop()
	var lastWarning time.Time
	for {
		var cached v1beta1.MysqlFailoverGroup
		if w.runner.client.Get(ctx, w.key, &cached) == nil && w.due(&cached, time.Now()) {
			stepCtx, cancel := context.WithTimeout(ctx, mysql.BinlogSealEvidenceTimeout+15*time.Second)
			err := w.step(stepCtx, time.Now())
			cancel()
			if err != nil && ctx.Err() == nil && time.Since(lastWarning) >= time.Minute {
				lastWarning = time.Now()
				w.runner.logger.Warn("reconcile binlog seal", "fg", w.key, "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func sealWorkNeeded(fg *v1beta1.MysqlFailoverGroup) bool {
	if fg == nil {
		return false
	}
	id := fg.Annotations[v1beta1.BinlogSealAnnotation]
	st := fg.Status.BinlogSeal
	var request *v1beta1.BinlogSealRequestStatus
	if st != nil {
		request = st.Request
	}
	return (request != nil && sealInFlight(request)) || sealNewID(id, request) ||
		(pitrEnabled(fg) && fg.Spec.Backup.PITR.MaxBinlogAge != nil)
}

func sealNewID(id string, previous *v1beta1.BinlogSealRequestStatus) bool {
	return v1beta1.ValidBinlogSealRequestID(id) && (previous == nil || id > previous.ID)
}

func sealInFlight(request *v1beta1.BinlogSealRequestStatus) bool {
	return request.Phase == sealPending || request.Phase == sealRotating || request.Phase == sealArchiving
}

func (w *binlogSealWorker) read(ctx context.Context) (*v1beta1.MysqlFailoverGroup, error) {
	var fg v1beta1.MysqlFailoverGroup
	if err := w.runner.pitrArchiveReader().Get(ctx, w.key, &fg); err != nil {
		return nil, err
	}
	if fg.UID != w.uid || !fg.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("failover group was replaced or is deleting")
	}
	return &fg, nil
}

func (w *binlogSealWorker) step(ctx context.Context, now time.Time) error {
	fg, err := w.read(ctx)
	if err != nil || !sealWorkNeeded(fg) {
		return err
	}
	st := fg.Status.BinlogSeal
	if st == nil {
		st = &v1beta1.BinlogSealStatus{}
		fg.Status.BinlogSeal = st
	}
	id := fg.Annotations[v1beta1.BinlogSealAnnotation]
	req := st.Request
	if req != nil && sealInFlight(req) {
		return w.advance(ctx, fg, req, now)
	}
	if sealNewID(id, req) {
		return w.accept(ctx, fg, id, now)
	}
	if !pitrEnabled(fg) || fg.Spec.Backup.PITR.MaxBinlogAge == nil {
		return nil
	}
	return w.rotate(ctx, fg, nil, now)
}

func (w *binlogSealWorker) accept(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, id string, now time.Time) error {
	dest, archiveID, key, _, ok := sealBinding(fg)
	req := &v1beta1.BinlogSealRequestStatus{
		ID: id, Phase: sealPending, StartedAt: metav1.NewTime(now),
		Generation: fg.Generation, TopologyGeneration: fg.Status.TopologyGeneration,
		FailoverSequence: FailoverSequenceFloor(fg),
		Site:             fg.Status.ActiveSite, ServerUUID: sealPrimaryUUID(fg),
		Destination: dest, ArchiveID: archiveID, KeyRevision: key,
		Message: "waiting for the active binlog observation and rotation throttle",
	}
	fg.Status.BinlogSeal.Request = req
	if !ok || req.Site == "" || req.ServerUUID == "" {
		sealFinish(req, now, "a current writable primary and bound PITR archive are required")
	}
	return w.runner.client.Status().Update(ctx, fg)
}

func (w *binlogSealWorker) advance(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, req *v1beta1.BinlogSealRequestStatus, now time.Time) error {
	switch {
	case req.Phase == sealRotating:
		sealFinish(req, now, "rotation outcome was interrupted or could not be recorded")
	case fg.Annotations[v1beta1.BinlogSealAnnotation] != req.ID:
		sealFinish(req, now, "request annotation was removed or replaced")
	case !sealRequestBound(fg, req):
		sealFinish(req, now, "primary, configuration or archive binding changed")
	case req.StartedAt.Time.After(now.Add(FailoverClockSkewGrace)):
		sealFinish(req, now, "request start time is too far in the future")
	case now.Sub(req.StartedAt.Time) >= binlogSealDeadline:
		sealFinish(req, now, "timed out waiting for rotation or exact archive evidence")
	case !w.stablePrimary(fg):
		return nil
	case req.Phase == sealPending:
		return w.rotate(ctx, fg, req, now)
	default:
		return w.verify(ctx, fg, req)
	}
	return w.runner.client.Status().Update(ctx, fg)
}

func sealFinish(req *v1beta1.BinlogSealRequestStatus, now time.Time, reason string) {
	req.CompletedAt = new(metav1.NewTime(now))
	req.Message = reason
	req.Phase = sealSucceeded
	if reason != "" {
		req.Phase = sealFailed
	}
}

func sealPrimaryUUID(fg *v1beta1.MysqlFailoverGroup) string {
	for _, site := range fg.Status.Sites {
		if site.Name == fg.Status.ActiveSite && site.State == v1beta1.SiteStateWritable {
			return site.ServerUUID
		}
	}
	return ""
}

func sealBinding(fg *v1beta1.MysqlFailoverGroup) (destination, id, key string, mode pitrarchive.EncryptionMode, ok bool) {
	_, dest, configured := activePITRProfile(fg)
	if !configured {
		return "", "", "", "", false
	}
	binding := findPITRBinding(fg, dest)
	if binding == nil || binding.State != v1beta1.PITRArchiveBindingBound || binding.ArchiveID == "" {
		return "", "", "", "", false
	}
	return dest.String(), binding.ArchiveID, binding.Encryption.KeySecretName, pitrarchive.EncryptionMode(binding.Encryption.Mode), true
}

func sealRequestBound(fg *v1beta1.MysqlFailoverGroup, req *v1beta1.BinlogSealRequestStatus) bool {
	dest, id, key, _, ok := sealBinding(fg)
	return ok && fg.Generation == req.Generation && fg.Status.TopologyGeneration == req.TopologyGeneration &&
		FailoverSequenceFloor(fg) == req.FailoverSequence &&
		fg.Status.ActiveSite == req.Site && sealPrimaryUUID(fg) == req.ServerUUID &&
		dest == req.Destination && id == req.ArchiveID && key == req.KeyRevision
}

func (w *binlogSealWorker) stablePrimary(fg *v1beta1.MysqlFailoverGroup) bool {
	if fg.Status.ActiveSite == "" || fg.Status.ObservedGeneration != fg.Generation ||
		appliedPITRBindingUnready(fg) || fg.Status.UpdatePhase != "" ||
		fg.Annotations[v1beta1.PlannedFailoverAnnotation] != "" || fg.Annotations[v1beta1.RecloneAnnotation] != "" ||
		fg.Status.RestoreDamage != nil || fg.Status.RestoreOfflineFence != nil {
		return false
	}
	if rest := fg.Status.RestoreInPlace; rest != nil && !inPlaceRestoreTerminal(rest) {
		return false
	}
	if rest := fg.Status.Restore; rest != nil && rest.Phase != v1beta1.BackupPhaseSucceeded {
		return false
	}
	return w.authority(fg)
}

func appliedPITRBindingUnready(fg *v1beta1.MysqlFailoverGroup) bool {
	for _, cond := range fg.Status.Conditions {
		if cond.Type == v1beta1.ConditionPITRArchiveBindingReady {
			return cond.Status != metav1.ConditionTrue || cond.ObservedGeneration != fg.Generation
		}
	}
	return true
}

func sealEvidenceMatches(fg *v1beta1.MysqlFailoverGroup, e *mysql.BinlogSealEvidence) bool {
	dest, id, key, mode, ok := sealBinding(fg)
	return e != nil && ok && e.Site == fg.Status.ActiveSite && e.ServerUUID != "" && e.ServerUUID == sealPrimaryUUID(fg) &&
		e.Archive.State == pitrarchive.StateVerified && e.Archive.ArchiveID == id &&
		e.Archive.Destination == dest && e.Archive.KeyRevision == key && e.Archive.EncryptionMode == mode
}

func (w *binlogSealWorker) rotate(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, req *v1beta1.BinlogSealRequestStatus, now time.Time) error {
	st := fg.Status.BinlogSeal
	if (st.LastAttemptAt != nil && !now.Before(st.LastAttemptAt.Time) && now.Sub(st.LastAttemptAt.Time) < binlogSealCooldown) || !w.stablePrimary(fg) {
		return nil
	}
	site, ok := w.sites[fg.Status.ActiveSite]
	if !ok {
		return nil
	}
	e, err := site.evidence.GetBinlogSealEvidence(ctx, "", "")
	if err != nil {
		return fmt.Errorf("read active binlog evidence: %w", err)
	}
	if !sealEvidenceMatches(fg, e) || e.File == "" || e.FileToken == "" {
		return fmt.Errorf("active binlog identity or archive binding unavailable")
	}
	if req == nil {
		if e.OpenedAt.IsZero() || e.OpenedAt.After(now.Add(FailoverClockSkewGrace)) {
			return fmt.Errorf("invalid active binlog opening time")
		}
		w.nextPeriodic = e.OpenedAt.Add(fg.Spec.Backup.PITR.MaxBinlogAge.Duration)
		w.periodicGeneration, w.periodicUUID = fg.Generation, e.ServerUUID
		if now.Before(w.nextPeriodic) {
			return nil
		}
	}
	st.LastAttemptAt = new(metav1.NewTime(now))
	if req != nil {
		req.Phase, req.File, req.FileToken = sealRotating, e.File, e.FileToken
		req.Message = "rotation claimed"
	}
	// Update with the read resourceVersion before issuing the fixed SQL.
	// An interrupted or ambiguous claim is terminal and is never replayed.
	if err := w.runner.client.Status().Update(ctx, fg); err != nil {
		return err
	}
	fresh, err := w.read(ctx)
	if err != nil {
		return err
	}
	if req != nil && !sameSealClaim(fresh, req, sealRotating) {
		return nil
	}
	if fresh.Generation != fg.Generation || fresh.Status.TopologyGeneration != fg.Status.TopologyGeneration ||
		FailoverSequenceFloor(fresh) != FailoverSequenceFloor(fg) ||
		!w.stablePrimary(fresh) || !sealEvidenceMatches(fresh, e) ||
		(req != nil && fresh.Annotations[v1beta1.BinlogSealAnnotation] != req.ID) {
		if req == nil {
			return nil
		}
		sealFinish(fresh.Status.BinlogSeal.Request, now, "rotation not attempted because the request or primary authority changed")
		return w.runner.client.Status().Update(ctx, fresh)
	}
	rotateCtx, cancel := context.WithTimeout(ctx, binlogSealSQLTimeout)
	err = site.mysql.SealBinaryLog(rotateCtx, e.ServerUUID, e.File)
	cancel()
	if req == nil {
		return err
	}
	if err != nil {
		w.runner.logger.Debug("binlog rotation outcome unconfirmed", "fg", w.key, "site", e.Site, "file", e.File, "error", err)
		sealFinish(req, time.Now(), "rotation was refused, failed or was ambiguous")
	} else {
		req.Phase = sealArchiving
		req.Message = "waiting for the exact file in the bound archive"
	}
	// An unrelated status update may race SQL. Commit its result only over
	// the exact persisted claim and only while its authority is unchanged.
	return k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		fresh, err := w.read(ctx)
		if err != nil || !sameSealClaim(fresh, req, sealRotating) {
			return err
		}
		if !sealRequestBound(fresh, req) || fresh.Annotations[v1beta1.BinlogSealAnnotation] != req.ID {
			sealFinish(req, time.Now(), "primary, request, configuration or archive binding changed")
		}
		fresh.Status.BinlogSeal.Request = req
		return w.runner.client.Status().Update(ctx, fresh)
	})
}

func (w *binlogSealWorker) verify(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, req *v1beta1.BinlogSealRequestStatus) error {
	site, ok := w.sites[req.Site]
	if !ok {
		return nil
	}
	e, err := site.evidence.GetBinlogSealEvidence(ctx, req.File, req.FileToken)
	if err != nil {
		return fmt.Errorf("read sealed binlog archive evidence: %w", err)
	}
	if e == nil || e.File != req.File || e.FileToken != req.FileToken ||
		len(e.ContentID) != 64 || e.LastEventTime.IsZero() {
		return nil
	}
	fresh, err := w.read(ctx)
	if err != nil {
		return err
	}
	if !sameSealClaim(fresh, req, sealArchiving) {
		return nil
	}
	if time.Since(req.StartedAt.Time) >= binlogSealDeadline ||
		fresh.Annotations[v1beta1.BinlogSealAnnotation] != req.ID || !sealRequestBound(fresh, req) ||
		!w.stablePrimary(fresh) || !sealEvidenceMatches(fresh, e) {
		return nil
	}
	req.ContentID = e.ContentID
	req.LastEventTime = new(metav1.NewTime(e.LastEventTime))
	sealFinish(req, time.Now(), "")
	fresh.Status.BinlogSeal.Request = req
	return w.runner.client.Status().Update(ctx, fresh)
}

func sameSealClaim(fg *v1beta1.MysqlFailoverGroup, req *v1beta1.BinlogSealRequestStatus, phase string) bool {
	st := fg.Status.BinlogSeal
	return st != nil && st.Request != nil && st.Request.ID == req.ID &&
		st.Request.Phase == phase && st.Request.File == req.File && st.Request.FileToken == req.FileToken
}
