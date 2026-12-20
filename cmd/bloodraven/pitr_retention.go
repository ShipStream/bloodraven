package main

import (
	"context"
	"fmt"
	"sort"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type pitrLookupResult struct {
	status int
	body   map[string]any
}

// resolvePITRCutoff computes the binlog retention cutoff. holdReader is an
// uncached reader used only to decide whether a backup being deleted is
// still read by a verification or a restore.
func resolvePITRCutoff(ctx context.Context, reader, holdReader client.Reader, namespace, group, archive string) (map[string]any, error) {
	var list v1beta1.MysqlBackupList
	// Specs are authoritative: labels and the PITR profile do not delimit which
	// group backups may later be used as PITR restore sources.
	if err := reader.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	resp := map[string]any{"namespace": namespace, "group": group, "archive": archive, "coverage": sidecar.PITRGTIDCoverageProtocol}
	var cutoff *time.Time
	var retained []string
	unknown, inFlight := false, false
	// One List of verifications and one of failover groups per request,
	// however many backups are stuck Terminating (a wedged cleanup can
	// leave many).
	var readers *controller.BackupReadChecker
	for i := range list.Items {
		b := &list.Items[i]
		if b.Spec.FailoverGroupRef.Name != group {
			continue
		}
		// A backup being deleted no longer bounds retention, unless a
		// verification or a restore (initFromBackup or restoreInPlace of
		// any group in the namespace) may be reading it: its artifact is
		// kept until that run stops, and so must be the binlogs a PITR
		// replay reads after it. A stamped hold is enough (the backup's
		// finalizer strips a dead one before it does anything else);
		// otherwise (a run started by an older operator) ask the API
		// server, and fail closed on errors. Holds are only taken on
		// Succeeded backups, so a deleted backup in any other phase is
		// skipped without asking the API server.
		if !b.DeletionTimestamp.IsZero() && b.Status.Phase != v1beta1.BackupPhaseSucceeded {
			continue
		}
		// A successful backup whose retentionPolicy is Keep bounds
		// nothing either: binlog retention follows the backups the
		// profile's retention keeps, so a kept backup does not hold the
		// archive for as long as it is kept, and point-in-time recovery
		// from it fails closed once the binlogs after it are gone. A
		// verification or a restore stamps its hold before it reads, and
		// a stamped hold keeps them, so a replay that began before this
		// lookup is not cut short. Only the stamp is consulted: a kept
		// backup is long-lived, and asking the API server for its readers
		// would add live LISTs to every lookup. The backup reconciler
		// strips a dead hold from a kept backup (stripDeadLiveHolds), so a
		// lost release does not hold the archive.
		if b.KeptByPolicy() && b.Status.Phase == v1beta1.BackupPhaseSucceeded && b.DeletionTimestamp.IsZero() && !controller.BackupHasReadHold(b) {
			continue
		}
		if !b.DeletionTimestamp.IsZero() && !controller.BackupHasReadHold(b) {
			if readers == nil {
				readers = controller.NewBackupReadChecker(holdReader)
			}
			read, err := readers.BeingRead(ctx, b)
			if err != nil {
				return nil, fmt.Errorf("check readers of backup %s: %w", b.Name, err)
			}
			if !read {
				continue
			}
		}
		switch b.Status.Phase {
		case v1beta1.BackupPhaseFailed:
			continue
		case v1beta1.BackupPhaseSucceeded:
		default:
			// Pending, Running and unknown phases can still produce an older dump.
			inFlight = true
			continue
		}
		set, err := internalmysql.ParseGTIDSet(b.Status.GtidExecuted)
		if err != nil || set.IsEmpty() || b.Status.StartTime == nil || b.Status.StartTime.IsZero() {
			unknown = true
			continue
		}
		retained = append(retained, set.String())
		start := b.Status.StartTime.Time
		if cutoff == nil || start.Before(*cutoff) {
			c := start
			cutoff = &c
		}
	}
	switch {
	case inFlight:
		resp["retentionDeferredReason"] = "backupInFlight"
	case unknown:
		resp["retentionDeferredReason"] = "backupMetadataUnknown"
	case cutoff == nil:
		resp["retentionDeferredReason"] = "noRetainedBackups"
	default:
		sort.Strings(retained)
		resp["cutoffTime"] = cutoff.UTC().Format(time.RFC3339)
		resp["retainedGTIDs"] = retained
	}
	return resp, nil
}
