package controller

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

var (
	keptBackupsDesc = prometheus.NewDesc("bloodraven_backup_kept",
		"MysqlBackups whose spec.retentionPolicy is Keep, not being deleted, per (namespace, group, profile).",
		[]string{"namespace", "group", "profile"}, nil)
	keptBackupBytesDesc = prometheus.NewDesc("bloodraven_backup_kept_bytes",
		"Sum of status.sizeBytes of the Succeeded MysqlBackups whose spec.retentionPolicy is Keep, per (namespace, group, profile). Backups of unknown size count as 0.",
		[]string{"namespace", "group", "profile"}, nil)
	keptBackupOldestDesc = prometheus.NewDesc("bloodraven_backup_kept_oldest_completion_timestamp_seconds",
		"Unix timestamp of the oldest completion among the finished (Succeeded or Failed) MysqlBackups whose spec.retentionPolicy is Keep, per (namespace, group, profile).",
		[]string{"namespace", "group", "profile"}, nil)
)

// keptBackupsListTimeout bounds the List one scrape makes.
const keptBackupsListTimeout = 5 * time.Second

// KeptBackupIndex is the cache field index of MysqlBackups by
// spec.retentionPolicy: it holds only the kept ones, so a scrape lists
// (and copies) those and not every backup of the cluster.
const KeptBackupIndex = "spec.retentionPolicy"

// KeptBackupIndexValue is the KeptBackupIndex value of a kept backup.
const KeptBackupIndexValue = string(v1beta1.BackupRetentionPolicyKeep)

// KeptBackupIndexer is the KeptBackupIndex extractor: one value for a
// kept backup, none for any other.
func KeptBackupIndexer(o client.Object) []string {
	if b, ok := o.(*v1beta1.MysqlBackup); ok && b.KeptByPolicy() {
		return []string{KeptBackupIndexValue}
	}
	return nil
}

// IndexKeptBackups registers KeptBackupIndex with the manager's cache.
// It must run before the cache starts.
func IndexKeptBackups(ctx context.Context, indexer client.FieldIndexer) error {
	return indexer.IndexField(ctx, &v1beta1.MysqlBackup{}, KeptBackupIndex, KeptBackupIndexer)
}

// KeptBackupsCollector exports the backups that spec.retentionPolicy Keep
// exempts from retention, read from the manager's cache (through
// KeptBackupIndex) at scrape time:
// a series disappears with the last kept backup of its profile, whatever
// removed it (a delete by hand, a change back to Profile, the group's
// deletion). Only the leader exports them, like the other backup metrics,
// so a sum over replicas does not count a backup twice.
type KeptBackupsCollector struct {
	reader  client.Reader
	elected <-chan struct{}
}

// NewKeptBackupsCollector returns a collector that lists MysqlBackups
// through reader once elected is closed. A nil elected exports always.
func NewKeptBackupsCollector(reader client.Reader, elected <-chan struct{}) *KeptBackupsCollector {
	return &KeptBackupsCollector{reader: reader, elected: elected}
}

// Describe implements prometheus.Collector.
func (c *KeptBackupsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- keptBackupsDesc
	ch <- keptBackupBytesDesc
	ch <- keptBackupOldestDesc
}

type keptBackupsKey struct{ namespace, group, profile string }

type keptBackupsTotals struct {
	count  int
	bytes  int64
	oldest time.Time
}

// Collect implements prometheus.Collector. A List that fails exports
// nothing for the scrape rather than zeros.
func (c *KeptBackupsCollector) Collect(ch chan<- prometheus.Metric) {
	if c.elected != nil {
		select {
		case <-c.elected:
		default:
			return
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), keptBackupsListTimeout)
	defer cancel()
	var list v1beta1.MysqlBackupList
	if err := c.reader.List(ctx, &list, client.MatchingFields{KeptBackupIndex: KeptBackupIndexValue}); err != nil {
		return
	}
	totals := map[keptBackupsKey]*keptBackupsTotals{}
	for i := range list.Items {
		b := &list.Items[i]
		if !b.KeptByPolicy() || !b.DeletionTimestamp.IsZero() {
			continue
		}
		key := keptBackupsKey{b.Namespace, b.Spec.FailoverGroupRef.Name, b.Spec.ProfileName}
		t := totals[key]
		if t == nil {
			t = &keptBackupsTotals{}
			totals[key] = t
		}
		t.count++
		if b.Status.Phase == v1beta1.BackupPhaseSucceeded {
			t.bytes += max(b.Status.SizeBytes, 0)
		}
		if b.Status.Phase != v1beta1.BackupPhaseSucceeded && b.Status.Phase != v1beta1.BackupPhaseFailed {
			continue
		}
		if done := timeOrZero(b.Status.CompletionTime); !done.IsZero() && (t.oldest.IsZero() || done.Before(t.oldest)) {
			t.oldest = done
		}
	}
	for key, t := range totals {
		labels := []string{key.namespace, key.group, key.profile}
		ch <- prometheus.MustNewConstMetric(keptBackupsDesc, prometheus.GaugeValue, float64(t.count), labels...)
		ch <- prometheus.MustNewConstMetric(keptBackupBytesDesc, prometheus.GaugeValue, float64(t.bytes), labels...)
		if !t.oldest.IsZero() {
			ch <- prometheus.MustNewConstMetric(keptBackupOldestDesc, prometheus.GaugeValue, float64(t.oldest.Unix()), labels...)
		}
	}
}
