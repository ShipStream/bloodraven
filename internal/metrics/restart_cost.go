package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Restart cost: what a mysqld restart costs, seen from the operator. An
// ordered update pre-flushes a site's dirty buffer pool pages before it
// replaces the site's pod (controller/updater_preflush.go), and the
// operator observes every mysql container shutdown and start of a managed
// pod from the pod status its cache already holds
// (controller/mysql_pod_lifecycle.go). The sidecar's own series (dirty
// pages, flush rate, InnoDB flush settings) are on its port 9180, not here.

// Pre-flush outcomes (bloodraven_ordered_update_preflushes_total).
const (
	PreflushOutcomeClean   = "clean"
	PreflushOutcomePlateau = "plateau"
	PreflushOutcomeTimeout = "timeout"
	PreflushOutcomeAborted = "aborted"
	PreflushOutcomeError   = "error"
	PreflushOutcomeSkipped = "skipped"
)

// Shutdown triggers (bloodraven_mysql_shutdowns_total).
const (
	ShutdownTriggerPodDeleted       = "pod_deleted"
	ShutdownTriggerPodFailed        = "pod_failed"
	ShutdownTriggerContainerRestart = "container_restart"
)

// Shutdown outcomes (bloodraven_mysql_shutdowns_total).
const (
	ShutdownOutcomeClean        = "clean"
	ShutdownOutcomeGraceExpired = "grace_expired"
	ShutdownOutcomeKilled       = "killed"
	ShutdownOutcomeOOMKilled    = "oom_killed"
	ShutdownOutcomeError        = "error"
	ShutdownOutcomeUnknown      = "unknown"
)

// restartCostBuckets span a fast restart (1 s) to a large pool's shutdown
// flush at the 600 s default grace period and beyond (30 min).
var restartCostBuckets = []float64{1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1200, 1800}

// OrderedUpdatePreflushesTotal counts planned pre-flushes by outcome:
// clean (dirty bytes fell under the floor, or the projected rest is short),
// plateau (dirty bytes stopped falling), timeout (the budget ran out),
// aborted (the update was cancelled, for example the primary was lost),
// error (a read or SET failed) and skipped (nothing was SET: the site did
// not answer, is not fenced, or its configured values cannot be read).
var OrderedUpdatePreflushesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_ordered_update_preflushes_total",
	Help: "Planned pre-flushes before an ordered update replaced a site's pod, by outcome (clean, plateau, timeout, aborted, error, skipped).",
}, []string{"namespace", "group", "site", "outcome"})

// OrderedUpdatePreflushDurationSeconds is how long each planned pre-flush
// that ran (every outcome but skipped) took.
var OrderedUpdatePreflushDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "bloodraven_ordered_update_preflush_duration_seconds",
	Help:    "Time a planned pre-flush ran.",
	Buckets: []float64{1, 5, 10, 20, 30, 60, 90, 120, 180, 240},
}, []string{"namespace", "group"})

// MySQLShutdownsTotal counts the mysql container shutdowns of managed
// pods the operator observed, by trigger and outcome. unknown is a pod
// that went away without a terminated mysql container in its last status
// (a force delete, a lost node).
var MySQLShutdownsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "bloodraven_mysql_shutdowns_total",
	Help: "mysql container shutdowns the operator observed, by trigger (pod_deleted, pod_failed, container_restart) and outcome (clean, grace_expired, killed, oom_killed, error, unknown).",
}, []string{"namespace", "group", "site", "trigger", "outcome"})

// MySQLShutdownDurationSeconds is the time from a pod's delete request to
// its mysql container's exit, the preStop hook included. Only pod deletes
// with both times known are observed.
var MySQLShutdownDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "bloodraven_mysql_shutdown_duration_seconds",
	Help:    "Delete request to mysql container exit, preStop included.",
	Buckets: restartCostBuckets,
}, []string{"namespace", "group", "site"})

// MySQLStartToReadySeconds is the time from a mysql container's start to
// its pod's next Ready transition: crash recovery, the start of mysqld up
// to listening, and the sidecar's health check. Scheduling, image pulls
// and init containers are not included.
var MySQLStartToReadySeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "bloodraven_mysql_start_to_ready_seconds",
	Help:    "mysql container start to the pod's next Ready transition.",
	Buckets: restartCostBuckets,
}, []string{"namespace", "group", "site"})

func registerRestartCostMetrics(reg prometheus.Registerer) {
	reg.MustRegister(OrderedUpdatePreflushesTotal, OrderedUpdatePreflushDurationSeconds,
		MySQLShutdownsTotal, MySQLShutdownDurationSeconds, MySQLStartToReadySeconds)
}

// ObserveOrderedUpdatePreflush records one planned pre-flush. A skipped
// pre-flush counts but has no duration: nothing ran.
func ObserveOrderedUpdatePreflush(namespace, group, site, outcome string, d time.Duration) {
	OrderedUpdatePreflushesTotal.WithLabelValues(namespace, group, site, outcome).Inc()
	if outcome == PreflushOutcomeSkipped {
		return
	}
	OrderedUpdatePreflushDurationSeconds.WithLabelValues(namespace, group).Observe(d.Seconds())
}

// alertedShutdownTriggers and alertedShutdownOutcomes are the series
// InitRestartCostSeries creates at zero: the ones the example alert
// BloodravenMySQLShutdownNotClean selects, so their first event is an
// increase.
var (
	alertedShutdownTriggers = []string{ShutdownTriggerPodDeleted, ShutdownTriggerPodFailed, ShutdownTriggerContainerRestart}
	alertedShutdownOutcomes = []string{ShutdownOutcomeGraceExpired, ShutdownOutcomeKilled, ShutdownOutcomeOOMKilled}
)

// InitRestartCostSeries creates a site's alerted restart-cost series at
// zero: the pre-flush timeout counter and the shutdown counters of the
// outcomes that mean mysqld did not finish its shutdown. The runner calls
// it for each site when it starts the group's manager.
func InitRestartCostSeries(namespace, group, site string) {
	OrderedUpdatePreflushesTotal.WithLabelValues(namespace, group, site, PreflushOutcomeTimeout)
	for _, trigger := range alertedShutdownTriggers {
		for _, outcome := range alertedShutdownOutcomes {
			MySQLShutdownsTotal.WithLabelValues(namespace, group, site, trigger, outcome)
		}
	}
}

// DeleteRestartCostSite removes every restart-cost series of a site, and
// the group's pre-flush duration histogram (it has no site label). It is
// called from DeleteSiteGauges, which the runner calls for every site
// when it stops the group's manager; InitRestartCostSeries creates the
// alerted series again when the next manager starts.
func DeleteRestartCostSite(namespace, group, site string) {
	id := SiteIdentity(namespace, group, site)
	OrderedUpdatePreflushesTotal.DeletePartialMatch(id)
	MySQLShutdownsTotal.DeletePartialMatch(id)
	MySQLShutdownDurationSeconds.DeletePartialMatch(id)
	MySQLStartToReadySeconds.DeletePartialMatch(id)
	OrderedUpdatePreflushDurationSeconds.DeleteLabelValues(namespace, group)
}

// ObserveMySQLShutdown records one observed mysql container shutdown.
// d is observed as the shutdown duration only when haveDuration is set.
func ObserveMySQLShutdown(namespace, group, site, trigger, outcome string, d time.Duration, haveDuration bool) {
	MySQLShutdownsTotal.WithLabelValues(namespace, group, site, trigger, outcome).Inc()
	if haveDuration {
		MySQLShutdownDurationSeconds.WithLabelValues(namespace, group, site).Observe(d.Seconds())
	}
}

// ObserveMySQLStartToReady records one mysql container's start-to-ready
// time.
func ObserveMySQLStartToReady(namespace, group, site string, d time.Duration) {
	MySQLStartToReadySeconds.WithLabelValues(namespace, group, site).Observe(d.Seconds())
}
