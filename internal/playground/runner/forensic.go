package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
	pglogs "github.com/shipstream/bloodraven/internal/playground/logs"
	pgmetrics "github.com/shipstream/bloodraven/internal/playground/metrics"
)

// Capture is the per-scenario forensic directory. Failure-only by
// default: the executor calls Persist() once a step returns an error,
// at which point all the snapshot helpers below dump their state to
// disk. On success, the directory is empty and removed.
type Capture struct {
	Dir string

	mu           sync.Mutex
	notes        []string
	measurements []string
	persisted    bool
}

// Note appends a structured line to the runner's scenario.log
// in-memory buffer. Safe to call from any goroutine.
func (c *Capture) Note(line string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.notes = append(c.notes, line)
}

// Measure records one measurement a scenario reports whether it passes or
// fails (a failover's RTO, say). Notes reach disk only with a failure's
// forensics; measurements are also carried on the Result, which the CLI
// prints under the scenario's PASS/FAIL line and WriteJUnit puts in the
// test case's system-out, so a passing CI run shows them.
func (c *Capture) Measure(line string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.measurements = append(c.measurements, line)
	c.notes = append(c.notes, "measured: "+line)
}

// Measurements returns a copy of the lines recorded with Measure, in order.
func (c *Capture) Measurements() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.measurements...)
}

// EnsureDir creates the capture directory lazily. Idempotent.
func (c *Capture) EnsureDir() error {
	if c.Dir == "" {
		return fmt.Errorf("capture: empty Dir")
	}
	return os.MkdirAll(c.Dir, 0o755)
}

// WriteFile writes a relative file under the capture dir.
func (c *Capture) WriteFile(name string, body []byte) error {
	if err := c.EnsureDir(); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(c.Dir, name), body, 0o644)
}

// Persist gathers cluster state into the capture dir. Best-effort:
// errors fetching individual artifacts are recorded in scenario.log
// rather than aborting capture.
func (c *Capture) Persist(ctx context.Context, k *pgkube.Client, namespace, operatorNamespace, fg string, scraper *pgmetrics.Scraper, tailers map[string]*pglogs.Tailer, failure string) error {
	c.mu.Lock()
	if c.persisted {
		c.mu.Unlock()
		return nil
	}
	c.persisted = true
	c.mu.Unlock()

	if err := c.EnsureDir(); err != nil {
		return err
	}

	if mfg, err := k.GetMFGNamed(ctx, namespace, fg); err == nil {
		if data, err := yaml.Marshal(mfg); err == nil {
			_ = c.WriteFile("cluster.yaml", data)
		} else {
			c.Note("failed to marshal MFG: " + err.Error())
		}
	} else {
		c.Note("failed to fetch MFG: " + err.Error())
	}

	if pods, err := k.Kubernetes.CoreV1().Pods(namespace).List(ctx, listOpts()); err == nil {
		if data, err := yaml.Marshal(pods); err == nil {
			_ = c.WriteFile("pods.yaml", data)
		}
		// A Job's pods (backup, restore, verification, cleanup) are gone by
		// the time the scenario's cleanup and the harness's collect step
		// run, and their failure is only in their containers' logs.
		for _, pod := range pods.Items {
			if pod.Labels[jobNameLabel] == "" {
				continue
			}
			for _, name := range jobPodContainers(pod.Spec) {
				logs, err := k.PodLogTailLines(ctx, namespace, pod.Name, name, jobLogTailLines)
				if err != nil {
					c.Note(fmt.Sprintf("failed to read logs of %s/%s: %v", pod.Name, name, err))
					continue
				}
				_ = c.WriteFile(sanitizeLogFilename("job-"+pod.Name+"-"+name)+".log", logs)
			}
		}
	} else {
		c.Note("failed to list pods: " + err.Error())
	}

	if events, err := k.RecentEvents(ctx, namespace, 200); err == nil {
		if data, err := yaml.Marshal(events); err == nil {
			_ = c.WriteFile("events.yaml", data)
		}
	} else {
		c.Note("failed to list events: " + err.Error())
	}

	// A production-shaped install runs the operator in its own namespace;
	// its pods and events (a crash loop, an eviction) are part of the story.
	if operatorNamespace != "" && operatorNamespace != namespace {
		if pods, err := k.Kubernetes.CoreV1().Pods(operatorNamespace).List(ctx, listOpts()); err == nil {
			if data, err := yaml.Marshal(pods); err == nil {
				_ = c.WriteFile("operator-pods.yaml", data)
			}
		} else {
			c.Note("failed to list operator pods: " + err.Error())
		}
		if events, err := k.RecentEvents(ctx, operatorNamespace, 200); err == nil {
			if data, err := yaml.Marshal(events); err == nil {
				_ = c.WriteFile("operator-events.yaml", data)
			}
		} else {
			c.Note("failed to list operator events: " + err.Error())
		}
	}

	if scraper != nil {
		if snap, err := scraper.Scrape(ctx); err == nil {
			_ = c.WriteFile("metrics.txt", snap.Raw)
		} else {
			c.Note("failed to scrape metrics: " + err.Error())
		}
	}

	for label, tail := range tailers {
		ms := tail.Snapshot()
		buf := make([]byte, 0, 64*1024)
		for _, m := range ms {
			buf = append(buf, []byte(m.Time.Format("2006-01-02T15:04:05Z07:00"))...)
			buf = append(buf, ' ')
			buf = append(buf, []byte(m.Line)...)
			buf = append(buf, '\n')
		}
		// Tailer labels are component keys like "sidecar:iad" / "mysql:pdx".
		// The ':' is illegal in a filename on NTFS and is rejected by
		// actions/upload-artifact, which would fail the whole forensics
		// upload (and hide every other capture in the dir). Sanitize to a
		// filesystem- and artifact-safe name.
		_ = c.WriteFile(sanitizeLogFilename(label)+".log", buf)
	}

	c.mu.Lock()
	notes := append([]string{}, c.notes...)
	c.mu.Unlock()
	scenarioLog := make([]byte, 0, 4096)
	for _, n := range notes {
		scenarioLog = append(scenarioLog, []byte(n)...)
		scenarioLog = append(scenarioLog, '\n')
	}
	_ = c.WriteFile("scenario.log", scenarioLog)

	if failure != "" {
		_ = c.WriteFile("failure.txt", []byte(failure+"\n"))
	}
	return nil
}

func listOpts() metav1ListOpts { return metav1ListOpts{} }

// jobNameLabel marks a pod that a Job created.
const jobNameLabel = "batch.kubernetes.io/job-name"

// jobLogTailLines bounds each Job container's captured log.
const jobLogTailLines int64 = 2000

// jobPodContainers names every container of a Job pod, init containers
// first, in the order they run.
func jobPodContainers(spec corev1.PodSpec) []string {
	names := make([]string, 0, len(spec.InitContainers)+len(spec.Containers))
	for _, c := range spec.InitContainers {
		names = append(names, c.Name)
	}
	for _, c := range spec.Containers {
		names = append(names, c.Name)
	}
	return names
}

// sanitizeLogFilename maps a tailer component label (e.g. "sidecar:iad")
// to a filename component that is safe on all filesystems and accepted
// by actions/upload-artifact. The blocked set mirrors the characters
// upload-artifact rejects (" : < > | * ? \r \n) plus the path
// separators; all are collapsed to '-'.
func sanitizeLogFilename(label string) string {
	repl := func(r rune) rune {
		switch r {
		case ':', '"', '<', '>', '|', '*', '?', '/', '\\', '\r', '\n':
			return '-'
		default:
			return r
		}
	}
	return strings.Map(repl, label)
}
