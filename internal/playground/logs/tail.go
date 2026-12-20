// Package logs streams a pod container's logs into a ring-buffered
// matcher so scenarios can wait for documented msg= lines from the
// public log contract (site/content/docs/8.observability/7.log-schema.md).
package logs

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
)

// Source identifies the pod and container a Tailer is attached to.
type Source struct {
	Namespace string
	Pod       string
	Container string
	// SinceTime, when non-zero, is forwarded to the kube API as
	// PodLogOptions.SinceTime so the stream skips lines emitted
	// before that moment. Used by the runner to scope each
	// scenario's tailer to its own start time, preventing log lines
	// from prior scenarios from contaminating the ring buffer.
	SinceTime time.Time
	// Resolve, when set, names the pod to follow and is called before
	// every (re)connect, so the tailer follows its component to a
	// replacement pod (an operator kill, a rolled site pod) instead of
	// retrying the deleted one. Pod is then only the fallback while
	// Resolve fails before any pod was followed.
	Resolve func(ctx context.Context) (string, error)
}

// Match is one line that satisfied a pattern, with the time the line
// was observed (not parsed from the line itself).
type Match struct {
	Time time.Time
	Line string
}

// Tailer streams a single container's logs. Lines are buffered into
// a ring; matchers block until a line satisfying their predicate
// arrives or the context expires.
type Tailer struct {
	Source Source

	mu   sync.Mutex
	cond *sync.Cond
	// ring holds the newest cap lines; once full it is circular, with
	// the oldest line at start. total counts every line ever appended,
	// so line n (0-based, in append order) is in the ring while
	// n >= total-len(ring): Wait keeps its place by that number, which
	// does not shift when the ring drops its oldest line.
	ring  []Match
	start int
	total uint64
	cap   int
	done  bool
	err   error

	// Owned by the run goroutine: the pod being followed, the newest
	// line timestamp read from it and how many lines carried exactly that
	// timestamp. A reconnect to the same pod replays from lastTS, and
	// those lines are skipped instead of appended twice.
	pod    string
	lastTS time.Time
	atLast int
}

// New creates a Tailer with a ring buffer of capacity cap.
func New(src Source, cap int) *Tailer {
	if cap <= 0 {
		cap = 4096
	}
	t := &Tailer{Source: src, cap: cap}
	t.cond = sync.NewCond(&t.mu)
	return t
}

// Snapshot returns a copy of the ring buffer. Used by forensic
// capture to emit the last N matched lines.
func (t *Tailer) Snapshot() []Match {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]Match, 0, len(t.ring))
	out = append(out, t.ring[t.start:]...)
	return append(out, t.ring[:t.start]...)
}

// line returns line n by its append number; the caller holds t.mu and
// checks that it is still in the ring.
func (t *Tailer) line(n uint64) Match {
	i := int(n - (t.total - uint64(len(t.ring))))
	return t.ring[(t.start+i)%len(t.ring)]
}

// Start opens a streaming log read on the source pod and feeds lines
// into the ring buffer. Returns immediately; cancel ctx to stop.
//
// On EOF (pod restart, e.g. after operator-kill), Start retries the
// stream every second until ctx is done. Lines are timestamped with
// the kubelet's server-side timestamp (PodLogOptions.Timestamps=true)
// so callers' Wait(since=...) filtering reflects the *emission* time
// of the log line, not when our reader happened to drain it. Without
// server-side timestamps, backlog lines appended to the ring during
// initial buffering would be tagged with time.Now() and could falsely
// satisfy a Wait whose `since` predates the inject step.
func (t *Tailer) Start(ctx context.Context, k *pgkube.Client) {
	go t.run(ctx, k)
}

func (t *Tailer) run(ctx context.Context, k *pgkube.Client) {
	for {
		if ctx.Err() != nil {
			t.markDone(ctx.Err())
			return
		}
		var err error
		if pod := t.resolvePod(ctx); pod != "" {
			err = t.readOne(ctx, k, pod)
		}
		if err != nil && ctx.Err() != nil {
			t.markDone(ctx.Err())
			return
		}
		// Brief backoff on restart so we do not hammer the API
		// server when the pod is bouncing.
		select {
		case <-ctx.Done():
			t.markDone(ctx.Err())
			return
		case <-time.After(time.Second):
		}
	}
}

// resolvePod returns the pod to read next, or "" when there is none yet.
// Switching to another pod forgets the replay position of the previous
// one: the new pod's lines are all new.
func (t *Tailer) resolvePod(ctx context.Context) string {
	pod := t.pod
	if t.Source.Resolve != nil {
		if p, err := t.Source.Resolve(ctx); err == nil && p != "" {
			pod = p
		}
	}
	if pod == "" {
		pod = t.Source.Pod
	}
	if pod != t.pod {
		t.pod = pod
		t.lastTS = time.Time{}
		t.atLast = 0
	}
	return pod
}

func (t *Tailer) markDone(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.done = true
	t.err = err
	t.cond.Broadcast()
}

func (t *Tailer) readOne(ctx context.Context, k *pgkube.Client, pod string) error {
	opts := &corev1.PodLogOptions{
		Container:  t.Source.Container,
		Follow:     true,
		Timestamps: true,
	}
	since := t.Source.SinceTime
	if t.lastTS.After(since) {
		// A reconnect to the same pod (EOF, or a kubelet whose follow
		// ends at once when it cannot watch the file) resumes at the last
		// line read. SinceTime has second precision, so feed skips the
		// lines it already appended.
		since = t.lastTS
	}
	if !since.IsZero() {
		opts.SinceTime = &metav1.Time{Time: since}
	}
	req := k.Kubernetes.CoreV1().Pods(t.Source.Namespace).GetLogs(pod, opts)
	stream, err := req.Stream(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()
	return t.feed(ctx, stream)
}

// feed appends the timestamped lines of one log stream, skipping the ones
// an earlier stream of the same pod already appended.
func (t *Tailer) feed(ctx context.Context, stream io.Reader) error {
	skipAtLast := t.atLast
	r := bufio.NewReader(stream)
	for {
		line, err := r.ReadString('\n')
		if line != "" {
			ts, body, stamped := splitTimestamp(trimNewline(line))
			switch {
			case !stamped:
				// time.Now() stands in for a prefix that did not parse. It
				// is not a position in the pod's log: taken as one it runs
				// ahead of the kubelet's clock, and the lines that follow
				// would be skipped as already read. Such a line is kept
				// (a replay appends it again) and moves nothing.
				t.append(Match{Time: ts, Line: body})
			case !t.lastTS.IsZero() && ts.Before(t.lastTS):
			case ts.Equal(t.lastTS) && skipAtLast > 0:
				skipAtLast--
			default:
				if ts.Equal(t.lastTS) {
					t.atLast++
				} else {
					t.lastTS, t.atLast = ts, 1
				}
				t.append(Match{Time: ts, Line: body})
			}
		}
		if err != nil {
			if err == io.EOF || ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read log line: %w", err)
		}
	}
}

func trimNewline(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}

// splitTimestamp parses the kubelet-prepended RFC3339Nano timestamp
// from `<ts> <body>`. Falls back to time.Now() and the unmodified
// line if the prefix is malformed (defensive: the kubelet's format
// is documented but a future server quirk shouldn't drop log lines
// on the floor). stamped reports whether the prefix parsed.
func splitTimestamp(s string) (ts time.Time, body string, stamped bool) {
	sp := strings.IndexByte(s, ' ')
	if sp <= 0 {
		return time.Now(), s, false
	}
	ts, err := time.Parse(time.RFC3339Nano, s[:sp])
	if err != nil {
		return time.Now(), s, false
	}
	return ts, s[sp+1:], true
}

func (t *Tailer) append(m Match) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.ring) == t.cap {
		t.ring[t.start] = m
		t.start = (t.start + 1) % t.cap
	} else {
		t.ring = append(t.ring, m)
	}
	t.total++
	t.cond.Broadcast()
}
