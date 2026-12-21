//go:build tenantbench

package controller

// Measurement plumbing for TestTenantSweepBench: API request counting at
// the transport, cache read counting at the reconciler's client, the
// informer observer of tenant status, the work-queue quiescence barrier,
// and process CPU, allocation and CPU-profile capture. See
// test/TENANT_SWEEP_BENCH.md for what each number means.
//
// countingClient keeps its name from the plan; every other identifier
// starts with "bench" so the CPU profile attribution can recognise harness
// frames. countingClient's frames are deliberately not harness frames: it
// is a pass-through, and the cache work beneath it is the operator's.

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"os/exec"
	"runtime/metrics"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	dto "github.com/prometheus/client_model/go"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// ---------------------------------------------------------------------------
// API requests, counted at the transport of the operator's rest.Config
// ---------------------------------------------------------------------------

// benchAPIKey classifies one API request.
type benchAPIKey struct {
	Verb        string `json:"verb"`
	Resource    string `json:"resource"`
	Subresource string `json:"subresource,omitempty"`
	Status      string `json:"status"`
}

type benchAPIStat struct {
	count     atomic.Int64
	reqBytes  atomic.Int64
	respBytes atomic.Int64
}

// benchAPICount is one row of an API counter snapshot.
type benchAPICount struct {
	benchAPIKey
	Count         int64 `json:"count"`
	RequestBytes  int64 `json:"requestBytes"`
	ResponseBytes int64 `json:"responseBytes"`
}

// benchAPICounter counts every request the operator's manager sends, by
// verb, resource, subresource and status class, with request and response
// body bytes. Watch response bytes accrue while the watch streams, so a
// window delta includes the watch events delivered inside it.
type benchAPICounter struct {
	mu    sync.Mutex
	stats map[benchAPIKey]*benchAPIStat
}

func benchNewAPICounter() *benchAPICounter {
	return &benchAPICounter{stats: map[benchAPIKey]*benchAPIStat{}}
}

func (c *benchAPICounter) stat(k benchAPIKey) *benchAPIStat {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats[k]
	if s == nil {
		s = &benchAPIStat{}
		c.stats[k] = s
	}
	return s
}

// wrap is a rest.Config WrapTransport.
func (c *benchAPICounter) wrap(rt http.RoundTripper) http.RoundTripper {
	return benchRoundTripper{next: rt, counter: c}
}

type benchRoundTripper struct {
	next    http.RoundTripper
	counter *benchAPICounter
}

func (b benchRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	verb, resource, sub := benchClassifyRequest(req)
	resp, err := b.next.RoundTrip(req)
	status := "error"
	if err == nil {
		status = fmt.Sprintf("%dxx", resp.StatusCode/100)
	}
	s := b.counter.stat(benchAPIKey{Verb: verb, Resource: resource, Subresource: sub, Status: status})
	s.count.Add(1)
	if req.ContentLength > 0 {
		s.reqBytes.Add(req.ContentLength)
	}
	if err == nil && resp.Body != nil {
		resp.Body = &benchCountingBody{ReadCloser: resp.Body, n: &s.respBytes}
	}
	return resp, err
}

type benchCountingBody struct {
	io.ReadCloser
	n *atomic.Int64
}

func (b *benchCountingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.n.Add(int64(n))
	return n, err
}

// benchClassifyRequest maps a request to its Kubernetes verb, resource and
// subresource from the URL, as the API server's request info does.
func benchClassifyRequest(req *http.Request) (verb, resource, sub string) {
	segs := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	switch {
	case len(segs) >= 2 && segs[0] == "api":
		segs = segs[2:]
	case len(segs) >= 3 && segs[0] == "apis":
		segs = segs[3:]
	default:
		return strings.ToLower(req.Method), req.URL.Path, ""
	}
	name := ""
	if len(segs) >= 3 && segs[0] == "namespaces" {
		segs = segs[2:]
	}
	if len(segs) > 0 {
		resource = segs[0]
	}
	if len(segs) > 1 {
		name = segs[1]
	}
	if len(segs) > 2 {
		sub = segs[2]
	}
	switch req.Method {
	case http.MethodGet:
		switch {
		case req.URL.Query().Get("watch") == "true" || req.URL.Query().Get("watch") == "1":
			verb = "watch"
		case name != "":
			verb = "get"
		default:
			verb = "list"
		}
	case http.MethodPost:
		verb = "create"
	case http.MethodPut:
		verb = "update"
	case http.MethodPatch:
		verb = "patch"
	case http.MethodDelete:
		verb = "delete"
		if name == "" {
			verb = "deletecollection"
		}
	default:
		verb = strings.ToLower(req.Method)
	}
	return verb, resource, sub
}

// snapshot returns the current totals, sorted.
func (c *benchAPICounter) snapshot() []benchAPICount {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]benchAPICount, 0, len(c.stats))
	for k, s := range c.stats {
		out = append(out, benchAPICount{benchAPIKey: k, Count: s.count.Load(), RequestBytes: s.reqBytes.Load(), ResponseBytes: s.respBytes.Load()})
	}
	benchSortAPI(out)
	return out
}

func benchSortAPI(rows []benchAPICount) {
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i].benchAPIKey, rows[j].benchAPIKey
		if a.Resource != b.Resource {
			return a.Resource < b.Resource
		}
		if a.Subresource != b.Subresource {
			return a.Subresource < b.Subresource
		}
		if a.Verb != b.Verb {
			return a.Verb < b.Verb
		}
		return a.Status < b.Status
	})
}

// benchAPIDelta returns end minus start, dropping rows that did not move.
func benchAPIDelta(start, end []benchAPICount) []benchAPICount {
	base := map[benchAPIKey]benchAPICount{}
	for _, r := range start {
		base[r.benchAPIKey] = r
	}
	var out []benchAPICount
	for _, r := range end {
		b := base[r.benchAPIKey]
		d := benchAPICount{benchAPIKey: r.benchAPIKey, Count: r.Count - b.Count,
			RequestBytes: r.RequestBytes - b.RequestBytes, ResponseBytes: r.ResponseBytes - b.ResponseBytes}
		if d.Count != 0 || d.ResponseBytes != 0 {
			out = append(out, d)
		}
	}
	benchSortAPI(out)
	return out
}

// ---------------------------------------------------------------------------
// Cache reads, counted at the reconciler's client
// ---------------------------------------------------------------------------

// benchClientStats counts the reconciler's reads by object type.
type benchClientStats struct {
	mu   sync.Mutex
	gets map[string]int64
	// lists are namespace-wide (no field selector); indexedLists go
	// through a cache index.
	lists        map[string]int64
	indexedLists map[string]int64
	// listItems is the number of objects Lists returned: each one is a
	// deep copy out of the cache.
	listItems map[string]int64
}

func benchNewClientStats() *benchClientStats {
	return &benchClientStats{gets: map[string]int64{}, lists: map[string]int64{}, indexedLists: map[string]int64{}, listItems: map[string]int64{}}
}

// benchClientCounts is a snapshot of benchClientStats.
type benchClientCounts struct {
	Gets         map[string]int64 `json:"gets"`
	Lists        map[string]int64 `json:"namespaceWideLists"`
	IndexedLists map[string]int64 `json:"indexedLists"`
	ListItems    map[string]int64 `json:"listItems"`
}

func (s *benchClientStats) snapshot() benchClientCounts {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := func(m map[string]int64) map[string]int64 {
		out := make(map[string]int64, len(m))
		for k, v := range m {
			out[k] = v
		}
		return out
	}
	return benchClientCounts{Gets: cp(s.gets), Lists: cp(s.lists), IndexedLists: cp(s.indexedLists), ListItems: cp(s.listItems)}
}

func benchMapDelta(start, end map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for k, v := range end {
		if d := v - start[k]; d != 0 {
			out[k] = d
		}
	}
	return out
}

func (c benchClientCounts) sub(base benchClientCounts) benchClientCounts {
	return benchClientCounts{
		Gets:         benchMapDelta(base.Gets, c.Gets),
		Lists:        benchMapDelta(base.Lists, c.Lists),
		IndexedLists: benchMapDelta(base.IndexedLists, c.IndexedLists),
		ListItems:    benchMapDelta(base.ListItems, c.ListItems),
	}
}

func benchSum(m map[string]int64) int64 {
	var n int64
	for _, v := range m {
		n += v
	}
	return n
}

// countingClient wraps the reconciler's client and counts its cache reads:
// Gets, namespace-wide Lists, indexed Lists, and the items Lists return.
// Writes (Status().Patch, Patch) pass through and are counted at the
// transport instead.
type countingClient struct {
	client.Client
	stats *benchClientStats
}

func benchTypeName(obj any) string {
	name := fmt.Sprintf("%T", obj)
	return strings.TrimPrefix(name[strings.LastIndex(name, ".")+1:], "*")
}

func (c *countingClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.stats.mu.Lock()
	c.stats.gets[benchTypeName(obj)]++
	c.stats.mu.Unlock()
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *countingClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	err := c.Client.List(ctx, list, opts...)
	var lo client.ListOptions
	lo.ApplyOptions(opts)
	kind := benchTypeName(list)
	items := int64(0)
	if err == nil {
		items = int64(meta.LenList(list))
	}
	c.stats.mu.Lock()
	if lo.FieldSelector != nil && !lo.FieldSelector.Empty() {
		c.stats.indexedLists[kind]++
	} else {
		c.stats.lists[kind]++
	}
	c.stats.listItems[kind] += items
	c.stats.mu.Unlock()
	return err
}

// ---------------------------------------------------------------------------
// Tenant status observer, on the manager's own MysqlDatabase informer
// ---------------------------------------------------------------------------

type benchTrack struct {
	name          string
	ready         bool
	phase         v1beta1.MysqlDatabasePhase
	activeSite    string
	message       string
	readyAtStart  bool
	leftReady     bool
	notReadySince time.Time
	completedAt   time.Time
}

// benchObserver records every Ready and phase transition of every tenant
// with a timestamp, keyed by UID, from informer events (no extra API
// load). Inside the measured window it also tracks completion of the
// scenario's expected tenants.
type benchObserver struct {
	mu     sync.Mutex
	byUID  map[types.UID]*benchTrack
	byName map[string]types.UID
	// latest is the last object each tenant's informer event carried (the
	// cache's own, never mutated), for recheck.
	latest map[string]*v1beta1.MysqlDatabase

	measuring   bool
	windowStart time.Time
	// expected names the tenants the scenario waits for; complete is the
	// predicate each must satisfy.
	expected map[string]bool
	complete func(*v1beta1.MysqlDatabase) bool
	done     map[string]time.Time
	// readyOn is the convergence predicate of the harness that measured
	// the "before" commit (5f0aca8f): Ready on the target site, without a
	// receipt. readyOnDone records when each expected tenant first met it,
	// and readyOnly the (tenant, receipt) pairs where it held and complete
	// did not, judged at close against the final predicate.
	readyOn     func(*v1beta1.MysqlDatabase) bool
	readyOnDone map[string]time.Time
	readyOnly   map[string]*v1beta1.MysqlDatabase

	notReady              int
	maxNotReady           int
	readyFalseTransitions int
	leftReadyUnique       int
	phaseTransitions      map[string]int
	notReadyTotal         time.Duration
}

func benchNewObserver() *benchObserver {
	return &benchObserver{byUID: map[types.UID]*benchTrack{}, byName: map[string]types.UID{}, latest: map[string]*v1beta1.MysqlDatabase{},
		phaseTransitions: map[string]int{}}
}

// handler is the informer event handler.
func (o *benchObserver) handler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { o.benchObserve(obj) },
		UpdateFunc: func(_, obj any) { o.benchObserve(obj) },
	}
}

func benchIsReady(mdb *v1beta1.MysqlDatabase) bool {
	if mdb.Status.Phase != v1beta1.MysqlDatabasePhaseReady || mdb.Status.ObservedGeneration != mdb.Generation {
		return false
	}
	for _, c := range mdb.Status.Conditions {
		if c.Type == v1beta1.ConditionReady {
			return c.Status == metav1.ConditionTrue
		}
	}
	return false
}

func (o *benchObserver) benchObserve(obj any) {
	mdb, ok := obj.(*v1beta1.MysqlDatabase)
	if !ok {
		return
	}
	now := time.Now()
	ready := benchIsReady(mdb)
	key := benchObservedKey(mdb.Namespace, mdb.Name)
	o.mu.Lock()
	defer o.mu.Unlock()
	tr := o.byUID[mdb.UID]
	if tr == nil {
		// A tenant first seen inside the window (a cold start's initial
		// list) starts there in the state it is first seen in.
		tr = &benchTrack{name: key, ready: ready, phase: mdb.Status.Phase, readyAtStart: ready}
		o.byUID[mdb.UID] = tr
		o.byName[key] = mdb.UID
		if !ready {
			o.notReady++
			tr.notReadySince = now
			o.maxNotReady = max(o.maxNotReady, o.notReady)
		}
	} else {
		if o.measuring && tr.phase != mdb.Status.Phase {
			o.phaseTransitions[fmt.Sprintf("%s->%s", benchPhaseName(tr.phase), benchPhaseName(mdb.Status.Phase))]++
		}
		switch {
		case tr.ready && !ready:
			o.notReady++
			tr.notReadySince = now
			if o.measuring {
				o.readyFalseTransitions++
				o.maxNotReady = max(o.maxNotReady, o.notReady)
				if tr.readyAtStart && !tr.leftReady {
					tr.leftReady = true
					o.leftReadyUnique++
				}
			}
		case !tr.ready && ready:
			o.notReady--
			if o.measuring {
				o.notReadyTotal += now.Sub(benchLater(tr.notReadySince, o.windowStart))
			}
			tr.notReadySince = time.Time{}
		}
		tr.ready, tr.phase = ready, mdb.Status.Phase
	}
	tr.activeSite, tr.message = mdb.Status.ActiveSite, mdb.Status.Message
	o.latest[key] = mdb
	if !o.measuring || !o.expected[key] {
		return
	}
	complete := o.complete(mdb)
	if tr.completedAt.IsZero() && complete {
		tr.completedAt = now
		o.done[key] = now
	}
	if o.readyOn != nil && o.readyOn(mdb) {
		if _, seen := o.readyOnDone[key]; !seen {
			o.readyOnDone[key] = now
		}
		// Keep the first such object, unless the one kept has since
		// turned out to meet the predicate (the recheck race).
		if prev, kept := o.readyOnly[key]; !complete && (!kept || o.complete(prev)) {
			o.readyOnly[key] = mdb
		}
	}
}

// benchObservedKey is how the observer names a tenant: namespace/name, or
// the bare name of an object without a namespace (the observer's unit
// test). Multi-group cases put each group in its own namespace, and the
// tenant names repeat across them.
func benchObservedKey(namespace, name string) string {
	if namespace == "" {
		return name
	}
	return namespace + "/" + name
}

// recheck evaluates the completion predicate again on every expected
// tenant's latest object, after an input of the predicate the objects do
// not carry changed (the target receipt, set after a group status write).
// A tenant that already met it is recorded as completing now: at most the
// time between the write's acknowledgement and this call late.
func (o *benchObserver) recheck() {
	now := time.Now()
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.measuring {
		return
	}
	for name := range o.expected {
		if _, ok := o.done[name]; ok {
			continue
		}
		if mdb := o.latest[name]; mdb != nil && o.complete(mdb) {
			o.done[name] = now
			if tr := o.byUID[mdb.UID]; tr != nil {
				tr.completedAt = now
			}
		}
	}
}

func benchPhaseName(p v1beta1.MysqlDatabasePhase) string {
	if p == "" {
		return "None"
	}
	return string(p)
}

func benchLater(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// start opens the measured window: every tenant's current Ready state is
// its starting state, and the scenario's expected tenants are reset.
//
// readyOn, when set, is the 5f0aca8f harness's weaker convergence predicate
// for the same scenario; the window reports when it was met and whether
// it ever held without complete, so before and after compare.
func (o *benchObserver) start(at time.Time, expected []string, complete, readyOn func(*v1beta1.MysqlDatabase) bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.measuring, o.windowStart = true, at
	o.expected = map[string]bool{}
	for _, name := range expected {
		o.expected[name] = true
	}
	o.complete, o.readyOn = complete, readyOn
	o.done = map[string]time.Time{}
	o.readyOnDone, o.readyOnly = map[string]time.Time{}, map[string]*v1beta1.MysqlDatabase{}
	o.readyFalseTransitions, o.leftReadyUnique, o.notReadyTotal = 0, 0, 0
	o.phaseTransitions = map[string]int{}
	o.maxNotReady = o.notReady
	for _, tr := range o.byUID {
		tr.readyAtStart, tr.leftReady, tr.completedAt = tr.ready, false, time.Time{}
	}
}

// completed reports how many expected tenants have completed.
func (o *benchObserver) completed() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.done)
}

// lastCompletion is the latest completion time, or zero.
func (o *benchObserver) lastCompletion() time.Time {
	o.mu.Lock()
	defer o.mu.Unlock()
	var last time.Time
	for _, at := range o.done {
		last = benchLater(at, last)
	}
	return last
}

// incomplete returns up to limit expected tenants that have not completed,
// with their current phase and message, for diagnostics.
func (o *benchObserver) incomplete(limit int) []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []string
	names := make([]string, 0, len(o.expected))
	for name := range o.expected {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if _, ok := o.done[name]; ok {
			continue
		}
		if len(out) == limit {
			break
		}
		if tr := o.byUID[o.byName[name]]; tr != nil {
			out = append(out, fmt.Sprintf("%s phase=%s ready=%t activeSite=%s: %s", name, benchPhaseName(tr.phase), tr.ready, tr.activeSite, tr.message))
		} else {
			out = append(out, name+": not observed")
		}
	}
	return out
}

// expectedRelapsed counts the expected tenants that completed during the
// window but whose latest observed object no longer meets the completion
// predicate (evaluated again now, with its final inputs): one that left
// Ready again, or stayed Ready but lost its receipt, ends the window
// incorrect. Completion times stay historical; correctness at the close is
// judged on the latest state only.
func (o *benchObserver) expectedRelapsed() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.expectedRelapsedLocked()
}

// expectedRelapsedLocked is expectedRelapsed with o.mu held: stop computes
// it in the same critical section that closes the window, so a receipt
// lost between the check and the close cannot go unseen.
func (o *benchObserver) expectedRelapsedLocked() int {
	n := 0
	for name := range o.expected {
		if _, done := o.done[name]; !done {
			continue // counted as never completed
		}
		if mdb := o.latest[name]; mdb == nil || !o.complete(mdb) {
			n++
		}
	}
	return n
}

// benchStatusStats is the observer's account of the window.
type benchStatusStats struct {
	Expected              int     `json:"expectedTenants"`
	Completed             int     `json:"completedTenants"`
	CompletionP50         float64 `json:"completionP50Seconds"`
	CompletionP95         float64 `json:"completionP95Seconds"`
	CompletionP99         float64 `json:"completionP99Seconds"`
	CompletionMax         float64 `json:"completionMaxSeconds"`
	LeftReadyUnique       int     `json:"previouslyReadyTenantsThatLeftReady"`
	ReadyFalseTransitions int     `json:"readyFalseTransitions"`
	MaxNotReady           int     `json:"maxSimultaneouslyNotReady"`
	NotReadySeconds       float64 `json:"tenantSecondsNotReady"`
	NotReadyAtEnd         int     `json:"notReadyAtEnd"`
	// RelapsedAtEnd counts expected tenants that completed but whose
	// latest object no longer met the completion predicate at the close.
	RelapsedAtEnd    int            `json:"relapsedAtEnd"`
	PhaseTransitions map[string]int `json:"phaseTransitions"`
	// ReadyOnSiteLastSeconds is when the last expected tenant first met
	// the 5f0aca8f harness's predicate (Ready on the target site, receipt
	// not required); 0 when the scenario has none. ReadyWithoutReceipt
	// counts expected tenants observed meeting it while their receipt was
	// not the final authority's: 0 means both predicates were met in the
	// same informer event for every tenant, so times compare directly with
	// the "before" results.
	ReadyOnSiteLastSeconds float64 `json:"readyOnSiteLastSeconds,omitempty"`
	ReadyWithoutReceipt    int     `json:"readyWithoutReceipt"`
	// ReadyWithoutReceiptSamples names up to 10 of them with the receipt
	// they carried.
	ReadyWithoutReceiptSamples []string `json:"readyWithoutReceiptSamples,omitempty"`
}

// stop closes the window at end and returns its statistics.
func (o *benchObserver) stop(end time.Time) benchStatusStats {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.measuring = false
	var completions []float64
	for _, at := range o.done {
		completions = append(completions, at.Sub(o.windowStart).Seconds())
	}
	slices.Sort(completions)
	notReadyTotal := o.notReadyTotal
	notReadyAtEnd := 0
	for _, tr := range o.byUID {
		if !tr.ready {
			notReadyAtEnd++
			notReadyTotal += end.Sub(benchLater(tr.notReadySince, o.windowStart))
		}
	}
	var readyOnLast time.Time
	for _, at := range o.readyOnDone {
		readyOnLast = benchLater(at, readyOnLast)
	}
	// A pair recorded while the target receipt was still being published
	// (the recheck race) meets the final predicate and is not counted.
	var readyOnly []string
	for name, mdb := range o.readyOnly {
		if !o.complete(mdb) {
			readyOnly = append(readyOnly, fmt.Sprintf("%s (verifiedEpoch %q)", name, mdb.Status.VerifiedEpoch))
		}
	}
	slices.Sort(readyOnly)
	st := benchStatusStats{
		Expected:              len(o.expected),
		Completed:             len(o.done),
		CompletionP50:         benchPercentile(completions, 0.50),
		CompletionP95:         benchPercentile(completions, 0.95),
		CompletionP99:         benchPercentile(completions, 0.99),
		CompletionMax:         benchPercentile(completions, 1),
		LeftReadyUnique:       o.leftReadyUnique,
		ReadyFalseTransitions: o.readyFalseTransitions,
		MaxNotReady:           o.maxNotReady,
		NotReadySeconds:       notReadyTotal.Seconds(),
		NotReadyAtEnd:         notReadyAtEnd,
		RelapsedAtEnd:         o.expectedRelapsedLocked(),
		PhaseTransitions:      o.phaseTransitions,
		ReadyWithoutReceipt:   len(readyOnly),
	}
	if !readyOnLast.IsZero() {
		st.ReadyOnSiteLastSeconds = readyOnLast.Sub(o.windowStart).Seconds()
	}
	st.ReadyWithoutReceiptSamples = readyOnly[:min(len(readyOnly), 10)]
	return st
}

// benchPercentile is the nearest-rank percentile of sorted values.
func benchPercentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[min(max(rank, 0), len(sorted)-1)]
}

// ---------------------------------------------------------------------------
// Work-queue quiescence, from the controller-runtime metrics registry
// ---------------------------------------------------------------------------

const benchControllerName = "mysqldatabase"

// benchQueueState is the MysqlDatabase controller's queue and worker state.
type benchQueueState struct {
	Depth          float64
	ReconcileTotal float64
	ActiveWorkers  float64
}

// benchReadQueue reads the controller's work-queue depth (ready items,
// every priority), reconcile total (every result) and active workers.
// The registry is process-global and outlives each manager: callers
// subtract the depth a stopped manager's queue left behind.
func benchReadQueue() (benchQueueState, error) {
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		return benchQueueState{}, err
	}
	var st benchQueueState
	for _, f := range families {
		var target *float64
		switch f.GetName() {
		case "workqueue_depth":
			target = &st.Depth
		case "controller_runtime_reconcile_total":
			target = &st.ReconcileTotal
		case "controller_runtime_active_workers":
			target = &st.ActiveWorkers
		default:
			continue
		}
		for _, m := range f.GetMetric() {
			if !benchHasLabel(m, benchControllerName) {
				continue
			}
			switch {
			case m.GetGauge() != nil:
				*target += m.GetGauge().GetValue()
			case m.GetCounter() != nil:
				*target += m.GetCounter().GetValue()
			}
		}
	}
	return st, nil
}

func benchHasLabel(m *dto.Metric, controller string) bool {
	for _, l := range m.GetLabel() {
		if (l.GetName() == "controller" || l.GetName() == "name") && l.GetValue() == controller {
			return true
		}
	}
	return false
}

// benchWaitQuiescent waits until the queue is empty, no worker is active
// and the reconcile total has not moved for window. It returns the time it
// last saw activity. depthOffset is the depth stopped managers left in the
// shared gauge.
func benchWaitQuiescent(ctx context.Context, depthOffset float64, window, timeout time.Duration, progress func(benchQueueState)) (time.Time, error) {
	deadline := time.Now().Add(timeout)
	lastActivity := time.Now()
	var last benchQueueState
	first := true
	nextProgress := time.Now().Add(30 * time.Second)
	for {
		st, err := benchReadQueue()
		if err != nil {
			return lastActivity, err
		}
		now := time.Now()
		if st.Depth-depthOffset > 0 || st.ActiveWorkers > 0 || (!first && st.ReconcileTotal != last.ReconcileTotal) {
			lastActivity = now
		}
		first, last = false, st
		if now.Sub(lastActivity) >= window {
			return lastActivity, nil
		}
		if now.After(deadline) {
			return lastActivity, fmt.Errorf("not quiescent after %s: depth %.0f, active workers %.0f, reconciles %.0f",
				timeout, st.Depth-depthOffset, st.ActiveWorkers, st.ReconcileTotal)
		}
		if progress != nil && now.After(nextProgress) {
			progress(benchQueueState{Depth: st.Depth - depthOffset, ReconcileTotal: st.ReconcileTotal, ActiveWorkers: st.ActiveWorkers})
			nextProgress = now.Add(30 * time.Second)
		}
		select {
		case <-ctx.Done():
			return lastActivity, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// ---------------------------------------------------------------------------
// Process CPU and allocations
// ---------------------------------------------------------------------------

type benchProcessSample struct {
	cpu         time.Duration
	allocBytes  uint64
	allocObject uint64
}

func benchSampleProcess() benchProcessSample {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	samples := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}, {Name: "/gc/heap/allocs:objects"}}
	metrics.Read(samples)
	return benchProcessSample{
		cpu:         time.Duration(ru.Utime.Nano() + ru.Stime.Nano()),
		allocBytes:  samples[0].Value.Uint64(),
		allocObject: samples[1].Value.Uint64(),
	}
}

// ---------------------------------------------------------------------------
// CPU profile attribution
// ---------------------------------------------------------------------------

// benchProfileSummary attributes a CPU profile. A sample is "fake MySQL"
// when its stack contains a frame of internal/testing/fakemysql, "harness"
// when it contains a benchmark frame (an identifier starting with bench,
// TestTenantSweep or seedReadyStatus), and "operator" otherwise.
type benchProfileSummary struct {
	TotalSeconds    float64            `json:"totalSeconds"`
	OperatorSeconds float64            `json:"operatorSeconds"`
	FakeSeconds     float64            `json:"fakeMySQLSeconds"`
	HarnessSeconds  float64            `json:"harnessSeconds"`
	OperatorByLeaf  map[string]float64 `json:"operatorSecondsByLeafPackage"`
	// CheckRestrictionsSeconds are the samples whose stack holds the
	// verifier's restriction check (#400: the per-tenant restriction
	// check, indexed by folded schema).
	CheckRestrictionsSeconds float64 `json:"checkRestrictionsSeconds"`
	Error                    string  `json:"error,omitempty"`
}

func benchAttributeProfile(path string) benchProfileSummary {
	out := benchProfileSummary{OperatorByLeaf: map[string]float64{}}
	goBin, err := exec.LookPath("go")
	if err != nil {
		out.Error = "go not on PATH: " + err.Error()
		return out
	}
	raw, err := exec.Command(goBin, "tool", "pprof", "-traces", path).Output()
	if err != nil {
		out.Error = fmt.Sprintf("go tool pprof -traces: %v", err)
		return out
	}
	flush := func(value time.Duration, frames []string) {
		if value == 0 || len(frames) == 0 {
			return
		}
		secs := value.Seconds()
		out.TotalSeconds += secs
		if slices.ContainsFunc(frames, func(f string) bool { return strings.Contains(f, "(*verification).checkRestrictions") }) {
			out.CheckRestrictionsSeconds += secs
		}
		switch {
		case slices.ContainsFunc(frames, func(f string) bool { return strings.Contains(f, "/internal/testing/fakemysql.") }):
			out.FakeSeconds += secs
		case slices.ContainsFunc(frames, benchIsHarnessFrame):
			out.HarnessSeconds += secs
		default:
			out.OperatorSeconds += secs
			out.OperatorByLeaf[benchFramePackage(frames[0])] += secs
		}
	}
	var value time.Duration
	var frames []string
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	inTraces := false
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "-----------+") {
			flush(value, frames)
			value, frames, inTraces = 0, nil, true
			continue
		}
		if !inTraces || strings.TrimSpace(line) == "" {
			continue
		}
		// A frame line is "<function> [(inline)]", the first one of a
		// trace prefixed with the sample value.
		fields := strings.Fields(line)
		if len(frames) == 0 && value == 0 && len(fields) >= 2 {
			if d, err := time.ParseDuration(fields[0]); err == nil {
				value = d
				frames = append(frames, fields[1])
				continue
			}
		}
		frames = append(frames, fields[0])
	}
	flush(value, frames)
	return out
}

func benchIsHarnessFrame(f string) bool {
	const pkg = "github.com/shipstream/bloodraven/internal/controller."
	rest, ok := strings.CutPrefix(f, pkg)
	if !ok {
		return false
	}
	rest = strings.TrimPrefix(strings.TrimPrefix(rest, "("), "*")
	return strings.HasPrefix(rest, "bench") || strings.HasPrefix(rest, "TestTenantSweep") || strings.HasPrefix(rest, "seedReadyStatus")
}

// benchFramePackage is the import path of a symbolized frame.
func benchFramePackage(f string) string {
	slash := strings.LastIndex(f, "/")
	dot := strings.Index(f[slash+1:], ".")
	if dot < 0 {
		return f
	}
	return f[:slash+1+dot]
}
