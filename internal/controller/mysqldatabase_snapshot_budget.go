package controller

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
	"unsafe"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/metrics"
)

// The snapshot memory budget (#400). Row caps (tenantSnapshotLimits) bound
// the work of one read; they do not bound memory, because a row's size
// varies (a partial-revoke array can hold thousands of entries) and several
// groups' snapshots can be held at once (a site loss fails every group
// over together). The budget is one per operator process (the operator
// runs one MysqlDatabaseReconciler, whose snapshot cache holds it), and
// every byte a snapshot retains is charged against it before the object is
// inserted, from a deterministic estimate (the estimate* helpers below,
// calibrated by TestSnapshotEstimatorCalibration). A read that cannot
// charge stops at once:
//
//   - errBudgetIntrinsic: the snapshot alone does not fit the budget. Like
//     a row cap it is deterministic for the epoch, so it is errSnapshotTooLarge
//     (outcome tooLarge, held for the TTL, the tenants take the full apply).
//   - errBudgetContention: it would fit, but other snapshots hold the
//     budget. A wait (outcome overBudget), retried on the group's back-off:
//     memory pressure never sends a tenant to the full path.
//
// A failed charge releases the whole reservation in the same critical
// section, so the read that charges next already sees those bytes free: of
// several reads that contend only with each other the last one standing
// always completes. Completed snapshots leave at sweep drain or TTL, and no
// snapshot is ever evicted to make room for another group's (at a site
// loss every group's snapshot is hot, and evicting would thrash).

// tenantSnapshotRestrictionColumnCap bounds one mysql.user restriction
// column the snapshot decodes. A larger column is not decoded: the account
// is inconclusive (oversized), never undecodable, because "undecodable"
// means the repair skips the account and a size limit says nothing about
// what the repair would do.
const tenantSnapshotRestrictionColumnCap = 4 << 20

// snapshotOutcomeOverBudget: the budget was held by other groups'
// snapshots. A wait retried with the group's back-off.
const snapshotOutcomeOverBudget = "overBudget"

var (
	// errBudgetIntrinsic: the snapshot alone exceeds the budget. It is
	// errSnapshotTooLarge for every caller (cached for the TTL, full path).
	errBudgetIntrinsic = fmt.Errorf("%w: the snapshot alone exceeds the tenant snapshot memory budget", errSnapshotTooLarge)
	// errBudgetContention: other snapshots hold the budget now.
	errBudgetContention = errors.New("the tenant snapshot memory budget is held by other groups' snapshots")
)

// tenantSnapshotBudget is the process's byte budget for verification
// snapshots. A nil budget charges nothing (tests, and a limit of 0).
type tenantSnapshotBudget struct {
	limit int64

	mu sync.Mutex
	// used is every live reservation's bytes.
	used int64
	// peak is the most used has been since the budget was made.
	peak int64

	usedGauge, peakGauge prometheus.Gauge
}

func newTenantSnapshotBudget(limit int64) *tenantSnapshotBudget {
	if limit <= 0 {
		return nil
	}
	b := &tenantSnapshotBudget{
		limit:     limit,
		usedGauge: metrics.MysqlDatabaseSnapshotBudgetBytes.WithLabelValues("used"),
		peakGauge: metrics.MysqlDatabaseSnapshotBudgetBytes.WithLabelValues("peak"),
	}
	metrics.SetMysqlDatabaseSnapshotBudget(limit, 0, 0)
	return b
}

// snapshotReservation is one snapshot read's share of the budget, from the
// read's first charge until the snapshot is zeroed (or the read failed).
type snapshotReservation struct {
	b     *tenantSnapshotBudget
	group types.UID

	// Guarded by b.mu.
	bytes int64
	// peak is the most this reservation held at once: the size the
	// headroom precheck expects of the group's next read.
	peak int64
	// released: release is exactly once (eviction, failure, or a refused
	// charge, whichever comes first); a charge after it fails with err.
	released bool
	err      error
}

// reserve opens a reservation for one read of group. It charges nothing.
func (b *tenantSnapshotBudget) reserve(group types.UID) *snapshotReservation {
	return &snapshotReservation{b: b, group: group}
}

// headroom is what is free in the budget now.
func (b *tenantSnapshotBudget) headroom() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.limit - b.used
}

// stats returns the limit, the bytes charged now and the peak.
func (b *tenantSnapshotBudget) stats() (limit, used, peak int64) {
	if b == nil {
		return 0, 0, 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.limit, b.used, b.peak
}

func (b *tenantSnapshotBudget) publishLocked() {
	b.usedGauge.Set(float64(b.used))
	b.peakGauge.Set(float64(b.peak))
}

// charge accounts n more bytes to the reservation, before the object they
// estimate is retained. On refusal the whole reservation is released at
// once (the caller's read is over: it stops, and its partial snapshot is
// zeroed) and errBudgetIntrinsic or errBudgetContention is returned.
func (r *snapshotReservation) charge(n int64) error {
	if r == nil || r.b == nil || n <= 0 {
		return nil
	}
	b := r.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.released {
		if r.err == nil {
			return errors.New("tenant snapshot reservation used after release")
		}
		return r.err
	}
	var err error
	switch {
	case r.bytes+n > b.limit:
		err = errBudgetIntrinsic
	case b.used+n > b.limit:
		err = errBudgetContention
	default:
		r.bytes += n
		r.peak = max(r.peak, r.bytes)
		b.used += n
		b.peak = max(b.peak, b.used)
		b.publishLocked()
		return nil
	}
	r.err = err
	r.releaseLocked()
	return err
}

// uncharge returns n bytes of a transient charge (a raw column that was
// decoded and dropped).
func (r *snapshotReservation) uncharge(n int64) {
	if r == nil || r.b == nil || n <= 0 {
		return
	}
	b := r.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.released {
		return
	}
	n = min(n, r.bytes)
	r.bytes -= n
	b.used -= n
	b.publishLocked()
}

// release returns every byte of the reservation. Exactly once: later
// calls do nothing.
func (r *snapshotReservation) release() {
	if r == nil || r.b == nil {
		return
	}
	r.b.mu.Lock()
	defer r.b.mu.Unlock()
	r.releaseLocked()
}

func (r *snapshotReservation) releaseLocked() {
	if r.released {
		return
	}
	r.released = true
	r.b.used -= r.bytes
	r.bytes = 0
	r.b.publishLocked()
}

// peakBytes is the most the reservation held at once (0 for none).
func (r *snapshotReservation) peakBytes() int64 {
	if r == nil || r.b == nil {
		return 0
	}
	r.b.mu.Lock()
	defer r.b.mu.Unlock()
	return r.peak
}

// heldBytes is what the reservation holds now.
func (r *snapshotReservation) heldBytes() int64 {
	if r == nil || r.b == nil {
		return 0
	}
	r.b.mu.Lock()
	defer r.b.mu.Unlock()
	return r.bytes
}

// budgetStop ends a read loop on a refused charge like tooLarge does on a
// cap: the statement's context is cancelled before the deferred rows.Close,
// so the driver abandons the result set instead of draining it.
func budgetStop(cancel func(), err error) error {
	cancel()
	return err
}

// budgetError maps a refused charge to the read's error: intrinsic is
// errSnapshotTooLarge (through errBudgetIntrinsic), contention a wait.
func budgetError(err error, b *tenantSnapshotBudget) error {
	if errors.Is(err, errBudgetContention) {
		limit, used, _ := b.stats()
		return &snapshotWaitError{outcome: snapshotOutcomeOverBudget,
			err: fmt.Errorf("%w (%d of %d bytes in use); retrying on the group's back-off", errBudgetContention, used, limit)}
	}
	return err
}

// Estimates. Each estimate* function returns what one retained object
// costs on the heap, from its inline size (unsafe.Sizeof where the type is
// fixed), the out-of-line bytes it owns (string contents, slice backing)
// and, for a map entry, snapshotMapEntryOverhead. They are deterministic,
// so the budget does not depend on the garbage collector's timing.
// TestSnapshotEstimatorCalibration pins them against the measured heap of
// a synthetic snapshot: never under it, at most twice it.
const (
	// snapshotMapEntryOverhead is a map entry's cost beyond its key and
	// value: the swiss table's control bytes, its load factor (7/8, and
	// half that right after a table grows) and the size-class rounding of
	// the group arrays. Measured, see TestSnapshotEstimatorCalibration.
	snapshotMapEntryOverhead = 48
	// snapshotAllocOverhead is the per-allocation rounding to a size class
	// charged for every separately allocated string or slice backing.
	snapshotAllocOverhead = 8
	// snapshotFixedBytes covers the snapshot's fixed fields beyond the
	// struct itself (the server settings strings, the map headers).
	snapshotFixedBytes = 1024
)

var (
	sizeofString            = int64(unsafe.Sizeof(""))
	sizeofSnapshotAccount   = int64(unsafe.Sizeof(snapshotAccount{}))
	sizeofTenantSnapshot    = int64(unsafe.Sizeof(tenantSnapshot{}))
	sizeofSnapshotSchema    = int64(unsafe.Sizeof(snapshotSchema{}))
	sizeofMysqlAccount      = int64(unsafe.Sizeof(mysqlAccount{}))
	sizeofTenantRestriction = int64(unsafe.Sizeof(tenantRestriction{}))
	sizeofRestrictionSlice  = int64(unsafe.Sizeof([]tenantRestriction(nil)))
	sizeofPrivilegeKey      = int64(unsafe.Sizeof([2]int32{}))
	sizeofPrivilegeSet      = int64(unsafe.Sizeof(schemaPrivilegeSet(0)))
	sizeofInt32             = int64(unsafe.Sizeof(int32(0)))
	sizeofUID               = int64(unsafe.Sizeof(types.UID("")))
)

// estimateBytes is the out-of-line cost of one string's (or byte slice's)
// contents: its bytes plus the allocation's rounding, 0 when empty (an
// empty string allocates nothing).
func estimateBytes(n int) int64 {
	if n == 0 {
		return 0
	}
	return int64(n) + snapshotAllocOverhead
}

// estimateMapEntry is one map entry with the given inline key and value
// sizes.
func estimateMapEntry(keyInline, valueInline int64) int64 {
	return keyInline + valueInline + snapshotMapEntryOverhead
}

// estimateStringKeyEntry is one entry of a map keyed by string (a set, or
// map[string]int32 with valueInline 4): the key's header and contents and
// the value.
func estimateStringKeyEntry(key string, valueInline int64) int64 {
	return estimateMapEntry(sizeofString, valueInline) + estimateBytes(len(key))
}

// estimateCohort is the cohort the snapshot retains: its sets, the tenant
// hashes and the stale list.
func estimateCohort(c *tenantSnapshotCohort) int64 {
	if c == nil {
		return 0
	}
	n := int64(unsafe.Sizeof(*c))
	for _, set := range []map[string]bool{c.schemas, c.managed, c.granted} {
		for k := range set {
			n += estimateStringKeyEntry(k, 1)
		}
	}
	for uid, hash := range c.tenants {
		n += estimateMapEntry(sizeofUID, sizeofString) + estimateBytes(len(uid)) + estimateBytes(len(hash))
	}
	n += int64(cap(c.stale)) * sizeofUID
	return n
}

// estimateRestriction is one kept restriction in its index slice: the
// element, its database string and its privileges.
func estimateRestriction(r tenantRestriction) int64 {
	n := sizeofTenantRestriction + estimateBytes(len(r.Database))
	if len(r.Privileges) > 0 {
		n += estimateBytes(len(r.Privileges) * int(sizeofString))
		for _, p := range r.Privileges {
			n += estimateBytes(len(p))
		}
	}
	return n
}

// estimateRestrictionBacking is the backing array of one key's entries
// in a restriction index at capacity c: the elements, the size-class
// rounding of the allocation (at most an eighth above a small size, page
// rounding above) and the allocation itself.
func estimateRestrictionBacking(c int) int64 {
	if c == 0 {
		return 0
	}
	n := int64(c) * sizeofTenantRestriction
	return n + n/8 + snapshotAllocOverhead
}

// growRestrictionBacking is the capacity a key's entries grow to when
// they are full: doubling, from one. decodeCohortRestrictions grows the
// backing itself, so this is the capacity it charges, exactly.
func growRestrictionBacking(c int) int {
	if c == 0 {
		return 1
	}
	return 2 * c
}

// estimateRestrictionIndex is a decoded restriction index (key → entries),
// the map, its keys and its backing arrays included: what
// decodeCohortRestrictions has charged, net, once it returns the index.
func estimateRestrictionIndex(byKey map[string][]tenantRestriction) int64 {
	if len(byKey) == 0 {
		return 0
	}
	n := int64(snapshotMapEntryOverhead) // the map header
	for key, entries := range byKey {
		n += estimateStringKeyEntry(key, sizeofRestrictionSlice)
		n += estimateRestrictionBacking(cap(entries))
		for _, r := range entries {
			n += estimateRestrictionOwned(r)
		}
	}
	return n
}

// estimateRestrictionOwned is what one decoded restriction owns outside
// its slot in the backing array: its database string and its privileges.
func estimateRestrictionOwned(r tenantRestriction) int64 {
	return estimateRestriction(r) - sizeofTenantRestriction
}

// estimateAccount is one accounts entry: the key, the pointer, the
// snapshotAccount and what it owns, except its restriction index, which
// decodeCohortRestrictions charged while it decoded it.
func estimateAccount(key mysqlAccount, a *snapshotAccount) int64 {
	n := estimateMapEntry(sizeofMysqlAccount, int64(unsafe.Sizeof(a)))
	n += estimateBytes(len(key.user)) + estimateBytes(len(key.host))
	n += sizeofSnapshotAccount + snapshotAllocOverhead
	n += estimateBytes(len(a.plugin)) + estimateBytes(cap(a.authString)) + estimateBytes(len(a.passwordExpired))
	return n
}

// estimateSchema is one schemas entry.
func estimateSchema(key string, sc snapshotSchema) int64 {
	return estimateMapEntry(sizeofString, sizeofSnapshotSchema) + estimateBytes(len(key)) +
		estimateBytes(len(sc.characterSet)) + estimateBytes(len(sc.collation))
}

// Decoding one restriction element allocates its strings and its
// privileges slice (grown while it is decoded) before the snapshot can
// decide whether to keep it. restrictionDecodeBytes bounds that for an
// element of span bytes of JSON: per privilege at least three bytes of
// JSON ("",) against a string header that the growing slice can hold up
// to three times (old and new backing), the strings' contents, and the
// decoder's own state. restrictionDecodeAllowance is what a column charges
// for it once, for the whole column: an element whose bound exceeds it
// charges the rest itself, before it is decoded.
const (
	restrictionDecodeFactor    = 20
	restrictionDecodeFixed     = 512
	restrictionDecodeAllowance = 64 << 10
)

func restrictionDecodeBytes(span int) int64 {
	return restrictionDecodeFixed + restrictionDecodeFactor*int64(span)
}

// restrictionElement decodes one element of a restriction column as
// json.Decoder.Decode into a tenantRestriction does, charging the decode's
// transient allocation beyond the column's allowance to res before it
// happens: the decoder hands UnmarshalJSON the element's bytes, already
// validated, so their length is known before anything is allocated.
type restrictionElement struct {
	r         tenantRestriction
	res       *snapshotReservation
	allowance int64
	// extra is what this element charged beyond the allowance; the caller
	// returns it once it has charged what it retains of the element.
	extra int64
	// refused is a refused charge (the reservation is released).
	refused error
}

func (e *restrictionElement) UnmarshalJSON(data []byte) error {
	if extra := restrictionDecodeBytes(len(data)) - e.allowance; extra > 0 {
		if err := e.res.charge(extra); err != nil {
			e.refused = err
			return err
		}
		e.extra = extra
	}
	return json.Unmarshal(data, &e.r)
}

// decodeCohortRestrictions decodes a mysql.user restriction column (the
// JSON array of {Database, Privileges} objects that partial revokes keep)
// as repairTenantRestrictions decodes it, keeping only the entries whose
// restrictionKey keep accepts, grouped by that key in column order.
//
//   - oversized: raw is longer than capBytes; nothing was decoded.
//   - undecodable: exactly when json.Unmarshal of raw into
//     []tenantRestriction fails (FuzzDecodeCohortRestrictionsParity):
//     every element is decoded into a tenantRestriction, kept or not, so a
//     type error anywhere fails the column as it fails the repair's decode,
//     and anything after the array but whitespace fails it too.
//
// Entries that are not kept are decoded one at a time and dropped, so a
// column of thousands of other schemas' restrictions retains nothing.
//
// Every byte the index retains is charged to res before it is retained
// (#400): the map, each new key, each backing array before it is grown
// (the old one stays charged until the copy is done) and each kept
// entry's strings; so is each element's decode (restrictionDecodeBytes,
// within the column's allowance or beyond it). The caller charges the raw
// column itself, which covers the decoder's buffer. A refused charge stops
// the decode at once and is returned as err (the reservation is released
// by the refusal, and the partial index is dropped); the caller maps it
// with budgetError. An undecodable column returns what its partial index
// charged. A nil res charges nothing.
func decodeCohortRestrictions(raw []byte, fold bool, keep func(key string) bool, capBytes int, res *snapshotReservation) (byKey map[string][]tenantRestriction, undecodable, oversized bool, err error) {
	if len(raw) > capBytes {
		return nil, false, true, nil
	}
	allowance := min(restrictionDecodeBytes(len(raw)), restrictionDecodeAllowance)
	if err := res.charge(allowance); err != nil {
		return nil, false, false, err
	}
	defer res.uncharge(allowance)
	idx := restrictionIndexCharge{res: res}
	fail := func() (map[string][]tenantRestriction, bool, bool, error) {
		idx.refundAll()
		return nil, true, false, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		// Empty input (io.EOF) fails json.Unmarshal too.
		return fail()
	}
	switch tok {
	case nil:
		// JSON null: json.Unmarshal leaves the slice nil.
	case json.Delim('['):
		elem := restrictionElement{res: res, allowance: allowance}
		for dec.More() {
			elem.r, elem.extra = tenantRestriction{}, 0
			if err := dec.Decode(&elem); err != nil {
				if elem.refused != nil {
					return nil, false, false, elem.refused
				}
				res.uncharge(elem.extra)
				return fail()
			}
			r := elem.r
			key := restrictionKey(fold, r.Database)
			if keep(key) {
				if err := idx.add(&byKey, key, r); err != nil {
					return nil, false, false, err
				}
			}
			res.uncharge(elem.extra)
		}
		if end, err := dec.Token(); err != nil || end != json.Delim(']') {
			return fail()
		}
	default:
		// An object, string, number or boolean does not unmarshal into a
		// slice.
		return fail()
	}
	// Only whitespace may follow the value.
	if _, err := dec.Token(); err != io.EOF {
		return fail()
	}
	return byKey, false, false, nil
}

// restrictionIndexCharge is what a decoded restriction index holds
// charged to its reservation.
type restrictionIndexCharge struct {
	res      *snapshotReservation
	retained int64
}

func (c *restrictionIndexCharge) charge(n int64) error {
	if err := c.res.charge(n); err != nil {
		return err
	}
	c.retained += n
	return nil
}

func (c *restrictionIndexCharge) refund(n int64) {
	c.res.uncharge(n)
	c.retained -= n
}

// refundAll returns the whole index's charge: the column was undecodable
// and its partial index is dropped.
func (c *restrictionIndexCharge) refundAll() { c.refund(c.retained) }

// add appends r under key to *byKey, charging every byte it adds before
// adding it: the map (first entry), the key (first entry under it), a
// grown backing array, and r's strings. A grown array is charged in full
// before it is allocated and the old one returned once its entries are
// copied, so the moment both exist is charged too.
func (c *restrictionIndexCharge) add(byKey *map[string][]tenantRestriction, key string, r tenantRestriction) error {
	if *byKey == nil {
		if err := c.charge(snapshotMapEntryOverhead); err != nil {
			return err
		}
		*byKey = make(map[string][]tenantRestriction)
	}
	entries, ok := (*byKey)[key]
	if !ok {
		if err := c.charge(estimateStringKeyEntry(key, sizeofRestrictionSlice)); err != nil {
			return err
		}
	}
	if len(entries) == cap(entries) {
		grown := growRestrictionBacking(cap(entries))
		if err := c.charge(estimateRestrictionBacking(grown)); err != nil {
			return err
		}
		next := make([]tenantRestriction, len(entries), grown)
		copy(next, entries)
		c.refund(estimateRestrictionBacking(cap(entries)))
		entries = next
	}
	if err := c.charge(estimateRestrictionOwned(r)); err != nil {
		return err
	}
	(*byKey)[key] = append(entries, r)
	return nil
}

// restrictionsUnder returns the entries of byKey under keys, in keys order
// (each key's entries in column order).
func restrictionsUnder(byKey map[string][]tenantRestriction, keys []string) []tenantRestriction {
	switch {
	case len(byKey) == 0:
		return nil
	case len(keys) == 1:
		return byKey[keys[0]]
	}
	var out []tenantRestriction
	for _, k := range keys {
		out = append(out, byKey[k]...)
	}
	return out
}

// tenantRestrictionKeys is the tenant's schema spellings as restriction
// keys, deduplicated: the only keys decide does not ignore for the tenant.
func tenantRestrictionKeys(databaseName string, fold bool) []string {
	forms := grantDatabaseSpellings(databaseName)
	keys := make([]string, 0, len(forms))
	for _, form := range forms {
		k := restrictionKey(fold, form)
		if !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	return keys
}

// overBudgetJitter spreads a contended group's back-off by ±20% so that
// groups refused together do not retry in lockstep.
func overBudgetJitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}
