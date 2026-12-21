# Tenant-sweep benchmark

`TestTenantSweepBench` measures what a failover (and a few neighbouring
events) costs the MysqlDatabase reconciler when a group carries thousands of
tenant databases (issue #390). It is opt-in, slow, and never run by
`make test` or CI.

It runs a real API server (envtest), the real `MysqlDatabaseReconciler` under
a real controller-runtime manager, and the in-memory MySQL of
`internal/testing/fakemysql` with one server per site. The operator-side
costs are real (cache reads and deep copies, API writes, watch traffic,
queueing, reconcile CPU, verification hashing). MySQL is a model, so SQL
counts are exact and repeatable but SQL latency is whatever the latency
profile says.

Files:

- `internal/controller/tenantsweep_bench_test.go` (build tag `tenantbench`):
  configuration, scenarios S1 to S6, the measured window, results and
  `summary.md`.
- `internal/controller/tenantsweep_bench_verify_test.go` (same tag): the
  scenarios added with verified sweeps (S7 to S10), the verification
  counters, process peak heap and the CPU-quota profile.
- `internal/controller/tenantsweep_bench_measure_test.go` (same tag): API,
  cache, status, queue, CPU and allocation measurement.
- `internal/controller/tenantsweep_seed_test.go` (no tag): the fixtures,
  `seedReadyStatus`, `seedLegacyReadyStatus` and
  `TestTenantSweepSeedFidelity`.
- `internal/controller/tenantsweep_bench_budget_test.go` (same tag): the
  snapshot memory budget scenarios (S11, S12, S12K4, S12B, S12C, issue
  #400) and the multi-group machinery they share.
- `internal/controller/tenantsnapshot_bench_test.go` (same tag): the
  snapshot micro-benchmark (`SNAP`, below).
- `internal/controller/mysqldatabase_snapshot_fixture_test.go` (no tag): the
  static in-memory server and fixtures the micro-benchmark, the estimator
  calibration (`TestSnapshotEstimatorCalibration`) and the budget unit
  tests read snapshots from.
- `internal/testing/fakemysql`: the MySQL model, shared with the component
  tests.

## Running it

```bash
export KUBEBUILDER_ASSETS="$("$(go env GOPATH)/bin/setup-envtest" use 1.36.2 -p path)"
make bench-tenant-sweep                                   # everything: 1000/3000/5000 x every scenario x 3 reps
BENCH_TENANTS=200 BENCH_REPS=1 make bench-tenant-sweep    # a quick pass over every scenario
BENCH_TENANTS=1000 BENCH_SCENARIOS=S2 BENCH_REPS=1 make bench-tenant-sweep
BENCH_TENANTS=5000 BENCH_SCENARIOS=S2,S4,S7 BENCH_CPU_QUOTA=50% make bench-tenant-sweep
BENCH_TENANTS=1000,5000 BENCH_SCENARIOS=SNAP make bench-tenant-sweep    # the micro-benchmark alone: no envtest, seconds
BENCH_TENANTS=5000 BENCH_REPS=1 BENCH_SCENARIOS=SNAP,S11,S12,S12K4,S12B,S12C make bench-tenant-sweep
```

`SNAP` runs before any envtest scenario, and on its own needs no
`KUBEBUILDER_ASSETS`.

The target fails at once, naming `setup-envtest`, when `KUBEBUILDER_ASSETS`
is unset (unless `BENCH_SCENARIOS=SNAP`). `make vet` vets the tagged files, so the benchmark keeps compiling
even though nothing runs it routinely. S9 alone takes at least
`BENCH_OUTAGE` (6 minutes) per case and S10 `BENCH_STORM_WINDOW` (60 s), so
a full run takes hours.

| Variable | Default | Meaning |
|---|---|---|
| `BENCH_TENANTS` | `1000,3000,5000` | Comma-separated tenant counts (at least 10 each). |
| `BENCH_SCENARIOS` | all | Comma-separated scenario ids: `SNAP` (the micro-benchmark), `S1` to `S10`, `S8U`, `S11`, `S12`, `S12K4`, `S12B` and `S12C` (below). |
| `BENCH_SNAPSHOT_BUDGET` | `64Mi` | The operator's `--tenant-snapshot-memory-budget` (a byte quantity): the chart's default at its default 256Mi memory limit. S12B and S12C force their own. |
| `BENCH_REPS` | `3` | Repetitions of every (size, scenario). |
| `BENCH_LATENCY` | `zero` | `zero` (no SQL latency) or `calibrated` (see below). |
| `BENCH_DIAL_DELAY`, `BENCH_STATEMENT_DELAY`, `BENCH_QUERY_DELAY` | profile | Override the profile's delays (Go durations). |
| `BENCH_WORKERS` | `4` | Reconcile workers (`MaxConcurrentReconciles`), 1 to 64 like the operator's `--mysqldatabase-max-concurrent-reconciles`. S8 and S8U always run 8. |
| `BENCH_CPU_QUOTA` | unset | Run every case under a systemd `CPUQuota=` (for example `50%`, the chart's 500m limit); see "CPU-quota profile". |
| `BENCH_OUTAGE` | `6m` | How long S9's new primary fails every query (past the 5-minute verification bound). |
| `BENCH_STORM_WINDOW` | `60s` | How long S10 counts the failing tenants' reconciles. |
| `BENCH_SEED` | `1` | Fixture seed: which tenant gets which shape, and every password. |
| `BENCH_CASE_TIMEOUT` | `45m` | Bound on one case (seeding, baseline and convergence each). |
| `BENCH_OUT` | `bench-results/tenant-sweep/<HEAD sha>[-dirty]/` | Output directory (`bench-results/` is gitignored). |
| `BENCH_FIDELITY_TENANTS` | `20` | Tenants in `TestTenantSweepSeedFidelity`. |

`BENCH_IN_CPU_QUOTA`, `BENCH_EXISTING_APISERVER` and `BENCH_ONLY_REP` are
set by the CPU-quota profile for the process it re-executes; do not set
them by hand.

barry also runs CI runners and other heavy jobs. Check `uptime` and
`/proc/pressure/cpu` before a run you mean to compare; every result records
the load average and CPU pressure at the start of its case.

## What one case does

Every (size, scenario, rep) gets a fresh envtest (fresh etcd), so nothing
leaks between cases.

1. **Seed (unmeasured).** A fixture client with no rate limit creates the
   namespace, the group (sites `dc1` and `dc2`, both PrimaryCandidate, active
   `dc1`, group Ready True), its operator Secret, and N tenants with 32 workers: each tenant's
   Secrets, its CR (finalizer already present) and its Ready status written
   through the status subresource by `seedReadyStatus`, with the receipt
   (`status.verifiedEpoch`) of the group's authority (S7 and S8U seed the
   status a release without receipts wrote instead). Both fake servers get
   the operator account, the shared `grants[]` principal (`maester`),
   `partial_revokes=ON`, and every tenant's MySQL state through
   `SeedTenant`, which writes state directly (no statement, no binlog, no
   counter), and precompute every stored `caching_sha2_password` hash.
   `dc2` starts `super_read_only`, as a replica.
   The fixture mix is 70% owner only, 20% owner plus one `users[]` entry on
   two hosts (`10.0.%`, `192.168.1.0/24`) with resource limits, 10% owner
   plus one `grants[]` entry on `maester`.
2. **Operator.** A manager runs only the MysqlDatabase reconciler, set up by
   its own `SetupWithManager` as `cmd/bloodraven` does (with the snapshot
   memory budget `BENCH_SNAPSHOT_BUDGET`), with the event
   recorder production uses and logs encoded as production encodes them
   (JSON, Info) and then discarded (on the way, the harness counts the
   `tenant verification snapshot` records by outcome). Its `rest.Config`
   has `QPS=-1`, as production's does (client-side rate limiting off; the
   API server's priority and fairness still applies), and a counting
   transport installed before `ctrl.NewManager`. The reconciler's client is
   wrapped by `countingClient`. Fixture and observer traffic does not go
   through either.
3. **Baseline (unmeasured, S2 to S6, S8 to S10).** The manager starts over
   the seeded tenants and the harness waits for quiescence: the
   controller's work queue (`workqueue_depth`, ready items) empty, no
   active worker, and `controller_runtime_reconcile_total` unchanged for 5
   seconds.
4. **Measured window.** It opens immediately before the scenario's trigger
   write and closes at quiescence after convergence (below).

## Scenarios

"Converged" means every expected tenant is Ready (phase Ready, the Ready
condition True, `observedGeneration` equal to `generation`) with
`status.activeSite` on the target site and the receipt of the final
authority: `status.verifiedEpoch` equal to the epoch
`computeTenantAuthority` gives for the group as the harness last wrote it.
A tenant stamped Ready without that receipt has not converged. Then the
target server must pass every tenant's contract, and the operator must be
quiescent.

| Id | Trigger | Converged when |
|---|---|---|
| S1 | Start the manager over N Ready tenants (leader start, cold cache). | Every tenant converged on `dc1`. |
| S2 | Unplanned lossless failover: `dc2` receives all of `dc1`'s binlog; one group status write moves `activeSite` to `dc2`, bumps `topologyGeneration`, records `lastFailover` with the next sequence and marks `dc1` Unreachable; `dc2` stays `super_read_only` for 3 s (writes fail with MySQL error 1290), then turns writable and a second write marks it Writable with its `serverUUID`. | Every tenant converged on `dc2`, and `dc2` passes every tenant's contract. |
| S3 | Planned failover through the planned-failover engine's own status sequence: Admitting; Fencing (`dc1` goes `super_read_only`, and the topology manager's poll publishes the planned write pause: `dc1` ReadOnly, `activeSite` empty, group Ready False with reason `PlannedWritePause`); Draining; WaitingForLag (10 s); Promoting (then the poll publishes the target under the fence: S2's moves with `dc2` Writable, group Ready True again); Publishing; Succeeded, which lifts the fence. Steps other than the lag wait take 0.5 s. Tenants should stay Ready through the pause (Left Ready 0). | As S2. |
| S4 | Lossy failover. Before the window (unmeasured): owner password rotations on 1% of tenants, a `users[]` limit change plus privilege narrowing on 1% (tenants with a `users[]` entry), and 5 new tenants, all applied on `dc1`. Then S2, with `dc2` promoted from `dc1`'s binlog minus exactly those changes. | As S2, against the changed desired state (`dc2` must have been repaired). |
| S5 | S2, then the manager is stopped once 30% of tenants have converged and a new one (cold cache) is started. | As S2. |
| S6 | One tenant's spec edit (owner privileges narrowed to SELECT, INSERT, UPDATE, DELETE). | That tenant converged on `dc1` at its new generation, and `dc1` passes its contract. |
| S7 | Upgrade: start the manager over N tenants seeded as a release without receipts left them (16-digit hash that includes the site, no receipt). | Every tenant converged on `dc1` with the 32-digit inputs hash. |
| S8 | S4 at 8 workers. | As S4. |
| S8U | S7 at 8 workers. | As S7. |
| S9 | Outage recovery: S2's promotion, except that `dc2` is published Writable at once and fails every query and statement (a broken connection) for `BENCH_OUTAGE`; then it answers. Tenants report `PrimaryNotVerified` past the 5-minute bound and must return to Ready by verification. | Every tenant converged on `dc2`. |
| S10 | Shared-principal failure storm: min(500, N) new tenants that all grant onto `maester`, whose owner creation `dc1` refuses. Each fails and retries on its own backoff. | Never: the window is `BENCH_STORM_WINDOW`; the result is their reconciles per tenant (`stormReconcilesPerTenant`), which must stay bounded whatever their number. |
| S11 | S2 over a fixture where every tenant grants `SELECT` to `maester`, which holds a restriction (partial revoke of `DELETE`, `DROP`) on every tenant's schema, and the operator account 50 restrictions of its own (seeded directly on both servers with `fakemysql.Server.SeedRestrictions`). The restrictions are on the real spelling, which the repair only reviews: no tenant drifts. | As S2, with every tenant verified (no drift, no inconclusive). `cpuProfile.checkRestrictionsSeconds` is the restriction check's CPU. |
| S12 | Site loss: 2 groups, each in its own namespace with its own two servers and N tenants, served by the one operator process and its one snapshot cache. Every group's promotion is written in the same window (S2's sequence, group after group), then every group's new primary turns writable. | Every tenant of every group converged on its group's `dc2` with its group's receipt, every target passes every contract, no tenant took the full path, and the groups' snapshots were held at once (peak charge at least 1.5 snapshots: what the budget bounds). Their reads need not overlap, and with one work queue they do not: every worker takes the first group's tenants and joins its one read (`budget.maxConcurrentReads`). |
| S12K4 | S12 with 4 groups. | As S12. |
| S12B | S12K4 with the budget forced to 1.5 snapshots (one group's snapshot is read and charged before the operator starts). | As S12, plus: the budget refused reads for contention (`overBudget`), peak charge within the budget, nothing charged once the sweeps drained. |
| S12C | One group, the budget forced to half its snapshot. | Every tenant converged through the full path (`inconclusive`), the read refused as `intrinsic` and logged `tooLarge`, and read at most once per 60-second TTL (no retry storm). |

S3 waits for the next MySQL write in a planned failover only through the
group status; the source and target servers change state as the engine
would leave them (fenced source, promoted target).

The target receipt changes with every group status write the harness makes
(`setGroup`). A tenant whose last observed state already meets the new
target when it changes is completed at that moment (`recheck`), which can
be later than its informer event by the time between the API server's
acknowledgement of the write and the harness storing it (microseconds).

## Comparing with the "before" results

The "before" numbers come from the commit that adds this harness
(5f0aca8f), whose production code is identical to the commit it measures
and has no receipts: there, converged means Ready on the target site.
This harness requires the receipt too, which is stricter, so a later
commit can only take longer under it than under the old definition. To
make the difference visible, every window also tracks the old predicate:

- `status.readyOnSiteLastSeconds`: when the last expected tenant first met
  the old predicate.
- `status.readyWithoutReceipt` (summary: Ready w/o receipt): expected
  tenants observed Ready on the target site while their receipt was not
  the final authority's.

When Ready w/o receipt is 0, every tenant met both predicates in the same
informer event, and the times compare directly with the "before" results.
S7, S8U and S10 have no "before" and no old predicate.

## What every number means

Each case writes `<scenario>-n<N>-<latency>[-quota<q>]-rep<k>.json` and a
CPU profile (`.cpu.pprof`). After every case `summary.md` is regenerated
from every JSON file in the output directory: one row per (scenario, N,
latency, CPU quota), each cell the median across reps with [min–max].

Times (seconds from the start of the window):

- `wallSeconds` (summary: Wall s): until the later of the last expected
  tenant's completion and the last reconcile activity. It does not include
  the 5-second quiet period that proves quiescence. Pending tenants waiting
  on the reconciler's retry timers are inside it, because they are inside
  the real failover too.
- `convergedSeconds`: the last expected tenant's completion.
- `lastActivitySeconds`: the last time the queue was non-empty, a worker was
  active, or a reconcile finished.
- `triggerAckSeconds`: until the API server acknowledged the trigger write.
- `status.completionP50/P95/P99Seconds` (summary: p50 / p95 / p99 s):
  per-tenant completion times (the first informer event in which the tenant
  meets the scenario's condition).

Tenant status, from an event handler on the manager's own MysqlDatabase
informer (no extra API load), keyed by UID:

- `previouslyReadyTenantsThatLeftReady` (summary: Left Ready): tenants Ready
  when the window opened that were observed not Ready at least once.
- `readyFalseTransitions`: every observed Ready to not-Ready transition.
- `maxSimultaneouslyNotReady` (summary: Max not Ready).
- `tenantSecondsNotReady`: summed over tenants, inside the window.
- `phaseTransitions`: observed phase changes by pair. The informer
  coalesces updates, so a transition the cache never held is not counted.
- `readyOnSiteLastSeconds`, `readyWithoutReceipt` (summary: Ready w/o
  receipt): see "Comparing with the before results".

API, counted at the operator's transport (requests the reconciler, its
event recorder and the manager's informers send; not the fixture's):

- `api`: requests and request/response body bytes by verb, resource,
  subresource and status class. `watch` rows count response bytes streamed
  inside the window, not new requests.
- `apiTotals.requests` (summary: API requests), `mysqldatabaseStatusPatches`
  (summary: Status patches), `eventWrites`.

Cache reads, counted at the reconciler's client (`countingClient`); they are
served from the informer cache, and every object a List returns is a deep
copy:

- `cache.gets`, `cache.namespaceWideLists` (Lists without a field selector;
  summary: NS-wide Lists), `cache.indexedLists` (through a cache index, as
  the watch map functions and the snapshot's cohort List do), and
  `cache.listItems` (summary: List items).

SQL, per fake server, counted when a call arrives (before any latency,
read-only refusal or injected fault):

- `queries`, `execAttempts`, `mutations` (statements that executed and
  would be binlogged: everything but `SET GLOBAL`), `failures` (any error,
  including 1290), `rowsReturned`, `dials`, `authAttempts`, `authFailures`.
- `targetSQL` is the server the scenario converges on (summary: SQL
  mutations, Dials). `oldPrimaryMutations` is the number of statements that
  executed on `dc1` after a failover's trigger (summary: Old-primary
  writes; n/a without a failover).

Verification, from the operator's own metrics and logs for the bench group:

- `verification.snapshotAttempts`: the snapshot duration histogram's sample
  count, every bulk read whatever its result.
- `verification.snapshotOutcomes`: the `tenant verification snapshot` log
  records by `outcome` (`ok`, `readOnly`, `serverUUIDMismatch`, `tooLarge`,
  `partialRevokesOff`, `error`; the log schema's contract), and
  `verification.snapshotsOK` its `ok` count (summary: Snapshots ok /
  attempts).
- `verification.verified`, `drift`, `inconclusive`, `wait`
  (`bloodraven_mysqldatabase_verifications_total` by result) and
  `deferredPeerWakes` (`bloodraven_mysqldatabase_peer_wakes_deferred_total`).

Process (the test process only):

- `processCPUSeconds` (summary: CPU s; getrusage, user plus system) and
  `allocBytes` (summary: Alloc MB), `allocObjects` (`runtime/metrics`) over
  the window. They include the operator, the fake MySQL and the harness;
  they exclude the API server and etcd, which run as separate processes.
- `processPeakHeapBytes` (summary: Process peak heap MB): the largest live
  heap (`/memory/classes/heap/objects:bytes`, sampled every 100 ms) in the
  window. It is the whole test process (operator, fake MySQL, harness), so
  it bounds the operator's own peak from above.
- `cpuProfile`: the window's CPU profile, attributed with
  `go tool pprof -traces`. A sample whose stack contains
  `internal/testing/fakemysql` is fake MySQL (summary: the first number of
  Fake MySQL CPU s / statements); one whose stack contains a harness frame
  (identifiers starting with `bench`, `TestTenantSweep` or
  `seedReadyStatus`) is harness; the rest is operator (summary: Operator
  CPU s), broken down by the package of the leaf frame. `countingClient` is
  a pass-through and counts as operator. Profiling samples at 100 Hz, so
  small windows carry a few samples.
- The second number of Fake MySQL CPU s / statements is every query and
  statement both fake servers answered in the window, the work behind the
  fake's CPU share.

Correctness:

- `incorrectFinalStates` (summary: Incorrect): tenants whose final MySQL
  state fails the contract oracle `fakemysql.Server.AssertTenant` on the
  target server, plus expected tenants that never completed or whose
  latest state no longer met the completion predicate when the window
  closed (not Ready, or Ready without the final receipt; a tenant can
  count twice; the latter are also reported as `relapsedAtEnd`, counted
  in the same step that closes the window). It must be 0.
  `TestBenchObserverJudgesTheFinalState` (`-tags tenantbench`, no cluster)
  pins that check.
  The oracle checks the schema and its defaults; for the owner and every
  `users[]` principal an account on exactly the declared hosts, with the
  declared password, exactly the declared privileges and the declared
  limits; and for every `grants[]` entry exactly the declared privileges at
  `%`. It is written from the CRD's contract, not from the reconciler.

Snapshot memory budget (`budget`, S11 and S12 to S12C; the summary's
"Snapshot memory budget" table):

- `groups`, `budgetBytes` (the operator's budget) and `snapshotSizeBytes`
  (S12B, S12C: one group's snapshot as charged at its peak by a read before
  the operator started, which the forced budget is set from).
- `peakChargedBytes` (`bloodraven_mysqldatabase_snapshot_budget_bytes{kind="peak"}`:
  the most every snapshot held or being read had charged at once; what the
  budget limits) and `usedAtCloseBytes` (`kind="used"` once the operator is
  quiescent; must be 0).
- `heapAtOpenBytes` (the live heap at the window's open, after a
  collection: the post-seed baseline) and `processHeapDeltaBytes`
  (`processPeakHeapBytes` minus it). Both include the fake MySQL and the
  harness, which is why the operator's own snapshot heap comes from the
  micro-benchmark.
- `contentionRefusals`, `intrinsicRefusals`
  (`bloodraven_mysqldatabase_snapshot_budget_refusals_total` by kind,
  summed over the groups), and the `overBudget` and `tooLarge` records in
  `verification.snapshotOutcomes`.
- `maxConcurrentReads` and `longestReadMs`: the snapshot reads in flight at
  once, from the `tenant verification snapshot` records (written as a read
  ends, with its `durationMs`).
- `fullPathTenants`: verifications that sent a tenant to the full path
  (drift plus inconclusive).

`cpuProfile.checkRestrictionsSeconds` (every case) is the profile's samples
whose stack holds the verifier's restriction check.

Scenario-specific: `lostStatements` and `lossyTouchedTenants` (S4, S8),
`restartAfterCompleted` and `restartAtSeconds` (S5), `stormTenants` and
`stormReconcilesPerTenant` (S10), `reconciles` (every case: reconciles
that finished in the window, whatever their result).

Each result also records the production, harness and measured commits (and
whether the tree was dirty), the Go version, `GOMAXPROCS`, the envtest
`kube-apiserver` and `etcd` versions, the workers, the latency profile, the
CPU quota and its cgroup `cpu.max`, and the fixture seed.

## CPU-quota profile

`BENCH_CPU_QUOTA=<q>` (a systemd `CPUQuota=` value; `50%` is the chart's
500m limit) runs every case with the operator under that CPU limit. For
each case the test process starts a fresh envtest control plane itself,
outside any quota, writes its endpoint and admin credentials to a private
kubeconfig, and re-executes the test binary for that one case inside
`systemd-run --user --scope -p CPUQuota=<q>`; the child connects to the
control plane instead of starting one, runs the case and writes its result.

What the quota holds:

- the operator: the reconciler, its manager, cache, client and verification
  hashing, as in the operator's pod;
- the in-memory fake MySQL, which this harness cannot move out of the
  operator's process. In production MySQL runs elsewhere, so under the
  quota the operator gets less CPU than it would: read Fake MySQL CPU s /
  statements next to Operator CPU s to see how much of the quota the fake
  took;
- the harness's observer and samplers (Operator CPU s excludes them).

The API server and etcd run outside the quota, as they do in production.
Go sizes `GOMAXPROCS` from the cgroup's limit (recorded per result), as it
does in the pod. The child reads its cgroup's `cpu.max` and fails when it
has no limit (a user session without the cpu controller delegated), and the
run fails without `systemd-run`: there is no fallback that would measure a
different constraint.

## Snapshot micro-benchmark (`SNAP`)

The envtest scenarios' process heap includes the in-process fake MySQL and
the harness, so it cannot be compared with the operator's memory limit.
`SNAP` measures the snapshot alone: it reads snapshots with
`readTenantSnapshotCharged` from a static in-memory server whose rows (all
`[]byte`, as the MySQL text protocol returns them, so the snapshot copies
them as it copies the driver's buffers) are built before anything is
measured, and measures the live heap after a full collection before and
after. For every `BENCH_TENANTS` size:

| Case | Fixture | Reports |
|---|---|---|
| SNAP-1 | The sweep fixture's mix (one `users[]` principal on two hosts every 5th tenant, a `grants[]` entry every 10th), 3 non-cohort restrictions per account, real `caching_sha2_password` hashes at 5000 rounds | Charged against measured heap (must be 1x to 2x), read time, `verifyTenant` over every tenant (all must verify) |
| SNAP-11 | Every tenant grants to one principal holding a restriction on every tenant's schema; the operator account 50 restrictions | The restriction check over every tenant before (each account's whole decoded array judged by `decide`, the code path before #400, kept as `checkRestrictionsArrayScan`) and after (the snapshot's folded index) |
| SNAP-11b | Every managed account holds 200 restrictions on schemas outside the cohort | What the snapshot keeps of them (nothing), charged and heap, against the same columns decoded whole and kept (`unfilteredHeapBytes`, what the snapshot held before #400) |
| SNAP-12 | 2 and 4 groups of the SNAP-1 mix read concurrently into one cache | Peak charged bytes and heap held together, as at a site loss |

Results: `<out>/snap/results.json` and `<out>/snap/summary.md`.

## What it does not measure

- Other controllers. Only the MysqlDatabase reconciler runs; the topology
  manager's and the other reconcilers' load on the same API server and cache
  is absent.
- Real MySQL. The fake answers in microseconds unless a latency profile
  adds delay; it models ACL statements, not storage or replication I/O.
  Correctness against real MySQL comes from the docker-backed native tests
  (`test/NATIVE_TESTS.md`).
- API server and etcd CPU.

## Seed fidelity

Seeding writes status and MySQL state directly, so the benchmark is only
honest if that equals what the reconciler would have produced.
`TestTenantSweepSeedFidelity` (no build tag, under a second, so `make test`
runs it) reconciles 20 mixed tenants to Ready through the real reconciler,
then requires `seedReadyStatus` to give an identical status (timestamps
excluded) and `SeedTenant` an identical fake MySQL
(`SemanticDigest`). When the Ready stamp, the receipt or
`computeDatabaseHash` changes, the test fails until `seedReadyStatus`
follows. S1 is a second check: over a faithful seed it issues no SQL at
all.

## Latency profiles

`zero` adds no delay. `calibrated` adds, per call, the median connection
handshake (`DialDelay`, 0.5 ms), write statement round trip
(`StatementDelay`, 2.5 ms) and read query round trip (`QueryDelay`, 0.2 ms)
of a `mysql:9.7` container on barry over loopback, measured on 2026-12-14,
and serializes account and grant statements as MySQL's ACL lock does
(`ACLStatementsSerialized`). The values live in `benchCalibratedLatency`.
They are a sensitivity setting, not a production estimate: a production
primary is across a network, under load, and replicating.

Recalibrate with a disposable container (record it in the dev-environment
log):

```bash
docker run -d --rm --name bench-calibrate -e MYSQL_ROOT_PASSWORD=pw -p 127.0.0.1:33306:3306 mysql:9.7
# once it accepts connections, as an operator-like account: time 200
# connects (TCP, auth, ping); 200 rounds of the writes the reconciler sends
# (ALTER DATABASE, CREATE USER IF NOT EXISTS, ALTER USER ... IDENTIFIED BY,
# GRANT ... ON `db`.*) and of its reads (SCHEMATA and mysql.user existence,
# @@GLOBAL.partial_revokes, SCHEMA_PRIVILEGES); take the medians and update
# benchCalibratedLatency.
docker stop bench-calibrate
```

## Before, intermediate and after

The "before" numbers come from the commit that adds this harness
(5f0aca8f), whose production code is identical to the commit it measures
(each result records `productionSHA` and whether the production tree was
dirty); run them with that commit's harness and its document. Run the same
command on later commits with a different `BENCH_OUT` and compare the
`summary.md` tables, minding "Comparing with the before results" above.
S1 to S6 exist in both; S7 to S10 and S8U only after.
S11, S12, S12K4, S12B, S12C and `SNAP` exist only from #400 on.

## Snapshot memory budget results (#400, 2026-12-14)

Measured on barry (16 CPUs, `GOMAXPROCS` 16, latency `zero`, 4 workers,
one rep, envtest Kubernetes 1.36.2) at a load average of 17 to 43 from
other jobs: the CPU and wall times are noisy, the byte counts are not.

Micro-benchmark (operator heap only):

| Case | N | Groups | Charged MiB | Peak charged MiB | Heap MiB | Charged / heap | checkRestrictions before → after s | Unfiltered heap MiB |
|---|---|---|---|---|---|---|---|---|
| SNAP-1 | 1000 | 1 | 1.30 | 1.46 | 0.98 | 1.33 | | |
| SNAP-1 | 5000 | 1 | 6.48 | 7.29 | 4.51 | 1.44 | | |
| SNAP-11 | 1000 | 1 | 1.36 | 1.52 | 1.07 | 1.27 | 0.022 → 0.0075 | |
| SNAP-11 | 5000 | 1 | 6.78 | 7.60 | 4.69 | 1.45 | 0.489 → 0.030 | |
| SNAP-11b | 1000 | 1 | 1.08 | 1.24 | 0.86 | 1.25 | | 22.6 |
| SNAP-11b | 5000 | 1 | 5.38 | 6.20 | 3.78 | 1.42 | | 112.6 |
| SNAP-12 | 5000 | 2 | 13.19 | 14.86 | 9.18 | 1.44 | | |
| SNAP-12 | 5000 | 4 | 26.38 | 28.77 | 18.51 | 1.43 | | |

Envtest scenarios at N=5000 per group (process heap includes the fake
MySQL and the harness):

| Scenario | Groups | Budget MiB | One snapshot MiB | Peak charged MiB | overBudget reads | Full path | Verified | checkRestrictions CPU s | Process peak heap MiB | Wall s |
|---|---|---|---|---|---|---|---|---|---|---|
| S11 | 1 | 64 | | 7.6 | 0 | 0 | 5000 | 0.09 (of 13.0 operator) | 168 | 17.7 |
| S12 | 2 | 64 | 7.35 | 13.8 | 0 | 0 | 10000 | 0.21 | 260 | 26.3 |
| S12K4 | 4 | 64 | 7.35 | 26.9 | 0 | 0 | 20000 | 0.39 | 489 | 64.8 |
| S12B | 4 | 11.0 (1.5 snapshots) | 7.35 | 11.0 | 12 | 0 | 20000 | 0.51 | 485 | 132.5 |
| S12C | 1 | 3.7 (0.5 snapshot) | 7.35 | 3.7 | 0 (1 `tooLarge`) | 5000 | 0 | 0.00 | 152 | 11.5 |

Every case ended with nothing charged (`usedAtCloseBytes` 0) and no
incorrect tenant. The regression controls ran with the budget on (64 MiB)
and converged with no incorrect tenant: S7 12.7 s, S8 15.6 s, S9 390.5 s
(its 6-minute outage included), S10 bounded over its 60-second window.

What this shows:

- **Estimator.** Charged bytes are 1.25x to 1.45x the measured heap at
  every size, inside the [1x, 2x] band `TestSnapshotEstimatorCalibration`
  pins.
- **Several groups at once.** Every group's snapshot was held until its
  sweep drained, so K groups' snapshots coexist: about 7.3 MiB charged and
  4.5 MiB of heap per 5000-tenant group, 28.8 MiB charged (18.5 MiB heap)
  for four. Their reads did not overlap (`maxConcurrentReads` 1 in S12 and
  S12K4): the controller's one work queue hands every worker the first
  group's tenants, which all join its read. Overlapping fills are covered
  by SNAP-12 and the unit and component tests instead.
- **Contention.** With the budget at 1.5 snapshots (S12B) the four groups
  were read one after another: 12 `overBudget` refusals, no tenant re-applied,
  every tenant verified, the peak exactly at the limit. The sweep took about
  twice as long as with room (132.5 s against 64.8 s), well inside the
  5-minute verification bound.
- **Intrinsic.** A group whose snapshot alone exceeds the budget (S12C) was
  read once, refused, and its tenants re-applied: no retry storm.
- **Restriction filtering.** 200 restrictions per account on other schemas
  (SNAP-11b) cost 112.6 MiB of heap per 5000-tenant group when the snapshot
  kept each account's whole array, as it did before #400; filtered to
  cohort schemas it keeps none of them (3.8 MiB for the whole snapshot).
- **Restriction index.** One `grants[]` principal restricted on all 5000
  tenant schemas: the restriction check over every tenant fell from 0.489 s
  to 0.030 s (SNAP-11); in the end-to-end sweep (S11) it is 0.09 s of the
  operator's 13 s.

Projection against the chart's 256Mi limit. The default budget is 64 MiB
(a quarter of the limit) and the soft memory limit about 230 MiB. 64 MiB
charged is about 45 MiB of snapshot heap (charged/heap 1.43), enough for
eight 5000-tenant groups of the SNAP-1 shape at once; past that, groups wait
for each other instead of growing the heap. Before #400 nothing bounded it:
one 5000-tenant group with 200 foreign restrictions per account held over
100 MiB, two such groups exceed the limit. The budget bounds the snapshots
only: the informer caches, the topology managers and every other controller
live outside it, and this benchmark cannot measure them apart from the fake
MySQL (the envtest process heaps above include it), so it does not claim that
the operator fits 256Mi in every configuration.
