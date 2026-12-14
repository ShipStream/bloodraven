# Tenant-sweep benchmark

`TestTenantSweepBench` measures what a failover (and a few neighbouring
events) costs the MysqlDatabase reconciler when a group carries thousands of
tenant databases (issue #390). It is opt-in, slow, and never run by
`make test` or CI.

It runs a real API server (envtest), the real `MysqlDatabaseReconciler` under
a real controller-runtime manager, and the in-memory MySQL of
`internal/testing/fakemysql` with one server per site. The operator-side
costs are real (cache reads and deep copies, API writes, watch traffic,
queueing, reconcile CPU). MySQL is a model, so SQL counts are exact and
repeatable but SQL latency is whatever the latency profile says.

Files:

- `internal/controller/tenantsweep_bench_test.go` (build tag `tenantbench`):
  configuration, scenarios, the measured window, results and `summary.md`.
- `internal/controller/tenantsweep_bench_measure_test.go` (same tag): API,
  cache, status, queue, CPU and allocation measurement.
- `internal/controller/tenantsweep_seed_test.go` (no tag): the fixtures,
  `seedReadyStatus` and `TestTenantSweepSeedFidelity`.
- `internal/testing/fakemysql`: the MySQL model, shared with the component
  tests.

## Running it

```bash
export KUBEBUILDER_ASSETS="$("$(go env GOPATH)/bin/setup-envtest" use 1.36.2 -p path)"
make bench-tenant-sweep                                   # everything: 1000/3000/5000 x S1-S6 x 3 reps
BENCH_TENANTS=200 BENCH_REPS=1 make bench-tenant-sweep    # a quick pass over every scenario
BENCH_TENANTS=1000 BENCH_SCENARIOS=S2 BENCH_REPS=1 make bench-tenant-sweep
```

The target fails at once, naming `setup-envtest`, when `KUBEBUILDER_ASSETS`
is unset. `make vet` vets the tagged files, so the benchmark keeps compiling
even though nothing runs it routinely.

| Variable | Default | Meaning |
|---|---|---|
| `BENCH_TENANTS` | `1000,3000,5000` | Comma-separated tenant counts (at least 10 each). |
| `BENCH_SCENARIOS` | all | Comma-separated scenario ids (`S1`..`S6`). |
| `BENCH_REPS` | `3` | Repetitions of every (size, scenario). |
| `BENCH_LATENCY` | `zero` | `zero` (no SQL latency) or `calibrated` (see below). |
| `BENCH_DIAL_DELAY`, `BENCH_STATEMENT_DELAY`, `BENCH_QUERY_DELAY` | profile | Override the profile's delays (Go durations). |
| `BENCH_WORKERS` | `4` | Reconcile workers. Until the reconciler has a setting for it, any other value is refused. |
| `BENCH_SEED` | `1` | Fixture seed: which tenant gets which shape, and every password. |
| `BENCH_CASE_TIMEOUT` | `45m` | Bound on one case (seeding, baseline and convergence each). |
| `BENCH_OUT` | `bench-results/tenant-sweep/<HEAD sha>[-dirty]/` | Output directory (`bench-results/` is gitignored). |
| `BENCH_FIDELITY_TENANTS` | `20` | Tenants in `TestTenantSweepSeedFidelity`. |

barry also runs CI runners and other heavy jobs. Check `uptime` and
`/proc/pressure/cpu` before a run you mean to compare; every result records
the load average and CPU pressure at the start of its case.

## What one case does

Every (size, scenario, rep) gets a fresh envtest (fresh etcd), so nothing
leaks between cases.

1. **Seed (unmeasured).** A fixture client with no rate limit creates the
   namespace, the group (sites `dc1` and `dc2`, both PrimaryCandidate, active
   `dc1`), its operator Secret, and N tenants with 32 workers: each tenant's
   Secrets, its CR (finalizer already present) and its Ready status written
   through the status subresource by `seedReadyStatus`. Both fake servers get
   the operator account, the shared `grants[]` principal (`maester`),
   `partial_revokes=ON`, and every tenant's MySQL state through
   `SeedTenant`, which writes state directly (no statement, no binlog, no
   counter). `dc2` starts `super_read_only`, as a replica.
   The fixture mix is 70% owner only, 20% owner plus one `users[]` entry on
   two hosts (`10.0.%`, `192.168.1.0/24`) with resource limits, 10% owner
   plus one `grants[]` entry on `maester`.
2. **Operator.** A manager runs only the MysqlDatabase reconciler, set up by
   its own `SetupWithManager` as `cmd/bloodraven` does, with the event
   recorder production uses and logs encoded as production encodes them
   (JSON, Info) and then discarded. Its `rest.Config` has `QPS=-1`, as
   production's does (client-side rate limiting off; the API server's
   priority and fairness still applies), and a counting transport installed
   before `ctrl.NewManager`. The reconciler's client is wrapped by
   `countingClient`. Fixture and observer traffic does not go through either.
3. **Baseline (unmeasured, S2 to S6).** The manager starts over the seeded
   tenants and the harness waits for quiescence: the controller's work queue
   (`workqueue_depth`, ready items) empty, no active worker, and
   `controller_runtime_reconcile_total` unchanged for 5 seconds.
4. **Measured window.** It opens immediately before the scenario's trigger
   write and closes at quiescence after convergence (below).

## Scenarios

| Id | Trigger | Converged when |
|---|---|---|
| S1 | Start the manager over N Ready tenants (leader start, cold cache). | Every tenant observed Ready on `dc1`, then quiescent. |
| S2 | Unplanned lossless failover: `dc2` receives all of `dc1`'s binlog; one group status write moves `activeSite` to `dc2`, bumps `topologyGeneration`, records `lastFailover` with the next sequence and marks `dc1` Unreachable; `dc2` stays `super_read_only` for 3 s (writes fail with MySQL error 1290), then turns writable and a second write marks it Writable with its `serverUUID`. | Every tenant Ready with `status.activeSite=dc2`, `dc2` passes every tenant's contract, quiescent. |
| S3 | Planned failover through the planned-failover engine's own status sequence: Admitting, Fencing (`dc1` goes `super_read_only`), Draining, WaitingForLag (10 s), Promoting (then the topology manager's record of the promotion, S2's moves), Publishing, Succeeded. Steps other than the lag wait take 0.5 s. | As S2. |
| S4 | Lossy failover. Before the window (unmeasured): owner password rotations on 1% of tenants, a `users[]` limit change plus privilege narrowing on 1% (tenants with a `users[]` entry), and 5 new tenants, all applied on `dc1`. Then S2, with `dc2` promoted from `dc1`'s binlog minus exactly those changes. | As S2, against the changed desired state (`dc2` must have been repaired). |
| S5 | S2, then the manager is stopped once 30% of tenants have converged and a new one (cold cache) is started. | As S2. |
| S6 | One tenant's spec edit (owner privileges narrowed to SELECT, INSERT, UPDATE, DELETE). | That tenant Ready at its new generation, `dc1` passes its contract, quiescent. |

S3 waits for the next MySQL write in a planned failover only through the
group status; the source and target servers change state as the engine
would leave them (fenced source, promoted target).

## What every number means

Each case writes `<scenario>-n<N>-<latency>-rep<k>.json` and a CPU profile
(`.cpu.pprof`). After every case `summary.md` is regenerated from every JSON
file in the output directory: one row per (scenario, N, latency), each cell
the median across reps with [min–max].

Times (seconds from the start of the window):

- `wallSeconds` (summary: Wall s): until the later of the last expected
  tenant's completion and the last reconcile activity. It does not include
  the 5-second quiet period that proves quiescence. Pending tenants waiting
  on the reconciler's 15-45 s retry timer are inside it, because they are
  inside the real failover too.
- `convergedSeconds`: the last expected tenant's completion.
- `lastActivitySeconds`: the last time the queue was non-empty, a worker was
  active, or a reconcile finished.
- `triggerAckSeconds`: until the API server acknowledged the trigger write.
- `status.completionP50/P95/P99Seconds`: per-tenant completion times (the
  first informer event in which the tenant meets the scenario's condition).

Tenant status, from an event handler on the manager's own MysqlDatabase
informer (no extra API load), keyed by UID. "Ready" means phase Ready, the
Ready condition True and `observedGeneration` equal to `generation`.

- `previouslyReadyTenantsThatLeftReady` (summary: Left Ready): tenants Ready
  when the window opened that were observed not Ready at least once.
- `readyFalseTransitions`: every observed Ready to not-Ready transition.
- `maxSimultaneouslyNotReady` (summary: Max not Ready).
- `tenantSecondsNotReady`: summed over tenants, inside the window.
- `phaseTransitions`: observed phase changes by pair. The informer
  coalesces updates, so a transition the cache never held is not counted.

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
  the watch map functions do), and `cache.listItems` (summary: List items).

SQL, per fake server, counted when a call arrives (before any latency,
read-only refusal or injected fault):

- `queries`, `execAttempts`, `mutations` (statements that executed and
  would be binlogged: everything but `SET GLOBAL`), `failures` (any error,
  including 1290), `rowsReturned`, `dials`, `authAttempts`, `authFailures`.
- `targetSQL` is the server the scenario converges on (summary: SQL
  mutations, Dials). `oldPrimaryMutations` is the number of statements that
  executed on `dc1` after a failover's trigger (summary: Old-primary
  writes; n/a without a failover).

Process (the test process only):

- `processCPUSeconds` (getrusage, user plus system) and `allocBytes`,
  `allocObjects` (`runtime/metrics`) over the window. They include the
  operator, the fake MySQL and the harness; they exclude the API server and
  etcd, which run as separate processes.
- `cpuProfile`: the window's CPU profile, attributed with
  `go tool pprof -traces`. A sample whose stack contains
  `internal/testing/fakemysql` is fake MySQL; one whose stack contains a
  harness frame (identifiers starting with `bench`, `TestTenantSweep` or
  `seedReadyStatus`) is harness; the rest is operator (summary: Operator
  CPU s), broken down by the package of the leaf frame. `countingClient` is
  a pass-through and counts as operator. Profiling samples at 100 Hz, so
  small windows carry a few samples.

Correctness:

- `incorrectFinalStates` (summary: Incorrect): tenants whose final MySQL
  state fails the contract oracle `fakemysql.Server.AssertTenant` on the
  target server, plus expected tenants that never completed or were not
  Ready when the window closed (a tenant can count twice). It must be 0.
  The oracle checks the schema and its defaults; for the owner and every
  `users[]` principal an account on exactly the declared hosts, with the
  declared password, exactly the declared privileges and the declared
  limits; and for every `grants[]` entry exactly the declared privileges at
  `%`. It is written from the CRD's contract, not from the reconciler.

Each result also records the production, harness and measured commits (and
whether the tree was dirty), the Go version, `GOMAXPROCS`, the envtest
`kube-apiserver` and `etcd` versions, the latency profile and the fixture
seed.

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
(`SemanticDigest`). When the Ready stamp or `computeDatabaseHash` changes,
the test fails until `seedReadyStatus` follows. S1 is a second check:
over a faithful seed it issues no SQL at all.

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

The "before" numbers come from the commit that adds this harness, whose
production code is identical to the commit it measures (each result records
`productionSHA` and whether the production tree was dirty). Run the same
command on the later commits with a different `BENCH_OUT` and compare the
`summary.md` tables.
