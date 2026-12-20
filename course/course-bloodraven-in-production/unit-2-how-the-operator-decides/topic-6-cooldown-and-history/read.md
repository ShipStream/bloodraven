# Cooldown, history, and the one exception

`playground` has just failed over. `iad` is gone, `pdx` is primary, the counter is writing again.
The table will happily select another promotion the second `pdx` looks unreachable. The thing that
stops that flap is memory: `spec.failoverCooldown`. Almost everyone overestimates its reach.

## One guard, and only one

`spec.failoverCooldown` defaults to `5m`, both in the CRD and in the operator's own fallback when the
pointer is nil. The playground overrides it to `30s` so you can experiment without waiting. It cannot
be switched off: admission accepts 30s to 24h and refuses `0` outright, rather than reading it as the
default.

It is enforced in exactly one place: immediately before the promotion call, after the table has
already chosen a candidate.

```go
if !lastFailover.IsZero() && tm.clock.Since(lastFailover) < tm.failoverCooldown {
    retryAt := lastFailover.Add(tm.failoverCooldown)
    tm.logger.Info("failover blocked by anti-flap cooldown",
        "lastFailover", lastFailover, "cooldown", tm.failoverCooldown, "retryAt", retryAt)
    tm.armCrossSiteRetryAfter(retryAt)
    return
}
```

One `if`, one `msg` with three fields, one retry armed, one `return`. That is the entire mechanism.
The table still evaluated, the candidate was still ranked, the status condition still says
`SiteUnhealthy` — the operator simply declined to promote *yet*.

The armed retry is what makes it a delay rather than a veto. Cross-site actions fire on state
transitions, and a dead primary that stays dead produces no new transition, so without the retry a
blocked failover would wait for the dead site to come back. With it, the operator re-evaluates the
topology at `retryAt`, the instant the cooldown expires, and promotes then if the picture still calls
for it.

## What it does not suppress

Here is where wrong mental models get built. Operators read "cooldown" and picture a five-minute
freeze on the group. It is not that. Every other mutating action in the poll cycle runs from its own
call site, and none of them consults `tm.failoverCooldown`.

| Still runs during the cooldown | Consequence for `playground` |
| --- | --- |
| Split-brain fencing | A second writable site is fenced on the next poll, not five minutes later |
| Non-promotable fencing | A writable `reader` is fenced every poll, unconditionally |
| Source convergence | `iad`, when it returns, is repointed at `pdx` immediately |
| Old-primary recovery | The `STOP REPLICA` / `RESET REPLICA ALL` / `CHANGE REPLICATION SOURCE` rejoin proceeds |
| Reclone | A `reclone-site` annotation is honoured while the cooldown ticks |
| DNS reconcile | The `DNSEndpoint` is re-applied every poll regardless |

Then the sharp edge. The **ordered-update handoff promotion is not cooldown-gated at all** — grep
`updater.go` for `cooldown` and you get nothing. Yet its completion callback calls `recordPromotion`,
the handoff's form of `recordFailover`, and increments `bloodraven_failovers_total`. So during a
rolling spec change your failover counter can move, your dashboards can page, and the cooldown was
never consulted, never logged, never relevant. If you alert on that counter, alert on the ordered-update log lines too.

## The history, written twice

The failover record — its time and target — goes to two durable places on every promotion: the CR
**status subresource** (`status.lastFailover.time` and `.target`), and two annotations on the object's
own metadata, written together in a single JSON merge patch.

```widget
{"type":"anatomy","title":"bloodraven.shipstream.io/last-failover-target","parts":[{"text":"bloodraven.shipstream.io/","label":"domain prefix","note":"Namespaces the key to this operator. Everything Bloodraven stamps on an object — planned failover, reclone, chaos markers — shares it."},{"text":"last-failover","label":"record noun","note":"Names the promotion event. On its own this is the sibling key bloodraven.shipstream.io/last-failover, whose value is the promotion instant as RFC3339 UTC at second precision."},{"text":"-target","label":"target qualifier","note":"Switches the value from the instant to the promoted site name, verbatim. Never written alone — both keys go in one JSON merge patch, so a reader never sees a timestamp without its target."}]}
```

The duplication is deliberate, and the code says so in a comment. Status is a **subresource**: writes
to it travel a separate API path, with their own RBAC rule and their own admission plugins. A broken
webhook or a missing `mysqlfailovergroups/status` grant can silence status writes for hours while
ordinary object patches keep succeeding — and vice versa. Two independently-failing paths mean a
promotion has to lose both before the cooldown forgets it happened.

```widget
{
  "type": "compare",
  "title": "Two durable copies of the same fact",
  "rows": [
    {
      "aspect": "Which API path writes it?",
      "cells": [
        "The status subresource — a separate endpoint from the object itself",
        "The object's own metadata, via a JSON merge patch on the parent resource"
      ]
    },
    {
      "aspect": "What RBAC does that need?",
      "cells": [
        "mysqlfailovergroups/status",
        "mysqlfailovergroups (patch on the resource itself)"
      ]
    },
    {
      "aspect": "Which wins on rehydration?",
      "cells": [
        "Wins a tie — equal timestamps mean the same promotion",
        "Wins only when strictly later than the status copy"
      ]
    }
  ],
  "columns": [
    {
      "label": "status.lastFailover"
    },
    {
      "label": "bloodraven.shipstream.io/last-failover"
    }
  ]
}
```

On restart the operator reads both and installs **the later one**, guarded by
`FailoverClockSkewGrace = 5 * time.Minute`: a copy stamped more than five minutes ahead of local time
is discarded rather than installed, because the cooldown gate treats negative elapsed time as still
active and a future-dated record would wedge promotion indefinitely. Ties go to status. That tie rule
is why the annotation is written at second precision — matching what `metav1.Time` serialises — so
the same promotion produces an exact tie rather than an annotation that always looks newer.

## The one exception: re-asserting a fenced primary

There is a wedge the pure table cannot escape. Every site is read-only, none is unreachable, so the
table refuses to elect and raises `NoPrimary`. But the operator holds history the table refuses to
consult: `status.lastFailover.target` names the site it already made authoritative. If that site is still
GTID-complete, restoring its writability cannot lose a transaction or create a second primary.

A group that has never failed over has no `lastFailover.target`, so the operator falls back to
`lastActiveSite`: the last site it saw as the group's unique writable primary, restored from
`status.activeSite` after an operator restart. `NoPrimary` blanks `status.activeSite`, so the
operator also keeps `status.fenceGate.lastPrimary`, the last *pod* it saw as the unique writable
primary, which nothing but a new primary replaces. Either one is re-asserted from any fence, the
`read_only=ON` every restarted `mysqld` boots with included, exactly like a failover target. That
is what heals a primary whose own sidecar fenced it during an operator outage that no peer could
report (its only peer's sidecar was down): the operator re-asserts it when it returns, instead of
waiting for a human.

Every one of these must hold:

- No subsystem gate active — bootstrap blocking cross-site, ordered update, topology frozen, planned
  failover in flight.
- The re-assert rate limit is satisfied, and no promotion is still pending confirmation.
- Every non-target peer is `ReadOnly` — not writable, not unreachable, not unknown — both in the
  operator's debounced state and on a live `@@read_only` read just before the re-assert, so a peer
  that has only just turned writable cannot become a second primary.
- The target is `ReadOnly` **and** promotable (`role: PrimaryCandidate`).
- The target's `GTID_EXECUTED` contains the recorded promotion GTID set **and** every peer's
  `GTID_EXECUTED`.
- The pod about to be made writable is the site's only possible writer: every other pod of the
  site the operator heard from recently has proven its fence, and it is the recorded last primary's
  pod (`podCheck=samePod`) or no pod the operator never heard can still hold a lease
  (`podCheck=ghostFree`).

Fail the GTID parse and the operator does not fall through — it **refuses**:

```
primary re-assert refused: recorded promotion GTID set failed to parse — status corrupted or manually edited?
```

The safety argument rests on that recorded invariant being trustworthy. An unreadable invariant is
not a satisfied one, so skipping the gate would be exactly backwards. If you see this line, someone
edited status by hand.

On success, verbatim, at `WARN`:

```
re-asserting fenced promoted primary: no site is writable and the last failover target is GTID-complete; restoring writability
```

with fields `site`, `authority` (`lastFailoverTarget`, `lastActiveSite` or `lastPrimary`), `pod` and
`podCheck`, followed by
`bloodraven_primary_reassert_total{site}`. A steadily climbing counter
means something keeps fencing your primary — look at sidecar connectivity, not at the operator.

## The timing that surprises people

The re-assert rate limit reuses the `failoverCooldown` **duration**, but measures it against a
**separate timer**, `lastReassert`, which is never compared against `lastFailover`. Concretely: on
the shipped 5 m default, `pdx` is promoted at T+0, the promotion takes the measured 12.0 s, and at
T+2m the whole group goes read-only. A second automatic promotion is blocked — 2 m is less than 5 m.
A re-assert is not, because `lastReassert` is still zero. On the playground's `30s` cooldown the
same asymmetry compresses: automatic promotion is blocked until T+30s (leaving 30 − 12.0 = 18.0 s of
block after a 12.0 s failover), while the first re-assert is available immediately.

One last field while you are here, because its history is a lesson in itself. `spec.updateStrategy`
is an object whose `type` takes `OrderedUpdate` (the default) or `Recreate`, and it does two different things to the same spec
change. Under `OrderedUpdate` the reconciler deliberately leaves existing site Deployments alone; the
runner then notices the drift between the desired spec hash and the live Deployment annotation and
hands the rollout to the ordered updater, one site at a time. Under `Recreate` the runner clears the
drift list outright and the reconciler patches every site Deployment in one pass, so their pod
restarts may overlap — which is exactly the both-sites-down window `OrderedUpdate` exists to avoid.
Reach for `Recreate` only when you are certain you can afford to lose the primary and the standby at
the same moment.


## Where that leaves you

You can now look at a decision the table selected and say whether it will actually execute right now,
and when a blocked one will: promotion is gated until `retryAt`, everything else is not, and the ordered-update handoff sidesteps the gate while
still moving the counter. You can find the failover history in both durable places and say which one
a restarted operator believed. What you cannot yet do is watch it happen — the next topic follows one
poll cycle through the structured log, using the `msg` strings the operator promises not to change.
