# The steps of a promotion

`playground` is healthy. `iad` is writable, `pdx` and `reader` are read-only, and the counter application is
reading and writing through `mysql-playground-primary` without complaint. You can already predict which
matrix row fires and which site becomes the candidate. Stop predicting and pull the plug.

```bash
kubectl -n bloodraven-playground scale deployment mysql-playground-iad --replicas=0
kubectl -n bloodraven-playground get mysqlfailovergroup playground \
  -o jsonpath='{.status.activeSite}{"\n"}'
```

Watch `status.activeSite` go from `iad` to `pdx`. Keep the counter running — the interesting part of
this unit is what the application experiences.

## Getting the injection right

The tempting injection is `kubectl delete pod --grace-period=0 --force`. It is a race, not a fault.
The debounce never watches pod objects: it counts polls that mysqld fails to answer. The Deployment
respawns the pod in about 8 s, and while the deleted pod's stale endpoint black-holes the operator's
probes, the operator can collect fewer than `failureThreshold` failures before the new pod answers. Then
no failover happens at all, and the returning primary, which boots `read_only=ON`, is simply
re-asserted. If the respawn runs long enough the operator does fail over, and the old primary comes
back read-only as a site to recover rather than a second writable one. You cannot tell in advance
which you will get.

That is why scenarios 01 and 09b both hold the site down with scale-to-0: **determinism**. Scenario 09b
force-deleted the primary until a chaos round found that the delete sometimes produced no failover at
all; it scales to zero now. The no-failover cases are different in kind:

| Injection | What survives | Does it fail over? |
| --- | --- | --- |
| `scale deployment --replicas=0` | nothing | Yes, and the site stays down |
| `delete pod --grace-period=0 --force` | PVC, Service, node | Maybe — it races the ~8 s respawn, and a pod that answers before three failed polls is re-asserted, not failed over |
| SQL `SHUTDOWN`, restart in place (scenario 16) | pod, PVC, IP | Maybe — 16 accepts either outcome, depending on the kubelet's restart speed against the ~6 s window |
| Pod crash, PVC intact | data | Maybe — the operator never looks at the PVC: a restart that answers before three failed polls is re-asserted, a slower one (a long InnoDB crash recovery) is failed over. Either way the site keeps only what its own durability settings kept |

## The sequence the code actually runs

`FailoverController.ExecuteWithOptions` in `internal/controller/failover.go` runs steps 1 to 10, and
it is short enough to read in one sitting; its caller in `topology.go` confirms writability
synchronously (step 11) before it records the failover and flips DNS. There are eleven steps. What matters about each is not
what it does — you can guess most of that — but whether an error aborts the failover or merely
produces a log line.

```widget
{
  "type": "order",
  "title": "Order the steps of a promotion",
  "items": [
    "Fence the old primary — SET GLOBAL super_read_only = ON — Warns when the old primary does not answer, the usual case and the whole reason you are here. Refuses the failover only when a failed fence leaves an old primary that still answers writable.",
    "Kill application connections on the old primary, only once it is fenced — Warns only. SELECT id FROM information_schema.processlist WHERE id != CONNECTION_ID() AND command NOT IN ('Binlog Dump', 'Binlog Dump GTID'), then KILL per row.",
    "Wait for the candidate to catch up with a fenced old primary, 30 s budget — Runs only when the fence was answered. A candidate that does not execute the old primary's whole fenced GTID set refuses the failover before anything reaches the candidate, unless the old primary stops answering for 5 s during the wait: then the promotion goes on without what the candidate is missing.",
    "Relay-log drain on the candidate, 30 s budget — Non-fatal. On timeout the operator logs a warning and promotes anyway.",
    "STOP REPLICA — Fatal. Execute returns the error and no promotion happens.",
    "RESET REPLICA ALL — Fatal. Returns immediately on error.",
    "Record the promotion GTID — SELECT @@global.gtid_executed — Non-fatal. A warning only; promotion continues without the record.",
    "Rotate the candidate's binary log — FLUSH BINARY LOGS — Non-fatal. Best effort, on a connection of its own, bounded at 1 s: an error or a timeout is a warning and the promotion continues. What the site logged as a replica is then in sealed files, and its first write as the primary opens a new one.",
    "SET GLOBAL super_read_only = OFF — Fatal.",
    "SET GLOBAL read_only = OFF — Fatal.",
    "Writable confirmation — Synchronous, in the same call stack. On failure the operator logs that promotion succeeded but DNS was not flipped, and returns."
  ]
}
```

Read the fatality column as a design statement. A fence that fails because the old primary does not
answer does **not** block promotion; neither does a failed connection kill, an exhausted drain, a GTID
read that errors, or a binary log rotation that fails or times out. The only statements the operator
refuses to proceed past are the four that change the candidate's own replication and read-only state;
the refusals in steps 1 and 3 are about the old primary, and they come next. Note too what the kill query's `WHERE` clause protects: `Binlog Dump` threads are excluded, so killing
application sessions does not tear down replication.

## When the old primary answers

Declaring the primary `Unreachable` does not prove it is dead. It may be flapping or overloaded, the
failed polls may have crossed a partition the replica is not behind, or it may have come back between
the last poll and the fence. Two gates handle the primary that turns out to be alive, and both refuse
the failover before anything is sent to the candidate. Both need the old primary to answer the
operator at fence time. A partition that cuts only the operator's path to a live primary, while its
clients and the replicas still reach it, passes neither gate: the probe and the fence fail, the
promotion goes ahead, and the writes the old primary acknowledges after the promotion GTID are lost.
Chaos scenario 60 records exactly that, and it is quarantined as a known gap.

If the fence returns an error but the old primary answered the probe before it, the operator probes it
once more. Read-only now counts as fenced. Writable now refuses the failover: the site is alive and
serving, and promoting the candidate would leave two writable primaries. It is retried 10 s later.

If the fence lands, the old primary is the only copy of whatever it committed that `pdx` has not
fetched, and the relay-log drain only applies what `pdx` already received. So the operator reads the
fenced primary's `GTID_EXECUTED` and polls `pdx` every 100 ms until `pdx` contains it, for at most
30 s. Caught up, the failover goes on at an RPO of zero. If the old primary stops answering for 5 s
during the wait, the failover goes on without it. If `pdx` does not catch up, the failover is
**refused**. One that was already read-only before the fence stays fenced. For an old primary that was
writable before it, the operator tries to lift its own fence; if the site restarted during the wait,
no longer holds what it held at the fence, or cannot be unfenced, it stays read-only and nothing is
writable until a later attempt or a person acts. A refusal is loud: a WARN `failover refused:
candidate has not caught up with the old primary, which answered the fence` with an `oldPrimaryFence`
field saying what happened to the fence, a `PromotionRefusedCandidateBehind` Warning Event, and a
retry 10 s later, then 20, 40, 80 s and every 2 minutes while the same old primary keeps answering. If
it says the fence was not released, read the site's live `read_only` before you do anything else. The price is a write pause of up to 30 s on a primary that
answered, which is the cost of not throwing away transactions whose only holder is still talking to
you. Your `scale --replicas=0` primary answers nothing, so on `playground` both gates stand aside.

## Promotion is two statements, not one

If you learned `read_only=0` as *the* promotion command, you have a wedged-primary gap.
`super_read_only` is the actual barrier: it prohibits updates even from `CONNECTION_ADMIN` or `SUPER`,
which plain `read_only` does not, and it is the variable the sidecar fences with. The operator clears
it first and `read_only` second, and a failure of either is fatal. MySQL couples the two — setting
`read_only=OFF` implicitly forces `super_read_only=OFF` — so the point of knowing both is not the
typing. It is that a site reporting `super_read_only=ON` has been *fenced*, and reading that as "just a
replica" is how people go looking for a wedged primary in the wrong place.

Then the ordering fact that shows the design's paranoia. Once promotion and writable confirmation both
succeed, the operator stamps the durable failover record and increments the failover counter **before**
it touches DNS, so a DNS-provider outage cannot erase the fact that a promotion happened. A failed DNS
flip is logged and heals on the next poll; a forgotten promotion would not.

```widget
{
  "type": "terminal",
  "title": "The completion line",
  "lines": [
    {
      "cmd": "kubectl -n bloodraven-playground logs -l app.kubernetes.io/name=bloodraven | grep 'failover complete'",
      "out": "{\"time\":\"2026-04-30T20:55:52.912585929Z\",\"level\":\"INFO\",\"msg\":\"failover complete\",\"fg\":\"bloodraven-playground/playground\",\"promotedSite\":\"pdx\",\"promotionGtid\":\"0e29fbce-44d6-11f1-b93f-2e1a52f79466:1-9\"}"
    }
  ],
  "caption": "Recorded output. **Run** reveals what is already on the page — nothing executes, and no cluster is contacted."
}
```

## Two things that are not steps

**Node taints are not part of this sequence.** They are a pure function of per-site state transitions,
applied earlier in the same poll by a different code path — writable-to-anything-else adds the taint,
anything-else-to-writable removes it, read-only ↔ unreachable does nothing. A taint appears around a
failover because the same transition triggers both.

**Source convergence is not part of it either.** It is an independent poll stage with its own 20 s
budget, repointing replicas at whichever site is now authoritative. Both are neighbours in the poll,
not links in the chain — which matters the moment one of them fails, because a failed taint or a
failed repoint retries on the next poll rather than aborting a promotion.

## Inside the 30-second drain

The drain lets the candidate apply the relay log it has already received before it takes writes. Its
finish line is a GTID set, not a lag figure: at its first poll it reads `Retrieved_Gtid_Set`, and it
returns as soon as `Executed_Gtid_Set` contains that set. A caught-up candidate passes on the first
poll. Fixing the target at the first poll keeps the drain finite even when the IO thread is still
connected and receiving. `Seconds_Behind_Source` plays no part, which is just as well: it is NULL
whenever the IO thread is down, and that is exactly the state of a candidate whose primary has just
died.

Only an applier error ends the drain early. An SQL-thread error (`Last_SQL_Error`) aborts it; the IO
thread's connect error from the dead primary does not, because the relay log the IO thread already
wrote is still applicable. Between polls it waits 500 ms, doubling to a 4 s ceiling; if the SQL thread
is stopped without an error and relay log is pending, it restarts the thread once. A drain that runs
out its 30 s logs `relay log drain did not complete cleanly, proceeding with promotion` and promotes
with whatever the candidate had applied, and `RESET REPLICA ALL`, two steps later, discards the rest.

## Twelve seconds, and thirty-six

```figure
{
  "src": "assets/img/g4-failover-timeline.svg",
  "alt": "Two stacked timelines on the same 40-second axis. The caught-up case is 6 seconds of detection plus an instant drain, 12 seconds total. The worst case is the same 6 seconds plus a drain that spends its whole 30-second budget, 36 seconds total. Four fatal steps are marked in red.",
  "caption": "Same detection. The only difference is how long the drain takes to apply what the candidate already received.",
  "width": 960,
  "height": 420
}
```

A clean primary kill flips `activeSite` in **12.0 s**, reproducible across nine-plus independent runs
(12.004 s to 12.02 s, one outlier at 13.008 s). The other end of the range is arithmetic: 6 s of
detection plus a drain that spends its whole 30 s budget is **36 s**. The binary log rotation of step
8 adds about 12 ms to either figure, and at most the 1 s it is bounded at. Both figures are for an old
primary that refuses connections, as a scaled-down pod does: it skips the catch-up gate and fails step
1 at once. One that drops packets silently (a powered-off node, a black-holed partition) can spend up to
two 5 s probe timeouts in step 1 before the drain, and one that still answers the fence can add the
gate's 30 s wait, or refuse the failover outright.

The difference is entirely the drain. Both pay the same 6 s of detection — `pollInterval` 2 s ×
`failureThreshold` 3. In the 12 s case the candidate is already caught up and the drain returns on its
first poll. A candidate holding relay log it has received but not applied takes as long as applying
that backlog takes, and the drain spends its whole budget only when the applier cannot finish inside
30 s: a deep backlog, a slow applier, or a deliberate `SOURCE_DELAY`. Scenario 14 builds the backlog
case on purpose: it sets `SOURCE_DELAY` on the replica, seeds five seconds of writes, kills the
primary, and asserts that the new primary holds every seeded row. Learn 12 s typical and roughly 37 s
worst case (6 s detect + 30 s drain + at most 1 s for the binary log rotation), and be able to say which you are looking at. Published wall-clock figures for
failover — anyone's, including Bloodraven's own pages — are estimates; the run recorded under
`playground/chaos-results/` is the measurement, and it is the one you can produce yourself. One caveat before you trust your own stopwatch: the
playground overrides `failoverCooldown` to 30 s against a shipped default of 5 m. The timings here are
real. The cooldown is not.

> **The promotion was flawless. Your application still needs telling — and only one half of it
> complains.**
>
> `iad` is scaled to zero and staying down. The operator promoted `pdx` in about twelve seconds, the
> DNS record flipped, the `-primary` Service selector moved. Now go and look at the counter app,
> because what it does next is two different failures wearing one incident.
>
> The browser polls `/api/counter` every two seconds. That is a **read**, and it keeps succeeding —
> on the pooled socket the app opened to `iad` before any of this happened. The response comes back
> `200`, the value it carries is whatever `iad` had when it stopped being primary, and the app's own
> `dbHost` field still names `iad`. Nothing errors. Nothing retries. The number on the screen simply
> stops moving, and a number that stops moving looks exactly like a quiet Tuesday.
>
> Now press **+ Increment**. *That* is the write, and it fails immediately and loudly:
> `ERROR 1290 (HY000): The MySQL server is running with the --read-only option`, surfaced as an HTTP
> 500. Writes do not drift. They break on the first attempt, with an error code that names the cause.
>
> So the failure is not subtle. It is **split in half**: writes fail fast and visibly, reads succeed
> and lie. And the reason nobody was paged is neither of those — it is that nothing anywhere is
> watching the only signal that would have caught it. `BloodravenFailoverOccurred` fires off the
> operator's own counter and says the operator finished, not that traffic recovered. Not one shipped
> alert watches application write failures. The half that screams is the half nothing is listening
> to.
>
> The mechanism is worth stating exactly, because Unit 4 builds three fixes on it. `super_read_only`
> blocks writes but **closes no sockets**, so a session that was already open keeps serving reads from
> a demoted site. The operator's one countermeasure, `KillAppConnections`, needs a *reachable* old
> primary — and you have held `iad` down, so there is nothing to connect to and nothing to kill.
>
> One honest caveat before you go looking, because it is also the first half of the fix. The counter
> app sets `SetConnMaxLifetime(30 * time.Second)`, so its stale window closes on its own inside about
> thirty seconds. Look within thirty seconds of the promotion or you will miss it — and notice that
> the reason it self-heals is a pool setting somebody chose, not anything Bloodraven did.
>
> The model to carry out of here: the operator's job ends at a label selector and a DNS record, and a
> socket that was already open is outside its reach. Unit 4 is where you close it. Not yet.

## Where this leaves you

You have driven a real emergency failover on `playground`, you can say for a given failure whether the operator proceeds, waits or refuses, and why, and you can look at a 36 s run and say why the drain spent its whole budget. You have also seen something
that should bother you. Before you fix it you need the other half of the story: not how long the
failover took, but which transactions did not make it. That count is in the group's status right now,
and the next topic reads it.
