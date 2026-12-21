# Flashcards — The card you keep

<!-- Rendered from course.json by course-template/tools/render-views.mjs.
     Edit course.json, then re-render. Edits here are overwritten. -->

**Front:** Detection delay, from first principles

**Back:** `pollInterval` × `failureThreshold` = 2 s × 3 = **6 s**. `recoveryThreshold` gates the opposite transition and is never a term in that sum; neither is the 5 s per-probe ceiling.

---

**Front:** The three playground overrides

**Back:** `failoverCooldown` 30s (shipped 5m), `replication.maxLagSeconds` 30 (shipped 300), `dns.ttlSeconds` 10 (shipped 60). Everything else matches the shipped defaults, so no timing measured in the playground transfers unchanged.

---

**Front:** The topology condition reasons and `Degraded` overlays

**Back:** Five steady-state topology reasons from `EvalCrossSite` (`Healthy`, `SiteUnhealthy`, `SplitBrain`, `NoPrimary`, `TotalLoss`) plus `Initializing` (`Ready=Unknown`, `Degraded=Unknown`). `Degraded` overlays: replication (`ReplicationLagging`, `ReplicationBroken`, `ReplicationError`, `ReplicationSourceMismatch`), safety/lifecycle (`BootstrapFailed`, `RestoreReclonePending`, `DivergentTransactions`, `OwnTransactionsLost`, refusals), and `PlannedWritePause` (`Degraded=False`). There is no `Failover` reason on `Degraded` — a rule matching one never fires.

---

**Front:** The steps that end a promotion attempt

**Back:** Fatal on error: `STOP REPLICA`, `RESET REPLICA ALL`, `SET GLOBAL super_read_only = OFF`, `SET GLOBAL read_only = OFF`. Refusing before anything reaches the candidate: an old primary that still answers writable after a failed fence, and a fenced old primary the candidate does not catch up with in 30 s. Everything else — a fence on an old primary that does not answer, killing its connections, the relay-log drain, recording the promotion GTID, the binary log rotation — warns and carries on.

---

**Front:** Which two things are *not* steps of the failover sequence

**Back:** Node taints (a pure function of per-site transitions, applied earlier in the same poll) and source convergence (an independent poll stage with its own 20 s budget). Both are poll neighbours, not links in the chain.

---

**Front:** The four Service kinds and the object count

**Back:** `-primary`, `-replicas`, `<site>`, `<site>-internal` — `2 × len(sites) + 2` objects, so eight for three sites.

---

**Front:** `bloodraven_replication_lag_seconds` reading `-1`

**Back:** Not a small lag: the site is not replicating at all. A dashboard that averages `-1` with real seconds inverts the most important signal on the page.

---

**Front:** The label-set trap across metrics

**Back:** Site metrics carry `{site}` only. The archiver carries `{namespace, group, site}`, backup metrics `{group, profile}`, and `bloodraven_keyring_phase` `{mysql_namespace, failover_group, site, phase}` — four words for two concepts.

---

**Front:** The three roles in one line each

**Back:** `PrimaryCandidate` — the only promotable role, counted everywhere. `DisasterRecovery` — never promoted but **counted** in `coreCount` and the tallies. `ReadOnly` — never promoted, invisible to the matrix, never tainted, refused as a backup source, skipped by every replication condition.

---

**Front:** The three annotations you apply by hand

**Back:** `planned-failover=<site>[:maxLagWait=…]`, `reclone-site=<site>:confirm=<group>:uid=<uid>:gtidPrefix=<divergentGtid prefix ≥8 chars>` (cold form without `gtidPrefix=`), and `rotate-keyring=<site>`. All under `bloodraven.shipstream.io/`, all consumed and cleared.

---

**Front:** Which two annotations the operator writes and you never should

**Back:** `bloodraven.shipstream.io/last-failover` and `…/last-failover-target`, RFC3339 at second precision, written as a pair by one JSON merge patch.

---

**Front:** What belongs in the version appendix rather than in your memory

**Back:** Anything dated: issue and PR numbers, upstream version pins, licence status, and 'the published page currently says X'. Check it before quoting any of them.
