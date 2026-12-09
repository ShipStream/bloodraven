# Flashcards — The steps of a promotion

<!-- Rendered from course.json by course-template/tools/render-views.mjs.
     Edit course.json, then re-render. Edits here are overwritten. -->

**Front:** The emergency catch-up gate: when does it run, and what can it do?

**Back:** The catch-up gate. Only when the old primary answered the fence, the operator waits up to 30 s for the candidate to execute the fenced old primary's whole GTID set. Caught up: RPO 0, carry on. Old primary silent for 5 s: carry on without it. Neither: the failover is refused before anything reaches the candidate.

---

**Front:** Which threads does the connection-kill query deliberately spare, and why?

**Back:** Binlog Dump and Binlog Dump GTID — the replication dump threads, so killing application sessions does not tear down replication to the surviving sites.

---

**Front:** The steps whose error or refusal ends the failover attempt

**Back:** Four statements on the candidate abort on error: STOP REPLICA, RESET REPLICA ALL, SET GLOBAL super_read_only = OFF, SET GLOBAL read_only = OFF. Two gates refuse before anything reaches the candidate: an old primary that still answers writable after a failed fence, and a fenced old primary the candidate does not catch up with (the catch-up gate).

---

**Front:** Relay-log drain: budget, first wait, wait ceiling

**Back:** 30 s budget; the first wait is 500 ms and doubles each round to a 4 s ceiling.

---

**Front:** The relay-log drain's completion condition

**Back:** Executed_Gtid_Set contains the Retrieved_Gtid_Set read at the drain's first poll — a caught-up candidate passes on that first poll. Seconds_Behind_Source is not consulted, and only an SQL-thread error ends the drain early; the IO thread's error from a dead primary does not.

---

**Front:** A site reports super_read_only = ON. What does that tell you?

**Back:** It has been fenced — super_read_only is what the sidecar and the operator fence with, and it blocks writes even from CONNECTION_ADMIN or SUPER.

---

**Front:** Measured time for status.activeSite to flip after a clean primary kill on the playground

**Back:** 12.0 s, reproducible across nine-plus independent recorded runs (12.004 s to 12.02 s, one outlier at 13.008 s).

---

**Front:** What scenario 14 does to the replica before it kills the primary

**Back:** Sets SOURCE_DELAY on the replica and seeds five seconds of writes, so the candidate holds received but unapplied relay log when the drain starts — then asserts that the new primary has every seeded row.

---

**Front:** What the operator stamps before it flips DNS, and why

**Back:** The durable failover record and the failover counter — deliberately, so a DNS-provider outage cannot erase the fact that a promotion happened.

---

**Front:** Which code path applies the node taint around a failover?

**Back:** The per-site transition handler, earlier in the same poll — taints are a pure function of the state transition, not a step of the failover sequence.

---

**Front:** Source convergence: budget and where it runs

**Back:** An independent poll stage with its own 20 s budget, repointing replicas at the authoritative site — not a link in the promotion chain.

---

**Front:** Why do scenarios 01 and 09b hold the site down with scale-to-0 instead of deleting the pod?

**Back:** Determinism — a pod delete races the ~8 s Deployment respawn. If the new pod answers before failureThreshold failed polls there is no failover at all and it is re-asserted; if not, the failover completes and the pod comes back read-only as an old primary to recover. Scenario 09b switched from a force-delete to scale-to-0 for this reason.
