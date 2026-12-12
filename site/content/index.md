---
seo:
  title: Bloodraven - MySQL failover for Kubernetes
  description: Kubernetes operator for MySQL async replication failover groups across sites. Automatic promotion, DNS steering, split-brain fencing, clone bootstrap, encryption and backups.
  # Setting ogImage makes Docus' landing template skip its generated OG card and
  # use the brand lockup instead.
  ogImage: /img/brand/og.png
---

::home-hero
---
kicker: Kubernetes operator for MySQL
title: Give your MySQL topology
accent: a survival instinct.
description: >-
  Bloodraven runs MySQL async replication failover groups across sites. It owns detection,
  fencing, promotion, DNS steering, clone bootstrap and backups — so losing an entire site
  is a status change, not an incident.
links:
  - label: Get started
    to: /docs/get-started/getting-started
    variant: primary
    icon: i-lucide-arrow-right
  - label: Try the playground
    to: /docs/get-started/playground
    variant: outline
    icon: i-lucide-flask-conical
  - label: GitHub
    to: https://github.com/ShipStream/bloodraven
    target: _blank
    variant: ghost
    icon: i-simple-icons-github
---
::

::home-stats
---
items:
  - value: "~6s"
    label: to declare a site unreachable (3 failed 2s polls)
  - value: "RPO 0"
    label: on a planned switchover, by construction
  - value: "70+"
    label: scripted chaos scenarios run in CI
  - value: "1"
    label: manifest per failover group, one reconcile loop
---
::

::home-paths
---
kicker: Three ways in
source-label: github.com/ShipStream/bloodraven
source-to: https://github.com/ShipStream/bloodraven
paths:
  - n: "01"
    meta: Docs
    label: Get started
    title: Install the operator
    description: >-
      Prerequisites, the Helm chart, and your first two-site MysqlFailoverGroup —
      with the checks that tell you it actually converged.
    to: /docs/get-started/getting-started
  - n: "02"
    meta: ~2 min
    label: Playground
    title: Break it on a laptop
    description: >-
      One script stands up two MySQL sites, a live dashboard, a counter app and a
      chaos menu on k3d, kind or minikube.
    to: /docs/get-started/playground
  - n: "03"
    meta: Free
    label: Course
    title: Train the rotation
    description: >-
      Bloodraven in Production — seven hands-on units on a real cluster your team
      breaks on purpose, with graded projects.
    to: /courses/
    target: _blank
---
::

::home-ask-ai
---
kicker: Sixty pages of docs, one prompt
title: Don't read 60 pages.
accent: Just ask.
description: >-
  The assistant is grounded in this entire documentation set — the CRD reference, every
  runbook, the failure-mode matrix and the log schema. Ask it in your own words and it
  answers with links to the exact page.
llms: bloodraven.dev/llms-full.txt
questions:
  - How does Bloodraven decide which site to promote?
  - Show me a minimal two-site MysqlFailoverGroup.
  - What is my RPO when the primary site dies?
  - How do I schedule encrypted backups to S3?
  - A site is stuck in RecoveryBlocked — what now?
  - Which alerts should page someone at 3am?
---
::

::home-doctor
---
kicker: Day-2+ Diagnostic Copilot
title: Meet Bloodraven Doctor.
accent: AI diagnostics in the CLI.
description: >-
  Give your AI coding assistant deep diagnostic vision over live MySQLFailoverGroup clusters.
  bloodraven-doctor performs 60-second non-destructive triage, detects GTID divergence,
  audits keyring status, and crafts safe step-by-step remediation plans.
command: npx skills add shipstream/bloodraven
---
::

::home-safety
---
# Target of the header's "Features" nav link.
id: features
kicker: Detection · fencing · promotion
title: Losing a site
title-two: should be boring.
lede: >-
  The operator watches every site on a two-second poll, decides with a small documented
  state machine, and executes the same promotion sequence every time.
cards:
  - token: DNS
    title: Automated DNS failover
    description: >-
      Be genuinely geo-redundant without a global load balancer in front of your database.
      Bloodraven writes an external-dns DNSEndpoint with your hostname and TTL, and moves
      it to the promoted site as part of the promotion sequence — no cross-region LB bill,
      no anycast VIP, no proxy hop on every query.
    detail: external-dns DNSEndpoint · your hostname · your TTL
    to: /docs/architecture/multi-site
  - token: SAFE
    title: Split-brain safe, and tested that way
    description: >-
      Two sites never both accept writes. The operator waits until the old primary's fence
      is proven before promoting, and each sidecar self-fences (or kills a hung mysqld)
      when demoted or when its operator lease expires without peer outage attestation.
      GTID divergence is detected, reported in divergentGtid, and blocks an
      unsafe rejoin until a human decides.
    detail: operator fencing · sidecar super_read_only · divergentGtid
    to: /docs/operations/network-partitions
  - token: ROLL
    title: Zero-downtime updates
    description: >-
      OrderedUpdate upgrades the standby first, fails over to it, then upgrades the old
      active — the direction MySQL's rolling-upgrade contract requires. Node taints and the
      placement contract keep application workloads on the same site as the writable MySQL
      as the primary moves.
    detail: OrderedUpdate · standby first · placement contract
    to: /docs/operations/upgrade-policy
  - token: PLAN
    title: Planned switchover with nothing lost
    description: >-
      Move the primary with one annotation or kubectl bloodraven promote. The operator
      fences the source, waits until the target has applied every transaction, then
      promotes it. If the target cannot catch up in time, the source takes writes again.
      Status reports the short write pause as planned, not as an outage.
    detail: RPO 0 · durable claim · PlannedWritePause
    to: /docs/operations/planned-failover
  - token: PACE
    title: Operator upgrades, one group at a time
    description: >-
      A new operator release can change every MySQL pod at once. Bloodraven rolls that
      change through one failover group at a time and lets it soak. A group that cannot
      finish keeps the only slot, so a bad release stops at the first group it reaches
      and every other group keeps the pods it had.
    detail: rollout.pacing · soak · RolloutStalled
    to: /docs/operations/upgrade-policy#paced-rollouts
  - token: OPS
    title: Day-2 tooling in the box
    description: >-
      kubectl bloodraven shows status and drives promotion, reclone, backup and
      verification without hand-written annotations. The chart ships six Grafana
      dashboards, from failover and replication to a per-site MySQL workload view, and
      every alert maps to a runbook.
    detail: kubectl plugin · 6 dashboards · alert runbook map
    to: /docs/operations/kubectl-plugin
---
::

::home-data
---
kicker: Bootstrap, scale out, encrypt, provision, grow, recover, back up
title: Data that looks
title-two: after itself.
lede: >-
  Bootstrap, read scale-out, encryption, tenant provisioning, storage growth, disaster
  recovery and backup are part of the operator, not seven more systems you have to wire
  together.
cards:
  - token: CLONE
    title: Clone-based bootstrap
    description: >-
      New replicas seed themselves with MySQL's clone plugin and pick up replication with
      GTID auto-positioning. No mysqldump window, no snapshot juggling, no manual data
      transfer. The same path repairs a site whose PVC was lost, or one you deliberately
      reclone after divergence.
    to: /docs/operations/failover#failover-sequence
    code: |-
      CLONE INSTANCE FROM 'replicator'@'orders-iad:3306' …
      CHANGE REPLICATION SOURCE TO SOURCE_AUTO_POSITION = 1;
      START REPLICA;
  - token: AES
    title: Data-at-rest encryption, for free
    description: >-
      InnoDB tablespace encryption on ordinary PVCs, using the GPL keyring component that
      ships with MySQL Community Edition. No Oracle Enterprise licence, no encrypted CSI
      storage class, and the master key never lands on the data PVC or a worker-node disk.
      Rotation, sealing and escrow are handled by the operator.
    to: /docs/configuration/encryption-at-rest
    code: |-
      spec:
        encryptionAtRest:
          enabled: true
  - token: RO
    title: Read-only replicas
    description: >-
      Append a read-only site and it follows whichever site is active — never promoted,
      never a planned-failover target, never a DNS target, never a clone donor. It gets
      its own client Service and its own mysqlConf, so you can size it for reporting,
      analytics or a CDC tap without touching the write path. Fall behind
      readOnlyMaxLagSeconds and its endpoint sheds until it catches up; lose its data and
      it reclones itself.
    to: /docs/architecture/multi-site
    code: |-
      - name: reader
        role: ReadOnly
        zone: us-east-1b
  - token: CRD
    title: Tenant databases as resources
    description: >-
      Declare a schema, its owner and any extra principals — a per-tenant
      SELECT-only support reader, say — as a MysqlDatabase, and the operator runs the
      SQL on whichever site is primary. Every account is Secret-backed, scoped to its own
      schema and, if you like, to a list of source IPs; rotation is a Secret write, and
      removing an entry revokes and drops it. Nothing but Bloodraven holds the admin credential.
    to: /docs/configuration/tenant-databases
    code: |-
      users:
        - secretName: support-ro-mysql
          privileges: [SELECT]
          hosts: [35.1.2.3, 35.4.5.6]
          resourceLimits:
            maxUserConnections: 5
  - token: GROW
    title: Storage that grows in place
    description: >-
      Raise a site's storage size in the group and the operator grows the live volume on
      an expandable StorageClass, then reports the capacity each site observes. The
      request is kept, so a site that loses its claim comes back at the size you asked
      for. Sizes only go up; admission refuses a shrink.
    to: /docs/operations/operations#scaling-storage
    code: |-
      sites:
        - name: iad
          storage:
            size: 200Gi   # was 100Gi
  - token: DR
    title: Recovery into another cluster
    description: >-
      The object store is the only link a second cluster needs. A MysqlStandbyCluster
      there watches the source's dumps and binlog archive and reports how fresh they
      are, and a documented runbook restores a new group from them to a point in time
      when the source cluster is gone.
    to: /docs/architecture/multi-cluster-dr
    code: |-
      kind: MysqlStandbyCluster
      spec:
        source:
          s3:
            bucket: backups
            prefix: orders/west
backup-title: Backup and restore.
backup-title-two: The whole nine yards.
backup-to: /docs/backup-and-restore/backup-overview
backup-description: >-
  Not a cron job that shells out to mysqldump. Backup is a first-class part of the
  operator, from the schedule all the way through to proving the artifact can actually be
  restored.
backup-points:
  - S3 or PVC — object storage for durability, PVC for labs
  - Scheduled and on-demand — a MysqlBackup whenever you need one
  - Structured retention — plus exponential-backoff retries on failure
  - Point-in-time recovery — archived binlogs, across failovers and with encryption at rest
  - Encrypted artifacts — application-level, independent of the store
  - Prometheus metrics — every run, every failure, every sweep
  - Automatic cleanup — deleting the object removes its artifacts
  - Verification — load the dump into a throwaway MySQL and prove it
  - initFromBackup — bootstrap a brand-new failover group from a dump
flow:
  - n: "01"
    title: Dump
    detail: consistent, scheduled or on demand
  - n: "02"
    title: Retain
    detail: S3 or PVC · structured retention
  - n: "03"
    title: Verify
    detail: restore into a throwaway MySQL
  - n: "04"
    title: Bootstrap
    detail: initFromBackup into a new group
---
::

::home-control-plane
---
kicker: No quorum. No coordinator.
title: One controller. One manifest.
title-two: One loop.
lede: >-
  There is no distributed consensus in Bloodraven, no coordinator to keep quorum, and no
  second system to reconcile against. A single reconcile loop reads the observed topology
  and writes the decision — which is why the failure modes fit on one page.
filename: orders.yaml
link-label: Read the failure-mode matrix
link-to: /docs/operations/failure-mode-matrix
points:
  - title: No coordination problem
    description: >-
      Nothing to elect, nothing to split. State lives in the CR's status and in MySQL itself.
  - title: The data plane doesn't need the operator
    description: >-
      A healthy primary and replica keep serving reads and writes with zero operator
      involvement — it is on the detection path, not the request path.
  - title: Correct even while the operator is down
    description: >-
      Sidecars self-fence when they can reach neither the operator nor their peer, so no
      split brain is possible while the control plane is missing.
  - title: Every failure mode is written down
    description: >-
      A documented matrix of faults, what the operator does, how long it takes, and what
      it costs you.
  - title: A versioned API
    description: >-
      The API is shipstream.io/v1beta1. Older manifests keep working through the
      deprecated version, and kubectl bloodraven migrate-storage moves stored objects.
  - title: Upgrades check themselves
    description: >-
      Before it starts, a new operator compares the installed CRDs with the ones it
      needs. If they are older it refuses, and the previous operator keeps running.
yaml: |-
  apiVersion: shipstream.io/v1beta1
  kind: MysqlFailoverGroup
  metadata:
    name: orders
  spec:
    credentials:
      operatorSecretName: orders-mysql-operator
    dns:
      hostname: orders.az.example.com
      ttlSeconds: 60
    replication:
      readOnlyMaxLagSeconds: 30
    sites:
      - name: iad
        serverID: 101
        zone: us-east-1a
        loadBalancerIP: 10.0.1.1
      - name: pdx
        serverID: 102
        zone: us-west-2a
        loadBalancerIP: 10.0.2.1
      - name: reader
        serverID: 103
        role: ReadOnly
        zone: us-east-1b
---
::

::home-app-layer
---
kicker: The app finds out in milliseconds
title: Your application finds
title-two: out immediately.
lede: >-
  A failover the app never notices is the point. Bloodraven pushes topology changes to
  connected clients and moves your cache along with the database.
ws-label: Real-time status push
ws-title: Push the topology
ws-title-two: the instant it changes.
ws-to: /docs/observability/monitoring
ws-description: >-
  A WebSocket stream publishes the full topology of every failover group the moment it
  changes, so an app can force a pool reconnect on promotion instead of discovering it
  through a wall of write errors. A REST status API and Prometheus metrics expose the
  same state.
ws-code: |-
  const ws = new WebSocket('ws://bloodraven:8082/ws/status')
  ws.onmessage = e => pool.reconnectIfPrimaryMoved(JSON.parse(e.data))
df-label: Dragonfly follows the writer
df-title: Cache and sessions
df-title-two: move with the primary.
df-to: /docs/configuration/app-integration
df-description: >-
  Turn on spec.dragonfly and Bloodraven runs a Redis-compatible cache and session store
  per site that follows MySQL. Cache and session continuity, not another failover to
  operate.
df-steps:
  - cmd: WAIT
    detail: replica offset catches up
  - cmd: REPLTAKEOVER
    detail: promote without a restart
  - cmd: CLIENT KILL
    detail: old-master clients reconnect to the active endpoint
---
::

::home-deploy
---
id: deploy
kicker: Deployment API · /deploy/v1
title: Migrations that know
title-two: the ground moved.
lede: >-
  A deploy pipeline asks Bloodraven for a lease before it touches the schema. The lease
  serializes migrations across the group, holds planned failovers still while it is
  renewed, and is revoked the instant the topology generation changes — so a migration
  can never keep running on a primary it did not start on.
link-label: Read the deployment API reference
link-to: /docs/configuration/deployment-api
points:
  - token: MUTEX
    title: One migration per group
    description: >-
      A second deploy gets 409 held with the holder's operation ID and expiry. Two
      pipelines cannot race the same schema, and a crashed one stops blocking when its
      TTL lapses.
  - token: HOLD
    title: Planned disruption waits
    description: >-
      A renewed failover-hold defers planned promotion, ordered updates and
      restore-in-place with phase Deferred and reason DeploymentHold. It never delays
      emergency failover or primary fencing.
  - token: FENCE
    title: Revoked, not reconnected
    description: >-
      Every lease is stamped with topologyGeneration. Any authoritative site change bumps
      it and the next renewal returns 409 revoked, so the client stops instead of
      continuing DDL against the new primary.
  - token: RBAC
    title: No cluster-admin for CI
    description: >-
      Callers authenticate with a projected ServiceAccount token and are authorized from
      MysqlDatabase.spec.deploymentClients. No permission to patch the group, no Secrets,
      no MySQL credentials, TLS only.
---
::

::home-proof
---
# Target of the header's "Proof" nav link.
id: proof
kicker: Run it on your laptop first
title: Proof,
title-two: not promises.
title-two-accent: true
lede: >-
  Every claim on this page is exercised against a real Kubernetes cluster — nightly in CI,
  and on your laptop in about two minutes.
chaos-label: Chaos-tested in CI
chaos-title: Primary kills. Partitions. Self-fencing. GTID divergence. Data wipes.
chaos-to: /docs/get-started/playground#automated-chaos-suite
chaos-description: >-
  70+ scripted chaos scenarios, including operator crashes mid-failover, rolling updates,
  release upgrades, Dragonfly failover, and backup and PITR verification. Each one states a hypothesis,
  injects a real fault, asserts on operator behaviour and captures full forensics when it
  fails. A smoke subset gates every release on amd64 and arm64 before artifacts are published.
chaos-commands:
  - make chaos-run SCENARIO=06-self-fence-isolated-primary
  - make chaos-run-all-profile PROFILE=smoke
chaos-layers:
  - DST
  - COMPONENT
  - ENVTEST
  - K3D
play-label: Interactive playground
play-title: A whole cluster.
play-title-two: One script.
play-to: /docs/get-started/playground
play-description: >-
  Two MySQL sites, a live dashboard, a counter app that writes through the failover
  hostname, DNS visualisation and a chaos menu. Break it on purpose and watch the whole
  promotion happen in front of you.
play-command: ./playground/setup.sh
play-targets:
  - k3d
  - kind
  - minikube
  - docker or podman
play-image: /img/playground.png
play-image-alt: The Bloodraven playground dashboard, showing site state, DNS records and a live event log
---
::

::home-course
---
kicker: Train the on-call rotation
title: Bloodraven
title-two: in Production.
primary-label: Start the course
primary-to: /courses/
secondary-label: Browse the docs
secondary-to: /docs
description: >-
  Train your on-call team on a real cluster, not on slides. Hold a site down and time the
  promotion. Audit the exact transactions an emergency failover cost you. Wire an
  application that survives one. Roll a MySQL upgrade underneath live traffic.
note: >-
  Every number in the course traces to a source: operator code, the shipped CRDs, recorded
  chaos-run forensics, and the MySQL manual.
stats:
  - value: "7"
    label: units
  - value: "28"
    label: topics
  - value: "35"
    label: quizzes and tests
units:
  - n: "1"
    title: Meet the group — stand up a real three-site failover group and read its status.
  - n: "2"
    title: How the operator decides — predict its next move from a status dump alone.
  - n: "3"
    title: Emergency failover end to end — time the promotion, audit what it cost.
  - n: "4"
    title: Where failover meets your application — pools, reconnects and stale reads.
  - n: "5"
    title: When the world misbehaves — self-fencing, split brain, five kinds of partition.
  - n: "6"
    title: Backups, disaster recovery and a go-live checklist you would actually sign.
  - n: "7"
    title: Day 0 and day 2 — build a group from nothing, then upgrade under live traffic.
---
::

::home-pricing
---
kicker: Licensing
title: Free for most people.
title-two: One-time for everyone else.
lede: >-
  Bloodraven is source-available under the Business Source License. Prices, the eligibility
  table and the checkout links are on one page, so there is exactly one place to read what
  you owe.
points:
  - Free forever for individuals, non-commercial use, non-profits and companies under $1M annual revenue
  - Free forever for dev, test, staging, CI and evaluation, at any scale
  - Production at a company over $1M annual revenue is a one-time licence, not a subscription
  - No activation, no licence server, no feature gating — the software is fully functional without a key
  - Every version converts to Apache 2.0 two years after it is published
links:
  - label: See pricing
    to: /pricing
    variant: primary
  - label: Why source-available
    to: /docs/licensing
    variant: outline
---
::

::home-final-cta
---
mark: Bloodraven · ShipStream
title: Try it in two minutes.
title-two: Then break it on purpose.
description: >-
  Install the operator, create a failover group, then kill a site on purpose and watch it
  recover without you. Everything on this page runs on a laptop first.
links:
  - label: Get started
    to: /docs/get-started/getting-started
    variant: primary
    icon: i-lucide-arrow-right
  - label: Run the playground
    to: /docs/get-started/playground
    variant: outline
    icon: i-lucide-flask-conical
  - label: Star on GitHub
    to: https://github.com/ShipStream/bloodraven
    target: _blank
    variant: ghost
    icon: i-simple-icons-github
---
::
