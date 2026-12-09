# Upgrading without an incident

There are three things you will upgrade, they are upgraded by three different mechanisms, and only
one of them is automatic. MySQL moves by an ordered rollout the operator drives. The operator moves by
`helm upgrade`. The CRDs move by neither, and that is the one that catches people.

Everything else in this course has been about failure arriving unannounced. This is the opposite
problem: you are the one causing the disturbance, on a Tuesday, on purpose, and the only question is
whether anybody notices.

## Upgrading MySQL: the standby goes first

Change `spec.image` and apply. What follows is not a Deployment rollout — the operator deliberately
takes that away from Kubernetes and runs it itself.

The mechanism is the spec hash from the last topic. Under `updateStrategy.type: OrderedUpdate` (the
default) the reconciler **leaves existing site Deployments untouched**, so the desired hash and the
live Deployment annotation diverge. The runner notices that drift on its next pass and hands the
rollout to the ordered updater, which does this:

```widget
{
  "type": "flow",
  "title": "Ordered update — status.updatePhase, one value per step until it clears",
  "steps": [
    {
      "label": "UpdateReplica",
      "detail": "Patch the standby's Deployment only. Its pod restarts on the new image; the primary is untouched and still taking writes."
    },
    {
      "label": "WaitReplica",
      "detail": "Poll every 5 s for up to 5 minutes until the standby is read-only, both replication threads are running, and it is inside 5 s of its source. This is the gate, and it can abort."
    },
    {
      "label": "Failover",
      "detail": "Hand the primary to the freshly-upgraded standby: fence the active site, wait until the standby holds its whole fenced GTID set, then promote it, checking that it holds nothing more and nothing less. This is a verified handoff, not the emergency sequence: a standby that does not catch up aborts it, and the operator unfences the active site if it still holds everything it held at the fence. Your primary moves here. This records a failover and increments bloodraven_failovers_total."
    },
    {
      "label": "UpdateOldPrimary",
      "detail": "Patch the old active's Deployment. It is now a standby, so restarting it costs no write availability."
    },
    {
      "label": "WaitOldPrimary",
      "detail": "Wait up to 5 minutes for it to come back. A timeout here only warns — the rollout is already complete in the sense that matters."
    },
    {
      "label": "Done",
      "detail": "updatePhase is removed; there is no Complete value. Both sites are on the new image, and the primary is on the site that was your standby."
    }
  ]
}
```

Two things about that sequence are worth being able to defend.

**The order is MySQL's requirement, not a preference.** A replica may run a newer MySQL than its
source; a source may not run a newer MySQL than its replica. Upgrading the standby first keeps the
newer version on the replica side of replication for the whole window, which is the supported
direction. Upgrading the primary first would put an older replica behind a newer source — unsupported,
and the failure is not always immediate or obvious.

**Your primary moves, and it does not move back.** Fail-back is current-state-driven, not
identity-driven: nothing in the operator remembers that `iad` "should" be primary. After an image
bump your active site is whichever one used to be the standby. If your application has any site
affinity — a warm standby per site, a taint toleration, a latency assumption — that is a change you
scheduled without noticing. Run the upgrade in the direction you want to end up.

## The refusals, and the one that will surprise you

The updater refuses to start at all if the standby is not genuinely a standby:

```
precondition: standby <site> is writable; refusing to start ordered update
precondition: standby <site> is not replicating
```

Both run **before** the updater takes its lock, so a refused attempt leaves nothing behind and you can
simply fix the standby and re-apply.

Then the interesting one, which fires mid-rollout. `WaitReplica` is not just a timeout — it watches for
a specific shape and aborts on it:

> `standby is writable but replication is not running; aborting ordered update`

That is the restart hazard made explicit. A MySQL pod that restarted used to come up writable for a
few seconds before anything fenced it — you met that in Unit 5 as the old source of split brains. Every
`mysqld` now starts with `--read-only=ON`, so a standby restarting onto the new spec comes back
read-only and does not trip this; the check stays as the backstop for a standby that is writable
anyway, because something cleared that flag. During an ordered update cross-site recovery is
suppressed, so **nothing is going to start replication for you**. A standby that comes back writable
with no working replication is not a slow standby; it is a stuck one, and waiting the full five minutes before saying so would leave the group in the rollout for
no reason. So the updater counts writable observations and gives up early.

The counter is deliberately not a strict streak — a probe error leaves it alone rather than resetting
it — because an alternating pattern of dial errors and "writable, no source" reads is exactly what a
stale connection pool produces, and a strict streak would let that mask a genuinely broken standby
until the outer deadline.

One more nicety worth knowing when you are reading the logs: a standby pod restart preserves
replication metadata, but the operator runs mysqld with `--skip-replica-start`, so the threads come
back stopped with `SourceHost` still populated. The updater owns that window, recognises the shape and
issues `START REPLICA` itself rather than waiting for something else to.

## `Recreate` is a decision about write availability

`spec.updateStrategy.type` takes `OrderedUpdate` or `Recreate`, and the difference is not cosmetic. Under
`Recreate` the runner clears the drift list entirely and the reconciler patches every site Deployment
in one pass — so their pod restarts may overlap, and a group with two sites can have both of them down
at the same moment. That is the total-loss window `OrderedUpdate` exists to prevent.

Use `Recreate` only when you can afford to lose the primary and the standby simultaneously, and never
for a MySQL major-version bump: if one pod's in-place upgrade stalls, you have no healthy primary and
no rollback path.

## What an image bump does to your dashboards

Say this out loud before you run one, because otherwise your on-call will say it at 02:00.

The `Failover` phase performs a **real promotion**, through the verified handoff (`ExecuteHandoff`:
fence, wait for the whole fenced set, promote with equality checks) rather than the emergency
sequence, and its completion callback stamps the durable failover record and increments
`bloodraven_failovers_total`. And it is **not cooldown-gated** — `failoverCooldown` guards the
automatic path only, and nothing in the update controller consults it.

So a routine image bump produces: a `BloodravenFailoverOccurred` alert, a moved `activeSite`, a fresh
`lastFailover` stamp that will suppress the *next* automatic failover for the whole cooldown window,
and a `DNSEndpoint` flip. None of it is a fault. All of it looks exactly like one.

Two mitigations, and you want both. Alert on the ordered-update log lines —
`ordered update: updating standby`, `ordered update: failing over to updated standby`,
`ordered update complete` — so a failover with a rollout around it is visibly different from a failover
without one. And watch `status.updatePhase`, which is non-empty for exactly the duration of a rollout
and is the cheapest possible "is this us?" check:

```bash
kubectl -n bloodraven-playground get mysqlfailovergroup playground \
  -o jsonpath='{.status.updatePhase}{"\n"}'
```

## Upgrading the operator, and the CRDs it does not bring with it

The operator is one Deployment with `replicaCount: 1` and leader election. Upgrading it is
`helm upgrade`, and the blast radius is genuinely small — from Unit 5 you know the operator is not on
the request path, so a restart costs failover cover for a few seconds and costs your data plane
nothing.

The CRDs are the trap, and it is a Helm one rather than a Bloodraven one:

> **Helm installs CRDs from a chart's `crds/` directory on first install, and never upgrades them.**

So `helm upgrade` moves the operator binary and silently leaves the CRD schema at whatever version you
first installed. From v1.8.0 on the operator compares the installed CRDs with its own when it starts
and, by default, refuses to start against older ones; the v1.8.0 section below shows what that looks
like during an upgrade. An operator that does not check — one before v1.8.0, or one started with the
chart value `crdCheck: warn` — gets the worst shape available: the fields the new version wants are
pruned by the API server exactly as `preferSite` was in Unit 5 — admitted, dropped, no error
anywhere — and you get an operator behaving as though you never configured the thing you configured.

Apply the CRDs explicitly, do it first, and do it server-side. The `MysqlFailoverGroup` CRD is larger
than the 256 KiB `kubectl.kubernetes.io/last-applied-configuration` annotation that a plain
`kubectl apply -f` writes, so client-side apply fails with `metadata.annotations: Too long`.
`kubectl apply --server-side --force-conflicts` keeps no such annotation. If Argo CD owns your CRDs,
the same thing is its `ServerSideApply=true` sync option.

```widget
{
  "type": "order",
  "title": "Upgrading Bloodraven, in order",
  "items": [
    "Read the release notes for CRD changes and for what the release rolls: a new sidecar image tag, or a change to the MySQL pod itself. These are the only things that can require action.",
    "kubectl apply --server-side --force-conflicts -f the CRDs from config/crd/bases/ (or the chart's crds/ directory) — Helm will not do this for you, on upgrade or on rollback, and client-side apply cannot carry a CRD this large.",
    "helm upgrade the operator chart. One Deployment, one replica; leader election means the new pod takes the lease when the old one releases it.",
    "Let the pods follow, one group at a time. A group that leaves spec.sidecar.image unset runs the sidecar the new operator release ships with, so step 3 already changed its pod spec. Each group runs an ordered update when the operator admits it: it restarts pods, moves your primary, and increments the failover counter. Watch status.rollout.",
    "Run a backup verification against the new version, because a restore path you have not exercised since the upgrade is an assumption again."
  ]
}
```

Step 4 catches people out because it is not a step you take: it is a consequence of step 3. The sidecar
ships as its own image, and a group that leaves `spec.sidecar.image` unset stores no image at all — it
runs the one the operator release ships with, which the chart hands the operator from its
`sidecar.image.repository` and `sidecar.image.tag` values. So the `helm upgrade` that moves the
operator also changes every such group's pod spec, and moving the sidecar is a pod restart on every
site — the same ordered update as an image bump, with the same failover. Plan the chart upgrade as you
would plan that rollout, once for every group. A group that pins `spec.sidecar.image` keeps its sidecar
image until you change the pin, and a pin from another release gets a `SidecarVersionSkew` Warning. A
pin does not keep the pods still: a release that changes the MySQL pod in another way rolls pinned
groups too. v1.8.0 is one, because it starts `mysqld` through a new launcher, so every MySQL pod of
every group rolls once. Bloodraven tolerates a **one-minor**
skew between operator and sidecar in either direction while pods roll, because both sides of the HTTP
surface between them are additive-only. Beyond one minor is untested.

The sidecar and MySQL share a pod, so a sidecar move and a `spec.image` bump go through the same
ordered update; there is no separate sidecar sequencing to arrange.

## One group at a time

If every group started that ordered update the moment the new operator came up, a bad release would
reach all of them together. It does not. The operator **paces** a pod change that its own release
causes: one group holds the rollout slot, rolls, and only when it is done — every pod on the new
template, the group stable again, a one-minute soak — is the next group admitted, in namespace and name
order. Each group's place is in `status.rollout`:

```bash
kubectl get mysqlfailovergroup -A -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name}{"\t"}{.status.rollout.phase}{"\t"}{.status.rollout.reason}{"\n"}{end}'
```

`Pending` is waiting, `Admitted` and `Rolling` hold the slot, `Complete` is done. The one to know by
sight is `Stalled`: the group started its roll and cannot finish it — a pod that never turns `Ready`,
typically. It **keeps the slot**, so every other group reports `Pending` with reason `RolloutHalted`
and stays on the pods it had. That is the feature working. A release that breaks the first group it
touches has broken one group, and the fix is one of three things: repair that group, roll the operator
back, or — when the fault is that group's alone — annotate it with
`bloodraven.shipstream.io/rollout-release-slot=true` so the others stop waiting for it.

Three consequences are worth knowing before the day you need them.

**A waiting group does not apply spec changes that restart its pods.** While it is `Pending`, an edit
to `spec.image` is accepted and then waits with the roll. `bloodraven.shipstream.io/rollout-admit=true`
admits one group out of turn; remove it afterwards, because while it is set every later release rolls
that group without waiting.

**A group that is never stable is never admitted on its own.** A group that is not `Ready`, or is mid
restore, is passed over so that it cannot block the rest — and it stays on the old pods until it is
stable or you admit it.

**With the check turned off, the CRD trap has a second symptom.** `status.rollout` is a new field, and
by default the operator refuses to start against a CRD without it. With `crdCheck: warn` it starts
anyway, the API server prunes the field, no admission can be stored, and *no group rolls at all*.
Nothing breaks, nothing restarts, and the upgrade you thought you did has changed no pod. The operator
says so with a `RolloutRecordNotStored` Warning Event, which is more than silent pruning usually gives
you.

Three alerts cover this: `BloodravenRolloutStalled` (a group stalled — the halt),
`BloodravenRolloutPendingTooLong` (groups wait and nothing rolls) and
`BloodravenRolloutRecordNotStored` (the CRD). `rollout.pacing=false` in the chart turns pacing off and
rolls every group at once; leave it on.

## v1.7.0 to v1.8.0: the API version moves

v1.8.0 is the upgrade where "CRDs first, then the chart" stops being advice and becomes the only order
that works. It promotes the API to `shipstream.io/v1beta1`. The schema is v1.7.0's plus additions, so
the upgrade is in place: your objects stay where they are and nothing is restored from a backup. The
CRDs serve both versions with one schema. `v1beta1` is the one stored; `v1alpha1` still answers, with
a deprecation warning on every request, and is removed in the next minor release.

The general routine above still holds: read the release notes first, verify a backup last. Between
them v1.8.0 has its own order, with a check before anything is applied and two steps after the pods
have rolled:

```widget
{
  "type": "order",
  "title": "v1.7.0 to v1.8.0, in order",
  "items": [
    "Confirm every cluster runs v1.7.0. A cluster on v1.6.0 or older cannot be upgraded in place: never apply v1.7.0 or newer CRDs to it.",
    "Check what the new operator will start: run the launcher check against every custom spec.image, and if you maintain the operator's RBAC yourself, let it get the five Bloodraven CRDs.",
    "Apply the v1.8.0 CRDs, server-side. This cannot be undone. The v1.7.0 operator keeps running against them, because it talks v1alpha1 and v1alpha1 is still served.",
    "helm upgrade the chart. The new operator checks the installed CRDs and every stored object before it starts a controller, then begins the paced rollout.",
    "Wait for the rollout to finish. v1.8.0 starts mysqld through a new launcher, so every MySQL pod of every group rolls once, one group at a time, and each group's status.rollout.phase ends at Complete.",
    "Install the v1.8.0 kubectl-bloodraven and run kubectl bloodraven migrate-storage: --dry-run first, then for real. It rewrites every object at v1beta1.",
    "Change apiVersion to shipstream.io/v1beta1 in your manifests, pipelines and scripts. Nothing else in them changes."
  ]
}
```

Step 1 is not a formality. A cluster on v1.6.0 or older stores objects the newer schemas cannot
decode, so the "CRDs first, then the chart" routine would leave a new operator managing none of its
groups. It moves to a new group in a new cluster, restored from a backup the old one took, and that new
group can start on v1.8.0 directly. The upgrade policy in the docs has the procedure.

Step 2 is there because of what step 4 starts. The launcher runs under `/bin/bash` and looks for the
image's entrypoint where the supported images keep it. A custom image without one or the other
crash-loops (exit code 127) as soon as its pod rolls. With `OrderedUpdate` that stops at the first
follower: the group reads `Stalled` and the rollout halts behind it. With `Recreate` every site of
the group restarts at once, which is an outage of that group. The one-line
check is under "Implementation prerequisites" in the upgrade policy. The RBAC half only matters when
the chart does not manage the operator's ClusterRole: the check at start reads the CRDs, and an
operator that may not read them exits.

Step 3 is a one-way door of its own. From the moment the v1.8.0 CRDs are applied, the API server
refuses any CRD that lacks `v1beta1`, and v1.7.0's lacks it. The operator alone can still go back to
v1.7.0, before or after `migrate-storage`, because v1.7.0 talks `v1alpha1` and the new CRDs still
serve it. Know what that rollback costs before you need it: v1.7.0 has no pacing, so it rolls every
group v1.8.0 had rolled back to its own pod template **at the same time**.

Getting step 3 and step 4 the wrong way round no longer fails silently. A v1.8.0 operator that finds
older CRDs logs `CRD check: the operator must not start` and exits. With leader election on, the
chart's default, that is survivable: the Deployment keeps the previous operator until the new pod is
`Ready`, which a refusing pod never is, so the old operator keeps the leader lease and failover stays
automatic. You notice because `helm upgrade --wait` fails. Apply the CRDs and the new pod starts on
its next restart. With `leaderElection.enabled: false` the chart uses the `Recreate` strategy, which
removes the old pod first: a refusing pod then means **no operator runs** and no failover is automatic
until you apply the CRDs or roll the chart back.

Step 5 reads `status.rollout`, which only a paced rollout writes. With `rollout.pacing=false` there is
no record: every group rolls at once, and you wait instead until every site Deployment has rolled out
and every group is `Ready`. A group created after the new operator started has no record either,
because there was nothing to roll.

Step 6 is the one people skip, because nothing breaks without it. Each CRD records the versions that
may still be in storage, and after the upgrade that is both:

```bash
kubectl get crd mysqlfailovergroups.shipstream.io \
  -o jsonpath='{.status.storedVersions}{"\n"}'
# ["v1alpha1","v1beta1"]
```

The API server will not accept a CRD that drops a version listed there. The release that removes
`v1alpha1` therefore cannot be installed until `migrate-storage` has rewritten every object and set the
list to `["v1beta1"]`. Run it now, while it is a routine step, rather than on the day it blocks an
upgrade.

The plugin is a binary on your workstation, not part of the chart, so `helm upgrade` does not update
it: a v1.7.0 plugin answers `unknown command "migrate-storage"`, and `kubectl bloodraven version` says
which one you have. The run itself, as "CRD versioning and migration" in the docs lays it out:

- Export the objects of the five kinds with `kubectl get -A -o yaml`. That is a copy of the Kubernetes
  objects, not a MySQL backup.
- Bind the account that runs the migration to the ClusterRole in
  `examples/storage-migrator-clusterrole.yaml`. The operator does not hold these permissions.
- `--dry-run`, then the run. A finished run ends with
  `Done. Every Bloodraven object is stored as shipstream.io/v1beta1.`
- Check that every `shipstream.io` CRD lists only `v1beta1` in `status.storedVersions`, then delete the
  binding: that ClusterRole can patch every Bloodraven object in the cluster.

Until step 7 is done, every `kubectl` command through the old version prints the warning:

```text
Warning: shipstream.io/v1alpha1 MysqlFailoverGroup is deprecated; use shipstream.io/v1beta1 MysqlFailoverGroup, which has the same schema
```

That warning is the list of what still has to change. The API server also counts those requests in
`apiserver_requested_deprecated_apis`, which finds the pipeline nobody runs by hand.

## The one-way doors

Four things you cannot undo, collected in one place because each is discovered late.

**The v1.8.0 CRDs cannot be taken back.** Once they are applied, the API server refuses any CRD that
lacks `v1beta1`. The operator alone can go back to v1.7.0, at the cost of every group rolling at once;
the CRDs stay.

**MySQL does not support downgrade of data.** Once a datadir has been opened by a newer MySQL, an
older mysqld may refuse it outright or corrupt it. `MysqlBackup.status.mysqlImage` records the image
tag that produced each dump precisely so you can check before restoring; restore onto the same major
version that produced the backup, never onto an older one.

**A steady-state per-site version split is not supported.** `spec.image` is one field per group and
`SiteSpec` has no override. Edit a site's Deployment out of band to pin a different tag and the next
reconcile reverts it. Transient skew during a rollout is fine and expected; permanent skew is not a
configuration, it is a fight with the reconciler.

**There is no version admission check.** Setting `spec.image` to something Bloodraven does not support
produces no CRD validation error. It surfaces as MySQL pods failing, which is a much worse place to
find out. The supported baseline, and what to run to re-check it, is in the
[version appendix](../sources.html#version-appendix), row C1.

## Where this leaves you

You can roll a MySQL image change and name the phase you are in from `status.updatePhase`. You can say
why the standby goes first, what the updater refuses to start on, and which mid-rollout shape makes it
abort early rather than wait. You can predict the alert your dashboards will show and tell it apart
from a real failover. You can upgrade the operator without letting Helm leave your CRDs behind, and
read from `status.rollout` which group the operator is rolling and why the others are waiting. And you
can take a cluster from v1.7.0 to v1.8.0 in the one order that works, checking custom images before
anything rolls and finishing with `migrate-storage` so that the release after it can be installed at
all.

That is day 2 complete. What is left is the part you take away from the screen.
