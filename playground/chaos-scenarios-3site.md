# Bloodraven Chaos Testing — Scenarios Unique to a 3-Site Topology

These scenarios exercise behaviours that only exist (or only matter)
when `spec.sites[]` contains more than two entries or when at least one
site has `role: DisasterRecovery`. The 2-site scenarios in
[`chaos-scenarios.md`](./chaos-scenarios.md) cover the baseline
failover, split-brain, and recovery paths and are not repeated here.

## Prerequisites

1. A k3d cluster with at least three worker nodes (scenario 8 needs a
   fourth), and the images built, as described in the header of
   `playground/setup.sh`.
2. A fresh group created from the 3-site manifest. Sites cannot be removed
   or renamed, so `failovergroup-3site.yaml` (`iad`, `pdx`, `fra`) cannot be
   applied over the default group (`iad`, `pdx`, `reader`): admission
   refuses dropping `reader`. Choose the topology when the group is
   created:
   ```bash
   ./playground/teardown.sh        # only if a playground is already deployed
   BLOODRAVEN_SETUP_TOPOLOGY=3site ./playground/setup.sh
   NS=bloodraven-playground
   ```
   `setup.sh` labels the third worker for `fra` (`zone-fra` and the
   playground's group and site labels) and creates the group from
   `playground/manifests/failovergroup-3site.yaml`. The variant declares
   three sites: `iad` and `pdx` as `PrimaryCandidate`, `fra` as
   `DisasterRecovery`, with `spec.splitBrainPolicy.sitePriorities: [iad, pdx]`.
   `setup.sh` refuses to run over a group whose sites differ from the
   topology it was asked for; switching topology always means
   `teardown.sh` first.
3. Wait for initial bootstrap to finish. Expected healthy state:
   ```
   kubectl -n $NS get mfg playground -o wide
   # ACTIVE=iad  READY=True
   kubectl -n $NS get mfg playground -o jsonpath='{.status.sites[*].state}'
   # Writable ReadOnly ReadOnly     (iad, pdx, fra respectively)
   ```
4. Verify the star topology wired up: both `pdx` and `fra` should be
   replicating from the `mysql-playground-iad` service.
   ```bash
   for SITE in pdx fra; do
     echo "=== $SITE ==="
     kubectl -n $NS exec deploy/mysql-playground-$SITE -c mysql -- \
       mysql -uroot -pplayground-root-pw -N -e \
       "SELECT SERVICE_STATE, SOURCE_HOST FROM performance_schema.replication_connection_status;"
   done
   # Both should show:  ON  mysql-playground-iad.bloodraven-playground.svc.cluster.local
   ```

Key 3-site config: `pollInterval=2s`, `failureThreshold=3`
(~6s detection), `failoverCooldown=30s`, `leaseTimeout=20s`,
`peerCheckInterval=5s`, `sitePriorities=[iad, pdx]`.

## Tooling notes specific to 3-site

- **Three PEER_ADDRESSES entries.** Each site's sidecar now has two
  peers — from `iad`'s perspective, both `pdx` and `fra`. Self-fencing
  only triggers when the operator AND *all* peers are unreachable; a
  single reachable peer is a legal quorum.
- **`chaos.sh` takes any site name.** The existing script already
  accepts arbitrary site names, so `kill-site fra`,
  `network-partition fra`, etc. work without modification.
- **Patching `sitePriorities` mid-incident uses a JSON patch.** Merge
  patches on the nested `splitBrainPolicy` field silently drop siblings
  in some kubectl versions; always use
  `--type json -p '[{"op":"replace","path":"/spec/splitBrainPolicy/sitePriorities","value":["pdx","iad"]}]'`.
- **Don't rely on declared-order for promotion expectations.** The
  picker ranks by GTID freshness first; priority order is a
  tiebreaker. Always check `SHOW REPLICA STATUS` to confirm which
  replica was fresher *before* asserting on which one got promoted.
- **DisasterRecovery sites never receive the `role=primary` pod label.** The
  reconciler's `syncPodLabels` only flips a site to primary when
  `status.activeSite` matches its name, and a DisasterRecovery site cannot
  become the active site through auto-promotion.

---

## Scenarios 1-9: 3-Site-Specific Failure Modes

### 1. GTID freshness picks the stale-priority winner
**Category**: Failover picker correctness | **Risk**: Medium

**Hypothesis**: Failover ranks by GTID freshness before priority.
Given `sitePriorities: [iad, pdx]` and an `iad`-primary cluster, if
`pdx` is artificially lagged behind and `iad` dies while `fra` is
caught up, the picker should still refuse `fra` (DisasterRecovery, never
promoted) — but should pick **the freshest PrimaryCandidate replica
even when priority would favour a staler one**.

To exercise the ordering without changing roles, temporarily patch
`pdx` to `PrimaryCandidate` so there are three PCs, lag `iad` behind
`pdx` and `fra` (via replication delay on the standbys), then kill
the active site.

**Setup**: Expand to three PCs for this scenario:
```bash
NS=bloodraven-playground
kubectl -n $NS patch mfg playground --type json \
  -p '[{"op":"replace","path":"/spec/sites/2/role","value":"PrimaryCandidate"}]'
# Wait for the CR to settle; no pod restart is triggered by a role flip.
```

**Injection**: Add a 10s delay to the *priority-preferred* replica
(`pdx`), catch `fra` (not preferred) up, then kill `iad`:
```bash
# pdx: 10s artificial apply delay
kubectl -n $NS exec deploy/mysql-playground-pdx -c mysql -- \
  mysql -uroot -pplayground-root-pw -e \
  "STOP REPLICA; CHANGE REPLICATION SOURCE TO SOURCE_DELAY=10; START REPLICA;"

# Write 20 rows on iad — pdx will apply these ~10s late, fra immediately.
kubectl -n $NS exec deploy/mysql-playground-iad -c mysql -- \
  mysql -uroot -pplayground-root-pw -e "CREATE TABLE IF NOT EXISTS chaos_test.freshness (id INT PRIMARY KEY, ts DATETIME);"
for i in $(seq 1 20); do
  kubectl -n $NS exec deploy/mysql-playground-iad -c mysql -- \
    mysql -uroot -pplayground-root-pw -e \
    "INSERT INTO chaos_test.freshness VALUES ($i, NOW());"
done

# Capture the gap — fra is caught up, pdx is behind.
for SITE in pdx fra; do
  echo "=== $SITE GTID_EXECUTED ==="
  kubectl -n $NS exec deploy/mysql-playground-$SITE -c mysql -- \
    mysql -uroot -pplayground-root-pw -N -e "SELECT @@gtid_executed;"
done

# Kill iad.
kubectl -n $NS scale deployment mysql-playground-iad --replicas=0
```

**Verify**: After up to ~37s, operator logs should read
`failover picker: selected promotion target by GTID freshness
site=fra ...`. `status.activeSite` should be `fra`, not `pdx`, even
though `pdx` is first in `sitePriorities`. DNS should point to
`fra`'s `loadBalancerIP`. The event `FailoverExecuted` should name `fra`.

**Teardown**:
```bash
# Revert the role flip.
kubectl -n $NS patch mfg playground --type json \
  -p '[{"op":"replace","path":"/spec/sites/2/role","value":"DisasterRecovery"}]'
# Restore iad and let it rejoin. Clear SOURCE_DELAY on pdx.
kubectl -n $NS scale deployment mysql-playground-iad --replicas=1
# Wait for pdx to rebecome read-only replica of fra, then:
kubectl -n $NS exec deploy/mysql-playground-pdx -c mysql -- \
  mysql -uroot -pplayground-root-pw -e "STOP REPLICA; CHANGE REPLICATION SOURCE TO SOURCE_DELAY=0; START REPLICA;"
```

---

### 2. All PrimaryCandidate sites down — DisasterRecovery is NOT promoted
**Category**: Role-based promotion gate | **Risk**: High

**Hypothesis**: When every `PrimaryCandidate` site is unreachable,
the operator alerts `NO PRIMARY` and refuses to auto-promote `fra`
even though it is reachable and read-only. `fra` staying read-only
with no primary is the correct safety posture — promoting a
cross-region DR follower without explicit operator action is never
correct.

**Injection**:
```bash
NS=bloodraven-playground
kubectl -n $NS scale deployment mysql-playground-iad mysql-playground-pdx --replicas=0
```

**Verify**: Within ~15s the operator logs
`ALERT message="NO PRIMARY: no writable site available"`.
`status.activeSite` clears to "". `status.conditions[type=Degraded]`
flips to `True` with `Reason=NoPrimary`. `fra`'s MySQL stays
`read_only=1`. No `FailoverExecuted` event is emitted.

```bash
kubectl -n $NS get mfg playground -o jsonpath='{.status.activeSite}'; echo
kubectl -n $NS exec deploy/mysql-playground-fra -c mysql -- \
  mysql -uroot -pplayground-root-pw -N -e "SELECT @@read_only, @@super_read_only;"
# Expected: 1 0   (read_only=1, super_read_only=0 — still a replica)
```

**Recovery**:
```bash
# Bring either PrimaryCandidate site back. Operator resumes writes on iad
# because its data is current (fra never took writes).
kubectl -n $NS scale deployment mysql-playground-iad --replicas=1
```

**Documented behaviour**: This is the safety property Wishlist #10
built in — losing both PCs escalates to human intervention. Manual
promotion of a DisasterRecovery site is a separate, explicit operator action
(pending the planned-failover API in Wishlist #11).

---

### 3. Star rewiring: DisasterRecovery re-parents to new primary
**Category**: Replication topology integrity | **Risk**: Medium

**Hypothesis**: After `iad → pdx` failover, `fra` (DisasterRecovery) must
re-point its replication source to `mysql-playground-pdx`. The
operator should issue `CHANGE REPLICATION SOURCE TO` on `fra` exactly
once, driven by the same post-failover recovery path that handles
PrimaryCandidate replicas.

**Injection**: Standard failover.
```bash
./playground/chaos.sh kill-site iad
```

**Verify**: After failover settles (up to ~37s), both `pdx` (the new
primary) and `fra` (DisasterRecovery) should be reachable.
```bash
# New primary:
kubectl -n $NS exec deploy/mysql-playground-pdx -c mysql -- \
  mysql -uroot -pplayground-root-pw -N -e "SELECT @@read_only;"
# Expected: 0

# fra now replicates from pdx:
kubectl -n $NS exec deploy/mysql-playground-fra -c mysql -- \
  mysql -uroot -pplayground-root-pw -N -e \
  "SELECT SOURCE_HOST, SERVICE_STATE FROM performance_schema.replication_connection_status;"
# Expected: mysql-playground-pdx.bloodraven-playground.svc.cluster.local  ON

# Replication actually applying — write on pdx, read on fra:
kubectl -n $NS exec deploy/mysql-playground-pdx -c mysql -- \
  mysql -uroot -pplayground-root-pw -e "INSERT INTO chaos_test.counter VALUES (999, NOW()) ON DUPLICATE KEY UPDATE ts=NOW();"
sleep 3
kubectl -n $NS exec deploy/mysql-playground-fra -c mysql -- \
  mysql -uroot -pplayground-root-pw -N -e "SELECT COUNT(*) FROM chaos_test.counter WHERE id=999;"
# Expected: 1
```

**Caution — staging of source swap**: The operator's recovery path
fences the old primary first, then issues `CHANGE REPLICATION
SOURCE`. On `fra` the IO thread may disconnect briefly during the
swap. Expect `SERVICE_STATE` to transition `ON → CONNECTING → ON` in
a 5-15s window, not an instantaneous flip.

---

### 4. Split-brain winner fences both other writable sites
**Category**: Split-brain resolution across 3 writable sites | **Risk**: High

**Hypothesis**: If every site is simultaneously writable and
`sitePriorities=[iad, pdx]`, the operator:
1. picks `iad` as the winner (first entry in priority list that is
   currently writable and `PrimaryCandidate`);
2. fences both `pdx` AND `fra` via `SET GLOBAL super_read_only=ON`,
   even though `fra` is DisasterRecovery;
3. synthesises a promotion of `iad` through the standard path
   (respecting the anti-flap cooldown and emitting the usual events).

**Injection**: Manually make every site writable. This requires
bypassing the operator because `fra` would normally fence itself
back into read-only.
```bash
NS=bloodraven-playground
# Stop the operator first so it can't intervene.
kubectl -n bloodraven-system scale deployment bloodraven --replicas=0

for SITE in iad pdx fra; do
  kubectl -n $NS exec deploy/mysql-playground-$SITE -c mysql -- \
    mysql -uroot -pplayground-root-pw -e \
    "STOP REPLICA; SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF;"
done

# Re-enable the operator.
kubectl -n bloodraven-system scale deployment bloodraven --replicas=1
```

**Verify**: Within ~10s:
- Operator logs `ALERT message="SPLIT BRAIN: 3 sites are writable (iad, pdx, fra)"`.
- Operator logs two `split-brain auto-resolve: fencing non-preferred
  site per spec.splitBrainPolicy.sitePriorities` entries — one for
  `pdx`, one for `fra`.
- `metric bloodraven_split_brain_auto_resolve_total{prefer_site="iad"}` increments by 1.
- Post-resolution state: `iad` writable, `pdx` read-only (fenced +
  super_read_only=ON), `fra` read-only + super_read_only=ON.
- `FailoverExecuted` event names `iad`.

```bash
for SITE in iad pdx fra; do
  STATE=$(kubectl -n $NS exec deploy/mysql-playground-$SITE -c mysql -- \
    mysql -uroot -pplayground-root-pw -N -e "SELECT @@read_only, @@super_read_only;")
  echo "$SITE: $STATE"
done
# Expected:
#   iad: 0 0
#   pdx: 1 1
#   fra: 1 1
```

**Critical correctness check**: This is the scenario Copilot flagged
on PR #53 — the `SiteRole` doc now explicitly records that writable
`DisasterRecovery` sites ARE fenced as split-brain losers. Verify `fra`'s
super_read_only is `1`; if it is `0`, the role is leaking past the
safety check.

**Recovery**: Operator-driven. Once `iad` is writable, `pdx` and
`fra` should auto-recover as replicas (divergent-GTID detection may
intervene if writes happened during the split — in that case expect
`RecoveryBlocked` on `pdx` and/or `fra` and follow the scenario 8 /
19 remediation from the main chaos doc).

---

### 5. Writable DisasterRecovery anomaly — operator fences it
**Category**: DisasterRecovery safety invariant | **Risk**: Medium

**Hypothesis**: A DisasterRecovery site should never be writable. If somehow
it becomes writable (manual error, partial bootstrap bug) while the
legitimate PrimaryCandidate primary is still active, the operator
should detect this as a 2-site split-brain (iad + fra), pick `iad`
per priority, and fence `fra`.

**Injection**:
```bash
NS=bloodraven-playground
# iad remains the operator-recognised primary; force fra writable.
kubectl -n $NS exec deploy/mysql-playground-fra -c mysql -- \
  mysql -uroot -pplayground-root-pw -e \
  "STOP REPLICA; SET GLOBAL super_read_only=OFF; SET GLOBAL read_only=OFF;"
```

**Verify**: Within ~10s:
- `ALERT message="SPLIT BRAIN: 2 sites are writable (iad, fra)"`.
- One auto-resolve log line fencing `fra`.
- `fra` back to `read_only=1, super_read_only=1`, replication
  restarts from `iad` on the next sidecar + operator recovery cycle.
- `iad` still primary — no promotion event.

**Why it matters**: This proves the split-brain fencing is
role-agnostic on the loser side. It complements scenario 4
(DisasterRecovery as part of 3-way SB) and makes the invariant explicit:
any writable non-winner is fenced regardless of role.

---

### 6. Sidecar quorum: one peer up keeps primary writable
**Category**: Self-fencing quorum across N-1 peers | **Risk**: High

**Hypothesis**: The sidecar fences its MySQL only when the operator
AND every peer are unreachable beyond `leaseTimeout` (20s). With
three sites, `iad`'s sidecar has two peers: `pdx` and `fra`. If
`iad` can still reach even one of those peers, the primary stays
writable even when Bloodraven is unreachable.

**Injection — part A (keep fra reachable)**: Partition `iad` from the
operator and from `pdx`, but leave the `iad ↔ fra` path open.
```bash
NS=bloodraven-playground

# Block sidecar traffic from iad to pdx only, and block operator.
# Using a NetworkPolicy that permits egress to fra but not pdx and
# not the bloodraven-system namespace.
cat <<'YAML' | kubectl -n $NS apply -f -
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: iad-isolated-except-fra
spec:
  podSelector:
    matchLabels:
      bloodraven.shipstream.io/site: iad
  policyTypes: [Egress]
  egress:
    - to:
        - podSelector:
            matchLabels:
              bloodraven.shipstream.io/site: fra
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kube-system
    - ports: [{protocol: UDP, port: 53}]
YAML

# Wait past the lease timeout — fence must NOT trigger.
sleep 40
```

**Verify — part A**:
```bash
kubectl -n $NS exec deploy/mysql-playground-iad -c mysql -- \
  mysql -uroot -pplayground-root-pw -N -e "SELECT @@super_read_only;"
# Expected: 0   (primary still writable — fra is reachable)

kubectl -n $NS logs deploy/mysql-playground-iad -c sidecar --tail=20 | \
  grep -E 'SELF-FENC|fencing:' || echo "no self-fence log — correct"
```

**Injection — part B (cut fra too)**: Now remove the exception,
isolating `iad` completely.
```bash
kubectl -n $NS delete networkpolicy iad-isolated-except-fra
cat <<'YAML' | kubectl -n $NS apply -f -
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: iad-fully-isolated
spec:
  podSelector:
    matchLabels:
      bloodraven.shipstream.io/site: iad
  policyTypes: [Egress]
  egress:
    - ports: [{protocol: UDP, port: 53}]
YAML
sleep 25
```

**Verify — part B**:
```bash
kubectl -n $NS exec deploy/mysql-playground-iad -c mysql -- \
  mysql -uroot -pplayground-root-pw -N -e "SELECT @@super_read_only;"
# Expected: 1   (self-fenced — operator AND both peers all down)
kubectl -n $NS logs deploy/mysql-playground-iad -c sidecar --tail=50 | \
  grep 'SELF-FENC'
# Expected: SELF-FENCING: Bloodraven and every peer unreachable beyond lease timeout
```

**Cleanup**:
```bash
kubectl -n $NS delete networkpolicy iad-fully-isolated
# Once connectivity is restored the operator may take over with a
# failover; if fenced iad was no longer active, `iad` will recover as
# replica via checkRecovery.
```

**Why it matters**: In a 2-site topology "one peer down" is "all
peers down". In a 3+ site topology a single peer outage is a *valid*
operating state and must not cause the primary to fence. This
scenario is the regression test for the quorum rule added in Wishlist
#10.

---

### 7. DisasterRecovery PVC wipe — re-bootstrap from active primary
**Category**: Bootstrap resilience for passive followers | **Risk**: Medium

**Hypothesis**: Wiping `fra`'s PVC should trigger an auto-clone from
the current active primary (not from another replica). `pdx`
(also a replica) should NOT be selected as donor — the operator
clones only from a writable site with data.

**Injection**:
```bash
NS=bloodraven-playground

# Clear the db-readonly taint on fra's node before the PVC delete. setup.sh
# makes the local-path helper pod tolerate it (#294), but on a cluster
# whose provisioner does not (set up before that, or a k3s server that
# re-applied its local-path-config) the helper pod would be evicted.
NODE=$(kubectl -n $NS get pods -l bloodraven.shipstream.io/site=fra \
  -o jsonpath='{.items[0].spec.nodeName}')
kubectl taint nodes $NODE bloodraven-playground.db-readonly.bloodraven.shipstream.io/playground- 2>/dev/null || true

# Stop fra, wipe its PVC, let it respawn.
kubectl -n $NS scale deployment mysql-playground-fra --replicas=0
kubectl -n $NS delete pvc mysql-playground-fra-data
kubectl -n $NS scale deployment mysql-playground-fra --replicas=1
```

**Verify**:
- `status.conditions[type=Bootstrapping]` transitions through
  `Cloning → WaitingForRestart → SetupReplication` (`True`) on `fra`
  only, then returns to `False`/`NotBootstrapping` with `fra` replicating.
  `False`/`BootstrapFailed` (with `Degraded=True/BootstrapFailed`) is a
  failed clone.
- Operator log: `starting bootstrap source=auto-clone donor=iad
  recipient=fra` (or `donor=<current-active>`, whichever it is).
  Donor must match `status.activeSite`, never `pdx`.
- After ~60-90s, `fra` re-established with
  `SOURCE_HOST=mysql-playground-<active>.bloodraven-playground.svc.cluster.local`
  and data in sync.

```bash
kubectl -n $NS get mfg playground -o jsonpath='{.status.activeSite}' | xargs -I {} echo "Active: {}"
kubectl -n $NS exec deploy/mysql-playground-fra -c mysql -- \
  mysql -uroot -pplayground-root-pw -N -e \
  "SELECT SOURCE_HOST, SERVICE_STATE FROM performance_schema.replication_connection_status;"
```

---

### 8. Scale out: add a DisasterRecovery site to a running cluster
**Category**: Day-2 expansion | **Risk**: Medium

**Hypothesis**: Starting from the default group (`iad`, `pdx` and the
`ReadOnly` `reader`), appending `fra` with `role: DisasterRecovery` causes
the operator to provision the Deployment/Service/PVC and auto-clone from
the current primary, without impact on the existing sites.

**Setup**: Start from a fresh default group, not the 3-site one. Sites
cannot be removed, so the default manifest cannot be applied over a 3-site
group, and a group that already has `fra` cannot run this scenario again.
Set the playground up again with the default topology unless it already
runs a default group without `fra`:
```bash
./playground/teardown.sh
./playground/setup.sh
# Wait for steady-state iad (primary) + pdx and reader (replicas).
```
The default group's three sites use the first three workers, so `fra`
needs a fourth worker node (`k3d node create bloodraven-agent-3 --cluster bloodraven --role agent`):
```bash
kubectl label node <fourth-worker> topology.kubernetes.io/zone=zone-fra --overwrite
kubectl label node <fourth-worker> bloodraven.shipstream.io/failover-group.playground=true --overwrite
kubectl label node <fourth-worker> bloodraven.shipstream.io/site.playground=fra --overwrite
```

**Injection**: Patch in `fra`. It gets `serverID` 104 because `reader`
already uses 103 (in `failovergroup-3site.yaml`, `fra` is 103).
```bash
kubectl -n $NS patch mfg playground --type json -p '[
  {"op":"add","path":"/spec/sites/-","value":{
    "name":"fra","serverID":104,"role":"DisasterRecovery","zone":"zone-fra","loadBalancerIP":"10.96.100.30",
    "taintNodeSelector":{"bloodraven.shipstream.io/failover-group.playground":"true","bloodraven.shipstream.io/site.playground":"fra"},
    "storage":{"storageClassName":"playground-fast","size":"1Gi"},
    "resources":{
      "requests":{"cpu":"100m","memory":"256Mi"},
      "limits":{"cpu":"500m","memory":"512Mi"}
    }
  }}
]'
```

**Verify**:
- `kubectl -n $NS get deployment mysql-playground-fra` exists within 10s.
- Reconciler creates `mysql-playground-fra`, PVC, and the two
  ClusterIP services.
- Operator triggers auto-clone to populate `fra`'s empty instance. The
  `fra` entry of `status.sites` (`kubectl -n $NS get mfg playground -o
  jsonpath='{.status.sites[?(@.name=="fra")].state}'`) is absent at first,
  may read `Unreachable` or `Unknown` while the pod starts and the clone
  restarts it, and converges to `ReadOnly` with `replication` `Healthy`
  once the clone finishes. Do not expect a particular intermediate state.
- `status.activeSite` stays on the original primary throughout — no
  disruption.
- `sitePriorities` (if present) is untouched and still only names
  PrimaryCandidate sites.

**Timing**: ~60-90s end-to-end (PVC provision + clone + replication
setup). Watch for the cluster to remain healthy (`Ready=True`)
continuously — the scale-out should be a non-event for the existing
pair.

---

### 9. Scale in: removing a site is refused
**Category**: Day-2 contraction | **Risk**: Low

**Hypothesis**: Removing `fra` from `spec.sites[]` is refused at
admission: sites cannot be removed or renamed (their names are part of
Deployment, PVC, Service, archive and keyring names, and no code prunes a
removed site's resources). The cluster is untouched.

**Setup**: Any group that has `fra`: the 3-site group, or the default
group after scenario 8. `fra`'s position in `spec.sites` differs between
them, so find it by name, and record the site lists:
```bash
FRA=$(kubectl -n $NS get mfg playground -o json | jq '.spec.sites | map(.name) | index("fra")')
SPEC_BEFORE=$(kubectl -n $NS get mfg playground -o jsonpath='{.spec.sites[*].name}')
STATUS_BEFORE=$(kubectl -n $NS get mfg playground -o jsonpath='{.status.sites[*].name}')
echo "fra is spec.sites[$FRA] of: $SPEC_BEFORE"
```

**Injection**: The `test` operation makes the patch fail outright if the
index does not name `fra`.
```bash
kubectl -n $NS patch mfg playground --type json -p "[
  {\"op\":\"test\",\"path\":\"/spec/sites/$FRA/name\",\"value\":\"fra\"},
  {\"op\":\"remove\",\"path\":\"/spec/sites/$FRA\"}
]"
```

**Verify**:
- The patch fails with `spec.sites cannot be removed or renamed; see the
  site-replacement procedure (Operations > Replacing a site)`.
- `kubectl -n $NS get deployment mysql-playground-fra` still exists.
- The site lists are unchanged:
  ```bash
  [[ "$(kubectl -n $NS get mfg playground -o jsonpath='{.spec.sites[*].name}')" == "$SPEC_BEFORE" ]] && echo spec unchanged
  [[ "$(kubectl -n $NS get mfg playground -o jsonpath='{.status.sites[*].name}')" == "$STATUS_BEFORE" ]] && echo status unchanged
  ```
- Renaming the site is refused with the same message:
  ```bash
  kubectl -n $NS patch mfg playground --type json -p "[
    {\"op\":\"test\",\"path\":\"/spec/sites/$FRA/name\",\"value\":\"fra\"},
    {\"op\":\"replace\",\"path\":\"/spec/sites/$FRA/name\",\"value\":\"fra2\"}
  ]"
  ```

**To drop a site**: replace the group with a new one restored from a
backup (site docs: Operations, "Replacing a site"). In the playground,
`./playground/teardown.sh` and a re-run of `./playground/setup.sh` give a
fresh group of the chosen topology.

---

## Execution Plan

1. **Starting state**: a group created from the 3-site manifest (see
   Prerequisites), with `fra` past its initial clone (healthy 3-site steady
   state). Scenarios 1-7 assume this as their entry state.
   ```bash
   ./playground/teardown.sh        # only if a playground is already deployed
   BLOODRAVEN_SETUP_TOPOLOGY=3site ./playground/setup.sh
   ```
   `./playground/reset-mysql.sh` wipes the data but keeps the group and
   its sites, so it returns a 3-site group to a fresh 3-site state without
   re-applying the manifest. The chaos runner's `--auto-reset` runs
   `reset-mysql.sh` and then `setup.sh`: export
   `BLOODRAVEN_SETUP_TOPOLOGY=3site` before running it against a 3-site
   group.
2. **Run 1 (GTID-first picker)** before any other promotion scenario
   — the role-flip setup makes it a self-contained test, and verifying
   the picker early prevents confused state in later scenarios.
3. **Run 2, 3, 5 in order** — each leaves the cluster in a healthy
   steady state.
4. **Run 4 (three-way split brain)** only after the above, and budget
   time for `reset-mysql.sh` afterward if divergent-GTID detection
   kicks in.
5. **Run 6 (quorum)** after restoring a clean state post-4. The
   NetworkPolicy side effects are the fiddliest part of this doc.
6. **Run 7 (PVC wipe on fra)** last among the in-place scenarios; it
   re-exercises the bootstrap path end-to-end.
7. **Scale tests (8 and 9)** run last. Scenario 8 needs a fresh default
   group (`teardown.sh` + `setup.sh`, see its setup) and a fourth worker;
   scenario 9 runs on any group that has `fra`, including the 3-site group
   before the teardown or the default group after scenario 8.
8. **After everything**: `./playground/teardown.sh`, then `./playground/setup.sh`
   for the default topology, to leave the environment clean. A group that
   gained `fra` in scenario 8 cannot go back to either manifest in place.
