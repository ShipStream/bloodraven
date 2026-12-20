# Managed-cloud smoke test

Every published release, release candidates included, is installed on fresh
managed clusters and put through a short set of failure scenarios:

| Platform | Cluster | Nodes |
|---|---|---|
| `eks` | Amazon EKS, `eksctl` | 3 × `m6i.large`-class spot, one managed node group per zone |
| `eks-arm64` | Amazon EKS on Graviton | 3 × `m7g.large`-class spot, one node group per zone |
| `gke` | GKE, zonal control plane | 3 × `e2-standard-2` spot, one per zone |
| `aks` | AKS, free tier | 3 × `Standard_D2s_v5`, one node pool per zone (no spot, see below) |
| `openshift` | ROSA with hosted control planes | 3 × `m5.xlarge` (ROSA's minimum), one machine pool per zone |
| `kind` | local kind, zone-labelled workers | no cloud: proves the install and scenario path |

It runs from `.github/workflows/release.yml` (job `cloud-smoke`, after the
release is published) and by hand from `.github/workflows/cloud-smoke.yml`.
It never runs on pull requests, pushes or a schedule. The only scheduled
workflow is the reaper, `cloud-smoke-reaper.yml`, which deletes leftovers.

A failure does not block or undo the release: the report job opens an issue
labelled `cloud-smoke` (or comments on the open one for that version) with
a table per platform and links to the run's JUnit and forensics.

## What a run does

`smoke.sh <platform> all` runs the same steps the workflow runs one at a time:

1. **up**: create the cluster (`eks.sh`, `gke.sh`, `aks.sh`, `openshift.sh`,
   `kind.sh`). Each names it `br-smoke-<platform>-<run id>-<attempt>-<version>`
   (cut to the platform's length limit; GKE allows 40 characters) and tags
   everything with `owner=bloodraven-ci`, `ttl-hours`, `created-at`
   (Unix seconds), `run-id`, `release` and `platform`.
2. **install** (`install.sh`): the production install from
   `site/content/docs/3.get-started/`, with nothing built or imported:
   - the `DNSEndpoint` CRD (external-dns v0.15.1, digest-pinned);
   - the released chart from `oci://ghcr.io/shipstream/bloodraven/helm/bloodraven`
     at the release version into namespace `bloodraven` (Helm installs the
     CRDs on first install), with `values/managed.yaml`;
   - the placement-contract node labels on the zones the cloud assigned:
     sites `site-a` and `site-b` (primary candidates) and `reader`
     (`ReadOnly`) in the first three zones;
   - the operator Secret and a `MysqlFailoverGroup` `bloodraven-smoke/smoke`
     on the cluster's default StorageClass (which must bind
     `WaitForFirstConsumer`), with an `object-store` backup profile where the
     platform has one;
   - waits for `Ready` and an active site.
3. **test**: `playground-chaos run-all` against that group, with
   `--operator-namespace bloodraven`, `--continue-on-failure` and the
   scenarios in `CLOUD_SMOKE_SCENARIOS` (`lib.sh`), least to most destructive:

   | Scenario | What it proves on the platform |
   |---|---|
   | `02-operator-kill-restart` | the operator restarts with no failover and no self-fence |
   | `42-reader-stall-no-group-degradation` | a stalled reader sheds its endpoint, the group is untouched |
   | `02-planned-switchover` | planned failover, followers repoint |
   | `81-backup-verification-object-store` | a backup to the cloud's object store restores in a verification, and deleting it cleans the store |
   | `01-clean-primary-kill` | emergency failover under write load, RTO measured |
   | `80-node-drain-primary-failover` | `kubectl drain` of the primary's node (cordon + Eviction API): the evicted primary cannot come back in its zone, the group fails over; after uncordon the old primary rejoins |

   The results directory holds `junit.xml`, `forensics/` (the runner's
   captures of failed scenarios), `facts.json` (Kubernetes version, node
   architecture, instance types, zones) and `summary.md`.
4. **collect** (on failure): node, pod, event and log dumps of both
   namespaces into `results/diagnostics/`.
5. **down**: delete the group's namespace first, so the CSI driver deletes
   the volumes, then the cluster and what was created with it (eksctl
   stacks, the ROSA VPC stack and operator roles, the AKS resource group),
   then any unattached disk tagged with the run.

Teardown has three nets: an `if: always()` step in the smoke job (and an
`EXIT` trap in `smoke.sh all`), an independent `teardown` job that runs even
when the smoke job was cancelled or timed out, and the reaper.

### Backups per platform

| Platform | Store | State |
|---|---|---|
| `eks`, `eks-arm64`, `openshift` | S3 (`CLOUD_SMOKE_AWS_BACKUP_BUCKET`, prefix `cloud-smoke/<run>/<platform>`) | runs when the bucket and backup role are set |
| `gke` | GCS | skipped: "GCS backup storage is not yet supported by Bloodraven X" until a release's CRDs accept it, then skipped with "the harness does not configure a GCS profile yet" until `gke.sh backup` writes one |
| `aks` | Azure Blob | the same as GCS, in `aks.sh backup` |
| `kind` | none | skipped |

A skipped scenario is reported as skipped (JUnit `<skipped>` with the
reason), not as a pass or a failure. The S3 profile's Secret holds
credentials of a role that can only touch `cloud-smoke/*` in the bucket.
They come from role chaining, which AWS caps at one hour, so `test` writes
them again right before the scenarios start.

## Credentials

Everything lives in the GitHub environment **`cloud-smoke`** (variables and
the one secret). Restrict the environment's deployment branches to `main`
and tags `v*`. AWS, GCP and Azure trust GitHub's OIDC tokens for that
environment only (`sub` = `repo:ShipStream/bloodraven:environment:cloud-smoke`);
no long-lived cloud keys exist. A platform whose variables are missing is
skipped with a notice, and the reaper skips that cloud.

| Variable / secret | Platform | Value |
|---|---|---|
| `CLOUD_SMOKE_AWS_ROLE_ARN` | eks, eks-arm64 | role from `iam/aws/eks-ci-policy.json` |
| `CLOUD_SMOKE_AWS_REGION` | eks, openshift | default `us-east-2` |
| `CLOUD_SMOKE_AWS_BACKUP_BUCKET` | eks, eks-arm64, openshift | bucket for scenario 81 (optional) |
| `CLOUD_SMOKE_AWS_BACKUP_ROLE_ARN` | eks, eks-arm64, openshift | role from `iam/aws/backup-policy.json` (optional) |
| `CLOUD_SMOKE_ROSA_AWS_ROLE_ARN` | openshift | role from `iam/aws/rosa-ci-policy.json` |
| `CLOUD_SMOKE_ROSA_OIDC_CONFIG_ID` | openshift | `rosa create oidc-config --mode auto --managed --yes` |
| `CLOUD_SMOKE_ROSA_ACCOUNT_ROLES_PREFIX` | openshift | default `ManagedOpenShift` |
| secret `CLOUD_SMOKE_ROSA_TOKEN` | openshift | OCM offline token of a service user (console.redhat.com/openshift/token/rosa); the one secret ROSA cannot do without |
| `CLOUD_SMOKE_GCP_WORKLOAD_IDENTITY_PROVIDER` | gke | `projects/<number>/locations/global/workloadIdentityPools/github/providers/bloodraven` |
| `CLOUD_SMOKE_GCP_SERVICE_ACCOUNT` | gke | `bloodraven-cloud-smoke@<project>.iam.gserviceaccount.com` |
| `CLOUD_SMOKE_GCP_PROJECT` | gke | a project used only for CI |
| `CLOUD_SMOKE_GCP_REGION` | gke | default `us-central1` |
| `CLOUD_SMOKE_AZURE_CLIENT_ID`, `_TENANT_ID`, `_SUBSCRIPTION_ID` | aks | app registration with a federated credential |
| `CLOUD_SMOKE_AZURE_LOCATION` | aks | default `eastus2` |

### AWS (EKS, EKS Graviton, ROSA)

Once per account:

1. Add GitHub's OIDC provider (`token.actions.githubusercontent.com`,
   audience `sts.amazonaws.com`) if the account does not have it.
2. Create role `bloodraven-cloud-smoke-eks` with trust policy
   `iam/aws/github-oidc-trust.json` and permissions
   `iam/aws/eks-ci-policy.json`, and role `bloodraven-cloud-smoke-rosa`
   with the same trust and `iam/aws/rosa-ci-policy.json`. Replace
   `ACCOUNT_ID`. Set **MaxSessionDuration to 14400** (4 h) on both: a job
   runs its create, scenarios and teardown on one session.
3. Optional, for scenario 81: create a bucket (block public access on, SSE
   on), apply `iam/aws/backup-bucket-lifecycle.json`
   (`aws s3api put-bucket-lifecycle-configuration`), create role
   `bloodraven-cloud-smoke-backup` with trust `iam/aws/backup-role-trust.json`
   and permissions `iam/aws/backup-policy.json` (replace `BUCKET`). Create
   it after the roles of step 2: IAM refuses a trust policy that names a role
   that does not exist (`Invalid principal`), and a newly created role can
   take a few seconds to be accepted. Without ROSA, drop the
   `bloodraven-cloud-smoke-rosa` principal from the trust.
4. ROSA only: enable ROSA in the AWS console, link the Red Hat account,
   then with the ROSA CLI logged in: `rosa create account-roles --hosted-cp
   --mode auto --yes` and `rosa create oidc-config --mode auto --managed
   --yes` (its ID is `CLOUD_SMOKE_ROSA_OIDC_CONFIG_ID`). Both are kept
   between runs.

What the policies allow, and why it is not narrower: eksctl and the ROSA CLI
create VPCs, subnets, security groups, launch templates and instances, which
cannot be scoped by tag at creation, so `ec2:*` is granted account-wide.
CloudFormation and IAM roles are limited to the `eksctl-br-smoke-*` and
`br-smoke-*` names. Use a dedicated AWS account for CI to contain `ec2:*`.

### GCP (GKE)

`PROJECT_ID=<ci project> bash iam/gcp/setup.sh` prints the commands: the
custom role `iam/gcp/ci-role.yaml` (clusters, operations, disk cleanup),
`roles/container.clusterAdmin` (the Kubernetes API inside the clusters),
`roles/iam.serviceAccountUser` on the default compute service account (the
nodes run as it), and a workload identity pool whose provider accepts only
this repository's `cloud-smoke` environment.

### Azure (AKS)

`SUBSCRIPTION_ID=<ci subscription> bash iam/azure/setup.sh` prints the
commands: the custom role `iam/azure/ci-role.json` at subscription scope
(resource groups, managed clusters and their pools, user credentials, disk
cleanup), an app registration and its service principal, and a federated
credential for the `cloud-smoke` environment.

## Cost per run

Rough list prices in US regions, about 1.5 hours per platform including
provisioning and teardown, spot where used:

| Platform | Main items | Per run |
|---|---|---|
| eks | control plane $0.10/h, 3 spot `m6i.large` ≈ $0.04/h each, EBS; no NAT gateway | ≈ $0.35 |
| eks-arm64 | control plane, 3 spot `m7g.large` ≈ $0.03/h each | ≈ $0.30 |
| gke | zonal cluster fee $0.10/h (covered by GKE's free-tier credit if it is the project's only one), 3 spot `e2-standard-2` ≈ $0.02/h each, disks | ≈ $0.10–0.25 |
| aks | free control plane, 3 `Standard_D2s_v5` ≈ $0.10/h each, load balancer | ≈ $0.50 |
| openshift | ROSA HCP $0.25/h, 3 `m5.xlarge` ($0.19 EC2 + $0.17 ROSA fee)/h each, one NAT gateway | ≈ $2.50 |

About $4 per release run with every platform; a release with three
candidates costs about $16. A cluster the teardown fails to delete costs its
hourly rate until the reaper (every 6 h, TTL 6 h) removes it: at most about
12 hours.

## Running it from a workstation

Tools: `kubectl`, `helm`, `jq`, `curl`, `openssl`, Go (to build
`playground-chaos`), and the platform's CLI (`eksctl` and `aws`; `gcloud`
with `gke-gcloud-auth-plugin`; `az`; `rosa`, `oc` and `aws`). Log in to the
cloud as usual, then:

```bash
export BLOODRAVEN_VERSION=1.9.0-rc.1            # a published release
export CLOUD_SMOKE_GCP_PROJECT=my-ci-project    # platform variables as above
hack/cloud-smoke/smoke.sh gke all               # create, install, test, always tear down
```

Or step by step, keeping the cluster to investigate:

```bash
hack/cloud-smoke/smoke.sh eks up
hack/cloud-smoke/smoke.sh eks install
hack/cloud-smoke/smoke.sh eks test              # results in $CLOUD_SMOKE_STATE_DIR/results
hack/cloud-smoke/smoke.sh eks down
```

The state directory (`$TMPDIR/cloud-smoke/<platform>`) keeps the run ID, the
kubeconfig and the results, so `down` finds the cluster `up` created. One
scenario: `CLOUD_SMOKE_SCENARIOS=80-node-drain-primary-failover`. Other
knobs: `CLOUD_SMOKE_SPOT=false`, `CLOUD_SMOKE_K8S_VERSION`,
`CLOUD_SMOKE_OPENSHIFT_VERSION`, `CLOUD_SMOKE_TTL_HOURS`, the instance type
variables at the top of each platform script.

Without a cloud:

- `CLOUD_SMOKE_DRY_RUN=1 hack/cloud-smoke/smoke.sh <platform> up|install|down`
  prints every command and manifest and touches nothing.
- `hack/cloud-smoke/smoke.sh kind all` runs the whole install and scenario
  path on a local kind cluster whose workers carry zone labels from
  creation. Add `CLOUD_SMOKE_KIND_UNSET_PROXY=1` on a host whose HTTP proxy
  the kind nodes cannot reach.
- The reaper's dry run reads the real clouds and prints what it would
  delete: `CLOUD_SMOKE_REAP_DRY_RUN=1 hack/cloud-smoke/eks.sh reap`, or run
  `cloud-smoke-reaper.yml` by hand (dry run is its default when dispatched).

## Notes and limits

- **AKS has no spot nodes**: the system pool cannot be spot, and AKS taints
  spot user pools `kubernetes.azure.com/scalesetpriority=spot:NoSchedule`,
  which the MySQL pods do not tolerate.
- **Spot interruptions** on EKS and GKE can fail a run that the release did
  not cause. The forensics and diagnostics show a node that went away; set
  `CLOUD_SMOKE_SPOT=false` for a re-run.
- **GKE disks**: the group uses `smoke-rwo`, the default `standard-rwo`
  (pd-balanced, CSI, `WaitForFirstConsumer`) plus the run's labels, because
  GKE keeps a PVC's disk when the cluster is deleted and the labels are how
  teardown and the reaper find it. **EKS** has no default StorageClass from
  1.30, so `eks.sh` creates `gp3` on the EBS CSI driver, tagged the same way.
  AKS and ROSA use their default classes as they are.
- The group's timings (`failoverCooldown: 60s`, `maxLagSeconds: 30`) are the
  playground's, so the scenarios' budgets hold. They are test values, not
  production advice.
- The runner's context allowlist (`BLOODRAVEN_PLAYGROUND_CONTEXTS`) is set to
  the run's own context only.
